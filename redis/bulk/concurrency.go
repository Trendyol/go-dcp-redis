package bulk

import (
	"sync"
	"sync/atomic"
	"time"
)

const maxRetainedSlotCap = 4096

type batchSlot struct {
	items           []item
	keys            []string
	keySet          map[string]struct{}
	latestEventTime time.Time
	byteSize        int64
	hasBarrier      bool
}

func newBatchSlot(capHint int) *batchSlot {
	c := min(max(capHint, 16), maxRetainedSlotCap)
	return &batchSlot{
		items:  make([]item, 0, c),
		keys:   make([]string, 0, c),
		keySet: make(map[string]struct{}, c),
	}
}

func (s *batchSlot) add(it item, estBytes int64, orderingKey string, evTime time.Time) {
	s.items = append(s.items, it)
	s.byteSize += estBytes
	if evTime.After(s.latestEventTime) {
		s.latestEventTime = evTime
	}
	if orderingKey == "" {
		s.hasBarrier = true
		return
	}
	if _, dup := s.keySet[orderingKey]; !dup {
		s.keySet[orderingKey] = struct{}{}
		s.keys = append(s.keys, orderingKey)
	}
}

func (s *batchSlot) reset(maxCap int) {
	retainCap := min(max(maxCap, 64), maxRetainedSlotCap)
	clear(s.items)
	if cap(s.items) > retainCap {
		s.items = make([]item, 0, retainCap)
	} else {
		s.items = s.items[:0]
	}
	clear(s.keys)
	if cap(s.keys) > retainCap {
		s.keys = make([]string, 0, retainCap)
	} else {
		s.keys = s.keys[:0]
	}
	if len(s.keySet) > retainCap {
		s.keySet = make(map[string]struct{}, retainCap)
	} else {
		clear(s.keySet)
	}
	s.latestEventTime = time.Time{}
	s.byteSize = 0
	s.hasBarrier = false
}

type pendingAckEntry struct {
	ackFn    func()
	commitFn func()
	done     bool
	failed   bool
}

type bulkPipeline struct {
	cond                 *sync.Cond
	activeKeys           map[string]struct{}
	pendingAcks          []*pendingAckEntry
	freeSlots            []*batchSlot
	fatalErr             any
	slotWaitTotal        atomic.Uint64
	keyConflictWaitTotal atomic.Uint64
	mu                   sync.Mutex
	maxInFlight          int
	inFlight             int
	barrierInFlight      int
	mapping              int
	acking               bool
	canceled             bool
}

func newBulkPipeline(maxInFlight, slotCap int) *bulkPipeline {
	p := &bulkPipeline{
		maxInFlight: max(maxInFlight, 1),
		activeKeys:  make(map[string]struct{}, max(slotCap, 64)),
		freeSlots:   make([]*batchSlot, 0, max(maxInFlight, 1)+1),
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *bulkPipeline) wake() {
	p.mu.Lock()
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *bulkPipeline) peekFatalErr() any {
	p.mu.Lock()
	err := p.fatalErr
	p.mu.Unlock()
	return err
}

func (p *bulkPipeline) takeFatalErr() any {
	p.mu.Lock()
	err := p.fatalErr
	p.fatalErr = nil
	p.mu.Unlock()
	return err
}

func (p *bulkPipeline) isCanceled() bool {
	p.mu.Lock()
	c := p.canceled
	p.mu.Unlock()
	return c
}

func (p *bulkPipeline) pendingCount() int {
	p.mu.Lock()
	n := len(p.pendingAcks)
	p.mu.Unlock()
	return n
}

func (p *bulkPipeline) beginMapping(b *Bulk) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fatalErr != nil {
		if !b.IsStopping() && !b.isClosed() {
			err := p.fatalErr
			p.fatalErr = nil
			panic(err)
		}
		return false
	}
	if p.canceled || b.isClosed() {
		return false
	}
	p.mapping++
	return true
}

func (p *bulkPipeline) endMapping() {
	p.mu.Lock()
	if p.mapping > 0 {
		p.mapping--
	}
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *bulkPipeline) acquireSlot(b *Bulk, capHint int) (*batchSlot, bool) {
	p.mu.Lock()
	waited := false
	for p.inFlight >= p.maxInFlight && p.fatalErr == nil && !p.canceled && !b.isClosed() {
		if !waited {
			waited = true
			p.slotWaitTotal.Add(1)
		}
		p.cond.Wait()
	}
	if p.fatalErr != nil {
		if !b.IsStopping() && !b.isClosed() {
			err := p.fatalErr
			p.fatalErr = nil
			p.mu.Unlock()
			panic(err)
		}
		p.mu.Unlock()
		return nil, false
	}
	if p.canceled || b.isClosed() {
		p.mu.Unlock()
		return nil, false
	}
	if n := len(p.freeSlots); n > 0 {
		slot := p.freeSlots[n-1]
		p.freeSlots[n-1] = nil
		p.freeSlots = p.freeSlots[:n-1]
		p.mu.Unlock()
		return slot, true
	}
	p.mu.Unlock()
	return newBatchSlot(capHint), true
}

func (p *bulkPipeline) recycleSlot(slot *batchSlot, maxCap int) {
	if slot == nil {
		return
	}
	slot.reset(maxCap)
	p.mu.Lock()
	if len(p.freeSlots) <= p.maxInFlight {
		p.freeSlots = append(p.freeSlots, slot)
	}
	p.mu.Unlock()
}

func (p *bulkPipeline) hasConflictLocked(slot *batchSlot) bool {
	if p.barrierInFlight > 0 {
		return true
	}
	if slot.hasBarrier && p.inFlight > 0 {
		return true
	}
	if len(p.activeKeys) == 0 || len(slot.keys) == 0 {
		return false
	}
	for _, k := range slot.keys {
		if _, busy := p.activeKeys[k]; busy {
			return true
		}
	}
	return false
}

func (p *bulkPipeline) submit(b *Bulk, slot *batchSlot, ackFn, commitFn func(), releaseMapping bool) bool {
	p.mu.Lock()
	slotWaited := false
	keyWaited := false
	for (p.inFlight >= p.maxInFlight || p.hasConflictLocked(slot)) &&
		p.fatalErr == nil && !p.canceled && !b.isClosed() {
		if p.inFlight >= p.maxInFlight && !slotWaited {
			slotWaited = true
			p.slotWaitTotal.Add(1)
		} else if p.hasConflictLocked(slot) && !keyWaited {
			keyWaited = true
			p.keyConflictWaitTotal.Add(1)
		}
		p.cond.Wait()
	}
	if releaseMapping && p.mapping > 0 {
		p.mapping--
	}
	if p.fatalErr != nil {
		err := p.fatalErr
		shouldPanic := !b.IsStopping() && !b.isClosed()
		if shouldPanic {
			p.fatalErr = nil
		}
		p.cond.Broadcast()
		p.mu.Unlock()
		p.recycleSlot(slot, b.batchSizeLimit)
		if shouldPanic {
			panic(err)
		}
		return false
	}
	if p.canceled || b.isClosed() {
		p.cond.Broadcast()
		p.mu.Unlock()
		p.recycleSlot(slot, b.batchSizeLimit)
		return false
	}

	if slot.hasBarrier {
		p.barrierInFlight++
	}
	for _, k := range slot.keys {
		p.activeKeys[k] = struct{}{}
	}
	entry := &pendingAckEntry{ackFn: ackFn, commitFn: commitFn}
	p.pendingAcks = append(p.pendingAcks, entry)
	p.inFlight++
	b.batchInFlight.Store(int64(p.inFlight))
	p.cond.Broadcast()
	p.mu.Unlock()

	go p.runWorker(b, slot, entry)
	return true
}

func (p *bulkPipeline) submitSkipped(b *Bulk, ackFn, commitFn func(), releaseMapping bool) bool {
	p.mu.Lock()
	if releaseMapping && p.mapping > 0 {
		p.mapping--
	}
	if p.fatalErr != nil {
		err := p.fatalErr
		shouldPanic := !b.IsStopping() && !b.isClosed()
		if shouldPanic {
			p.fatalErr = nil
		}
		p.cond.Broadcast()
		p.mu.Unlock()
		if shouldPanic {
			panic(err)
		}
		return false
	}
	if p.canceled || b.isClosed() {
		p.cond.Broadcast()
		p.mu.Unlock()
		return false
	}
	entry := &pendingAckEntry{
		ackFn:    ackFn,
		commitFn: commitFn,
		done:     true,
	}
	p.pendingAcks = append(p.pendingAcks, entry)
	shouldDrainAcks := false
	if !p.acking {
		p.acking = true
		shouldDrainAcks = true
	}
	p.cond.Broadcast()
	p.mu.Unlock()

	if shouldDrainAcks {
		p.drainReadyAcks(b)
	}
	return true
}

func (p *bulkPipeline) runWorker(b *Bulk, slot *batchSlot, entry *pendingAckEntry) {
	panicVal, canceled := b.executeBatchSafe(slot.items, slot.byteSize, slot.latestEventTime)

	p.mu.Lock()
	if slot.hasBarrier && p.barrierInFlight > 0 {
		p.barrierInFlight--
	}
	for _, k := range slot.keys {
		delete(p.activeKeys, k)
	}
	p.inFlight--
	b.batchInFlight.Store(int64(p.inFlight))

	if panicVal != nil {
		entry.failed = true
		if p.fatalErr == nil {
			p.fatalErr = panicVal
		}
	} else if canceled {
		entry.failed = true
		p.canceled = true
	}
	entry.done = true

	shouldDrainAcks := false
	if p.fatalErr == nil && !p.canceled && !p.acking {
		p.acking = true
		shouldDrainAcks = true
	}
	p.cond.Broadcast()
	p.mu.Unlock()

	p.recycleSlot(slot, b.batchSizeLimit)
	if shouldDrainAcks {
		p.drainReadyAcks(b)
	}
}

func (p *bulkPipeline) drainReadyAcks(b *Bulk) {
	for {
		p.mu.Lock()
		if p.fatalErr != nil || p.canceled {
			p.acking = false
			p.cond.Broadcast()
			p.mu.Unlock()
			return
		}
		acked, lastCommit := p.popReadyAcksLocked()
		if len(acked) == 0 && lastCommit == nil {
			p.acking = false
			p.cond.Broadcast()
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
		runReadyAcks(b, acked, lastCommit)
	}
}

func (p *bulkPipeline) popReadyAcksLocked() ([]func(), func()) {
	var acked []func()
	var lastCommit func()
	cut := 0
	for cut < len(p.pendingAcks) {
		e := p.pendingAcks[cut]
		if !e.done || e.failed {
			break
		}
		if e.ackFn != nil {
			acked = append(acked, e.ackFn)
		}
		if e.commitFn != nil {
			lastCommit = e.commitFn
		}
		p.pendingAcks[cut] = nil
		cut++
	}
	if cut > 0 {
		remaining := copy(p.pendingAcks, p.pendingAcks[cut:])
		clear(p.pendingAcks[remaining:])
		p.pendingAcks = p.pendingAcks[:remaining]
	}
	return acked, lastCommit
}

func runReadyAcks(b *Bulk, acked []func(), commitFn func()) {
	for _, fn := range acked {
		fn()
	}
	if len(acked) > 0 || commitFn != nil {
		b.commitAfterAck(commitFn)
	}
}

func (p *bulkPipeline) drain(repanic bool) any {
	p.mu.Lock()
	for p.inFlight > 0 || p.mapping > 0 || p.acking {
		p.cond.Wait()
	}
	err := p.fatalErr
	if repanic && err != nil {
		p.fatalErr = nil
	}
	p.mu.Unlock()

	if repanic && err != nil {
		panic(err)
	}
	return err
}
