package bulk

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

const (
	defaultRetryMinBackoff = 5 * time.Millisecond
	// defaultRetryBackpressureMaxCap caps the backoff of pure server back-pressure errors
	// (OOM, BUSY, TRYAGAIN) so a write resumes quickly once memory is freed. With the default
	// 30 retries this still tolerates ~23s of continuous back-pressure.
	defaultRetryBackpressureMaxCap = time.Second
	defaultRetryMaxBackoff         = 3 * time.Second
	defaultShutdownDrainTimeout    = 15 * time.Second
)

// Options supplies optional hooks and injected clients when building a Bulk processor.
type Options struct {
	SinkResponseHandler SinkResponseHandler
	Client              client.RedisClient
	InstanceClients     map[string]client.RedisClient
}

type item struct {
	client client.RedisClient
	target string
	cmd    *redis.Command
}

// Bulk batches, orders, retries, and pipelines Redis write commands with strict per-(instance, key)
// ordering and FIFO DCP offset acknowledgment.
type Bulk struct {
	reqCtx              context.Context
	reqCancel           context.CancelFunc
	redisClient         client.RedisClient
	instanceClients     map[string]client.RedisClient
	collectionClients   map[string]client.RedisClient
	collectionTargets   map[string]string
	sinkResponseHandler SinkResponseHandler
	pipeline            *bulkPipeline
	dcpCheckpointCommit func()
	fatal               func(error)
	batchTicker         *time.Ticker
	cond                *sync.Cond
	tickerStop          chan struct{}
	flusherDone         chan struct{}
	pending             []item
	pendingAcks         []func()
	spare               []item
	commandCounters     map[commandMetricKey]int64
	processLatencyHist  latencyHistogram
	bulkDurationHist    latencyHistogram
	mapperDurationHist  latencyHistogram

	processLatencyMs            atomic.Int64
	bulkRequestProcessLatencyMs atomic.Int64
	mapperLatencyMs             atomic.Int64
	bulkRequestSize             atomic.Int64
	bulkRequestByteSize         atomic.Int64
	batchInFlight               atomic.Int64
	retriedCommands             atomic.Int64
	lastFlushTimeUnixNano       atomic.Int64
	bulkRequestSuccessTotal     atomic.Uint64
	bulkRequestErrorTotal       atomic.Uint64
	batchFlushSizeTotal         atomic.Uint64
	batchFlushBytesTotal        atomic.Uint64
	batchFlushBatchEndTotal     atomic.Uint64
	batchFlushTickerTotal       atomic.Uint64
	batchFlushShutdownTotal     atomic.Uint64
	errOOMTotal                 atomic.Uint64
	errBusyTotal                atomic.Uint64
	errLoadingTotal             atomic.Uint64
	errTryAgainTotal            atomic.Uint64
	errClusterDownTotal         atomic.Uint64
	errMasterDownTotal          atomic.Uint64
	errReadOnlyTotal            atomic.Uint64
	errTimeoutTotal             atomic.Uint64
	errNetworkTotal             atomic.Uint64
	errCanceledTotal            atomic.Uint64
	errOtherTotal               atomic.Uint64
	eventSkippedTotal           atomic.Uint64

	mu                   sync.Mutex
	flushLock            sync.Mutex
	commitMu             sync.Mutex
	metricMu             sync.Mutex
	syncFatalMu          sync.Mutex
	syncFatal            any
	flusherDoneOnce      sync.Once
	flusherRunning       atomic.Bool
	closeOnce            sync.Once
	pendingBytes         int
	batchSizeLimit       int
	batchByteSizeLimit   int
	concurrentRequest    int
	maxRetries           int
	batchTickerDuration  time.Duration
	requestTimeout       time.Duration
	retryMinBackoff      time.Duration
	retryMaxBackoff      time.Duration
	shutdownDrainTimeout time.Duration
	hasUncommittedAcks   atomic.Bool
	forceCommit          atomic.Bool
	stopping             atomic.Bool
	shuttingDown         atomic.Bool
	explicitClose        atomic.Bool
	syncCanceled         atomic.Bool
	closing              atomic.Bool
	inflight             bool
	committing           bool
	isDcpRebalancing     bool
	closed               bool
	started              bool
	flusherStarted       bool
	tickerStopClosed     bool
	finiteMode           bool
	manualCommit         bool
	ownsDefaultClient    bool
	ownsInstanceClients  bool
}

// NewBulk creates a Bulk processor preserving the original constructor signature.
func NewBulk(cfg *config.Connector, dcpCheckpointCommit func()) (*Bulk, error) {
	return NewBulkWithOptions(cfg, dcpCheckpointCommit, Options{})
}

// NewBulkWithOptions creates a Bulk processor with optional SinkResponseHandler and injected Redis clients.
func NewBulkWithOptions(cfg *config.Connector, dcpCheckpointCommit func(), opts Options) (*Bulk, error) {
	if cfg == nil {
		return nil, errors.New("redis bulk: config cannot be nil")
	}
	cloned := cfg.Clone()
	cloned.ApplyDefaults()

	if opts.Client == nil {
		if err := cloned.Redis.Validate(); err != nil {
			return nil, err
		}
	} else if err := cloned.Redis.ValidateRuntime(); err != nil {
		return nil, err
	}

	c := opts.Client
	ownsDefault := false
	if c == nil && cloned.Redis.HasAddress() {
		var err error
		c, err = client.NewRedisClient(cloned.Redis)
		if err != nil {
			return nil, err
		}
		ownsDefault = true
	}

	instanceClients := opts.InstanceClients
	ownsInstances := false
	if instanceClients == nil && len(cloned.Redis.Instances) > 0 {
		var err error
		instanceClients, err = newInstanceClients(cloned.Redis.Instances)
		if err != nil {
			if ownsDefault && c != nil {
				_ = c.Close()
			}
			return nil, err
		}
		ownsInstances = true
	}

	reqCtx, reqCancel := context.WithCancel(context.Background())
	if initHandler, ok := opts.SinkResponseHandler.(SinkResponseHandlerInitializer); ok {
		if err := initHandler.OnInit(&SinkResponseHandlerInitContext{
			Context:         reqCtx,
			Client:          c,
			InstanceClients: instanceClients,
			Config:          cloned.Redis.Clone(),
		}); err != nil {
			reqCancel()
			if ownsDefault && c != nil {
				_ = c.Close()
			}
			if ownsInstances {
				for _, ic := range instanceClients {
					_ = ic.Close()
				}
			}
			return nil, err
		}
	}

	b := newBulkWithConfig(reqCtx, cloned, c, instanceClients, dcpCheckpointCommit, opts.SinkResponseHandler, reqCancel)
	b.ownsDefaultClient = ownsDefault
	b.ownsInstanceClients = ownsInstances
	return b, nil
}

// newBulk builds a Bulk without connecting (used by unit tests).
func newBulk(
	cfg config.Redis,
	c client.RedisClient,
	instanceClients map[string]client.RedisClient,
	dcpCheckpointCommit func(),
) *Bulk {
	reqCtx, reqCancel := context.WithCancel(context.Background())
	full := &config.Connector{Redis: cfg.Clone()}
	full.Dcp.Checkpoint.Type = "manual"
	return newBulkWithConfig(reqCtx, full, c, instanceClients, dcpCheckpointCommit, nil, reqCancel)
}

func newBulkWithConfig(
	reqCtx context.Context,
	cfg *config.Connector,
	c client.RedisClient,
	instanceClients map[string]client.RedisClient,
	dcpCheckpointCommit func(),
	sinkHandler SinkResponseHandler,
	reqCancel context.CancelFunc,
) *Bulk {
	rCfg := cfg.Redis
	tickerDuration := rCfg.BatchTickerDuration
	if tickerDuration <= 0 {
		tickerDuration = config.DefaultBatchTickerDuration
	}
	batchSizeLimit := rCfg.BatchSizeLimit
	if batchSizeLimit <= 0 {
		batchSizeLimit = config.DefaultBatchSizeLimit
	}
	maxRetries := rCfg.MaxRetries
	switch {
	case maxRetries == 0:
		maxRetries = config.DefaultMaxRetries
	case maxRetries < 0:
		maxRetries = 0
	}
	conc := rCfg.ConcurrentRequest
	if conc <= 0 {
		conc = config.DefaultConcurrentRequest
	}
	reqTimeout := rCfg.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = config.DefaultRequestTimeout
	}

	collClients, collTargets := buildCollectionRouting(rCfg.CollectionKeyMapping, instanceClients)
	b := &Bulk{
		reqCtx:               reqCtx,
		reqCancel:            reqCancel,
		redisClient:          c,
		instanceClients:      instanceClients,
		collectionClients:    collClients,
		collectionTargets:    collTargets,
		sinkResponseHandler:  sinkHandler,
		dcpCheckpointCommit:  dcpCheckpointCommit,
		fatal:                defaultFatal,
		tickerStop:           make(chan struct{}),
		flusherDone:          make(chan struct{}),
		commandCounters:      make(map[commandMetricKey]int64),
		batchSizeLimit:       batchSizeLimit,
		batchByteSizeLimit:   rCfg.BatchByteSizeLimitBytes(),
		concurrentRequest:    conc,
		maxRetries:           maxRetries,
		batchTickerDuration:  tickerDuration,
		requestTimeout:       reqTimeout,
		retryMinBackoff:      defaultRetryMinBackoff,
		retryMaxBackoff:      defaultRetryMaxBackoff,
		shutdownDrainTimeout: defaultShutdownDrainTimeout,
		finiteMode:           cfg.Dcp.Dcp.Mode == dcpConfig.DcpModeFinite,
		manualCommit:         strings.EqualFold(strings.TrimSpace(cfg.Dcp.Checkpoint.Type), "manual"),
		ownsDefaultClient:    true,
		ownsInstanceClients:  true,
	}
	b.cond = sync.NewCond(&b.mu)
	if conc > 1 {
		b.pipeline = newBulkPipeline(conc, batchSizeLimit)
	}
	return b
}

func defaultFatal(err error) {
	logger.Log.Error("error while executing redis commands", "error", config.SanitizeCredentialsInText(err.Error()))
	panic(err)
}

func newInstanceClients(instances map[string]config.RedisInstance) (map[string]client.RedisClient, error) {
	clients := make(map[string]client.RedisClient, len(instances))
	for name, instance := range instances {
		c, err := client.NewInstanceClient(instance)
		if err != nil {
			for _, opened := range clients {
				_ = opened.Close()
			}
			return nil, fmt.Errorf("redis instance %q: %w", name, err)
		}
		clients[name] = c
	}
	return clients, nil
}

func buildCollectionClients(
	mappings []config.CollectionKeyMapping,
	instanceClients map[string]client.RedisClient,
) map[string]client.RedisClient {
	clients, _ := buildCollectionRouting(mappings, instanceClients)
	return clients
}

func buildCollectionRouting(
	mappings []config.CollectionKeyMapping,
	instanceClients map[string]client.RedisClient,
) (map[string]client.RedisClient, map[string]string) {
	clients := make(map[string]client.RedisClient)
	targets := make(map[string]string)
	for _, mapping := range mappings {
		if mapping.Target == "" {
			continue
		}
		if c, ok := instanceClients[mapping.Target]; ok {
			clients[mapping.Collection] = c
			targets[mapping.Collection] = mapping.Target
		}
	}
	return clients, targets
}

func (b *Bulk) isClosed() bool {
	return b == nil || b.closing.Load()
}

// IsClosed reports whether Close has been initiated.
func (b *Bulk) IsClosed() bool {
	return b.isClosed()
}

// IsShuttingDown reports whether shutdown has begun.
func (b *Bulk) IsShuttingDown() bool {
	return b != nil && b.shuttingDown.Load()
}

// IsStopping reports whether the DCP stream is stopping.
func (b *Bulk) IsStopping() bool {
	return b != nil && b.stopping.Load()
}

// SetStopping toggles the stream-stopping flag used by DcpEventHandler.
func (b *Bulk) SetStopping(v bool) {
	if b != nil {
		b.stopping.Store(v)
	}
}

// MarkShuttingDown marks the bulk processor as entering graceful shutdown.
func (b *Bulk) MarkShuttingDown() {
	if b != nil {
		b.shuttingDown.Store(true)
	}
}

// MarkExplicitClose distinguishes explicit Close() calls from finite-mode natural completion.
func (b *Bulk) MarkExplicitClose() {
	if b != nil {
		b.explicitClose.Store(true)
	}
}

// SetForceCommit toggles synchronous pipeline draining during rebalance and shutdown.
func (b *Bulk) SetForceCommit(v bool) {
	if b != nil {
		b.forceCommit.Store(v)
	}
}

func (b *Bulk) isForceCommit() bool {
	return b != nil && b.forceCommit.Load()
}

// Cancel cancels in-flight Redis pipelines and retry backoffs (e.g. on bounded shutdown timeout).
func (b *Bulk) Cancel() {
	if b == nil {
		return
	}
	b.syncCanceled.Store(true)
	if b.reqCancel != nil {
		b.reqCancel()
	}
	if b.pipeline != nil {
		b.pipeline.wake()
	}
	b.mu.Lock()
	b.cond.Broadcast()
	b.mu.Unlock()
}

func (b *Bulk) isShutdownCancellation(err error) bool {
	if err == nil {
		return false
	}
	if b.reqCtx != nil && b.reqCtx.Err() != nil {
		if b.finiteMode && !b.explicitClose.Load() {
			return false
		}
		return true
	}
	if errors.Is(err, context.Canceled) {
		return b.IsShuttingDown() || b.IsStopping() || b.isClosed()
	}
	if errors.Is(err, context.DeadlineExceeded) && b.IsShuttingDown() {
		return !b.finiteMode || b.explicitClose.Load()
	}
	return false
}

func (b *Bulk) latchSyncFatal(v any) {
	b.syncFatalMu.Lock()
	if b.syncFatal == nil {
		b.syncFatal = v
	}
	b.syncFatalMu.Unlock()
}

func (b *Bulk) peekSyncFatal() any {
	b.syncFatalMu.Lock()
	v := b.syncFatal
	b.syncFatalMu.Unlock()
	return v
}

func (b *Bulk) takeSyncFatal() any {
	b.syncFatalMu.Lock()
	v := b.syncFatal
	b.syncFatal = nil
	b.syncFatalMu.Unlock()
	return v
}

func (b *Bulk) hasFatalErr() bool {
	if b.peekSyncFatal() != nil {
		return true
	}
	return b.pipeline != nil && b.pipeline.peekFatalErr() != nil
}

func (b *Bulk) wasCanceled() bool {
	if b.syncCanceled.Load() {
		return true
	}
	return b.pipeline != nil && b.pipeline.isCanceled()
}

// TakeFatalErr consumes and returns any latched fatal error from sync or pipelined flushes.
func (b *Bulk) TakeFatalErr() any {
	if b == nil {
		return nil
	}
	if sf := b.takeSyncFatal(); sf != nil {
		return sf
	}
	if b.pipeline != nil {
		return b.pipeline.takeFatalErr()
	}
	return nil
}

func (b *Bulk) commitAfterAck(commitFn func()) {
	if !b.manualCommit {
		return
	}
	b.hasUncommittedAcks.Store(true)
	b.runCommit(commitFn)
}

// FlushPendingCommit commits acknowledged checkpoints in manual checkpoint mode.
func (b *Bulk) FlushPendingCommit() {
	if b == nil || !b.manualCommit || b.hasFatalErr() || b.wasCanceled() {
		return
	}
	if !b.hasUncommittedAcks.Load() {
		return
	}
	b.runCommit(b.dcpCheckpointCommit)
}

func (b *Bulk) runCommit(commitFn func()) {
	if !b.manualCommit {
		return
	}
	fn := commitFn
	if fn == nil {
		fn = b.dcpCheckpointCommit
	}
	if fn == nil {
		return
	}
	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	if b.hasFatalErr() || b.wasCanceled() {
		return
	}
	if !b.hasUncommittedAcks.Swap(false) {
		return
	}
	fn()
}

// Drain waits for all in-flight pipelined batches and re-panics any latched fatal error.
func (b *Bulk) Drain() {
	if b == nil {
		return
	}
	if b.pipeline != nil {
		b.pipeline.drain(true)
	}
	if sf := b.takeSyncFatal(); sf != nil {
		panic(sf)
	}
}

// DrainErr waits for in-flight batches without panicking, keeping any fatal error latched.
func (b *Bulk) DrainErr() any {
	if b == nil {
		return nil
	}
	var pf any
	if b.pipeline != nil {
		pf = b.pipeline.drain(false)
	}
	if sf := b.peekSyncFatal(); sf != nil {
		return sf
	}
	return pf
}

// StartBulk runs the legacy periodic checkpoint commit loop for callers using AddActions directly.
func (b *Bulk) StartBulk() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.started = true
	ticker := time.NewTicker(b.batchTickerDuration)
	b.batchTicker = ticker
	stopCh := b.tickerStop
	b.mu.Unlock()

	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			b.commit()
		}
	}
}

func (b *Bulk) commit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.isDcpRebalancing || b.closed {
		return
	}
	b.committing = true
	for (len(b.pending) > 0 || b.inflight) && !b.isDcpRebalancing && !b.closed {
		b.cond.Wait()
	}
	if !b.isDcpRebalancing && !b.closed && b.dcpCheckpointCommit != nil {
		b.dcpCheckpointCommit()
	}
	b.committing = false
	b.cond.Broadcast()
}

// Close drains pending and in-flight Redis batches within a bounded timeout, commits pending
// manual checkpoints, stops legacy loops, and closes owned Redis clients and handlers.
func (b *Bulk) Close() {
	if b == nil {
		return
	}
	b.closeOnce.Do(func() {
		b.MarkShuttingDown()
		b.closing.Store(true)

		drainTimeout := b.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultShutdownDrainTimeout
		}
		timer := time.AfterFunc(drainTimeout, b.Cancel)
		defer timer.Stop()

		b.mu.Lock()
		b.isDcpRebalancing = true
		b.closed = true
		flusherRunning := b.flusherStarted || b.flusherRunning.Load()
		if b.batchTicker != nil {
			b.batchTicker.Stop()
		}
		if !b.tickerStopClosed {
			close(b.tickerStop)
			b.tickerStopClosed = true
		}
		b.cond.Broadcast()
		b.mu.Unlock()

		if flusherRunning {
			<-b.flusherDone
		}
		if b.pipeline != nil {
			b.pipeline.wake()
			b.pipeline.drain(false)
		}
		b.FlushPendingCommit()

		if closer, ok := b.sinkResponseHandler.(SinkResponseHandlerCloser); ok {
			closer.Close()
		}
		if b.ownsDefaultClient && b.redisClient != nil {
			_ = b.redisClient.Close()
		}
		if b.ownsInstanceClients {
			for _, c := range b.instanceClients {
				_ = c.Close()
			}
		}
		if b.reqCancel != nil {
			b.reqCancel()
		}
	})
}

func (b *Bulk) ensureFlusherStartedLocked() {
	if b.flusherStarted || b.flusherRunning.Load() || b.closed {
		return
	}
	b.flusherStarted = true
	go b.runFlusher()
}

func (b *Bulk) resolveItemTarget(scopeName, collectionName string, cmd *redis.Command) (client.RedisClient, string) {
	if cmd != nil && cmd.Target != "" {
		if c, ok := b.instanceClients[cmd.Target]; ok {
			return c, cmd.Target
		}
	}
	if scopeName != "" && collectionName != "" {
		qualified := scopeName + "." + collectionName
		if c, ok := b.collectionClients[qualified]; ok {
			return c, b.collectionTargets[qualified]
		}
	}
	if c, ok := b.collectionClients[collectionName]; ok {
		return c, b.collectionTargets[collectionName]
	}
	return b.redisClient, defaultTargetLabel
}

// AddActions buffers commands for the legacy single-event Listener API.
// Unlike v0.0.6, ctx.Ack() is deferred until AFTER the Redis pipeline write succeeds.
func (b *Bulk) AddActions(ctx *models.ListenerContext, eventTime time.Time, collectionName string, actions []redis.Model) {
	if b == nil || b.isClosed() {
		return
	}
	items := make([]item, 0, len(actions))
	size := 0
	for _, action := range actions {
		if action == nil {
			continue
		}
		cmd := action.Convert()
		if cmd == nil {
			continue
		}
		c, target := b.resolveItemTarget("", collectionName, cmd)
		items = append(items, item{client: c, target: target, cmd: cmd})
		size += estimateSize(cmd)
	}

	b.mu.Lock()
	b.ensureFlusherStartedLocked()
	for !b.isDcpRebalancing && (b.committing || b.isFullLocked(len(items), size)) {
		b.cond.Wait()
	}
	if b.isDcpRebalancing {
		b.mu.Unlock()
		logger.Log.Warn("could not add new message to batch while rebalancing")
		return
	}
	b.pending = append(b.pending, items...)
	b.pendingBytes += size
	if ctx != nil && ctx.Ack != nil {
		b.pendingAcks = append(b.pendingAcks, ctx.Ack)
	}
	b.cond.Broadcast()
	b.mu.Unlock()

	if !eventTime.IsZero() {
		b.processLatencyMs.Store(time.Since(eventTime).Milliseconds())
	}
}

func (b *Bulk) isFullLocked(n, size int) bool {
	if len(b.pending) == 0 {
		return false
	}
	return len(b.pending)+n > b.batchSizeLimit || b.pendingBytes+size > b.batchByteSizeLimit
}

func (b *Bulk) waitDrainedLocked() {
	for len(b.pending) > 0 || b.inflight {
		b.cond.Wait()
	}
}

func (b *Bulk) runFlusher() {
	if !b.flusherRunning.CompareAndSwap(false, true) {
		return
	}
	defer b.flusherDoneOnce.Do(func() { close(b.flusherDone) })
	for {
		b.mu.Lock()
		for len(b.pending) == 0 && !b.closed {
			b.cond.Wait()
		}
		if len(b.pending) == 0 {
			b.mu.Unlock()
			return
		}
		batch := b.pending
		acks := append([]func(){}, b.pendingAcks...)
		b.pending = b.spare[:0]
		clear(b.pendingAcks)
		b.pendingAcks = b.pendingAcks[:0]
		b.spare = nil
		b.pendingBytes = 0
		b.inflight = true
		b.cond.Broadcast()
		b.mu.Unlock()

		err := b.flushBatch(batch)
		if err != nil {
			if !b.isShutdownCancellation(err) {
				b.fatal(err)
			}
		} else {
			for _, ack := range acks {
				ack()
			}
		}

		clear(batch)
		b.mu.Lock()
		b.spare = batch[:0]
		b.inflight = false
		b.cond.Broadcast()
		b.mu.Unlock()
	}
}

// PrepareStartRebalancing drains pending legacy actions and commits checkpoints when started.
func (b *Bulk) PrepareStartRebalancing() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.isDcpRebalancing = true
	b.cond.Broadcast()
	b.waitDrainedLocked()
	started := b.started
	b.mu.Unlock()

	if started && b.dcpCheckpointCommit != nil {
		b.dcpCheckpointCommit()
	}
}

// PrepareEndRebalancing resumes legacy action buffering after rebalance finishes.
func (b *Bulk) PrepareEndRebalancing() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.isDcpRebalancing = false
	b.cond.Broadcast()
}

func (b *Bulk) resolveOrderingKey(target string, cmd *redis.Command) string {
	if cmd == nil || cmd.Key == "" {
		return ""
	}
	return target + "\x00" + cmd.Key
}

func (b *Bulk) preAppendFlushReason(curLen int, curBytes, nextBytes int64) (flushReason, bool) {
	if curLen == 0 {
		return 0, false
	}
	if curLen >= b.batchSizeLimit {
		return flushReasonSize, true
	}
	if b.batchByteSizeLimit > 0 && curBytes+nextBytes > int64(b.batchByteSizeLimit) {
		return flushReasonBytes, true
	}
	return 0, false
}

func (b *Bulk) postAppendFlushReason(curLen int, curBytes int64) (flushReason, bool) {
	if curLen >= b.batchSizeLimit {
		return flushReasonSize, true
	}
	if b.batchByteSizeLimit > 0 && curBytes >= int64(b.batchByteSizeLimit) {
		return flushReasonBytes, true
	}
	return 0, false
}

// ProcessBatch maps and writes an owned go-dcp micro-batch, calling ackFn in strict FIFO order
// only after all Redis commands for the batch succeed (or are handled by SinkResponseHandler).
func (b *Bulk) ProcessBatch(
	count int,
	mapAt func(i int) (eventTime time.Time, scopeName, collectionName string, actions []redis.Model),
	ackFn func(),
	commitFn func(),
) {
	if b == nil || b.isClosed() {
		return
	}
	if b.pipeline != nil {
		b.processBatchPipelined(count, mapAt, ackFn, commitFn)
		return
	}
	b.processBatchSync(count, mapAt, ackFn, commitFn)
}

func (b *Bulk) checkSyncFatalOrHalted() bool {
	if sf := b.peekSyncFatal(); sf != nil {
		if !b.IsStopping() && !b.isClosed() {
			panic(b.takeSyncFatal())
		}
		return true
	}
	return b.syncCanceled.Load() || b.isClosed()
}

func (b *Bulk) processBatchSync(
	count int,
	mapAt func(i int) (time.Time, string, string, []redis.Model),
	ackFn func(),
	commitFn func(),
) {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.checkSyncFatalOrHalted() {
		return
	}

	chunk := make([]item, 0, min(max(count, 16), b.batchSizeLimit))
	var chunkBytes int64
	var latestEv time.Time

	flushChunk := func(reason flushReason) bool {
		if len(chunk) == 0 {
			return true
		}
		panicVal, canceled := b.executeBatchSafe(chunk, chunkBytes, latestEv)
		b.recordFlushReason(reason)
		clear(chunk)
		chunk = chunk[:0]
		chunkBytes = 0
		latestEv = time.Time{}
		if panicVal != nil {
			b.latchSyncFatal(panicVal)
			if !b.IsStopping() && !b.isClosed() {
				panic(panicVal)
			}
			return false
		}
		if canceled {
			b.syncCanceled.Store(true)
			return false
		}
		return true
	}

	for i := range count {
		evTime, scope, coll, actions := mapAt(i)
		for _, action := range actions {
			if action == nil {
				continue
			}
			cmd := action.Convert()
			if cmd == nil {
				continue
			}
			c, target := b.resolveItemTarget(scope, coll, cmd)
			est := int64(estimateSize(cmd))
			if reason, full := b.preAppendFlushReason(len(chunk), chunkBytes, est); full {
				if !flushChunk(reason) {
					return
				}
			}
			chunk = append(chunk, item{client: c, target: target, cmd: cmd})
			chunkBytes += est
			if evTime.After(latestEv) {
				latestEv = evTime
			}
		}
	}

	if len(chunk) > 0 {
		reason := flushReasonBatchEnd
		if r, full := b.postAppendFlushReason(len(chunk), chunkBytes); full {
			reason = r
		}
		if !flushChunk(reason) {
			return
		}
	}

	if ackFn != nil {
		ackFn()
	}
	if ackFn != nil || commitFn != nil {
		b.commitAfterAck(commitFn)
	}
}

func (b *Bulk) rotateFullSlot(slot *batchSlot, nextBytes int64) (*batchSlot, bool, bool) {
	reason, full := b.preAppendFlushReason(len(slot.items), slot.byteSize, nextBytes)
	if !full {
		return slot, false, true
	}
	if !b.pipeline.submit(b, slot, nil, nil, false) {
		return nil, false, false
	}
	b.recordFlushReason(reason)
	next, ok := b.pipeline.acquireSlot(b, b.batchSizeLimit)
	return next, true, ok
}

func (b *Bulk) finalizePipelinedSlot(
	slot *batchSlot,
	submitted int,
	ackFn func(),
	commitFn func(),
	mappingActive *bool,
) {
	if len(slot.items) > 0 {
		reason := flushReasonBatchEnd
		if r, full := b.postAppendFlushReason(len(slot.items), slot.byteSize); full {
			reason = r
		}
		*mappingActive = false
		if b.pipeline.submit(b, slot, ackFn, commitFn, true) {
			b.recordFlushReason(reason)
			if b.isForceCommit() {
				b.pipeline.drain(!b.IsStopping() && !b.isClosed())
			}
		}
		return
	}

	b.pipeline.recycleSlot(slot, b.batchSizeLimit)
	if submitted > 0 || ackFn != nil || commitFn != nil {
		*mappingActive = false
		if b.pipeline.submitSkipped(b, ackFn, commitFn, true) && b.isForceCommit() {
			b.pipeline.drain(!b.IsStopping() && !b.isClosed())
		}
	}
}

func (b *Bulk) processBatchPipelined(
	count int,
	mapAt func(i int) (time.Time, string, string, []redis.Model),
	ackFn func(),
	commitFn func(),
) {
	if !b.pipeline.beginMapping(b) {
		return
	}
	mappingActive := true
	var slot *batchSlot
	defer func() {
		if slot != nil {
			b.pipeline.recycleSlot(slot, b.batchSizeLimit)
		}
		if mappingActive {
			b.pipeline.endMapping()
		}
	}()

	var ok bool
	slot, ok = b.pipeline.acquireSlot(b, b.batchSizeLimit)
	if !ok {
		return
	}

	submitted := 0
	for i := range count {
		evTime, scope, coll, actions := mapAt(i)
		for _, action := range actions {
			if action == nil {
				continue
			}
			cmd := action.Convert()
			if cmd == nil {
				continue
			}
			c, target := b.resolveItemTarget(scope, coll, cmd)
			est := int64(estimateSize(cmd))
			cur := slot
			slot = nil
			var rotated bool
			slot, rotated, ok = b.rotateFullSlot(cur, est)
			if !ok {
				return
			}
			if rotated {
				submitted++
			}
			slot.add(item{client: c, target: target, cmd: cmd}, est, b.resolveOrderingKey(target, cmd), evTime)
		}
	}

	cur := slot
	slot = nil
	b.finalizePipelinedSlot(cur, submitted, ackFn, commitFn, &mappingActive)
}

// GetRedisClient returns the default target Redis client.
func (b *Bulk) GetRedisClient() client.RedisClient {
	if b == nil {
		return nil
	}
	return b.redisClient
}

// GetRedisClientByCollection returns the collection's target client, or the default client.
func (b *Bulk) GetRedisClientByCollection(collectionName string) client.RedisClient {
	return b.GetRedisClientForScopeCollection("", collectionName)
}

// GetRedisClientForScopeCollection checks "scope.collection" first, then "collection", then default.
func (b *Bulk) GetRedisClientForScopeCollection(scopeName, collectionName string) client.RedisClient {
	if b == nil {
		return nil
	}
	if scopeName != "" && collectionName != "" {
		if c, ok := b.collectionClients[scopeName+"."+collectionName]; ok {
			return c
		}
	}
	if c, ok := b.collectionClients[collectionName]; ok {
		return c
	}
	return b.redisClient
}

func estimateSize(cmd *redis.Command) int {
	if cmd == nil {
		return 0
	}
	size := len(cmd.Operation) + len(cmd.Key) + valueSize(cmd.Value)
	for _, arg := range cmd.Args {
		size += valueSize(arg)
	}
	return size
}

func valueSize(v any) int {
	switch value := v.(type) {
	case nil:
		return 0
	case string:
		return len(value)
	case []byte:
		return len(value)
	default:
		return 8
	}
}
