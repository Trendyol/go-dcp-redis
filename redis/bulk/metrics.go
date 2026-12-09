package bulk

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	goredis "github.com/redis/go-redis/v9"
)

const (
	defaultTargetLabel      = "default"
	overflowTargetLabel     = "__other__"
	maxTrackedCommandLabels = 1000
	latencyHistogramBuckets = 14
)

type flushReason uint8

const (
	flushReasonSize flushReason = iota
	flushReasonBytes
	flushReasonBatchEnd
	flushReasonTicker
	flushReasonShutdown
)

const (
	errReasonOOM         = "oom"
	errReasonBusy        = "busy"
	errReasonLoading     = "loading"
	errReasonTryAgain    = "tryagain"
	errReasonClusterDown = "clusterdown"
	errReasonMasterDown  = "masterdown"
	errReasonReadOnly    = "readonly"
	errReasonTimeout     = "timeout"
	errReasonNetwork     = "network"
	errReasonCanceled    = "canceled"
	errReasonOther       = "other"
	cmdResultSuccess     = "success"
	cmdResultError       = "error"
)

var latencyBucketBounds = [latencyHistogramBuckets]float64{
	0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

type latencyHistogram struct {
	buckets [latencyHistogramBuckets]atomic.Uint64
	count   atomic.Uint64
	sumNs   atomic.Uint64
}

func (h *latencyHistogram) observe(d time.Duration) {
	if d < 0 {
		d = 0
	}
	sec := d.Seconds()
	h.count.Add(1)
	h.sumNs.Add(uint64(d.Nanoseconds()))
	for i, bound := range latencyBucketBounds {
		if sec <= bound {
			h.buckets[i].Add(1)
		}
	}
}

// HistogramSnapshot captures an immutable Prometheus histogram snapshot.
type HistogramSnapshot struct {
	Buckets map[float64]uint64
	Count   uint64
	Sum     float64
}

func (h *latencyHistogram) snapshot() HistogramSnapshot {
	buckets := make(map[float64]uint64, latencyHistogramBuckets)
	var cum uint64
	for i, bound := range latencyBucketBounds {
		v := h.buckets[i].Load()
		if v > cum {
			cum = v
		}
		buckets[bound] = cum
	}
	cnt := h.count.Load()
	if cum > cnt {
		cnt = cum
	}
	return HistogramSnapshot{
		Buckets: buckets,
		Count:   cnt,
		Sum:     float64(h.sumNs.Load()) / 1e9,
	}
}

// Metric retains the legacy exported metrics snapshot struct.
type Metric struct {
	ProcessLatencyMs            int64
	BulkRequestProcessLatencyMs int64
	BulkRequestSize             int64
	RetriedCommands             int64
}

// PoolStatsSnapshot captures go-redis connection pool metrics for one named Redis target.
type PoolStatsSnapshot struct {
	Instance   string
	TotalConns uint32
	IdleConns  uint32
	StaleConns uint32
	Timeouts   uint32
}

// CommandMetric represents one labeled series of redis_connector_command_total.
type CommandMetric struct {
	Result    string
	Operation string
	Target    string
	Count     int64
}

type commandMetricKey struct {
	result    string
	operation string
	target    string
}

// MetricSnapshot provides a lock-free copy of all connector metrics for Prometheus collection.
type MetricSnapshot struct {
	ProcessLatencyHistogram      HistogramSnapshot
	BulkRequestDurationHistogram HistogramSnapshot
	MapperDurationHistogram      HistogramSnapshot
	Commands                     []CommandMetric
	Pools                        []PoolStatsSnapshot
	ProcessLatencyMs             int64
	BulkRequestProcessLatencyMs  int64
	MapperLatencyMs              int64
	BulkRequestSize              int64
	BulkRequestByteSize          int64
	BatchInFlight                int64
	PipelinePendingAcks          int64
	RetriedCommands              int64
	LastFlushTimestampSec        float64
	BulkRequestSuccessTotal      uint64
	BulkRequestErrorTotal        uint64
	BatchFlushSizeTotal          uint64
	BatchFlushBytesTotal         uint64
	BatchFlushBatchEndTotal      uint64
	BatchFlushTickerTotal        uint64
	BatchFlushShutdownTotal      uint64
	ErrorOOMTotal                uint64
	ErrorBusyTotal               uint64
	ErrorLoadingTotal            uint64
	ErrorTryAgainTotal           uint64
	ErrorClusterDownTotal        uint64
	ErrorMasterDownTotal         uint64
	ErrorReadOnlyTotal           uint64
	ErrorTimeoutTotal            uint64
	ErrorNetworkTotal            uint64
	ErrorCanceledTotal           uint64
	ErrorOtherTotal              uint64
	EventSkippedTotal            uint64
	PipelineSlotWaitTotal        uint64
	PipelineKeyConflictWaitTotal uint64
}

func classifyRedisError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) {
		return errReasonCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, goredis.ErrPoolTimeout) {
		return errReasonTimeout
	}
	var redisErr goredis.Error
	if errors.As(err, &redisErr) {
		msg := redisErr.Error()
		switch {
		case hasRedisPrefix(msg, "OOM"):
			return errReasonOOM
		case hasRedisPrefix(msg, "BUSY"):
			return errReasonBusy
		case hasRedisPrefix(msg, "LOADING"):
			return errReasonLoading
		case hasRedisPrefix(msg, "TRYAGAIN"):
			return errReasonTryAgain
		case hasRedisPrefix(msg, "CLUSTERDOWN"):
			return errReasonClusterDown
		case hasRedisPrefix(msg, "MASTERDOWN"):
			return errReasonMasterDown
		case hasRedisPrefix(msg, "READONLY"):
			return errReasonReadOnly
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errReasonNetwork
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return errReasonTimeout
		}
		return errReasonNetwork
	}
	return errReasonOther
}

func hasRedisPrefix(msg, prefix string) bool {
	return msg == prefix || strings.HasPrefix(msg, prefix+" ")
}

func (b *Bulk) recordFlushReason(r flushReason) {
	switch r {
	case flushReasonSize:
		b.batchFlushSizeTotal.Add(1)
	case flushReasonBytes:
		b.batchFlushBytesTotal.Add(1)
	case flushReasonBatchEnd:
		b.batchFlushBatchEndTotal.Add(1)
	case flushReasonTicker:
		b.batchFlushTickerTotal.Add(1)
	case flushReasonShutdown:
		b.batchFlushShutdownTotal.Add(1)
	}
}

func (b *Bulk) recordCommandError(reason string) {
	switch reason {
	case errReasonOOM:
		b.errOOMTotal.Add(1)
	case errReasonBusy:
		b.errBusyTotal.Add(1)
	case errReasonLoading:
		b.errLoadingTotal.Add(1)
	case errReasonTryAgain:
		b.errTryAgainTotal.Add(1)
	case errReasonClusterDown:
		b.errClusterDownTotal.Add(1)
	case errReasonMasterDown:
		b.errMasterDownTotal.Add(1)
	case errReasonReadOnly:
		b.errReadOnlyTotal.Add(1)
	case errReasonTimeout:
		b.errTimeoutTotal.Add(1)
	case errReasonNetwork:
		b.errNetworkTotal.Add(1)
	case errReasonCanceled:
		b.errCanceledTotal.Add(1)
	default:
		b.errOtherTotal.Add(1)
	}
}

func (b *Bulk) recordGroupCommands(target string, cmds []*redis.Command, errs []error) {
	if len(cmds) == 0 {
		return
	}
	if target == "" {
		target = defaultTargetLabel
	}
	b.metricMu.Lock()
	defer b.metricMu.Unlock()
	if b.commandCounters == nil {
		b.commandCounters = make(map[commandMetricKey]int64)
	}
	for i, cmd := range cmds {
		if cmd == nil {
			continue
		}
		op := strings.ToUpper(cmd.Operation)
		if op == "" {
			op = "UNKNOWN"
		}
		res := cmdResultSuccess
		if i < len(errs) && errs[i] != nil {
			res = cmdResultError
		}
		k := commandMetricKey{result: res, operation: op, target: target}
		if _, exists := b.commandCounters[k]; !exists && len(b.commandCounters) >= maxTrackedCommandLabels {
			k.target = overflowTargetLabel
		}
		b.commandCounters[k]++
	}
}

func (b *Bulk) recordBatchCompletion(dur time.Duration, eventTime time.Time, count int, byteSize int64, hadErr bool) {
	if dur < 0 {
		dur = 0
	}
	b.bulkDurationHist.observe(dur)
	b.bulkRequestProcessLatencyMs.Store(dur.Milliseconds())
	b.bulkRequestSize.Store(int64(count))
	b.bulkRequestByteSize.Store(byteSize)

	if hadErr {
		b.bulkRequestErrorTotal.Add(1)
	} else {
		b.bulkRequestSuccessTotal.Add(1)
		b.lastFlushTimeUnixNano.Store(time.Now().UnixNano())
	}

	if !eventTime.IsZero() {
		lat := time.Since(eventTime)
		if lat < 0 {
			lat = 0
		}
		b.processLatencyHist.observe(lat)
		b.processLatencyMs.Store(lat.Milliseconds())
	}
}

// RecordMapperDuration observes micro-batch mapper duration and updates the ms gauge.
func (b *Bulk) RecordMapperDuration(d time.Duration) {
	if b == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	b.mapperDurationHist.observe(d)
	b.mapperLatencyMs.Store(d.Milliseconds())
}

// RecordSkippedEvents increments the counter for DCP events skipped by the mapper or unknown kinds.
func (b *Bulk) RecordSkippedEvents(skipped uint64) {
	if b == nil || skipped == 0 {
		return
	}
	b.eventSkippedTotal.Add(skipped)
}

// GetMapperLatencyMs returns the latest mapper execution time in milliseconds.
func (b *Bulk) GetMapperLatencyMs() int64 {
	if b == nil {
		return 0
	}
	return b.mapperLatencyMs.Load()
}

// GetMetric returns a thread-safe snapshot of the legacy Metric gauges and counter.
func (b *Bulk) GetMetric() *Metric {
	if b == nil {
		return &Metric{}
	}
	return &Metric{
		ProcessLatencyMs:            b.processLatencyMs.Load(),
		BulkRequestProcessLatencyMs: b.bulkRequestProcessLatencyMs.Load(),
		BulkRequestSize:             b.bulkRequestSize.Load(),
		RetriedCommands:             b.retriedCommands.Load(),
	}
}

// SnapshotMetrics copies all connector metrics safely without holding locks during Prometheus emission.
func (b *Bulk) SnapshotMetrics() MetricSnapshot {
	var snap MetricSnapshot
	if b == nil {
		return snap
	}
	snap.ProcessLatencyMs = b.processLatencyMs.Load()
	snap.ProcessLatencyHistogram = b.processLatencyHist.snapshot()
	snap.BulkRequestProcessLatencyMs = b.bulkRequestProcessLatencyMs.Load()
	snap.BulkRequestDurationHistogram = b.bulkDurationHist.snapshot()
	snap.MapperLatencyMs = b.mapperLatencyMs.Load()
	snap.MapperDurationHistogram = b.mapperDurationHist.snapshot()
	snap.BulkRequestSize = b.bulkRequestSize.Load()
	snap.BulkRequestByteSize = b.bulkRequestByteSize.Load()
	snap.BatchInFlight = b.batchInFlight.Load()
	snap.RetriedCommands = b.retriedCommands.Load()
	if ns := b.lastFlushTimeUnixNano.Load(); ns > 0 {
		snap.LastFlushTimestampSec = math.Max(0, float64(ns)/1e9)
	}

	snap.BulkRequestSuccessTotal = b.bulkRequestSuccessTotal.Load()
	snap.BulkRequestErrorTotal = b.bulkRequestErrorTotal.Load()
	snap.BatchFlushSizeTotal = b.batchFlushSizeTotal.Load()
	snap.BatchFlushBytesTotal = b.batchFlushBytesTotal.Load()
	snap.BatchFlushBatchEndTotal = b.batchFlushBatchEndTotal.Load()
	snap.BatchFlushTickerTotal = b.batchFlushTickerTotal.Load()
	snap.BatchFlushShutdownTotal = b.batchFlushShutdownTotal.Load()
	snap.ErrorOOMTotal = b.errOOMTotal.Load()
	snap.ErrorBusyTotal = b.errBusyTotal.Load()
	snap.ErrorLoadingTotal = b.errLoadingTotal.Load()
	snap.ErrorTryAgainTotal = b.errTryAgainTotal.Load()
	snap.ErrorClusterDownTotal = b.errClusterDownTotal.Load()
	snap.ErrorMasterDownTotal = b.errMasterDownTotal.Load()
	snap.ErrorReadOnlyTotal = b.errReadOnlyTotal.Load()
	snap.ErrorTimeoutTotal = b.errTimeoutTotal.Load()
	snap.ErrorNetworkTotal = b.errNetworkTotal.Load()
	snap.ErrorCanceledTotal = b.errCanceledTotal.Load()
	snap.ErrorOtherTotal = b.errOtherTotal.Load()
	snap.EventSkippedTotal = b.eventSkippedTotal.Load()

	if b.pipeline != nil {
		snap.PipelinePendingAcks = int64(b.pipeline.pendingCount())
		snap.PipelineSlotWaitTotal = b.pipeline.slotWaitTotal.Load()
		snap.PipelineKeyConflictWaitTotal = b.pipeline.keyConflictWaitTotal.Load()
	}

	b.metricMu.Lock()
	if len(b.commandCounters) > 0 {
		snap.Commands = make([]CommandMetric, 0, len(b.commandCounters))
		for k, v := range b.commandCounters {
			snap.Commands = append(snap.Commands, CommandMetric{
				Result:    k.result,
				Operation: k.operation,
				Target:    k.target,
				Count:     v,
			})
		}
	}
	b.metricMu.Unlock()

	sort.Slice(snap.Commands, func(i, j int) bool {
		if snap.Commands[i].Target != snap.Commands[j].Target {
			return snap.Commands[i].Target < snap.Commands[j].Target
		}
		if snap.Commands[i].Operation != snap.Commands[j].Operation {
			return snap.Commands[i].Operation < snap.Commands[j].Operation
		}
		return snap.Commands[i].Result < snap.Commands[j].Result
	})

	snap.Pools = b.snapshotPools()
	return snap
}

func (b *Bulk) snapshotPools() []PoolStatsSnapshot {
	var pools []PoolStatsSnapshot
	appendPool := func(name string, c client.RedisClient) {
		if c == nil {
			return
		}
		provider, ok := c.(client.PoolStatsProvider)
		if !ok {
			return
		}
		st := provider.PoolStats()
		if st == nil {
			return
		}
		pools = append(pools, PoolStatsSnapshot{
			Instance:   name,
			TotalConns: st.TotalConns,
			IdleConns:  st.IdleConns,
			StaleConns: st.StaleConns,
			Timeouts:   st.Timeouts,
		})
	}
	appendPool(defaultTargetLabel, b.redisClient)
	if len(b.instanceClients) > 0 {
		names := make([]string, 0, len(b.instanceClients))
		for name := range b.instanceClients {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			appendPool(name, b.instanceClients[name])
		}
	}
	return pools
}
