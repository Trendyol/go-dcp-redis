package metric

import (
	"math"

	"github.com/Trendyol/go-dcp-redis/redis/bulk"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	RedisConnectorLatency            = "redis_connector_latency_ms"
	RedisConnectorBulkRequestLatency = "redis_connector_bulk_request_process_latency_ms"
	RedisConnectorBulkRequestSize    = "redis_connector_bulk_request_size"
	RedisConnectorRetriedCommands    = "redis_connector_retried_commands_total"
	instanceLabel                    = "instance"
)

// MetricCollector exposes 23 Redis-sink Prometheus metric families (preserving all 4 legacy
// redis_connector_* names and adding histograms, pool telemetry, and error counters without
// duplicating go-dcp metrics).
type MetricCollector struct {
	bulk *bulk.Bulk

	latencyMs                *prometheus.Desc
	latencySeconds           *prometheus.Desc
	bulkRequestLatencyMs     *prometheus.Desc
	bulkRequestDurationSec   *prometheus.Desc
	mapperLatencyMs          *prometheus.Desc
	mapperDurationSec        *prometheus.Desc
	bulkRequestSize          *prometheus.Desc
	bulkRequestByteSize      *prometheus.Desc
	batchInFlight            *prometheus.Desc
	pipelinePendingAcks      *prometheus.Desc
	lastFlushTimestampSec    *prometheus.Desc
	poolTotalConns           *prometheus.Desc
	poolIdleConns            *prometheus.Desc
	poolStaleConnsTotal      *prometheus.Desc
	poolTimeoutsTotal        *prometheus.Desc
	retriedCommandsTotal     *prometheus.Desc
	bulkRequestTotal         *prometheus.Desc
	batchFlushTotal          *prometheus.Desc
	commandErrorTotal        *prometheus.Desc
	eventSkippedTotal        *prometheus.Desc
	pipelineSlotWaitTotal    *prometheus.Desc
	pipelineKeyConflictTotal *prometheus.Desc
	commandTotal             *prometheus.Desc
}

// NewMetricCollector creates a MetricCollector for the given Bulk processor.
func NewMetricCollector(b *bulk.Bulk) *MetricCollector {
	c := &MetricCollector{bulk: b}
	c.initGaugeAndHistogramDescs()
	c.initCounterDescs()
	return c
}

func (s *MetricCollector) initGaugeAndHistogramDescs() {
	s.latencyMs = prometheus.NewDesc(
		RedisConnectorLatency,
		"Latest end-to-end connector latency from Couchbase event time to Redis batch completion in milliseconds.",
		nil, nil,
	)
	s.latencySeconds = prometheus.NewDesc(
		"redis_connector_latency_seconds",
		"Histogram of end-to-end connector latency from Couchbase event time to Redis batch completion in seconds.",
		nil, nil,
	)
	s.bulkRequestLatencyMs = prometheus.NewDesc(
		RedisConnectorBulkRequestLatency,
		"Duration of the latest Redis pipeline flush in milliseconds.",
		nil, nil,
	)
	s.bulkRequestDurationSec = prometheus.NewDesc(
		"redis_connector_bulk_request_duration_seconds",
		"Histogram of Redis pipeline flush duration in seconds.",
		nil, nil,
	)
	s.mapperLatencyMs = prometheus.NewDesc(
		"redis_connector_mapper_latency_ms",
		"Latest micro-batch mapper execution duration in milliseconds.",
		nil, nil,
	)
	s.mapperDurationSec = prometheus.NewDesc(
		"redis_connector_mapper_duration_seconds",
		"Histogram of micro-batch mapper execution duration in seconds.",
		nil, nil,
	)
	s.bulkRequestSize = prometheus.NewDesc(
		RedisConnectorBulkRequestSize,
		"Number of commands in the latest pipeline sent to Redis.",
		nil, nil,
	)
	s.bulkRequestByteSize = prometheus.NewDesc(
		"redis_connector_bulk_request_byte_size",
		"Estimated payload size in bytes of the latest pipeline sent to Redis.",
		nil, nil,
	)
	s.batchInFlight = prometheus.NewDesc(
		"redis_connector_batch_in_flight",
		"Current number of Redis pipeline flushes in flight.",
		nil, nil,
	)
	s.pipelinePendingAcks = prometheus.NewDesc(
		"redis_connector_pipeline_pending_acks",
		"Current FIFO offset acknowledgment queue depth in the concurrent pipeline.",
		nil, nil,
	)
	s.lastFlushTimestampSec = prometheus.NewDesc(
		"redis_connector_last_flush_timestamp_seconds",
		"Unix timestamp in seconds of the most recent successful Redis batch flush.",
		nil, nil,
	)
	s.poolTotalConns = prometheus.NewDesc(
		"redis_connector_pool_total_conns",
		"Current total connections in the go-redis pool per target instance.",
		[]string{instanceLabel}, nil,
	)
	s.poolIdleConns = prometheus.NewDesc(
		"redis_connector_pool_idle_conns",
		"Current idle connections in the go-redis pool per target instance.",
		[]string{instanceLabel}, nil,
	)
}

func (s *MetricCollector) initCounterDescs() {
	s.poolStaleConnsTotal = prometheus.NewDesc(
		"redis_connector_pool_stale_conns_total",
		"Total stale connections removed from the go-redis pool per target instance.",
		[]string{instanceLabel}, nil,
	)
	s.poolTimeoutsTotal = prometheus.NewDesc(
		"redis_connector_pool_timeouts_total",
		"Total times a connection wait timed out in the go-redis pool per target instance.",
		[]string{instanceLabel}, nil,
	)
	s.retriedCommandsTotal = prometheus.NewDesc(
		RedisConnectorRetriedCommands,
		"Total number of Redis commands re-sent after a transient error.",
		nil, nil,
	)
	s.bulkRequestTotal = prometheus.NewDesc(
		"redis_connector_bulk_request_total",
		"Total Redis batch flushes completed by outcome.",
		[]string{"result"}, nil,
	)
	s.batchFlushTotal = prometheus.NewDesc(
		"redis_connector_batch_flush_total",
		"Total Redis batches flushed by trigger reason.",
		[]string{"reason"}, nil,
	)
	s.commandErrorTotal = prometheus.NewDesc(
		"redis_connector_command_error_total",
		"Total failed Redis commands classified by error reason.",
		[]string{"reason"}, nil,
	)
	s.eventSkippedTotal = prometheus.NewDesc(
		"redis_connector_event_skipped_total",
		"Total DCP events discarded by the mapper or with an unknown event kind.",
		nil, nil,
	)
	s.pipelineSlotWaitTotal = prometheus.NewDesc(
		"redis_connector_pipeline_slot_wait_total",
		"Total times the concurrent pipeline waited for a free in-flight flush slot.",
		nil, nil,
	)
	s.pipelineKeyConflictTotal = prometheus.NewDesc(
		"redis_connector_pipeline_key_conflict_wait_total",
		"Total times the concurrent pipeline waited on an in-flight (target, key) ordering conflict.",
		nil, nil,
	)
	s.commandTotal = prometheus.NewDesc(
		"redis_connector_command_total",
		"Total Redis commands executed by outcome, operation, and target instance.",
		[]string{"result", "operation", "target"}, nil,
	)
}

func (s *MetricCollector) Describe(ch chan<- *prometheus.Desc) {
	if s == nil {
		return
	}
	for _, d := range []*prometheus.Desc{
		s.latencyMs,
		s.latencySeconds,
		s.bulkRequestLatencyMs,
		s.bulkRequestDurationSec,
		s.mapperLatencyMs,
		s.mapperDurationSec,
		s.bulkRequestSize,
		s.bulkRequestByteSize,
		s.batchInFlight,
		s.pipelinePendingAcks,
		s.lastFlushTimestampSec,
		s.poolTotalConns,
		s.poolIdleConns,
		s.poolStaleConnsTotal,
		s.poolTimeoutsTotal,
		s.retriedCommandsTotal,
		s.bulkRequestTotal,
		s.batchFlushTotal,
		s.commandErrorTotal,
		s.eventSkippedTotal,
		s.pipelineSlotWaitTotal,
		s.pipelineKeyConflictTotal,
		s.commandTotal,
	} {
		if d != nil {
			ch <- d
		}
	}
}

func emitConstMetric(
	ch chan<- prometheus.Metric,
	desc *prometheus.Desc,
	valueType prometheus.ValueType,
	val float64,
	labels ...string,
) {
	if desc == nil {
		return
	}
	if valueType == prometheus.CounterValue && (val < 0 || math.IsNaN(val) || math.IsInf(val, 0)) {
		logger.Log.Warn("skipping invalid prometheus counter metric", "desc", desc.String(), "value", val)
		return
	}
	m, err := prometheus.NewConstMetric(desc, valueType, val, labels...)
	if err != nil {
		logger.Log.Warn("failed to create prometheus metric", "error", err)
		return
	}
	ch <- m
}

func emitConstHistogram(ch chan<- prometheus.Metric, desc *prometheus.Desc, snap bulk.HistogramSnapshot) {
	if desc == nil {
		return
	}
	if math.IsNaN(snap.Sum) || math.IsInf(snap.Sum, 0) || snap.Sum < 0 {
		logger.Log.Warn("skipping invalid prometheus histogram sum", "desc", desc.String(), "sum", snap.Sum)
		return
	}
	m, err := prometheus.NewConstHistogram(desc, snap.Count, snap.Sum, snap.Buckets)
	if err != nil {
		logger.Log.Warn("failed to create prometheus histogram", "error", err)
		return
	}
	ch <- m
}

func (s *MetricCollector) Collect(ch chan<- prometheus.Metric) {
	if s == nil || s.bulk == nil {
		return
	}
	snap := s.bulk.SnapshotMetrics()

	emitConstMetric(ch, s.latencyMs, prometheus.GaugeValue, float64(snap.ProcessLatencyMs))
	emitConstHistogram(ch, s.latencySeconds, snap.ProcessLatencyHistogram)
	emitConstMetric(ch, s.bulkRequestLatencyMs, prometheus.GaugeValue, float64(snap.BulkRequestProcessLatencyMs))
	emitConstHistogram(ch, s.bulkRequestDurationSec, snap.BulkRequestDurationHistogram)
	emitConstMetric(ch, s.mapperLatencyMs, prometheus.GaugeValue, float64(snap.MapperLatencyMs))
	emitConstHistogram(ch, s.mapperDurationSec, snap.MapperDurationHistogram)
	emitConstMetric(ch, s.bulkRequestSize, prometheus.GaugeValue, float64(snap.BulkRequestSize))
	emitConstMetric(ch, s.bulkRequestByteSize, prometheus.GaugeValue, float64(snap.BulkRequestByteSize))
	emitConstMetric(ch, s.batchInFlight, prometheus.GaugeValue, float64(snap.BatchInFlight))
	emitConstMetric(ch, s.pipelinePendingAcks, prometheus.GaugeValue, float64(snap.PipelinePendingAcks))
	emitConstMetric(ch, s.lastFlushTimestampSec, prometheus.GaugeValue, snap.LastFlushTimestampSec)

	for _, pool := range snap.Pools {
		emitConstMetric(ch, s.poolTotalConns, prometheus.GaugeValue, float64(pool.TotalConns), pool.Instance)
		emitConstMetric(ch, s.poolIdleConns, prometheus.GaugeValue, float64(pool.IdleConns), pool.Instance)
		emitConstMetric(ch, s.poolStaleConnsTotal, prometheus.CounterValue, float64(pool.StaleConns), pool.Instance)
		emitConstMetric(ch, s.poolTimeoutsTotal, prometheus.CounterValue, float64(pool.Timeouts), pool.Instance)
	}

	emitConstMetric(ch, s.retriedCommandsTotal, prometheus.CounterValue, float64(snap.RetriedCommands))
	emitConstMetric(ch, s.bulkRequestTotal, prometheus.CounterValue, float64(snap.BulkRequestSuccessTotal), "success")
	emitConstMetric(ch, s.bulkRequestTotal, prometheus.CounterValue, float64(snap.BulkRequestErrorTotal), "error")

	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushSizeTotal), "size")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushBytesTotal), "bytes")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushBatchEndTotal), "batch_end")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushTickerTotal), "ticker")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushShutdownTotal), "shutdown")

	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorOOMTotal), "oom")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorBusyTotal), "busy")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorLoadingTotal), "loading")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorTryAgainTotal), "tryagain")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorClusterDownTotal), "clusterdown")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorMasterDownTotal), "masterdown")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorReadOnlyTotal), "readonly")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorTimeoutTotal), "timeout")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorNetworkTotal), "network")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorCanceledTotal), "canceled")
	emitConstMetric(ch, s.commandErrorTotal, prometheus.CounterValue, float64(snap.ErrorOtherTotal), "other")

	emitConstMetric(ch, s.eventSkippedTotal, prometheus.CounterValue, float64(snap.EventSkippedTotal))
	emitConstMetric(ch, s.pipelineSlotWaitTotal, prometheus.CounterValue, float64(snap.PipelineSlotWaitTotal))
	emitConstMetric(ch, s.pipelineKeyConflictTotal, prometheus.CounterValue, float64(snap.PipelineKeyConflictWaitTotal))

	for _, cmd := range snap.Commands {
		emitConstMetric(ch, s.commandTotal, prometheus.CounterValue, float64(cmd.Count), cmd.Result, cmd.Operation, cmd.Target)
	}
}
