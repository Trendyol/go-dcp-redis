package metric

import (
	"math"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/bulk"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
)

func TestMetricCollectorPedanticRegistry23Families(t *testing.T) {
	m := miniredis.RunT(t)
	c, err := client.NewInstanceClient(config.RedisInstance{
		Host: m.Host(),
		Port: uint16(m.Server().Addr().Port),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	cfg := &config.Connector{
		Redis: config.Redis{
			ConcurrentRequest: 1,
		},
	}
	b, err := bulk.NewBulkWithOptions(cfg, nil, bulk.Options{Client: c})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	b.RecordMapperDuration(4 * time.Millisecond)
	b.RecordSkippedEvents(2)
	b.ProcessBatch(1, func(int) (time.Time, string, string, []redis.Model) {
		return time.Now().Add(-5 * time.Millisecond), "_default", "_default", []redis.Model{
			&redis.Set{Key: "doc:1", Value: "v1"},
		}
	}, func() {}, nil)

	collector := NewMetricCollector(b)
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(collector); err != nil {
		t.Fatalf("pedantic register failed: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("pedantic gather failed: %v", err)
	}

	expected := []string{
		RedisConnectorLatency,
		"redis_connector_latency_seconds",
		RedisConnectorBulkRequestLatency,
		"redis_connector_bulk_request_duration_seconds",
		"redis_connector_mapper_latency_ms",
		"redis_connector_mapper_duration_seconds",
		RedisConnectorBulkRequestSize,
		"redis_connector_bulk_request_byte_size",
		"redis_connector_batch_in_flight",
		"redis_connector_pipeline_pending_acks",
		"redis_connector_last_flush_timestamp_seconds",
		"redis_connector_pool_total_conns",
		"redis_connector_pool_idle_conns",
		"redis_connector_pool_stale_conns_total",
		"redis_connector_pool_timeouts_total",
		RedisConnectorRetriedCommands,
		"redis_connector_bulk_request_total",
		"redis_connector_batch_flush_total",
		"redis_connector_command_error_total",
		"redis_connector_event_skipped_total",
		"redis_connector_pipeline_slot_wait_total",
		"redis_connector_pipeline_key_conflict_wait_total",
		"redis_connector_command_total",
	}

	got := make(map[string]bool, len(families))
	for _, f := range families {
		got[f.GetName()] = true
	}
	if len(families) != len(expected) {
		t.Fatalf("expected %d metric families, got %d: %v", len(expected), len(families), got)
	}
	for _, name := range expected {
		if !got[name] {
			t.Errorf("missing expected metric family %q", name)
		}
	}
	for _, forbidden := range []string{
		"redis_connector_dcp_event_total",
		"redis_connector_checkpoint_commit_total",
		"redis_connector_checkpoint_commit_duration_seconds",
	} {
		if got[forbidden] {
			t.Errorf("forbidden duplicate go-dcp metric %q emitted", forbidden)
		}
	}
}

func TestMetricCollectorNilAndInvalidGuards(t *testing.T) {
	var nilCol *MetricCollector
	descCh := make(chan *prometheus.Desc, 4)
	metCh := make(chan prometheus.Metric, 4)
	nilCol.Describe(descCh)
	nilCol.Collect(metCh)
	NewMetricCollector(nil).Collect(metCh)

	d := prometheus.NewDesc("test_metric", "help", nil, nil)
	emitConstMetric(metCh, nil, prometheus.CounterValue, 1)
	emitConstMetric(metCh, d, prometheus.CounterValue, -1)
	emitConstMetric(metCh, d, prometheus.CounterValue, math.NaN())
	emitConstMetric(metCh, d, prometheus.CounterValue, math.Inf(1))
	emitConstHistogram(metCh, nil, bulk.HistogramSnapshot{})
	emitConstHistogram(metCh, d, bulk.HistogramSnapshot{Sum: -1})
	emitConstHistogram(metCh, d, bulk.HistogramSnapshot{Sum: math.NaN()})
	if len(metCh) != 0 {
		t.Fatalf("expected invalid metrics dropped, got %d", len(metCh))
	}
}
