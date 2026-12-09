package dcpredis

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/couchbase"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/bulk"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/alicebob/miniredis/v2"
	"github.com/couchbase/gocbcore/v10"
	"github.com/prometheus/client_golang/prometheus"
	goredis "github.com/redis/go-redis/v9"
)

type mockDcp struct {
	cfg            *dcpConfig.Dcp
	startFn        func()
	closeCalls     atomic.Int32
	commitCalls    atomic.Int32
	eventHandler   models.EventHandler
	metadata       md.Metadata
	collectors     []prometheus.Collector
	onCloseCollect bool
}

func (m *mockDcp) WaitUntilReady() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (m *mockDcp) Start() {
	if m.startFn != nil {
		m.startFn()
	}
}

func (m *mockDcp) Close() {
	m.closeCalls.Add(1)
	if m.onCloseCollect {
		for _, c := range m.collectors {
			if cl, ok := c.(interface{ Close() }); ok {
				cl.Close()
			}
		}
	}
}
func (m *mockDcp) Commit()                                         { m.commitCalls.Add(1) }
func (m *mockDcp) GetConfig() *dcpConfig.Dcp                       { return m.cfg }
func (m *mockDcp) GetClient() dcpCouchbase.Client                  { return nil }
func (m *mockDcp) GetVersion() *dcpCouchbase.Version               { return nil }
func (m *mockDcp) SetEventHandler(h models.EventHandler)           { m.eventHandler = h }
func (m *mockDcp) SetSystemEventHandler(models.SystemEventHandler) {}
func (m *mockDcp) SetMetadata(meta md.Metadata)                    { m.metadata = meta }
func (m *mockDcp) SetMetricCollectors(c ...prometheus.Collector) {
	m.collectors = append(m.collectors, c...)
}

type failingInitHandler struct{ err error }

func (f failingInitHandler) OnInit(*bulk.SinkResponseHandlerInitContext) error { return f.err }
func (failingInitHandler) OnSuccess(*bulk.SinkResponseHandlerContext)          {}
func (failingInitHandler) OnError(*bulk.SinkResponseHandlerContext)            {}

func TestMaskInstance(t *testing.T) {
	original := config.RedisInstance{
		Host:     "localhost",
		Password: "top-secret",
		Sentinel: &config.RedisSentinel{MasterName: "mymaster", Password: "sentinel-secret"},
		Cluster:  &config.RedisCluster{Addrs: []string{"localhost:7000"}, Password: "cluster-secret"},
	}

	masked := maskInstance(original)

	if masked.Password != maskedPassword || masked.Sentinel.Password != maskedPassword || masked.Cluster.Password != maskedPassword {
		t.Errorf("passwords not masked: %+v", masked)
	}
	if masked.Host != original.Host || masked.Sentinel.MasterName != original.Sentinel.MasterName {
		t.Error("non-secret fields must be preserved")
	}
	if original.Password != "top-secret" || original.Sentinel.Password != "sentinel-secret" || original.Cluster.Password != "cluster-secret" {
		t.Error("maskInstance mutated the original config")
	}
}

func TestMaskInstanceWithoutSentinelOrCluster(t *testing.T) {
	masked := maskInstance(config.RedisInstance{Host: "localhost", Password: "secret"})
	if masked.Password != maskedPassword || masked.Sentinel != nil || masked.Cluster != nil {
		t.Fatalf("unexpected masked instance: %+v", masked)
	}
}

func TestYAMLEnvExpansionAndNewConfig(t *testing.T) {
	t.Setenv("REDIS_TEST_PASS", "123456")
	t.Setenv("REDIS_TEST_BATCH", "512")
	t.Setenv("REDIS_TEST_NULL", "null")
	t.Setenv("REDIS_TEST_EMPTY", "")
	t.Setenv("REDIS_TEST_INJECT", "u\npassword: pwned")

	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yml")
	yamlData := `
hosts:
  - localhost:8091
username: user
password: ${REDIS_TEST_PASS}
bucketName: src
redis:
  host: ${REDIS_TEST_NULL}
  username: "${REDIS_TEST_INJECT}"
  password: ${REDIS_TEST_UNSET}
  batchSizeLimit: ${REDIS_TEST_BATCH}
  collectionKeyMapping:
    - collection: _default
      keyPrefix: ${REDIS_TEST_EMPTY}
`
	if err := os.WriteFile(path, []byte(yamlData), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := newConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Dcp.Password != "123456" || cfg.Redis.BatchSizeLimit != 512 ||
		cfg.Redis.Host != "null" || cfg.Redis.Password != "${REDIS_TEST_UNSET}" ||
		cfg.Redis.Username != "u\npassword: pwned" || cfg.Redis.CollectionKeyMapping[0].KeyPrefix != "" {
		t.Fatalf("unexpected expanded config: %+v", cfg)
	}
	if _, err := newConfig((*config.Connector)(nil)); err == nil {
		t.Fatal("expected error for nil *config.Connector")
	}
	if _, err := newConfig(42); err == nil {
		t.Fatal("expected error for invalid config type")
	}
	if _, err := newConfig(filepath.Join(dir, "missing.yml")); err == nil {
		t.Fatal("expected error for missing path")
	}
	if _, err := newConfig(config.Connector{}); err != nil {
		t.Fatalf("value config should load: %v", err)
	}
}

func TestBuilderCleanupAndHandleBatch(t *testing.T) {
	mDef := miniredis.RunT(t)
	mSec := miniredis.RunT(t)
	cDef := goredis.NewClient(&goredis.Options{Addr: mDef.Addr()})
	defer func() { _ = cDef.Close() }()
	cSec := goredis.NewClient(&goredis.Options{Addr: mSec.Addr()})
	defer func() { _ = cSec.Close() }()

	noopMD := md.NewNoopMetadata(&dcpConfig.Dcp{Metadata: dcpConfig.Metadata{Type: dcpConfig.MetadataTypeNoop}}, 0)
	b := NewConnectorBuilder(&config.Connector{}).
		SetLogger(slog.Default()).
		SetClient(cDef).
		SetInstanceClients(map[string]client.RedisClient{"sec": cSec}).
		SetMetadata(noopMD).
		SetMetadataFunc(func(dcpCouchbase.Client) md.Metadata { return noopMD }).
		SetMetricCollectors(prometheus.NewCounter(prometheus.CounterOpts{Name: "c_test", Help: "h"})).
		SetSinkResponseHandler(failingInitHandler{err: errors.New("init")}).
		SetBatchMapper(func(*models.Batch) [][]redis.Model { return nil }).
		SetMapper(nil)
	if _, err := b.Build(); err == nil {
		t.Fatal("expected nil mapper error")
	}

	// Partial build failure cleans up dcp client.
	mdcpFail := &mockDcp{}
	_, err := newConnector(&config.Connector{}, connectorOptions{
		useDefaultMapper:    true,
		client:              cDef,
		sinkResponseHandler: failingInitHandler{err: errors.New("init boom")},
		newDcpClientFn: func(d *dcpConfig.Dcp, _ *config.Connector, _ int64, _ *connector, _ connectorOptions) (dcp.Dcp, error) {
			mdcpFail.cfg = d
			return mdcpFail, nil
		},
	})
	if err == nil || mdcpFail.closeCalls.Load() != 1 {
		t.Fatalf("expected cleanup on init error: err=%v closes=%d", err, mdcpFail.closeCalls.Load())
	}

	// Custom metadata type normalized to noop and nil mdFunc fails cleanly.
	cfgMD := &config.Connector{Dcp: dcpConfig.Dcp{Metadata: dcpConfig.Metadata{Type: "custom"}}}
	mdcpMD := &mockDcp{}
	_, err = newConnector(cfgMD, connectorOptions{
		useDefaultMapper: true,
		client:           cDef,
		mdFunc:           func(dcpCouchbase.Client) md.Metadata { return nil },
		newDcpClientFn: func(d *dcpConfig.Dcp, _ *config.Connector, _ int64, _ *connector, _ connectorOptions) (dcp.Dcp, error) {
			if d.Metadata.Type != dcpConfig.MetadataTypeNoop {
				t.Errorf("expected noop metadata type, got %q", d.Metadata.Type)
			}
			mdcpMD.cfg = d
			return mdcpMD, nil
		},
	})
	if err == nil || mdcpMD.closeCalls.Load() != 1 {
		t.Fatalf("expected error for nil mdFunc: err=%v closes=%d", err, mdcpMD.closeCalls.Load())
	}

	// DefaultMapper with scope.collection precedence + defaultTTL fallback + multi-instance routing.
	cfg := &config.Connector{
		Redis: config.Redis{
			DefaultTTL:        2 * time.Minute,
			ConcurrentRequest: 2,
			CollectionKeyMapping: []config.CollectionKeyMapping{
				{Collection: "orders", KeyPrefix: "def:", StorageType: "string"},
				{Collection: "shop.orders", KeyPrefix: "shop:", StorageType: "hash", HashField: "body", Target: "sec"},
			},
		},
	}
	mdcp := &mockDcp{onCloseCollect: true}
	raw, err := newConnector(cfg, connectorOptions{
		useDefaultMapper: true,
		client:           cDef,
		instanceClients:  map[string]client.RedisClient{"sec": cSec},
		md:               noopMD,
		newDcpClientFn: func(d *dcpConfig.Dcp, _ *config.Connector, _ int64, _ *connector, _ connectorOptions) (dcp.Dcp, error) {
			mdcp.cfg = d
			return mdcp, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	conn := raw.(*connector)

	if conn.GetDcpClient() != nil || conn.GetRedisClient() != cDef || conn.GetRedisClientByCollection("shop.orders") != cSec {
		t.Fatal("unexpected connector client accessors")
	}

	now := time.Now()
	if err := conn.handleBatch(nil); err != nil {
		t.Fatal(err)
	}
	err = conn.handleBatch(&models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, ScopeName: "shop", CollectionName: "orders", Key: []byte("1"), Value: []byte("v1"), EventTime: now, Offset: models.EventOffset{SeqNo: 1, VbUUID: 77}},
			{Kind: models.BatchEventMutation, ScopeName: "other", CollectionName: "orders", Key: []byte("2"), Value: []byte("v2"), EventTime: now, Offset: models.EventOffset{SeqNo: 2}},
			{Kind: models.BatchEventDeletion, ScopeName: "other", CollectionName: "orders", Key: []byte("gone"), EventTime: now, Offset: models.EventOffset{SeqNo: 3}},
			{Kind: models.BatchEventExpiration, ScopeName: "shop", CollectionName: "orders", Key: []byte("exp"), EventTime: now, Offset: models.EventOffset{SeqNo: 4}},
			{Kind: models.BatchEventKind(99), Key: []byte("unk"), EventTime: now},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	conn.bulk.Drain()

	if got := mSec.HGet("shop:1", "body"); got != "v1" || mSec.TTL("shop:1") != 2*time.Minute {
		t.Fatalf("unexpected shop:1 hash: val=%q ttl=%v", got, mSec.TTL("shop:1"))
	}
	if got, _ := mDef.Get("def:2"); got != "v2" || mDef.TTL("def:2") != 2*time.Minute {
		t.Fatalf("unexpected def:2 string: val=%q ttl=%v", got, mDef.TTL("def:2"))
	}

	// Custom Mapper receives ScopeName, VbUuid, Tracer, and routed RedisClient.
	var seenVbUUID gocbcore.VbUUID
	var seenScope string
	var seenClient bool
	conn.useDefaultMapper = false
	conn.mapper = func(ctx couchbase.Context) []redis.Model {
		seenVbUUID = ctx.Event.VbUuid
		seenScope = ctx.Event.ScopeName
		seenClient = ctx.RedisClient == cSec && ctx.Tracer != nil
		return []redis.Model{&redis.Set{Key: "custom:" + string(ctx.Event.Key), Value: string(ctx.Event.Value), Target: "sec"}}
	}
	_ = conn.handleBatch(&models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, ScopeName: "shop", CollectionName: "orders", Key: []byte("c1"), Value: []byte("cv"), EventTime: now, Offset: models.EventOffset{SeqNo: 5, VbUUID: 88}},
		},
	})
	conn.bulk.Drain()
	if seenVbUUID != 88 || seenScope != "shop" || !seenClient {
		t.Fatalf("custom mapper context mismatch: vb=%d scope=%q client=%v", seenVbUUID, seenScope, seenClient)
	}
	if got, _ := mSec.Get("custom:c1"); got != "cv" {
		t.Fatalf("custom:c1 = %q", got)
	}

	// BatchMapper fan-out + trailing warning + read-only slice clone.
	conn.mapper = nil
	conn.batchMapper = func(batch *models.Batch) [][]redis.Model {
		batch.Items[0].Key = []byte("mutated")
		return [][]redis.Model{
			{&redis.Set{Key: "bm:1", Value: "a"}, &redis.Set{Key: "bm:2", Value: "b"}},
			nil,
			{&redis.Set{Key: "ignored", Value: "x"}},
		}
	}
	b2 := &models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, CollectionName: "_default", Key: []byte("orig"), EventTime: now},
			{Kind: models.BatchEventMutation, CollectionName: "_default", Key: []byte("skip"), EventTime: now},
		},
	}
	_ = conn.handleBatch(b2)
	conn.bulk.Drain()
	if string(b2.Items[0].Key) != "orig" {
		t.Fatal("BatchMapper mutated caller items")
	}
	if got, _ := mDef.Get("bm:2"); got != "b" || mDef.Exists("ignored") {
		t.Fatalf("unexpected BatchMapper results: bm:2=%q", got)
	}

	// Start/Close + idempotency + nil receiver guards.
	conn.Start()
	conn.Start()
	conn.Close()
	conn.Close()

	var nilConn *connector
	nilConn.Start()
	nilConn.Close()
	if nilConn.GetDcpClient() != nil || nilConn.GetRedisClient() != nil || nilConn.GetRedisClientByCollection("x") != nil {
		t.Fatal("unexpected nil connector accessor")
	}
}

func TestDcpEventHandlerAndFiniteDrainTimeout(t *testing.T) {
	var nilH *DcpEventHandler
	nilH.BeforeRebalanceStart()
	nilH.AfterRebalanceStart()
	nilH.BeforeRebalanceEnd()
	nilH.AfterRebalanceEnd()
	nilH.BeforeStreamStart()
	nilH.AfterStreamStart()
	nilH.BeforeStreamStop()
	nilH.AfterStreamStop()

	m := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: m.Addr()})
	defer func() { _ = c.Close() }()

	cfg := &config.Connector{
		Redis: config.Redis{ConcurrentRequest: 2},
		Dcp:   dcpConfig.Dcp{Checkpoint: dcpConfig.Checkpoint{Type: "manual"}},
	}
	b, err := bulk.NewBulkWithOptions(cfg, func() {}, bulk.Options{Client: c})
	if err != nil {
		t.Fatal(err)
	}
	h := &DcpEventHandler{bulk: b, isShuttingDown: func() bool { return false }}
	h.BeforeStreamStart()
	h.AfterStreamStart()
	h.BeforeRebalanceStart()
	h.AfterRebalanceStart()
	h.BeforeRebalanceEnd()
	h.AfterRebalanceEnd()
	h.BeforeStreamStop()
	h.AfterStreamStop()
	if !b.IsStopping() {
		t.Fatal("expected stopping=true")
	}
	h.BeforeStreamStart()
	if b.IsStopping() {
		t.Fatal("expected stopping=false")
	}
	b.Close()
}
