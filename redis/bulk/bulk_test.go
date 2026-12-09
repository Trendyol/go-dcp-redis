package bulk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func lazyClient() client.RedisClient {
	return goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})
}

func TestBuildCollectionClients(t *testing.T) {
	eu := lazyClient()
	us := lazyClient()
	defer func() { _ = eu.Close(); _ = us.Close() }()
	instanceClients := map[string]client.RedisClient{"eu": eu, "us": us}

	mappings := []config.CollectionKeyMapping{
		{Collection: "products", Target: "eu"},
		{Collection: "orders", Target: "us"},
		{Collection: "users"},
	}

	got := buildCollectionClients(mappings, instanceClients)
	if got["products"] != eu || got["orders"] != us {
		t.Fatalf("unexpected routing: %v", got)
	}
	if _, ok := got["users"]; ok {
		t.Error("users has no target and must not be routed")
	}
}

func TestGetRedisClientByCollection(t *testing.T) {
	def := lazyClient()
	eu := lazyClient()
	defer func() { _ = def.Close(); _ = eu.Close() }()
	b := &Bulk{
		redisClient:       def,
		collectionClients: map[string]client.RedisClient{"products": eu, "shop.orders": eu},
	}

	if got := b.GetRedisClientByCollection("products"); got != eu {
		t.Errorf("products client = %v, want eu client", got)
	}
	if got := b.GetRedisClientByCollection("users"); got != def {
		t.Errorf("users client = %v, want default client", got)
	}
	if got := b.GetRedisClientForScopeCollection("shop", "orders"); got != eu {
		t.Errorf("shop.orders client = %v, want eu client", got)
	}
}

func TestNewBulkRejectsUnknownTargetAndNilConfig(t *testing.T) {
	if _, err := NewBulk(nil, nil); err == nil {
		t.Fatal("expected nil config error")
	}
	cfg := &config.Connector{Redis: config.Redis{
		CollectionKeyMapping: []config.CollectionKeyMapping{{Collection: "products", Target: "nope"}},
	}}
	_, err := NewBulk(cfg, nil)
	if err == nil || !strings.Contains(err.Error(), `unknown redis target "nope"`) {
		t.Fatalf("err = %v, want unknown target error", err)
	}
}

func TestNewInstanceClientsEmptyAndError(t *testing.T) {
	clients, err := newInstanceClients(nil)
	if err != nil || len(clients) != 0 {
		t.Fatalf("newInstanceClients(nil) = (%v,%v)", clients, err)
	}
	_, err = newInstanceClients(map[string]config.RedisInstance{
		"unreachable": {Host: "127.0.0.1", Port: 1, DialTimeout: 100 * time.Millisecond},
	})
	if err == nil || !strings.Contains(err.Error(), `redis instance "unreachable"`) {
		t.Fatalf("err = %v, want instance name in error", err)
	}
}

func TestBulkNilGuardsAndMetricClassification(t *testing.T) {
	var nilB *Bulk
	nilB.SetStopping(true)
	nilB.MarkShuttingDown()
	nilB.MarkExplicitClose()
	nilB.SetForceCommit(true)
	nilB.Cancel()
	nilB.FlushPendingCommit()
	nilB.Drain()
	nilB.StartBulk()
	nilB.PrepareStartRebalancing()
	nilB.PrepareEndRebalancing()
	nilB.AddActions(nil, time.Now(), "_default", nil)
	nilB.ProcessBatch(1, nil, nil, nil)
	nilB.RecordMapperDuration(time.Millisecond)
	nilB.RecordSkippedEvents(1)
	nilB.Close()
	if !nilB.IsClosed() || nilB.IsStopping() || nilB.IsShuttingDown() || nilB.DrainErr() != nil ||
		nilB.TakeFatalErr() != nil || nilB.GetRedisClient() != nil || nilB.GetRedisClientByCollection("a") != nil ||
		nilB.GetMapperLatencyMs() != 0 || nilB.GetMetric() == nil {
		t.Fatal("unexpected nil Bulk behavior")
	}
	_ = nilB.SnapshotMetrics()

	errCases := []struct {
		err  error
		want string
	}{
		{nil, ""},
		{context.Canceled, errReasonCanceled},
		{context.DeadlineExceeded, errReasonTimeout},
		{goredis.ErrPoolTimeout, errReasonTimeout},
		{redisError("OOM maxmemory"), errReasonOOM},
		{redisError("BUSY script"), errReasonBusy},
		{redisError("LOADING db"), errReasonLoading},
		{redisError("TRYAGAIN slot"), errReasonTryAgain},
		{redisError("CLUSTERDOWN down"), errReasonClusterDown},
		{redisError("MASTERDOWN down"), errReasonMasterDown},
		{redisError("READONLY replica"), errReasonReadOnly},
		{io.EOF, errReasonNetwork},
		{errors.New("other"), errReasonOther},
	}
	for _, tc := range errCases {
		if got := classifyRedisError(tc.err); got != tc.want {
			t.Errorf("classifyRedisError(%v)=%q want %q", tc.err, got, tc.want)
		}
	}

	m := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: m.Addr()})
	defer func() { _ = c.Close() }()
	b, err := NewBulkWithOptions(&config.Connector{Redis: config.Redis{ConcurrentRequest: 1}}, nil, Options{Client: c})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// Exercise bounded command label overflow into __other__.
	for i := range maxTrackedCommandLabels + 5 {
		b.recordGroupCommands(fmt.Sprintf("inst-%d", i), []*redis.Command{{Operation: "SET", Key: "k"}}, []error{nil})
	}
	snap := b.SnapshotMetrics()
	foundOther := false
	for _, cm := range snap.Commands {
		if cm.Target == overflowTargetLabel {
			foundOther = true
		}
	}
	if !foundOther {
		t.Fatal("expected __other__ overflow command target")
	}
}

func TestProcessBatchPipelinedFIFOKeyBarrierAndAutoVsManual(t *testing.T) {
	m := miniredis.RunT(t)
	hyrat := newFakeHyrat(t, m)
	hyrat.delay = 2 * time.Millisecond

	c := goredis.NewClient(&goredis.Options{Addr: m.Addr()})
	defer func() { _ = c.Close() }()

	// Auto mode: never calls commitFn, preserves FIFO ack order & per-key barrier across concurrent batches.
	var autoCommits atomic.Int32
	cfgAuto := &config.Connector{
		Redis: config.Redis{
			BatchSizeLimit:    4,
			ConcurrentRequest: 4,
		},
		Dcp: dcpConfig.Dcp{Checkpoint: dcpConfig.Checkpoint{Type: "auto"}},
	}
	bAuto, err := NewBulkWithOptions(cfgAuto, func() { autoCommits.Add(1) }, Options{Client: c})
	if err != nil {
		t.Fatal(err)
	}
	defer bAuto.Close()

	var ackMu sync.Mutex
	var ackOrder []int
	for batchIdx := range 10 {
		idx := batchIdx
		bAuto.ProcessBatch(3, func(i int) (time.Time, string, string, []redis.Model) {
			if idx%3 == 0 {
				return time.Now(), "_default", "_default", nil // skipped batch
			}
			return time.Now(), "_default", "_default", []redis.Model{
				hyratSet("hot", fmt.Sprintf("b%d-i%d", idx, i)),
				hyratSet(fmt.Sprintf("k-%d-%d", idx, i), "ok"),
			}
		}, func() {
			ackMu.Lock()
			ackOrder = append(ackOrder, idx)
			ackMu.Unlock()
		}, func() { autoCommits.Add(1) })
	}
	// Keyless raw command acts as a full barrier across concurrent batches.
	bAuto.ProcessBatch(1, func(int) (time.Time, string, string, []redis.Model) {
		return time.Now(), "_default", "_default", []redis.Model{&redis.Raw{Operation: "PING"}}
	}, func() {
		ackMu.Lock()
		ackOrder = append(ackOrder, 10)
		ackMu.Unlock()
	}, nil)

	bAuto.Drain()
	bAuto.FlushPendingCommit()

	if autoCommits.Load() != 0 {
		t.Fatalf("auto mode must not commit, got %d", autoCommits.Load())
	}
	if fmt.Sprint(ackOrder) != "[0 1 2 3 4 5 6 7 8 9 10]" {
		t.Fatalf("expected strict FIFO acks, got %v", ackOrder)
	}
	if got := hyrat.get("hot"); got != "b8-i2" {
		t.Fatalf("hot = %q, want b8-i2", got)
	}
	if bAuto.SnapshotMetrics().PipelineKeyConflictWaitTotal == 0 {
		t.Fatal("expected key conflict waits > 0")
	}

	// Manual mode commits after flush.
	var manualCommits atomic.Int32
	cfgManual := &config.Connector{
		Redis: config.Redis{BatchSizeLimit: 8, ConcurrentRequest: 2},
		Dcp:   dcpConfig.Dcp{Checkpoint: dcpConfig.Checkpoint{Type: "manual"}},
	}
	bManual, err := NewBulkWithOptions(cfgManual, func() { manualCommits.Add(1) }, Options{Client: c})
	if err != nil {
		t.Fatal(err)
	}
	defer bManual.Close()

	bManual.SetForceCommit(true)
	bManual.ProcessBatch(2, func(i int) (time.Time, string, string, []redis.Model) {
		return time.Now(), "_default", "_default", []redis.Model{&redis.Set{Key: fmt.Sprintf("m:%d", i), Value: "v"}}
	}, func() {}, nil)
	bManual.Drain()
	bManual.FlushPendingCommit()
	if manualCommits.Load() == 0 {
		t.Fatal("expected manual commit calls")
	}
}

type testSinkHandler struct {
	initErr    error
	onSuccess  func(*SinkResponseHandlerContext)
	onError    func(*SinkResponseHandlerContext)
	okCount    atomic.Int32
	errCount   atomic.Int32
	closeCalls atomic.Int32
}

func (h *testSinkHandler) OnInit(*SinkResponseHandlerInitContext) error { return h.initErr }
func (h *testSinkHandler) OnSuccess(ctx *SinkResponseHandlerContext) {
	h.okCount.Add(1)
	if h.onSuccess != nil {
		h.onSuccess(ctx)
	}
}

func (h *testSinkHandler) OnError(ctx *SinkResponseHandlerContext) {
	h.errCount.Add(1)
	if h.onError != nil {
		h.onError(ctx)
	}
}
func (h *testSinkHandler) Close() { h.closeCalls.Add(1) }

func TestSinkResponseHandlerIsolatesBadCommandAndAbortsOnPanic(t *testing.T) {
	m := miniredis.RunT(t)
	_ = m.Set("str-key", "not-a-hash")
	c := goredis.NewClient(&goredis.Options{Addr: m.Addr()})
	defer func() { _ = c.Close() }()

	if _, err := NewBulkWithOptions(&config.Connector{}, nil, Options{
		Client:              c,
		SinkResponseHandler: &testSinkHandler{initErr: errors.New("init fail")},
	}); err == nil {
		t.Fatal("expected OnInit error")
	}

	h := &testSinkHandler{}
	b, err := NewBulkWithOptions(&config.Connector{Redis: config.Redis{ConcurrentRequest: 1}}, nil, Options{
		Client:              c,
		SinkResponseHandler: h,
	})
	if err != nil {
		t.Fatal(err)
	}

	acked := false
	b.ProcessBatch(2, func(i int) (time.Time, string, string, []redis.Model) {
		if i == 0 {
			return time.Now(), "_default", "_default", []redis.Model{&redis.HSet{Key: "str-key", Field: "f", Value: "v"}}
		}
		return time.Now(), "_default", "_default", []redis.Model{&redis.Set{Key: "good-key", Value: "ok"}}
	}, func() { acked = true }, nil)

	if !acked || h.okCount.Load() != 1 || h.errCount.Load() != 1 {
		t.Fatalf("acked=%v ok=%d err=%d", acked, h.okCount.Load(), h.errCount.Load())
	}
	if v, _ := m.Get("good-key"); v != "ok" {
		t.Fatalf("good-key = %q", v)
	}
	b.Close()
	if h.closeCalls.Load() != 1 {
		t.Fatalf("expected Close called once, got %d", h.closeCalls.Load())
	}

	// Panic inside OnError aborts batch without acking.
	panicHandler := &testSinkHandler{onError: func(*SinkResponseHandlerContext) { panic("abort batch") }}
	b2, err := NewBulkWithOptions(&config.Connector{Redis: config.Redis{ConcurrentRequest: 1}}, nil, Options{
		Client:              c,
		SinkResponseHandler: panicHandler,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close()

	acked2 := false
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		b2.ProcessBatch(1, func(int) (time.Time, string, string, []redis.Model) {
			return time.Now(), "_default", "_default", []redis.Model{&redis.HSet{Key: "str-key", Field: "f", Value: "v"}}
		}, func() { acked2 = true }, nil)
	}()
	if acked2 || panicked == nil {
		t.Fatalf("expected panic without ack: acked=%v panic=%v", acked2, panicked)
	}
}

func TestShutdownCancellationDuringRetrySleep(t *testing.T) {
	m := miniredis.RunT(t)
	hyrat := newFakeHyrat(t, m)
	hyrat.fail = func(string, string) string { return "OOM temporary" }
	c := goredis.NewClient(&goredis.Options{Addr: m.Addr()})
	defer func() { _ = c.Close() }()

	cfg := &config.Connector{
		Redis: config.Redis{ConcurrentRequest: 2, MaxRetries: 10},
	}
	b, err := NewBulkWithOptions(cfg, nil, Options{Client: c})
	if err != nil {
		t.Fatal(err)
	}
	b.retryMinBackoff = 5 * time.Second
	b.retryMaxBackoff = 5 * time.Second
	b.MarkShuttingDown()

	b.ProcessBatch(1, func(int) (time.Time, string, string, []redis.Model) {
		return time.Now(), "_default", "_default", []redis.Model{hyratSet("k", "v")}
	}, func() { t.Error("canceled batch must not ack") }, nil)

	time.Sleep(25 * time.Millisecond)
	t0 := time.Now()
	b.Cancel()
	if fatal := b.DrainErr(); fatal != nil {
		t.Fatalf("continuous shutdown cancel should not be fatal: %v", fatal)
	}
	if time.Since(t0) > time.Second {
		t.Fatalf("Cancel() did not interrupt retry sleep promptly: %v", time.Since(t0))
	}
	b.Close()
}
