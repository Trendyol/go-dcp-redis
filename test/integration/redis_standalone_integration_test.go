package integration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dcpredis "github.com/Trendyol/go-dcp-redis"
	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/couchbase"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/bulk"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	goredis "github.com/redis/go-redis/v9"
)

func TestRedisStandalone(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)
	rc := waitRedisReady(t, config.Redis{Host: "localhost", Port: 6379, DB: 0})
	flushRedis(t, rc)

	// Exercise checked-in config.yml directly (default auto checkpoint + high priority).
	conn, err := dcpredis.NewConnectorBuilder("config.yml").Build()
	if err != nil {
		t.Fatalf("Build(config.yml): %v", err)
	}
	stop := startConnectorAsync(t, conn)

	waitFor(t, 3*time.Minute, "31591 travel-sample keys in standalone Redis", func() bool {
		n, err := countRedisKeys(rc, "doc:*")
		return err == nil && n == expectedTravelSampleDocs
	})

	val, err := rc.Get(context.Background(), "doc:airline_10").Result()
	if err != nil || !strings.Contains(val, "40-Mile Air") {
		t.Fatalf("unexpected doc:airline_10: err=%v val=%q", err, val)
	}
	ttl, err := rc.TTL(context.Background(), "doc:airline_10").Result()
	if err != nil || ttl <= 0 {
		t.Fatalf("expected positive TTL on doc:airline_10, got %v (err=%v)", ttl, err)
	}

	metricsBody, err := scrapeMetrics(8080)
	if err != nil {
		t.Fatalf("scrapeMetrics(8080): %v", err)
	}
	expectedFamilies := []string{
		"redis_connector_latency_ms",
		"redis_connector_latency_seconds",
		"redis_connector_bulk_request_process_latency_ms",
		"redis_connector_bulk_request_duration_seconds",
		"redis_connector_mapper_latency_ms",
		"redis_connector_mapper_duration_seconds",
		"redis_connector_bulk_request_size",
		"redis_connector_bulk_request_byte_size",
		"redis_connector_batch_in_flight",
		"redis_connector_pipeline_pending_acks",
		"redis_connector_last_flush_timestamp_seconds",
		"redis_connector_pool_total_conns",
		"redis_connector_pool_idle_conns",
		"redis_connector_pool_stale_conns_total",
		"redis_connector_pool_timeouts_total",
		"redis_connector_retried_commands_total",
		"redis_connector_bulk_request_total",
		"redis_connector_batch_flush_total",
		"redis_connector_command_error_total",
		"redis_connector_event_skipped_total",
		"redis_connector_pipeline_slot_wait_total",
		"redis_connector_pipeline_key_conflict_wait_total",
		"redis_connector_command_total",
	}
	for _, fam := range expectedFamilies {
		if !strings.Contains(metricsBody, fam) {
			t.Errorf("missing expected metric family %q on /metrics", fam)
		}
	}
	for _, forbidden := range []string{
		"redis_connector_dcp_event_total",
		"redis_connector_checkpoint_commit_total",
		"redis_connector_checkpoint_commit_duration_seconds",
	} {
		if strings.Contains(metricsBody, forbidden) {
			t.Errorf("unexpected duplicate go-dcp metric %q on /metrics", forbidden)
		}
	}

	stop()
}

func TestLiveMutationsHotKeyDeleteExpireMultiCollectionAndBatchMapper(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)
	rc := waitRedisReady(t, config.Redis{Host: "localhost", Port: 6379, DB: 3})
	flushRedis(t, rc)
	cbFlushBucket(t, env, "live-test")

	t.Setenv("CB_REDIS_INT_PASS", env.cbPass)
	t.Setenv("CB_REDIS_INT_BATCH", "32")
	port := pickFreePort(t)
	cfgPath := filepath.Join(t.TempDir(), "live.yml")
	yamlBody := fmt.Sprintf(`
hosts:
  - %s
username: %s
password: ${CB_REDIS_INT_PASS}
bucketName: live-test
rollbackMitigation:
  disabled: true
api:
  port: %d
scopes:
  - name: _default
    collections:
      - _default
  - name: shop
    collections:
      - orders
dcp:
  group:
    name: %s
    membership:
      type: static
      memberNumber: 1
      totalMembers: 1
metadata:
  type: couchbase
  readOnly: true
  config:
    bucket: checkpoint-bucket-name
    scope: _default
    collection: _default
redis:
  host: localhost
  port: 6379
  db: 3
  defaultTTL: 5m
  batchSizeLimit: ${CB_REDIS_INT_BATCH}
  batchTickerDuration: 100ms
  concurrentRequest: 4
  collectionKeyMapping:
    - collection: _default
      keyPrefix: "live:"
      storageType: string
    - collection: shop.orders
      keyPrefix: "ord:"
      storageType: hash
      hashField: payload
`, env.cbHost, env.cbUser, port, uniqueName("grp-live"))
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}

	conn, err := dcpredis.NewConnectorBuilder(cfgPath).Build()
	if err != nil {
		t.Fatalf("Build(live.yml): %v", err)
	}
	stop := startConnectorAsync(t, conn)

	src := newCBAgent(t, env, "live-test")
	src.upsert(t, "shop", "orders", "100", []byte(`{"state":"paid"}`), 0)
	src.upsert(t, "_default", "_default", "to-delete", []byte(`{"del":1}`), 0)
	src.upsert(t, "_default", "_default", "to-expire", []byte(`{"ttl":1}`), 2)
	for i := range 50 {
		src.upsert(t, "_default", "_default", "hot-1", []byte(fmt.Sprintf(`{"v":%d}`, i)), 0)
	}

	waitFor(t, 45*time.Second, "live mutations, hot key, and shop.orders hash replicated", func() bool {
		ctx := context.Background()
		hotVal, _ := rc.Get(ctx, "live:hot-1").Result()
		ordVal, _ := rc.HGet(ctx, "ord:100", "payload").Result()
		ordTTL, _ := rc.TTL(ctx, "ord:100").Result()
		delExists, _ := rc.Exists(ctx, "live:to-delete").Result()
		return hotVal == `{"v":49}` && ordVal == `{"state":"paid"}` && ordTTL > 0 && delExists == 1
	})

	src.remove(t, "_default", "_default", "to-delete")
	waitFor(t, 30*time.Second, "deleted key removed from Redis", func() bool {
		n, err := rc.Exists(context.Background(), "live:to-delete").Result()
		return err == nil && n == 0
	})

	time.Sleep(3 * time.Second)
	waitFor(t, 30*time.Second, "expired key removed from Redis", func() bool {
		src.touchLazyExpiry("_default", "_default", "to-expire")
		n, err := rc.Exists(context.Background(), "live:to-expire").Result()
		return err == nil && n == 0
	})
	stop()

	// Exercise BatchMapper + redis.Raw (ZADD) on live-test.
	cfgBM := baseLiveConfig(env, "live-test", uniqueName("grp-bm"), pickFreePort(t), config.Redis{
		Host:                "localhost",
		Port:                6379,
		DB:                  3,
		BatchTickerDuration: 100 * time.Millisecond,
	})
	bmConn, err := dcpredis.NewConnectorBuilder(cfgBM).
		SetBatchMapper(func(batch *models.Batch) [][]redis.Model {
			out := make([][]redis.Model, len(batch.Items))
			for i := range batch.Items {
				if batch.Items[i].Kind == models.BatchEventMutation && string(batch.Items[i].Key) == "zset-seed" {
					out[i] = []redis.Model{
						&redis.Raw{Operation: "ZADD", Key: "leaderboard", Args: []any{42, "alice"}},
						&redis.Set{Key: "bm:seed", Value: string(batch.Items[i].Value)},
					}
				}
			}
			return out
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	stopBM := startConnectorAsync(t, bmConn)
	src.upsert(t, "_default", "_default", "zset-seed", []byte(`{"rank":42}`), 0)

	waitFor(t, 30*time.Second, "BatchMapper Raw ZADD and Set applied", func() bool {
		ctx := context.Background()
		score, err := rc.ZScore(ctx, "leaderboard", "alice").Result()
		v, err2 := rc.Get(ctx, "bm:seed").Result()
		return err == nil && score == 42 && err2 == nil && v == `{"rank":42}`
	})
	stopBM()
}

type recordingHandler struct {
	okCount  atomic.Int32
	errCount atomic.Int32
}

func (h *recordingHandler) OnSuccess(*bulk.SinkResponseHandlerContext) { h.okCount.Add(1) }
func (h *recordingHandler) OnError(*bulk.SinkResponseHandlerContext)   { h.errCount.Add(1) }

func TestSinkResponseHandlerErrorIsolation(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)
	rc := waitRedisReady(t, config.Redis{Host: "localhost", Port: 6379, DB: 4})
	flushRedis(t, rc)
	cbFlushBucket(t, env, "live-test")

	// Pre-seed string key so HSET triggers a real Redis WRONGTYPE error.
	if err := rc.Set(context.Background(), "wrongtype-key", "plain-string", 0).Err(); err != nil {
		t.Fatal(err)
	}

	handler := &recordingHandler{}
	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-srh"), pickFreePort(t), config.Redis{
		Host:                "localhost",
		Port:                6379,
		DB:                  4,
		BatchTickerDuration: 100 * time.Millisecond,
	})
	conn, err := dcpredis.NewConnectorBuilder(cfg).
		SetSinkResponseHandler(handler).
		SetMapper(func(ctx couchbase.Context) []redis.Model {
			if !ctx.Event.IsMutated {
				return nil
			}
			return []redis.Model{
				&redis.HSet{Key: "wrongtype-key", Field: "f", Value: "v"},
				&redis.Set{Key: "good:" + string(ctx.Event.Key), Value: "ok"},
			}
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	stop := startConnectorAsync(t, conn)

	src := newCBAgent(t, env, "live-test")
	src.upsert(t, "_default", "_default", "doc1", []byte(`{"ok":1}`), 0)

	waitFor(t, 30*time.Second, "bad WRONGTYPE command isolated while valid Set committed", func() bool {
		v, err := rc.Get(context.Background(), "good:doc1").Result()
		return err == nil && v == "ok" && handler.errCount.Load() == 1 && handler.okCount.Load() == 1
	})
	stop()
}

func TestFiniteModeAndCheckpointResumeAutoAndManual(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)
	rc := waitRedisReady(t, config.Redis{Host: "localhost", Port: 6379, DB: 5})

	for _, cpType := range []string{"auto", "manual"} {
		t.Run("checkpoint="+cpType, func(t *testing.T) {
			flushRedis(t, rc)
			cbFlushBucket(t, env, "live-test")
			cbFlushBucket(t, env, "checkpoint-bucket-name")

			src := newCBAgent(t, env, "live-test")
			for i := range 20 {
				src.upsert(t, "_default", "_default", fmt.Sprintf("p1-%02d", i), []byte(`{"p":1}`), 0)
			}

			groupName := uniqueName("grp-fin-" + cpType)
			runFinite := func() int64 {
				var seen atomic.Int64
				cfg := baseLiveConfig(env, "live-test", groupName, pickFreePort(t), config.Redis{
					Host:                "localhost",
					Port:                6379,
					DB:                  5,
					BatchTickerDuration: 100 * time.Millisecond,
					ConcurrentRequest:   2,
				})
				cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
				cfg.Dcp.Metadata.ReadOnly = false
				cfg.Dcp.Checkpoint.Type = cpType
				c, err := dcpredis.NewConnectorBuilder(cfg).
					SetMapper(func(ctx couchbase.Context) []redis.Model {
						if !ctx.Event.IsMutated {
							return nil
						}
						seen.Add(1)
						return []redis.Model{&redis.Set{Key: "fin:" + string(ctx.Event.Key), Value: string(ctx.Event.Value)}}
					}).
					Build()
				if err != nil {
					t.Fatal(err)
				}
				c.Start()
				return seen.Load()
			}

			if got := runFinite(); got != 20 {
				t.Fatalf("phase 1 (%s): expected 20 docs, got %d", cpType, got)
			}
			for i := range 15 {
				src.upsert(t, "_default", "_default", fmt.Sprintf("p2-%02d", i), []byte(`{"p":2}`), 0)
			}
			if got := runFinite(); got != 15 {
				t.Fatalf("phase 2 (%s): expected 15 resumed docs without replay, got %d", cpType, got)
			}
			if v, err := rc.Get(context.Background(), "fin:p2-14").Result(); err != nil || v != `{"p":2}` {
				t.Fatalf("missing resumed key fin:p2-14: %q %v", v, err)
			}
		})
	}
}

func TestTwoPodCouchbaseMembershipRebalance(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)
	rc := waitRedisReady(t, config.Redis{Host: "localhost", Port: 6379, DB: 6})
	flushRedis(t, rc)
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint-bucket-name")

	groupName := uniqueName("grp-rebal")
	mkPod := func() dcpredis.Connector {
		cfg := baseLiveConfig(env, "live-test", groupName, pickFreePort(t), config.Redis{
			Host:                "localhost",
			Port:                6379,
			DB:                  6,
			BatchTickerDuration: 100 * time.Millisecond,
			CollectionKeyMapping: []config.CollectionKeyMapping{
				{Collection: "_default", KeyPrefix: "reb:", StorageType: "string"},
			},
		})
		cfg.Dcp.Metadata.ReadOnly = false
		cfg.Dcp.Dcp.Group.Membership = dcpConfig.DCPGroupMembership{
			Type:           "couchbase",
			RebalanceDelay: 500 * time.Millisecond,
		}
		c, err := dcpredis.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	stop1 := startConnectorAsync(t, mkPod())
	stop2 := startConnectorAsync(t, mkPod())

	src := newCBAgent(t, env, "live-test")
	for i := range 60 {
		src.upsert(t, "_default", "_default", fmt.Sprintf("k-%03d", i), []byte(`{"w":1}`), 0)
	}
	waitFor(t, 60*time.Second, "60 keys across 2 pods", func() bool {
		n, err := countRedisKeys(rc, "reb:*")
		return err == nil && n == 60
	})

	stop2()
	for i := 60; i < 100; i++ {
		src.upsert(t, "_default", "_default", fmt.Sprintf("k-%03d", i), []byte(`{"w":2}`), 0)
	}
	waitFor(t, 60*time.Second, "100 keys after pod-2 leaves", func() bool {
		n, err := countRedisKeys(rc, "reb:*")
		return err == nil && n == 100
	})
	stop1()
}

type stalledRedisClient struct {
	*goredis.Client
	started chan struct{}
	once    atomic.Bool
}

type stalledPipeliner struct {
	goredis.Pipeliner
	parent *stalledRedisClient
}

func (s *stalledRedisClient) Pipeline() goredis.Pipeliner {
	return &stalledPipeliner{Pipeliner: s.Client.Pipeline(), parent: s}
}

func (p *stalledPipeliner) Exec(ctx context.Context) ([]goredis.Cmder, error) {
	if p.parent.once.CompareAndSwap(false, true) {
		close(p.parent.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestBoundedShutdownWhenRedisStalls(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)
	cbFlushBucket(t, env, "live-test")

	src := newCBAgent(t, env, "live-test")
	src.upsert(t, "_default", "_default", "stall-1", []byte(`{"stall":true}`), 0)

	raw := goredis.NewClient(&goredis.Options{Addr: "localhost:6379", DB: 7})
	defer func() { _ = raw.Close() }()
	stalled := &stalledRedisClient{Client: raw, started: make(chan struct{})}

	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-stall"), pickFreePort(t), config.Redis{
		RequestTimeout:      2 * time.Minute,
		BatchTickerDuration: 100 * time.Millisecond,
		CollectionKeyMapping: []config.CollectionKeyMapping{
			{Collection: "_default", KeyPrefix: "st:", StorageType: "string"},
		},
	})
	conn, err := dcpredis.NewConnectorBuilder(cfg).SetClient(stalled).Build()
	if err != nil {
		t.Fatal(err)
	}
	stop := startConnectorAsync(t, conn)

	select {
	case <-stalled.started:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for stalled Exec")
	}

	t0 := time.Now()
	stop()
	if elapsed := time.Since(t0); elapsed > 25*time.Second {
		t.Fatalf("expected bounded ~15s shutdown despite 2m requestTimeout, took %v", elapsed)
	}
}
