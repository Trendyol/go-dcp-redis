package integration

import (
	"context"
	"testing"
	"time"

	dcpredis "github.com/Trendyol/go-dcp-redis"
	"github.com/Trendyol/go-dcp-redis/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"
)

// _default is routed to "secondary" (6380); the default Redis (6379) must stay empty.
func TestRedisMultiInstance(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)

	primary := waitRedisReady(t, config.Redis{Host: "localhost", Port: 6379, DB: 2})
	secondary := waitRedisReady(t, config.Redis{Host: "localhost", Port: 6380, DB: 2})
	flushRedis(t, primary)
	flushRedis(t, secondary)

	conn, err := dcpredis.NewConnectorBuilder("config-multi.yml").Build()
	if err != nil {
		t.Fatalf("Build(config-multi.yml): %v", err)
	}
	stop := startConnectorAsync(t, conn)

	waitFor(t, 3*time.Minute, "31591 travel-sample keys on secondary Redis", func() bool {
		n, err := countRedisKeys(secondary, "doc:*")
		return err == nil && n == expectedTravelSampleDocs
	})
	if n, err := countRedisKeys(primary, "doc:*"); err != nil || n != 0 {
		t.Fatalf("expected 0 doc:* keys on primary Redis, got %d (err=%v)", n, err)
	}
	stop()

	// Also verify live split routing: _default -> primary (6379) and shop.orders -> secondary (6380).
	flushRedis(t, primary)
	flushRedis(t, secondary)
	cbFlushBucket(t, env, "live-test")

	cfg := baseLiveConfig(env, "live-test", uniqueName("grp-multi-split"), pickFreePort(t), config.Redis{
		Host:                "localhost",
		Port:                6379,
		DB:                  2,
		BatchTickerDuration: 100 * time.Millisecond,
		Instances: map[string]config.RedisInstance{
			"secondary": {Host: "localhost", Port: 6380, DB: 2},
		},
		CollectionKeyMapping: []config.CollectionKeyMapping{
			{Collection: "_default", KeyPrefix: "def:", StorageType: "string"},
			{Collection: "shop.orders", KeyPrefix: "ord:", StorageType: "string", Target: "secondary"},
		},
	})
	cfg.Dcp.Scopes = []dcpConfig.ScopeFilter{
		{Name: "_default", Collections: []string{"_default"}},
		{Name: "shop", Collections: []string{"orders"}},
	}

	splitConn, err := dcpredis.NewConnectorBuilder(cfg).Build()
	if err != nil {
		t.Fatal(err)
	}
	stopSplit := startConnectorAsync(t, splitConn)

	src := newCBAgent(t, env, "live-test")
	src.upsert(t, "_default", "_default", "d1", []byte(`{"dst":"primary"}`), 0)
	src.upsert(t, "shop", "orders", "o1", []byte(`{"dst":"secondary"}`), 0)

	waitFor(t, 30*time.Second, "split routing across two Redis instances", func() bool {
		ctx := context.Background()
		pVal, _ := primary.Get(ctx, "def:d1").Result()
		sVal, _ := secondary.Get(ctx, "ord:o1").Result()
		pLeak, _ := primary.Exists(ctx, "ord:o1").Result()
		sLeak, _ := secondary.Exists(ctx, "def:d1").Result()
		return pVal == `{"dst":"primary"}` && sVal == `{"dst":"secondary"}` && pLeak == 0 && sLeak == 0
	})
	stopSplit()
}
