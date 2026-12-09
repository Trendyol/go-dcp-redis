package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	dcpredis "github.com/Trendyol/go-dcp-redis"
	"github.com/Trendyol/go-dcp-redis/config"
)

func TestRedisSentinel(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)

	rc := waitRedisReady(t, config.Redis{
		DB: 1,
		Sentinel: &config.RedisSentinel{
			MasterName: "mymaster",
			SentinelAddrs: []string{
				"localhost:26379",
				"localhost:26380",
				"localhost:26381",
			},
		},
	})
	flushRedis(t, rc)

	conn, err := dcpredis.NewConnectorBuilder("config-sentinel.yml").Build()
	if err != nil {
		t.Fatalf("Build(config-sentinel.yml): %v", err)
	}
	stop := startConnectorAsync(t, conn)

	waitFor(t, 3*time.Minute, "31591 travel-sample keys via Redis Sentinel", func() bool {
		n, err := countRedisKeys(rc, "doc:*")
		return err == nil && n == expectedTravelSampleDocs
	})

	val, err := rc.Get(context.Background(), "doc:airline_10").Result()
	if err != nil || !strings.Contains(val, "40-Mile Air") {
		t.Fatalf("unexpected sentinel doc:airline_10: err=%v val=%q", err, val)
	}
	stop()
}
