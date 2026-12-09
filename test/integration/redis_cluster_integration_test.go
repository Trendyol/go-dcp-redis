package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	dcpredis "github.com/Trendyol/go-dcp-redis"
	"github.com/Trendyol/go-dcp-redis/config"
)

func TestRedisCluster(t *testing.T) {
	env := loadTestEnv()
	waitForCouchbase(t, env)

	rc := waitRedisReady(t, config.Redis{
		Cluster: &config.RedisCluster{
			Addrs: []string{
				"localhost:7000",
				"localhost:7001",
				"localhost:7002",
				"localhost:7003",
				"localhost:7004",
				"localhost:7005",
			},
		},
	})
	flushRedis(t, rc)

	conn, err := dcpredis.NewConnectorBuilder("config-cluster.yml").Build()
	if err != nil {
		t.Fatalf("Build(config-cluster.yml): %v", err)
	}
	stop := startConnectorAsync(t, conn)

	waitFor(t, 3*time.Minute, "31591 travel-sample keys across Redis Cluster", func() bool {
		n, err := countRedisKeys(rc, "doc:*")
		return err == nil && n == expectedTravelSampleDocs
	})

	val, err := rc.Get(context.Background(), "doc:airline_10").Result()
	if err != nil || !strings.Contains(val, "40-Mile Air") {
		t.Fatalf("unexpected cluster doc:airline_10: err=%v val=%q", err, val)
	}
	stop()
}
