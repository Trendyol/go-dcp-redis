package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dcpredis "github.com/Trendyol/go-dcp-redis"
	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/couchbase/gocbcore/v10"
	goredis "github.com/redis/go-redis/v9"
)

const expectedTravelSampleDocs = 31591

type testEnv struct {
	cbHost string
	cbUser string
	cbPass string
}

var nameSeq atomic.Uint64

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), nameSeq.Add(1))
}

func loadTestEnv() testEnv {
	envOr := func(k, def string) string {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
		return def
	}
	return testEnv{
		cbHost: envOr("CB_HOST", "localhost:8091"),
		cbUser: envOr("CB_USERNAME", "user"),
		cbPass: envOr("CB_PASSWORD", "password"),
	}
}

func pickFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pickFreePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func waitForCouchbase(t *testing.T, env testEnv) {
	t.Helper()
	hc := &http.Client{Timeout: 5 * time.Second}
	for _, bucket := range []string{"dcp-test", "live-test", "checkpoint-bucket-name"} {
		waitFor(t, 2*time.Minute, "couchbase bucket "+bucket+" ready", func() bool {
			req, err := http.NewRequestWithContext(
				context.Background(),
				http.MethodGet,
				fmt.Sprintf("http://%s/pools/default/buckets/%s", env.cbHost, url.PathEscape(bucket)),
				nil,
			)
			if err != nil {
				return false
			}
			req.SetBasicAuth(env.cbUser, env.cbPass)
			resp, err := hc.Do(req)
			if err != nil {
				return false
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			return resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"status":"healthy"`)
		})
	}
}

func waitRedisReady(t *testing.T, cfg config.Redis) client.RedisClient {
	t.Helper()
	var c client.RedisClient
	waitFor(t, 90*time.Second, "redis ready", func() bool {
		cli, err := client.NewRedisClient(cfg)
		if err != nil {
			return false
		}
		if cfg.Cluster != nil && len(cfg.Cluster.Addrs) > 0 {
			info, err := cli.ClusterInfo(context.Background()).Result()
			if err != nil || !strings.Contains(info, "cluster_state:ok") {
				_ = cli.Close()
				return false
			}
		}
		c = cli
		return true
	})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func flushRedis(t *testing.T, c client.RedisClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if cc, ok := c.(interface {
		ForEachMaster(ctx context.Context, fn func(ctx context.Context, client *goredis.Client) error) error
	}); ok {
		if err := cc.ForEachMaster(ctx, func(ctx context.Context, shard *goredis.Client) error {
			return shard.FlushDB(ctx).Err()
		}); err != nil {
			t.Fatalf("cluster FlushDB: %v", err)
		}
		return
	}
	if err := c.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
}

func countRedisKeys(c client.RedisClient, pattern string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	scanClient := func(sc interface {
		Scan(ctx context.Context, cursor uint64, match string, count int64) *goredis.ScanCmd
	},
	) (int, error) {
		var cursor uint64
		total := 0
		for {
			keys, next, err := sc.Scan(ctx, cursor, pattern, 2000).Result()
			if err != nil {
				return 0, err
			}
			total += len(keys)
			cursor = next
			if cursor == 0 {
				return total, nil
			}
		}
	}

	if cc, ok := c.(interface {
		ForEachMaster(ctx context.Context, fn func(ctx context.Context, client *goredis.Client) error) error
	}); ok {
		var total atomic.Int64
		err := cc.ForEachMaster(ctx, func(_ context.Context, shard *goredis.Client) error {
			n, err := scanClient(shard)
			if err != nil {
				return err
			}
			total.Add(int64(n))
			return nil
		})
		return int(total.Load()), err
	}
	return scanClient(c)
}

func cbFlushBucket(t *testing.T, env testEnv, bucket string) {
	t.Helper()
	flushURL := fmt.Sprintf("http://%s/pools/default/buckets/%s/controller/doFlush", env.cbHost, url.PathEscape(bucket))
	hc := &http.Client{Timeout: 30 * time.Second}
	waitFor(t, 45*time.Second, "flush bucket "+bucket, func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, flushURL, nil)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	statsURL := fmt.Sprintf("http://%s/pools/default/buckets/%s", env.cbHost, url.PathEscape(bucket))
	waitFor(t, 30*time.Second, "bucket "+bucket+" empty", func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, statsURL, nil)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var info struct {
			BasicStats struct {
				ItemCount int64 `json:"itemCount"`
			} `json:"basicStats"`
		}
		return json.NewDecoder(resp.Body).Decode(&info) == nil && info.BasicStats.ItemCount == 0
	})
}

func scrapeMetrics(port int) (string, error) {
	hc := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequestWithContext(
		context.Background(),
		http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/metrics", port),
		nil,
	)
	if err != nil {
		return "", err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("metrics status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	return string(body), nil
}

type cbAgent struct {
	agent *gocbcore.Agent
}

func newCBAgent(t *testing.T, env testEnv, bucket string) *cbAgent {
	t.Helper()
	agent, err := gocbcore.CreateAgent(&gocbcore.AgentConfig{
		UserAgent:  "go-dcp-redis-integration",
		BucketName: bucket,
		SeedConfig: gocbcore.SeedConfig{HTTPAddrs: []string{env.cbHost}},
		SecurityConfig: gocbcore.SecurityConfig{
			Auth: gocbcore.PasswordAuthProvider{Username: env.cbUser, Password: env.cbPass},
		},
		IoConfig: gocbcore.IoConfig{UseCollections: true},
	})
	if err != nil {
		t.Fatalf("CreateAgent(%s): %v", bucket, err)
	}
	t.Cleanup(func() { _ = agent.Close() })

	readyCh := make(chan error, 1)
	if _, err := agent.WaitUntilReady(
		time.Now().Add(30*time.Second),
		gocbcore.WaitUntilReadyOptions{},
		func(_ *gocbcore.WaitUntilReadyResult, e error) { readyCh <- e },
	); err != nil {
		t.Fatalf("WaitUntilReady(%s): %v", bucket, err)
	}
	if err := <-readyCh; err != nil {
		t.Fatalf("WaitUntilReady(%s) cb: %v", bucket, err)
	}
	return &cbAgent{agent: agent}
}

func (c *cbAgent) upsert(t *testing.T, scope, col, key string, value []byte, expiry uint32) {
	t.Helper()
	errCh := make(chan error, 1)
	if _, err := c.agent.Set(gocbcore.SetOptions{
		Key:            []byte(key),
		Value:          value,
		Expiry:         expiry,
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(_ *gocbcore.StoreResult, e error) { errCh <- e }); err != nil {
		t.Fatalf("Set(%s): %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Set(%s) cb: %v", key, err)
	}
}

func (c *cbAgent) remove(t *testing.T, scope, col, key string) {
	t.Helper()
	errCh := make(chan error, 1)
	if _, err := c.agent.Delete(gocbcore.DeleteOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(_ *gocbcore.DeleteResult, e error) { errCh <- e }); err != nil {
		t.Fatalf("Delete(%s): %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Delete(%s) cb: %v", key, err)
	}
}

func (c *cbAgent) touchLazyExpiry(scope, col, key string) {
	done := make(chan struct{})
	if _, err := c.agent.Get(gocbcore.GetOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(5 * time.Second),
	}, func(_ *gocbcore.GetResult, _ error) { close(done) }); err == nil {
		<-done
	}
}

func baseLiveConfig(env testEnv, srcBucket, groupName string, port int, rCfg config.Redis) *config.Connector {
	return &config.Connector{
		Redis: rCfg,
		Dcp: dcpConfig.Dcp{
			Hosts:              []string{env.cbHost},
			Username:           env.cbUser,
			Password:           env.cbPass,
			BucketName:         srcBucket,
			RollbackMitigation: dcpConfig.RollbackMitigation{Disabled: true},
			API:                dcpConfig.API{Port: port},
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{
					Name: groupName,
					Membership: dcpConfig.DCPGroupMembership{
						Type:           "static",
						MemberNumber:   1,
						TotalMembers:   1,
						RebalanceDelay: 500 * time.Millisecond,
					},
				},
			},
			Metadata: dcpConfig.Metadata{
				Type:     dcpConfig.MetadataTypeCouchbase,
				ReadOnly: true,
				Config: map[string]string{
					"bucket":     "checkpoint-bucket-name",
					"scope":      "_default",
					"collection": "_default",
				},
			},
		},
	}
}

func startConnectorAsync(t *testing.T, c dcpredis.Connector) func() {
	t.Helper()
	done := make(chan struct{})
	panicCh := make(chan any, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				panicCh <- r
			}
			close(done)
		}()
		c.Start()
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			c.Close()
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Errorf("connector.Start did not exit within 30s after Close")
			}
			select {
			case r := <-panicCh:
				t.Errorf("connector.Start panicked: %v", r)
			default:
			}
		})
	}
	t.Cleanup(stop)
	return stop
}
