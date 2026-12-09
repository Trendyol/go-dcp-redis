package config

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
)

func validTestConnector() *Connector {
	cfg := &Connector{
		Redis: Redis{
			Host:     "localhost",
			Port:     6379,
			Username: "default",
			Password: "redis-secret-pass",
		},
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{"couchbase://srcu:srcsecret@127.0.0.1:8091"},
			Username:   "srcu",
			Password:   "dcp-secret-pass",
			BucketName: "src",
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func TestConnectorApplyDefaultsAndPreserveCallerSettings(t *testing.T) {
	var nilCfg *Connector
	nilCfg.ApplyDefaults()

	cfg := Connector{
		Redis: Redis{
			CollectionKeyMapping: []CollectionKeyMapping{{Collection: "test"}},
			Instances: map[string]RedisInstance{
				"eu": {Host: "redis-eu"},
				"us": {Host: "redis-us", Port: 6380},
			},
		},
	}
	cfg.ApplyDefaults()

	if cfg.Redis.Port != DefaultPort || cfg.Redis.BatchTickerDuration != DefaultBatchTickerDuration ||
		cfg.Redis.BatchSizeLimit != DefaultBatchSizeLimit || cfg.Redis.ConcurrentRequest != DefaultConcurrentRequest ||
		cfg.Redis.MaxRetries != DefaultMaxRetries || cfg.Redis.RequestTimeout != DefaultRequestTimeout ||
		cfg.Redis.DialTimeout != DefaultDialTimeout || cfg.Redis.ReadTimeout != DefaultReadTimeout ||
		cfg.Redis.WriteTimeout != DefaultWriteTimeout || cfg.Redis.PoolSize != 16 || cfg.Redis.MinIdleConns != 4 {
		t.Fatalf("unexpected defaults: %+v", cfg.Redis)
	}
	if cfg.Redis.CollectionKeyMapping[0].StorageType != "string" {
		t.Fatalf("expected string storageType, got %q", cfg.Redis.CollectionKeyMapping[0].StorageType)
	}
	if cfg.Redis.Instances["eu"].Port != 6379 || cfg.Redis.Instances["us"].Port != 6380 {
		t.Fatalf("unexpected instance ports: %+v", cfg.Redis.Instances)
	}
	if cfg.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityHigh {
		t.Fatalf("expected default priority high, got %q", cfg.Dcp.Dcp.Config.Priority)
	}
	if cfg.Dcp.Checkpoint.Type != "auto" || cfg.Dcp.Checkpoint.Interval != 0 {
		t.Fatalf("expected checkpoint auto with 0 interval (go-dcp 60s), got %+v", cfg.Dcp.Checkpoint)
	}

	custom := Connector{
		Redis: Redis{
			Port:                6380,
			BatchTickerDuration: 5 * time.Second,
			BatchSizeLimit:      500,
			ConcurrentRequest:   8,
			MaxRetries:          -1,
			RequestTimeout:      12 * time.Second,
			PoolSize:            64,
			MinIdleConns:        10,
		},
		Dcp: dcpConfig.Dcp{
			Checkpoint: dcpConfig.Checkpoint{Type: "  MANUAL "},
			Dcp:        dcpConfig.ExternalDcp{Config: dcpConfig.ExternalDcpConfig{Priority: "low"}},
		},
	}
	custom.ApplyDefaults()
	if custom.Redis.Port != 6380 || custom.Redis.BatchTickerDuration != 5*time.Second ||
		custom.Redis.MaxRetries != -1 || custom.Redis.PoolSize != 64 ||
		custom.Dcp.Dcp.Config.Priority != "low" || custom.Dcp.Checkpoint.Type != "manual" {
		t.Fatalf("caller values overwritten: %+v", custom)
	}
}

func TestCloneDeepCopies(t *testing.T) {
	var nilCfg *Connector
	if nilCfg.Clone() != nil {
		t.Fatal("expected nil Clone")
	}

	orig := validTestConnector()
	orig.Redis.Sentinel = &RedisSentinel{MasterName: "m", SentinelAddrs: []string{"s1:26379"}}
	orig.Redis.Cluster = &RedisCluster{Addrs: []string{"c1:7000"}}
	orig.Redis.TLS = &RedisTLS{Enabled: true, ServerName: "s"}
	orig.Redis.Instances = map[string]RedisInstance{
		"eu": {Host: "redis-eu", Sentinel: &RedisSentinel{SentinelAddrs: []string{"es:26379"}}},
	}
	orig.Redis.CollectionKeyMapping = []CollectionKeyMapping{{Collection: "orders", Target: "eu"}}

	cp := orig.Clone()
	cp.Redis.Sentinel.SentinelAddrs[0] = "mut"
	cp.Redis.Cluster.Addrs[0] = "mut"
	cp.Redis.TLS.ServerName = "mut"
	cp.Redis.Instances["eu"] = RedisInstance{Host: "mut"}
	cp.Redis.CollectionKeyMapping[0].Target = "mut"
	cp.Dcp.Hosts[0] = "mut"

	if orig.Redis.Sentinel.SentinelAddrs[0] != "s1:26379" || orig.Redis.Cluster.Addrs[0] != "c1:7000" ||
		orig.Redis.TLS.ServerName != "s" || orig.Redis.Instances["eu"].Host != "redis-eu" ||
		orig.Redis.CollectionKeyMapping[0].Target != "eu" || orig.Dcp.Hosts[0] == "mut" {
		t.Fatal("Clone did not deep copy")
	}
}

func TestRedisDefaultInstanceAndValidate(t *testing.T) {
	sentinel := &RedisSentinel{MasterName: "mymaster"}
	cfg := Redis{
		Host:     "localhost",
		Port:     6380,
		Username: "user",
		Password: "pass",
		DB:       2,
		Sentinel: sentinel,
	}
	got := cfg.DefaultInstance()
	if got.Host != "localhost" || got.Port != 6380 || got.DB != 2 || got.Sentinel != sentinel {
		t.Fatalf("DefaultInstance() = %+v", got)
	}
	if !cfg.HasAddress() || (&Redis{}).HasAddress() {
		t.Fatal("unexpected HasAddress")
	}

	instances := map[string]RedisInstance{"eu": {Host: "redis-eu"}}
	tests := []struct {
		name    string
		wantErr string
		redis   Redis
	}{
		{name: "no targets", redis: Redis{CollectionKeyMapping: []CollectionKeyMapping{{Collection: "users"}}}},
		{name: "known target", redis: Redis{Instances: instances, CollectionKeyMapping: []CollectionKeyMapping{{Collection: "users", Target: "eu"}}}},
		{name: "unknown target", redis: Redis{Instances: instances, CollectionKeyMapping: []CollectionKeyMapping{{Collection: "users", Target: "us"}}}, wantErr: `collection "users": unknown redis target "us"`},
		{name: "target without instances", redis: Redis{CollectionKeyMapping: []CollectionKeyMapping{{Collection: "users", Target: "eu"}}}, wantErr: `collection "users": unknown redis target "eu"`},
		{name: "instance without address", redis: Redis{Instances: map[string]RedisInstance{"eu": {Port: 6379}}}, wantErr: `redis instance "eu": host, sentinel or cluster is required`},
		{name: "sentinel instance", redis: Redis{Instances: map[string]RedisInstance{"eu": {Sentinel: &RedisSentinel{MasterName: "mymaster", SentinelAddrs: []string{"sentinel:26379"}}}}}},
		{name: "cluster instance", redis: Redis{Instances: map[string]RedisInstance{"eu": {Cluster: &RedisCluster{Addrs: []string{"node:7000"}}}}}},
		{name: "bad storageType", redis: Redis{CollectionKeyMapping: []CollectionKeyMapping{{Collection: "u", StorageType: "xml"}}}, wantErr: "unsupported storageType"},
		{name: "negative mapping ttl", redis: Redis{CollectionKeyMapping: []CollectionKeyMapping{{Collection: "u", TTL: -time.Second}}}, wantErr: "ttl cannot be negative"},
		{name: "control char host", redis: Redis{Host: "bad\nhost"}, wantErr: "control characters"},
		{name: "negative db", redis: Redis{Host: "localhost", DB: -1}, wantErr: "db: cannot be negative"},
		{name: "negative dial timeout", redis: Redis{Host: "localhost", DialTimeout: -time.Second}, wantErr: "cannot be negative"},
		{name: "poolSize too large", redis: Redis{Host: "localhost", PoolSize: maxPoolSizeLimit + 1}, wantErr: "poolSize"},
		{name: "negative minIdle", redis: Redis{Host: "localhost", MinIdleConns: -1}, wantErr: "minIdleConns"},
		{name: "sentinel missing master", redis: Redis{Sentinel: &RedisSentinel{SentinelAddrs: []string{"s:26379"}}}, wantErr: "masterName"},
		{name: "sentinel bad addr", redis: Redis{Sentinel: &RedisSentinel{MasterName: "m", SentinelAddrs: []string{" s:26379"}}}, wantErr: "invalid address"},
		{name: "cluster bad addr", redis: Redis{Cluster: &RedisCluster{Addrs: []string{"c:7000\n"}}}, wantErr: "invalid address"},
		{name: "tls partial mtls", redis: Redis{Host: "localhost", TLS: &RedisTLS{CertPath: "/a.pem"}}, wantErr: "certPath and keyPath"},
		{name: "tls control char", redis: Redis{Host: "localhost", TLS: &RedisTLS{ServerName: "a\x00"}}, wantErr: "control characters"},
		{name: "batchSize too large", redis: Redis{BatchSizeLimit: maxBatchSizeLimit + 1}, wantErr: "batchSizeLimit"},
		{name: "bad byte limit", redis: Redis{BatchByteSizeLimit: "invalid"}, wantErr: "batchByteSizeLimit"},
		{name: "negative ticker", redis: Redis{BatchTickerDuration: -time.Second}, wantErr: "batchTickerDuration"},
		{name: "concurrent too large", redis: Redis{ConcurrentRequest: maxConcurrentRequest + 1}, wantErr: "concurrentRequest"},
		{name: "maxRetries too small", redis: Redis{MaxRetries: -2}, wantErr: "maxRetries"},
		{name: "negative defaultTTL", redis: Redis{DefaultTTL: -time.Second}, wantErr: "defaultTTL"},
		{name: "negative requestTimeout", redis: Redis{RequestTimeout: -time.Second}, wantErr: "requestTimeout"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.redis.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Validate() = %v, want substring %q", err, tt.wantErr)
			}
		})
	}

	var nilConn *Connector
	if err := nilConn.Validate(); err == nil {
		t.Fatal("expected error for nil Connector")
	}
	var nilRedis *Redis
	if err := nilRedis.Validate(); err == nil {
		t.Fatal("expected error for nil Redis")
	}
	if err := nilRedis.ValidateRuntime(); err == nil {
		t.Fatal("expected error for nil Redis runtime")
	}
	badCP := validTestConnector()
	badCP.Dcp.Checkpoint.Type = "bad"
	if err := badCP.Validate(); err == nil {
		t.Fatal("expected invalid checkpoint.type error")
	}
}

func TestNormalizeCheckpointAndParseByteLimit(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
		err  bool
	}{
		{"", "auto", false},
		{"AUTO", "auto", false},
		{" manual ", "manual", false},
		{"periodic", "", true},
	} {
		got, err := NormalizeCheckpointType(tc.in)
		if (err != nil) != tc.err || got != tc.want {
			t.Errorf("NormalizeCheckpointType(%q)=(%q,%v) want (%q,%v)", tc.in, got, err, tc.want, tc.err)
		}
	}

	for _, tc := range []struct {
		raw  any
		want int64
	}{
		{1024, 1024},
		{int64(2048), 2048},
		{uint64(4096), 4096},
		{float64(8192), 8192},
		{"2kb", 2048},
		{"10mb", 10 << 20},
		{"1gib", 1 << 30},
	} {
		got, err := ParseBatchByteSizeLimit(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("ParseBatchByteSizeLimit(%v)=(%d,%v) want %d", tc.raw, got, err, tc.want)
		}
	}
	for _, bad := range []any{nil, 0, -1, uint64(math.MaxUint64), math.NaN(), math.Inf(1), 1.5, "", "0mb", "2gb", "abc", struct{}{}} {
		if _, err := ParseBatchByteSizeLimit(bad); err == nil {
			t.Errorf("expected error for %#v", bad)
		}
	}
	if (&Redis{BatchByteSizeLimit: "bad"}).BatchByteSizeLimitBytes() != DefaultBatchByteSizeLimit {
		t.Fatal("expected fallback default byte limit")
	}
}

func TestSanitizeAndRedaction(t *testing.T) {
	if SanitizeCredentialsInText("") != "" || SanitizeCredentialsInText("plain") != "plain" {
		t.Fatal("unexpected plain sanitize")
	}
	in := "keep https://public.example.com/a(b)[c]{d} and scrub (redis://u:secret(1)@r.local:6379/0), redis://tok@r2:6379; ok."
	got := SanitizeCredentialsInText(in)
	if strings.Contains(got, "secret") || strings.Contains(got, "tok@") {
		t.Fatalf("leaked secret in %q", got)
	}
	if !strings.Contains(got, "https://public.example.com/a(b)[c]{d}") || !strings.Contains(got, "u:*****@r.local:6379/0)") {
		t.Fatalf("corrupted sanitized text: %q", got)
	}

	cfg := validTestConnector()
	cfg.Redis.Sentinel = &RedisSentinel{MasterName: "m", Password: "sent-secret", SentinelAddrs: []string{"redis://su:spw@s:26379"}}
	cfg.Redis.Cluster = &RedisCluster{Password: "clus-secret", Addrs: []string{"redis://cu:cpw@c:7000"}}
	cfg.Redis.Instances = map[string]RedisInstance{
		"eu": {Host: "redis://eu:eupw@r-eu:6379", Password: "inst-secret"},
	}
	cfg.Dcp.API.AuthToken = "api-secret"
	cfg.Dcp.Metadata.Config = map[string]string{
		"bucket":   "meta",
		"password": "meta-secret",
		"endpoint": "https://mu:mpw@m.local",
		"empty":    "",
	}

	rendered := cfg.String()
	for _, s := range []string{"redis-secret-pass", "dcp-secret-pass", "srcsecret", "sent-secret", "spw", "clus-secret", "cpw", "eupw", "inst-secret", "api-secret", "meta-secret", "mpw"} {
		if strings.Contains(rendered, s) {
			t.Fatalf("secret %q leaked in %s", s, rendered)
		}
	}
	if !json.Valid([]byte(rendered)) || cfg.LogValue().String() != rendered {
		t.Fatal("invalid Connector JSON/LogValue")
	}
	if cfg.Redis.LogValue().String() != cfg.Redis.String() || cfg.Redis.Instances["eu"].String() == "" {
		t.Fatal("invalid Redis/RedisInstance String/LogValue")
	}
}
