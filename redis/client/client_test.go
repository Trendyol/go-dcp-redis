package client

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/alicebob/miniredis/v2"
)

func TestNewRedisClientStandaloneMiniredis(t *testing.T) {
	m := miniredis.RunT(t)
	c, err := NewRedisClient(config.Redis{
		Host:        m.Host(),
		Port:        uint16(m.Server().Addr().Port),
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewRedisClient: %v", err)
	}
	defer func() { _ = c.Close() }()

	if err := c.Set(t.Context(), "k", "v", 0).Err(); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if res, err := c.Do(t.Context(), "GET", "k").Text(); err != nil || res != "v" {
		t.Fatalf("Do(GET): %q %v", res, err)
	}
	cmd := c.Get(t.Context(), "k")
	if err := c.Process(t.Context(), cmd); err != nil {
		t.Fatalf("Process: %v", err)
	}
	psp, ok := c.(PoolStatsProvider)
	if !ok || psp.PoolStats() == nil {
		t.Fatal("expected PoolStatsProvider with non-nil stats")
	}
}

func TestBuildTLSConfigAndErrors(t *testing.T) {
	if cfg, err := buildTLSConfig(nil); err != nil || cfg != nil {
		t.Fatalf("nil TLS = (%v,%v)", cfg, err)
	}
	if cfg, err := buildTLSConfig(&config.RedisTLS{}); err != nil || cfg != nil {
		t.Fatalf("disabled TLS = (%v,%v)", cfg, err)
	}
	cfg, err := buildTLSConfig(&config.RedisTLS{Enabled: true, InsecureSkipVerify: true, ServerName: "redis.local"})
	if err != nil || cfg == nil || !cfg.InsecureSkipVerify || cfg.ServerName != "redis.local" {
		t.Fatalf("enabled TLS = (%+v,%v)", cfg, err)
	}

	dir := t.TempDir()
	// Generate self-signed cert + key to test CA & mTLS loading.
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	badPath := filepath.Join(dir, "bad.pem")
	_ = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)
	_ = os.WriteFile(badPath, []byte("not-pem"), 0o600)

	mtls, err := buildTLSConfig(&config.RedisTLS{Enabled: true, RootCAPath: certPath, CertPath: certPath, KeyPath: keyPath})
	if err != nil || mtls == nil || mtls.RootCAs == nil || len(mtls.Certificates) != 1 {
		t.Fatalf("mTLS = (%+v,%v)", mtls, err)
	}
	if _, err := buildTLSConfig(&config.RedisTLS{RootCAPath: filepath.Join(dir, "missing.pem")}); err == nil {
		t.Fatal("expected missing CA error")
	}
	if _, err := buildTLSConfig(&config.RedisTLS{RootCAPath: badPath}); err == nil {
		t.Fatal("expected invalid PEM error")
	}
	if _, err := buildTLSConfig(&config.RedisTLS{CertPath: certPath}); err == nil {
		t.Fatal("expected missing keyPath error")
	}
	if _, err := buildTLSConfig(&config.RedisTLS{CertPath: badPath, KeyPath: keyPath}); err == nil {
		t.Fatal("expected invalid keypair error")
	}
}

func TestClientConstructorsAndFailurePaths(t *testing.T) {
	// Sentinel constructor preserves fallback credentials.
	sc := newSentinelClient(config.RedisInstance{
		Username: "u",
		Password: "p",
		Sentinel: &config.RedisSentinel{
			MasterName:    "mymaster",
			SentinelAddrs: []string{"127.0.0.1:1"},
			Username:      "su",
			Password:      "sp",
		},
	}, nil)
	_ = sc.Close()

	// Cluster constructor wraps ClusterClient and exposes PoolStats.
	cc := newClusterClient(config.RedisInstance{
		Username: "u",
		Password: "p",
		Cluster: &config.RedisCluster{
			Addrs:          []string{"127.0.0.1:1"},
			Username:       "cu",
			Password:       "cp",
			RouteByLatency: true,
			ReadOnly:       true,
		},
	}, nil)
	if psp, ok := cc.(PoolStatsProvider); !ok || psp.PoolStats() == nil {
		t.Fatal("expected cluster PoolStats")
	}
	_ = cc.Close()

	// Priority: Cluster > Sentinel > Standalone (dial fails fast against port 1).
	_, err := NewInstanceClient(config.RedisInstance{
		Host:        "127.0.0.1",
		Port:        1,
		DialTimeout: 100 * time.Millisecond,
		Cluster:     &config.RedisCluster{Addrs: []string{"127.0.0.1:1"}},
		Sentinel:    &config.RedisSentinel{MasterName: "mymaster", SentinelAddrs: []string{"127.0.0.1:1"}},
	})
	if err == nil {
		t.Fatal("expected dial error against port 1")
	}
	_, err = NewInstanceClient(config.RedisInstance{
		Host:        "127.0.0.1",
		Port:        1,
		DialTimeout: 100 * time.Millisecond,
		Sentinel:    &config.RedisSentinel{MasterName: "mymaster", SentinelAddrs: []string{"127.0.0.1:1"}},
	})
	if err == nil {
		t.Fatal("expected sentinel dial error against port 1")
	}
	_, err = NewInstanceClient(config.RedisInstance{
		Host: "127.0.0.1",
		Port: 1,
		TLS:  &config.RedisTLS{RootCAPath: "/nonexistent/ca.pem"},
	})
	if err == nil {
		t.Fatal("expected TLS build error")
	}
}

func TestSentinelCredentialsSeparatedFromRedisNodeCredentials(t *testing.T) {
	c := newSentinelClient(config.RedisInstance{
		Username: "redis-user",
		Password: "redis-pass",
		DB:       2,
		Sentinel: &config.RedisSentinel{
			MasterName:    "mymaster",
			SentinelAddrs: []string{"127.0.0.1:26379"},
			Username:      "sentinel-user",
			Password:      "sentinel-pass",
		},
	}, nil)
	defer c.Close()

	wrapper, ok := c.(*clientWrapper)
	if !ok {
		t.Fatalf("expected *clientWrapper, got %T", c)
	}
	opts := wrapper.Options()
	if opts.Username != "redis-user" || opts.Password != "redis-pass" {
		t.Fatalf("expected Redis node creds preserved, got user=%q pass=%q", opts.Username, opts.Password)
	}
	if opts.DB != 2 {
		t.Fatalf("expected DB=2, got %d", opts.DB)
	}
}
