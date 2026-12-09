package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/redis/go-redis/v9"
)

const defaultPingTimeout = 10 * time.Second

// RedisClient covers standalone, Sentinel, and Cluster go-redis clients.
type RedisClient interface {
	redis.Cmdable
	Close() error
	Do(ctx context.Context, args ...any) *redis.Cmd
	Process(ctx context.Context, cmd redis.Cmder) error
}

// PoolStatsProvider is optionally implemented by RedisClient wrappers to expose go-redis PoolStats.
type PoolStatsProvider interface {
	PoolStats() *redis.PoolStats
}

type clientWrapper struct {
	*redis.Client
}

func (c *clientWrapper) Close() error {
	return c.Client.Close()
}

func (c *clientWrapper) Do(ctx context.Context, args ...any) *redis.Cmd {
	return c.Client.Do(ctx, args...)
}

func (c *clientWrapper) Process(ctx context.Context, cmd redis.Cmder) error {
	return c.Client.Process(ctx, cmd)
}

func (c *clientWrapper) PoolStats() *redis.PoolStats {
	return c.Client.PoolStats()
}

type clusterWrapper struct {
	*redis.ClusterClient
}

func (c *clusterWrapper) Close() error {
	return c.ClusterClient.Close()
}

func (c *clusterWrapper) Do(ctx context.Context, args ...any) *redis.Cmd {
	return c.ClusterClient.Do(ctx, args...)
}

func (c *clusterWrapper) Process(ctx context.Context, cmd redis.Cmder) error {
	return c.ClusterClient.Process(ctx, cmd)
}

func (c *clusterWrapper) PoolStats() *redis.PoolStats {
	return c.ClusterClient.PoolStats()
}

// NewRedisClient connects to the default (top-level) Redis instance.
func NewRedisClient(cfg config.Redis) (RedisClient, error) {
	return NewInstanceClient(cfg.DefaultInstance())
}

// NewInstanceClient connects to one Redis instance (Cluster > Sentinel > Standalone)
// and verifies connectivity with a bounded Ping timeout.
func NewInstanceClient(cfg config.RedisInstance) (RedisClient, error) {
	tlsCfg, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("failed to build Redis TLS config: %w", err)
	}

	var c RedisClient
	switch {
	case cfg.Cluster != nil && len(cfg.Cluster.Addrs) > 0:
		c = newClusterClient(cfg, tlsCfg)
	case cfg.Sentinel != nil && len(cfg.Sentinel.SentinelAddrs) > 0:
		c = newSentinelClient(cfg, tlsCfg)
	default:
		c = newStandaloneClient(cfg, tlsCfg)
	}

	pingTimeout := cfg.DialTimeout
	if pingTimeout <= 0 {
		pingTimeout = defaultPingTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()

	if _, err := c.Ping(ctx).Result(); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("failed to connect to Redis: %s", config.SanitizeCredentialsInText(err.Error()))
	}
	return c, nil
}

func buildTLSConfig(cfg *config.RedisTLS) (*tls.Config, error) {
	if cfg == nil {
		return nil, nil
	}
	if !cfg.Enabled && cfg.RootCAPath == "" && cfg.CertPath == "" && cfg.KeyPath == "" && !cfg.InsecureSkipVerify {
		return nil, nil
	}
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // explicit opt-in for self-signed dev/test clusters
		ServerName:         cfg.ServerName,
	}
	if cfg.RootCAPath != "" {
		pemBytes, err := os.ReadFile(cfg.RootCAPath)
		if err != nil {
			return nil, fmt.Errorf("read root CA %q: %w", cfg.RootCAPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse root CA %q: no valid PEM certificates found", cfg.RootCAPath)
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.CertPath != "" || cfg.KeyPath != "" {
		if cfg.CertPath == "" || cfg.KeyPath == "" {
			return nil, errors.New("both certPath and keyPath must be set for mTLS")
		}
		cert, err := tls.LoadX509KeyPair(cfg.CertPath, cfg.KeyPath)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func newStandaloneClient(cfg config.RedisInstance, tlsCfg *tls.Config) RedisClient {
	port := cfg.Port
	if port == 0 {
		port = config.DefaultPort
	}
	options := &redis.Options{
		Addr:         net.JoinHostPort(cfg.Host, strconv.Itoa(int(port))),
		Username:     cfg.Username,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
		TLSConfig:    tlsCfg,
	}
	return &clientWrapper{redis.NewClient(options)}
}

func newSentinelClient(cfg config.RedisInstance, tlsCfg *tls.Config) RedisClient {
	options := &redis.FailoverOptions{
		MasterName:       cfg.Sentinel.MasterName,
		SentinelAddrs:    cfg.Sentinel.SentinelAddrs,
		Username:         cfg.Username,
		Password:         cfg.Password,
		SentinelUsername: cfg.Sentinel.Username,
		SentinelPassword: cfg.Sentinel.Password,
		DB:               cfg.DB,
		DialTimeout:      cfg.DialTimeout,
		ReadTimeout:      cfg.ReadTimeout,
		WriteTimeout:     cfg.WriteTimeout,
		PoolSize:         cfg.PoolSize,
		MinIdleConns:     cfg.MinIdleConns,
		TLSConfig:        tlsCfg,
	}
	return &clientWrapper{redis.NewFailoverClient(options)}
}

func newClusterClient(cfg config.RedisInstance, tlsCfg *tls.Config) RedisClient {
	username := cfg.Username
	if cfg.Cluster.Username != "" {
		username = cfg.Cluster.Username
	}
	password := cfg.Password
	if cfg.Cluster.Password != "" {
		password = cfg.Cluster.Password
	}
	options := &redis.ClusterOptions{
		Addrs:          cfg.Cluster.Addrs,
		Username:       username,
		Password:       password,
		RouteByLatency: cfg.Cluster.RouteByLatency,
		RouteRandomly:  cfg.Cluster.RouteRandomly,
		ReadOnly:       cfg.Cluster.ReadOnly,
		DialTimeout:    cfg.DialTimeout,
		ReadTimeout:    cfg.ReadTimeout,
		WriteTimeout:   cfg.WriteTimeout,
		PoolSize:       cfg.PoolSize,
		MinIdleConns:   cfg.MinIdleConns,
		TLSConfig:      tlsCfg,
	}
	return &clusterWrapper{redis.NewClusterClient(options)}
}
