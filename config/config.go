package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	dcpConfig "github.com/Trendyol/go-dcp/config"
)

const (
	DefaultBatchTickerDuration = time.Second
	DefaultBatchSizeLimit      = 1000
	DefaultBatchByteSizeLimit  = 10 * 1024 * 1024
	DefaultMaxRetries          = 30
	DefaultConcurrentRequest   = 4
	DefaultRequestTimeout      = 30 * time.Second
	DefaultDialTimeout         = 5 * time.Second
	DefaultReadTimeout         = 10 * time.Second
	DefaultWriteTimeout        = 10 * time.Second
	DefaultPort                = 6379

	minBatchSizeLimit    = 1
	maxBatchSizeLimit    = 1_000_000
	maxBatchByteSize     = 1 << 30 // 1 GiB
	minConcurrentRequest = 1
	maxConcurrentRequest = 256
	maxRetriesLimit      = 100
	maxPoolSizeLimit     = 1024
	defaultDCPPriority   = dcpConfig.DcpPriorityHigh

	redactedValue = "*****"
)

// RedisTLS configures TLS/mTLS connections to Redis standalone, Sentinel, or Cluster nodes.
type RedisTLS struct {
	RootCAPath         string `yaml:"rootCAPath,omitempty" mapstructure:"rootCAPath"`
	CertPath           string `yaml:"certPath,omitempty" mapstructure:"certPath"`
	KeyPath            string `yaml:"keyPath,omitempty" mapstructure:"keyPath"`
	ServerName         string `yaml:"serverName,omitempty" mapstructure:"serverName"`
	Enabled            bool   `yaml:"enabled,omitempty" mapstructure:"enabled"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify,omitempty" mapstructure:"insecureSkipVerify"`
}

// RedisSentinel holds Redis Sentinel failover settings.
type RedisSentinel struct {
	MasterName    string   `yaml:"masterName" mapstructure:"masterName"`
	Username      string   `yaml:"username,omitempty" mapstructure:"username"`
	Password      string   `yaml:"password,omitempty" mapstructure:"password"`
	SentinelAddrs []string `yaml:"sentinelAddrs" mapstructure:"sentinelAddrs"`
}

// RedisCluster holds Redis Cluster node and routing settings.
type RedisCluster struct {
	Username       string   `yaml:"username,omitempty" mapstructure:"username"`
	Password       string   `yaml:"password,omitempty" mapstructure:"password"`
	Addrs          []string `yaml:"addrs" mapstructure:"addrs"`
	RouteByLatency bool     `yaml:"routeByLatency,omitempty" mapstructure:"routeByLatency"`
	RouteRandomly  bool     `yaml:"routeRandomly,omitempty" mapstructure:"routeRandomly"`
	ReadOnly       bool     `yaml:"readOnly,omitempty" mapstructure:"readOnly"`
}

// RedisInstance is the connection config of one Redis deployment (standalone, Sentinel, or Cluster).
type RedisInstance struct {
	Sentinel     *RedisSentinel `yaml:"sentinel,omitempty" mapstructure:"sentinel"`
	Cluster      *RedisCluster  `yaml:"cluster,omitempty" mapstructure:"cluster"`
	TLS          *RedisTLS      `yaml:"tls,omitempty" mapstructure:"tls"`
	Host         string         `yaml:"host" mapstructure:"host"`
	Username     string         `yaml:"username" mapstructure:"username"`
	Password     string         `yaml:"password" mapstructure:"password"`
	DialTimeout  time.Duration  `yaml:"dialTimeout,omitempty" mapstructure:"dialTimeout"`
	ReadTimeout  time.Duration  `yaml:"readTimeout,omitempty" mapstructure:"readTimeout"`
	WriteTimeout time.Duration  `yaml:"writeTimeout,omitempty" mapstructure:"writeTimeout"`
	PoolSize     int            `yaml:"poolSize,omitempty" mapstructure:"poolSize"`
	MinIdleConns int            `yaml:"minIdleConns,omitempty" mapstructure:"minIdleConns"`
	DB           int            `yaml:"db" mapstructure:"db"`
	Port         uint16         `yaml:"port" mapstructure:"port"`
}

// CollectionKeyMapping configures key naming, storage type, TTL, and optional target instance per collection.
// Collection accepts either "collection" or qualified "scope.collection" (higher precedence).
type CollectionKeyMapping struct {
	Collection  string        `yaml:"collection" mapstructure:"collection"`
	KeyPrefix   string        `yaml:"keyPrefix" mapstructure:"keyPrefix"`
	KeySuffix   string        `yaml:"keySuffix" mapstructure:"keySuffix"`
	StorageType string        `yaml:"storageType" mapstructure:"storageType"`
	HashField   string        `yaml:"hashField,omitempty" mapstructure:"hashField"`
	Target      string        `yaml:"target,omitempty" mapstructure:"target"`
	TTL         time.Duration `yaml:"ttl" mapstructure:"ttl"`
}

// Redis holds target Redis connection, multi-instance routing, batching, pipelining, and retry settings.
type Redis struct {
	BatchByteSizeLimit   any                      `yaml:"batchByteSizeLimit" mapstructure:"batchByteSizeLimit"`
	Sentinel             *RedisSentinel           `yaml:"sentinel,omitempty" mapstructure:"sentinel"`
	Instances            map[string]RedisInstance `yaml:"instances,omitempty" mapstructure:"instances"`
	Cluster              *RedisCluster            `yaml:"cluster,omitempty" mapstructure:"cluster"`
	TLS                  *RedisTLS                `yaml:"tls,omitempty" mapstructure:"tls"`
	Password             string                   `yaml:"password" mapstructure:"password"`
	Host                 string                   `yaml:"host" mapstructure:"host"`
	Username             string                   `yaml:"username" mapstructure:"username"`
	CollectionKeyMapping []CollectionKeyMapping   `yaml:"collectionKeyMapping,omitempty" mapstructure:"collectionKeyMapping"`
	BatchTickerDuration  time.Duration            `yaml:"batchTickerDuration" mapstructure:"batchTickerDuration"`
	DefaultTTL           time.Duration            `yaml:"defaultTTL" mapstructure:"defaultTTL"`
	RequestTimeout       time.Duration            `yaml:"requestTimeout,omitempty" mapstructure:"requestTimeout"`
	DialTimeout          time.Duration            `yaml:"dialTimeout,omitempty" mapstructure:"dialTimeout"`
	ReadTimeout          time.Duration            `yaml:"readTimeout,omitempty" mapstructure:"readTimeout"`
	WriteTimeout         time.Duration            `yaml:"writeTimeout,omitempty" mapstructure:"writeTimeout"`
	DB                   int                      `yaml:"db" mapstructure:"db"`
	BatchSizeLimit       int                      `yaml:"batchSizeLimit" mapstructure:"batchSizeLimit"`
	ConcurrentRequest    int                      `yaml:"concurrentRequest,omitempty" mapstructure:"concurrentRequest"`
	MaxRetries           int                      `yaml:"maxRetries" mapstructure:"maxRetries"`
	PoolSize             int                      `yaml:"poolSize,omitempty" mapstructure:"poolSize"`
	MinIdleConns         int                      `yaml:"minIdleConns,omitempty" mapstructure:"minIdleConns"`
	Port                 uint16                   `yaml:"port" mapstructure:"port"`
}

// Connector combines source go-dcp settings with target Redis sink settings.
type Connector struct {
	Redis Redis         `yaml:"redis" mapstructure:"redis"`
	Dcp   dcpConfig.Dcp `yaml:",inline" mapstructure:",squash"`
}

// Clone returns a deep copy of RedisInstance.
func (i RedisInstance) Clone() RedisInstance {
	cp := i
	if i.Sentinel != nil {
		s := *i.Sentinel
		s.SentinelAddrs = slices.Clone(i.Sentinel.SentinelAddrs)
		cp.Sentinel = &s
	}
	if i.Cluster != nil {
		cl := *i.Cluster
		cl.Addrs = slices.Clone(i.Cluster.Addrs)
		cp.Cluster = &cl
	}
	if i.TLS != nil {
		t := *i.TLS
		cp.TLS = &t
	}
	return cp
}

// Clone returns a deep copy of Redis so defaulting cannot mutate caller structs.
func (r Redis) Clone() Redis {
	cp := r
	if r.Sentinel != nil {
		s := *r.Sentinel
		s.SentinelAddrs = slices.Clone(r.Sentinel.SentinelAddrs)
		cp.Sentinel = &s
	}
	if r.Cluster != nil {
		cl := *r.Cluster
		cl.Addrs = slices.Clone(r.Cluster.Addrs)
		cp.Cluster = &cl
	}
	if r.TLS != nil {
		t := *r.TLS
		cp.TLS = &t
	}
	if r.Instances != nil {
		cp.Instances = make(map[string]RedisInstance, len(r.Instances))
		for k, v := range r.Instances {
			cp.Instances[k] = v.Clone()
		}
	}
	if r.CollectionKeyMapping != nil {
		cp.CollectionKeyMapping = slices.Clone(r.CollectionKeyMapping)
	}
	return cp
}

// Clone returns a deep copy of Connector.
func (c *Connector) Clone() *Connector {
	if c == nil {
		return nil
	}
	cp := &Connector{
		Redis: c.Redis.Clone(),
	}
	if dcpClone := c.Dcp.Clone(); dcpClone != nil {
		cp.Dcp = *dcpClone
	}
	return cp
}

// DefaultInstance returns the top-level redis block as a RedisInstance.
func (r *Redis) DefaultInstance() RedisInstance {
	return RedisInstance{
		Host:         r.Host,
		Port:         r.Port,
		Username:     r.Username,
		Password:     r.Password,
		DB:           r.DB,
		Sentinel:     r.Sentinel,
		Cluster:      r.Cluster,
		TLS:          r.TLS,
		DialTimeout:  r.DialTimeout,
		ReadTimeout:  r.ReadTimeout,
		WriteTimeout: r.WriteTimeout,
		PoolSize:     r.PoolSize,
		MinIdleConns: r.MinIdleConns,
	}
}

// BatchByteSizeLimitBytes returns BatchByteSizeLimit in bytes, falling back to the default.
func (r *Redis) BatchByteSizeLimitBytes() int {
	if r == nil || r.BatchByteSizeLimit == nil || r.BatchByteSizeLimit == "" {
		return DefaultBatchByteSizeLimit
	}
	n, err := ParseBatchByteSizeLimit(r.BatchByteSizeLimit)
	if err != nil {
		return DefaultBatchByteSizeLimit
	}
	return int(n)
}

// NormalizeCheckpointType normalizes checkpoint.type to "auto" (default) or "manual".
func NormalizeCheckpointType(cpType string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(cpType)) {
	case "", "auto":
		return "auto", nil
	case "manual":
		return "manual", nil
	default:
		return "", fmt.Errorf("checkpoint.type: invalid value %q (expected \"auto\" or \"manual\")", cpType)
	}
}

// ApplyDefaults populates zero-valued fields with tuned defaults without overwriting caller values.
func (c *Connector) ApplyDefaults() {
	if c == nil {
		return
	}
	c.Redis.applyDefaults()
	if strings.TrimSpace(c.Dcp.Dcp.Config.Priority) == "" {
		c.Dcp.Dcp.Config.Priority = defaultDCPPriority
	}
	if norm, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err == nil {
		c.Dcp.Checkpoint.Type = norm
	}
}

func (r *Redis) applyDefaults() {
	if r.Port == 0 {
		r.Port = DefaultPort
	}
	if r.BatchTickerDuration == 0 {
		r.BatchTickerDuration = DefaultBatchTickerDuration
	}
	if r.BatchSizeLimit == 0 {
		r.BatchSizeLimit = DefaultBatchSizeLimit
	}
	if r.BatchByteSizeLimit == nil || r.BatchByteSizeLimit == "" {
		r.BatchByteSizeLimit = DefaultBatchByteSizeLimit
	}
	if r.MaxRetries == 0 {
		r.MaxRetries = DefaultMaxRetries
	}
	if r.ConcurrentRequest == 0 {
		r.ConcurrentRequest = DefaultConcurrentRequest
	}
	if r.RequestTimeout == 0 {
		r.RequestTimeout = DefaultRequestTimeout
	}
	r.applyTimeoutAndPoolDefaults()
	r.applyInstanceAndMappingDefaults()
}

func (r *Redis) applyTimeoutAndPoolDefaults() {
	if r.DialTimeout == 0 {
		r.DialTimeout = DefaultDialTimeout
	}
	if r.ReadTimeout == 0 {
		r.ReadTimeout = DefaultReadTimeout
	}
	if r.WriteTimeout == 0 {
		r.WriteTimeout = DefaultWriteTimeout
	}
	if r.PoolSize == 0 {
		r.PoolSize = max(r.ConcurrentRequest*4, 16)
	}
	if r.MinIdleConns == 0 {
		r.MinIdleConns = min(max(r.ConcurrentRequest, 4), r.PoolSize)
	}
}

func (r *Redis) applyInstanceAndMappingDefaults() {
	for name, inst := range r.Instances {
		if inst.Port == 0 {
			inst.Port = DefaultPort
		}
		if inst.DialTimeout == 0 {
			inst.DialTimeout = r.DialTimeout
		}
		if inst.ReadTimeout == 0 {
			inst.ReadTimeout = r.ReadTimeout
		}
		if inst.WriteTimeout == 0 {
			inst.WriteTimeout = r.WriteTimeout
		}
		if inst.PoolSize == 0 {
			inst.PoolSize = r.PoolSize
		}
		if inst.MinIdleConns == 0 {
			inst.MinIdleConns = min(r.MinIdleConns, inst.PoolSize)
		}
		r.Instances[name] = inst
	}
	for i := range r.CollectionKeyMapping {
		if r.CollectionKeyMapping[i].StorageType == "" {
			r.CollectionKeyMapping[i].StorageType = "string"
		}
	}
}

// Validate checks checkpoint.type and all Redis configuration fields.
func (c *Connector) Validate() error {
	if c == nil {
		return errors.New("config cannot be nil")
	}
	if _, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err != nil {
		return err
	}
	return c.Redis.Validate()
}

// Validate checks instances, targets, collection mappings, TLS settings, and runtime limits.
func (r *Redis) Validate() error {
	if r == nil {
		return errors.New("redis config cannot be nil")
	}
	if err := r.validateInstances(); err != nil {
		return err
	}
	if err := r.validateMappings(); err != nil {
		return err
	}
	if err := r.validateTopLevelConnection(); err != nil {
		return err
	}
	return r.ValidateRuntime()
}

// ValidateRuntime checks batching, pipelining, retries, and timeouts without requiring
// connection addresses (used when a custom RedisClient is injected).
func (r *Redis) ValidateRuntime() error {
	if r == nil {
		return errors.New("redis config cannot be nil")
	}
	if r.BatchSizeLimit != 0 && (r.BatchSizeLimit < minBatchSizeLimit || r.BatchSizeLimit > maxBatchSizeLimit) {
		return fmt.Errorf(
			"redis.batchSizeLimit: must be between %d and %d (got %d)",
			minBatchSizeLimit, maxBatchSizeLimit, r.BatchSizeLimit,
		)
	}
	if r.BatchByteSizeLimit != nil && r.BatchByteSizeLimit != "" {
		if _, err := ParseBatchByteSizeLimit(r.BatchByteSizeLimit); err != nil {
			return err
		}
	}
	if r.BatchTickerDuration < 0 {
		return fmt.Errorf("redis.batchTickerDuration: must be positive (got %v)", r.BatchTickerDuration)
	}
	if r.ConcurrentRequest != 0 && (r.ConcurrentRequest < minConcurrentRequest || r.ConcurrentRequest > maxConcurrentRequest) {
		return fmt.Errorf(
			"redis.concurrentRequest: must be between %d and %d (got %d)",
			minConcurrentRequest, maxConcurrentRequest, r.ConcurrentRequest,
		)
	}
	if r.MaxRetries < -1 || r.MaxRetries > maxRetriesLimit {
		return fmt.Errorf("redis.maxRetries: must be between -1 and %d (got %d)", maxRetriesLimit, r.MaxRetries)
	}
	if r.DefaultTTL < 0 {
		return fmt.Errorf("redis.defaultTTL: cannot be negative (got %v)", r.DefaultTTL)
	}
	if r.RequestTimeout < 0 {
		return fmt.Errorf("redis.requestTimeout: must be positive (got %v)", r.RequestTimeout)
	}
	return nil
}

func (r *Redis) validateInstances() error {
	for name, instance := range r.Instances {
		if !instance.hasAddress() {
			return fmt.Errorf("redis instance %q: host, sentinel or cluster is required", name)
		}
		if err := validateInstanceFields("redis.instances."+name, instance); err != nil {
			return err
		}
	}
	return nil
}

func (r *Redis) validateTopLevelConnection() error {
	if r.DefaultInstance().hasAddress() {
		return validateInstanceFields("redis", r.DefaultInstance())
	}
	return nil
}

func (r *Redis) validateMappings() error {
	for _, mapping := range r.CollectionKeyMapping {
		if mapping.Target != "" {
			if _, ok := r.Instances[mapping.Target]; !ok {
				return fmt.Errorf("collection %q: unknown redis target %q", mapping.Collection, mapping.Target)
			}
		}
		if mapping.TTL < 0 {
			return fmt.Errorf("collection %q: ttl cannot be negative (got %v)", mapping.Collection, mapping.TTL)
		}
		switch strings.ToLower(strings.TrimSpace(mapping.StorageType)) {
		case "", "string", "hash", "json":
		default:
			return fmt.Errorf(
				"collection %q: unsupported storageType %q (expected string, hash, or json)",
				mapping.Collection, mapping.StorageType,
			)
		}
	}
	return nil
}

func validateInstanceFields(prefix string, inst RedisInstance) error {
	for _, f := range []struct {
		name string
		val  string
	}{
		{prefix + ".host", inst.Host},
		{prefix + ".username", inst.Username},
		{prefix + ".password", inst.Password},
	} {
		if !utf8.ValidString(f.val) || HasControlChar(f.val) {
			return fmt.Errorf("%s: must be valid UTF-8 without control characters", f.name)
		}
	}
	if inst.DB < 0 {
		return fmt.Errorf("%s.db: cannot be negative (got %d)", prefix, inst.DB)
	}
	if inst.DialTimeout < 0 || inst.ReadTimeout < 0 || inst.WriteTimeout < 0 {
		return fmt.Errorf("%s: dial/read/write timeouts cannot be negative", prefix)
	}
	if inst.PoolSize < 0 || inst.PoolSize > maxPoolSizeLimit {
		return fmt.Errorf("%s.poolSize: must be between 0 and %d (got %d)", prefix, maxPoolSizeLimit, inst.PoolSize)
	}
	if inst.MinIdleConns < 0 {
		return fmt.Errorf("%s.minIdleConns: cannot be negative (got %d)", prefix, inst.MinIdleConns)
	}
	if inst.Sentinel != nil {
		if err := validateSentinel(prefix+".sentinel", inst.Sentinel); err != nil {
			return err
		}
	}
	if inst.Cluster != nil {
		if err := validateCluster(prefix+".cluster", inst.Cluster); err != nil {
			return err
		}
	}
	if inst.TLS != nil {
		if err := validateTLS(prefix+".tls", inst.TLS); err != nil {
			return err
		}
	}
	return nil
}

func validateSentinel(prefix string, s *RedisSentinel) error {
	if len(s.SentinelAddrs) > 0 && strings.TrimSpace(s.MasterName) == "" {
		return fmt.Errorf("%s.masterName: cannot be empty when sentinelAddrs is set", prefix)
	}
	for i, addr := range s.SentinelAddrs {
		if strings.TrimSpace(addr) == "" || strings.TrimSpace(addr) != addr || !utf8.ValidString(addr) || HasControlChar(addr) {
			return fmt.Errorf("%s.sentinelAddrs[%d]: invalid address", prefix, i)
		}
	}
	return nil
}

func validateCluster(prefix string, cl *RedisCluster) error {
	for i, addr := range cl.Addrs {
		if strings.TrimSpace(addr) == "" || strings.TrimSpace(addr) != addr || !utf8.ValidString(addr) || HasControlChar(addr) {
			return fmt.Errorf("%s.addrs[%d]: invalid address", prefix, i)
		}
	}
	return nil
}

func validateTLS(prefix string, tlsCfg *RedisTLS) error {
	if (tlsCfg.CertPath != "") != (tlsCfg.KeyPath != "") {
		return fmt.Errorf("%s: certPath and keyPath must both be set for mTLS", prefix)
	}
	for _, f := range []struct {
		name string
		val  string
	}{
		{prefix + ".rootCAPath", tlsCfg.RootCAPath},
		{prefix + ".certPath", tlsCfg.CertPath},
		{prefix + ".keyPath", tlsCfg.KeyPath},
		{prefix + ".serverName", tlsCfg.ServerName},
	} {
		if !utf8.ValidString(f.val) || HasControlChar(f.val) {
			return fmt.Errorf("%s: must be valid UTF-8 without control characters", f.name)
		}
	}
	return nil
}

func (i RedisInstance) hasAddress() bool {
	return strings.TrimSpace(i.Host) != "" ||
		(i.Sentinel != nil && len(i.Sentinel.SentinelAddrs) > 0) ||
		(i.Cluster != nil && len(i.Cluster.Addrs) > 0)
}

// HasAddress reports whether the top-level default Redis configuration has a dialable address.
func (r *Redis) HasAddress() bool {
	return r != nil && r.DefaultInstance().hasAddress()
}

// HasControlChar reports whether s contains ASCII control characters or DEL.
func HasControlChar(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

// ParseBatchByteSizeLimit parses integer or human-readable byte limits (e.g. "10mb", "512kb").
func ParseBatchByteSizeLimit(raw any) (int64, error) {
	switch v := raw.(type) {
	case nil:
		return 0, errors.New("redis.batchByteSizeLimit: cannot be nil")
	case int:
		return checkByteLimit(int64(v))
	case int64:
		return checkByteLimit(v)
	case uint64:
		if v > math.MaxInt64 {
			return 0, fmt.Errorf("redis.batchByteSizeLimit: value %d overflows int64", v)
		}
		return checkByteLimit(int64(v))
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, fmt.Errorf("redis.batchByteSizeLimit: must be an integer byte count (got %v)", v)
		}
		return checkByteLimit(int64(v))
	case string:
		return parseHumanByteSize(v)
	default:
		return 0, fmt.Errorf("redis.batchByteSizeLimit: unsupported type %T", raw)
	}
}

func checkByteLimit(n int64) (int64, error) {
	if n <= 0 || n > maxBatchByteSize {
		return 0, fmt.Errorf("redis.batchByteSizeLimit: must be between 1 and %d bytes (got %d)", maxBatchByteSize, n)
	}
	return n, nil
}

func parseHumanByteSize(raw string) (int64, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return 0, errors.New("redis.batchByteSizeLimit: cannot be empty")
	}
	unit := int64(1)
	for _, suf := range []struct {
		text string
		mult int64
	}{
		{"gib", 1 << 30},
		{"mib", 1 << 20},
		{"kib", 1 << 10},
		{"gb", 1 << 30},
		{"mb", 1 << 20},
		{"kb", 1 << 10},
		{"g", 1 << 30},
		{"m", 1 << 20},
		{"k", 1 << 10},
		{"b", 1},
	} {
		if strings.HasSuffix(s, suf.text) {
			unit = suf.mult
			s = strings.TrimSpace(strings.TrimSuffix(s, suf.text))
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("redis.batchByteSizeLimit: invalid size %q", raw)
	}
	if n <= 0 || n > maxBatchByteSize/unit {
		return 0, fmt.Errorf("redis.batchByteSizeLimit: %q exceeds allowed range (1..%d bytes)", raw, maxBatchByteSize)
	}
	return n * unit, nil
}

func (i RedisInstance) redacted() RedisInstance {
	cp := i.Clone()
	if cp.Password != "" {
		cp.Password = redactedValue
	}
	cp.Host = SanitizeCredentialsInText(cp.Host)
	if cp.Sentinel != nil {
		if cp.Sentinel.Password != "" {
			cp.Sentinel.Password = redactedValue
		}
		cp.Sentinel.SentinelAddrs = sanitizeHostsForLog(cp.Sentinel.SentinelAddrs)
	}
	if cp.Cluster != nil {
		if cp.Cluster.Password != "" {
			cp.Cluster.Password = redactedValue
		}
		cp.Cluster.Addrs = sanitizeHostsForLog(cp.Cluster.Addrs)
	}
	return cp
}

// MarshalJSON redacts passwords and URL credentials in RedisInstance.
func (i RedisInstance) MarshalJSON() ([]byte, error) {
	type alias RedisInstance
	return json.Marshal(alias(i.redacted()))
}

// String renders RedisInstance as redacted JSON.
func (i RedisInstance) String() string {
	b, err := i.MarshalJSON()
	if err != nil {
		return "{}"
	}
	return string(b)
}

func (r Redis) redacted() Redis {
	cp := r.Clone()
	if cp.Password != "" {
		cp.Password = redactedValue
	}
	cp.Host = SanitizeCredentialsInText(cp.Host)
	if cp.Sentinel != nil {
		if cp.Sentinel.Password != "" {
			cp.Sentinel.Password = redactedValue
		}
		cp.Sentinel.SentinelAddrs = sanitizeHostsForLog(cp.Sentinel.SentinelAddrs)
	}
	if cp.Cluster != nil {
		if cp.Cluster.Password != "" {
			cp.Cluster.Password = redactedValue
		}
		cp.Cluster.Addrs = sanitizeHostsForLog(cp.Cluster.Addrs)
	}
	if cp.Instances != nil {
		for k, inst := range cp.Instances {
			cp.Instances[k] = inst.redacted()
		}
	}
	return cp
}

// MarshalJSON redacts Redis credentials across top-level, Sentinel, Cluster, and all Instances.
func (r Redis) MarshalJSON() ([]byte, error) {
	type alias Redis
	return json.Marshal(alias(r.redacted()))
}

// String renders Redis config as redacted JSON.
func (r Redis) String() string {
	b, err := r.MarshalJSON()
	if err != nil {
		return "{}"
	}
	return string(b)
}

// LogValue implements slog.LogValuer with credential redaction.
func (r Redis) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// MarshalJSON redacts both Redis and source DCP credentials.
func (c Connector) MarshalJSON() ([]byte, error) {
	type alias Connector
	cp := c.Clone()
	cp.Redis = cp.Redis.redacted()
	if cp.Dcp.Password != "" {
		cp.Dcp.Password = redactedValue
	}
	if cp.Dcp.API.AuthToken != "" {
		cp.Dcp.API.AuthToken = redactedValue
	}
	cp.Dcp.Hosts = sanitizeHostsForLog(cp.Dcp.Hosts)
	redactMetadataConfig(cp.Dcp.Metadata.Config)
	return json.Marshal(alias(*cp))
}

// String renders Connector config as redacted JSON.
func (c Connector) String() string {
	b, err := c.MarshalJSON()
	if err != nil {
		return "{}"
	}
	return string(b)
}

// LogValue implements slog.LogValuer with credential redaction.
func (c Connector) LogValue() slog.Value {
	return slog.StringValue(c.String())
}

func redactMetadataConfig(cfg map[string]string) {
	for k, v := range cfg {
		if v == "" {
			continue
		}
		lk := strings.ToLower(k)
		if strings.Contains(lk, "pass") || strings.Contains(lk, "secret") ||
			strings.Contains(lk, "token") || strings.Contains(lk, "key") {
			cfg[k] = redactedValue
		} else {
			cfg[k] = SanitizeCredentialsInText(v)
		}
	}
}
