package dcpredis

import (
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/couchbase"
	"github.com/Trendyol/go-dcp-redis/metric"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/bulk"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/prometheus/client_golang/prometheus"
	"gopkg.in/yaml.v3"
)

const (
	defaultConnectorShutdownDrainTimeout = 15 * time.Second
	maskedPassword                       = "*****"
)

var (
	envPlaceholderPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

	defaultNoopListenerTrace tracing.ListenerTrace = (&tracing.TracerComponent{}).
					NewListenerTracerComponent(tracing.RequestSpanContext{}).
					InitializeListenerTrace("Listen", nil)
)

// Connector controls the lifecycle of a Couchbase DCP-to-Redis connector.
type Connector interface {
	Start()
	Close()
	GetDcpClient() dcpCouchbase.Client
	GetRedisClient() client.RedisClient
	GetRedisClientByCollection(collectionName string) client.RedisClient
}

type shutdownHookCollector struct {
	prometheus.Collector
	onClose func()
}

func (s *shutdownHookCollector) Close() {
	if s != nil && s.onClose != nil {
		s.onClose()
	}
}

type connector struct {
	dcp                  dcp.Dcp
	config               *config.Connector
	mapper               Mapper
	batchMapper          BatchMapper
	mappings             *collectionMappingIndex
	bulk                 *bulk.Bulk
	tracerComponent      atomic.Pointer[tracing.TracerComponent]
	stateMu              sync.Mutex
	shutdownDrainTimeout time.Duration
	drainTimerMu         sync.Mutex
	drainTimer           *time.Timer
	drainTimerOnce       sync.Once
	drainTimerStopped    bool
	closeOnce            sync.Once
	shuttingDown         atomic.Bool
	explicitClose        atomic.Bool
	drainTimedOut        atomic.Bool
	useDefaultMapper     bool
	started              bool
	closing              bool
}

func (c *connector) isFiniteMode() bool {
	return c != nil && c.config != nil && c.config.Dcp.Dcp.Mode == dcpConfig.DcpModeFinite
}

func (c *connector) Start() {
	if c == nil || c.dcp == nil {
		return
	}
	c.stateMu.Lock()
	if c.started || c.closing {
		c.stateMu.Unlock()
		return
	}
	c.started = true
	c.stateMu.Unlock()

	c.tracerComponent.Store(tracing.NewTracerComponent())
	startReturned := false
	defer func() {
		c.markClosing()
		var fatal any
		if c.bulk != nil {
			c.bulk.MarkShuttingDown()
			c.bulk.Close()
			fatal = c.bulk.TakeFatalErr()
		}
		c.stopShutdownDrainTimer()
		if startReturned && fatal != nil {
			panic(fatal)
		}
		if startReturned && c.isFiniteMode() && !c.explicitClose.Load() && c.drainTimedOut.Load() {
			panic(errors.New("finite mode shutdown drain timed out before final Redis writes completed"))
		}
	}()
	c.dcp.Start()
	startReturned = true
}

func (c *connector) armShutdownDrainTimer() {
	c.drainTimerOnce.Do(func() {
		drainTimeout := c.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultConnectorShutdownDrainTimeout
		}
		if c.isFiniteMode() && !c.explicitClose.Load() &&
			(c.shutdownDrainTimeout <= 0 || c.shutdownDrainTimeout == defaultConnectorShutdownDrainTimeout) &&
			c.config.Redis.RequestTimeout > 0 {
			drainTimeout = max(drainTimeout, c.config.Redis.RequestTimeout+5*time.Second)
		}
		timer := time.AfterFunc(drainTimeout, func() {
			c.drainTimedOut.Store(true)
			c.bulk.Cancel()
		})
		c.drainTimerMu.Lock()
		stopped := c.drainTimerStopped
		if !stopped {
			c.drainTimer = timer
		}
		c.drainTimerMu.Unlock()
		if stopped {
			timer.Stop()
		}
	})
}

func (c *connector) stopShutdownDrainTimer() {
	c.drainTimerMu.Lock()
	c.drainTimerStopped = true
	timer := c.drainTimer
	c.drainTimer = nil
	c.drainTimerMu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func (c *connector) markClosing() {
	c.stateMu.Lock()
	c.closing = true
	c.stateMu.Unlock()
}

func (c *connector) beginShutdown() {
	c.shuttingDown.Store(true)
	c.markClosing()
	c.bulk.MarkShuttingDown()
	c.armShutdownDrainTimer()
}

func (c *connector) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.explicitClose.Store(true)
		if c.bulk != nil {
			c.bulk.MarkExplicitClose()
		}
		c.beginShutdown()
		defer c.stopShutdownDrainTimer()

		if c.dcp != nil {
			c.dcp.Close()
		}
		if c.bulk != nil {
			c.bulk.Close()
		}
	})
}

func (c *connector) GetDcpClient() dcpCouchbase.Client {
	if c == nil || c.dcp == nil {
		return nil
	}
	return c.dcp.GetClient()
}

func (c *connector) GetRedisClient() client.RedisClient {
	if c == nil || c.bulk == nil {
		return nil
	}
	return c.bulk.GetRedisClient()
}

func (c *connector) GetRedisClientByCollection(collectionName string) client.RedisClient {
	if c == nil || c.bulk == nil {
		return nil
	}
	return c.bulk.GetRedisClientByCollection(collectionName)
}

func (c *connector) startListenerTrace() (tracing.ListenerTrace, bool) {
	tc := c.tracerComponent.Load()
	if tc == nil || tc.IsNoop() {
		return defaultNoopListenerTrace, false
	}
	ltc := tc.NewListenerTracerComponent(tracing.RequestSpanContext{})
	return ltc.InitializeListenerTrace("Listen", nil), true
}

func (c *connector) mapBatchItem(item *models.BatchItem) (time.Time, string, string, []redis.Model) {
	params := couchbase.EventParams{
		Key:            item.Key,
		Value:          item.Value,
		ScopeName:      item.ScopeName,
		CollectionName: item.CollectionName,
		EventTime:      item.EventTime,
		Cas:            item.Cas,
		SeqNo:          item.Offset.SeqNo,
		RevNo:          item.RevNo,
		VbUuid:         item.Offset.VbUUID,
		VbID:           item.VbID,
	}

	if c.useDefaultMapper {
		var ev couchbase.Event
		switch item.Kind {
		case models.BatchEventMutation:
			ev = couchbase.NewMutateEventContext(nil, nil, params).Event
		case models.BatchEventExpiration:
			ev = couchbase.NewExpireEventContext(nil, nil, params).Event
		case models.BatchEventDeletion:
			ev = couchbase.NewDeleteEventContext(nil, nil, params).Event
		default:
			return item.EventTime, item.ScopeName, item.CollectionName, nil
		}
		return item.EventTime, item.ScopeName, item.CollectionName, c.mappings.mapEvent(ev)
	}

	listenerTrace, shouldFinish := c.startListenerTrace()
	if shouldFinish {
		defer listenerTrace.Finish()
	}
	redisClient := c.bulk.GetRedisClientForScopeCollection(item.ScopeName, item.CollectionName)
	var evCtx couchbase.Context
	switch item.Kind {
	case models.BatchEventMutation:
		evCtx = couchbase.NewMutateEventContext(listenerTrace, redisClient, params)
	case models.BatchEventExpiration:
		evCtx = couchbase.NewExpireEventContext(listenerTrace, redisClient, params)
	case models.BatchEventDeletion:
		evCtx = couchbase.NewDeleteEventContext(listenerTrace, redisClient, params)
	default:
		return item.EventTime, item.ScopeName, item.CollectionName, nil
	}
	return item.EventTime, item.ScopeName, item.CollectionName, c.mapper(evCtx)
}

func (c *connector) handleBatch(batch *models.Batch) error {
	if batch == nil || len(batch.Items) == 0 || c.bulk.IsClosed() {
		return nil
	}
	origItems := batch.Items
	var skipped uint64

	if c.batchMapper != nil {
		listenerTrace, shouldFinish := c.startListenerTrace()
		if shouldFinish {
			defer listenerTrace.Finish()
		}
		view := &models.Batch{
			Items: slices.Clone(origItems),
			Bytes: batch.Bytes,
		}
		mapStart := time.Now()
		var mapDur time.Duration
		mapRecorded := false
		defer func() {
			if !mapRecorded {
				mapDur = time.Since(mapStart)
			}
			c.bulk.RecordMapperDuration(mapDur)
			c.bulk.RecordSkippedEvents(skipped)
		}()
		mapped := c.batchMapper(view)
		mapDur = time.Since(mapStart)
		mapRecorded = true
		if len(mapped) > len(origItems) {
			logger.Log.Warn(
				"batch mapper returned more entries than batch items; ignoring trailing entries",
				"mapped", len(mapped),
				"items", len(origItems),
			)
		}
		c.bulk.ProcessBatch(
			len(origItems),
			func(i int) (time.Time, string, string, []redis.Model) {
				item := &origItems[i]
				if i >= len(mapped) || len(mapped[i]) == 0 {
					skipped++
					return item.EventTime, item.ScopeName, item.CollectionName, nil
				}
				return item.EventTime, item.ScopeName, item.CollectionName, mapped[i]
			},
			batch.Ack,
			batch.Commit,
		)
		return nil
	}

	var mapDur time.Duration
	var mappedCount uint64
	defer func() {
		if mappedCount > 0 {
			c.bulk.RecordSkippedEvents(skipped)
			c.bulk.RecordMapperDuration(mapDur)
		}
	}()
	c.bulk.ProcessBatch(
		len(origItems),
		func(i int) (time.Time, string, string, []redis.Model) {
			item := &origItems[i]
			mappedCount++
			start := time.Now()
			evTime, scope, coll, actions := c.mapBatchItem(item)
			mapDur += time.Since(start)
			if len(actions) == 0 {
				skipped++
			}
			return evTime, scope, coll, actions
		},
		batch.Ack,
		batch.Commit,
	)
	return nil
}

func isYAMLNullLiteral(s string) bool {
	switch s {
	case "", "~", "null", "Null", "NULL":
		return true
	default:
		return false
	}
}

func expandYAMLEnvNodes(node *yaml.Node) {
	if node == nil {
		return
	}
	if node.Kind == yaml.ScalarNode && (node.Tag == "!!str" || node.Tag == "") && strings.Contains(node.Value, "${") {
		replaced := false
		out := envPlaceholderPattern.ReplaceAllStringFunc(node.Value, func(match string) string {
			name := match[2 : len(match)-1]
			val, ok := os.LookupEnv(name)
			if !ok {
				return match
			}
			replaced = true
			return val
		})
		if replaced {
			node.Value = out
			if node.Style == 0 && !isYAMLNullLiteral(out) {
				node.Tag = ""
			} else if node.Style != 0 {
				node.Tag = "!!str"
			}
		}
	}
	for _, child := range node.Content {
		expandYAMLEnvNodes(child)
	}
}

func newConnectorConfigFromPath(path string) (*config.Connector, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(file, &doc); err != nil {
		return nil, err
	}
	expandYAMLEnvNodes(&doc)
	var c config.Connector
	if doc.Kind != 0 {
		if err := doc.Decode(&c); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func newConfig(cf any) (*config.Connector, error) {
	switch v := cf.(type) {
	case *config.Connector:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return v.Clone(), nil
	case config.Connector:
		return v.Clone(), nil
	case string:
		return newConnectorConfigFromPath(v)
	default:
		return nil, errors.New("invalid config")
	}
}

type connectorOptions struct {
	mapper              Mapper
	batchMapper         BatchMapper
	sinkResponseHandler bulk.SinkResponseHandler
	client              client.RedisClient
	instanceClients     map[string]client.RedisClient
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	useDefaultMapper    bool
	loggerSet           bool
	newDcpClientFn      func(*dcpConfig.Dcp, *config.Connector, int64, *connector, connectorOptions) (dcp.Dcp, error)
}

func newDcpClient(
	dcpCfg *dcpConfig.Dcp,
	cfg *config.Connector,
	maxBytes int64,
	conn *connector,
	opts connectorOptions,
) (dcp.Dcp, error) {
	batchCfg := models.BatchConfig{
		MaxEvents:     cfg.Redis.BatchSizeLimit,
		MaxBytes:      int(maxBytes),
		FlushInterval: cfg.Redis.BatchTickerDuration,
		AutoAck:       false,
	}
	if opts.loggerSet {
		return dcp.NewBatchDcpWithLogger(dcpCfg, batchCfg, conn.handleBatch, opts.customLogger)
	}
	return dcp.NewBatchDcp(dcpCfg, batchCfg, conn.handleBatch)
}

func isBuiltinDcpMetadataType(metadataType string) bool {
	switch metadataType {
	case "", dcpConfig.MetadataTypeCouchbase, dcpConfig.MetadataTypeFile, dcpConfig.MetadataTypeNoop:
		return true
	default:
		return false
	}
}

func prepareConnectorConfig(cf any, opts connectorOptions) (*config.Connector, int64, error) {
	cfg, err := newConfig(cf)
	if err != nil {
		return nil, 0, err
	}
	if !opts.useDefaultMapper && opts.mapper == nil && opts.batchMapper == nil {
		return nil, 0, errors.New("mapper cannot be nil")
	}
	cpType, err := config.NormalizeCheckpointType(cfg.Dcp.Checkpoint.Type)
	if err != nil {
		return nil, 0, err
	}
	cfg.ApplyDefaults()
	cfg.Dcp.Checkpoint.Type = cpType
	if opts.client == nil {
		if err := cfg.Validate(); err != nil {
			return nil, 0, err
		}
	} else if err := cfg.Redis.ValidateRuntime(); err != nil {
		return nil, 0, err
	}
	maxBytes, err := config.ParseBatchByteSizeLimit(cfg.Redis.BatchByteSizeLimit)
	if err != nil {
		return nil, 0, err
	}
	return cfg, maxBytes, nil
}

func attachConnectorMetadata(dcpClient dcp.Dcp, opts connectorOptions) error {
	switch {
	case opts.md != nil:
		dcpClient.SetMetadata(opts.md)
	case opts.mdFunc != nil:
		custom := opts.mdFunc(dcpClient.GetClient())
		if custom == nil {
			return errors.New("metadata func returned nil")
		}
		dcpClient.SetMetadata(custom)
	}
	return nil
}

func newConnector(cf any, opts connectorOptions) (Connector, error) {
	cfg, maxBytes, err := prepareConnectorConfig(cf, opts)
	if err != nil {
		return nil, err
	}

	metadataType := strings.TrimSpace(cfg.Dcp.Metadata.Type)
	dcpCfg := cfg.Dcp.Clone()
	if (opts.md != nil || opts.mdFunc != nil) && !isBuiltinDcpMetadataType(metadataType) {
		dcpCfg.Metadata.Type = dcpConfig.MetadataTypeNoop
	}

	conn := &connector{
		mapper:               opts.mapper,
		batchMapper:          opts.batchMapper,
		useDefaultMapper:     opts.useDefaultMapper,
		mappings:             newCollectionMappingIndex(cfg.Redis),
		config:               cfg,
		shutdownDrainTimeout: defaultConnectorShutdownDrainTimeout,
	}
	conn.tracerComponent.Store(tracing.NewTracerComponent())

	succeeded := false
	defer func() {
		if !succeeded {
			if conn.bulk != nil {
				conn.bulk.Close()
			}
			if conn.dcp != nil {
				conn.dcp.Close()
			}
		}
	}()

	dcpFactory := opts.newDcpClientFn
	if dcpFactory == nil {
		dcpFactory = newDcpClient
	}
	dcpClient, err := dcpFactory(dcpCfg, cfg, maxBytes, conn, opts)
	if err != nil {
		logger.Log.Error("dcp error", "error", config.SanitizeCredentialsInText(err.Error()))
		return nil, err
	}
	conn.dcp = dcpClient

	if err := attachConnectorMetadata(dcpClient, opts); err != nil {
		return nil, err
	}
	if len(opts.metricCollectors) > 0 {
		dcpClient.SetMetricCollectors(opts.metricCollectors...)
	}
	printConfiguration(cfg.Redis)

	conn.bulk, err = bulk.NewBulkWithOptions(cfg, dcpClient.Commit, bulk.Options{
		SinkResponseHandler: opts.sinkResponseHandler,
		Client:              opts.client,
		InstanceClients:     opts.instanceClients,
	})
	if err != nil {
		return nil, err
	}

	dcpClient.SetEventHandler(&DcpEventHandler{
		bulk:           conn.bulk,
		isShuttingDown: conn.shuttingDown.Load,
	})
	dcpClient.SetMetricCollectors(&shutdownHookCollector{
		Collector: metric.NewMetricCollector(conn.bulk),
		onClose:   conn.beginShutdown,
	})

	succeeded = true
	return conn, nil
}

// ConnectorBuilder configures and constructs a Connector (value-receiver preserved for compatibility).
type ConnectorBuilder struct {
	mapper              Mapper
	batchMapper         BatchMapper
	config              any
	sinkResponseHandler bulk.SinkResponseHandler
	client              client.RedisClient
	instanceClients     map[string]client.RedisClient
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	useDefaultMapper    bool
	loggerSet           bool
}

// NewConnectorBuilder creates a builder defaulting to DefaultMapper.
// cfg accepts a YAML file path (string), config.Connector, or *config.Connector.
func NewConnectorBuilder(cfg any) ConnectorBuilder {
	return ConnectorBuilder{
		config:           cfg,
		mapper:           DefaultMapper,
		useDefaultMapper: true,
	}
}

// SetMapper registers a per-event mapper and clears any prior BatchMapper.
func (c ConnectorBuilder) SetMapper(mapper Mapper) ConnectorBuilder {
	c.mapper = mapper
	c.batchMapper = nil
	c.useDefaultMapper = false
	return c
}

// SetBatchMapper registers a micro-batch mapper and clears any prior Mapper.
func (c ConnectorBuilder) SetBatchMapper(mapper BatchMapper) ConnectorBuilder {
	c.batchMapper = mapper
	c.mapper = nil
	c.useDefaultMapper = false
	return c
}

// SetSinkResponseHandler registers per-command execution outcome callbacks.
func (c ConnectorBuilder) SetSinkResponseHandler(handler bulk.SinkResponseHandler) ConnectorBuilder {
	c.sinkResponseHandler = handler
	return c
}

// SetClient supplies a pre-connected default RedisClient.
func (c ConnectorBuilder) SetClient(redisClient client.RedisClient) ConnectorBuilder {
	c.client = redisClient
	return c
}

// SetInstanceClients supplies pre-connected named Redis clients matching redis.instances.
func (c ConnectorBuilder) SetInstanceClients(clients map[string]client.RedisClient) ConnectorBuilder {
	if clients != nil {
		c.instanceClients = maps.Clone(clients)
	} else {
		c.instanceClients = nil
	}
	return c
}

// SetMetadata injects a custom checkpoint metadata store, clearing SetMetadataFunc.
func (c ConnectorBuilder) SetMetadata(metadata md.Metadata) ConnectorBuilder {
	c.md = metadata
	c.mdFunc = nil
	return c
}

// SetMetadataFunc injects a custom metadata factory, clearing SetMetadata.
func (c ConnectorBuilder) SetMetadataFunc(mdFunc func(client dcpCouchbase.Client) md.Metadata) ConnectorBuilder {
	c.mdFunc = mdFunc
	c.md = nil
	return c
}

// SetLogger passes a custom *slog.Logger to go-dcp during Build() without mutating global state prematurely.
func (c ConnectorBuilder) SetLogger(l *slog.Logger) ConnectorBuilder {
	c.customLogger = l
	c.loggerSet = true
	return c
}

// SetMetricCollectors registers additional Prometheus collectors on /metrics.
func (c ConnectorBuilder) SetMetricCollectors(collectors ...prometheus.Collector) ConnectorBuilder {
	c.metricCollectors = append(slices.Clone(c.metricCollectors), collectors...)
	return c
}

// Build validates configuration, connects source DCP and target Redis, and returns a Connector.
func (c ConnectorBuilder) Build() (Connector, error) {
	return newConnector(c.config, connectorOptions{
		mapper:              c.mapper,
		batchMapper:         c.batchMapper,
		sinkResponseHandler: c.sinkResponseHandler,
		client:              c.client,
		instanceClients:     maps.Clone(c.instanceClients),
		md:                  c.md,
		mdFunc:              c.mdFunc,
		customLogger:        c.customLogger,
		metricCollectors:    slices.Clone(c.metricCollectors),
		useDefaultMapper:    c.useDefaultMapper,
		loggerSet:           c.loggerSet,
	})
}

func printConfiguration(cfg config.Redis) {
	configJSON, err := json.Marshal(cfg)
	if err != nil {
		logger.Log.Warn("failed to marshal redis configuration", "error", err)
		return
	}
	logger.Log.Info("using redis config", "config", string(configJSON))
}

// maskInstance returns a copy with passwords masked, leaving the original untouched.
func maskInstance(instance config.RedisInstance) config.RedisInstance {
	cp := instance.Clone()
	cp.Password = maskedPassword
	if cp.Sentinel != nil {
		cp.Sentinel.Password = maskedPassword
	}
	if cp.Cluster != nil {
		cp.Cluster.Password = maskedPassword
	}
	return cp
}
