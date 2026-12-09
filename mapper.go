package dcpredis

import (
	"strings"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/couchbase"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp/models"
)

// Mapper translates a single Couchbase DCP event into zero or more Redis write models.
type Mapper func(ctx couchbase.Context) []redis.Model

// BatchMapper translates an owned micro-batch of DCP events at once.
// Returned outer slice entries map 1:1 to batch.Items; nil/empty entries or a shorter
// slice skip those items. Callers must treat batch.Items as read-only and must not
// call batch.Ack or batch.Commit directly.
type BatchMapper func(batch *models.Batch) [][]redis.Model

var (
	mappingCache   = make(map[string]config.CollectionKeyMapping)
	mappingCacheMu sync.RWMutex
)

// SetCollectionKeyMappings updates the package-level mapping table used by direct DefaultMapper calls.
func SetCollectionKeyMappings(mappings *[]config.CollectionKeyMapping) {
	cache := make(map[string]config.CollectionKeyMapping)
	if mappings != nil {
		for _, mapping := range *mappings {
			cache[mapping.Collection] = mapping
		}
	}

	mappingCacheMu.Lock()
	mappingCache = cache
	mappingCacheMu.Unlock()
}

// DefaultMapper maps mutations to SET/HSET and deletions/expirations to DEL/HDEL
// using collection mappings registered via SetCollectionKeyMappings.
func DefaultMapper(ctx couchbase.Context) []redis.Model {
	event := ctx.Event
	if event.IsMutated {
		mapping := findCollectionKeyMappingForScope(event.ScopeName, event.CollectionName)
		command := buildSetCommand(mapping, 0, event)
		return []redis.Model{&command}
	}
	if event.IsDeleted || event.IsExpired {
		mapping := findCollectionKeyMappingForScope(event.ScopeName, event.CollectionName)
		command := buildDeleteCommand(mapping, event)
		return []redis.Model{&command}
	}
	return nil
}

func findCollectionKeyMapping(collectionName string) config.CollectionKeyMapping {
	return findCollectionKeyMappingForScope("", collectionName)
}

func findCollectionKeyMappingForScope(scopeName, collectionName string) config.CollectionKeyMapping {
	mappingCacheMu.RLock()
	defer mappingCacheMu.RUnlock()

	if scopeName != "" {
		if mapping, exists := mappingCache[scopeName+"."+collectionName]; exists {
			return mapping
		}
	}
	if mapping, exists := mappingCache[collectionName]; exists {
		return mapping
	}

	panic("no mapping found for collection: " + collectionName)
}

type collectionMappingIndex struct {
	entries      map[string]config.CollectionKeyMapping
	defaultTTL   time.Duration
	hasQualified bool
}

func newCollectionMappingIndex(cfg config.Redis) *collectionMappingIndex {
	idx := &collectionMappingIndex{
		entries:    make(map[string]config.CollectionKeyMapping, len(cfg.CollectionKeyMapping)),
		defaultTTL: cfg.DefaultTTL,
	}
	for _, m := range cfg.CollectionKeyMapping {
		if strings.ContainsRune(m.Collection, '.') {
			idx.hasQualified = true
		}
		idx.entries[m.Collection] = m
	}
	return idx
}

func (idx *collectionMappingIndex) lookup(scopeName, collectionName string) (config.CollectionKeyMapping, bool) {
	if idx == nil || len(idx.entries) == 0 {
		return config.CollectionKeyMapping{}, false
	}
	if idx.hasQualified && scopeName != "" {
		if m, ok := idx.entries[scopeName+"."+collectionName]; ok {
			return m, true
		}
	}
	m, ok := idx.entries[collectionName]
	return m, ok
}

func (idx *collectionMappingIndex) mapEvent(event couchbase.Event) []redis.Model {
	if !event.IsMutated && !event.IsDeleted && !event.IsExpired {
		return nil
	}
	mapping, ok := idx.lookup(event.ScopeName, event.CollectionName)
	if !ok {
		panic("no mapping found for collection: " + event.CollectionName)
	}
	if event.IsMutated {
		cmd := buildSetCommand(mapping, idx.defaultTTL, event)
		return []redis.Model{&cmd}
	}
	cmd := buildDeleteCommand(mapping, event)
	return []redis.Model{&cmd}
}

func buildSetCommand(mapping config.CollectionKeyMapping, defaultTTL time.Duration, event couchbase.Event) redis.Raw {
	key := buildRedisKey(mapping, string(event.Key))
	ttl := mapping.TTL
	if ttl == 0 && defaultTTL > 0 {
		ttl = defaultTTL
	}

	switch strings.ToLower(mapping.StorageType) {
	case "hash":
		field := mapping.HashField
		if field == "" {
			field = "value"
		}
		return redis.Raw{
			Operation: "HSET",
			Key:       key,
			Target:    mapping.Target,
			Args:      []any{field, string(event.Value)},
			TTL:       ttl,
		}
	case "json", "string":
		fallthrough
	default:
		return redis.Raw{
			Operation: "SET",
			Key:       key,
			Value:     string(event.Value),
			Target:    mapping.Target,
			TTL:       ttl,
		}
	}
}

func buildDeleteCommand(mapping config.CollectionKeyMapping, event couchbase.Event) redis.Raw {
	key := buildRedisKey(mapping, string(event.Key))

	switch strings.ToLower(mapping.StorageType) {
	case "hash":
		field := mapping.HashField
		if field == "" {
			field = "value"
		}
		return redis.Raw{
			Operation: "HDEL",
			Key:       key,
			Target:    mapping.Target,
			Args:      []any{field},
		}
	default:
		return redis.Raw{
			Operation: "DEL",
			Key:       key,
			Target:    mapping.Target,
		}
	}
}

func buildRedisKey(mapping config.CollectionKeyMapping, originalKey string) string {
	return mapping.KeyPrefix + originalKey + mapping.KeySuffix
}
