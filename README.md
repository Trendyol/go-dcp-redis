# Go Dcp Redis

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-redis/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-redis) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-redis/badges/coverage.json)](https://github.com/Trendyol/go-dcp-redis/actions/workflows/build.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-redis.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-redis) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-redis)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-redis)

Stream documents from Couchbase DCP to Redis (Standalone, Sentinel, Cluster, or multi-instance) in near real-time with [go-dcp](https://github.com/Trendyol/go-dcp) (`BatchConsumer`, at-least-once ack-gated checkpoints).

## Features

* **Pipelined concurrent Redis writes** (`concurrentRequest: 4`) sending one pipeline per target instance while preserving strict per-`(target, key)` ordering (and barrier ordering for keyless raw commands) plus FIFO offset acknowledgment.
* **Typed & raw commands**: `redis.Set`, `redis.Del`, `redis.HSet`, `redis.HDel`, and `redis.Raw` (for module/custom commands like `ZADD`, `JSON.SET`, `HYRAT.SET`) with optional per-command `Target` routing.
* **Resilient retries & command isolation**: full-jitter context-aware retries for transient Redis errors (`OOM`, `BUSY`, `LOADING`, `TRYAGAIN`, `CLUSTERDOWN`, `MASTERDOWN`, `READONLY`, network/pool timeouts) preserving key order, plus optional `bulk.SinkResponseHandler` for per-command error isolation and 15s bounded shutdown drain.
* **Standalone, Sentinel, Cluster & Multi-Instance**: route collections (`scope.collection` or `collection`) to distinct named Redis deployments via `redis.instances` and `collectionKeyMapping[].target`, with `defaultTTL` fallback and TLS/mTLS support (`redis.tls.*`).
* **Flexible mapping**: per-event `SetMapper`, batch-level `SetBatchMapper`, or zero-code `DefaultMapper` (`string`, `hash`, `json` storage types).
* **Hardened config**: upfront validation, safe YAML `${ENV_VAR}` scalar expansion, and redacted password/URL logging across top-level, Sentinel, Cluster, and all named instances.
* **Horizontal scaling & observability**: all `go-dcp` membership strategies (`Couchbase`, `KubernetesHa`, `Kubernetes StatefulSet`, `Static`) plus 23 Redis-sink Prometheus metrics (including `go-redis` pool telemetry).

## Benchmarks

**31,591** `travel-sample` JSON docs (`1,145 B` avg, `34.5 MiB` total, `_default._default`), Couchbase `8.0.4` → Redis `8` (`--appendonly yes`, finite mode with active Couchbase checkpoint metadata, Ryzen 9 7945HX 8 vCPU, `Go 1.26.0`, non-`-race`). Headline rows are 5-run medians with `FLUSHDB` between runs.

| Configuration (`prio` / `conc` / `batch` / `cp`) | Time | Throughput | Speedup vs. `v0.0.6` | Peak Heap | Total Alloc |
|:---|:---:|:---:|:---:|:---:|:---:|
| Unmodified `v0.0.6` (`low` / `c1` / `1000` / `manual`) | 0.734s | 43,052 /s | 1.00× | 103.2 MiB | 146.5 MiB |
| Legacy settings ordered (`low` / `c1` / `1000` / `manual`) | 0.819s | 38,587 /s | 0.90× | 35.2 MiB | 312.2 MiB |
| Sync high priority (`high` / `c1` / `1000` / `auto`) | 0.550s | 57,390 /s | 1.33× | 36.1 MiB | 301.5 MiB |
| **Default (`high` / `c4` / `1000` / `auto`)** | **0.344s** | **91,729 /s** | **2.13×** | **88.2 MiB** | **304.0 MiB** |
| High concurrency (`high` / `c8` / `1000` / `auto`) | **0.324s** | **97,420 /s** | **2.26×** | **144.0 MiB** | **306.2 MiB** |

> Compared against the ordered legacy-settings baseline (`0.819s`), defaults are **2.38× faster** (`0.344s`, **15% lower peak heap** than `v0.0.6`) and `c2`/`manual` reach **98k–101.5k /s** (`0.311s–0.322s`) while enforcing ack-after-write durability.

<details>
<summary>Full tuning matrix</summary>

| Configuration (`prio` / `conc` / `batch` / `cp`) | Runs | Time | Throughput | Speedup vs. ordered baseline | Peak Heap | Total Alloc |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| `low` / `c1` / `1000` / `auto` | 3 | 0.723s | 43,716 /s | 1.13× | 32.5 MiB | 299.0 MiB |
| `low` / `c4` / `1000` / `auto` | 3 | 0.734s | 43,014 /s | 1.11× | 34.0 MiB | 295.8 MiB |
| `high` / `c2` / `1000` / `auto` | 3 | 0.322s | 98,204 /s | 2.54× | 68.4 MiB | 302.0 MiB |
| `high` / `c4` / `1000` / `manual` | 3 | 0.311s | 101,547 /s | 2.63× | 88.1 MiB | 307.0 MiB |
| `high` / `c4` / `500` / `auto` | 3 | 0.336s | 94,008 /s | 2.44× | 51.6 MiB | 271.9 MiB |
| `high` / `c4` / `2000` / `auto` | 5 | 0.343s | 92,087 /s | 2.39× | 146.6 MiB | 330.6 MiB |
| `high` / `c4` / `4000` / `auto` | 3 | 0.397s | 79,518 /s | 2.06× | 195.9 MiB | 346.3 MiB |

</details>

## Quick Start

```go
package main

import (
	"time"

	dcpredis "github.com/Trendyol/go-dcp-redis"
	"github.com/Trendyol/go-dcp-redis/couchbase"
	"github.com/Trendyol/go-dcp-redis/redis"
)

func mapper(ctx couchbase.Context) []redis.Model {
	key := "doc:" + string(ctx.Event.Key)
	if ctx.Event.IsMutated {
		return []redis.Model{&redis.Set{Key: key, Value: string(ctx.Event.Value), TTL: 24 * time.Hour}}
	}
	if ctx.Event.IsDeleted || ctx.Event.IsExpired {
		return []redis.Model{&redis.Del{Key: key}}
	}
	return nil
}

func main() {
	c, err := dcpredis.NewConnectorBuilder("config.yml").
		SetMapper(mapper). // omit to use DefaultMapper with collectionKeyMapping
		Build()
	if err != nil {
		panic(err)
	}
	defer c.Close()
	c.Start()
}
```

Examples: [Default Mapper](example/default-mapper/main.go) · [Simple](example/simple/main.go) · [Redis Sentinel](example/sentinel/main.go) · [Redis Cluster](example/cluster/main.go) · [Multi-Instance](example/multi-instance/main.go)

**Builder options:** `SetMapper` · `SetBatchMapper` · `SetSinkResponseHandler` · `SetClient` · `SetInstanceClients` · `SetMetadata` / `SetMetadataFunc` · `SetLogger` · `SetMetricCollectors` (plus `connector.GetRedisClient()` and `connector.GetRedisClientByCollection()`).

> Use `redis.Raw{Operation: "ZADD", Key: "timeline", Args: []any{score, member}}` for arbitrary or module commands (e.g. `JSON.SET`, `HYRAT.SET`); nil replies (`NX`/`XX`) are not errors. Implement `bulk.SinkResponseHandler` (`OnSuccess`, `OnError`, optional `OnInit`/`Close`) to isolate per-command failures without stalling valid commands in the same batch (panic inside `OnError` to abort without acking).

## Configuration

See [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration) for DCP settings. YAML files support `${ENV_VAR}` scalar expansion. Checkpointing uses `go-dcp`'s default `checkpoint.type: "auto"` (`checkpoint.interval: 60s`) gated on `batch.Ack()`; set `checkpoint.type: "manual"` to commit synchronously after every flushed batch. Unset `dcp.config.priority` defaults to `"high"`.

### Topologies

* **Standalone:** set `redis.host` / `redis.port` (default `6379`) / `redis.db`.
* **Sentinel:** set `redis.sentinel.masterName` and `redis.sentinel.sentinelAddrs` (takes priority over standalone).
* **Cluster:** set `redis.cluster.addrs` (and optional `routeByLatency`, `routeRandomly`, `readOnly`; takes priority over Sentinel).
* **Multi-Instance:** define named deployments under `redis.instances.<name>` (same connection fields as `redis.*`) and bind collections via `redis.collectionKeyMapping[].target` (or per command via `Target`).

### Redis (`redis.*`)

| Key | Type | Default | Description |
|:---|:---|:---|:---|
| `host` / `port` / `db` | string / uint16 / int | `""` / `6379` / `0` | Standalone target host, port, and DB index. |
| `username` / `password` | string | | Redis ACL credentials (`password` redacted in logs). |
| `sentinel` | object | | `masterName`, `sentinelAddrs`, optional Sentinel `username`/`password` (top-level `username`/`password` authenticate to Redis nodes). |
| `cluster` | object | | `addrs`, optional `username`/`password`, `routeByLatency`, `routeRandomly`, `readOnly`. |
| `tls` | object | | `enabled`, `rootCAPath`, `certPath`, `keyPath`, `serverName`, `insecureSkipVerify`. |
| `instances` | map[string]object | | Named Redis deployments (`host`/`port`/`db`/`username`/`password`/`sentinel`/`cluster`/`tls`/timeouts/pool). |
| `defaultTTL` | duration | `0` | Default key TTL applied when a collection mapping omits `ttl`. |
| `batchSizeLimit` | int | `1000` | Max commands per pipeline flush (`1..1,000,000`). |
| `batchByteSizeLimit` | int / string | `10mb` | Max estimated bytes per pipeline (max `1 GiB`). |
| `batchTickerDuration` | duration | `1s` | Max wait before flushing a partial micro-batch. |
| `concurrentRequest` | int | `4` | Max in-flight pipeline flushes (`1..256`; `1` = synchronous). |
| `maxRetries` | int | `30` | Retries per transient command error (`-1` disables; max `100`). Backoff starts at `5ms` and doubles, capped at `1s` for back-pressure (`OOM`/`BUSY`/`TRYAGAIN`, ~23s total) and `3s` for failover/topology/network errors (~65s total, reloading cluster slots before retrying). |
| `requestTimeout` | duration | `30s` | Per-attempt pipeline execution timeout. |
| `dialTimeout` / `readTimeout` / `writeTimeout` | duration | `5s` / `10s` / `10s` | `go-redis` connection dial and socket I/O timeouts. |
| `poolSize` / `minIdleConns` | int | `max(c*4,16)` / `min(max(c,4),pool)` | `go-redis` connection pool bounds (`poolSize` max `1024`). |
| `collectionKeyMapping` | []object | | Entries with `collection` (`scope.collection` or `collection`), `keyPrefix`, `keySuffix`, `storageType` (`string`/`hash`/`json`), `hashField` (default `value`), `ttl`, and optional `target`. |

## Metrics

All `go-dcp` metrics ([reference](https://github.com/Trendyol/go-dcp#exposed-metrics)) and `prometheus.DefaultGatherer` are exposed automatically on `/metrics` alongside 23 Redis-sink metrics (`redis_connector_*`):

<details>
<summary>Show all 23 connector metrics</summary>

| Metric | Type | Labels | Description |
|:---|:---|:---|:---|
| `redis_connector_latency_ms` | Gauge | — | Latest event-to-completion latency (ms). |
| `redis_connector_latency_seconds` | Histogram | — | End-to-end event-to-completion latency (s). |
| `redis_connector_bulk_request_process_latency_ms` | Gauge | — | Latest Redis pipeline flush duration (ms). |
| `redis_connector_bulk_request_duration_seconds` | Histogram | — | Redis pipeline flush duration (s). |
| `redis_connector_mapper_latency_ms` | Gauge | — | Latest mapper execution duration (ms). |
| `redis_connector_mapper_duration_seconds` | Histogram | — | Micro-batch mapper execution duration (s). |
| `redis_connector_bulk_request_size` | Gauge | — | Commands in the latest pipeline sent to Redis. |
| `redis_connector_bulk_request_byte_size` | Gauge | — | Estimated payload bytes in the latest pipeline. |
| `redis_connector_batch_in_flight` | Gauge | — | Current Redis pipeline flushes in flight. |
| `redis_connector_pipeline_pending_acks` | Gauge | — | Current FIFO offset ack queue depth in the pipeline. |
| `redis_connector_last_flush_timestamp_seconds` | Gauge | — | Unix timestamp of most recent successful batch flush. |
| `redis_connector_pool_total_conns` | Gauge | `instance` | Total connections in the `go-redis` pool. |
| `redis_connector_pool_idle_conns` | Gauge | `instance` | Idle connections in the `go-redis` pool. |
| `redis_connector_pool_stale_conns_total` | Counter | `instance` | Total stale connections removed from the pool. |
| `redis_connector_pool_timeouts_total` | Counter | `instance` | Total connection wait timeouts in the pool. |
| `redis_connector_retried_commands_total` | Counter | — | Total Redis commands re-sent after transient errors. |
| `redis_connector_bulk_request_total` | Counter | `result` | Completed batch flushes (`success`, `error`). |
| `redis_connector_batch_flush_total` | Counter | `reason` | Flushes by trigger (`size`, `bytes`, `batch_end`, `ticker`, `shutdown`). |
| `redis_connector_command_error_total` | Counter | `reason` | Failed commands (`oom`, `busy`, `loading`, `tryagain`, `clusterdown`, `masterdown`, `readonly`, `timeout`, `network`, `canceled`, `other`). |
| `redis_connector_event_skipped_total` | Counter | — | Events discarded by mapper or with unknown kind. |
| `redis_connector_pipeline_slot_wait_total` | Counter | — | Pipeline waits for a free in-flight flush slot. |
| `redis_connector_pipeline_key_conflict_wait_total` | Counter | — | Pipeline waits on an ordering key conflict. |
| `redis_connector_command_total` | Counter | `result`, `operation`, `target` | Executed commands (max 1000 label combinations, `__other__` overflow). |

</details>

## Development

```bash
make test                # Unit tests with -race
make lint                # golangci-lint v2.15.0 (root + test/integration)
make build-examples      # Build example modules
make compose             # Start Couchbase 8.0.4 + Standalone/Sentinel/Cluster Redis 8
make compose-standalone  # Start Couchbase + Standalone Redis only
make test-integration    # Live E2E tests with -race
make compose-down        # Stop and remove containers/volumes
```

## Security · Contributing · License

See [SECURITY.md](SECURITY.md) and [CONTRIBUTING.md](CONTRIBUTING.md). Released under the MIT License.
