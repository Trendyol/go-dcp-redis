package bulk

import (
	"context"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/client"
)

// SinkResponseHandlerInitContext supplies target Redis clients and cloned config during bulk initialization.
type SinkResponseHandlerInitContext struct {
	Context         context.Context
	Client          client.RedisClient
	InstanceClients map[string]client.RedisClient
	Config          config.Redis
}

// SinkResponseHandlerContext describes the outcome of a single Redis command.
type SinkResponseHandlerContext struct {
	Command *redis.Command
	Client  client.RedisClient
	Target  string
	Err     error
}

// SinkResponseHandler receives per-command execution outcomes.
// When registered, non-retryable or retry-exhausted command errors are passed to OnError
// instead of aborting the entire batch; panic inside OnError to abort without acking.
type SinkResponseHandler interface {
	OnSuccess(ctx *SinkResponseHandlerContext)
	OnError(ctx *SinkResponseHandlerContext)
}

// SinkResponseHandlerInitializer is an optional hook invoked once during bulk initialization.
type SinkResponseHandlerInitializer interface {
	OnInit(ctx *SinkResponseHandlerInitContext) error
}

// SinkResponseHandlerCloser is an optional hook invoked when the bulk processor shuts down.
type SinkResponseHandlerCloser interface {
	Close()
}
