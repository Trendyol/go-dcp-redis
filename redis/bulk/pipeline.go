package bulk

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp-redis/config"
	"github.com/Trendyol/go-dcp-redis/redis"
	"github.com/Trendyol/go-dcp-redis/redis/client"
	"github.com/Trendyol/go-dcp/logger"
	goredis "github.com/redis/go-redis/v9"
)

// retryableErrorPrefixes are Redis error codes that describe a temporary server condition
// (memory back-pressure, loading, failover, cluster resharding), not a bad command.
var retryableErrorPrefixes = []string{
	"OOM", "BUSY", "LOADING", "TRYAGAIN", "CLUSTERDOWN", "MASTERDOWN", "READONLY", "MOVED", "ASK",
}

// clusterReloadErrorPrefixes are Redis error codes that indicate cluster slot ownership or
// node role/availability may have changed and cached cluster state should be reloaded.
var clusterReloadErrorPrefixes = []string{
	"LOADING", "CLUSTERDOWN", "MASTERDOWN", "READONLY", "MOVED", "ASK",
}

type clientGroup struct {
	client client.RedisClient
	target string
	cmds   []*redis.Command
}

type cmdPair struct {
	primary goredis.Cmder
	expire  goredis.Cmder
}

// flushBatch writes one batch: one pipeline per target Redis client, clients in parallel.
// Commands keep their order within a client so writes to the same key apply in DCP order.
func (b *Bulk) flushBatch(batch []item) error {
	if len(batch) == 0 {
		return nil
	}
	panicVal, canceled := b.executeBatchSafe(batch, estimateBatchBytes(batch), time.Time{})
	if panicVal != nil {
		if err, ok := panicVal.(error); ok {
			return err
		}
		return fmt.Errorf("%v", panicVal)
	}
	if canceled {
		return context.Canceled
	}
	return nil
}

func estimateBatchBytes(batch []item) int64 {
	var total int64
	for i := range batch {
		total += int64(estimateSize(batch[i].cmd))
	}
	return total
}

func (b *Bulk) executeBatchSafe(batch []item, estBytes int64, eventTime time.Time) (panicVal any, canceled bool) {
	if len(batch) == 0 {
		return nil, false
	}
	started := time.Now()
	ctx := b.reqCtx
	if ctx == nil {
		ctx = context.Background()
	}

	groups := groupByClient(batch)
	groupErrs := make([][]error, len(groups))
	fatalErrs := make([]error, len(groups))

	if len(groups) == 1 {
		groupErrs[0], fatalErrs[0] = b.executeWithCtx(ctx, groups[0].client, groups[0].target, groups[0].cmds)
	} else {
		var wg sync.WaitGroup
		wg.Add(len(groups))
		for i := range groups {
			go func(idx int) {
				defer wg.Done()
				groupErrs[idx], fatalErrs[idx] = b.executeWithCtx(ctx, groups[idx].client, groups[idx].target, groups[idx].cmds)
			}(i)
		}
		wg.Wait()
	}

	firstErr, firstCancelErr := b.collectGroupErrors(groups, groupErrs, fatalErrs)

	if firstCancelErr != nil && firstErr == nil {
		b.recordBatchCompletion(time.Since(started), eventTime, len(batch), estBytes, true)
		return nil, true
	}

	if b.sinkResponseHandler == nil {
		if firstErr != nil {
			b.recordBatchCompletion(time.Since(started), eventTime, len(batch), estBytes, true)
			return firstErr, false
		}
		b.recordBatchCompletion(time.Since(started), eventTime, len(batch), estBytes, false)
		return nil, false
	}

	if hp := b.invokeSinkResponseHandler(groups, groupErrs); hp != nil {
		b.recordBatchCompletion(time.Since(started), eventTime, len(batch), estBytes, true)
		if err, ok := hp.(error); ok && b.isShutdownCancellation(err) {
			return nil, true
		}
		return hp, false
	}

	if firstCancelErr != nil {
		b.recordBatchCompletion(time.Since(started), eventTime, len(batch), estBytes, true)
		return nil, true
	}
	b.recordBatchCompletion(time.Since(started), eventTime, len(batch), estBytes, firstErr != nil)
	return nil, false
}

func (b *Bulk) collectGroupErrors(groups []clientGroup, groupErrs [][]error, fatalErrs []error) (firstErr, firstCancelErr error) {
	record := func(err error) {
		if b.isShutdownCancellation(err) {
			if firstCancelErr == nil {
				firstCancelErr = err
			}
			return
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	for i := range groups {
		b.recordGroupCommands(groups[i].target, groups[i].cmds, groupErrs[i])
		if fatalErrs[i] != nil {
			record(fatalErrs[i])
		}
		for _, opErr := range groupErrs[i] {
			if opErr == nil {
				continue
			}
			b.recordCommandError(classifyRedisError(opErr))
			record(opErr)
		}
	}
	return firstErr, firstCancelErr
}

func (b *Bulk) invokeSinkResponseHandler(groups []clientGroup, groupErrs [][]error) (panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	for gIdx := range groups {
		g := &groups[gIdx]
		errs := groupErrs[gIdx]
		for i, cmd := range g.cmds {
			var opErr error
			if i < len(errs) {
				opErr = errs[i]
			}
			sctx := &SinkResponseHandlerContext{
				Command: cmd,
				Client:  g.client,
				Target:  g.target,
				Err:     opErr,
			}
			if opErr == nil {
				b.sinkResponseHandler.OnSuccess(sctx)
			} else if !b.isShutdownCancellation(opErr) {
				b.sinkResponseHandler.OnError(sctx)
			}
		}
	}
	return nil
}

func groupByClient(batch []item) []clientGroup {
	first := batch[0].client
	firstTarget := batch[0].target
	single := true
	for i := 1; i < len(batch); i++ {
		if batch[i].client != first {
			single = false
			break
		}
	}
	if single {
		cmds := make([]*redis.Command, len(batch))
		for i := range batch {
			cmds[i] = batch[i].cmd
		}
		return []clientGroup{{client: first, target: firstTarget, cmds: cmds}}
	}

	index := make(map[client.RedisClient]int)
	var groups []clientGroup
	for _, it := range batch {
		i, ok := index[it.client]
		if !ok {
			i = len(groups)
			index[it.client] = i
			groups = append(groups, clientGroup{client: it.client, target: it.target})
		}
		groups[i].cmds = append(groups[i].cmds, it.cmd)
	}
	return groups
}

// execute sends cmds as one pipeline and retries commands that failed with a transient error
// (preserving the package-internal helper used by unit tests).
func (b *Bulk) execute(c client.RedisClient, cmds []*redis.Command) error {
	parent := b.reqCtx
	if parent == nil {
		parent = context.Background()
	}
	_, fatalErr := b.executeWithCtx(parent, c, defaultTargetLabel, cmds)
	return fatalErr
}

// executeWithCtx executes cmds in one pipeline, retrying failed transient commands together
// with every later command of the same key so retries can never overwrite newer writes.
func (b *Bulk) executeWithCtx(
	ctx context.Context,
	c client.RedisClient,
	target string,
	cmds []*redis.Command,
) (finalErrs []error, fatalErr error) {
	finalErrs = make([]error, len(cmds))
	if len(cmds) == 0 {
		return finalErrs, nil
	}
	if c == nil {
		err := errors.New("redis client is nil")
		for i := range finalErrs {
			finalErrs[i] = err
		}
		return finalErrs, err
	}

	curCmds := cmds
	curIdx := make([]int, len(cmds))
	for i := range curIdx {
		curIdx[i] = i
	}

	backoff := b.retryMinBackoff
	if backoff <= 0 {
		backoff = defaultRetryMinBackoff
	}
	maxBackoff := b.retryMaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultRetryMaxBackoff
	}

	for attempt := 0; ; attempt++ {
		errs := b.execPipelineCtx(ctx, c, curCmds)

		outcome := b.inspectAttemptErrors(finalErrs, curCmds, curIdx, errs)
		if outcome.cancelErr != nil {
			return finalErrs, outcome.cancelErr
		}
		if outcome.firstNonRetryErr != nil && b.sinkResponseHandler == nil {
			return finalErrs, outcome.firstNonRetryErr
		}
		if outcome.retryFailed == 0 {
			return finalErrs, outcome.firstNonRetryErr
		}
		if attempt >= b.maxRetries {
			exhausted := fmt.Errorf("giving up after %d retries: %w", attempt, outcome.firstRetryErr)
			return finalErrs, exhausted
		}

		if outcome.reloadCluster {
			reloadClusterState(ctx, c)
		}

		curCmds, curIdx = retrySetIndexed(curCmds, curIdx, errs)
		b.retriedCommands.Add(int64(len(curCmds)))
		waitDur := jitteredBackoff(backoff)
		logger.Log.Warn(
			"retrying redis commands",
			"target", target,
			"commands", len(curCmds),
			"failed", outcome.retryFailed,
			"attempt", attempt+1,
			"maxRetries", b.maxRetries,
			"backoff", waitDur,
			"error", config.SanitizeCredentialsInText(outcome.firstRetryErr.Error()),
		)
		if !sleepWithContext(ctx, waitDur) {
			return finalErrs, ctx.Err()
		}
		backoff = nextBackoff(backoff, maxBackoff, !outcome.reloadCluster)
	}
}

type attemptOutcome struct {
	cancelErr        error
	firstRetryErr    error
	firstNonRetryErr error
	retryFailed      int
	reloadCluster    bool
}

func (b *Bulk) inspectAttemptErrors(finalErrs []error, curCmds []*redis.Command, curIdx []int, errs []error) attemptOutcome {
	var out attemptOutcome
	for i, err := range errs {
		finalErrs[curIdx[i]] = err
		if err == nil {
			continue
		}
		wrapped := fmt.Errorf("%s %q: %w", curCmds[i].Operation, curCmds[i].Key, err)
		if b.isShutdownCancellation(err) {
			out.cancelErr = wrapped
			return out
		}
		if !isRetryableError(err) {
			if out.firstNonRetryErr == nil {
				out.firstNonRetryErr = wrapped
			}
			continue
		}
		if out.firstRetryErr == nil {
			out.firstRetryErr = wrapped
		}
		if needsClusterStateReload(err) {
			out.reloadCluster = true
		}
		out.retryFailed++
	}
	return out
}

// nextBackoff doubles the backoff up to maxBackoff. Pure back-pressure errors are capped
// lower so a write resumes quickly once the server frees memory.
func nextBackoff(cur, maxBackoff time.Duration, backpressureOnly bool) time.Duration {
	if backpressureOnly && maxBackoff > defaultRetryBackpressureMaxCap {
		maxBackoff = defaultRetryBackpressureMaxCap
	}
	return min(cur*2, maxBackoff)
}

func jitteredBackoff(base time.Duration) time.Duration {
	if base <= time.Millisecond {
		return base
	}
	// Apply +/-20% jitter centered on base so concurrent workers do not retry in lockstep
	// while preserving the expected retry budget (~23s back-pressure, ~65s failover).
	span := base / 5
	if span <= 0 {
		return base
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(span*2)+1))
	if err != nil {
		return base
	}
	return (base - span) + time.Duration(n.Int64())
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// retrySet returns failed commands plus every later command of a failed key, in order.
func retrySet(cmds []*redis.Command, errs []error) []*redis.Command {
	dirty := make(map[string]struct{})
	out := make([]*redis.Command, 0, len(cmds))
	for i, cmd := range cmds {
		if errs[i] != nil {
			dirty[cmd.Key] = struct{}{}
			out = append(out, cmd)
			continue
		}
		if _, ok := dirty[cmd.Key]; ok {
			out = append(out, cmd)
		}
	}
	return out
}

func retrySetIndexed(cmds []*redis.Command, indices []int, errs []error) ([]*redis.Command, []int) {
	dirty := make(map[string]struct{})
	outCmds := make([]*redis.Command, 0, len(cmds))
	outIdx := make([]int, 0, len(cmds))
	for i, cmd := range cmds {
		if errs[i] != nil && isRetryableError(errs[i]) {
			dirty[cmd.Key] = struct{}{}
			outCmds = append(outCmds, cmd)
			outIdx = append(outIdx, indices[i])
			continue
		}
		if errs[i] == nil {
			if _, ok := dirty[cmd.Key]; ok {
				outCmds = append(outCmds, cmd)
				outIdx = append(outIdx, indices[i])
			}
		}
	}
	return outCmds, outIdx
}

func (b *Bulk) execPipelineCtx(ctx context.Context, c client.RedisClient, cmds []*redis.Command) []error {
	timeout := b.requestTimeout
	if timeout <= 0 {
		timeout = config.DefaultRequestTimeout
	}
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	pipe := c.Pipeline()
	if !isClusterClient(c) {
		// A standalone/sentinel go-redis pipeline copies the error of its first command onto
		// every other command (and retries the whole pipeline for LOADING and friends). A
		// leading PING keeps each command's error exact with zero extra round trips.
		pipe.Ping(attemptCtx)
	}
	queued := 0
	results := make([]cmdPair, len(cmds))
	for i, cmd := range cmds {
		results[i] = queueCommand(attemptCtx, pipe, cmd)
		if results[i].primary != nil {
			queued++
		}
	}

	errs := make([]error, len(cmds))
	if queued == 0 {
		return errs
	}
	// Exec reports the first failed command; inspect every queued reply individually below.
	_, _ = pipe.Exec(attemptCtx)

	for i, res := range results {
		if res.primary == nil {
			continue
		}
		if err := res.primary.Err(); err != nil && !errors.Is(err, goredis.Nil) {
			errs[i] = err
			continue
		}
		if res.expire != nil {
			if err := res.expire.Err(); err != nil && !errors.Is(err, goredis.Nil) {
				errs[i] = err
			}
		}
	}
	return errs
}

func queueCommand(ctx context.Context, pipe goredis.Pipeliner, cmd *redis.Command) cmdPair {
	if cmd == nil {
		return cmdPair{}
	}
	switch strings.ToUpper(cmd.Operation) {
	case "SET":
		return cmdPair{primary: pipe.Set(ctx, cmd.Key, cmd.Value, cmd.TTL)}
	case "DEL":
		return cmdPair{primary: pipe.Del(ctx, cmd.Key)}
	case "HSET":
		if len(cmd.Args) < 2 {
			return cmdPair{}
		}
		res := cmdPair{primary: pipe.HSet(ctx, cmd.Key, cmd.Args...)}
		if cmd.TTL > 0 {
			res.expire = pipe.Expire(ctx, cmd.Key, cmd.TTL)
		}
		return res
	case "HDEL":
		if len(cmd.Args) < 1 {
			return cmdPair{}
		}
		fields := make([]string, len(cmd.Args))
		for i, a := range cmd.Args {
			fields[i] = toFieldString(a)
		}
		return cmdPair{primary: pipe.HDel(ctx, cmd.Key, fields...)}
	default:
		args := make([]any, 0, len(cmd.Args)+2)
		args = append(args, cmd.Operation)
		if cmd.Key != "" {
			args = append(args, cmd.Key)
		}
		args = append(args, cmd.Args...)
		return cmdPair{primary: pipe.Do(ctx, args...)}
	}
}

func isClusterClient(c client.RedisClient) bool {
	_, ok := c.(interface {
		ForEachShard(ctx context.Context, fn func(ctx context.Context, client *goredis.Client) error) error
	})
	return ok
}

func toFieldString(v any) string {
	switch value := v.(type) {
	case string:
		return value
	case []byte:
		return string(value)
	default:
		return fmt.Sprint(value)
	}
}

func isRetryableError(err error) bool {
	if err == nil || errors.Is(err, goredis.ErrClosed) || errors.Is(err, context.Canceled) {
		return false
	}
	if isTransientConnOrTimeoutError(err) {
		return true
	}
	return hasRedisErrorPrefix(err, retryableErrorPrefixes)
}

func needsClusterStateReload(err error) bool {
	if err == nil || errors.Is(err, goredis.ErrClosed) || errors.Is(err, context.Canceled) {
		return false
	}
	if isTransientConnOrTimeoutError(err) {
		return true
	}
	return hasRedisErrorPrefix(err, clusterReloadErrorPrefixes)
}

func isTransientConnOrTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, goredis.ErrPoolTimeout) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func hasRedisErrorPrefix(err error, prefixes []string) bool {
	var redisErr goredis.Error
	if !errors.As(err, &redisErr) {
		return false
	}
	msg := redisErr.Error()
	for _, prefix := range prefixes {
		if hasRedisPrefix(msg, prefix) {
			return true
		}
	}
	return false
}

// reloadClusterState forces a Redis Cluster client to refresh its cached slot-to-node map
// before retrying after a failover, topology change, or node connection failure.
func reloadClusterState(ctx context.Context, c client.RedisClient) {
	if r, ok := c.(interface {
		ReloadState(ctx context.Context)
	}); ok {
		r.ReloadState(ctx)
	}
	if m, ok := c.(interface {
		ForEachMaster(ctx context.Context, fn func(ctx context.Context, client *goredis.Client) error) error
	}); ok {
		reloadCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = m.ForEachMaster(reloadCtx, func(context.Context, *goredis.Client) error {
			return nil
		})
	}
}
