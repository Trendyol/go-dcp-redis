package couchbase

import (
	"time"

	"github.com/Trendyol/go-dcp/tracing"
	"github.com/couchbase/gocbcore/v10"
	"github.com/redis/go-redis/v9"
)

// Event describes a Couchbase DCP event delivered to a Mapper.
type Event struct {
	ScopeName      string
	CollectionName string
	EventTime      time.Time
	Key            []byte
	Value          []byte
	Cas            uint64
	SeqNo          uint64
	RevNo          uint64
	VbUuid         gocbcore.VbUUID
	VbID           uint16
	IsDeleted      bool
	IsExpired      bool
	IsMutated      bool
}

// EventParams carries event fields when constructing a Context.
type EventParams struct {
	EventTime      time.Time
	ScopeName      string
	CollectionName string
	Key            []byte
	Value          []byte
	Cas            uint64
	SeqNo          uint64
	RevNo          uint64
	VbUuid         gocbcore.VbUUID
	VbID           uint16
}

func NewDeleteEventContext(listenerTrace tracing.ListenerTrace, redisClient redis.Cmdable, params EventParams) Context {
	return Context{
		Tracer:      listenerTrace,
		RedisClient: redisClient,
		Event: Event{
			Key:            params.Key,
			Value:          params.Value,
			IsDeleted:      true,
			ScopeName:      params.ScopeName,
			CollectionName: params.CollectionName,
			EventTime:      params.EventTime,
			Cas:            params.Cas,
			SeqNo:          params.SeqNo,
			RevNo:          params.RevNo,
			VbUuid:         params.VbUuid,
			VbID:           params.VbID,
		},
	}
}

func NewExpireEventContext(listenerTrace tracing.ListenerTrace, redisClient redis.Cmdable, params EventParams) Context {
	return Context{
		Tracer:      listenerTrace,
		RedisClient: redisClient,
		Event: Event{
			Key:            params.Key,
			Value:          params.Value,
			IsExpired:      true,
			ScopeName:      params.ScopeName,
			CollectionName: params.CollectionName,
			EventTime:      params.EventTime,
			Cas:            params.Cas,
			SeqNo:          params.SeqNo,
			RevNo:          params.RevNo,
			VbUuid:         params.VbUuid,
			VbID:           params.VbID,
		},
	}
}

func NewMutateEventContext(listenerTrace tracing.ListenerTrace, redisClient redis.Cmdable, params EventParams) Context {
	return Context{
		Tracer:      listenerTrace,
		RedisClient: redisClient,
		Event: Event{
			Key:            params.Key,
			Value:          params.Value,
			IsMutated:      true,
			ScopeName:      params.ScopeName,
			CollectionName: params.CollectionName,
			EventTime:      params.EventTime,
			Cas:            params.Cas,
			SeqNo:          params.SeqNo,
			RevNo:          params.RevNo,
			VbUuid:         params.VbUuid,
			VbID:           params.VbID,
		},
	}
}
