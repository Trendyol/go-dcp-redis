package couchbase

import (
	"testing"
	"time"
)

func TestEventContextConstructors(t *testing.T) {
	now := time.Now()
	p := EventParams{
		EventTime:      now,
		ScopeName:      "shop",
		CollectionName: "orders",
		Key:            []byte("k1"),
		Value:          []byte("v1"),
		Cas:            11,
		SeqNo:          22,
		RevNo:          3,
		VbUuid:         44,
		VbID:           5,
	}
	mut := NewMutateEventContext(nil, nil, p)
	if !mut.Event.IsMutated || mut.Event.ScopeName != "shop" || mut.Event.SeqNo != 22 || mut.Event.VbUuid != 44 {
		t.Fatalf("unexpected mutate ctx: %+v", mut)
	}
	del := NewDeleteEventContext(nil, nil, p)
	if !del.Event.IsDeleted || string(del.Event.Value) != "v1" {
		t.Fatalf("unexpected delete ctx: %+v", del)
	}
	exp := NewExpireEventContext(nil, nil, p)
	if !exp.Event.IsExpired || exp.Event.RevNo != 3 {
		t.Fatalf("unexpected expire ctx: %+v", exp)
	}
}
