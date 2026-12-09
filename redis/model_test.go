package redis

import (
	"testing"
	"time"
)

func TestModelConvert(t *testing.T) {
	s := (&Set{Key: "k", Value: "v", Target: "eu", TTL: time.Minute}).Convert()
	if s.Operation != "SET" || s.Key != "k" || s.Value != "v" || s.Target != "eu" || s.TTL != time.Minute {
		t.Fatalf("unexpected Set: %+v", s)
	}
	d := (&Del{Key: "k", Target: "eu"}).Convert()
	if d.Operation != "DEL" || d.Key != "k" || d.Target != "eu" {
		t.Fatalf("unexpected Del: %+v", d)
	}
	hs := (&HSet{Key: "k", Field: "f", Value: "v", Target: "eu", TTL: time.Second}).Convert()
	if hs.Operation != "HSET" || len(hs.Args) != 2 || hs.Args[0] != "f" || hs.Target != "eu" {
		t.Fatalf("unexpected HSet: %+v", hs)
	}
	hd := (&HDel{Key: "k", Field: "f", Target: "eu"}).Convert()
	if hd.Operation != "HDEL" || len(hd.Args) != 1 || hd.Args[0] != "f" || hd.Target != "eu" {
		t.Fatalf("unexpected HDel: %+v", hd)
	}
	r := (&Raw{Operation: "ZADD", Key: "z", Target: "eu", Args: []any{1, "m"}}).Convert()
	if r.Operation != "ZADD" || r.Key != "z" || r.Target != "eu" || len(r.Args) != 2 {
		t.Fatalf("unexpected Raw: %+v", r)
	}
}
