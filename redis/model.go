package redis

import "time"

// Model represents a Redis write operation emitted by a Mapper or BatchMapper.
type Model interface {
	Convert() *Command
}

// Command is the normalized Redis command executed by the bulk pipeline.
// Optional Target routes this command to a named redis.instances entry instead of the collection default.
type Command struct {
	Value     any
	Operation string
	Key       string
	Target    string
	Args      []any
	TTL       time.Duration
}

type Set struct {
	Value  any
	Key    string
	Target string
	TTL    time.Duration
}

func (s *Set) Convert() *Command {
	return &Command{
		Operation: "SET",
		Key:       s.Key,
		Value:     s.Value,
		Target:    s.Target,
		TTL:       s.TTL,
	}
}

type Del struct {
	Key    string
	Target string
}

func (d *Del) Convert() *Command {
	return &Command{
		Operation: "DEL",
		Key:       d.Key,
		Target:    d.Target,
	}
}

type HSet struct {
	Value  any
	Key    string
	Field  string
	Target string
	TTL    time.Duration
}

func (h *HSet) Convert() *Command {
	return &Command{
		Operation: "HSET",
		Key:       h.Key,
		Target:    h.Target,
		Args:      []any{h.Field, h.Value},
		TTL:       h.TTL,
	}
}

type HDel struct {
	Key    string
	Field  string
	Target string
}

func (h *HDel) Convert() *Command {
	return &Command{
		Operation: "HDEL",
		Key:       h.Key,
		Target:    h.Target,
		Args:      []any{h.Field},
	}
}

type Raw struct {
	Value     any
	Operation string
	Key       string
	Target    string
	Args      []any
	TTL       time.Duration
}

func (r *Raw) Convert() *Command {
	return &Command{
		Operation: r.Operation,
		Key:       r.Key,
		Value:     r.Value,
		Target:    r.Target,
		TTL:       r.TTL,
		Args:      r.Args,
	}
}
