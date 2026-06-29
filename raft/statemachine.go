package raft

import "sync"

// statemachine.go is the application that sits behind the log.
//
// Raft replicates an ordered log of commands. Something has to *interpret* that
// log. That something is the state machine. The contract is strict and is the
// reason consensus works at all: the state machine must be DETERMINISTIC.
// Feed the same sequence of committed commands to every node and every node
// must reach byte-identical state. No clocks, no randomness, no reading the
// outside world inside Apply.

// Op enumerates the kinds of command our KV store understands.
type Op int

const (
	OpGet Op = iota // read a key (no state change, but logged for linearizability)
	OpPut           // set key = value
	OpDelete        // remove a key
)

// Command is a single client request that flows through the Raft log. It is the
// unit of agreement: the cluster agrees on an ordered list of these.
type Command struct {
	Op    Op
	Key   string
	Value string
}

// Put, Get, and Delete are tiny constructors so callers read clearly.
func Put(key, value string) Command { return Command{Op: OpPut, Key: key, Value: value} }
func Get(key string) Command        { return Command{Op: OpGet, Key: key} }
func Delete(key string) Command     { return Command{Op: OpDelete, Key: key} }

// StateMachine is the interface Raft applies committed commands to. Keeping it
// an interface means the same Raft core could drive a different application
// (a counter, a SQL engine, a lock service) without changes.
type StateMachine interface {
	// Apply runs one committed command and returns any result (e.g. the value
	// read by a Get). Apply is called by a single goroutine per node, strictly
	// in log order, so implementations do not need to coordinate ordering.
	Apply(cmd Command) string
}

// KVStore is an in-memory key-value state machine: a map behind a mutex.
//
// WHY a mutex even though Apply is single-threaded: reads of the store (Get
// served directly, snapshots in tests) can come from other goroutines, so the
// map needs to be safe for concurrent access. Apply itself is serialized by
// Raft, but external readers are not.
type KVStore struct {
	mu   sync.RWMutex
	data map[string]string
}

// NewKVStore returns an empty store.
func NewKVStore() *KVStore {
	return &KVStore{data: make(map[string]string)}
}

// Apply executes one command against the map. This is the deterministic core:
// given the same command sequence it always lands in the same state.
func (kv *KVStore) Apply(cmd Command) string {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	switch cmd.Op {
	case OpPut:
		kv.data[cmd.Key] = cmd.Value
		return cmd.Value
	case OpDelete:
		delete(kv.data, cmd.Key)
		return ""
	case OpGet:
		return kv.data[cmd.Key]
	default:
		return ""
	}
}

// Get reads a key directly from the store. This is a convenience for tests and
// local reads; it does NOT go through the log, so it can return slightly stale
// data on a follower. Linearizable reads should be submitted as OpGet commands
// through Raft (see node.Submit). This trade-off is documented in the README.
func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	v, ok := kv.data[key]
	return v, ok
}

// Snapshot returns a copy of all key-value pairs. Tests use it to assert that
// every node converged to identical state.
func (kv *KVStore) Snapshot() map[string]string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	out := make(map[string]string, len(kv.data))
	for k, v := range kv.data {
		out[k] = v
	}
	return out
}
