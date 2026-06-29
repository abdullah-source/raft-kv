package raft

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

// inproc.go is the in-process simulated network used by the tests.
//
// It implements Transport with Go channels so an entire N-node cluster runs in
// one process, with NO real sockets. Crucially it is also a fault injector: we
// can partition nodes, drop a fraction of messages, and add latency, all
// deterministically from the test. Distributed-systems bugs hide in exactly
// these conditions (a leader isolated by a partition, a vote lost to a drop),
// so being able to summon them on demand is what makes the test suite a real
// test of consensus rather than a happy-path demo.
//
// Design: a single Network owns every node's rpcHandler. A perNodeTransport is
// handed to each node; its Send* methods look up the target handler on the
// Network, simulate the link (drop? delay? partitioned?), and call the handler
// directly. Calling the handler IS the RPC. Because handlers are safe for
// concurrent use (guarded by the node's mutex) we can invoke them from any
// goroutine.

// ErrUnreachable means the message could not be delivered (partition or drop).
// The caller treats it as silence, never as a rejection.
var ErrUnreachable = errors.New("raft: peer unreachable")

// Network is the simulated switch fabric connecting all nodes.
type Network struct {
	mu         sync.RWMutex
	handlers   map[int]rpcHandler
	connected  map[int]bool        // node id -> reachable at all
	partitions map[int]map[int]bool // from -> set of ids it CANNOT reach

	dropRate float64       // fraction of messages to randomly drop [0,1]
	minDelay time.Duration // simulated link latency
	maxDelay time.Duration
	rng      *rand.Rand
}

// NewNetwork creates an empty network with no faults.
func NewNetwork() *Network {
	return &Network{
		handlers:   make(map[int]rpcHandler),
		connected:  make(map[int]bool),
		partitions: make(map[int]map[int]bool),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// register wires a node into the network. Called by Cluster during setup.
func (net *Network) register(id int, h rpcHandler) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.handlers[id] = h
	net.connected[id] = true
}

// Transport returns the Transport view a node uses to send to its peers.
func (net *Network) Transport(id int) Transport {
	return &perNodeTransport{net: net, from: id}
}

// --- Fault injection knobs (callable from tests) --------------------------

// Disconnect makes a node unreachable in both directions, simulating a crash or
// total network isolation.
func (net *Network) Disconnect(id int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.connected[id] = false
}

// Connect restores a previously disconnected node.
func (net *Network) Connect(id int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.connected[id] = true
}

// Partition splits the cluster into groups that cannot talk across the divide,
// but can talk within their own group. This is the classic split-brain test.
func (net *Network) Partition(groups ...[]int) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.partitions = make(map[int]map[int]bool)
	// Build a group id for each node.
	groupOf := make(map[int]int)
	for gi, g := range groups {
		for _, id := range g {
			groupOf[id] = gi
		}
	}
	// Any two nodes in different groups cannot reach each other.
	for a := range groupOf {
		for b := range groupOf {
			if groupOf[a] != groupOf[b] {
				if net.partitions[a] == nil {
					net.partitions[a] = make(map[int]bool)
				}
				net.partitions[a][b] = true
			}
		}
	}
}

// Heal removes all partitions.
func (net *Network) Heal() {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.partitions = make(map[int]map[int]bool)
}

// SetDropRate randomly drops the given fraction of messages.
func (net *Network) SetDropRate(rate float64) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.dropRate = rate
}

// SetLatency adds a random delay in [min,max] to every delivered message.
func (net *Network) SetLatency(minD, maxD time.Duration) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.minDelay, net.maxDelay = minD, maxD
}

// reachable reports whether a message from->to may be delivered right now.
func (net *Network) reachable(from, to int) bool {
	if !net.connected[from] || !net.connected[to] {
		return false
	}
	if p := net.partitions[from]; p != nil && p[to] {
		return false
	}
	return true
}

// deliver simulates the link: drop/partition checks, optional latency, then
// returns the target handler (or nil if undeliverable).
func (net *Network) deliver(from, to int) (rpcHandler, error) {
	net.mu.RLock()
	if !net.reachable(from, to) {
		net.mu.RUnlock()
		return nil, ErrUnreachable
	}
	drop := net.dropRate > 0 && net.rng.Float64() < net.dropRate
	minD, maxD := net.minDelay, net.maxDelay
	h := net.handlers[to]
	net.mu.RUnlock()

	if drop {
		return nil, ErrUnreachable
	}
	if maxD > 0 {
		d := minD + time.Duration(net.rng.Int63n(int64(maxD-minD)+1))
		time.Sleep(d)
	}
	return h, nil
}

// perNodeTransport is the Transport handed to one node.
type perNodeTransport struct {
	net  *Network
	from int
}

func (t *perNodeTransport) SendRequestVote(to int, args *RequestVoteArgs) (*RequestVoteReply, error) {
	h, err := t.net.deliver(t.from, to)
	if err != nil {
		return nil, err
	}
	reply := h.HandleRequestVote(args)
	// Simulate the reply traveling back: if the link broke meanwhile, lose it.
	if _, err := t.net.deliver(to, t.from); err != nil {
		return nil, err
	}
	return reply, nil
}

func (t *perNodeTransport) SendAppendEntries(to int, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	h, err := t.net.deliver(t.from, to)
	if err != nil {
		return nil, err
	}
	reply := h.HandleAppendEntries(args)
	if _, err := t.net.deliver(to, t.from); err != nil {
		return nil, err
	}
	return reply, nil
}
