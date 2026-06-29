package raft

import (
	"testing"
	"time"
)

// cluster is the test harness the inproc network comments refer to. It wires N
// nodes to one in-process Network, starts them, and exposes the fault-injection
// and observation helpers the consensus tests need. Being in-package lets it
// call the unexported register() that attaches each node's RPC handlers.
type cluster struct {
	t       *testing.T
	net     *Network
	nodes   map[int]*Node
	sm      map[int]*KVStore
	storage map[int]*MemoryStorage
	ids     []int
	alive   map[int]bool
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{
		t:       t,
		net:     NewNetwork(),
		nodes:   make(map[int]*Node),
		sm:      make(map[int]*KVStore),
		storage: make(map[int]*MemoryStorage),
		alive:   make(map[int]bool),
	}
	for i := 0; i < n; i++ {
		c.ids = append(c.ids, i)
	}
	for _, id := range c.ids {
		sm := NewKVStore()
		st := NewMemoryStorage()
		node := NewNode(id, c.ids, c.net.Transport(id), sm, st)
		c.net.register(id, node)
		c.nodes[id], c.sm[id], c.storage[id], c.alive[id] = node, sm, st, true
	}
	for _, id := range c.ids {
		c.nodes[id].Start()
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *cluster) stopAll() {
	for _, id := range c.ids {
		c.nodes[id].Stop()
	}
}

func (c *cluster) disconnect(id int) { c.net.Disconnect(id); c.alive[id] = false }
func (c *cluster) connect(id int)    { c.net.Connect(id); c.alive[id] = true }

// waitLeader polls until exactly one connected node claims leadership at the
// highest term seen, then returns it. Tolerates a transient stale leader at a
// lower term (election safety guarantees at most one per term).
func (c *cluster) waitLeader(timeout time.Duration) int {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		bestTerm, leader, atBest := -1, -1, 0
		for _, id := range c.ids {
			if !c.alive[id] {
				continue
			}
			_, term, isLeader := c.nodes[id].State()
			if !isLeader {
				continue
			}
			if term > bestTerm {
				bestTerm, leader, atBest = term, id, 1
			} else if term == bestTerm {
				atBest++
			}
		}
		if leader != -1 && atBest == 1 {
			return leader
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("no stable leader within %s", timeout)
	return -1
}

// submitToLeader finds the leader and submits a command, retrying briefly
// across an election. Returns the leader id and the apply-result channel.
func (c *cluster) submitToLeader(cmd Command, timeout time.Duration) (int, <-chan applyResult) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leader := c.waitLeader(2 * time.Second)
		if _, _, isLeader, ch := c.nodes[leader].Submit(cmd); isLeader {
			return leader, ch
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("could not submit to a leader within %s", timeout)
	return -1, nil
}

// waitConverged polls until every alive node's state machine has key=value.
func (c *cluster) waitConverged(key, value string, timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok := true
		for _, id := range c.ids {
			if !c.alive[id] {
				continue
			}
			if v, found := c.sm[id].Get(key); !found || v != value {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("nodes did not converge on %s=%s within %s", key, value, timeout)
}

// --- the tests ------------------------------------------------------------

func TestElectsExactlyOneLeader(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.waitLeader(5 * time.Second)
	// Count leaders directly: there must be exactly one.
	leaders := 0
	for _, id := range c.ids {
		if _, _, isLeader := c.nodes[id].State(); isLeader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("expected exactly one leader, got %d", leaders)
	}
	if leader < 0 {
		t.Fatal("no leader id returned")
	}
}

func TestReplicatesAndAppliesCommand(t *testing.T) {
	c := newCluster(t, 3)
	_, ch := c.submitToLeader(Put("color", "blue"), 5*time.Second)

	// The leader's apply channel fires once the entry is committed and applied.
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("submitted command was not committed within 3s")
	}

	// Every node must converge on the replicated value.
	c.waitConverged("color", "blue", 3*time.Second)
}

func TestLeaderFailoverMakesProgress(t *testing.T) {
	c := newCluster(t, 5)
	first := c.waitLeader(5 * time.Second)
	_, oldTerm, _ := c.nodes[first].State()

	// Commit something under the first leader.
	_, ch := c.submitToLeader(Put("a", "1"), 5*time.Second)
	<-ch
	c.waitConverged("a", "1", 3*time.Second)

	// Isolate the leader: the remaining 4 (a majority) must elect a new one.
	c.disconnect(first)
	second := c.waitLeader(5 * time.Second)
	if second == first {
		t.Fatal("a disconnected leader must not remain the cluster's leader")
	}
	_, newTerm, _ := c.nodes[second].State()
	if newTerm <= oldTerm {
		t.Fatalf("new term %d should exceed old term %d", newTerm, oldTerm)
	}

	// The cluster still makes progress without the old leader.
	_, ch2 := c.submitToLeader(Put("b", "2"), 5*time.Second)
	select {
	case <-ch2:
	case <-time.After(3 * time.Second):
		t.Fatal("cluster did not commit after failover")
	}
	c.waitConverged("b", "2", 3*time.Second)
}

func TestStateMachineStaysConsistentAcrossNodes(t *testing.T) {
	c := newCluster(t, 3)
	for i, kv := range [][2]string{{"x", "1"}, {"y", "2"}, {"x", "3"}, {"z", "4"}} {
		_, ch := c.submitToLeader(Put(kv[0], kv[1]), 5*time.Second)
		select {
		case <-ch:
		case <-time.After(3 * time.Second):
			t.Fatalf("command %d not committed", i)
		}
	}
	// Latest write to x wins everywhere; all nodes agree on the final state.
	c.waitConverged("x", "3", 3*time.Second)
	c.waitConverged("y", "2", 3*time.Second)
	c.waitConverged("z", "4", 3*time.Second)
}
