# raft-kv — the explainer

The "teach me" doc. After this you can explain distributed consensus and defend
why Raft is safe, which is one of the highest-signal topics in a systems
interview.

---

## 1. The problem: agreement despite failure

You want several machines to behave like one reliable machine. If they each keep
a copy of some data, they must agree on the exact same sequence of updates, even
though machines crash and messages are lost, delayed, or reordered. That is the
**consensus** problem. It sounds simple and is famously not: the naive "ask
everyone and take a vote" breaks in dozens of subtle ways under partial failure.

Raft is a consensus algorithm designed to be *understandable* (its predecessor,
Paxos, is notoriously not). It gets a cluster to agree on a single, ordered,
replicated **log** of commands. Apply that log in order to any state machine (here
a key-value store) and every node ends up identical.

---

## 2. The three roles and the term

Every node is a **Follower**, **Candidate**, or **Leader** at any moment. Time is
divided into **terms**, numbered monotonically. Each term has at most one leader.
The term is a logical clock that lets nodes detect stale information: the
universal Raft rule is "if you ever see a message with a term higher than yours,
immediately become a follower in that term." That one rule resolves most of the
races a distributed system throws at you.

---

## 3. Leader election

A follower that hears nothing from a leader for an **election timeout** assumes
the leader is gone, becomes a candidate, increments the term, votes for itself,
and asks everyone for votes (RequestVote). A node grants its vote at most once per
term, and only to a candidate whose log is at least as up to date as its own
(the election restriction, which is critical for safety). A candidate that wins a
majority becomes leader and starts sending heartbeats.

**Why randomized timeouts?** If every follower timed out at the same instant they
would all become candidates and split the vote, term after term, forever. Each
node instead picks a random timeout in a range (here 150-300ms), so usually one
node times out first, wins, and establishes itself before others wake. This tiny
idea is what makes election reliable. A test isolates the leader and asserts the
survivors elect a new one in a higher term.

---

## 4. Log replication

Clients send commands to the leader. The leader appends each to its log and sends
AppendEntries to the followers. Each AppendEntries carries the index and term of
the entry *preceding* the new ones; a follower accepts only if its log matches
there (the **log matching** check). If not, the leader walks that follower's
nextIndex backward and retries until the logs line up, then overwrites any
divergent tail. This is how followers that fell behind or diverged get repaired.

Heartbeats are just AppendEntries with no new entries; they assert leadership and
reset followers' election timers.

---

## 5. What "committed" means

An entry is **committed** once it is stored on a **majority** of nodes. Majority
is the key: any two majorities overlap in at least one node, so a committed entry
can never be lost to a failure of a minority, and a new leader (which needs a
majority of votes) is guaranteed to have every committed entry. Only once an
entry is committed does the leader apply it to the state machine and answer the
client. In this code, `Submit` returns a channel that fires exactly when the
entry commits and applies, which is what the replication test waits on.

A subtlety Raft is careful about: a leader only commits entries from its *own*
term directly; earlier-term entries get committed indirectly once a current-term
entry on top of them reaches a majority. This avoids a classic unsafe-commit bug.

---

## 6. Safety, and what makes it hold

Raft guarantees that if any node applies a command at a log index, every node
applies the *same* command at that index. The pillars:
- **Election safety**: at most one leader per term (majority vote + one-vote-per-
  term).
- **Leader completeness**: a new leader has all committed entries (the vote is
  only granted to an up-to-date log).
- **Log matching**: identical (index, term) implies identical history up to there
  (the AppendEntries consistency check).
- **Durability**: term, vote, and log are persisted before the node acts on them,
  so a crash-and-restart never violates a promise it already made. In a real
  system this is an fsync; here it is the Storage interface.

A test drives several writes (including an overwrite) through elections and
asserts every node converges on the same final state.

---

## 7. Testing consensus: the fault-injecting network

Consensus bugs do not show up on the happy path; they hide in partitions, drops,
and delays. So the in-process network (`inproc.go`) is a deliberate fault
injector. It implements the Transport interface with direct handler calls (no
sockets), and lets a test `Disconnect` a node, `Partition` the cluster into
split-brain groups, `SetDropRate`, and `SetLatency`. The whole N-node cluster
runs in one process, fully deterministic to drive, which is what makes the tests
a real test of the algorithm rather than a demo. The `cluster` harness wires the
nodes to the network and exposes leader-waiting and convergence helpers.

---

## 8. Concurrency model

Each node runs a timer goroutine (election timeouts + heartbeats) and an applier
goroutine (applies committed entries to the state machine off the lock so a slow
state machine never stalls RPC handling). All shared state is guarded by one
mutex; RPCs build their payload under the lock, release it for the network call,
and re-acquire it to handle the reply. The suite runs under Go's race detector to
prove there are no data races.

---

## 9. Honest limitations

- **No log compaction / snapshotting.** The log grows without bound; a production
  Raft snapshots state and truncates the log. This is the biggest missing piece.
- **In-memory storage.** The Storage interface is there and is called on every
  durable change, but the shipped implementation keeps state in memory, so
  "persistence across restart" is modeled, not written to disk.
- **Simulated transport.** Real deployments use gRPC/HTTP; the interface is clean
  so a real transport drops in, but it is not implemented.
- **No cluster membership changes** (joint consensus) and no client-side ret/
  dedup of commands.

The election, replication, commit rules, safety properties, and the fault-tested
multi-node behaviour are the substance and are correct; snapshotting, on-disk
storage, a real transport, and membership changes are the named next steps a
production Raft adds.
