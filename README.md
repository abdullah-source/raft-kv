# raft-kv

The **Raft consensus algorithm** implemented from scratch in Go, backing a
replicated key-value store. Raft is how a cluster of machines agrees on a single
ordered log of commands even as nodes crash and networks fail. It is the
algorithm behind etcd, Consul, and TiKV.

Built by Abdullah Ali.

## What it does

A cluster of nodes elects a leader, and the leader replicates a log of `Put` /
`Get` / `Delete` commands to the followers. Once a majority has a log entry it is
committed and applied to every node's key-value state machine, so all nodes end
up with identical state. If the leader fails, the survivors elect a new one and
keep going.

- **Leader election** with randomized timeouts (so split votes are rare).
- **Log replication** with the consistency check and commit-by-majority.
- **Safety**: persistent term/vote/log, the "higher term wins" rule, and
  per-term election safety.
- **A fault-injecting in-process network**: partition nodes, drop messages, add
  latency, all from a test, so consensus is tested under the conditions where
  bugs actually hide.

## Run the tests

```bash
go test -race ./...
```

The suite (`raft/cluster_test.go`) spins up real multi-node clusters and asserts
the consensus guarantees:

- elects exactly one leader,
- replicates and applies a command on every node,
- after the leader is isolated, the majority elects a new leader (in a higher
  term) and keeps making progress,
- all nodes converge on the same final state machine.

## Layout

| File | Role |
|------|------|
| `raft/node.go` | The core: roles, election, replication, commit, apply loop |
| `raft/log.go` | The replicated log and its index/term bookkeeping |
| `raft/statemachine.go` | The KV state machine commands apply to |
| `raft/transport.go` | RPC types and the Transport / handler interfaces |
| `raft/storage.go` | Persistent state (term, vote, log) behind an interface |
| `raft/inproc.go` | In-process network with partition / drop / latency injection |
| `raft/cluster_test.go` | The multi-node test harness and consensus tests |

## What I learned building this

See [`docs/EXPLAINER.md`](docs/EXPLAINER.md): why consensus is hard, how leader
election and log replication work, the exact rules that keep Raft safe, why
randomized election timeouts matter, what "committed" really means, and how the
fault-injecting network turns split-brain and message loss into repeatable tests.
