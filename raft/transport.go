package raft

// transport.go defines the wire between Raft nodes.
//
// WHY an interface: Raft's correctness does not depend on *how* messages
// travel. A node only needs to "send a RequestVote to peer 3 and get a reply"
// or "send an AppendEntries to peer 1." Whether that happens over real gRPC,
// HTTP, or Go channels in one process is irrelevant to the algorithm. By
// hiding the wire behind an interface we get two things for free:
//
//  1. Tests run an entire N-node cluster inside a single process with zero
//     network, and can deterministically inject delays, drops, and partitions.
//  2. A real network transport can be added later without touching a single
//     line of the consensus logic.
//
// This is the same Strategy/dependency-injection idea you would defend in an
// interview: program to the interface, not the concrete wire.

// RequestVoteArgs is the RPC a candidate sends to ask for a vote.
//
// The fields map directly onto the Raft paper (figure 2). LastLogIndex and
// LastLogTerm exist so a voter can refuse to vote for a candidate whose log is
// less up to date than its own. That refusal is what guarantees the Leader
// Completeness property: a leader's log always contains every committed entry.
type RequestVoteArgs struct {
	Term         int // candidate's term
	CandidateID  int // who is asking for the vote
	LastLogIndex int // index of candidate's last log entry
	LastLogTerm  int // term of candidate's last log entry
}

// RequestVoteReply is the voter's answer.
type RequestVoteReply struct {
	Term        int  // voter's current term, so a stale candidate steps down
	VoteGranted bool // true if the candidate received this node's vote
}

// AppendEntriesArgs is the RPC a leader sends to replicate log entries.
// When Entries is empty it doubles as a heartbeat that asserts leadership and
// carries the leader's commit index forward.
type AppendEntriesArgs struct {
	Term         int        // leader's term
	LeaderID     int        // so a follower can redirect clients to the leader
	PrevLogIndex int        // index of the log entry immediately before Entries
	PrevLogTerm  int        // term of that PrevLogIndex entry (the consistency check)
	Entries      []LogEntry // entries to store; empty for a heartbeat
	LeaderCommit int        // leader's commitIndex, so followers can advance theirs
}

// AppendEntriesReply is the follower's answer.
//
// ConflictIndex / ConflictTerm are not strictly required by the paper but are
// the standard optimization that lets a leader back up its nextIndex by a whole
// term on a mismatch instead of one entry at a time. Without it, recovering a
// follower that is far behind takes one round trip per missing entry.
type AppendEntriesReply struct {
	Term          int  // follower's current term, so a stale leader steps down
	Success       bool // true if follower contained an entry matching PrevLog*
	ConflictIndex int  // first index of the conflicting term (fast backup)
	ConflictTerm  int  // the term that conflicted (-1 if the log was just short)
}

// Transport is everything a node needs to talk to its peers. Each call is a
// blocking request/response, exactly like a synchronous RPC. The concrete
// implementation decides what "blocking" means: the in-process transport can
// delay, drop, or partition the call.
//
// A call returns an error only when the message could not be delivered at all
// (peer unreachable, partitioned, dropped). A delivered-but-negative result
// (vote refused, append rejected) comes back as a normal reply with the boolean
// set to false. Keeping "could not deliver" separate from "delivered and said
// no" is what lets the caller treat a partition as silence rather than as a
// rejection.
type Transport interface {
	SendRequestVote(to int, args *RequestVoteArgs) (*RequestVoteReply, error)
	SendAppendEntries(to int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}

// rpcHandler is the receiving side. A node registers itself so the transport
// can route an incoming RPC to the right node's handler. These mirror the two
// Send methods on Transport.
type rpcHandler interface {
	HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply
	HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply
}
