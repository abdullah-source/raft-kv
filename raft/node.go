package raft

import (
	"math/rand"
	"sync"
	"time"
)

// node.go is the Raft consensus core: one replica of the cluster.
//
// CONCURRENCY MODEL (read this before anything else, it explains every choice
// below): a node is a small state machine driven by three things — RPCs from
// peers, ticks of a timer, and commands submitted by clients. All of these can
// arrive concurrently. Rather than thread a lock through a tangle of callbacks,
// we use ONE big mutex (mu) that guards ALL mutable node state. Every public
// entry point and every internal helper that touches state holds mu. Long or
// blocking work (sending RPCs, applying to the state machine) is deliberately
// done OUTSIDE the lock by copying the data we need first. This "one lock,
// never hold it across a network call" rule is the simplest design that is
// provably free of data races and deadlocks, and it is what the -race detector
// in the test suite verifies.
//
// Two long-lived goroutines per node:
//   - runTimer: fires election timeouts (followers/candidates) and heartbeats
//     (leaders) on a ticker. It is the clock.
//   - runApplier: drains committed-but-not-yet-applied entries into the state
//     machine, strictly in log order, and notifies any waiting client.

// Role is which of the three Raft states a node is currently in.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Timing constants. Raft only needs: broadcastTime << electionTimeout << MTBF.
// Heartbeats must be frequent enough that a healthy leader resets follower
// timers well before they expire; election timeouts must be randomized over a
// wide enough range that split votes are rare and resolve quickly.
const (
	heartbeatInterval = 50 * time.Millisecond
	electionTimeoutMin = 150 * time.Millisecond
	electionTimeoutMax = 300 * time.Millisecond
)

// applyResult is delivered to a client waiting on a submitted command once that
// command has been committed and applied to the state machine.
type applyResult struct {
	value string
	err   error
}

// Node is a single Raft replica.
type Node struct {
	mu sync.Mutex

	// Identity and cluster membership (immutable after construction).
	id    int
	peers []int // ids of the OTHER nodes
	trans Transport

	// Persistent state (survives restart; written via storage before acting).
	storage     Storage
	currentTerm int
	votedFor    int // candidate id this node voted for in currentTerm, -1 if none
	log         *raftLog

	// Volatile state on all nodes.
	role        Role
	commitIndex int // highest log index known to be committed
	lastApplied int // highest log index applied to the state machine
	leaderID    int // last known leader, for client redirection (-1 if unknown)

	// Volatile state on leaders, reinitialized after each election.
	// nextIndex[p]  = next log index to send to peer p (optimistic guess).
	// matchIndex[p] = highest log index known to be replicated on peer p (fact).
	nextIndex  map[int]int
	matchIndex map[int]int

	// State machine and the channel the applier uses to deliver Apply results.
	sm        StateMachine
	notify    map[int]chan applyResult // log index -> waiter, leader only
	applyCond *sync.Cond               // signaled when commitIndex advances

	// Timer bookkeeping.
	electionDeadline time.Time

	// Lifecycle.
	stopped bool
	done    chan struct{}
}

// NewNode constructs (but does not start) a Raft node. peers is every node id
// in the cluster including this one; we filter ourselves out. If storage already
// holds state, we recover from it (modeling a restart with an intact disk).
func NewNode(id int, peers []int, trans Transport, sm StateMachine, storage Storage) *Node {
	others := make([]int, 0, len(peers)-1)
	for _, p := range peers {
		if p != id {
			others = append(others, p)
		}
	}
	n := &Node{
		id:          id,
		peers:       others,
		trans:       trans,
		storage:     storage,
		log:         newRaftLog(),
		role:        Follower,
		votedFor:    -1,
		leaderID:    -1,
		nextIndex:   make(map[int]int),
		matchIndex:  make(map[int]int),
		sm:          sm,
		notify:      make(map[int]chan applyResult),
		done:        make(chan struct{}),
	}
	n.applyCond = sync.NewCond(&n.mu)

	// Recover persistent state if present.
	if storage != nil && storage.HasState() {
		n.currentTerm, n.votedFor = storage.LoadState()
		n.log.entries = storage.LoadLog()
	}
	return n
}

// Start launches the node's background goroutines. Call once.
func (n *Node) Start() {
	n.mu.Lock()
	n.resetElectionTimer()
	n.mu.Unlock()
	go n.runTimer()
	go n.runApplier()
}

// Stop terminates the node's goroutines. It models a crash: persistent state
// (in Storage) survives, volatile state is discarded. Safe to call once.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	n.mu.Unlock()
	close(n.done)
	// Wake the applier so it notices done and exits.
	n.applyCond.Broadcast()
}

// persist writes the durable subset of state. In a real system this is the
// fsync that must complete before the node acts on a vote or a new entry. We
// call it on every state change that the safety proofs require to be durable.
func (n *Node) persist() {
	if n.storage == nil {
		return
	}
	n.storage.SaveState(n.currentTerm, n.votedFor)
	n.storage.SaveLog(n.log.entries)
}

// --- Term and role transitions -------------------------------------------

// becomeFollower moves to Follower in the given term. Used when we discover a
// higher term anywhere (the universal Raft rule: any RPC with a term greater
// than ours immediately makes us a follower in that term). Caller holds mu.
func (n *Node) becomeFollower(term int) {
	n.role = Follower
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = -1 // new term, vote not yet cast
		n.persist()
	}
}

// resetElectionTimer picks a fresh randomized deadline. Randomization is the
// entire reason split votes are rare: if two followers timed out at the same
// instant they would both become candidates and split the vote forever. Caller
// holds mu.
func (n *Node) resetElectionTimer() {
	d := electionTimeoutMin + time.Duration(rand.Int63n(int64(electionTimeoutMax-electionTimeoutMin)))
	n.electionDeadline = time.Now().Add(d)
}

// quorum is the number of nodes (including self) needed for a majority.
func (n *Node) quorum() int {
	return (len(n.peers)+1)/2 + 1
}

// --- The clock: election timeouts and heartbeats --------------------------

// runTimer is the node's heartbeat of life. It wakes frequently and decides,
// based on role and the election deadline, whether to start an election or send
// heartbeats. We poll on a short ticker rather than juggle resettable timers
// because polling is far easier to reason about and impossible to leak.
func (n *Node) runTimer() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-ticker.C:
			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return
			}
			switch n.role {
			case Leader:
				// Leaders never time out; they assert leadership with
				// heartbeats. We piggyback heartbeats on the same loop by
				// sending whenever the interval has elapsed.
				n.mu.Unlock()
				n.broadcastAppendEntries()
				time.Sleep(heartbeatInterval) // pace heartbeats; we are off the lock
			case Follower, Candidate:
				if time.Now().After(n.electionDeadline) {
					n.startElection() // releases and reacquires as needed
				}
				n.mu.Unlock()
			}
		}
	}
}

// --- Leader election ------------------------------------------------------

// startElection transitions to Candidate and solicits votes. Caller holds mu;
// startElection releases mu while RPCs are in flight (RPCs must never run under
// the lock) and votes are tallied by per-peer goroutines. Caller is responsible
// for re-locking expectations: we re-lock internally only in the goroutines.
func (n *Node) startElection() {
	// Become a candidate for the next term and vote for ourselves.
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderID = -1
	n.resetElectionTimer()
	n.persist()

	term := n.currentTerm
	lastIdx := n.log.lastIndex()
	lastTerm := n.log.lastTerm()
	peers := append([]int(nil), n.peers...)

	// Vote tally shared across the per-peer goroutines.
	votes := 1 // we voted for ourselves
	var voteMu sync.Mutex

	for _, p := range peers {
		go func(peer int) {
			args := &RequestVoteArgs{
				Term:         term,
				CandidateID:  n.id,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			reply, err := n.trans.SendRequestVote(peer, args)
			if err != nil {
				return // peer unreachable / partitioned; just no vote
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// If we have moved on (newer term, no longer candidate), discard.
			if n.role != Candidate || n.currentTerm != term {
				return
			}
			// Discovered a higher term: step down.
			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}
			if !reply.VoteGranted {
				return
			}

			voteMu.Lock()
			votes++
			haveMajority := votes >= n.quorum()
			voteMu.Unlock()

			if haveMajority && n.role == Candidate {
				n.becomeLeader()
			}
		}(p)
	}
}

// becomeLeader promotes a winning candidate. Caller holds mu.
//
// Leader Completeness in action: because we only won by getting a majority, and
// every voter checked that our log was at least as up to date as theirs, our log
// already contains every committed entry. We may now safely lead.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.id

	// Reinitialize leader bookkeeping. nextIndex starts optimistically at our
	// last index + 1; matchIndex starts at 0 (we know nothing yet).
	for _, p := range n.peers {
		n.nextIndex[p] = n.log.lastIndex() + 1
		n.matchIndex[p] = 0
	}
	// Send an immediate empty heartbeat to assert leadership before any
	// follower's election timer can fire.
	go n.broadcastAppendEntries()
}

// HandleRequestVote is the receiver side of RequestVote. It implements the two
// gates that together guarantee Election Safety (at most one leader per term):
//
//	1. Never vote for a candidate in an older term, and step down if the
//	   candidate's term is newer.
//	2. Grant at most one vote per term (votedFor), and only to a candidate whose
//	   log is at least as up to date as ours (isUpToDate).
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}

	if args.Term < n.currentTerm {
		return reply // stale candidate; tell it our higher term
	}
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term) // newer term seen anywhere -> step down
	}
	reply.Term = n.currentTerm

	// Grant the vote iff we have not voted for someone else this term AND the
	// candidate's log is at least as up to date as ours.
	canVote := n.votedFor == -1 || n.votedFor == args.CandidateID
	if canVote && n.log.isUpToDate(args.LastLogIndex, args.LastLogTerm) {
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		n.persist()
		n.resetElectionTimer() // granting a vote counts as hearing from a leader
	}
	return reply
}

// --- Log replication ------------------------------------------------------

// Submit is the client entry point. If this node is the leader it appends the
// command to its log and returns immediately with the index it was placed at;
// the command is NOT yet committed. Callers that need the applied result wait on
// the returned channel, which fires once the entry is committed by quorum and
// applied to the state machine. If this node is not the leader, Submit returns
// isLeader=false and the last known leader id so the client can redirect.
func (n *Node) Submit(cmd Command) (index int, leaderID int, isLeader bool, result <-chan applyResult) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return -1, n.leaderID, false, nil
	}

	index = n.log.append(LogEntry{Term: n.currentTerm, Command: cmd})
	n.persist()

	ch := make(chan applyResult, 1)
	n.notify[index] = ch

	// Kick replication immediately rather than waiting for the next heartbeat,
	// so latency is one round trip rather than one heartbeat interval.
	go n.broadcastAppendEntries()

	return index, n.id, true, ch
}

// broadcastAppendEntries sends AppendEntries to every peer in parallel. Used for
// both heartbeats (no new entries) and replication. Never call under mu.
func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	if n.role != Leader || n.stopped {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	peers := append([]int(nil), n.peers...)
	n.mu.Unlock()

	for _, p := range peers {
		go n.replicateTo(p, term)
	}
}

// replicateTo brings one peer's log up to date (or just heartbeats it). It reads
// the per-peer nextIndex, builds the payload under the lock, releases the lock,
// sends the RPC, then re-acquires the lock to process the reply. On a log
// mismatch it backs nextIndex up and lets the next round retry.
func (n *Node) replicateTo(peer, term int) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term || n.stopped {
		n.mu.Unlock()
		return
	}
	ni := n.nextIndex[peer]
	prevIndex := ni - 1
	prevTerm := n.log.termAt(prevIndex)
	entries := n.log.sliceFrom(ni)
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.id,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply, err := n.trans.SendAppendEntries(peer, args)
	if err != nil {
		return // unreachable; next heartbeat will retry
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// If we are no longer the leader for this term, the reply is irrelevant.
	if n.role != Leader || n.currentTerm != term {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}

	if reply.Success {
		// Advance our knowledge of this peer. Compute from the args we sent,
		// not from current state, because state may have grown since.
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > n.matchIndex[peer] {
			n.matchIndex[peer] = newMatch
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitIndex()
		return
	}

	// Failure: log inconsistency. Back up nextIndex. Use the follower's
	// conflict hint to skip a whole term at once when possible.
	if reply.ConflictTerm >= 0 {
		// Find the last entry in our log with ConflictTerm; resume just after.
		lastWithTerm := -1
		for i := n.log.lastIndex(); i >= 1; i-- {
			if n.log.termAt(i) == reply.ConflictTerm {
				lastWithTerm = i
				break
			}
		}
		if lastWithTerm >= 0 {
			n.nextIndex[peer] = lastWithTerm + 1
		} else {
			n.nextIndex[peer] = reply.ConflictIndex
		}
	} else {
		n.nextIndex[peer] = reply.ConflictIndex
	}
	if n.nextIndex[peer] < 1 {
		n.nextIndex[peer] = 1
	}
	// Retry promptly toward this lagging peer.
	go n.replicateTo(peer, term)
}

// HandleAppendEntries is the follower side. It enforces the Log Matching
// property and advances commitIndex from the leader. See inline comments for
// each safety check.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &AppendEntriesReply{Term: n.currentTerm, Success: false, ConflictTerm: -1}

	// 1. Reject a stale leader.
	if args.Term < n.currentTerm {
		return reply
	}
	// 2. A valid leader (>= our term) exists: adopt its term, become follower,
	// reset our election timer (we have heard from the leader).
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}
	n.role = Follower
	n.leaderID = args.LeaderID
	n.resetElectionTimer()
	reply.Term = n.currentTerm

	// 3. Consistency check: do we have an entry at PrevLogIndex with PrevLogTerm?
	// If not, reject and return a conflict hint so the leader can back up fast.
	if args.PrevLogIndex > n.log.lastIndex() {
		// Our log is too short. Ask the leader to resume at our end.
		reply.ConflictIndex = n.log.lastIndex() + 1
		reply.ConflictTerm = -1
		return reply
	}
	if n.log.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		// Term mismatch at PrevLogIndex. Report the conflicting term and the
		// first index of that term, so the leader skips the whole term.
		reply.ConflictTerm = n.log.termAt(args.PrevLogIndex)
		i := args.PrevLogIndex
		for i > 1 && n.log.termAt(i-1) == reply.ConflictTerm {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	// 4. The logs match up to PrevLogIndex. Append the new entries, deleting any
	// conflicting tail (Log Matching property guarantees everything before
	// PrevLogIndex is already identical across the cluster).
	if len(args.Entries) > 0 {
		n.log.truncateAndAppend(args.PrevLogIndex, args.Entries)
		n.persist()
	}

	// 5. Advance commitIndex. The leader tells us how far IT has committed; we
	// can commit up to the min of that and our last entry (we may not yet have
	// received everything the leader has committed).
	if args.LeaderCommit > n.commitIndex {
		last := args.PrevLogIndex + len(args.Entries)
		n.commitIndex = min(args.LeaderCommit, last)
		n.applyCond.Broadcast() // wake the applier
	}

	reply.Success = true
	return reply
}

// advanceCommitIndex is the leader's quorum commit rule. Caller holds mu.
//
// THE most subtle safety rule in Raft (paper section 5.4.2): a leader may only
// advance commitIndex to an index N if (a) a majority of matchIndex >= N, AND
// (b) the entry at N is from the LEADER'S CURRENT TERM. The current-term
// requirement is non-negotiable: committing an entry from a previous term just
// because it is replicated on a majority can lead to that entry being
// overwritten later, losing a "committed" value. By only counting our own-term
// entry, and relying on the Log Matching property to carry the earlier entries
// along with it, we commit everything up to N safely.
func (n *Node) advanceCommitIndex() {
	for idx := n.log.lastIndex(); idx > n.commitIndex; idx-- {
		if n.log.termAt(idx) != n.currentTerm {
			// Cannot commit entries from earlier terms by counting replicas.
			// Because we scan downward, the first own-term index we can commit
			// commits everything below it too, so we can stop here.
			break
		}
		count := 1 // ourselves
		for _, p := range n.peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.quorum() {
			n.commitIndex = idx
			n.applyCond.Broadcast()
			break
		}
	}
}

// --- Applying committed entries ------------------------------------------

// runApplier is the single goroutine that feeds committed entries to the state
// machine in strict log order. It blocks on applyCond until commitIndex moves.
// Being single-threaded per node is what makes the state machine deterministic:
// there is exactly one ordering of Apply calls.
func (n *Node) runApplier() {
	for {
		n.mu.Lock()
		for n.lastApplied >= n.commitIndex && !n.stopped {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}
		// Snapshot the batch of entries to apply, then apply OFF the lock so a
		// slow state machine cannot stall RPC handling.
		n.lastApplied++
		idx := n.lastApplied
		entry := n.log.entryAt(idx)
		isLeader := n.role == Leader
		ch := n.notify[idx]
		delete(n.notify, idx)
		n.mu.Unlock()

		value := n.sm.Apply(entry.Command)

		// Notify a waiting client (leader only). Non-blocking: the channel is
		// buffered with capacity 1 and has exactly one waiter.
		if isLeader && ch != nil {
			ch <- applyResult{value: value}
		}
	}
}

// --- Read-only accessors for tests and clients ----------------------------

// State reports a snapshot of role/term for observation. Test-friendly.
func (n *Node) State() (role Role, term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role, n.currentTerm, n.role == Leader
}

// ID returns this node's id.
func (n *Node) ID() int { return n.id }

// CommitIndex returns the highest committed index (for test assertions).
func (n *Node) CommitIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

// LogLength returns the number of real entries (excludes the sentinel).
func (n *Node) LogLength() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.log.lastIndex()
}

// logTermsSnapshot returns a copy of the term of every log slot, for tests that
// assert logs are identical across nodes.
func (n *Node) logTermsSnapshot() []int {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]int, len(n.log.entries))
	for i, e := range n.log.entries {
		out[i] = e.Term
	}
	return out
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
