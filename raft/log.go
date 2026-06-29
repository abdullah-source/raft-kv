package raft

// log.go holds the replicated log and the rules for reasoning about it.
//
// The log is the heart of Raft. Every command a client submits becomes a
// LogEntry. Consensus is just the cluster agreeing on the *exact same ordered
// list* of entries. Once that agreement is reached, replaying the list through
// a deterministic state machine on every node produces identical state. That is
// the whole trick: agree on an ordered log, and replicated state follows.

// LogEntry is one slot in the replicated log.
//
// Term is the leader's term when the entry was created. It is the single most
// important field for safety: comparing terms is how a follower detects that an
// entry it holds conflicts with the leader's, and how the leader proves an entry
// from its own term is safe to commit.
type LogEntry struct {
	Term    int     // term in which the leader created this entry
	Command Command // the client command to apply to the state machine
}

// raftLog wraps the entries slice with helpers that enforce Raft's indexing
// convention.
//
// Indexing convention (this matters and is a classic source of off-by-one
// bugs): Raft log indexes are 1-based. Index 0 is a permanent sentinel entry
// with term 0, so that "the entry before index 1" is always well defined
// (term 0). That means entries[i] sits at log index i, and an empty log is the
// slice [{Term:0}] of length 1, representing lastIndex == 0.
//
// We do NOT implement snapshotting / log compaction, so the slice grows without
// bound. That is an honest, documented limitation (see README); it keeps the
// indexing simple because index always equals slice position.
type raftLog struct {
	entries []LogEntry
}

// newRaftLog returns a log containing only the index-0 sentinel.
func newRaftLog() *raftLog {
	return &raftLog{entries: []LogEntry{{Term: 0}}}
}

// lastIndex is the index of the final real entry (0 if the log is empty).
func (l *raftLog) lastIndex() int {
	return len(l.entries) - 1
}

// lastTerm is the term of the final entry (0 for the sentinel / empty log).
func (l *raftLog) lastTerm() int {
	return l.entries[l.lastIndex()].Term
}

// termAt returns the term of the entry at index i. Index 0 is the sentinel.
// Callers must only pass indexes in range [0, lastIndex()].
func (l *raftLog) termAt(i int) int {
	return l.entries[i].Term
}

// entryAt returns the entry at index i (i in [1, lastIndex()]).
func (l *raftLog) entryAt(i int) LogEntry {
	return l.entries[i]
}

// append adds entries to the end of the log and returns the new lastIndex.
func (l *raftLog) append(entries ...LogEntry) int {
	l.entries = append(l.entries, entries...)
	return l.lastIndex()
}

// sliceFrom returns a copy of all entries from index i through the end. Used by
// the leader to build the AppendEntries payload for a lagging follower. We copy
// so the caller cannot mutate our backing array (it may travel "over the wire").
func (l *raftLog) sliceFrom(i int) []LogEntry {
	if i < 1 {
		i = 1
	}
	if i > l.lastIndex() {
		return nil
	}
	out := make([]LogEntry, l.lastIndex()-i+1)
	copy(out, l.entries[i:])
	return out
}

// isUpToDate implements Raft's "at least as up to date" election restriction
// (paper section 5.4.1). A voter grants its vote only if the candidate's log is
// at least as up to date as the voter's own, where "up to date" is decided by:
//
//	1. The log with the higher last-entry term is more up to date.
//	2. If the last terms tie, the longer log is more up to date.
//
// WHY this exists: it is the mechanism behind Leader Completeness. A candidate
// that is missing a committed entry will, by definition, have a log that is not
// as up to date as the majority that holds that entry, so it cannot win an
// election. Therefore any leader that *does* win already has every committed
// entry. Without this check a node could be elected leader and overwrite
// committed history, which would be catastrophic.
func (l *raftLog) isUpToDate(candLastIndex, candLastTerm int) bool {
	myTerm := l.lastTerm()
	if candLastTerm != myTerm {
		return candLastTerm > myTerm
	}
	return candLastIndex >= l.lastIndex()
}

// truncateAndAppend implements the follower side of the Log Matching property
// when handling AppendEntries.
//
// prevLogIndex is the index just before the new entries. We walk the incoming
// entries against what we already have. As long as they agree (same index, same
// term) we keep ours untouched, which is important: we must not blindly delete
// and re-add, because a delayed/duplicate AppendEntries could otherwise truncate
// entries that are already committed. The moment we find a term conflict at some
// index, we delete that entry and everything after it, then append the rest of
// the leader's entries. Entries the leader did not mention are left alone.
//
// Returns the index of the last entry now in the log that came from this RPC,
// which the caller uses (with LeaderCommit) to advance commitIndex.
func (l *raftLog) truncateAndAppend(prevLogIndex int, entries []LogEntry) int {
	for i, e := range entries {
		idx := prevLogIndex + 1 + i
		if idx <= l.lastIndex() {
			if l.entries[idx].Term == e.Term {
				// Already have a matching entry here; keep it (idempotent).
				continue
			}
			// Conflict: this index has a different term. Delete from here on.
			l.entries = l.entries[:idx]
		}
		// idx is now exactly one past the end; append this and all remaining.
		l.entries = append(l.entries, entries[i:]...)
		break
	}
	return prevLogIndex + len(entries)
}
