package raft

import "sync"

// storage.go is where Raft's persistent state lives.
//
// Raft assumes three pieces of state survive a crash and restart:
//
//	currentTerm — the latest term this node has seen
//	votedFor    — who this node voted for in currentTerm (-1 for nobody)
//	log         — the replicated log entries
//
// WHY these three and nothing else: they are exactly what the safety proofs
// rely on. If a node could forget who it voted for, it might vote twice in one
// term and elect two leaders (violating Election Safety). If it could forget
// its log, it could lose a committed entry. commitIndex and lastApplied are NOT
// persisted because they can always be safely recomputed after a restart.
//
// HONEST LIMITATION: this implementation persists to memory, not to disk. A
// "crash" in our tests means stopping a node's goroutines; the Storage object
// itself can be kept and handed to a fresh node to model a restart-with-intact-
// disk. A production system would back Storage with fsync'd files or a WAL. The
// interface is deliberately shaped so a DiskStorage could drop in unchanged.

// Storage is the durable state interface. Save* methods represent the fsync
// that a real implementation would perform before the call returns.
type Storage interface {
	SaveState(currentTerm, votedFor int)
	LoadState() (currentTerm, votedFor int)
	SaveLog(entries []LogEntry)
	LoadLog() []LogEntry
	HasState() bool
}

// MemoryStorage is an in-memory Storage. It is safe for concurrent use because
// a node accesses it under its own lock, but we guard it anyway so it can be
// shared across a stop/restart without surprises.
type MemoryStorage struct {
	mu          sync.Mutex
	hasState    bool
	currentTerm int
	votedFor    int
	log         []LogEntry
}

// NewMemoryStorage returns empty durable state (term 0, voted for nobody, log
// with just the sentinel).
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		votedFor: -1,
		log:      []LogEntry{{Term: 0}},
	}
}

func (s *MemoryStorage) SaveState(currentTerm, votedFor int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hasState = true
	s.currentTerm = currentTerm
	s.votedFor = votedFor
}

func (s *MemoryStorage) LoadState() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.currentTerm, s.votedFor
}

// SaveLog stores a copy so later mutations of the caller's slice do not leak in.
func (s *MemoryStorage) SaveLog(entries []LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hasState = true
	cp := make([]LogEntry, len(entries))
	copy(cp, entries)
	s.log = cp
}

// LoadLog returns a copy so the caller owns its slice.
func (s *MemoryStorage) LoadLog() []LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]LogEntry, len(s.log))
	copy(cp, s.log)
	return cp
}

// HasState reports whether anything was ever persisted, so a fresh node knows
// whether to initialize from scratch or recover.
func (s *MemoryStorage) HasState() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasState
}
