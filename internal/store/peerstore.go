// Package store provides an in-memory registry of known peers with
// metadata (online status, nicknames, etc.).
//
// In production you'd back this with a persistent store (bbolt, SQLite)
// so the peer list survives restarts. For now it's an in-memory map
// protected by a RWMutex — the idiomatic Go approach.
package store

import (
	"fmt"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// PeerRecord stores metadata about a known peer.
type PeerRecord struct {
	ID        peer.ID
	Addrs     []string  // string-serialised multiaddrs
	Nickname  string    // user-chosen alias
	FirstSeen time.Time
	LastSeen  time.Time
	Online    bool
}

// String returns a human-readable summary.
func (r PeerRecord) String() string {
	nick := r.Nickname
	if nick == "" {
		nick = "(no nickname)"
	}
	status := "offline"
	if r.Online {
		status = "online"
	}
	return fmt.Sprintf("%s [%s] %s — last seen %s",
		r.ID.String()[:12]+"...", nick, status,
		r.LastSeen.Format(time.RFC3339))
}

// Store is a thread-safe registry of peer metadata.
type Store struct {
	mu    sync.RWMutex
	peers map[peer.ID]*PeerRecord
}

// New creates an empty Store.
func New() *Store {
	return &Store{
		peers: make(map[peer.ID]*PeerRecord),
	}
}

// Upsert inserts or updates the record for pi.
// If the peer is new, FirstSeen is set to now.
func (s *Store) Upsert(pi peer.AddrInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	rec, exists := s.peers[pi.ID]
	if !exists {
		rec = &PeerRecord{
			ID:        pi.ID,
			FirstSeen: now,
		}
		s.peers[pi.ID] = rec
	}

	rec.LastSeen = now
	rec.Online = true

	addrs := make([]string, 0, len(pi.Addrs))
	for _, a := range pi.Addrs {
		addrs = append(addrs, a.String())
	}
	if len(addrs) > 0 {
		rec.Addrs = addrs
	}
}

// MarkOffline sets Online=false for pid.
func (s *Store) MarkOffline(pid peer.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.peers[pid]; ok {
		rec.Online = false
	}
}

// SetNickname assigns a human-readable alias to a peer.
func (s *Store) SetNickname(pid peer.ID, nick string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.peers[pid]
	if !ok {
		return fmt.Errorf("store: unknown peer %s", pid)
	}
	rec.Nickname = nick
	return nil
}

// Get returns a copy of the record for pid, if it exists.
func (s *Store) Get(pid peer.ID) (PeerRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.peers[pid]
	if !ok {
		return PeerRecord{}, false
	}
	return *rec, true
}

// All returns a snapshot of all known peers.
func (s *Store) All() []PeerRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]PeerRecord, 0, len(s.peers))
	for _, r := range s.peers {
		out = append(out, *r)
	}
	return out
}

// Online returns peers currently marked online.
func (s *Store) Online() []PeerRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []PeerRecord
	for _, r := range s.peers {
		if r.Online {
			out = append(out, *r)
		}
	}
	return out
}

// Remove deletes the record for pid.
func (s *Store) Remove(pid peer.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.peers, pid)
}

// Len returns the total number of known peers.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.peers)
}
