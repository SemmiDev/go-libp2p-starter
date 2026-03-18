package store_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"github.com/semmidev/go-libp2p-starter/internal/store"
)

// makePeerID creates a test peer.ID from a deterministic string.
func makePeerID(t *testing.T, seed string) peer.ID {
	t.Helper()
	// Use a fake but syntactically valid peer ID for tests.
	// In real tests you'd generate a real key; here we use a known
	// base58 peer ID string.
	ids := []string{
		"12D3KooWNzeutNDuGHZSDgqpT9NLt8jsGZLiqALBKi14ABdFVrHG",
		"12D3KooWRnBKUEkAEpsoCoEiuhxKBJ5j2Bdop6PGxFMvd4PwoevM",
		"12D3KooWQYhTNayfkgE8g4zyEtHQGWuJRH34bH3JAzWR8FJjVdKo",
	}
	idx := 0
	for i, c := range seed {
		idx = (idx + int(c) + i) % len(ids)
	}
	pid, err := peer.Decode(ids[idx])
	if err != nil {
		t.Fatalf("makePeerID: %v", err)
	}
	return pid
}

func makeAddrInfo(t *testing.T, seed string) peer.AddrInfo {
	t.Helper()
	pid := makePeerID(t, seed)
	ma, err := multiaddr.NewMultiaddr("/ip4/127.0.0.1/tcp/4001")
	if err != nil {
		t.Fatal(err)
	}
	return peer.AddrInfo{ID: pid, Addrs: []multiaddr.Multiaddr{ma}}
}

func TestUpsertAndGet(t *testing.T) {
	s := store.New()
	pi := makeAddrInfo(t, "alice")

	s.Upsert(pi)

	rec, ok := s.Get(pi.ID)
	if !ok {
		t.Fatal("expected record to exist after Upsert")
	}
	if rec.ID != pi.ID {
		t.Errorf("ID mismatch: got %s, want %s", rec.ID, pi.ID)
	}
	if !rec.Online {
		t.Error("expected peer to be online after Upsert")
	}
	if rec.FirstSeen.IsZero() {
		t.Error("expected FirstSeen to be set")
	}
}

func TestUpsertPreservesFirstSeen(t *testing.T) {
	s := store.New()
	pi := makeAddrInfo(t, "bob")

	s.Upsert(pi)
	rec1, _ := s.Get(pi.ID)
	firstSeen := rec1.FirstSeen

	time.Sleep(5 * time.Millisecond)
	s.Upsert(pi) // second upsert
	rec2, _ := s.Get(pi.ID)

	if !rec2.FirstSeen.Equal(firstSeen) {
		t.Errorf("FirstSeen changed on re-upsert: was %v, now %v", firstSeen, rec2.FirstSeen)
	}
}

func TestMarkOffline(t *testing.T) {
	s := store.New()
	pi := makeAddrInfo(t, "charlie")
	s.Upsert(pi)

	s.MarkOffline(pi.ID)

	rec, ok := s.Get(pi.ID)
	if !ok {
		t.Fatal("record disappeared after MarkOffline")
	}
	if rec.Online {
		t.Error("expected peer to be offline after MarkOffline")
	}
}

func TestOnlineFilter(t *testing.T) {
	s := store.New()
	pi1 := makeAddrInfo(t, "seed1")
	pi2 := makeAddrInfo(t, "seed2")

	s.Upsert(pi1)
	s.Upsert(pi2)
	s.MarkOffline(pi2.ID)

	online := s.Online()
	if len(online) != 1 {
		t.Errorf("expected 1 online peer, got %d", len(online))
	}
	if online[0].ID != pi1.ID {
		t.Errorf("wrong online peer: %s", online[0].ID)
	}
}

func TestSetNickname(t *testing.T) {
	s := store.New()
	pi := makeAddrInfo(t, "dave")
	s.Upsert(pi)

	if err := s.SetNickname(pi.ID, "DavidP"); err != nil {
		t.Fatalf("SetNickname error: %v", err)
	}

	rec, _ := s.Get(pi.ID)
	if rec.Nickname != "DavidP" {
		t.Errorf("nickname not set: got %q", rec.Nickname)
	}
}

func TestSetNicknameUnknownPeer(t *testing.T) {
	s := store.New()
	pid := makePeerID(t, "ghost")

	if err := s.SetNickname(pid, "Ghost"); err == nil {
		t.Error("expected error for unknown peer")
	}
}

func TestRemove(t *testing.T) {
	s := store.New()
	pi := makeAddrInfo(t, "eve")
	s.Upsert(pi)

	s.Remove(pi.ID)

	_, ok := s.Get(pi.ID)
	if ok {
		t.Error("expected peer to be gone after Remove")
	}
}

func TestLen(t *testing.T) {
	s := store.New()
	if s.Len() != 0 {
		t.Error("expected empty store")
	}

	for i := 0; i < 5; i++ {
		s.Upsert(makeAddrInfo(t, fmt.Sprintf("peer%d", i)))
	}
	if s.Len() != 5 {
		t.Errorf("expected 5 peers, got %d", s.Len())
	}
}

func TestAll(t *testing.T) {
	s := store.New()
	for i := 0; i < 3; i++ {
		s.Upsert(makeAddrInfo(t, fmt.Sprintf("p%d", i)))
	}

	all := s.All()
	if len(all) != 3 {
		t.Errorf("All() returned %d items, want 3", len(all))
	}
}

func TestConcurrentUpsert(t *testing.T) {
	s := store.New()
	pi := makeAddrInfo(t, "concurrent")
	done := make(chan struct{})

	for i := 0; i < 50; i++ {
		go func() {
			s.Upsert(pi)
			done <- struct{}{}
		}()
	}
	for i := 0; i < 50; i++ {
		<-done
	}

	if s.Len() != 1 {
		t.Errorf("expected 1 unique peer, got %d", s.Len())
	}
}
