// Package pubsub wraps GossipSub to provide topic-based pub/sub that
// spans the entire P2P network — not just directly connected peers.
//
// # Why GossipSub over FloodSub?
//
// FloodSub sends every message to every connected peer → O(n) traffic.
// GossipSub maintains a mesh of D peers per topic (default D=6) and
// propagates metadata ("ihave"/"iwant") to the rest, achieving O(log n)
// propagation with significantly less bandwidth at scale.
//
// # Security
//
// Message signing is enabled (default). Every message carries a signature
// from the publisher's PeerID private key, and strict verification rejects
// unsigned or mis-signed messages. This prevents message spoofing but does
// NOT provide topic-level access control — add topic validators for that.
package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	logging "github.com/ipfs/go-log/v2"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

var log = logging.Logger("p2p-node/pubsub")

// Event is the message schema for the GossipSub topic.
type Event struct {
	From    string `json:"from"`    // publishing PeerID
	Type    string `json:"type"`    // "chat" | "announce" | "leave" | …
	Payload string `json:"payload"` // event-specific content
}

// EventHandler is called for each validated inbound Event.
// Must not block — spawn a goroutine for slow processing.
type EventHandler func(e Event, from peer.ID)

// Manager owns the GossipSub router and all active topic subscriptions.
type Manager struct {
	host   host.Host
	ps     *pubsub.PubSub
	mu     sync.Mutex
	topics map[string]*pubsub.Topic
	subs   map[string]*pubsub.Subscription
}

// New creates a GossipSub router attached to h.
func New(ctx context.Context, h host.Host) (*Manager, error) {
	ps, err := pubsub.NewGossipSub(ctx, h,
		// Signing + strict verification: prevents message spoofing.
		pubsub.WithMessageSigning(true),
		pubsub.WithStrictSignatureVerification(true),
		// FloodPublish ensures every directly-connected peer gets the
		// message immediately, at the cost of some extra bandwidth.
		// Disable for networks > ~100 peers.
		pubsub.WithFloodPublish(true),
	)
	if err != nil {
		return nil, fmt.Errorf("gossipsub: %w", err)
	}
	log.Info("GossipSub router created")
	return &Manager{
		host:   h,
		ps:     ps,
		topics: make(map[string]*pubsub.Topic),
		subs:   make(map[string]*pubsub.Subscription),
	}, nil
}

// Subscribe joins topicName and starts delivering events to handler.
// Idempotent: calling Subscribe twice for the same topic is a no-op.
func (m *Manager) Subscribe(ctx context.Context, topicName string, handler EventHandler) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.subs[topicName]; ok {
		return nil
	}

	topic, err := m.ps.Join(topicName)
	if err != nil {
		return fmt.Errorf("join %q: %w", topicName, err)
	}

	sub, err := topic.Subscribe()
	if err != nil {
		_ = topic.Close()
		return fmt.Errorf("subscribe %q: %w", topicName, err)
	}

	m.topics[topicName] = topic
	m.subs[topicName] = sub

	go m.readLoop(ctx, topicName, sub, handler)
	log.Infof("subscribed to topic %q", topicName)
	return nil
}

// Publish marshals e to JSON and sends it to topicName.
// Subscribe must be called first.
func (m *Manager) Publish(ctx context.Context, topicName string, e Event) error {
	m.mu.Lock()
	topic, ok := m.topics[topicName]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("not subscribed to %q", topicName)
	}

	data, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	if err := topic.Publish(ctx, data); err != nil {
		return fmt.Errorf("publish %q: %w", topicName, err)
	}
	log.Debugf("published type=%q to %s", e.Type, topicName)
	return nil
}

// ListPeers returns IDs of peers currently subscribed to topicName.
func (m *Manager) ListPeers(topicName string) []peer.ID {
	m.mu.Lock()
	topic, ok := m.topics[topicName]
	m.mu.Unlock()
	if !ok {
		return nil
	}
	return topic.ListPeers()
}

// Close cancels all subscriptions and frees topic handles.
func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for name, sub := range m.subs {
		sub.Cancel()
		delete(m.subs, name)
	}
	for name, t := range m.topics {
		_ = t.Close()
		delete(m.topics, name)
	}
	log.Info("pubsub manager closed")
}

// readLoop drains sub and dispatches to handler until ctx is cancelled
// or the subscription is closed.
func (m *Manager) readLoop(ctx context.Context, topic string, sub *pubsub.Subscription, handler EventHandler) {
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			return // ctx cancelled or sub closed — normal shutdown
		}
		// GossipSub delivers our own publishes back to us; skip them.
		if msg.ReceivedFrom == m.host.ID() {
			continue
		}
		var e Event
		if err := json.Unmarshal(msg.Data, &e); err != nil {
			log.Debugf("malformed event on %s from %s: %v", topic, msg.ReceivedFrom, err)
			continue
		}
		handler(e, msg.ReceivedFrom)
	}
}
