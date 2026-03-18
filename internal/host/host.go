// Package host manages the construction and lifecycle of the libp2p Host.
//
// The Host is the central object: it owns the network stack, transports,
// security channels, stream multiplexers, and connection manager.
//
// Transport stack:
//   - TCP  → Noise (primary) or TLS 1.3 (fallback) → Yamux
//   - QUIC-v1 (UDP, built-in TLS 1.3, no extra mux needed)
//
// NAT traversal:
//   - AutoNAT  detects whether we're reachable from the internet
//   - Circuit Relay  lets NAT'd peers route through a relay node
//   - Hole Punching  attempts direct connection after relay signalling
package host

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"

	logging "github.com/ipfs/go-log/v2"
	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/p2p/net/connmgr"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
	libp2ptls "github.com/libp2p/go-libp2p/p2p/security/tls"
	quic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	"github.com/multiformats/go-multiaddr"
	"github.com/semmidev/go-libp2p-starter/pkg/config"
)

var log = logging.Logger("p2p-node/host")

// New builds a fully configured libp2p host from cfg.
func New(ctx context.Context, cfg *config.Config) (host.Host, error) {
	priv, err := loadOrCreateKey(cfg.PrivKeyPath)
	if err != nil {
		return nil, fmt.Errorf("host: load identity: %w", err)
	}

	cm, err := connmgr.NewConnManager(
		cfg.ConnMgrLow,
		cfg.ConnMgrHigh,
		connmgr.WithGracePeriod(cfg.ConnMgrGrace),
	)
	if err != nil {
		return nil, fmt.Errorf("host: conn manager: %w", err)
	}

	listenMAs := make([]multiaddr.Multiaddr, 0, len(cfg.ListenAddrs))
	for _, a := range cfg.ListenAddrs {
		ma, err := multiaddr.NewMultiaddr(a)
		if err != nil {
			return nil, fmt.Errorf("host: invalid listen addr %q: %w", a, err)
		}
		listenMAs = append(listenMAs, ma)
	}

	h, err := libp2p.New(
		libp2p.Identity(priv),
		libp2p.ListenAddrs(listenMAs...),

		// ── Transports ───────────────────────────────────────────────────
		// TCP is universal; QUIC-v1 gives lower latency on modern networks.
		libp2p.Transport(tcp.NewTCPTransport),
		libp2p.Transport(quic.NewTransport),

		// ── Security ─────────────────────────────────────────────────────
		// Noise is the libp2p-native choice (no X.509 PKI needed).
		// TLS kept for interop with other stacks.
		libp2p.Security(noise.ID, noise.New),
		libp2p.Security(libp2ptls.ID, libp2ptls.New),

		// ── Connection manager ───────────────────────────────────────────
		libp2p.ConnectionManager(cm),

		// ── NAT traversal ────────────────────────────────────────────────
		libp2p.EnableRelay(),
		libp2p.EnableNATService(),
		libp2p.EnableHolePunching(),

		// ── Misc ─────────────────────────────────────────────────────────
		libp2p.UserAgent("p2p-node/1.0.0"),
	)
	if err != nil {
		return nil, fmt.Errorf("host: libp2p.New: %w", err)
	}

	log.Infof("host ready — PeerID: %s", h.ID())
	for _, a := range h.Addrs() {
		log.Infof("  ↳ %s/p2p/%s", a, h.ID())
	}

	return h, nil
}

// loadOrCreateKey loads an Ed25519 private key from path (if provided and
// the file exists), otherwise generates a fresh ephemeral key and, if path
// is set, persists it for stable PeerID across restarts.
func loadOrCreateKey(path string) (crypto.PrivKey, error) {
	if path != "" {
		data, err := os.ReadFile(path)
		if err == nil {
			priv, err := crypto.UnmarshalPrivateKey(data)
			if err != nil {
				return nil, fmt.Errorf("unmarshal key %s: %w", path, err)
			}
			log.Infof("loaded identity key from %s", path)
			return priv, nil
		}
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("read key %s: %w", path, err)
		}
	}

	// Ed25519: 32-byte keys, fast signing, deterministic, modern.
	priv, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate Ed25519 key: %w", err)
	}

	if path != "" {
		raw, err := crypto.MarshalPrivateKey(priv)
		if err != nil {
			return nil, fmt.Errorf("marshal key: %w", err)
		}
		// 0600 — only owner can read the private key
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			log.Warnf("could not persist key to %s: %v (running ephemeral)", path, err)
		} else {
			log.Infof("persisted identity key to %s", path)
		}
	}

	return priv, nil
}
