# p2p-node

A production-ready, idiomatic Go P2P node built on [go-libp2p](https://github.com/libp2p/go-libp2p).

## Features

| Layer | Implementation |
|---|---|
| Transport | TCP + QUIC-v1 |
| Security | Noise (primary) + TLS 1.3 (fallback) |
| Multiplexing | Yamux (TCP) / built-in (QUIC) |
| Peer Discovery | mDNS (LAN) + Kademlia DHT (global) |
| Messaging | Custom stream protocol + GossipSub |
| Connection Mgmt | ConnManager with watermarks |
| NAT Traversal | AutoNAT + Relay + Hole Punching |
| Identity | Ed25519 (persisted or ephemeral) |

## Project Structure

```
p2p-node/
├── cmd/node/main.go           # Entry point — flags, App assembly, REPL
├── internal/
│   ├── host/host.go           # libp2p Host construction
│   ├── discovery/discovery.go # mDNS + DHT discovery
│   ├── protocol/chat.go       # /p2p-node/chat/1.0.0 stream protocol
│   ├── pubsub/pubsub.go       # GossipSub topic manager
│   └── store/peerstore.go     # In-memory peer metadata
└── pkg/config/config.go       # Config with env var support
```

## Quick Start

```bash
# Install dependencies
go mod tidy

# Run node 1 (listens on random port)
go run ./cmd/node -level debug

# Run node 2 (explicit port for peering)
go run ./cmd/node -port 4002 -level debug

# Run a node that broadcasts a message and exits
go run ./cmd/node -say "hello world" -no-dht
```

## Configuration

All flags have corresponding environment variables (prefix `P2PNODE_`):

| Flag | Env Variable | Default | Description |
|---|---|---|---|
| `-key` | `P2PNODE_PRIVKEY_PATH` | `""` | Path to Ed25519 key file |
| `-port` | — | `0` (random) | TCP listen port |
| `-level` | `P2PNODE_LOGLEVEL` | `info` | Log verbosity |
| `-topic` | `P2PNODE_TOPIC` | `p2p-node/chat/v1` | GossipSub topic |
| `-no-mdns` | `P2PNODE_MDNS=false` | enabled | Disable mDNS |
| `-no-dht` | `P2PNODE_DHT=false` | enabled | Disable DHT |

## Interactive Commands

Once running, use the REPL:

```
/peers                  — list online peers
/send <peerID> <msg>    — direct stream message (custom protocol)
/pub <msg>              — publish to GossipSub topic
<msg>                   — broadcast to all connected peers
Ctrl-C                  — graceful shutdown
```

## Architecture

### Transport Stack

```
Application
     │
     ├── /p2p-node/chat/1.0.0  (custom length-prefixed JSON streams)
     └── GossipSub             (epidemic broadcast, topic-based)
     │
  Yamux / QUIC multiplexer
     │
  Noise + TLS 1.3 security
     │
  TCP + QUIC-v1 transports
```

### Discovery Flow

```
Start
  │
  ├── mDNS broadcast (LAN only, zero-config)
  │     └── HandlePeerFound → Connect → Stream
  │
  └── DHT bootstrap (IPFS public nodes)
        │
        └── Advertise rendezvous tag
              └── FindPeers every 10s → Connect → Stream
```

### Message Protocol

Each stream frame is:
```
[4 bytes: uint32 big-endian length][N bytes: JSON payload]
```

```json
{
  "from":      "12D3KooW...",
  "text":      "hello",
  "timestamp": "2025-01-01T00:00:00Z",
  "version":   1
}
```

### GossipSub Event

```json
{
  "from":    "12D3KooW...",
  "type":    "chat",
  "payload": "hello from gossipsub"
}
```

## Production Checklist

- [ ] Persist private key (`-key ./identity.key`) for stable PeerID
- [ ] Set `P2PNODE_CONNMGR_HIGH` based on expected network size
- [ ] Enable peer scoring for Sybil resistance (`pubsub.WithPeerScore`)
- [ ] Run behind a relay for NAT traversal in restricted environments
- [ ] Add metrics (Prometheus) via `libp2p.WithMetricsTracer`
- [ ] Replace in-memory store with bbolt or SQLite for persistence
- [ ] Add TLS certificate pinning for closed/permissioned networks

## Key Design Decisions

**Why Ed25519?** Compact (32-byte) keys, fast signing, deterministic, and
supported everywhere. RSA keys are larger and slower; secp256k1 is also
supported if Ethereum compatibility is needed.

**Why Noise over TLS only?** Noise is simpler (no certificates/CA), works
better for P2P identity (the public key IS the identity), and is the
preferred security protocol in the libp2p ecosystem. TLS is kept as
fallback for interoperability.

**Why length-prefix over newline framing?** Newline framing breaks on
multi-line payloads and requires escaping. Length-prefix is O(1) to
detect message boundaries and trivial to implement.

**Why GossipSub over FloodSub?** FloodSub sends every message to every
peer — O(n) bandwidth. GossipSub uses a mesh topology with gossip
metadata, scaling to thousands of peers with O(log n) message propagation.
