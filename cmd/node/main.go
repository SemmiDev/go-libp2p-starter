// Command node is the entry point for the P2P node.
//
// Usage:
//
//	node [flags]
//
// Flags:
//
//	-key      path to Ed25519 private key file (empty = ephemeral)
//	-port     TCP/UDP listen port (0 = OS-assigned)
//	-level    log level: debug|info|warn|error
//	-topic    GossipSub topic override
//	-say      broadcast one message then exit (useful in scripts/CI)
//	-no-mdns  disable mDNS local discovery
//	-no-dht   disable DHT global discovery
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	logging "github.com/ipfs/go-log/v2"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/semmidev/go-libp2p-starter/internal/discovery"
	nodehost "github.com/semmidev/go-libp2p-starter/internal/host"
	chatproto "github.com/semmidev/go-libp2p-starter/internal/protocol"
	"github.com/semmidev/go-libp2p-starter/internal/pubsub"
	"github.com/semmidev/go-libp2p-starter/internal/store"
	"github.com/semmidev/go-libp2p-starter/pkg/config"
)

var log = logging.Logger("p2p-node/main")

// App bundles every subsystem so main() stays thin.
type App struct {
	cfg       *config.Config
	host      host.Host
	peerStore *store.Store
	chat      *chatproto.ChatService
	psMgr     *pubsub.Manager
	discSvc   *discovery.Service
}

func main() {
	// ── CLI flags ────────────────────────────────────────────────────────
	keyPath := flag.String("key", "", "path to Ed25519 key file (empty = ephemeral)")
	listenPort := flag.Int("port", 0, "listen port (0 = random)")
	logLevel := flag.String("level", "info", "log level: debug|info|warn|error")
	topicName := flag.String("topic", "", "GossipSub topic (overrides default)")
	sayMsg := flag.String("say", "", "broadcast message then exit")
	noMDNS := flag.Bool("no-mdns", false, "disable mDNS local discovery")
	noDHT := flag.Bool("no-dht", false, "disable DHT global discovery")
	flag.Parse()

	// ── Logging ──────────────────────────────────────────────────────────
	if err := logging.SetLogLevel("*", *logLevel); err != nil {
		fmt.Fprintf(os.Stderr, "invalid log level %q: %v\n", *logLevel, err)
		os.Exit(1)
	}

	// ── Config: env defaults → flag overrides ────────────────────────────
	cfg := config.FromEnv()
	if *keyPath != "" {
		cfg.PrivKeyPath = *keyPath
	}
	if *topicName != "" {
		cfg.Topic = *topicName
	}
	if *noMDNS {
		cfg.MDNSEnabled = false
	}
	if *noDHT {
		cfg.DHTEnabled = false
	}
	if *listenPort != 0 {
		cfg.ListenAddrs = []string{
			fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", *listenPort),
			fmt.Sprintf("/ip4/0.0.0.0/udp/%d/quic-v1", *listenPort),
		}
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("config: %v", err)
	}

	// ── Root context — cancelled by SIGINT / SIGTERM ──────────────────────
	ctx, stop := signal.NotifyContext(context.Background(),
		syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// ── Assemble and start all subsystems ────────────────────────────────
	app, err := newApp(ctx, cfg)
	if err != nil {
		log.Fatalf("startup: %v", err)
	}
	defer app.shutdown()

	log.Infof("✓ p2p-node ready  peer=%s", app.host.ID())
	for _, a := range app.host.Addrs() {
		log.Infof("  ↳ %s/p2p/%s", a, app.host.ID())
	}

	// ── One-shot mode ────────────────────────────────────────────────────
	if *sayMsg != "" {
		log.Info("waiting 3 s for peers…")
		select {
		case <-time.After(3 * time.Second):
		case <-ctx.Done():
			return
		}
		app.chat.Broadcast(ctx, *sayMsg)
		log.Infof("broadcast sent — exiting")
		return
	}

	// ── Interactive REPL ─────────────────────────────────────────────────
	printHelp()
	go app.stdinLoop(ctx)
	<-ctx.Done()
	log.Info("shutdown complete")
}

func printHelp() {
	fmt.Println()
	fmt.Println("  /peers               — list online peers")
	fmt.Println("  /send <id> <msg>     — direct stream message")
	fmt.Println("  /pub  <msg>          — publish to GossipSub topic")
	fmt.Println("  <msg>                — broadcast to all connected peers")
	fmt.Println("  Ctrl-C               — graceful shutdown")
	fmt.Println()
}

// ── App construction ──────────────────────────────────────────────────────────

func newApp(ctx context.Context, cfg *config.Config) (*App, error) {
	app := &App{cfg: cfg}

	// 1. libp2p host — transports, security, mux, conn-manager, NAT
	h, err := nodehost.New(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("host: %w", err)
	}
	app.host = h

	// 2. Peer metadata store
	ps := store.New()
	app.peerStore = ps

	// Mirror connect / disconnect events into the store so /peers stays fresh.
	h.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(_ network.Network, c network.Conn) {
			pi := peer.AddrInfo{
				ID:    c.RemotePeer(),
				Addrs: h.Peerstore().Addrs(c.RemotePeer()),
			}
			ps.Upsert(pi)
			log.Infof("→ connected  %s  (%d peers)", c.RemotePeer(), ps.Len())
		},
		DisconnectedF: func(_ network.Network, c network.Conn) {
			ps.MarkOffline(c.RemotePeer())
			log.Infof("← disconnected %s", c.RemotePeer())
		},
	})

	// 3. Custom length-prefixed chat stream protocol
	app.chat = chatproto.NewChatService(h, cfg.ChatProtocolID, func(msg chatproto.Message) {
		from := truncate(msg.From, 12)
		fmt.Printf("\n[direct] %s › %s\n> ", from, msg.Text)
	})

	// 4. GossipSub pubsub manager
	psMgr, err := pubsub.New(ctx, h)
	if err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("pubsub: %w", err)
	}
	app.psMgr = psMgr

	err = psMgr.Subscribe(ctx, cfg.Topic, func(e pubsub.Event, from peer.ID) {
		fmt.Printf("\n[pub:%s] %s › %s\n> ", cfg.Topic, truncate(from.String(), 12), e.Payload)
	})
	if err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("subscribe %q: %w", cfg.Topic, err)
	}

	// 5. Peer discovery — mDNS for LAN, DHT for global
	onPeer := func(pi peer.AddrInfo) {
		if pi.ID == h.ID() {
			return
		}
		ps.Upsert(pi)
		if err := h.Connect(ctx, pi); err != nil {
			log.Debugf("connect %s: %v", pi.ID, err)
		}
	}
	app.discSvc = discovery.New(h, cfg, onPeer)
	go func() {
		if err := app.discSvc.Start(ctx); err != nil && ctx.Err() == nil {
			log.Errorf("discovery: %v", err)
		}
	}()

	return app, nil
}

// shutdown stops all subsystems in reverse-dependency order.
func (a *App) shutdown() {
	log.Info("shutting down…")
	if a.psMgr != nil {
		a.psMgr.Close()
	}
	if a.discSvc != nil {
		a.discSvc.Stop()
	}
	if a.host != nil {
		_ = a.host.Close()
	}
}

// ── Interactive REPL ──────────────────────────────────────────────────────────

func (a *App) stdinLoop(ctx context.Context) {
	sc := bufio.NewScanner(os.Stdin)
	fmt.Print("> ")
	for sc.Scan() {
		if ctx.Err() != nil {
			return
		}
		a.dispatch(ctx, strings.TrimSpace(sc.Text()))
		fmt.Print("> ")
	}
}

func (a *App) dispatch(ctx context.Context, line string) {
	switch {
	case line == "":
		// ignore blank lines

	case line == "/peers":
		peers := a.peerStore.Online()
		if len(peers) == 0 {
			fmt.Println("no online peers yet")
			return
		}
		fmt.Printf("%d online peer(s):\n", len(peers))
		for _, p := range peers {
			fmt.Printf("  %s\n", p)
		}

	case strings.HasPrefix(line, "/send "):
		args := strings.SplitN(strings.TrimPrefix(line, "/send "), " ", 2)
		if len(args) < 2 {
			fmt.Println("usage: /send <peerID> <message>")
			return
		}
		pid, err := peer.Decode(args[0])
		if err != nil {
			fmt.Printf("invalid peer ID: %v\n", err)
			return
		}
		if err := a.chat.Send(ctx, pid, args[1]); err != nil {
			fmt.Printf("send error: %v\n", err)
		} else {
			fmt.Printf("→ sent to %s\n", truncate(args[0], 12))
		}

	case strings.HasPrefix(line, "/pub "):
		text := strings.TrimPrefix(line, "/pub ")
		evt := pubsub.Event{
			From:    a.host.ID().String(),
			Type:    "chat",
			Payload: text,
		}
		if err := a.psMgr.Publish(ctx, a.cfg.Topic, evt); err != nil {
			fmt.Printf("publish error: %v\n", err)
		}

	default:
		// Bare text → broadcast direct stream to every connected peer
		a.chat.Broadcast(ctx, line)
	}
}

// truncate shortens s to at most n runes, appending "…" if clipped.
func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}
