// Package discovery implements two complementary peer-discovery strategies:
//
//  1. mDNS  — zero-config LAN discovery via RFC 6762 multicast DNS.
//     Works offline, sub-second latency, no bootstrap required.
//
//  2. Kademlia DHT — global distributed discovery through the IPFS DHT.
//     Uses a "rendezvous" pattern: every node with the same tag
//     advertises itself and searches for others.
//
// Both strategies funnel into the same PeerFoundFunc so the rest of the
// application is decoupled from which mechanism surfaced each peer.
package discovery

import (
	"context"
	"fmt"
	"sync"
	"time"

	logging "github.com/ipfs/go-log/v2"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/discovery/mdns"
	drouting "github.com/libp2p/go-libp2p/p2p/discovery/routing"
	dutil "github.com/libp2p/go-libp2p/p2p/discovery/util"
	"github.com/semmidev/go-libp2p-starter/pkg/config"
)

var log = logging.Logger("p2p-node/discovery")

// PeerFoundFunc is called whenever a new peer is discovered.
// May be called concurrently; implementations must be goroutine-safe.
type PeerFoundFunc func(pi peer.AddrInfo)

// Service wraps mDNS and DHT discovery behind a single Start/Stop API.
type Service struct {
	host   host.Host
	cfg    *config.Config
	onPeer PeerFoundFunc

	dhtNode  *dht.IpfsDHT
	mdnsSvc  mdns.Service
	stopOnce sync.Once
	stopCh   chan struct{}
}

// New creates a Service but does not start it yet.
// Call Start(ctx) in a goroutine to begin discovery.
func New(h host.Host, cfg *config.Config, onPeer PeerFoundFunc) *Service {
	return &Service{
		host:   h,
		cfg:    cfg,
		onPeer: onPeer,
		stopCh: make(chan struct{}),
	}
}

// Start launches all enabled discovery mechanisms and blocks until ctx
// is cancelled. Errors from individual mechanisms are logged but do not
// abort others — partial discovery is better than none.
func (s *Service) Start(ctx context.Context) error {
	if s.cfg.DHTEnabled {
		if err := s.startDHT(ctx); err != nil {
			return fmt.Errorf("discovery: DHT: %w", err)
		}
		go s.bootstrapPeers(ctx)
		go s.advertiseAndDiscover(ctx)
	}

	if s.cfg.MDNSEnabled {
		if err := s.startMDNS(); err != nil {
			// mDNS failing is non-fatal — common in containerised / CI environments
			log.Warnf("mDNS unavailable (no LAN multicast?): %v", err)
		}
	}

	<-ctx.Done()
	return nil
}

// Stop shuts down discovery. Safe to call multiple times.
func (s *Service) Stop() {
	s.stopOnce.Do(func() {
		if s.mdnsSvc != nil {
			_ = s.mdnsSvc.Close()
		}
		if s.dhtNode != nil {
			_ = s.dhtNode.Close()
		}
		close(s.stopCh)
		log.Info("discovery stopped")
	})
}

// ── DHT ──────────────────────────────────────────────────────────────────────

func (s *Service) startDHT(ctx context.Context) error {
	var modeOpt dht.Option
	switch s.cfg.DHTMode {
	case "server":
		modeOpt = dht.Mode(dht.ModeServer)
	case "client":
		modeOpt = dht.Mode(dht.ModeClient)
	default:
		modeOpt = dht.Mode(dht.ModeAuto)
	}

	d, err := dht.New(ctx, s.host,
		modeOpt,
		dht.ProtocolPrefix("/p2p-node"),
	)
	if err != nil {
		return err
	}
	if err := d.Bootstrap(ctx); err != nil {
		return fmt.Errorf("DHT bootstrap: %w", err)
	}
	s.dhtNode = d
	log.Infof("DHT started (mode=%s)", s.cfg.DHTMode)
	return nil
}

// bootstrapPeers dials the well-known bootstrap nodes (IPFS by default)
// so we join the global Kademlia routing table. Concurrent dials, soft
// failures — missing a few bootstrap nodes is fine.
func (s *Service) bootstrapPeers(ctx context.Context) {
	var wg sync.WaitGroup
	for _, addrStr := range s.cfg.BootstrapPeers {
		addrStr := addrStr
		wg.Add(1)
		go func() {
			defer wg.Done()
			pi, err := peer.AddrInfoFromString(addrStr)
			if err != nil {
				log.Warnf("bootstrap: bad addr %q: %v", addrStr, err)
				return
			}
			if err := s.host.Connect(ctx, *pi); err != nil {
				log.Debugf("bootstrap: %s unreachable: %v", pi.ID, err)
				return
			}
			log.Infof("bootstrap: connected %s", pi.ID)
		}()
	}
	wg.Wait()
	log.Info("bootstrap complete")
}

// advertiseAndDiscover announces our rendezvous tag on the DHT and
// scans for other peers doing the same every 10 s.
func (s *Service) advertiseAndDiscover(ctx context.Context) {
	rd := drouting.NewRoutingDiscovery(s.dhtNode)
	dutil.Advertise(ctx, rd, s.cfg.RendezvousTag)
	log.Infof("advertised rendezvous: %q", s.cfg.RendezvousTag)

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.findPeers(ctx, rd)
		}
	}
}

func (s *Service) findPeers(ctx context.Context, rd *drouting.RoutingDiscovery) {
	peerCh, err := rd.FindPeers(ctx, s.cfg.RendezvousTag)
	if err != nil {
		log.Debugf("FindPeers: %v", err)
		return
	}
	for pi := range peerCh {
		if pi.ID == s.host.ID() || len(pi.Addrs) == 0 {
			continue
		}
		log.Debugf("DHT found: %s", pi.ID)
		go s.onPeer(pi)
	}
}

// ── mDNS ─────────────────────────────────────────────────────────────────────

func (s *Service) startMDNS() error {
	svc := mdns.NewMdnsService(s.host, s.cfg.RendezvousTag, &mdnsNotifee{onPeer: s.onPeer})
	if err := svc.Start(); err != nil {
		return err
	}
	s.mdnsSvc = svc
	log.Infof("mDNS started (tag=%q)", s.cfg.RendezvousTag)
	return nil
}

// mdnsNotifee implements mdns.Notifee.
type mdnsNotifee struct{ onPeer PeerFoundFunc }

func (n *mdnsNotifee) HandlePeerFound(pi peer.AddrInfo) {
	log.Debugf("mDNS found: %s (%d addrs)", pi.ID, len(pi.Addrs))
	n.onPeer(pi)
}
