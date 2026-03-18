// Package config provides configuration management for the p2p node.
// Supports loading from environment variables and sensible defaults.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration for the node.
type Config struct {
	// Network
	ListenAddrs []string
	BootstrapPeers []string

	// Identity
	PrivKeyPath string // path to persisted private key (empty = ephemeral)

	// Discovery
	MDNSEnabled    bool
	DHTEnabled     bool
	DHTMode        string // "server" | "client" | "auto"
	RendezvousTag  string

	// PubSub
	PubSubEnabled bool
	Topic         string

	// Chat protocol
	ChatProtocolID string

	// Connection manager
	ConnMgrLow    int
	ConnMgrHigh   int
	ConnMgrGrace  time.Duration

	// Misc
	LogLevel string
}

// Default returns a production-sensible Config.
func Default() *Config {
	return &Config{
		ListenAddrs: []string{
			"/ip4/0.0.0.0/tcp/0",
			"/ip4/0.0.0.0/udp/0/quic-v1",
			"/ip6/::/tcp/0",
		},
		BootstrapPeers: ipfsBootstrapPeers(),
		PrivKeyPath:    "",
		MDNSEnabled:    true,
		DHTEnabled:     true,
		DHTMode:        "auto",
		RendezvousTag:  "p2p-node/rendezvous/v1",
		PubSubEnabled:  true,
		Topic:          "p2p-node/chat/v1",
		ChatProtocolID: "/p2p-node/chat/1.0.0",
		ConnMgrLow:     10,
		ConnMgrHigh:    50,
		ConnMgrGrace:   time.Minute,
		LogLevel:       "info",
	}
}

// FromEnv overrides defaults with values from environment variables.
// All variables are prefixed with P2PNODE_.
//
//	P2PNODE_LISTEN_ADDRS   comma-separated multiaddrs
//	P2PNODE_BOOTSTRAP      comma-separated peer multiaddrs
//	P2PNODE_PRIVKEY_PATH   path to key file
//	P2PNODE_MDNS           "true"|"false"
//	P2PNODE_DHT            "true"|"false"
//	P2PNODE_DHT_MODE       "server"|"client"|"auto"
//	P2PNODE_RENDEZVOUS     rendezvous string
//	P2PNODE_TOPIC          pubsub topic
//	P2PNODE_LOGLEVEL       "debug"|"info"|"warn"|"error"
//	P2PNODE_CONNMGR_LOW    int
//	P2PNODE_CONNMGR_HIGH   int
func FromEnv() *Config {
	cfg := Default()

	if v := os.Getenv("P2PNODE_LISTEN_ADDRS"); v != "" {
		cfg.ListenAddrs = splitCSV(v)
	}
	if v := os.Getenv("P2PNODE_BOOTSTRAP"); v != "" {
		cfg.BootstrapPeers = splitCSV(v)
	}
	if v := os.Getenv("P2PNODE_PRIVKEY_PATH"); v != "" {
		cfg.PrivKeyPath = v
	}
	if v := os.Getenv("P2PNODE_MDNS"); v != "" {
		cfg.MDNSEnabled = parseBool(v, cfg.MDNSEnabled)
	}
	if v := os.Getenv("P2PNODE_DHT"); v != "" {
		cfg.DHTEnabled = parseBool(v, cfg.DHTEnabled)
	}
	if v := os.Getenv("P2PNODE_DHT_MODE"); v != "" {
		cfg.DHTMode = v
	}
	if v := os.Getenv("P2PNODE_RENDEZVOUS"); v != "" {
		cfg.RendezvousTag = v
	}
	if v := os.Getenv("P2PNODE_TOPIC"); v != "" {
		cfg.Topic = v
	}
	if v := os.Getenv("P2PNODE_LOGLEVEL"); v != "" {
		cfg.LogLevel = v
	}
	if v := os.Getenv("P2PNODE_CONNMGR_LOW"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.ConnMgrLow = n
		}
	}
	if v := os.Getenv("P2PNODE_CONNMGR_HIGH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.ConnMgrHigh = n
		}
	}

	return cfg
}

// Validate checks that the config values are sensible.
func (c *Config) Validate() error {
	if len(c.ListenAddrs) == 0 {
		return fmt.Errorf("config: at least one listen address required")
	}
	if c.ConnMgrLow >= c.ConnMgrHigh {
		return fmt.Errorf("config: ConnMgrLow (%d) must be less than ConnMgrHigh (%d)",
			c.ConnMgrLow, c.ConnMgrHigh)
	}
	validDHTModes := map[string]bool{"server": true, "client": true, "auto": true}
	if !validDHTModes[c.DHTMode] {
		return fmt.Errorf("config: invalid DHTMode %q; must be server|client|auto", c.DHTMode)
	}
	return nil
}

// ipfsBootstrapPeers returns the canonical IPFS bootstrap peer list.
// These are used to join the global Kademlia DHT.
func ipfsBootstrapPeers() []string {
	return []string{
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
		"/ip4/104.131.131.82/tcp/4001/p2p/QmaCpDMGvV2BGHeYERUEnRQAwe3N8SzbUtfsmvsqQLuvuJ",
	}
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func parseBool(s string, fallback bool) bool {
	v, err := strconv.ParseBool(s)
	if err != nil {
		return fallback
	}
	return v
}
