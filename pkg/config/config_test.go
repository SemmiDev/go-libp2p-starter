package config_test

import (
	"os"
	"testing"

	"github.com/semmidev/go-libp2p-starter/pkg/config"
)

func TestDefaultIsValid(t *testing.T) {
	cfg := config.Default()
	if err := cfg.Validate(); err != nil {
		t.Errorf("default config is invalid: %v", err)
	}
}

func TestValidateEmptyListenAddrs(t *testing.T) {
	cfg := config.Default()
	cfg.ListenAddrs = nil
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for empty ListenAddrs")
	}
}

func TestValidateConnMgrWatermarks(t *testing.T) {
	cfg := config.Default()
	cfg.ConnMgrLow = 100
	cfg.ConnMgrHigh = 50 // low > high — invalid
	if err := cfg.Validate(); err == nil {
		t.Error("expected error when ConnMgrLow >= ConnMgrHigh")
	}
}

func TestValidateDHTMode(t *testing.T) {
	cfg := config.Default()
	cfg.DHTMode = "banana"
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for invalid DHTMode")
	}

	for _, valid := range []string{"server", "client", "auto"} {
		cfg.DHTMode = valid
		if err := cfg.Validate(); err != nil {
			t.Errorf("DHTMode %q should be valid: %v", valid, err)
		}
	}
}

func TestFromEnvOverridesDefaults(t *testing.T) {
	t.Setenv("P2PNODE_LOGLEVEL", "debug")
	t.Setenv("P2PNODE_TOPIC", "my-app/chat/v2")
	t.Setenv("P2PNODE_MDNS", "false")
	t.Setenv("P2PNODE_CONNMGR_LOW", "20")
	t.Setenv("P2PNODE_CONNMGR_HIGH", "100")

	cfg := config.FromEnv()

	if cfg.LogLevel != "debug" {
		t.Errorf("LogLevel: got %q, want debug", cfg.LogLevel)
	}
	if cfg.Topic != "my-app/chat/v2" {
		t.Errorf("Topic: got %q, want my-app/chat/v2", cfg.Topic)
	}
	if cfg.MDNSEnabled {
		t.Error("MDNSEnabled should be false")
	}
	if cfg.ConnMgrLow != 20 {
		t.Errorf("ConnMgrLow: got %d, want 20", cfg.ConnMgrLow)
	}
	if cfg.ConnMgrHigh != 100 {
		t.Errorf("ConnMgrHigh: got %d, want 100", cfg.ConnMgrHigh)
	}
}

func TestFromEnvListenAddrs(t *testing.T) {
	t.Setenv("P2PNODE_LISTEN_ADDRS", "/ip4/0.0.0.0/tcp/9000, /ip4/0.0.0.0/tcp/9001")

	cfg := config.FromEnv()

	if len(cfg.ListenAddrs) != 2 {
		t.Fatalf("expected 2 listen addrs, got %d", len(cfg.ListenAddrs))
	}
	if cfg.ListenAddrs[0] != "/ip4/0.0.0.0/tcp/9000" {
		t.Errorf("addr[0]: got %q", cfg.ListenAddrs[0])
	}
}

func TestFromEnvNoOverrideWhenUnset(t *testing.T) {
	// Ensure none of our env vars are set
	for _, key := range []string{
		"P2PNODE_LISTEN_ADDRS", "P2PNODE_TOPIC", "P2PNODE_LOGLEVEL",
		"P2PNODE_MDNS", "P2PNODE_DHT", "P2PNODE_CONNMGR_LOW",
	} {
		os.Unsetenv(key)
	}

	defaults := config.Default()
	fromEnv := config.FromEnv()

	if fromEnv.LogLevel != defaults.LogLevel {
		t.Errorf("LogLevel changed without env var: %q vs %q", fromEnv.LogLevel, defaults.LogLevel)
	}
	if fromEnv.Topic != defaults.Topic {
		t.Errorf("Topic changed without env var: %q vs %q", fromEnv.Topic, defaults.Topic)
	}
}
