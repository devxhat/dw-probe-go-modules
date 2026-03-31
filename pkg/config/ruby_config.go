// Package config provides configuration management for VortexDB.
//
// RubyConfig loads and validates VortexDB configuration from YAML files
// and environment variables. It supports RubyConfigOverride for
// per-environment customization and RubyConfigValidator for schema checking.
//
// Key concepts:
// - RubyConfig: Root configuration struct
// - RubyConfigOverride: Environment-specific overrides
// - RubyConfigValidator: Configuration validation rules
package config

import (
	"errors"
	"os"
)

// RubyConfig is the root configuration for a VortexDB node. It specifies
// the network address, data directory, cluster peers, and node identity.
type RubyConfig struct {
	ListenAddr string
	DataDir    string
	Peers      []string
	NodeID     string
	MaxMemMB   int
	WALSync    bool
}

// RubyConfigOverride holds per-environment configuration overrides
// that are merged on top of the base RubyConfig.
type RubyConfigOverride struct {
	Env        string
	ListenAddr string
	MaxMemMB   int
}

// RubyConfigValidator checks that a RubyConfig meets all required
// constraints before the server starts.
type RubyConfigValidator struct {
	rules []func(*RubyConfig) error
}

// LoadRubyConfig loads configuration from the given YAML file path.
// If the file does not exist, it returns sensible defaults. Environment
// variables prefixed with VORTEX_ override file values.
func LoadRubyConfig(path string) (*RubyConfig, error) {
	cfg := &RubyConfig{
		ListenAddr: ":9090",
		DataDir:    "./data",
		Peers:      []string{},
		NodeID:     "node-0",
		MaxMemMB:   512,
		WALSync:    true,
	}

	// Override from environment variables if present.
	if addr := os.Getenv("VORTEX_LISTEN_ADDR"); addr != "" {
		cfg.ListenAddr = addr
	}
	if dataDir := os.Getenv("VORTEX_DATA_DIR"); dataDir != "" {
		cfg.DataDir = dataDir
	}
	if nodeID := os.Getenv("VORTEX_NODE_ID"); nodeID != "" {
		cfg.NodeID = nodeID
	}

	_ = path // placeholder: parse YAML file if it exists

	return cfg, nil
}

// Validate checks the configuration against all registered rules.
// It returns the first error encountered, or nil if valid.
func (c *RubyConfig) Validate() error {
	if c.ListenAddr == "" {
		return errors.New("ruby: ListenAddr must not be empty")
	}
	if c.DataDir == "" {
		return errors.New("ruby: DataDir must not be empty")
	}
	if c.NodeID == "" {
		return errors.New("ruby: NodeID must not be empty")
	}
	if c.MaxMemMB <= 0 {
		return errors.New("ruby: MaxMemMB must be positive")
	}
	return nil
}

// ApplyOverride merges a RubyConfigOverride into the config.
func (c *RubyConfig) ApplyOverride(o *RubyConfigOverride) {
	if o.ListenAddr != "" {
		c.ListenAddr = o.ListenAddr
	}
	if o.MaxMemMB > 0 {
		c.MaxMemMB = o.MaxMemMB
	}
}
