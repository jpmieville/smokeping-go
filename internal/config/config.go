package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// GlobalConfig contains global settings for the probe and data retention.
type GlobalConfig struct {
	Interval       time.Duration `yaml:"interval" json:"interval"`
	PingCount      int           `yaml:"ping_count" json:"ping_count"`
	RawCapacity    int           `yaml:"raw_capacity" json:"raw_capacity"`
	HourlyCapacity int           `yaml:"hourly_capacity" json:"hourly_capacity"`
}

// Target represents a single ping target host.
type Target struct {
	ID      string `yaml:"id" json:"id"`
	Name    string `yaml:"name" json:"name"`
	Address string `yaml:"address" json:"address"`
}

// Config represents the top-level SmokePing configuration structure.
type Config struct {
	Global  GlobalConfig `yaml:"global" json:"global"`
	Targets []Target     `yaml:"targets" json:"targets"`
}

// Load reads and parses a YAML configuration file from the given file path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %q: %w", path, err)
	}

	return Parse(data)
}

// Parse unmarshals YAML configuration data and validates its contents.
func Parse(data []byte) (*Config, error) {
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse YAML config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return &cfg, nil
}

// Validate checks the configuration for invalid values or missing required fields.
func (c *Config) Validate() error {
	if err := c.Global.Validate(); err != nil {
		return fmt.Errorf("global config error: %w", err)
	}

	if len(c.Targets) == 0 {
		return errors.New("at least one target must be defined in targets list")
	}

	seenIDs := make(map[string]bool)
	for i, t := range c.Targets {
		if err := t.Validate(); err != nil {
			return fmt.Errorf("target[%d] error: %w", i, err)
		}

		idLower := strings.ToLower(t.ID)
		if seenIDs[idLower] {
			return fmt.Errorf("duplicate target id %q found at index %d", t.ID, i)
		}
		seenIDs[idLower] = true
	}

	return nil
}

// Validate checks if global settings are within valid bounds.
func (g *GlobalConfig) Validate() error {
	if g.Interval <= 0 {
		return errors.New("interval must be greater than 0")
	}
	if g.PingCount <= 0 {
		return errors.New("ping_count must be greater than 0")
	}
	if g.RawCapacity <= 0 {
		return errors.New("raw_capacity must be greater than 0")
	}
	if g.HourlyCapacity <= 0 {
		return errors.New("hourly_capacity must be greater than 0")
	}
	return nil
}

// Validate checks if a target has required fields and a valid address.
func (t *Target) Validate() error {
	if strings.TrimSpace(t.ID) == "" {
		return errors.New("target id cannot be empty")
	}
	if strings.TrimSpace(t.Name) == "" {
		return errors.New("target name cannot be empty")
	}
	if strings.TrimSpace(t.Address) == "" {
		return errors.New("target address cannot be empty")
	}

	// Address must be a valid IP or hostname.
	addr := strings.TrimSpace(t.Address)
	if net.ParseIP(addr) == nil {
		// If not an IP, verify it's a valid host format (simple check)
		if strings.ContainsAny(addr, " \t\r\n/\\") {
			return fmt.Errorf("invalid address format %q", t.Address)
		}
	}

	return nil
}
