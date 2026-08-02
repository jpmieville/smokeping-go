package config_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"smokeping-go/internal/config"
)

func TestParseValidConfig(t *testing.T) {
	yamlData := []byte(`
global:
  interval: 60s
  ping_count: 20
  raw_capacity: 3600
  hourly_capacity: 8760

targets:
  - id: google-dns
    name: "Google Primary DNS"
    address: "8.8.8.8"
  - id: cloudflare-dns
    name: "Cloudflare DNS"
    address: "1.1.1.1"
`)

	cfg, err := config.Parse(yamlData)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if cfg.Global.Interval != 60*time.Second {
		t.Errorf("expected interval 60s, got %v", cfg.Global.Interval)
	}
	if cfg.Global.PingCount != 20 {
		t.Errorf("expected ping_count 20, got %d", cfg.Global.PingCount)
	}
	if cfg.Global.RawCapacity != 3600 {
		t.Errorf("expected raw_capacity 3600, got %d", cfg.Global.RawCapacity)
	}
	if cfg.Global.HourlyCapacity != 8760 {
		t.Errorf("expected hourly_capacity 8760, got %d", cfg.Global.HourlyCapacity)
	}

	if len(cfg.Targets) != 2 {
		t.Fatalf("expected 2 targets, got %d", len(cfg.Targets))
	}

	if cfg.Targets[0].ID != "google-dns" || cfg.Targets[0].Address != "8.8.8.8" {
		t.Errorf("unexpected target[0]: %+v", cfg.Targets[0])
	}
}

func TestParseInvalidConfig(t *testing.T) {
	tests := []struct {
		name string
		yaml string
	}{
		{
			name: "missing interval",
			yaml: `
global:
  ping_count: 10
  raw_capacity: 100
  hourly_capacity: 100
targets:
  - id: test
    name: test
    address: 127.0.0.1
`,
		},
		{
			name: "no targets",
			yaml: `
global:
  interval: 10s
  ping_count: 10
  raw_capacity: 100
  hourly_capacity: 100
targets: []
`,
		},
		{
			name: "duplicate target id",
			yaml: `
global:
  interval: 10s
  ping_count: 10
  raw_capacity: 100
  hourly_capacity: 100
targets:
  - id: target-1
    name: Target 1
    address: 127.0.0.1
  - id: TARGET-1
    name: Target 1 Duplicate
    address: 127.0.0.2
`,
		},
		{
			name: "empty target address",
			yaml: `
global:
  interval: 10s
  ping_count: 10
  raw_capacity: 100
  hourly_capacity: 100
targets:
  - id: target-1
    name: Target 1
    address: ""
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := config.Parse([]byte(tt.yaml))
			if err == nil {
				t.Errorf("expected error for test %q, got nil", tt.name)
			}
		})
	}
}

func TestLoadConfigFile(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "config.yaml")

	yamlData := []byte(`
global:
  interval: 30s
  ping_count: 5
  raw_capacity: 1000
  hourly_capacity: 5000

targets:
  - id: gateway
    name: Gateway
    address: 192.168.1.1
`)

	if err := os.WriteFile(filePath, yamlData, 0644); err != nil {
		t.Fatalf("failed to write temp file: %v", err)
	}

	cfg, err := config.Load(filePath)
	if err != nil {
		t.Fatalf("expected successful load, got: %v", err)
	}

	if cfg.Global.Interval != 30*time.Second {
		t.Errorf("expected 30s interval, got %v", cfg.Global.Interval)
	}
}

func TestLoadRootConfig(t *testing.T) {
	cfg, err := config.Load("../../config.yaml")
	if err != nil {
		t.Fatalf("failed to load root config.yaml: %v", err)
	}

	if len(cfg.Targets) == 0 {
		t.Errorf("expected targets in root config.yaml")
	}
}

