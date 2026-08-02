package probe_test

import (
	"context"
	"testing"
	"time"

	"smokeping-go/internal/config"
	"smokeping-go/internal/probe"
)

func TestCalculateMedian(t *testing.T) {
	tests := []struct {
		name      string
		latencies []time.Duration
		expected  time.Duration
	}{
		{
			name:      "empty slice",
			latencies: []time.Duration{},
			expected:  0,
		},
		{
			name:      "single element",
			latencies: []time.Duration{10 * time.Millisecond},
			expected:  10 * time.Millisecond,
		},
		{
			name:      "odd elements count",
			latencies: []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond},
			expected:  10 * time.Millisecond,
		},
		{
			name:      "even elements count",
			latencies: []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond, 40 * time.Millisecond},
			expected:  25 * time.Millisecond,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := probe.CalculateMedian(tt.latencies)
			if got != tt.expected {
				t.Errorf("expected median %v, got %v", tt.expected, got)
			}
		})
	}
}

func TestEngineOrchestration(t *testing.T) {
	targets := []config.Target{
		{
			ID:      "localhost",
			Name:    "Loopback IPv4",
			Address: "127.0.0.1",
		},
		{
			ID:      "invalid-target",
			Name:    "Unreachable IP",
			Address: "192.0.2.254", // Documentation IP address block (TEST-NET-1), should time out or fail
		},
	}

	cfg := probe.EngineConfig{
		Interval:    100 * time.Millisecond,
		PingCount:   2,
		Timeout:     50 * time.Millisecond,
		WorkerCount: 2,
	}

	engine := probe.NewEngine(cfg, targets)
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	results := make([]probe.ProbeResult, 0)
	doneCh := make(chan struct{})

	go func() {
		for res := range engine.Results() {
			results = append(results, res)
		}
		close(doneCh)
	}()

	err := engine.Start(ctx)
	if err != nil && err != context.DeadlineExceeded && err != context.Canceled {
		t.Fatalf("unexpected engine start error: %v", err)
	}

	<-doneCh

	if len(results) == 0 {
		t.Errorf("expected at least one probe result, got 0")
	}

	foundLocalhost := false
	for _, res := range results {
		if res.TargetID == "localhost" {
			foundLocalhost = true
			if res.PingsSent != 2 {
				t.Errorf("expected PingsSent 2, got %d", res.PingsSent)
			}
		}
	}

	if !foundLocalhost {
		t.Errorf("expected probe result for target 'localhost'")
	}
}
