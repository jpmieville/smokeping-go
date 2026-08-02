package probe_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/icmp"

	"smokeping-go/internal/config"
	"smokeping-go/internal/probe"
)

// icmpAvailable reports whether this environment permits opening an ICMP socket
// at all. Raw sockets need CAP_NET_RAW and unprivileged datagram ICMP sockets
// need net.ipv4.ping_group_range to cover the process's group, so tests that
// send real packets must skip rather than fail when neither is available.
func icmpAvailable(t *testing.T) bool {
	t.Helper()

	if c, err := icmp.ListenPacket("ip4:icmp", "0.0.0.0"); err == nil {
		_ = c.Close()
		return true
	}
	if c, err := icmp.ListenPacket("udp4", "0.0.0.0"); err == nil {
		_ = c.Close()
		return true
	}
	return false
}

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

func TestPingTargetRejectsInvalidCount(t *testing.T) {
	p := probe.NewProber()
	defer p.Close()

	if _, err := p.PingTarget(context.Background(), config.Target{ID: "x", Address: "127.0.0.1"}, 0, time.Second); err == nil {
		t.Error("expected an error for a ping count of 0")
	}
}

func TestPingTargetUnresolvableAddress(t *testing.T) {
	p := probe.NewProber()
	defer p.Close()

	target := config.Target{
		ID:      "bad-host",
		Name:    "Unresolvable",
		Address: "this-host-should-not-exist.invalid",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// A resolution failure must surface as an error rather than being silently
	// reported as ordinary packet loss.
	if _, err := p.PingTarget(ctx, target, 1, 500*time.Millisecond); err == nil {
		t.Error("expected an error for an unresolvable address")
	}
}

// TestPingLoopbackNoCrossTalk sends real bursts concurrently through one shared
// Prober. Both targets are reachable, so each must report its own replies; this
// is the end-to-end counterpart of the dispatcher unit tests.
//
// Both targets use the literal 127.0.0.1 because it is the only loopback
// address guaranteed to be configured on every platform, and using a literal
// avoids resolving to ::1 on dual-stack hosts (which would require an IPv6
// socket this test has not checked for). Two concurrent bursts sharing one
// socket is what matters here.
func TestPingLoopbackNoCrossTalk(t *testing.T) {
	if !icmpAvailable(t) {
		t.Skip("no ICMP socket available (needs CAP_NET_RAW or ping_group_range)")
	}

	p := probe.NewProber()
	defer p.Close()

	targets := []config.Target{
		{ID: "loop-1", Name: "Loopback 1", Address: "127.0.0.1"},
		{ID: "loop-2", Name: "Loopback 2", Address: "127.0.0.1"},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	results := make([]*probe.ProbeResult, len(targets))
	errs := make([]error, len(targets))

	for i, target := range targets {
		wg.Add(1)
		go func(i int, target config.Target) {
			defer wg.Done()
			results[i], errs[i] = p.PingTarget(ctx, target, 4, 2*time.Second)
		}(i, target)
	}
	wg.Wait()

	for i, res := range results {
		if errs[i] != nil {
			t.Fatalf("target %s: unexpected error: %v", targets[i].ID, errs[i])
		}
		if res.TargetID != targets[i].ID {
			t.Errorf("expected target id %q, got %q", targets[i].ID, res.TargetID)
		}
		if res.PingsSent != 4 {
			t.Errorf("target %s: expected 4 pings sent, got %d", res.TargetID, res.PingsSent)
		}
		if res.PingsReceived == 0 {
			t.Errorf("target %s: expected at least one reply from a loopback address", res.TargetID)
		}
		if res.PingsReceived > res.PingsSent {
			t.Errorf("target %s: received %d > sent %d", res.TargetID, res.PingsReceived, res.PingsSent)
		}
		if len(res.Latencies) != res.PingsReceived {
			t.Errorf("target %s: %d latencies recorded for %d replies", res.TargetID, len(res.Latencies), res.PingsReceived)
		}
		// Latencies must be sorted ascending, and a loopback RTT is never zero
		// or absurdly large.
		for j := 1; j < len(res.Latencies); j++ {
			if res.Latencies[j-1] > res.Latencies[j] {
				t.Errorf("target %s: latencies are not sorted", res.TargetID)
				break
			}
		}
		for _, l := range res.Latencies {
			if l <= 0 || l > 2*time.Second {
				t.Errorf("target %s: implausible latency %v", res.TargetID, l)
			}
		}
	}
}

// TestPingTargetUnreachableReportsFullLoss verifies that a target which never
// answers yields 100% loss rather than borrowing another target's replies.
func TestPingTargetUnreachableReportsFullLoss(t *testing.T) {
	if !icmpAvailable(t) {
		t.Skip("no ICMP socket available (needs CAP_NET_RAW or ping_group_range)")
	}

	p := probe.NewProber()
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	var loopback, dark *probe.ProbeResult
	var loopbackErr, darkErr error

	// Probe a responsive and an unresponsive target concurrently. Under the old
	// per-burst-socket design the unresponsive target could absorb the
	// loopback's replies and appear healthy.
	wg.Add(2)
	go func() {
		defer wg.Done()
		loopback, loopbackErr = p.PingTarget(ctx, config.Target{ID: "loop", Address: "127.0.0.1"}, 3, time.Second)
	}()
	go func() {
		defer wg.Done()
		// TEST-NET-1 (RFC 5737) is reserved for documentation and must not answer.
		dark, darkErr = p.PingTarget(ctx, config.Target{ID: "dark", Address: "192.0.2.254"}, 3, time.Second)
	}()
	wg.Wait()

	if loopbackErr != nil {
		t.Fatalf("loopback probe failed: %v", loopbackErr)
	}
	if darkErr != nil {
		t.Fatalf("dark probe failed: %v", darkErr)
	}

	if loopback.PingsReceived == 0 {
		t.Error("expected the loopback target to answer")
	}
	if dark.PingsReceived != 0 {
		t.Errorf("an unreachable target must not receive replies, got %d (cross-talk?)", dark.PingsReceived)
	}
	if dark.LossRate != 1.0 {
		t.Errorf("expected a loss rate of 1.0 for an unreachable target, got %v", dark.LossRate)
	}
	if dark.MedianLatency != 0 {
		t.Errorf("expected no latency for an unreachable target, got %v", dark.MedianLatency)
	}
}

func TestProberCloseIsIdempotent(t *testing.T) {
	p := probe.NewProber()
	if err := p.Close(); err != nil {
		t.Errorf("first Close returned an error: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Errorf("second Close returned an error: %v", err)
	}

	// Probing a closed Prober must fail rather than panic.
	if !icmpAvailable(t) {
		return
	}
	if _, err := p.PingTarget(context.Background(), config.Target{ID: "x", Address: "127.0.0.1"}, 1, time.Second); err == nil {
		t.Error("expected an error when probing a closed Prober")
	}
}

func TestEngineOrchestration(t *testing.T) {
	if !icmpAvailable(t) {
		t.Skip("no ICMP socket available (needs CAP_NET_RAW or ping_group_range)")
	}

	targets := []config.Target{
		{
			ID:      "localhost",
			Name:    "Loopback IPv4",
			Address: "127.0.0.1",
		},
		{
			ID:      "invalid-target",
			Name:    "Unreachable IP",
			Address: "192.0.2.254", // TEST-NET-1 (RFC 5737): never answers
		},
	}

	cfg := probe.EngineConfig{
		Interval:    500 * time.Millisecond,
		PingCount:   2,
		Timeout:     200 * time.Millisecond,
		WorkerCount: 2,
	}

	engine := probe.NewEngine(cfg, targets)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var mu sync.Mutex
	results := make([]probe.ProbeResult, 0)
	doneCh := make(chan struct{})

	go func() {
		for res := range engine.Results() {
			mu.Lock()
			results = append(results, res)
			mu.Unlock()
		}
		close(doneCh)
	}()

	err := engine.Start(ctx)
	if err != nil && err != context.DeadlineExceeded && err != context.Canceled {
		t.Fatalf("unexpected engine start error: %v", err)
	}

	<-doneCh

	mu.Lock()
	defer mu.Unlock()

	if len(results) == 0 {
		t.Fatalf("expected at least one probe result, got 0")
	}

	var sawLocalhost, sawUnreachable bool
	for _, res := range results {
		switch res.TargetID {
		case "localhost":
			sawLocalhost = true
			if res.PingsSent != 2 {
				t.Errorf("expected PingsSent 2, got %d", res.PingsSent)
			}
			// The loopback interface always answers, so a zero here would mean
			// replies were being misattributed or dropped.
			if res.PingsReceived == 0 {
				t.Errorf("expected the loopback target to answer at least once")
			}
		case "invalid-target":
			sawUnreachable = true
			if res.PingsReceived != 0 {
				t.Errorf("an unreachable target must not receive replies, got %d", res.PingsReceived)
			}
		}
	}

	if !sawLocalhost {
		t.Errorf("expected probe results for target 'localhost'")
	}
	if !sawUnreachable {
		t.Errorf("expected probe results for target 'invalid-target'")
	}
}
