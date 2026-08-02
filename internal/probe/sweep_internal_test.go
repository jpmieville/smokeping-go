package probe

// Tests for the sweep deadline derivation. These are pure computation and need
// no sockets or privileges.

import (
	"context"
	"testing"
	"time"

	"smokeping-go/internal/config"
)

func TestSweepDeadlineHonoursExplicitValue(t *testing.T) {
	cfg := EngineConfig{
		Interval:      time.Minute,
		PingCount:     20,
		Timeout:       2 * time.Second,
		WorkerCount:   10,
		SweepDeadline: 17 * time.Second,
	}

	if got := cfg.sweepDeadline(4); got != 17*time.Second {
		t.Errorf("expected the explicit deadline of 17s, got %v", got)
	}
}

func TestSweepDeadlineNeverCutsShortOfInterval(t *testing.T) {
	// One burst takes 19*100ms + 2s = 3.9s, comfortably under the interval, so
	// the deadline must be raised to the interval rather than firing early.
	cfg := EngineConfig{
		Interval:     time.Minute,
		PingCount:    20,
		Timeout:      2 * time.Second,
		WorkerCount:  10,
		PingInterval: 100 * time.Millisecond,
	}

	got := cfg.sweepDeadline(4)
	if got < cfg.Interval {
		t.Errorf("deadline %v would cut a sweep short before the next one is due (%v)", got, cfg.Interval)
	}
}

func TestSweepDeadlineScalesWithWorkerBatches(t *testing.T) {
	// 100 targets across 10 workers means each worker handles 10 bursts in
	// series, so the deadline must accommodate ten burst durations.
	cfg := EngineConfig{
		PingCount:    20,
		Timeout:      2 * time.Second,
		WorkerCount:  10,
		PingInterval: 100 * time.Millisecond,
	}

	burst := cfg.BurstOptions().MaxBurstDuration()

	few := cfg.sweepDeadline(10)
	many := cfg.sweepDeadline(100)

	if many <= few {
		t.Errorf("expected a larger deadline for more targets: %v targets->%v, 100 targets->%v", 10, few, many)
	}
	if many < 10*burst {
		t.Errorf("deadline %v is too small for 10 sequential bursts of %v", many, burst)
	}
}

func TestSweepDeadlineHandlesDegenerateConfig(t *testing.T) {
	// No interval, no workers and no targets must still yield a usable,
	// positive deadline rather than zero (which would cancel immediately).
	cfg := EngineConfig{PingCount: 1}

	if got := cfg.sweepDeadline(0); got <= 0 {
		t.Errorf("expected a positive deadline, got %v", got)
	}
}

// TestAbandonedBurstLeavesNoPendingEntries guards the cleanup path. A burst cut
// short by context cancellation has already registered several requests on the
// shared socket, which outlives the burst; leaving them behind would leak map
// entries and consume sequence numbers on every shutdown.
func TestAbandonedBurstLeavesNoPendingEntries(t *testing.T) {
	p := NewProber()
	defer p.Close()

	// Skip when no ICMP socket can be opened, since the burst has to reach the
	// point of actually registering and sending requests.
	sock, err := p.socketFor(false)
	if err != nil {
		t.Skipf("no IPv4 ICMP socket available: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	// TEST-NET-1 never answers, so every request stays outstanding until the
	// burst is abandoned.
	target := config.Target{ID: "dark", Address: "192.0.2.254"}
	opts := BurstOptions{Count: 20, Timeout: 10 * time.Second, PingInterval: 20 * time.Millisecond}

	go func() {
		time.Sleep(120 * time.Millisecond)
		cancel()
	}()

	if _, err := p.PingTarget(ctx, target, opts); err == nil {
		t.Fatal("expected the cancelled burst to return an error")
	}

	sock.mu.Lock()
	remaining := len(sock.pending)
	sock.mu.Unlock()

	if remaining != 0 {
		t.Errorf("an abandoned burst leaked %d pending entries", remaining)
	}
}

// TestCompletedBurstLeavesNoPendingEntries checks the same invariant for a burst
// that runs to completion with every request timing out.
func TestCompletedBurstLeavesNoPendingEntries(t *testing.T) {
	p := NewProber()
	defer p.Close()

	sock, err := p.socketFor(false)
	if err != nil {
		t.Skipf("no IPv4 ICMP socket available: %v", err)
	}

	target := config.Target{ID: "dark", Address: "192.0.2.254"}
	opts := BurstOptions{Count: 3, Timeout: 200 * time.Millisecond, PingInterval: 10 * time.Millisecond}

	res, err := p.PingTarget(context.Background(), target, opts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.PingsReceived != 0 {
		t.Errorf("expected no replies from an unreachable target, got %d", res.PingsReceived)
	}

	sock.mu.Lock()
	remaining := len(sock.pending)
	sock.mu.Unlock()

	if remaining != 0 {
		t.Errorf("a completed burst leaked %d pending entries", remaining)
	}
}

func TestBurstOptionsDefaults(t *testing.T) {
	opts := BurstOptions{Count: 5}.withDefaults()

	if opts.Timeout != 2*time.Second {
		t.Errorf("expected a default timeout of 2s, got %v", opts.Timeout)
	}
	if opts.PingInterval != DefaultPingInterval {
		t.Errorf("expected a default ping interval of %v, got %v", DefaultPingInterval, opts.PingInterval)
	}
	if opts.Count != 5 {
		t.Errorf("withDefaults must not alter Count, got %d", opts.Count)
	}
}
