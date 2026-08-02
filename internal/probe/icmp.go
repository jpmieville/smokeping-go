package probe

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sort"
	"sync"
	"time"

	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"

	"smokeping-go/internal/config"
)

// DefaultPingInterval is the default delay between pings in a burst.
const DefaultPingInterval = 100 * time.Millisecond

// ProbeResult contains the statistical results of a ping burst for a target.
type ProbeResult struct {
	TargetID      string          `json:"target_id"`
	Timestamp     time.Time       `json:"timestamp"`
	PingsSent     int             `json:"pings_sent"`
	PingsReceived int             `json:"pings_received"`
	LossRate      float64         `json:"loss_rate"`
	Latencies     []time.Duration `json:"latencies"`
	MedianLatency time.Duration   `json:"median_latency"`
}

// CalculateMedian returns the median value of a sorted slice of time.Duration.
// If the slice is empty, it returns 0.
func CalculateMedian(latencies []time.Duration) time.Duration {
	n := len(latencies)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return latencies[n/2]
	}
	return (latencies[n/2-1] + latencies[n/2]) / 2
}

// PingTarget sends a burst of ICMP Echo Requests to the specified target.
// It supports both IPv4 (ip4:icmp) and IPv6 (ip6:ipv6-icmp) with fallback to unprivileged sockets.
func PingTarget(target config.Target, count int, timeout time.Duration) (*ProbeResult, error) {
	if count <= 0 {
		return nil, errors.New("ping count must be greater than 0")
	}

	ip := net.ParseIP(target.Address)
	if ip == nil {
		addrs, err := net.LookupIP(target.Address)
		if err != nil || len(addrs) == 0 {
			return nil, fmt.Errorf("failed to resolve target address %q: %w", target.Address, err)
		}
		ip = addrs[0]
	}

	isIPv6 := ip.To4() == nil

	var (
		netProto   string
		udpProto   string
		listenAddr string
		echoType   icmp.Type
		replyType  icmp.Type
		protoNum   int
	)

	if isIPv6 {
		netProto = "ip6:ipv6-icmp"
		udpProto = "udp6"
		listenAddr = "::"
		echoType = ipv6.ICMPTypeEchoRequest
		replyType = ipv6.ICMPTypeEchoReply
		protoNum = 58 // ProtocolIPv6ICMP
	} else {
		netProto = "ip4:icmp"
		udpProto = "udp4"
		listenAddr = "0.0.0.0"
		echoType = ipv4.ICMPTypeEcho
		replyType = ipv4.ICMPTypeEchoReply
		protoNum = 1 // ProtocolICMP
	}

	conn, err := icmp.ListenPacket(netProto, listenAddr)
	isUDP := false
	if err != nil {
		// Fallback to unprivileged UDP ICMP socket if raw socket creation fails (e.g. non-root)
		conn, err = icmp.ListenPacket(udpProto, listenAddr)
		if err != nil {
			return nil, fmt.Errorf("failed to listen on ICMP socket (%s / %s): %w", netProto, udpProto, err)
		}
		isUDP = true
	}
	defer conn.Close()

	var dstAddr net.Addr
	if isUDP {
		dstAddr = &net.UDPAddr{IP: ip}
	} else {
		dstAddr = &net.IPAddr{IP: ip}
	}

	id := os.Getpid() & 0xffff
	latencies := make([]time.Duration, 0, count)
	pingsReceived := 0
	startTime := time.Now().UTC()

	for seq := 1; seq <= count; seq++ {
		if seq > 1 {
			time.Sleep(DefaultPingInterval)
		}

		payload := []byte(fmt.Sprintf("smokeping-go-%d-%d", id, seq))
		msg := icmp.Message{
			Type: echoType,
			Code: 0,
			Body: &icmp.Echo{
				ID:   id,
				Seq:  seq,
				Data: payload,
			},
		}

		msgBytes, err := msg.Marshal(nil)
		if err != nil {
			continue
		}

		sendTime := time.Now()
		_ = conn.SetWriteDeadline(sendTime.Add(timeout))
		_, err = conn.WriteTo(msgBytes, dstAddr)
		if err != nil {
			continue
		}

		_ = conn.SetReadDeadline(sendTime.Add(timeout))
		replyBuf := make([]byte, 1500)

		for {
			n, _, err := conn.ReadFrom(replyBuf)
			if err != nil {
				// Reading timed out or failed; packet considered lost
				break
			}
			rtt := time.Since(sendTime)

			rm, err := icmp.ParseMessage(protoNum, replyBuf[:n])
			if err != nil {
				continue
			}

			if rm.Type != replyType {
				continue
			}

			echoReply, ok := rm.Body.(*icmp.Echo)
			if !ok {
				continue
			}

			// Validate ID for raw sockets (kernel handles ID for unprivileged UDP ICMP sockets)
			if !isUDP && echoReply.ID != id {
				continue
			}

			if echoReply.Seq == seq {
				latencies = append(latencies, rtt)
				pingsReceived++
				break
			}
		}
	}

	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})

	median := CalculateMedian(latencies)
	lossRate := 0.0
	if count > 0 {
		lossRate = float64(count-pingsReceived) / float64(count)
	}

	return &ProbeResult{
		TargetID:      target.ID,
		Timestamp:     startTime,
		PingsSent:     count,
		PingsReceived: pingsReceived,
		LossRate:      lossRate,
		Latencies:     latencies,
		MedianLatency: median,
	}, nil
}

// EngineConfig holds operational parameters for the orchestration engine.
type EngineConfig struct {
	Interval   time.Duration
	PingCount  int
	Timeout    time.Duration
	WorkerCount int
}

// Engine orchestrates parallel ping probes across multiple targets periodically.
type Engine struct {
	cfg       EngineConfig
	targets   []config.Target
	resultsCh chan ProbeResult
}

// NewEngine initializes a new orchestration Engine with worker pool parameters.
func NewEngine(cfg EngineConfig, targets []config.Target) *Engine {
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = 10
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 2 * time.Second
	}
	if cfg.PingCount <= 0 {
		cfg.PingCount = 20
	}

	bufferSize := len(targets) * 2
	if bufferSize < 10 {
		bufferSize = 10
	}

	return &Engine{
		cfg:       cfg,
		targets:   targets,
		resultsCh: make(chan ProbeResult, bufferSize),
	}
}

// Results returns a read-only channel through which probe results are published.
func (e *Engine) Results() <-chan ProbeResult {
	return e.resultsCh
}

// Start runs the periodic target probing loop until context cancellation.
func (e *Engine) Start(ctx context.Context) error {
	defer close(e.resultsCh)

	if len(e.targets) == 0 {
		return errors.New("no targets configured for probing engine")
	}

	// Trigger initial sweep immediately
	e.executeSweep(ctx)

	ticker := time.NewTicker(e.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			e.executeSweep(ctx)
		}
	}
}

// executeSweep dispatches ping tasks across a worker pool for all configured targets.
func (e *Engine) executeSweep(ctx context.Context) {
	targetChan := make(chan config.Target, len(e.targets))
	for _, t := range e.targets {
		targetChan <- t
	}
	close(targetChan)

	numWorkers := e.cfg.WorkerCount
	if numWorkers > len(e.targets) {
		numWorkers = len(e.targets)
	}

	var wg sync.WaitGroup

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for target := range targetChan {
				select {
				case <-ctx.Done():
					return
				default:
				}

				res, err := PingTarget(target, e.cfg.PingCount, e.cfg.Timeout)
				if err != nil {
					res = &ProbeResult{
						TargetID:      target.ID,
						Timestamp:     time.Now().UTC(),
						PingsSent:     e.cfg.PingCount,
						PingsReceived: 0,
						LossRate:      1.0,
						Latencies:     []time.Duration{},
						MedianLatency: 0,
					}
				}

				select {
				case <-ctx.Done():
					return
				case e.resultsCh <- *res:
				}
			}
		}()
	}

	wg.Wait()
}
