package probe

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"net"
	"slices"
	"sync"
	"time"

	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"

	"smokeping-go/internal/config"
)

// DefaultPingInterval is the default delay between pings in a burst.
const DefaultPingInterval = 100 * time.Millisecond

const (
	// protocolICMP and protocolIPv6ICMP are the IANA protocol numbers used when
	// parsing received messages. They mirror golang.org/x/net/internal/iana,
	// which cannot be imported directly because it is an internal package.
	protocolICMP     = 1
	protocolIPv6ICMP = 58

	// tokenLen is the size of the random per-packet token embedded at the start
	// of every echo payload. RFC 792 requires an echo reply to return the data
	// field verbatim, so the token lets us prove a reply belongs to the exact
	// request we sent rather than merely sharing an ID and sequence number.
	tokenLen = 8

	// payloadSize matches the conventional ping/fping data length of 56 bytes
	// (yielding the familiar 64-byte ICMP message), so latencies measured here
	// are comparable with the system tools and with upstream SmokePing.
	payloadSize = 56

	// readBufferSize bounds a single received ICMP message.
	readBufferSize = 1500

	// socketRetryInterval throttles how often a failed socket open is retried.
	// Caching a failure forever would permanently wedge the daemon after a
	// single transient error, while retrying on every ping would flood the log.
	socketRetryInterval = 5 * time.Minute

	// sweepWarnFraction is the share of the probe interval a sweep may occupy
	// before it is reported as running late. A sweep that approaches the interval
	// is about to start dropping samples, so it is worth warning before it does.
	sweepWarnFraction = 0.8
)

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

// reply carries the arrival time of a matched echo reply back to the goroutine
// waiting on it. Only the receive timestamp is shared: the send timestamp stays
// with the sending goroutine (in pendingPing), which keeps it out of memory the
// reader touches and yields a more accurate round-trip time.
type reply struct {
	recvAt time.Time
}

// inflight tracks a single outstanding echo request.
//
// Every field is populated before the struct is published into socket.pending
// under socket.mu and is never mutated afterwards. That discipline is what
// makes it safe for the reader goroutine to read dstIP and token after a
// mutex-protected map lookup.
type inflight struct {
	dstIP net.IP
	token [tokenLen]byte
	// ch is buffered so the reader never blocks delivering a reply to a waiter
	// that has already timed out and stopped listening.
	ch chan reply
}

// dispatchResult explains why a received packet was or was not matched to an
// outstanding request. It exists primarily so tests can assert on the precise
// reason a packet was rejected.
type dispatchResult int

const (
	dispatchMatched dispatchResult = iota
	dispatchBadParse
	dispatchWrongType
	dispatchWrongID
	dispatchUnknownSeq
	dispatchSrcMismatch
	dispatchTokenMismatch
	dispatchBadPeer
)

func (d dispatchResult) String() string {
	switch d {
	case dispatchMatched:
		return "matched"
	case dispatchBadParse:
		return "bad-parse"
	case dispatchWrongType:
		return "wrong-type"
	case dispatchWrongID:
		return "wrong-id"
	case dispatchUnknownSeq:
		return "unknown-seq"
	case dispatchSrcMismatch:
		return "source-mismatch"
	case dispatchTokenMismatch:
		return "token-mismatch"
	case dispatchBadPeer:
		return "bad-peer"
	default:
		return "unknown"
	}
}

// socket owns one ICMP socket for a single address family, shared by every
// target of that family, plus the reader goroutine that demultiplexes replies.
//
// A raw socket receives a copy of *all* ICMP traffic reaching the host, so
// replies must be matched carefully: on a raw socket by echo ID, sequence
// number, source address and payload token; on an unprivileged socket the
// kernel already demultiplexes by socket, but the sequence number, source
// address and token still disambiguate between our own concurrent targets.
type socket struct {
	conn *icmp.PacketConn
	// isUDP reports whether this is an unprivileged datagram ICMP socket. The
	// Linux kernel rewrites the echo ID on such sockets to the socket's port
	// number, so echoID must NOT be used to filter replies when isUDP is set:
	// doing so would reject every reply and report 100% packet loss.
	isUDP     bool
	echoID    int
	protoNum  int
	echoType  icmp.Type
	replyType icmp.Type

	mu sync.Mutex
	// seq is a single counter shared by every target on this socket, so no two
	// outstanding requests ever carry the same sequence number. This is what
	// structurally prevents one target's reply from being attributed to
	// another, which happened when each burst restarted numbering at 1.
	seq     uint16
	pending map[uint16]*inflight

	closeOnce sync.Once
	done      chan struct{}
	readerWG  sync.WaitGroup
}

// register allocates a globally unique sequence number and records an
// outstanding request for it. The caller must invoke forget when it stops
// waiting for the reply.
func (s *socket) register(dstIP net.IP, token [tokenLen]byte) (uint16, *inflight) {
	entry := &inflight{
		dstIP: dstIP,
		token: token,
		ch:    make(chan reply, 1),
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Skip over any sequence number still awaiting a reply, so a new request can
	// never displace a live one. Probing at most len(pending)+1 candidates is
	// enough to find a free slot whenever one exists, and it guarantees
	// termination. The counter only wraps after 65536 requests, so in practice
	// this exits on the first iteration.
	for i := 0; i <= len(s.pending); i++ {
		s.seq++
		if _, live := s.pending[s.seq]; !live {
			break
		}
	}

	seq := s.seq
	s.pending[seq] = entry

	return seq, entry
}

// forget removes an outstanding request, typically after a timeout. The entry is
// matched by identity so that a late abandonment cannot delete a newer request
// that has since been allocated the same sequence number.
func (s *socket) forget(seq uint16, entry *inflight) {
	s.mu.Lock()
	if s.pending[seq] == entry {
		delete(s.pending, seq)
	}
	s.mu.Unlock()
}

// handlePacket validates a received ICMP message and, if it matches an
// outstanding request, delivers the receive timestamp to the waiting goroutine.
//
// It deliberately touches no socket I/O so it can be exercised in tests without
// any socket privileges. A packet that fails validation must never remove a
// pending entry: rejecting a foreign or stale datagram has to leave the
// legitimate request still waiting for its own reply.
func (s *socket) handlePacket(peer net.Addr, b []byte, recvAt time.Time) dispatchResult {
	peerIP, ok := addrIP(peer)
	if !ok {
		return dispatchBadPeer
	}

	msg, err := icmp.ParseMessage(s.protoNum, b)
	if err != nil {
		return dispatchBadParse
	}

	if msg.Type != s.replyType {
		return dispatchWrongType
	}

	echo, ok := msg.Body.(*icmp.Echo)
	if !ok {
		return dispatchWrongType
	}

	// The kernel rewrites the ID on unprivileged sockets, so it is only a
	// meaningful filter on raw sockets.
	if !s.isUDP && echo.ID != s.echoID {
		return dispatchWrongID
	}

	seq := uint16(echo.Seq)

	s.mu.Lock()
	entry, found := s.pending[seq]
	if !found {
		s.mu.Unlock()
		return dispatchUnknownSeq
	}

	// net.IP.Equal treats a 4-byte IPv4 address and its 16-byte IPv4-in-IPv6
	// form as equal, which matters because the peer address is commonly 4-byte
	// while a parsed target address is 16-byte.
	if !entry.dstIP.Equal(peerIP) {
		s.mu.Unlock()
		return dispatchSrcMismatch
	}

	if !bytes.HasPrefix(echo.Data, entry.token[:]) {
		s.mu.Unlock()
		return dispatchTokenMismatch
	}

	delete(s.pending, seq)
	s.mu.Unlock()

	// Non-blocking by construction: ch is buffered and each entry is delivered
	// at most once because it was just removed from the pending map.
	entry.ch <- reply{recvAt: recvAt}

	return dispatchMatched
}

// readLoop demultiplexes inbound ICMP messages until the socket is closed.
func (s *socket) readLoop() {
	defer s.readerWG.Done()

	buf := make([]byte, readBufferSize)
	consecutiveErrors := 0

	for {
		n, peer, err := s.conn.ReadFrom(buf)
		if err != nil {
			select {
			case <-s.done:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}

			// Back off briefly so a persistently failing read cannot spin at
			// 100% CPU.
			consecutiveErrors++
			if consecutiveErrors <= 3 {
				log.Printf("[Probe] ICMP read error: %v", err)
			}
			select {
			case <-s.done:
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}

		consecutiveErrors = 0
		s.handlePacket(peer, buf[:n], time.Now())
	}
}

// close wakes every waiter, shuts the socket down and waits for the reader
// goroutine to exit. It is safe to call more than once.
func (s *socket) close() error {
	var err error
	s.closeOnce.Do(func() {
		// Wake waiters first so none of them block for a full timeout, then
		// close the connection to unblock the reader.
		close(s.done)
		err = s.conn.Close()
		s.readerWG.Wait()
	})
	return err
}

// addrIP extracts the IP address from the peer address returned by ReadFrom.
// Raw sockets yield a *net.IPAddr and unprivileged datagram sockets a
// *net.UDPAddr.
func addrIP(addr net.Addr) (net.IP, bool) {
	switch a := addr.(type) {
	case *net.UDPAddr:
		if a == nil || a.IP == nil {
			return nil, false
		}
		return a.IP, true
	case *net.IPAddr:
		if a == nil || a.IP == nil {
			return nil, false
		}
		return a.IP, true
	default:
		return nil, false
	}
}

// Prober sends ICMP echo bursts. It holds at most one socket per address
// family, shared by all targets, and is safe for concurrent use.
//
// Sharing a socket (rather than opening one per burst as an earlier
// implementation did) is what makes correct reply demultiplexing possible: a
// single sequence counter guarantees outstanding requests are distinguishable,
// and a single reader goroutine can validate each reply against the request it
// claims to answer.
type Prober struct {
	mu      sync.Mutex
	sockets map[bool]*socket // keyed by isIPv6
	lastErr map[bool]error
	lastTry map[bool]time.Time
	closed  bool
}

// NewProber returns a Prober with no sockets open; sockets are created lazily
// on first use for each address family.
func NewProber() *Prober {
	return &Prober{
		sockets: make(map[bool]*socket),
		lastErr: make(map[bool]error),
		lastTry: make(map[bool]time.Time),
	}
}

// Close releases every socket held by the Prober.
func (p *Prober) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	socks := make([]*socket, 0, len(p.sockets))
	for _, s := range p.sockets {
		socks = append(socks, s)
	}
	p.sockets = make(map[bool]*socket)
	p.mu.Unlock()

	var firstErr error
	for _, s := range socks {
		if err := s.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// socketFor returns the shared socket for the given address family, opening it
// on first use. A failed open is remembered for socketRetryInterval so that a
// permanent condition (such as a missing CAP_NET_RAW capability) does not flood
// the log, while a transient one still recovers.
func (p *Prober) socketFor(isIPv6 bool) (*socket, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, errors.New("prober is closed")
	}

	if s, ok := p.sockets[isIPv6]; ok {
		return s, nil
	}

	if err, ok := p.lastErr[isIPv6]; ok && time.Since(p.lastTry[isIPv6]) < socketRetryInterval {
		return nil, err
	}

	s, err := openSocket(isIPv6)
	if err != nil {
		p.lastErr[isIPv6] = err
		p.lastTry[isIPv6] = time.Now()
		return nil, err
	}

	delete(p.lastErr, isIPv6)
	delete(p.lastTry, isIPv6)
	p.sockets[isIPv6] = s

	return s, nil
}

// openSocket creates an ICMP socket for one address family, preferring a raw
// socket and falling back to an unprivileged datagram socket.
func openSocket(isIPv6 bool) (*socket, error) {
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
		protoNum = protocolIPv6ICMP
	} else {
		netProto = "ip4:icmp"
		udpProto = "udp4"
		listenAddr = "0.0.0.0"
		echoType = ipv4.ICMPTypeEcho
		replyType = ipv4.ICMPTypeEchoReply
		protoNum = protocolICMP
	}

	isUDP := false
	conn, err := icmp.ListenPacket(netProto, listenAddr)
	if err != nil {
		// Fall back to an unprivileged datagram ICMP socket, available on Linux
		// when net.ipv4.ping_group_range covers the process's group.
		rawErr := err
		conn, err = icmp.ListenPacket(udpProto, listenAddr)
		if err != nil {
			return nil, fmt.Errorf("failed to listen on ICMP socket (%s: %v; %s: %w)",
				netProto, rawErr, udpProto, err)
		}
		isUDP = true
	}

	echoID, err := randomID()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	s := &socket{
		conn:      conn,
		isUDP:     isUDP,
		echoID:    echoID,
		protoNum:  protoNum,
		echoType:  echoType,
		replyType: replyType,
		pending:   make(map[uint16]*inflight),
		done:      make(chan struct{}),
	}

	s.readerWG.Add(1)
	go s.readLoop()

	return s, nil
}

// randomID returns a random 16-bit ICMP echo identifier. A random value is used
// rather than the process ID so that concurrent probers cannot collide.
func randomID() (int, error) {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, fmt.Errorf("failed to generate ICMP echo id: %w", err)
	}
	return int(binary.BigEndian.Uint16(b[:])), nil
}

// resolveTarget resolves a target address to a single IP address.
func resolveTarget(ctx context.Context, address string) (net.IP, error) {
	if ip := net.ParseIP(address); ip != nil {
		return ip, nil
	}

	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, address)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve target address %q: %w", address, err)
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("no addresses found for target %q", address)
	}

	return addrs[0].IP, nil
}

// BurstOptions configures a single ping burst.
type BurstOptions struct {
	// Count is the number of echo requests to send.
	Count int
	// Timeout bounds how long to wait for each individual reply, measured from
	// that request's own send time rather than from the start of the burst.
	Timeout time.Duration
	// PingInterval is the delay between successive sends within the burst.
	// Spacing the requests avoids measuring the queueing behaviour of a packet
	// train instead of the steady-state latency.
	PingInterval time.Duration
}

func (o BurstOptions) withDefaults() BurstOptions {
	if o.Timeout <= 0 {
		o.Timeout = 2 * time.Second
	}
	if o.PingInterval <= 0 {
		o.PingInterval = DefaultPingInterval
	}
	return o
}

// MaxBurstDuration reports the longest a burst can take: the time spent sending
// plus the final request's timeout.
//
// Because requests are pipelined rather than sent one at a time and waited on
// individually, this grows with Count*PingInterval instead of Count*Timeout. For
// the default 20 pings at 100ms with a 2s timeout that is about 3.9s, where a
// send-then-wait loop against a target that never answers would take 42s.
func (o BurstOptions) MaxBurstDuration() time.Duration {
	o = o.withDefaults()
	if o.Count <= 1 {
		return o.Timeout
	}
	return time.Duration(o.Count-1)*o.PingInterval + o.Timeout
}

// pendingPing is a request that has been sent and is awaiting its reply.
type pendingPing struct {
	seq    uint16
	entry  *inflight
	sendAt time.Time
}

// PingTarget sends a burst of echo requests to target and returns the aggregated
// latency and loss statistics.
//
// The burst is pipelined: every request is sent up front, spaced by
// PingInterval, and replies are collected afterwards. No send ever waits on a
// reply, so a lost or slow packet delays neither the rest of the burst nor the
// sweep it belongs to.
//
// Every reply is validated against the request it claims to answer by sequence
// number, source address and a random payload token (plus echo ID on raw
// sockets), so a reply from one target can never be recorded against another.
func (p *Prober) PingTarget(ctx context.Context, target config.Target, opts BurstOptions) (*ProbeResult, error) {
	if opts.Count <= 0 {
		return nil, errors.New("ping count must be greater than 0")
	}
	opts = opts.withDefaults()

	ip, err := resolveTarget(ctx, target.Address)
	if err != nil {
		return nil, err
	}

	sock, err := p.socketFor(ip.To4() == nil)
	if err != nil {
		return nil, err
	}

	dstAddr := sock.destination(ip)
	startTime := time.Now().UTC()

	// Phase 1: send the whole burst. Because sends are not interleaved with
	// waits, the spacing between requests stays uniform even when replies are
	// slow, which makes the samples more comparable than a send-then-wait loop.
	sent := make([]*pendingPing, 0, opts.Count)

	// Abandoning a burst early (on shutdown, say) must not leave registrations
	// behind on the shared socket, which outlives this call. forget matches by
	// identity, so releasing entries that were already matched or released is
	// harmless.
	defer func() {
		for _, pp := range sent {
			sock.forget(pp.seq, pp.entry)
		}
	}()

	for i := 0; i < opts.Count; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(opts.PingInterval):
			}
		}

		pp, err := sock.sendEcho(dstAddr, ip)
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				// A local failure to send counts as a lost packet, but unlike an
				// unanswered request it points at a problem on this host rather
				// than on the network, so it is worth surfacing. A closed socket
				// just means the Prober is shutting down.
				log.Printf("[Probe] Target %s: %v", target.ID, err)
			}
			continue
		}
		sent = append(sent, pp)
	}

	// Phase 2: collect the replies. Every request carries the same timeout and
	// they were sent in order, so their deadlines are already ascending and can
	// be awaited one after another without ever overshooting one of them. The
	// burst therefore completes within MaxBurstDuration.
	latencies := make([]time.Duration, 0, len(sent))
	for _, pp := range sent {
		rtt, err := sock.awaitReply(ctx, pp, pp.sendAt.Add(opts.Timeout))
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// An unanswered request (errPingTimeout) simply counts as lost.
			continue
		}
		latencies = append(latencies, rtt)
	}

	slices.Sort(latencies)

	return &ProbeResult{
		TargetID:      target.ID,
		Timestamp:     startTime,
		PingsSent:     opts.Count,
		PingsReceived: len(latencies),
		LossRate:      float64(opts.Count-len(latencies)) / float64(opts.Count),
		Latencies:     latencies,
		MedianLatency: CalculateMedian(latencies),
	}, nil
}

// destination builds the address to send to, which differs between raw and
// unprivileged datagram sockets.
func (s *socket) destination(ip net.IP) net.Addr {
	if s.isUDP {
		return &net.UDPAddr{IP: ip}
	}
	return &net.IPAddr{IP: ip}
}

// errPingTimeout indicates no matching reply arrived within the timeout.
var errPingTimeout = errors.New("ping timed out")

// sendEcho registers and transmits a single echo request without waiting for the
// reply. The returned pendingPing is passed to awaitReply once the whole burst
// has been sent.
func (s *socket) sendEcho(dst net.Addr, dstIP net.IP) (*pendingPing, error) {
	var token [tokenLen]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, fmt.Errorf("failed to generate ping token: %w", err)
	}

	payload := make([]byte, payloadSize)
	copy(payload, token[:])

	seq, entry := s.register(dstIP, token)

	msg := icmp.Message{
		Type: s.echoType,
		Code: 0,
		Body: &icmp.Echo{
			ID:   s.echoID,
			Seq:  int(seq),
			Data: payload,
		},
	}

	// A nil pseudo-header leaves the ICMPv6 checksum to the kernel, which is
	// correct for both raw and unprivileged sockets on Linux.
	msgBytes, err := msg.Marshal(nil)
	if err != nil {
		s.forget(seq, entry)
		return nil, fmt.Errorf("failed to marshal echo request: %w", err)
	}

	// sendAt stays out of the shared inflight entry: the reader reports only the
	// receive time, so the send time is never accessed by another goroutine.
	sendAt := time.Now()
	if _, err := s.conn.WriteTo(msgBytes, dst); err != nil {
		s.forget(seq, entry)
		return nil, fmt.Errorf("failed to send echo request: %w", err)
	}

	return &pendingPing{seq: seq, entry: entry, sendAt: sendAt}, nil
}

// awaitReply waits for the reply to an already-sent request until deadline.
//
// Because deadlines across a burst are strictly ascending (equal timeouts
// applied to sends made in order), awaiting requests one after another never
// overshoots a later request's deadline, and the reader parks each reply in its
// own buffered channel, so nothing is lost while an earlier request is awaited.
func (s *socket) awaitReply(ctx context.Context, pp *pendingPing, deadline time.Time) (time.Duration, error) {
	// With a pipelined burst this reply may already have arrived while an earlier
	// request was being awaited. Take it before entering the select below, where
	// an already-cancelled context would otherwise be chosen at random in
	// preference to a reply that did arrive in time.
	select {
	case r := <-pp.entry.ch:
		return r.recvAt.Sub(pp.sendAt), nil
	default:
	}

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()

	select {
	case r := <-pp.entry.ch:
		return r.recvAt.Sub(pp.sendAt), nil
	case <-timer.C:
		s.forget(pp.seq, pp.entry)
		return 0, errPingTimeout
	case <-ctx.Done():
		s.forget(pp.seq, pp.entry)
		return 0, ctx.Err()
	case <-s.done:
		s.forget(pp.seq, pp.entry)
		return 0, net.ErrClosed
	}
}

// EngineConfig holds operational parameters for the orchestration engine.
type EngineConfig struct {
	Interval    time.Duration
	PingCount   int
	Timeout     time.Duration
	WorkerCount int
	// PingInterval is the spacing between echo requests within a burst. It
	// defaults to DefaultPingInterval.
	PingInterval time.Duration
	// SweepDeadline bounds a single sweep. Workers are cancelled once it
	// elapses, so a pathological target cannot stall the probe loop
	// indefinitely. When zero a deadline is derived from the burst duration and
	// the probe interval.
	SweepDeadline time.Duration
}

// BurstOptions returns the per-burst settings implied by this configuration.
func (c EngineConfig) BurstOptions() BurstOptions {
	return BurstOptions{
		Count:        c.PingCount,
		Timeout:      c.Timeout,
		PingInterval: c.PingInterval,
	}
}

// sweepDeadline returns the bound to apply to a single sweep over targetCount
// targets.
//
// A sweep needs at least one full burst to complete, plus a little slack for
// scheduling and DNS. The probe interval is not itself a safe bound: with fewer
// workers than targets a sweep legitimately takes several burst durations, so
// cutting it off at the interval would truncate valid work.
func (c EngineConfig) sweepDeadline(targetCount int) time.Duration {
	if c.SweepDeadline > 0 {
		return c.SweepDeadline
	}

	burst := c.BurstOptions().MaxBurstDuration()

	// Allow every batch of targets a worker has to work through to complete.
	batches := 1
	if c.WorkerCount > 0 && targetCount > 0 {
		batches = (targetCount + c.WorkerCount - 1) / c.WorkerCount
	}
	if batches < 1 {
		batches = 1
	}

	deadline := time.Duration(batches)*burst + burst/2
	if c.Interval > 0 && deadline < c.Interval {
		// Never cut a sweep short before the next one is due.
		deadline = c.Interval
	}
	return deadline
}

// Engine orchestrates parallel ping probes across multiple targets periodically.
type Engine struct {
	cfg       EngineConfig
	targets   []config.Target
	prober    *Prober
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
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = DefaultPingInterval
	}

	bufferSize := len(targets) * 2
	if bufferSize < 10 {
		bufferSize = 10
	}

	return &Engine{
		cfg:       cfg,
		targets:   targets,
		prober:    NewProber(),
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
	defer e.prober.Close()

	if len(e.targets) == 0 {
		return errors.New("no targets configured for probing engine")
	}

	if burst := e.cfg.BurstOptions().MaxBurstDuration(); e.cfg.Interval > 0 && burst > e.cfg.Interval {
		// Sample spacing cannot be honoured if a single burst outlives the
		// interval, and time.Ticker drops ticks silently, so say so up front.
		log.Printf("[Probe Engine] Warning: a burst can take up to %v, which exceeds the probe interval of %v; "+
			"reduce ping_count or the ping interval, or raise the probe interval", burst, e.cfg.Interval)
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

// executeSweep dispatches ping tasks across a worker pool for all configured
// targets. It is bounded by a deadline so that no sweep can stall the probe loop
// indefinitely, and it reports when a sweep runs long enough to threaten the
// configured sample spacing.
func (e *Engine) executeSweep(parent context.Context) {
	deadline := e.cfg.sweepDeadline(len(e.targets))
	ctx, cancel := context.WithTimeout(parent, deadline)
	defer cancel()

	start := time.Now()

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

				res, err := e.prober.PingTarget(ctx, target, e.cfg.BurstOptions())
				if err != nil {
					if parent.Err() != nil {
						// Shutting down: drop the partial result silently.
						return
					}
					if errors.Is(err, context.DeadlineExceeded) {
						// Our own sweep deadline cut the burst short. That is an
						// operator or configuration problem, not a network event,
						// so drop the sample rather than recording a fabricated
						// outage. executeSweep warns about the overrun.
						log.Printf("[Probe] Target %s (%s): sweep deadline elapsed before the burst finished",
							target.ID, target.Address)
						continue
					}
					// The probe could not be performed at all (for example the
					// address failed to resolve or no socket was available).
					// Report it as fully lost, but log the cause so it is not
					// silently indistinguishable from real packet loss.
					log.Printf("[Probe Error] Target %s (%s): %v", target.ID, target.Address, err)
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
				case <-parent.Done():
					return
				case e.resultsCh <- *res:
				}
			}
		}()
	}

	wg.Wait()

	elapsed := time.Since(start)
	switch {
	case parent.Err() != nil:
		// Cancelled during shutdown; a short sweep is expected.
	case ctx.Err() != nil:
		log.Printf("[Probe Engine] Warning: sweep hit its %v deadline after %v and was cut short", deadline, elapsed)
	case e.cfg.Interval > 0 && elapsed > e.cfg.Interval:
		log.Printf("[Probe Engine] Warning: sweep took %v, longer than the probe interval of %v; "+
			"samples will be spaced unevenly because ticks are being missed", elapsed, e.cfg.Interval)
	case e.cfg.Interval > 0 && elapsed > time.Duration(float64(e.cfg.Interval)*sweepWarnFraction):
		log.Printf("[Probe Engine] Warning: sweep took %v, over %.0f%% of the probe interval of %v",
			elapsed, sweepWarnFraction*100, e.cfg.Interval)
	}
}
