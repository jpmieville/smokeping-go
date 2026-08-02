package probe

// White-box tests for the reply demultiplexer. These construct real ICMP wire
// bytes and feed them straight into socket.handlePacket, so the entire matching
// matrix is covered without opening a socket or requiring any privileges.

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

// newTestSocket builds a socket with no connection. handlePacket performs no
// socket I/O, so this is sufficient to exercise validation and dispatch.
func newTestSocket(isUDP bool) *socket {
	return &socket{
		isUDP:     isUDP,
		echoID:    0x1234,
		protoNum:  protocolICMP,
		echoType:  ipv4.ICMPTypeEcho,
		replyType: ipv4.ICMPTypeEchoReply,
		pending:   make(map[uint16]*inflight),
		done:      make(chan struct{}),
	}
}

// echoReplyBytes marshals an ICMPv4 echo reply carrying the given token.
func echoReplyBytes(t *testing.T, id int, seq uint16, token []byte) []byte {
	t.Helper()
	return icmpBytes(t, ipv4.ICMPTypeEchoReply, id, seq, token)
}

func icmpBytes(t *testing.T, typ icmp.Type, id int, seq uint16, token []byte) []byte {
	t.Helper()

	payload := make([]byte, payloadSize)
	copy(payload, token)

	msg := icmp.Message{
		Type: typ,
		Code: 0,
		Body: &icmp.Echo{ID: id, Seq: int(seq), Data: payload},
	}
	b, err := msg.Marshal(nil)
	if err != nil {
		t.Fatalf("failed to marshal ICMP message: %v", err)
	}
	return b
}

func udpPeer(ip string) net.Addr { return &net.UDPAddr{IP: net.ParseIP(ip)} }

// TestHandlePacketMatchesOwnReply is the baseline: a well-formed reply from the
// correct source carrying the correct token is accepted and delivers an RTT.
func TestHandlePacketMatchesOwnReply(t *testing.T) {
	s := newTestSocket(false)
	token := [tokenLen]byte{1, 2, 3, 4, 5, 6, 7, 8}
	seq, entry := s.register(net.ParseIP("10.0.0.1"), token)

	got := s.handlePacket(udpPeer("10.0.0.1"), echoReplyBytes(t, s.echoID, seq, token[:]), time.Now())
	if got != dispatchMatched {
		t.Fatalf("expected matched, got %v", got)
	}

	select {
	case <-entry.ch:
	default:
		t.Fatal("expected a reply to be delivered to the waiter")
	}

	if len(s.pending) != 0 {
		t.Errorf("expected pending map to be emptied, got %d entries", len(s.pending))
	}
}

// TestHandlePacketRejectsForeignSourceIP is the regression test for the
// cross-talk bug. The reply is byte-for-byte valid -- correct type, correct echo
// ID, correct sequence number and even the correct token -- but it arrives from
// a different host. The previous implementation discarded the peer address
// entirely and would have accepted this, recording one target's latency against
// another and masking an outage on the real target.
func TestHandlePacketRejectsForeignSourceIP(t *testing.T) {
	s := newTestSocket(false)
	token := [tokenLen]byte{9, 9, 9, 9, 9, 9, 9, 9}
	seq, entry := s.register(net.ParseIP("10.0.0.1"), token)

	got := s.handlePacket(udpPeer("192.168.1.1"), echoReplyBytes(t, s.echoID, seq, token[:]), time.Now())
	if got != dispatchSrcMismatch {
		t.Fatalf("expected source-mismatch for a reply from a foreign host, got %v", got)
	}

	select {
	case <-entry.ch:
		t.Fatal("a reply from a foreign host must not satisfy this request")
	default:
	}

	// The legitimate request must still be outstanding.
	if len(s.pending) != 1 {
		t.Errorf("rejecting a foreign reply must not drop the pending entry, got %d entries", len(s.pending))
	}
}

// TestHandlePacketRejectsWrongToken covers the second new check: a reply from a
// plausible source but bearing a payload we never sent.
func TestHandlePacketRejectsWrongToken(t *testing.T) {
	s := newTestSocket(false)
	token := [tokenLen]byte{1, 1, 1, 1, 1, 1, 1, 1}
	seq, _ := s.register(net.ParseIP("10.0.0.1"), token)

	other := []byte{2, 2, 2, 2, 2, 2, 2, 2}
	if got := s.handlePacket(udpPeer("10.0.0.1"), echoReplyBytes(t, s.echoID, seq, other), time.Now()); got != dispatchTokenMismatch {
		t.Fatalf("expected token-mismatch, got %v", got)
	}
	if len(s.pending) != 1 {
		t.Errorf("rejecting a bad token must not drop the pending entry")
	}
}

// TestHandlePacketEchoIDHandling pins down the asymmetry between raw and
// unprivileged sockets. On a raw socket the echo ID is a valid filter; on an
// unprivileged socket the Linux kernel rewrites the ID to the socket's port
// number, so filtering on it would reject every reply and report 100% loss.
func TestHandlePacketEchoIDHandling(t *testing.T) {
	token := [tokenLen]byte{7, 7, 7, 7, 7, 7, 7, 7}

	t.Run("raw socket rejects a foreign echo id", func(t *testing.T) {
		s := newTestSocket(false)
		seq, _ := s.register(net.ParseIP("10.0.0.1"), token)

		if got := s.handlePacket(udpPeer("10.0.0.1"), echoReplyBytes(t, s.echoID+1, seq, token[:]), time.Now()); got != dispatchWrongID {
			t.Fatalf("expected wrong-id on a raw socket, got %v", got)
		}
	})

	t.Run("unprivileged socket ignores the kernel-rewritten echo id", func(t *testing.T) {
		s := newTestSocket(true)
		seq, _ := s.register(net.ParseIP("10.0.0.1"), token)

		// 0x6b20 stands in for the port number the kernel substitutes.
		if got := s.handlePacket(udpPeer("10.0.0.1"), echoReplyBytes(t, 0x6b20, seq, token[:]), time.Now()); got != dispatchMatched {
			t.Fatalf("an unprivileged socket must accept a reply whose id the kernel rewrote, got %v", got)
		}
	})
}

// TestHandlePacketRejectsUnknownAndDuplicate ensures a sequence number we are
// not waiting on is ignored, and that a duplicated reply cannot be counted
// twice.
func TestHandlePacketRejectsUnknownAndDuplicate(t *testing.T) {
	s := newTestSocket(false)
	token := [tokenLen]byte{4, 4, 4, 4, 4, 4, 4, 4}
	seq, _ := s.register(net.ParseIP("10.0.0.1"), token)

	if got := s.handlePacket(udpPeer("10.0.0.1"), echoReplyBytes(t, s.echoID, seq+100, token[:]), time.Now()); got != dispatchUnknownSeq {
		t.Fatalf("expected unknown-seq, got %v", got)
	}

	pkt := echoReplyBytes(t, s.echoID, seq, token[:])
	if got := s.handlePacket(udpPeer("10.0.0.1"), pkt, time.Now()); got != dispatchMatched {
		t.Fatalf("expected the first delivery to match, got %v", got)
	}
	if got := s.handlePacket(udpPeer("10.0.0.1"), pkt, time.Now()); got != dispatchUnknownSeq {
		t.Fatalf("a duplicate reply must not be counted twice, got %v", got)
	}
}

// TestHandlePacketRejectsWrongType checks that an echo *request* is not mistaken
// for a reply. A raw socket genuinely receives inbound requests addressed to
// this host.
func TestHandlePacketRejectsWrongType(t *testing.T) {
	s := newTestSocket(false)
	token := [tokenLen]byte{5, 5, 5, 5, 5, 5, 5, 5}
	seq, _ := s.register(net.ParseIP("10.0.0.1"), token)

	req := icmpBytes(t, ipv4.ICMPTypeEcho, s.echoID, seq, token[:])
	if got := s.handlePacket(udpPeer("10.0.0.1"), req, time.Now()); got != dispatchWrongType {
		t.Fatalf("expected wrong-type for an echo request, got %v", got)
	}
}

// TestHandlePacketIPv4In6Equality guards a subtle trap: the peer address from
// ReadFrom is commonly a 4-byte IP while net.ParseIP yields a 16-byte
// IPv4-in-IPv6 form. Comparing with bytes.Equal would reject every reply in
// production; net.IP.Equal normalises the two representations.
func TestHandlePacketIPv4In6Equality(t *testing.T) {
	s := newTestSocket(true)
	token := [tokenLen]byte{6, 6, 6, 6, 6, 6, 6, 6}

	stored := net.ParseIP("127.0.0.1") // 16-byte representation
	if len(stored) != net.IPv6len {
		t.Fatalf("expected ParseIP to return a 16-byte IP, got %d bytes", len(stored))
	}
	seq, _ := s.register(stored, token)

	peer := &net.UDPAddr{IP: net.IP{127, 0, 0, 1}} // 4-byte, as delivered by the kernel
	if got := s.handlePacket(peer, echoReplyBytes(t, 0, seq, token[:]), time.Now()); got != dispatchMatched {
		t.Fatalf("a 4-byte peer IP must match a 16-byte stored IP, got %v", got)
	}
}

// TestHandlePacketRejectionsPreservePendingEntry asserts the central invariant:
// no validation failure may remove a pending entry, so a burst of foreign,
// stale or malformed packets cannot cause the legitimate reply to be dropped.
func TestHandlePacketRejectionsPreservePendingEntry(t *testing.T) {
	s := newTestSocket(false)
	token := [tokenLen]byte{3, 3, 3, 3, 3, 3, 3, 3}
	seq, entry := s.register(net.ParseIP("10.0.0.1"), token)

	bad := []struct {
		name string
		peer net.Addr
		pkt  []byte
	}{
		{"foreign source", udpPeer("172.16.0.9"), echoReplyBytes(t, s.echoID, seq, token[:])},
		{"wrong token", udpPeer("10.0.0.1"), echoReplyBytes(t, s.echoID, seq, []byte("distinct"))},
		{"wrong id", udpPeer("10.0.0.1"), echoReplyBytes(t, s.echoID+7, seq, token[:])},
		{"echo request", udpPeer("10.0.0.1"), icmpBytes(t, ipv4.ICMPTypeEcho, s.echoID, seq, token[:])},
		{"garbage", udpPeer("10.0.0.1"), []byte{0xff, 0x00, 0x13}},
		{"empty", udpPeer("10.0.0.1"), nil},
		{"unknown peer type", &net.TCPAddr{IP: net.ParseIP("10.0.0.1")}, echoReplyBytes(t, s.echoID, seq, token[:])},
	}

	for _, b := range bad {
		if got := s.handlePacket(b.peer, b.pkt, time.Now()); got == dispatchMatched {
			t.Errorf("%s: must not match", b.name)
		}
	}

	// After all that noise the genuine reply must still be accepted.
	if got := s.handlePacket(udpPeer("10.0.0.1"), echoReplyBytes(t, s.echoID, seq, token[:]), time.Now()); got != dispatchMatched {
		t.Fatalf("the genuine reply must still match after rejected packets, got %v", got)
	}
	select {
	case <-entry.ch:
	default:
		t.Fatal("expected the genuine reply to reach the waiter")
	}
}

// TestHandlePacketMalformedInputDoesNotPanic feeds truncated and short-payload
// packets through the dispatcher to confirm it degrades gracefully.
func TestHandlePacketMalformedInputDoesNotPanic(t *testing.T) {
	s := newTestSocket(false)
	token := [tokenLen]byte{8, 8, 8, 8, 8, 8, 8, 8}
	seq, _ := s.register(net.ParseIP("10.0.0.1"), token)

	// A reply whose payload is shorter than the token must be rejected rather
	// than causing an out-of-range slice.
	short := icmp.Message{
		Type: ipv4.ICMPTypeEchoReply,
		Code: 0,
		Body: &icmp.Echo{ID: s.echoID, Seq: int(seq), Data: []byte{8, 8}},
	}
	shortBytes, err := short.Marshal(nil)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got := s.handlePacket(udpPeer("10.0.0.1"), shortBytes, time.Now()); got != dispatchTokenMismatch {
		t.Fatalf("expected token-mismatch for a truncated payload, got %v", got)
	}

	for i := 0; i < 64; i++ {
		buf := make([]byte, i)
		for j := range buf {
			buf[j] = byte(i * j % 251)
		}
		_ = s.handlePacket(udpPeer("10.0.0.1"), buf, time.Now())
	}
}

// TestSequenceNumbersAreGloballyUnique documents why cross-talk is now
// structurally impossible: sequence numbers come from one counter shared by
// every target on the socket, so two outstanding requests never collide. The
// previous implementation restarted numbering at 1 for every burst, which is
// what allowed replies to be confused between targets.
func TestSequenceNumbersAreGloballyUnique(t *testing.T) {
	s := newTestSocket(true)

	seen := make(map[uint16]bool)
	for i := 0; i < 500; i++ {
		ip := net.IPv4(10, 0, byte(i/256), byte(i%256))
		seq, _ := s.register(ip, [tokenLen]byte{byte(i)})
		if seen[seq] {
			t.Fatalf("sequence number %d was allocated twice", seq)
		}
		seen[seq] = true
	}
}

// marshalEchoReply builds an echo reply without needing a *testing.T, so it is
// safe to call from goroutines (t.Fatalf may only be called from the goroutine
// running the test function).
func marshalEchoReply(id int, seq uint16, token []byte) ([]byte, error) {
	payload := make([]byte, payloadSize)
	copy(payload, token)

	msg := icmp.Message{
		Type: ipv4.ICMPTypeEchoReply,
		Code: 0,
		Body: &icmp.Echo{ID: id, Seq: int(seq), Data: payload},
	}
	return msg.Marshal(nil)
}

// TestHandlePacketConcurrent exercises the locking discipline: registrations,
// dispatches and abandonments all run concurrently. Run under -race this is the
// guard for the shared-socket design.
func TestHandlePacketConcurrent(t *testing.T) {
	s := newTestSocket(true)

	const goroutines = 8
	const perGoroutine = 200

	var wg sync.WaitGroup
	// Each iteration can report at most two problems, so size the buffer so that
	// even a worst-case run cannot block on send and deadlock against wg.Wait.
	errCh := make(chan string, goroutines*perGoroutine*2)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			ip := net.IPv4(10, 1, 0, byte(g+1))
			for i := 0; i < perGoroutine; i++ {
				token := [tokenLen]byte{byte(g), byte(i), 0xAA}
				seq, entry := s.register(ip, token)

				pkt, err := marshalEchoReply(0, seq, token[:])
				if err != nil {
					errCh <- fmt.Sprintf("goroutine %d: marshal failed: %v", g, err)
					return
				}

				// A foreign host answers with the right sequence number.
				s.handlePacket(&net.UDPAddr{IP: net.IPv4(203, 0, 113, 5)}, pkt, time.Now())

				select {
				case <-entry.ch:
					errCh <- fmt.Sprintf("goroutine %d: accepted a reply from a foreign host", g)
				default:
				}

				// Then the real host answers.
				s.handlePacket(&net.UDPAddr{IP: ip}, pkt, time.Now())

				select {
				case <-entry.ch:
				default:
					errCh <- fmt.Sprintf("goroutine %d: genuine reply was not delivered", g)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)

	for msg := range errCh {
		t.Error(msg)
	}

	if len(s.pending) != 0 {
		t.Errorf("expected no pending entries, got %d", len(s.pending))
	}
}

// TestForgetDoesNotDeleteSuccessorEntry covers the identity check in forget: a
// waiter abandoning a request must not remove a newer request that happens to
// hold the same sequence number after the counter wrapped.
func TestForgetDoesNotDeleteSuccessorEntry(t *testing.T) {
	s := newTestSocket(true)

	token := [tokenLen]byte{1}
	seq, stale := s.register(net.ParseIP("10.0.0.1"), token)

	// Simulate the counter wrapping back onto the same sequence number by
	// replacing the map entry with a fresh request.
	successor := &inflight{
		dstIP: net.ParseIP("10.0.0.2"),
		token: [tokenLen]byte{2},
		ch:    make(chan reply, 1),
	}
	s.mu.Lock()
	s.pending[seq] = successor
	s.mu.Unlock()

	// The stale waiter times out and abandons its request.
	s.forget(seq, stale)

	s.mu.Lock()
	got, present := s.pending[seq]
	s.mu.Unlock()

	if !present || got != successor {
		t.Fatal("abandoning a stale request must not delete the successor entry")
	}
}

// TestRegisterSkipsLiveSequenceNumbers ensures a new request never displaces one
// that is still awaiting a reply, even when several consecutive sequence numbers
// are occupied.
func TestRegisterSkipsLiveSequenceNumbers(t *testing.T) {
	s := newTestSocket(true)

	// Park entries on several consecutive sequence numbers starting with the one
	// that would be handed out next.
	blockers := make(map[uint16]*inflight)
	s.mu.Lock()
	s.seq = 41
	for seq := uint16(42); seq <= 45; seq++ {
		blocker := &inflight{dstIP: net.ParseIP("10.0.0.9"), ch: make(chan reply, 1)}
		blockers[seq] = blocker
		s.pending[seq] = blocker
	}
	s.mu.Unlock()

	seq, entry := s.register(net.ParseIP("10.0.0.1"), [tokenLen]byte{3})
	if _, occupied := blockers[seq]; occupied {
		t.Fatalf("register handed out sequence number %d, which was still in flight", seq)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for blockedSeq, blocker := range blockers {
		if s.pending[blockedSeq] != blocker {
			t.Errorf("the in-flight entry at sequence %d was displaced", blockedSeq)
		}
	}
	if s.pending[seq] != entry {
		t.Error("the new entry was not registered")
	}
}

// TestIPv6SocketDispatch confirms the dispatcher works for ICMPv6 as well.
func TestIPv6SocketDispatch(t *testing.T) {
	s := &socket{
		isUDP:     true,
		protoNum:  protocolIPv6ICMP,
		echoType:  ipv6.ICMPTypeEchoRequest,
		replyType: ipv6.ICMPTypeEchoReply,
		pending:   make(map[uint16]*inflight),
		done:      make(chan struct{}),
	}

	token := [tokenLen]byte{0xde, 0xad, 0xbe, 0xef}
	seq, entry := s.register(net.ParseIP("2606:4700:4700::1111"), token)

	payload := make([]byte, payloadSize)
	copy(payload, token[:])
	msg := icmp.Message{
		Type: ipv6.ICMPTypeEchoReply,
		Code: 0,
		Body: &icmp.Echo{ID: 0x40, Seq: int(seq), Data: payload},
	}
	b, err := msg.Marshal(nil)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if got := s.handlePacket(&net.UDPAddr{IP: net.ParseIP("2606:4700:4700::1111")}, b, time.Now()); got != dispatchMatched {
		t.Fatalf("expected an ICMPv6 reply to match, got %v", got)
	}
	select {
	case <-entry.ch:
	default:
		t.Fatal("expected the ICMPv6 reply to reach the waiter")
	}

	// A different IPv6 host must not satisfy the request.
	seq2, entry2 := s.register(net.ParseIP("2606:4700:4700::1111"), token)
	msg.Body.(*icmp.Echo).Seq = int(seq2)
	b2, err := msg.Marshal(nil)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got := s.handlePacket(&net.UDPAddr{IP: net.ParseIP("2001:4860:4860::8888")}, b2, time.Now()); got != dispatchSrcMismatch {
		t.Fatalf("expected source-mismatch for a foreign IPv6 host, got %v", got)
	}
	select {
	case <-entry2.ch:
		t.Fatal("a foreign IPv6 host must not satisfy this request")
	default:
	}
}
