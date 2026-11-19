package udprdma2

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/internal/linkemu"
)

// pair joins a client Session and a server Session with two emulated links.
// Links are closed before the sessions at cleanup.
type testPair struct {
	cli, srv *Session
	c2s, s2c *linkemu.Link
}

func newPair(t *testing.T, c2s, s2c linkemu.Config, ccfg, scfg Config) *testPair {
	t.Helper()
	p := &testPair{}
	scfg.DeliverUnposted = true
	p.c2s = linkemu.New(c2s, func(b []byte) { p.srv.OnPacket(b) })
	p.s2c = linkemu.New(s2c, func(b []byte) { p.cli.OnPacket(b) })
	p.cli = NewSession(ccfg, func(b []byte) error { p.c2s.Send(b); return nil })
	p.srv = NewSession(scfg, func(b []byte) error { p.s2c.Send(b); return nil })
	t.Cleanup(func() {
		p.c2s.Close()
		p.s2c.Close()
		p.cli.Close()
		p.srv.Close()
	})
	return p
}

func randBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

// reply sends data from srv to a buffer posted on cli and checks it arrives intact.
func (p *testPair) reply(t *testing.T, ctx context.Context, id uint32, hdr, data []byte) {
	t.Helper()
	buf := make([]byte, len(data))
	hbuf := make([]byte, 64)
	ch := p.cli.PostRecv(id, buf, hbuf)
	errc := make(chan error, 1)
	go func() { errc <- p.srv.SendMessage(ctx, id, hdr, data) }()
	select {
	case r := <-ch:
		if r.Err != nil {
			t.Fatalf("recv %d: %v", id, r.Err)
		}
		if r.N != len(data) || !bytes.Equal(buf, data) {
			t.Fatalf("recv %d: N=%d want %d, equal=%v", id, r.N, len(data), bytes.Equal(buf, data))
		}
		if r.HdrN != len(hdr) || !bytes.Equal(hbuf[:r.HdrN], hdr) {
			t.Fatalf("recv %d: hdr mismatch HdrN=%d", id, r.HdrN)
		}
	case <-ctx.Done():
		t.Fatalf("recv %d: %v", id, ctx.Err())
	}
	if err := <-errc; err != nil {
		t.Fatalf("send %d: %v", id, err)
	}
}

func TestTransferClean(t *testing.T) {
	p := newPair(t, linkemu.Config{}, linkemu.Config{}, Config{}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Request direction: client -> server Incoming().
	req := randBytes(1, 1<<20)
	hdr := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	errc := make(chan error, 1)
	go func() { errc <- p.cli.SendMessage(ctx, 42, hdr, req) }()
	select {
	case m := <-p.srv.Incoming():
		if m.RequestID != 42 || !bytes.Equal(m.AppHdr, hdr) || !bytes.Equal(m.Data, req) {
			t.Fatalf("incoming mismatch: id=%d hdr=%v len=%d", m.RequestID, m.AppHdr, len(m.Data))
		}
	case <-ctx.Done():
		t.Fatal("no incoming message")
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}

	// Reply direction: server -> client posted buffer.
	p.reply(t, ctx, 42, []byte{9, 9, 9, 9}, randBytes(2, 1<<20))

	// Header-only and empty messages.
	go func() { errc <- p.cli.SendMessage(ctx, 43, hdr, nil) }()
	m := <-p.srv.Incoming()
	if m.RequestID != 43 || len(m.Data) != 0 || !bytes.Equal(m.AppHdr, hdr) {
		t.Fatalf("header-only mismatch: %+v", m)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

func TestTransferLossy(t *testing.T) {
	lc := linkemu.Config{Delay: 80 * time.Millisecond, Jitter: 20 * time.Millisecond,
		Loss: 0.01, BurstLoss: 0.005, BurstLen: 3}
	c2s, s2c := lc, lc
	c2s.Seed, s2c.Seed = 11, 12
	p := newPair(t, c2s, s2c, Config{}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	start := time.Now()
	p.reply(t, ctx, 7, []byte{1, 2, 3, 4}, randBytes(3, 1<<20))
	lost := p.s2c.Stats().Dropped
	st := p.srv.Stats()
	t.Logf("1 MiB in %v: data sent=%d lost=%d retransmits=%d (timeouts=%d) acks lost=%d srtt=%v",
		time.Since(start), st.DataSent, lost, st.Retransmits, st.Timeouts, p.c2s.Stats().Dropped, st.SRTT)
	if lost == 0 {
		t.Fatal("link dropped nothing; test is not exercising loss")
	}
	if st.Retransmits > 3*lost {
		t.Fatalf("retransmits %d > 3 x lost %d (not selective)", st.Retransmits, lost)
	}
}

func TestReorderPlacement(t *testing.T) {
	lc := linkemu.Config{Delay: 20 * time.Millisecond, Jitter: 5 * time.Millisecond, Reorder: 0.1}
	c2s, s2c := lc, lc
	c2s.Seed, s2c.Seed = 21, 22
	p := newPair(t, c2s, s2c, Config{}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	p.reply(t, ctx, 1, nil, randBytes(4, 1<<20))

	// And the request direction into Incoming().
	req := randBytes(5, 1<<20)
	errc := make(chan error, 1)
	go func() { errc <- p.cli.SendMessage(ctx, 2, nil, req) }()
	m := <-p.srv.Incoming()
	if !bytes.Equal(m.Data, req) {
		t.Fatal("incoming data mismatch under reorder")
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

func TestUnpostedBufferRetransmits(t *testing.T) {
	lc := linkemu.Config{Delay: 20 * time.Millisecond}
	p := newPair(t, lc, lc, Config{}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	data := randBytes(6, 256<<10)
	hdr := []byte{4, 3, 2, 1}
	errc := make(chan error, 1)
	go func() { errc <- p.srv.SendMessage(ctx, 99, hdr, data) }()
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-errc:
		t.Fatalf("SendMessage returned %v before the client posted a buffer", err)
	default:
	}
	if st := p.cli.Stats(); st.DroppedUnposted == 0 || st.AcksSent != 0 {
		t.Fatalf("client should drop un-ACKed: %+v", st)
	}
	buf := make([]byte, len(data))
	hbuf := make([]byte, 4)
	r := <-p.cli.PostRecv(99, buf, hbuf)
	if r.Err != nil || r.N != len(data) || !bytes.Equal(buf, data) || !bytes.Equal(hbuf, hdr) {
		t.Fatalf("recv: %+v equal=%v", r, bytes.Equal(buf, data))
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

func TestOutage60s(t *testing.T) {
	if testing.Short() {
		t.Skip("65 s real-time outage")
	}
	// Outage on both directions shortly after the transfer starts. The
	// window drains in the first ~300 ms, then RTO backoff must climb to the
	// 3 s cap and keep probing until the link returns.
	out := []linkemu.Outage{{At: 300 * time.Millisecond, For: 65 * time.Second}}
	lc := linkemu.Config{Delay: 40 * time.Millisecond, Outages: out}
	p := newPair(t, lc, lc, Config{}, Config{DeadPeer: 90 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	start := time.Now()
	p.reply(t, ctx, 5, nil, randBytes(7, 1<<20))
	el := time.Since(start)
	st := p.srv.Stats()
	t.Logf("completed after %v, retransmits=%d maxRTO=%v", el, st.Retransmits, st.MaxRTO)
	if el < 65*time.Second {
		t.Fatalf("completed in %v, before the outage ended", el)
	}
	// Up to one capped RTO (3 s) to notice the link is back, plus the rest
	// of the transfer.
	if el > 65*time.Second+300*time.Millisecond+6*time.Second {
		t.Fatalf("took %v: recovery after outage too slow", el)
	}
	if st.MaxRTO != rtoMax {
		t.Fatalf("max RTO %v, want backoff to reach the %v cap", st.MaxRTO, rtoMax)
	}
}

func TestDeadPeer(t *testing.T) {
	// Outage covers the first 4 s; dead-peer fires at 2 s. After Reset (what
	// HELLO does) the same Sessions must work again once the link is back.
	lc := linkemu.Config{Delay: 10 * time.Millisecond, Outages: []linkemu.Outage{{At: 0, For: 4 * time.Second}}}
	p := newPair(t, lc, lc, Config{}, Config{DeadPeer: 2 * time.Second})
	ctx := context.Background()
	start := time.Now()
	err := p.srv.SendMessage(ctx, 1, nil, randBytes(8, 64<<10))
	el := time.Since(start)
	if !errors.Is(err, ErrDeadPeer) {
		t.Fatalf("err = %v, want ErrDeadPeer", err)
	}
	if el < 2*time.Second || el > 4*time.Second {
		t.Fatalf("ErrDeadPeer after %v, want 2-4 s", el)
	}
	if err := p.srv.SendMessage(ctx, 2, nil, []byte{1}); !errors.Is(err, ErrDeadPeer) {
		t.Fatalf("dead session accepted a send: %v", err)
	}
	// HELLO can only succeed once the link is back.
	time.Sleep(time.Until(start.Add(4*time.Second + 100*time.Millisecond)))
	p.srv.Reset(1)
	p.cli.Reset(1)
	ctx2, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	p.reply(t, ctx2, 3, []byte{1, 1, 1, 1}, randBytes(9, 128<<10))
	if time.Since(start) < 4*time.Second {
		t.Fatal("completed during the outage?")
	}
}

func TestSessionSeqWrap(t *testing.T) {
	// 20 x 1 MiB = ~15k packets, > 3 wraps of the 12-bit sequence space,
	// with a little loss so holes and SACKs straddle the wrap.
	c2s := linkemu.Config{Delay: time.Millisecond, Loss: 0.002, Seed: 31}
	s2c := linkemu.Config{Delay: time.Millisecond, Loss: 0.002, Seed: 32}
	p := newPair(t, c2s, s2c, Config{}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	for i := 0; i < 20; i++ {
		p.reply(t, ctx, uint32(100+i), []byte{byte(i), 0, 0, 0}, randBytes(int64(100+i), 1<<20))
	}
	st := p.srv.Stats()
	if st.DataSent < 4096 {
		t.Fatalf("only %d packets sent; no wrap", st.DataSent)
	}
	t.Logf("data sent=%d retransmits=%d", st.DataSent, st.Retransmits)
}

func TestRTOClamp(t *testing.T) {
	var r rto
	if g := r.get(); g != rtoInitial {
		t.Fatalf("initial %v want %v", g, rtoInitial)
	}
	for i := 0; i < 20; i++ {
		r.sample(10 * time.Millisecond)
	}
	if g := r.get(); g != rtoMin {
		t.Fatalf("get() = %v after 10 ms samples, want %v", g, rtoMin)
	}
	prev := r.get()
	hitCap := false
	for i := 0; i < 50; i++ {
		r.backoff()
		g := r.get()
		if g > rtoMax {
			t.Fatalf("backoff %d: %v > %v", i, g, rtoMax)
		}
		if g < prev {
			t.Fatalf("backoff %d decreased %v -> %v", i, prev, g)
		}
		if g == rtoMax {
			hitCap = true
		}
		prev = g
	}
	if !hitCap {
		t.Fatal("backoff never reached cap")
	}
	if r.get() != rtoMax {
		t.Fatal("not at cap")
	}
	// Karn: the caller only samples fresh packets; a fresh sample clears backoff.
	r.sample(10 * time.Millisecond)
	if g := r.get(); g != rtoMin {
		t.Fatalf("sample did not clear backoff: %v", g)
	}
	// SRTT + 4*RTTVAR in range.
	var r2 rto
	r2.sample(400 * time.Millisecond) // srtt 400, rttvar 200 -> 1.2 s
	if g := r2.get(); g != 1200*time.Millisecond {
		t.Fatalf("get() = %v want 1.2s", g)
	}
}

// Karn's rule at the session level: an ACK for a retransmitted packet must
// not produce an RTT sample.
func TestKarnNoSampleFromRetransmit(t *testing.T) {
	s := NewSession(Config{}, func([]byte) error { return nil })
	defer s.Close()
	go s.SendMessage(context.Background(), 1, nil, []byte{1, 2, 3, 4})
	deadline := time.Now().Add(3 * time.Second)
	for s.Stats().Retransmits == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if s.Stats().Retransmits == 0 {
		t.Fatal("no RTO retransmit")
	}
	s.OnPacket(MarshalAck(Ack{Cum: 1, Rwnd: 64}))
	if st := s.Stats(); st.SRTT != 0 {
		t.Fatalf("sampled RTT %v from a retransmitted packet", st.SRTT)
	}
}

// collector records packets a Session transmits (send may be called from
// several goroutines).
type collector struct {
	mu   sync.Mutex
	acks int
}

func (c *collector) send(b []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b[0]&0xF == TypeAck {
		c.acks++
	}
	return nil
}

func (c *collector) nacks() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acks
}

func TestIncomingOversizeOffsetDropped(t *testing.T) {
	var c collector
	s := NewSession(Config{DeliverUnposted: true}, c.send)
	defer s.Close()
	s.OnPacket(MarshalData(Data{Seq: 1, RequestID: 1, Offset: 16 << 20, Payload: []byte{1, 2, 3, 4}}))
	s.OnPacket(MarshalData(Data{Seq: 1, RequestID: 2, Offset: MaxMessage - 3, Payload: []byte{1, 2, 3, 4}}))
	st := s.Stats()
	if st.DroppedOversize != 2 || c.nacks() != 0 {
		t.Fatalf("oversize not dropped un-ACKed: %+v acks=%d", st, c.nacks())
	}
	// Exactly MaxMessage bytes is fine.
	s.OnPacket(MarshalData(Data{Seq: 1, RequestID: 3, Offset: MaxMessage - 4, Flags: FlagFIN, Payload: []byte{1, 2, 3, 4}}))
	if st := s.Stats(); st.DroppedOversize != 2 || c.nacks() != 1 {
		t.Fatalf("in-range packet rejected: %+v acks=%d", st, c.nacks())
	}
	if err := s.SendMessage(context.Background(), 1, nil, make([]byte, MaxMessage+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("send oversize: %v", err)
	}
}

func TestIncomingPartialCap(t *testing.T) {
	var c collector
	s := NewSession(Config{DeliverUnposted: true}, c.send)
	defer s.Close()
	for i := 0; i < maxPartial+1; i++ {
		s.OnPacket(MarshalData(Data{Seq: uint16(1 + i), RequestID: uint32(i), Flags: FlagFIRST, Payload: []byte{1}}))
	}
	if st := s.Stats(); st.DroppedPartialCap != 1 {
		t.Fatalf("partial cap: %+v", st)
	}
	// Completing one frees a slot.
	s.OnPacket(MarshalData(Data{Seq: uint16(maxPartial + 2), RequestID: 0, Offset: 1, Flags: FlagFIN, Payload: []byte{2}}))
	m := <-s.Incoming()
	if m.RequestID != 0 || !bytes.Equal(m.Data, []byte{1, 2}) {
		t.Fatalf("incoming %+v", m)
	}
	s.OnPacket(MarshalData(Data{Seq: uint16(maxPartial + 1), RequestID: maxPartial, Flags: FlagFIRST, Payload: []byte{1}}))
	if st := s.Stats(); st.DroppedPartialCap != 1 {
		t.Fatalf("slot not freed: %+v", st)
	}
}

func TestStaleEpochAfterReset(t *testing.T) {
	// Server data is rate-limited so old-epoch DATA is still queued on s2c,
	// and the return delay keeps old-epoch ACKs in flight on c2s, when both
	// ends Reset to epoch 1 and start a new transfer reusing request_id 5.
	s2c := linkemu.Config{Delay: 100 * time.Millisecond, RateBps: 2_000_000}
	c2s := linkemu.Config{Delay: 300 * time.Millisecond}
	p := newPair(t, c2s, s2c, Config{}, Config{})
	old := randBytes(40, 256<<10)
	oldCh := p.cli.PostRecv(5, make([]byte, len(old)), nil)
	oldErr := make(chan error, 1)
	go func() { oldErr <- p.srv.SendMessage(context.Background(), 5, nil, old) }()
	time.Sleep(250 * time.Millisecond)
	if p.s2c.Stats().Delivered == 0 {
		t.Fatal("no old data delivered yet; timing off")
	}
	p.srv.Reset(1)
	p.cli.Reset(1)
	if err := <-oldErr; !errors.Is(err, ErrReset) {
		t.Fatalf("old send: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p.reply(t, ctx, 5, []byte{1, 2, 3, 4}, randBytes(41, 256<<10))
	if r := <-oldCh; !errors.Is(r.Err, ErrReplaced) {
		t.Fatalf("old post: %+v", r)
	}
	cs, ss := p.cli.Stats(), p.srv.Stats()
	t.Logf("stale dropped: client DATA=%d server ACK=%d", cs.StaleEpoch, ss.StaleEpoch)
	if cs.StaleEpoch == 0 || ss.StaleEpoch == 0 {
		t.Fatalf("test did not put stale DATA and ACKs in flight: cli=%d srv=%d", cs.StaleEpoch, ss.StaleEpoch)
	}
}

func TestIncomingFullDoesNotBlockAcks(t *testing.T) {
	lc := linkemu.Config{Delay: 5 * time.Millisecond}
	p := newPair(t, lc, lc, Config{}, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Fill the server's Incoming() without consuming it.
	const n = incomingQueue + 6
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func(i int) { errs <- p.cli.SendMessage(ctx, uint32(1000+i), nil, []byte{byte(i)}) }(i)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(p.srv.Incoming()) < incomingQueue && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(p.srv.Incoming()) < incomingQueue {
		t.Fatalf("Incoming holds %d", len(p.srv.Incoming()))
	}
	// The server must still process ACKs for its own send.
	p.reply(t, ctx, 1, nil, randBytes(42, 128<<10))
	if p.srv.Stats().DroppedIncomingFull == 0 {
		t.Fatal("no packets dropped for a full Incoming")
	}
	// Draining lets the rest through via retransmission.
	seen := map[uint32]bool{}
	for len(seen) < n {
		select {
		case m := <-p.srv.Incoming():
			seen[m.RequestID] = true
		case <-ctx.Done():
			t.Fatalf("only %d of %d messages arrived", len(seen), n)
		}
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestPostRecvReplaced(t *testing.T) {
	s := NewSession(Config{}, func([]byte) error { return nil })
	defer s.Close()
	ch1 := s.PostRecv(1, make([]byte, 4), nil)
	ch2 := s.PostRecv(1, make([]byte, 4), nil)
	select {
	case r := <-ch1:
		if !errors.Is(r.Err, ErrReplaced) {
			t.Fatalf("old post got %+v", r)
		}
	default:
		t.Fatal("old post channel orphaned")
	}
	s.OnPacket(MarshalData(Data{Seq: 1, RequestID: 1, Flags: FlagFIRST | FlagFIN, Payload: []byte{1, 2, 3, 4}}))
	if r := <-ch2; r.Err != nil || r.N != 4 {
		t.Fatalf("new post %+v", r)
	}
}

func TestShortBufferN(t *testing.T) {
	s := NewSession(Config{}, func([]byte) error { return nil })
	defer s.Close()
	buf := make([]byte, 100)
	ch := s.PostRecv(1, buf, nil)
	data := randBytes(43, 1000)
	s.OnPacket(MarshalData(Data{Seq: 1, RequestID: 1, Flags: FlagFIRST | FlagFIN, Payload: data}))
	r := <-ch
	if !errors.Is(r.Err, ErrShortBuffer) || r.N != 100 || !bytes.Equal(buf, data[:100]) {
		t.Fatalf("short buffer: %+v", r)
	}
}

func TestDoneClosedByClose(t *testing.T) {
	s := NewSession(Config{}, func([]byte) error { return nil })
	select {
	case <-s.Done():
		t.Fatal("Done closed early")
	default:
	}
	s.Close()
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("Done not closed")
	}
}
