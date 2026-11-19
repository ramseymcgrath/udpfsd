package udprdma2

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/internal/linkemu"
)

// pipeline reads total bytes from the server as reqSize replies, keeping
// depth requests outstanding: the client posts a reply buffer, then sends a
// small request; the server answers each request from its own goroutine
// (the Session sequences concurrent replies FIFO). It returns goodput in
// bytes/s.
func pipeline(t *testing.T, p *testPair, total, reqSize, depth int, timeout time.Duration) float64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	data := randBytes(77, reqSize)
	var tmu sync.Mutex
	srvGot := map[uint32]time.Time{}
	var issueToSrv, srvToDone time.Duration

	go func() {
		for {
			select {
			case m := <-p.srv.Incoming():
				tmu.Lock()
				srvGot[m.RequestID] = time.Now()
				tmu.Unlock()
				go p.srv.SendMessage(ctx, m.RequestID, m.AppHdr, data)
			case <-p.srv.Done():
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	type result struct {
		id  uint32
		buf []byte
		r   RecvResult
		lat time.Duration
	}
	var lats []time.Duration
	done := make(chan result, depth)
	issue := func(id uint32) {
		buf := make([]byte, reqSize)
		ch := p.cli.PostRecv(id, buf, make([]byte, 4))
		t0 := time.Now()
		go func() {
			select {
			case r := <-ch:
				tmu.Lock()
				g := srvGot[id]
				issueToSrv += g.Sub(t0)
				srvToDone += time.Since(g)
				tmu.Unlock()
				done <- result{id, buf, r, time.Since(t0)}
			case <-ctx.Done():
			}
		}()
		hdr := make([]byte, 4)
		binary.LittleEndian.PutUint32(hdr, id)
		go p.cli.SendMessage(ctx, id, hdr, nil)
	}

	n := total / reqSize
	start := time.Now()
	next := uint32(1)
	for ; int(next) <= depth && int(next) <= n; next++ {
		issue(next)
	}
	for got := 0; got < n; got++ {
		select {
		case res := <-done:
			lats = append(lats, res.lat)
			if res.r.Err != nil || res.r.N != reqSize || !bytes.Equal(res.buf, data) {
				t.Fatalf("reply %d: %+v equal=%v", res.id, res.r, bytes.Equal(res.buf, data))
			}
			if int(next) <= n {
				issue(next)
				next++
			}
		case <-ctx.Done():
			st := p.srv.Stats()
			t.Fatalf("timed out after %d of %d replies: srv %+v", got, n, st)
		}
	}
	el := time.Since(start)
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	var sum time.Duration
	for _, l := range lats {
		sum += l
	}
	t.Logf("request latency: mean %v p50 %v p90 %v max %v; mean request->server %v, server->complete %v", sum/time.Duration(len(lats)), lats[len(lats)/2], lats[len(lats)*9/10], lats[len(lats)-1],
		issueToSrv/time.Duration(len(lats)), srvToDone/time.Duration(len(lats)))
	return float64(n*reqSize) / el.Seconds()
}

// trace logs the controller state every period until the test ends (-v).
func trace(t *testing.T, p *testPair, cc *BBRLite, period time.Duration) {
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		start := time.Now()
		for {
			select {
			case <-stop:
				return
			case <-time.After(period):
			}
			m, bw, mr := cc.state()
			st, ls := p.srv.Stats(), p.s2c.Stats()
			t.Logf("t=%5.2fs mode=%d bw=%.0f minrtt=%v w=%d pace=%.0f srtt=%v sent=%d retx=%d to=%d drop=%d",
				time.Since(start).Seconds(), m, bw, mr, cc.Window(), cc.PacingRate(), st.SRTT, st.DataSent, st.Retransmits, st.Timeouts, ls.Dropped)
		}
	}()
}

func logTransfer(t *testing.T, p *testPair, gp float64) {
	t.Helper()
	st, ls := p.srv.Stats(), p.s2c.Stats()
	cs := p.cli.Stats()
	t.Logf("goodput %.2f MB/s; data sent=%d retx=%d timeouts=%d srtt=%v; link sent=%d dropped=%d (%.2f%%); client dup=%d unposted=%d acks=%d",
		gp/1e6, st.DataSent, st.Retransmits, st.Timeouts, st.SRTT,
		ls.Sent, ls.Dropped, 100*float64(ls.Dropped)/float64(ls.Sent), cs.DupData, cs.DroppedUnposted, cs.AcksSent)
}

func TestThroughputWAN(t *testing.T) {
	lc := linkemu.Config{Delay: 80 * time.Millisecond, Jitter: 20 * time.Millisecond, Loss: 0.01, RateBps: 20e6}
	c2s, s2c := lc, lc
	c2s.Seed, s2c.Seed = 51, 52
	cc := NewBBRLite(16, 4, MaxWindow)
	p := newPair(t, c2s, s2c, Config{}, Config{CC: cc})
	trace(t, p, cc, time.Second)
	gp := pipeline(t, p, 16<<20, 256<<10, 4, 120*time.Second)
	logTransfer(t, p, gp)
	if gp < 1.35e6 {
		t.Fatalf("goodput %.3f MB/s < 1.35 MB/s", gp/1e6)
	}
}

func TestThroughputLAN(t *testing.T) {
	lc := linkemu.Config{Delay: 200 * time.Microsecond, RateBps: 1e9}
	c2s, s2c := lc, lc
	c2s.Seed, s2c.Seed = 53, 54
	p := newPair(t, c2s, s2c, Config{}, Config{CC: NewBBRLite(16, 4, MaxWindow)})
	gp := pipeline(t, p, 64<<20, 256<<10, 4, 60*time.Second)
	logTransfer(t, p, gp)
	if gp < 20e6 && !raceEnabled {
		t.Fatalf("goodput %.3f MB/s < 20 MB/s", gp/1e6)
	}
}

// TestNoBurstOverflow: a 20 Mbit/s bottleneck with a 64-packet drop-tail
// queue and no random loss. A sender that bursts its window, or overshoots
// the bottleneck for long, overflows the queue.
func TestNoBurstOverflow(t *testing.T) {
	lc := linkemu.Config{Delay: 40 * time.Millisecond, RateBps: 20e6, QueueLen: 64}
	c2s, s2c := lc, lc
	c2s.Seed, s2c.Seed = 55, 56
	cc := NewBBRLite(16, 4, MaxWindow)
	p := newPair(t, c2s, s2c, Config{}, Config{CC: cc})
	trace(t, p, cc, 500*time.Millisecond)
	gp := pipeline(t, p, 16<<20, 256<<10, 4, 120*time.Second)
	logTransfer(t, p, gp)
	ls := p.s2c.Stats()
	if loss := float64(ls.Dropped) / float64(ls.Sent); loss >= 0.05 {
		t.Fatalf("queue overflow loss %.2f%% >= 5%%", 100*loss)
	}
}

// pacedCC is a fixed window and pacing rate.
type pacedCC struct {
	w    int
	rate float64
}

func (f pacedCC) OnAck(int, time.Duration) {}
func (f pacedCC) OnLoss()                  {}
func (f pacedCC) Window() int              { return f.w }
func (f pacedCC) PacingRate() float64      { return f.rate }

// TestPacerSpacing: with a large window, new DATA leaves at the pacing rate
// instead of in one burst, with at most a few packets back to back.
func TestPacerSpacing(t *testing.T) {
	var mu sync.Mutex
	var times []time.Time
	s := NewSession(Config{CC: pacedCC{w: 1024, rate: 1000}}, func(b []byte) error {
		if b[0]&0xF == TypeData {
			mu.Lock()
			times = append(times, time.Now())
			mu.Unlock()
		}
		return nil
	})
	defer s.Close()
	const n = 500
	go s.SendMessage(context.Background(), 1, nil, make([]byte, n*defaultMaxPayload))
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		got := len(times)
		mu.Unlock()
		if got >= n || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(times) < n {
		t.Fatalf("only %d of %d packets sent in 5 s", len(times), n)
	}
	el := times[n-1].Sub(times[0])
	// 1000 packets/s: ~0.5 s, minus the initial bucket.
	maxBurst := 0
	for i := range times {
		j := i
		for j < len(times) && times[j].Sub(times[i]) < time.Millisecond {
			j++
		}
		if j-i > maxBurst {
			maxBurst = j - i
		}
	}
	t.Logf("%d packets in %v (%.0f/s), max %d within 1 ms", n, el, float64(n-1)/el.Seconds(), maxBurst)
	if el < 450*time.Millisecond || el > 600*time.Millisecond {
		t.Fatalf("%d packets took %v at 1000/s, want ~500 ms", n, el)
	}
	if maxBurst > 4 {
		t.Fatalf("burst of %d packets within 1 ms", maxBurst)
	}
}

type fakeClock struct{ t time.Time }

func (f *fakeClock) now() time.Time          { return f.t }
func (f *fakeClock) advance(d time.Duration) { f.t = f.t.Add(d) }

// round simulates one RTT in which the bottleneck delivers min(window, cap)
// packets, ACKed in 8-packet batches.
func simRound(c *BBRLite, clk *fakeClock, rtt time.Duration, cap int) int {
	return simRoundApp(c, clk, rtt, cap, false)
}

func simRoundApp(c *BBRLite, clk *fakeClock, rtt time.Duration, cap int, appLimited bool) int {
	n := c.Window()
	if n > cap {
		n = cap
	}
	step := rtt / time.Duration((n+7)/8)
	for left := n; left > 0; left -= 8 {
		k := 8
		if left < 8 {
			k = left
		}
		clk.advance(step)
		c.OnAck(k, rtt)
		c.OnDelivered(k, appLimited)
	}
	return n
}

func TestBBRLiteStartupAndLossTolerance(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	c := newBBRLite(16, 4, MaxWindow, clk.now)
	if w := c.Window(); w != 16 {
		t.Fatalf("initial window %d, want 16", w)
	}
	if r := c.PacingRate(); r != 0 {
		t.Fatalf("pacing %v before any RTT sample, want 0 (unpaced)", r)
	}
	const rtt = 100 * time.Millisecond
	// Startup: unconstrained, the window doubles per round.
	simRound(c, clk, rtt, 1<<30)
	if w := c.Window(); w != 32 {
		t.Fatalf("after one startup round: window %d, want 32", w)
	}
	simRound(c, clk, rtt, 1<<30)
	if w := c.Window(); w != 64 {
		t.Fatalf("after two startup rounds: window %d, want 64", w)
	}
	// A 1000 packets/s bottleneck (100 per round): startup ends, the model
	// converges to BtlBw ~1000/s, window 4*BDP ~400, pacing ~BtlBw.
	for i := 0; i < 20; i++ {
		simRound(c, clk, rtt, 100)
	}
	mode, bw, minRTT := c.state()
	if mode != bbrProbeBW || bw < 900 || bw > 1100 || minRTT != rtt {
		t.Fatalf("model: mode %d bw %.0f minRTT %v", mode, bw, minRTT)
	}
	w := c.Window()
	if w < 360 || w > 440 {
		t.Fatalf("window %d, want ~400", w)
	}
	if r := c.PacingRate(); r < 700 || r > 1300 {
		t.Fatalf("pacing %.0f/s, want 0.75-1.25 x 1000", r)
	}
	// Random loss (a loss every round while ACKs flow) changes nothing.
	for i := 0; i < 20; i++ {
		c.OnLoss()
		simRound(c, clk, rtt, 100)
	}
	if w2 := c.Window(); w2 < w*9/10 {
		t.Fatalf("window %d after random loss, was %d", w2, w)
	}
	// Losses with nothing delivered in between (RTOs, a peer not accepting
	// DATA): window drops to min, the model survives, and the first ACK
	// restores the window.
	for i := 0; i < 5; i++ {
		clk.advance(time.Second)
		c.OnLoss()
	}
	if w2 := c.Window(); w2 != 4 {
		t.Fatalf("stalled window %d, want min 4", w2)
	}
	c.OnAck(1, 0)
	if w2 := c.Window(); w2 < w*9/10 {
		t.Fatalf("window %d after the stall ended, was %d", w2, w)
	}
	// Bounds.
	small := newBBRLite(16, 4, 64, clk.now)
	for i := 0; i < 10; i++ {
		simRound(small, clk, rtt, 1<<30)
	}
	if w := small.Window(); w != 64 {
		t.Fatalf("window %d, want max 64", w)
	}
}

// TestUnpostedDoesNotCollapse: a client slow to post its reply buffer
// makes the server see loss (RACK while other replies are ACKed; RTOs when
// nothing is). Once the buffer is posted, the server must be back at full
// speed, not stuck at the minimum window.
func TestUnpostedDoesNotCollapse(t *testing.T) {
	lc := linkemu.Config{Delay: 20 * time.Millisecond, RateBps: 20e6}
	c2s, s2c := lc, lc
	c2s.Seed, s2c.Seed = 57, 58
	cc := NewBBRLite(16, 4, MaxWindow)
	p := newPair(t, c2s, s2c, Config{}, Config{CC: cc})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	timed := func(id uint32) time.Duration { // 2 MiB as two 1 MiB replies
		start := time.Now()
		p.reply(t, ctx, id, nil, randBytes(int64(id), 1<<20))
		p.reply(t, ctx, id+100, nil, randBytes(int64(id), 1<<20))
		return time.Since(start)
	}
	warm := timed(1)
	warmW := cc.Window()

	// RACK pattern: reply 10 is not posted, reply 11 (behind it) is.
	data := randBytes(10, 256<<10)
	errc := make(chan error, 2)
	go func() { errc <- p.srv.SendMessage(ctx, 10, nil, data) }()
	time.Sleep(5 * time.Millisecond)
	ch11 := p.cli.PostRecv(11, make([]byte, 256<<10), nil)
	go func() { errc <- p.srv.SendMessage(ctx, 11, nil, data) }()
	time.Sleep(time.Second)
	// RTO pattern on top: nothing more gets ACKed while 10 is unposted.
	time.Sleep(time.Second)
	if st := p.cli.Stats(); st.DroppedUnposted == 0 {
		t.Fatal("client dropped nothing un-posted")
	}
	r := <-p.cli.PostRecv(10, make([]byte, len(data)), nil)
	if r.Err != nil {
		t.Fatal(r.Err)
	}
	if r := <-ch11; r.Err != nil {
		t.Fatal(r.Err)
	}
	for i := 0; i < 2; i++ {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	after := timed(2)
	st := p.srv.Stats()
	t.Logf("warm 2 MiB in %v (window %d); after the unposted episode %v (window %d); retx=%d timeouts=%d",
		warm, warmW, after, cc.Window(), st.Retransmits, st.Timeouts)
	if st.Timeouts == 0 {
		t.Fatal("no RTO during the episode; test is not exercising the stall")
	}
	if after > 2*warm {
		t.Fatalf("2 MiB took %v after the episode vs %v before: congestion window collapsed", after, warm)
	}
}

// TestLossBeyondSackWindow (R9): with seq 1 and seq 150 lost and 300
// packets in flight, cum stays 0 and the SACK bitmap only reaches seq 65.
// The ACK seq field still tells the sender that 151.. arrived, so 150 is
// retransmitted at once (no RTO, initial RTO is 1 s), and nothing else is.
func TestLossBeyondSackWindow(t *testing.T) {
	var mu sync.Mutex
	sends := map[uint16]int{}
	s := NewSession(Config{CC: pacedCC{w: 1024}}, func(b []byte) error {
		if typ, seq, _, err := Parse(b); err == nil && typ == TypeData {
			mu.Lock()
			sends[seq]++
			mu.Unlock()
		}
		return nil
	})
	defer s.Close()
	const n = 300
	go s.SendMessage(context.Background(), 1, nil, make([]byte, n*defaultMaxPayload))
	for deadline := time.Now().Add(2 * time.Second); ; {
		mu.Lock()
		got := len(sends)
		mu.Unlock()
		if got >= n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d packets sent", got)
		}
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	var lo, hi uint32
	for seq := uint16(2); seq <= n; seq++ {
		if seq == 150 {
			continue
		}
		if i := seq - 2; i < 63 { // bit i = seq cum+1+i = seq i+1; seq 1 is the hole
			if i+1 < 32 {
				lo |= 1 << (i + 1)
			} else {
				hi |= 1 << (i + 1 - 32)
			}
		}
		s.OnPacket(MarshalAck(Ack{Seq: seq, Cum: 0, Rwnd: MaxWindow, SackLo: lo, SackHi: hi}))
	}
	el := time.Since(start)
	mu.Lock()
	defer mu.Unlock()
	st := s.Stats()
	if sends[150] != 2 || sends[1] != 2 {
		t.Fatalf("sends of 150: %d, of 1: %d; want 2 each", sends[150], sends[1])
	}
	for seq, c := range sends {
		if c != 1 && seq != 1 && seq != 150 {
			t.Fatalf("seq %d sent %d times (spurious)", seq, c)
		}
	}
	if st.Timeouts != 0 || el > 500*time.Millisecond {
		t.Fatalf("timeouts %d after %v: loss was left to the RTO", st.Timeouts, el)
	}
}

// TestBBRLiteBandwidthDrop: the path drops from 1000 to 300 packets/s while
// the sender is app-limited (its queue empties every round, as with a few
// outstanding requests). BtlBw must follow within about 12 rounds instead of
// pacing at the stale rate forever.
func TestBBRLiteBandwidthDrop(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	c := newBBRLite(16, 4, MaxWindow, clk.now)
	const rtt = 100 * time.Millisecond
	for i := 0; i < 25; i++ {
		simRound(c, clk, rtt, 100)
	}
	if _, bw, _ := c.state(); bw < 900 {
		t.Fatalf("bw %.0f before the drop, want ~1000", bw)
	}
	for i := 1; i <= 12; i++ {
		simRoundApp(c, clk, rtt, 30, true)
		if _, bw, _ := c.state(); bw < 400 {
			t.Logf("bw %.0f after %d rounds at 300/s", bw, i)
			return
		}
	}
	_, bw, _ := c.state()
	t.Fatalf("bw %.0f after 12 app-limited rounds at 300/s, want < 400", bw)
}

// TestBBRLiteLossGuard: a round losing >10% of its packets caps BtlBw at
// that round's delivery rate; 1% loss does not.
func TestBBRLiteLossGuard(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	c := newBBRLite(16, 4, MaxWindow, clk.now)
	const rtt = 100 * time.Millisecond
	for i := 0; i < 25; i++ {
		simRound(c, clk, rtt, 100)
	}
	_, bw0, _ := c.state()
	for i := 0; i < 20; i++ {
		c.OnLost(1)
		simRound(c, clk, rtt, 100)
	}
	if _, bw, _ := c.state(); bw < bw0*0.9 {
		t.Fatalf("1%% loss: bw %.0f, was %.0f", bw, bw0)
	}
	for i := 0; i < 2; i++ { // the bottleneck now delivers 600/s, losing a third
		c.OnLost(30)
		simRound(c, clk, rtt, 60)
	}
	if _, bw, _ := c.state(); bw > 700 {
		t.Fatalf("after lossy rounds at 600/s: bw %.0f (was %.0f), want ~600", bw, bw0)
	}
}

// TestBBRLiteStartupCap: a startup window already above 2.885*BDP stays
// put instead of growing by every ACK.
func TestBBRLiteStartupCap(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	c := newBBRLite(400, 4, MaxWindow, clk.now)
	const rtt = 100 * time.Millisecond
	simRound(c, clk, rtt, 50) // 500/s: BDP 50, cap 145; BDP unknown yet, so it grows
	simRound(c, clk, rtt, 50)
	held := c.cwnd
	simRound(c, clk, rtt, 50)
	if m, _, _ := c.state(); m != bbrStartup {
		t.Fatalf("left startup early (mode %d)", m)
	}
	if c.cwnd != held || held > 500 {
		t.Fatalf("startup window %d -> %d above the cap (145), want it held", held, c.cwnd)
	}
}

// recCC records what the Session reports.
type recCC struct {
	delivered []int
	lost      int
}

func (r *recCC) OnAck(int, time.Duration)  {}
func (r *recCC) OnLoss()                   {}
func (r *recCC) Window() int               { return 1024 }
func (r *recCC) PacingRate() float64       { return 0 }
func (r *recCC) OnDelivered(n int, _ bool) { r.delivered = append(r.delivered, n) }
func (r *recCC) OnLost(n int)              { r.lost += n }

// sentSeqs runs a Session whose DATA sequence numbers go to a channel.
func sentSeqs(cc CongestionControl) (*Session, chan uint16) {
	ch := make(chan uint16, 1<<14)
	s := NewSession(Config{CC: cc}, func(b []byte) error {
		if typ, seq, _, err := Parse(b); err == nil && typ == TypeData {
			ch <- seq
		}
		return nil
	})
	return s, ch
}

func recvN(t *testing.T, ch chan uint16, n int) []uint16 {
	t.Helper()
	var got []uint16
	for len(got) < n {
		select {
		case seq := <-ch:
			got = append(got, seq)
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d packets sent", len(got), n)
		}
	}
	return got
}

// TestDeliveryHolesFromTriggerSeq: after 79 consecutive losses the SACK
// bitmap is empty while packets beyond it arrive; the trigger seq (not
// equal to cum) still marks the peer as having holes, so the ACK that
// finally moves cum over 100 packets counts one arrival, not 100.
func TestDeliveryHolesFromTriggerSeq(t *testing.T) {
	cc := &recCC{}
	s, ch := sentSeqs(cc)
	defer s.Close()
	go s.SendMessage(context.Background(), 1, nil, make([]byte, 100*defaultMaxPayload))
	recvN(t, ch, 100)
	s.OnPacket(MarshalAck(Ack{Seq: 80, Cum: 0, Rwnd: MaxWindow}))
	s.OnPacket(MarshalAck(Ack{Seq: 79, Cum: 100, Rwnd: MaxWindow}))
	if n := len(cc.delivered); n < 2 || cc.delivered[n-1] != 1 {
		t.Fatalf("delivered samples %v, want the cum jump counted as 1", cc.delivered)
	}
}

// TestTriggerSeqZeroAfterWrap: after the 12-bit seq wraps, DATA seq 0 is
// outstanding and lost; ACKs with trigger seq 0 (also "no DATA yet") must not
// mark it received. With 1, 2, 3 SACKed above it, it is retransmitted.
func TestTriggerSeqZeroAfterWrap(t *testing.T) {
	s, ch := sentSeqs(pacedCC{w: 1024})
	defer s.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for i := 0; i < 7; i++ {
			s.SendMessage(ctx, uint32(i+1), nil, make([]byte, 700*defaultMaxPayload))
		}
	}()
	for k := 1; k <= 4095; k++ {
		seq := recvN(t, ch, 1)[0]
		if seq != uint16(k) {
			t.Fatalf("packet %d has seq %d", k, seq)
		}
		s.OnPacket(MarshalAck(Ack{Seq: seq, Cum: seq, Rwnd: MaxWindow}))
	}
	if seq := recvN(t, ch, 1)[0]; seq != 0 {
		t.Fatalf("packet 4096 has seq %d, want 0", seq)
	}
	var lo uint32
	for k := 1; k <= 3; k++ {
		if seq := recvN(t, ch, 1)[0]; seq != uint16(k) {
			t.Fatalf("seq %d, want %d", seq, k)
		}
		lo |= 1 << k // bit i = seq cum+1+i = seq i (cum 4095)
		s.OnPacket(MarshalAck(Ack{Seq: 0, Cum: 4095, Rwnd: MaxWindow, SackLo: lo}))
	}
	deadline := time.After(time.Second)
	for {
		select {
		case seq := <-ch:
			if seq == 0 {
				return // retransmitted
			}
		case <-deadline:
			t.Fatal("DATA seq 0 was not retransmitted: trigger seq 0 falsely ACKed it")
		}
	}
}

// TestBandwidthDropEndToEnd: the bottleneck drops from 20 to 6 Mbit/s
// mid-transfer (64-packet drop-tail queue, linkemu.SetRate). The sender
// must follow it: the transfer completes, and once settled (from 2 s after
// the drop) loss stays under 5%. The transient (stale BtlBw paced into the
// slower link until the loss guard trips) is logged.
func TestBandwidthDropEndToEnd(t *testing.T) {
	lc := linkemu.Config{Delay: 40 * time.Millisecond, RateBps: 20e6, QueueLen: 64}
	c2s, s2c := lc, lc
	c2s.Seed, s2c.Seed = 59, 60
	cc := NewBBRLite(16, 4, MaxWindow)
	p := newPair(t, c2s, s2c, Config{}, Config{CC: cc})
	var atDrop, settled linkemu.Stats
	var bwBefore float64
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(3 * time.Second)
		atDrop = p.s2c.Stats()
		_, bwBefore, _ = cc.state()
		p.s2c.SetRate(6e6)
		time.Sleep(2 * time.Second)
		settled = p.s2c.Stats()
	}()
	gp := pipeline(t, p, 16<<20, 256<<10, 4, 120*time.Second)
	<-done
	end := p.s2c.Stats()
	_, bwAfter, _ := cc.state()
	pct := func(a, b linkemu.Stats) (uint64, uint64, float64) {
		sent, drop := b.Sent-a.Sent, b.Dropped-a.Dropped
		return sent, drop, float64(drop) / float64(sent)
	}
	ts, td, tl := pct(atDrop, settled)
	ss, sd, sl := pct(settled, end)
	t.Logf("goodput %.2f MB/s; bw %.0f -> %.0f pkt/s (link 6 Mbit/s ~528); first 2 s after the drop: sent %d dropped %d (%.2f%%); settled: sent %d dropped %d (%.2f%%)",
		gp/1e6, bwBefore, bwAfter, ts, td, 100*tl, ss, sd, 100*sl)
	if ss < 1000 {
		t.Fatalf("only %d packets after settling; transfer too short to judge", ss)
	}
	if sl >= 0.05 {
		t.Fatalf("settled loss after the rate drop %.2f%% >= 5%%", 100*sl)
	}
	if bwAfter > 700 {
		t.Fatalf("BtlBw %.0f after the drop, want ~528", bwAfter)
	}
}
