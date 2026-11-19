package linkemu

import (
	"encoding/binary"
	"sync"
	"testing"
	"time"
)

// collector records delivered packets (payload = 4-byte index + padding).
type collector struct {
	mu    sync.Mutex
	idx   []int
	times []time.Time
}

func (c *collector) deliver(b []byte) {
	c.mu.Lock()
	c.idx = append(c.idx, int(binary.BigEndian.Uint32(b)))
	c.times = append(c.times, time.Now())
	c.mu.Unlock()
}

func (c *collector) n() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.idx)
}

func pkt(i, size int) []byte {
	b := make([]byte, size)
	binary.BigEndian.PutUint32(b, uint32(i))
	return b
}

// waitSettled waits until every sent packet is either delivered or dropped.
func waitSettled(t *testing.T, l *Link, timeout time.Duration) Stats {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		s := l.Stats()
		if s.Delivered+s.Dropped == s.Sent {
			return s
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("link did not settle: %+v", l.Stats())
	return Stats{}
}

func TestDelay(t *testing.T) {
	c := &collector{}
	l := New(Config{Delay: 80 * time.Millisecond, Seed: 1}, c.deliver)
	defer l.Close()
	start := time.Now()
	for i := 0; i < 100; i++ {
		l.Send(pkt(i, 64))
	}
	s := waitSettled(t, l, 5*time.Second)
	if s.Delivered != 100 {
		t.Fatalf("delivered %d", s.Delivered)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, ts := range c.times {
		if d := ts.Sub(start); d < 80*time.Millisecond {
			t.Fatalf("packet %d arrived after %v", i, d)
		}
	}
}

func TestLossRate(t *testing.T) {
	c := &collector{}
	l := New(Config{Loss: 0.01, Seed: 42}, c.deliver)
	defer l.Close()
	const n = 100000
	for i := 0; i < n; i++ {
		l.Send(pkt(i, 16))
	}
	s := waitSettled(t, l, 10*time.Second)
	frac := float64(s.Dropped) / n
	if frac < 0.008 || frac > 0.012 {
		t.Fatalf("loss fraction %.4f outside 0.8-1.2%%", frac)
	}
}

func TestBurstLoss(t *testing.T) {
	c := &collector{}
	l := New(Config{BurstLoss: 0.01, BurstLen: 10, Seed: 7}, c.deliver)
	defer l.Close()
	const n = 100000
	for i := 0; i < n; i++ {
		l.Send(pkt(i, 16))
	}
	waitSettled(t, l, 10*time.Second)
	// Analyse run lengths of dropped packets.
	got := make(map[int]bool)
	c.mu.Lock()
	for _, i := range c.idx {
		got[i] = true
	}
	c.mu.Unlock()
	runs, total, cur := 0, 0, 0
	for i := 0; i < n; i++ {
		if !got[i] {
			cur++
			continue
		}
		if cur > 0 {
			runs++
			total += cur
			cur = 0
		}
	}
	if cur > 0 {
		runs++
		total += cur
	}
	if runs == 0 {
		t.Fatal("no bursts")
	}
	mean := float64(total) / float64(runs)
	if mean < 7 || mean > 14 {
		t.Fatalf("mean burst length %.2f, want about 10", mean)
	}
}

func TestRateCap(t *testing.T) {
	c := &collector{}
	l := New(Config{RateBps: 20e6, Seed: 1}, c.deliver)
	defer l.Close()
	start := time.Now()
	const size, n = 1000, 2000 // 2 MB
	for i := 0; i < n; i++ {
		l.Send(pkt(i, size))
	}
	s := waitSettled(t, l, 10*time.Second)
	el := time.Since(start)
	if s.Delivered != n {
		t.Fatalf("delivered %d", s.Delivered)
	}
	if el < 750*time.Millisecond {
		t.Fatalf("2 MB at 20 Mbit/s took only %v", el)
	}
	if el > 3*time.Second {
		t.Fatalf("took far too long: %v", el)
	}
}

func TestOutage(t *testing.T) {
	c := &collector{}
	l := New(Config{Outages: []Outage{{At: 100 * time.Millisecond, For: 200 * time.Millisecond}}, Seed: 1}, c.deliver)
	defer l.Close()
	start := time.Now()
	sentIn, sentOut := 0, 0
	for i := 0; i < 80; i++ {
		el := time.Since(start)
		// Stay clear of the window edges to tolerate scheduling noise.
		switch {
		case el > 130*time.Millisecond && el < 270*time.Millisecond:
			l.Send(pkt(i, 16))
			sentIn++
		case el < 70*time.Millisecond || el > 330*time.Millisecond:
			l.Send(pkt(i, 16))
			sentOut++
		}
		time.Sleep(5 * time.Millisecond)
	}
	s := waitSettled(t, l, 5*time.Second)
	if sentIn == 0 || sentOut == 0 {
		t.Fatalf("test did not exercise both regions: in=%d out=%d", sentIn, sentOut)
	}
	if s.Dropped != uint64(sentIn) {
		t.Fatalf("dropped %d, want %d (all packets sent in outage)", s.Dropped, sentIn)
	}
	if s.Delivered != uint64(sentOut) {
		t.Fatalf("delivered %d, want %d", s.Delivered, sentOut)
	}
}

func TestReorder(t *testing.T) {
	c := &collector{}
	l := New(Config{Delay: 20 * time.Millisecond, Reorder: 0.05, Seed: 3}, c.deliver)
	defer l.Close()
	const n = 2000
	for i := 0; i < n; i++ {
		l.Send(pkt(i, 16))
		if i%10 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	s := waitSettled(t, l, 5*time.Second)
	if s.Delivered != n {
		t.Fatalf("delivered %d want %d", s.Delivered, n)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[int]bool)
	inversions := 0
	for k, i := range c.idx {
		if seen[i] {
			t.Fatalf("packet %d duplicated", i)
		}
		seen[i] = true
		if k > 0 && i < c.idx[k-1] {
			inversions++
		}
	}
	if inversions == 0 {
		t.Fatal("no reordering observed")
	}
}

func dropPattern(t *testing.T, seed int64) map[int]bool {
	c := &collector{}
	l := New(Config{Loss: 0.05, BurstLoss: 0.01, BurstLen: 4, Jitter: time.Millisecond, Seed: seed}, c.deliver)
	defer l.Close()
	const n = 5000
	for i := 0; i < n; i++ {
		l.Send(pkt(i, 16))
	}
	waitSettled(t, l, 10*time.Second)
	got := make(map[int]bool)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, i := range c.idx {
		got[i] = true
	}
	return got
}

func TestDeterministic(t *testing.T) {
	a, b, other := dropPattern(t, 99), dropPattern(t, 99), dropPattern(t, 100)
	if len(a) == 5000 || len(a) == 0 {
		t.Fatalf("degenerate pattern: %d delivered", len(a))
	}
	if len(a) != len(b) {
		t.Fatalf("same seed differs: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if !b[i] {
			t.Fatalf("same seed differs at packet %d", i)
		}
	}
	same := len(a) == len(other)
	if same {
		for i := range a {
			if !other[i] {
				same = false
				break
			}
		}
	}
	if same {
		t.Fatal("different seeds gave identical pattern")
	}
}

func TestCloseStopsDelivery(t *testing.T) {
	var mu sync.Mutex
	closed := false
	late := false
	l := New(Config{Delay: 30 * time.Millisecond, Seed: 1}, func([]byte) {
		mu.Lock()
		if closed {
			late = true
		}
		mu.Unlock()
	})
	for i := 0; i < 50; i++ {
		l.Send(pkt(i, 8))
	}
	time.Sleep(20 * time.Millisecond)
	l.Close()
	mu.Lock()
	closed = true
	mu.Unlock()
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if late {
		t.Fatal("deliver called after Close returned")
	}
	l.Send(pkt(1, 8)) // must not panic or block
}

func TestJitterKeepsFIFO(t *testing.T) {
	c := &collector{}
	l := New(Config{Delay: 10 * time.Millisecond, Jitter: 20 * time.Millisecond, Seed: 5}, c.deliver)
	defer l.Close()
	const n = 500
	for i := 0; i < n; i++ {
		l.Send(pkt(i, 16))
	}
	if s := waitSettled(t, l, 5*time.Second); s.Delivered != n {
		t.Fatalf("delivered %d", s.Delivered)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, i := range c.idx {
		if i != k {
			t.Fatalf("position %d got packet %d: jitter reordered without Reorder", k, i)
		}
	}
}

func TestQueueLenDropTail(t *testing.T) {
	// 1000-byte packets at 8 Mbit/s serialize in 1 ms each. A burst of 100
	// with QueueLen 10 keeps the first 10 and drops the rest; after the
	// queue drains, packets are accepted again.
	c := &collector{}
	l := New(Config{RateBps: 8e6, QueueLen: 10, Seed: 1}, c.deliver)
	defer l.Close()
	for i := 0; i < 100; i++ {
		l.Send(pkt(i, 1000))
	}
	s := waitSettled(t, l, 5*time.Second)
	if s.Delivered != 10 || s.Dropped != 90 || s.QueueDropped != 90 {
		t.Fatalf("burst: %+v, want 10 delivered, 90 queue drops", s)
	}
	c.mu.Lock()
	for i, idx := range c.idx {
		if idx != i {
			t.Fatalf("delivered %v, want the first 10 in order", c.idx)
		}
	}
	c.mu.Unlock()
	// Paced at the link rate: nothing dropped.
	for i := 0; i < 50; i++ {
		l.Send(pkt(100+i, 1000))
		time.Sleep(1100 * time.Microsecond)
	}
	s = waitSettled(t, l, 5*time.Second)
	if s.QueueDropped != 90 || s.Delivered != 60 {
		t.Fatalf("paced: %+v, want no new drops", s)
	}
	// QueueLen without RateBps is ignored (no queue forms).
	l2 := New(Config{QueueLen: 1, Seed: 1}, func([]byte) {})
	defer l2.Close()
	for i := 0; i < 100; i++ {
		l2.Send(pkt(i, 1000))
	}
	if s := waitSettled(t, l2, 5*time.Second); s.Dropped != 0 {
		t.Fatalf("no rate limit: %+v", s)
	}
}

func TestSetRate(t *testing.T) {
	c := &collector{}
	l := New(Config{RateBps: 80e6, Seed: 1}, c.deliver) // 1000-byte packet: 0.1 ms
	defer l.Close()
	start := time.Now()
	for i := 0; i < 10; i++ {
		l.Send(pkt(i, 1000))
	}
	waitSettled(t, l, time.Second)
	fast := time.Since(start)
	l.SetRate(8e6) // 1 ms per packet
	start = time.Now()
	for i := 0; i < 50; i++ {
		l.Send(pkt(10+i, 1000))
	}
	waitSettled(t, l, 5*time.Second)
	if slow := time.Since(start); slow < 45*time.Millisecond || fast > 40*time.Millisecond {
		t.Fatalf("10 packets at 80 Mbit/s took %v, 50 at 8 Mbit/s took %v", fast, slow)
	}
}
