package metrics

import (
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestStatsdFormat(t *testing.T) {
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	s, err := NewStatsd(pc.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	read := func() string {
		pc.SetReadDeadline(time.Now().Add(2 * time.Second))
		b := make([]byte, 1500)
		n, _, err := pc.ReadFrom(b)
		if err != nil {
			t.Fatal(err)
		}
		return string(b[:n])
	}
	s.Gauge("udpfsd.cwnd", 32, "session:a1b2c3d4")
	if got, want := read(), "udpfsd.cwnd:32|g|#session:a1b2c3d4"; got != want {
		t.Fatalf("gauge: %q want %q", got, want)
	}
	s.Count("udpfsd.stall", 1, "session:a1b2c3d4", "peer:10.0.0.2")
	if got, want := read(), "udpfsd.stall:1|c|#session:a1b2c3d4,peer:10.0.0.2"; got != want {
		t.Fatalf("count: %q want %q", got, want)
	}
	s.Histogram("udpfsd.request_ms", 1.5)
	if got, want := read(), "udpfsd.request_ms:1.5|h"; got != want {
		t.Fatalf("histogram: %q want %q", got, want)
	}
}

func TestStatsdNeverBlocksOrFails(t *testing.T) {
	// Nothing listens: sends may error (ICMP), which must be swallowed.
	s, err := NewStatsd("127.0.0.1:9")
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	for i := 0; i < 1000; i++ {
		s.Gauge("x", 1)
	}
	if d := time.Since(t0); d > 2*time.Second {
		t.Fatalf("1000 sends took %v", d)
	}
	if e := s.(*Statsd).Errors(); e > 1000 {
		t.Fatalf("errors %d > sends", e)
	}
	Nop().Gauge("x", 1)
}

func TestParseNSTAT(t *testing.T) {
	m, ok := ParseNSTAT("NSTAT rtt=81 hit=120 miss=3")
	if !ok || len(m) != 3 || m["rtt"] != 81 || m["hit"] != 120 || m["miss"] != 3 {
		t.Fatalf("got %v %v", m, ok)
	}
	if _, ok := ParseNSTAT("hello"); ok {
		t.Fatal("non-NSTAT line accepted")
	}
	m, ok = ParseNSTAT("NSTAT a=1 bogus b=x c=2 =5 d=\r\n")
	if !ok || len(m) != 2 || m["a"] != 1 || m["c"] != 2 {
		t.Fatalf("malformed pairs not skipped: %v %v", m, ok)
	}
	// udptty may prefix the line.
	if m, ok = ParseNSTAT("[ee] NSTAT Rtt-ms=7\n"); !ok || m["rtt_ms"] != 7 {
		t.Fatalf("prefix/sanitize: %v %v", m, ok)
	}
	if _, ok = ParseNSTAT("NSTAT"); ok {
		t.Fatal("empty NSTAT accepted")
	}
	// Caps: 32 keys, 512 bytes.
	line := "NSTAT"
	for i := 0; i < 40; i++ {
		line += " k" + string(rune('a'+i%26)) + string(rune('a'+i/26)) + "=1"
	}
	if m, ok = ParseNSTAT(line); !ok || len(m) != 32 {
		t.Fatalf("key cap: %d %v", len(m), ok)
	}
	long := "NSTAT"
	for len(long) <= 512 {
		long += " a=1"
	}
	if _, ok = ParseNSTAT(long); ok {
		t.Fatal("oversize line accepted")
	}
}

type rec struct {
	mu sync.Mutex
	g  []string
}

func (r *rec) Gauge(n string, v float64, tags ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := n
	for _, t := range tags {
		s += "|" + t
	}
	r.g = append(r.g, s)
}
func (r *rec) Count(string, int64, ...string)       {}
func (r *rec) Histogram(string, float64, ...string) {}
func (r *rec) get() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.g...)
}

func TestNSTATOnlyKnownPeers(t *testing.T) {
	r := &rec{}
	known := false
	var mu sync.Mutex
	l, err := ListenNSTAT("127.0.0.1:0", func(ip net.IP) (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		return "a1b2c3d4", known && ip.Equal(net.IPv4(127, 0, 0, 1))
	}, r)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	c, err := net.Dial("udp4", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	c.Write([]byte("NSTAT rtt=81 hit=120\n"))
	time.Sleep(200 * time.Millisecond)
	if got := r.get(); len(got) != 0 {
		t.Fatalf("unknown peer forwarded: %v", got)
	}
	mu.Lock()
	known = true
	mu.Unlock()
	c.Write([]byte("junk\r\nNSTAT rtt=81 hit=120\r\n"))
	deadline := time.Now().Add(2 * time.Second)
	for len(r.get()) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := r.get()
	if len(got) != 2 {
		t.Fatalf("got %v", got)
	}
	m := map[string]bool{got[0]: true, got[1]: true}
	if !m["ps2.client.rtt|session:a1b2c3d4"] || !m["ps2.client.hit|session:a1b2c3d4"] {
		t.Fatalf("got %v", got)
	}
}

func newTestListener(t *testing.T, r Sink) (*NSTATListener, net.Conn) {
	t.Helper()
	l, err := ListenNSTAT("127.0.0.1:0", func(net.IP) (string, bool) { return "a1b2c3d4", true }, r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	c, err := net.Dial("udp4", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return l, c
}

func waitN(r *rec, n int) []string {
	deadline := time.Now().Add(2 * time.Second)
	for len(r.get()) < n && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	return r.get()
}

func TestNSTATFraming(t *testing.T) {
	r := &rec{}
	l, c := newTestListener(t, r)
	// Two terminated lines in one datagram (one CRLF): both accepted.
	c.Write([]byte("NSTAT a=1\r\nNSTAT b=2\n"))
	if got := waitN(r, 2); len(got) != 2 {
		t.Fatalf("two lines: %v", got)
	}
	time.Sleep(150 * time.Millisecond)
	// Unterminated truncated line is ignored; the terminated one before it is kept.
	c.Write([]byte("NSTAT c=3\nNSTAT d=4 e="))
	got := waitN(r, 3)
	time.Sleep(50 * time.Millisecond)
	got = r.get()
	if len(got) != 3 || got[2] != "ps2.client.c|session:a1b2c3d4" {
		t.Fatalf("got %v", got)
	}
	time.Sleep(150 * time.Millisecond)
	c.Write([]byte("NSTAT f=5"))
	time.Sleep(100 * time.Millisecond)
	if got = r.get(); len(got) != 3 {
		t.Fatalf("unterminated accepted: %v", got)
	}
	if st := l.Stats(); st.Unterminated != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestNSTATRateLimit(t *testing.T) {
	r := &rec{}
	l, c := newTestListener(t, r)
	c.Write([]byte("NSTAT a=1\n"))
	waitN(r, 1)
	c.Write([]byte("NSTAT a=2\n")) // within 100 ms: dropped
	time.Sleep(50 * time.Millisecond)
	if len(r.get()) != 1 || l.Stats().RateLimited != 1 {
		t.Fatalf("got %v %+v", r.get(), l.Stats())
	}
	time.Sleep(150 * time.Millisecond)
	c.Write([]byte("NSTAT a=3\n"))
	if got := waitN(r, 2); len(got) != 2 {
		t.Fatalf("after gap: %v", got)
	}
}

func TestNSTATKeyCap(t *testing.T) {
	r := &rec{}
	l, c := newTestListener(t, r)
	send := func(from, to int) {
		line := "NSTAT"
		for i := from; i < to; i++ {
			line += fmt.Sprintf(" k%d=1", i)
		}
		c.Write([]byte(line + "\n"))
		time.Sleep(150 * time.Millisecond)
	}
	send(0, 30)
	send(30, 60)
	send(60, 90) // only 4 new keys fit under 64
	send(0, 5)   // existing keys still forwarded
	if got := r.get(); len(got) != 64+5 {
		t.Fatalf("forwarded %d", len(got))
	}
	if st := l.Stats(); st.KeysDropped != 26 {
		t.Fatalf("stats %+v", st)
	}
}

func TestNSTATChatterDoesNotCauseDrops(t *testing.T) {
	r := &rec{}
	l, c := newTestListener(t, r)
	c.Write([]byte("NSTAT a=1\n"))
	waitN(r, 1)
	time.Sleep(120 * time.Millisecond)
	for i := 0; i < 5; i++ { // console chatter, one unterminated
		c.Write([]byte("[iop] hello world\n"))
		c.Write([]byte("partial printf"))
	}
	c.Write([]byte("NSTAT a=2\n"))
	if got := waitN(r, 2); len(got) != 2 {
		t.Fatalf("got %v", got)
	}
	if st := l.Stats(); st != (NSTATStats{}) {
		t.Fatalf("chatter counted as drops: %+v", st)
	}
}

func TestNSTATGaugeCapPerDatagram(t *testing.T) {
	r := &rec{}
	l, c := newTestListener(t, r)
	line := "NSTAT"
	for k := 0; k < 32; k++ {
		line += fmt.Sprintf(" k%d=1", k)
	}
	c.Write([]byte(strings.Repeat(line+"\n", 10))) // 320 gauges, 32 distinct keys
	waitN(r, 64)
	time.Sleep(150 * time.Millisecond)
	if n := len(r.get()); n != maxGaugesPerDatagram {
		t.Fatalf("forwarded %d, want %d", n, maxGaugesPerDatagram)
	}
	if st := l.Stats(); st.GaugesDropped != 256 {
		t.Fatalf("stats %+v", st)
	}
}
