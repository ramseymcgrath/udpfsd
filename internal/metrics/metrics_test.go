package metrics

import (
	"net"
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
	for i := 0; i < 1000; i++ {
		s.Gauge("x", 1)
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
