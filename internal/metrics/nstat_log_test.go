package metrics

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type logRec struct {
	mu    sync.Mutex
	lines []string
}

func (l *logRec) logf(f string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(f, a...))
}

func (l *logRec) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

func (l *logRec) wait(n int) []string {
	deadline := time.Now().Add(2 * time.Second)
	for len(l.get()) < n && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	return l.get()
}

// I3: IOP events and udptty printf lines from live-session IPs reach the
// server log with a ps2: prefix and the client IP; NSTAT lines are not
// logged, long lines are cut, control bytes neutralized, and the rate is
// capped per IP with drops counted.
func TestNSTATLogsChatter(t *testing.T) {
	r, lg := &rec{}, &logRec{}
	live := true
	var mu sync.Mutex
	l, err := listenNSTAT("127.0.0.1:0", func(net.IP) (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		return "a1b2c3d4", live
	}, r, lg.logf)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	c, err := net.Dial("udp4", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	c.Write([]byte("udprdma: stall n=3 lost=1\nNSTAT a=1\nIOP free 812 KiB\r\n"))
	c.Write([]byte("ready udpfs\x1b[2J\n"))
	c.Write([]byte("prefetch stack high-water 412")) // printf without '\n'
	c.Write([]byte(strings.Repeat("x", 600) + "\n"))
	got := lg.wait(5)
	want := []string{
		"ps2: 127.0.0.1 udprdma: stall n=3 lost=1",
		"ps2: 127.0.0.1 IOP free 812 KiB",
		"ps2: 127.0.0.1 ready udpfs.[2J",
		"ps2: 127.0.0.1 prefetch stack high-water 412",
		"ps2: 127.0.0.1 " + strings.Repeat("x", maxLogLine) + "...(cut)",
	}
	if len(got) != len(want) {
		t.Fatalf("logged %d lines: %q", len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d: %q, want %q", i, got[i], want[i])
		}
	}
	if g := waitN(r, 1); len(g) != 1 || g[0] != "ps2.client.a|session:a1b2c3d4" {
		t.Fatalf("NSTAT line not forwarded: %v", g)
	}

	// Flood: 100 lines at once -> the burst (<= 20, minus tokens used
	// above) is logged, the rest counted.
	var b strings.Builder
	for i := 0; i < 100; i++ {
		fmt.Fprintf(&b, "flood %d\n", i)
	}
	c.Write([]byte(b.String()))
	time.Sleep(200 * time.Millisecond)
	n := len(lg.get()) - len(want)
	if n < 10 || n > logLinesPerSec {
		t.Fatalf("flood: %d lines logged", n)
	}
	if st := l.Stats(); st.LogDropped != uint64(100-n) || st.RateLimited != 0 {
		t.Fatalf("stats %+v (logged %d)", st, n)
	}
	// After the bucket refills, the next line notes the drops.
	time.Sleep(1100 * time.Millisecond)
	c.Write([]byte("after flood\n"))
	all := lg.wait(len(want) + n + 1)
	last := all[len(all)-1]
	if !strings.HasPrefix(last, "ps2: 127.0.0.1 after flood") || !strings.Contains(last, fmt.Sprintf("(%d lines dropped", 100-n)) {
		t.Fatalf("last: %q", last)
	}

	// Not a live session's IP: nothing logged.
	mu.Lock()
	live = false
	mu.Unlock()
	before := len(lg.get())
	c.Write([]byte("stranger\n"))
	time.Sleep(150 * time.Millisecond)
	if len(lg.get()) != before {
		t.Fatalf("logged a line from an IP without a session: %q", lg.get()[before:])
	}
}

// The listener binds with SO_REUSEADDR, so a debug listener can share the
// port and both see a broadcast-style datagram (Linux: exact duplicate
// binds with SO_REUSEADDR on every socket; BSD/macOS needs SO_REUSEPORT).
func TestNSTATPortShared(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("duplicate UDP binds with SO_REUSEADDR alone are Linux behaviour")
	}
	r := &rec{}
	l, err := listenNSTAT("127.0.0.1:0", func(net.IP) (string, bool) { return "a1b2c3d4", true }, r, (&logRec{}).logf)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	lc := net.ListenConfig{Control: reuseAddrControl}
	dbg, err := lc.ListenPacket(context.Background(), "udp4", l.Addr().String())
	if err != nil {
		t.Fatalf("second listener on the NSTAT port: %v", err)
	}
	dbg.Close()
}
