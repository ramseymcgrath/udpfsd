package udpfsd2

import (
	"bytes"
	"errors"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/internal/fs"
	"github.com/pcm720/udpfsd/internal/linkemu"
	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udpfs2client"
	"github.com/pcm720/udpfsd/udprdma2"
)

const (
	oRDONLY = udpfs.Flag_ReadOnly
	oRDWR   = udpfs.Flag_ReadWrite
)

// countingFS counts positional writes and can slow down reads of files
// whose name matches slowSuffix (stands in for an expensive decompression).
type countingFS struct {
	*fs.Backend
	writes     atomic.Int64
	slowSuffix atomic.Pointer[string]
	slowFor    atomic.Int64 // ns
	slowWrite  atomic.Int64 // ns
	panicAt    atomic.Int64 // ReadAt at this offset panics (0 = never)
	names      sync.Map     // handle -> path
}

func (c *countingFS) Open(path string, flag int, isDir bool) (int32, udpfs.StatInfo, error) {
	h, st, err := c.Backend.Open(path, flag, isDir)
	if err == nil && h > 0 {
		c.names.Store(h, path)
	}
	return h, st, err
}

func (c *countingFS) ReadAt(h int32, off int64, buf []byte) (int, error) {
	if at := c.panicAt.Load(); at != 0 && off == at {
		panic("injected ReadAt panic")
	}
	if suf := c.slowSuffix.Load(); suf != nil {
		if p, ok := c.names.Load(h); ok && strings.HasSuffix(p.(string), *suf) {
			time.Sleep(time.Duration(c.slowFor.Load()))
		}
	}
	return c.Backend.ReadAt(h, off, buf)
}

func (c *countingFS) WriteAt(h int32, off int64, b []byte) (int, error) {
	time.Sleep(time.Duration(c.slowWrite.Load()))
	c.writes.Add(1)
	return c.Backend.WriteAt(h, off, b)
}

func (c *countingFS) WriteCur(h int32, b []byte) (int, error) {
	c.writes.Add(1)
	return c.Backend.WriteCur(h, b)
}

type env struct {
	root string
	fs   *countingFS
	srv  *Server
}

func newEnv(t *testing.T, cfg Config) *env {
	t.Helper()
	root := t.TempDir()
	be, err := fs.NewBackend(fs.WithFSRoot(root), fs.WithCompression(), fs.WithCompressionCacheSize(4))
	if err != nil {
		t.Fatal(err)
	}
	e := &env{root: root, fs: &countingFS{Backend: be}}
	cfg.FS = e.fs
	if cfg.AuthFailLimit == 0 {
		cfg.AuthFailLimit = -1 // tests that refuse HELLOs on purpose; see TestAuthLockout
	}
	cfg.DiscoveryAddr = "127.0.0.1:0"
	cfg.DataAddr = "127.0.0.1:0"
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	e.srv = srv
	return e
}

func (e *env) file(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(e.root, name), data, 0644); err != nil {
		t.Fatal(err)
	}
}

func randBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func dial(t *testing.T, addr string, sid uint32, opts udpfs2client.Options) *udpfs2client.Client {
	t.Helper()
	if opts.LocalAddr == "" {
		opts.LocalAddr = "127.0.0.1:0"
	}
	c, err := udpfs2client.Dial(addr, sid, opts)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// readPipelined reads [0,size) in chunk-sized reads with depth outstanding.
func readPipelined(t *testing.T, c *udpfs2client.Client, h udpfs2client.Handle, size, chunk, depth int) []byte {
	t.Helper()
	out := make([]byte, 0, size)
	var q []<-chan udpfs2client.ReadResult
	off := 0
	for off < size || len(q) > 0 {
		for len(q) < depth && off < size {
			n := chunk
			if size-off < n {
				n = size - off
			}
			q = append(q, c.ReadAsync(h, int64(off), n))
			off += n
		}
		select {
		case r := <-q[0]:
			if r.Err != nil {
				t.Fatalf("read at %d: %v", len(out), r.Err)
			}
			out = append(out, r.Data...)
		case <-time.After(60 * time.Second):
			t.Fatalf("read at %d timed out", len(out))
		}
		q = q[1:]
	}
	return out
}

func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

var wan = linkemu.Config{Delay: 20 * time.Millisecond, Jitter: 5 * time.Millisecond, Loss: 0.005, Seed: 1}

func TestReadFileE2E(t *testing.T) {
	e := newEnv(t, Config{})
	data := randBytes(1, 8<<20)
	e.file(t, "game.iso", data)
	s2c := wan
	s2c.Seed = 2
	p := newProxy(t, e.srv, wan, s2c)
	c := dial(t, p.Disc(), 0x1001, udpfs2client.Options{})
	h, err := c.Open("game.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	got := readPipelined(t, c, h, len(data), 64<<10, 4)
	if !bytes.Equal(got, data) {
		t.Fatal("8 MiB pipelined read differs")
	}
	// Past EOF: short read, then empty.
	if b, err := c.Read(h, int64(len(data)-100), 4096); err != nil || !bytes.Equal(b, data[len(data)-100:]) {
		t.Fatalf("tail read: %d bytes, %v", len(b), err)
	}
	if b, err := c.Read(h, int64(len(data)), 4096); err != nil || len(b) != 0 {
		t.Fatalf("EOF read: %d bytes, %v", len(b), err)
	}
}

func TestCompressedRead(t *testing.T) {
	e := newEnv(t, Config{})
	cso, err := os.ReadFile("../fs/compression/test/test.cso")
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile("../fs/compression/test/test.iso")
	if err != nil {
		t.Fatal(err)
	}
	e.file(t, "game.cso", cso)
	c := dial(t, e.srv.DiscoveryAddr().String(), 0x1002, udpfs2client.Options{})
	h, err := c.Open("game.cso.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	got := readPipelined(t, c, h, len(want), 48<<10, 4)
	if !bytes.Equal(got, want) {
		t.Fatal("CSO read differs from decompressed bytes")
	}
	// Random-order reads go through ReadAt, not a shared position.
	for _, off := range []int{len(want) - 5000, 0, 777777, 2048} {
		b, err := c.Read(h, int64(off), 3000)
		n := min(3000, len(want)-off)
		if err != nil || !bytes.Equal(b, want[off:off+n]) {
			t.Fatalf("read at %d: %v", off, err)
		}
	}
}

func TestLargeReadNoPanic(t *testing.T) {
	e := newEnv(t, Config{})
	data := randBytes(3, 3<<20)
	e.file(t, "big.bin", data)
	c := dial(t, e.srv.DiscoveryAddr().String(), 0x1003, udpfs2client.Options{})
	h, err := c.Open("big.bin", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Read(h, 4096, 512<<10)
	if err != nil || !bytes.Equal(b, data[4096:4096+512<<10]) {
		t.Fatalf("512 KiB read: %d bytes, %v", len(b), err)
	}
	b, err = c.Read(h, 0, MaxRead)
	if err != nil || !bytes.Equal(b, data[:MaxRead]) {
		t.Fatalf("1 MiB read: %d bytes, %v", len(b), err)
	}
	// Over the cap: an error reply, and the session keeps working.
	_, err = c.Read(h, 0, MaxRead+4096)
	var en udpfs.Errno
	if !errors.As(err, &en) || en != -udpfs.EINVAL {
		t.Fatalf("over-cap read: %v, want EINVAL", err)
	}
	if b, err := c.Read(h, 0, 100); err != nil || !bytes.Equal(b, data[:100]) {
		t.Fatalf("read after over-cap: %v", err)
	}
	// The v1 backend path no longer panics on a large READ either.
	be := e.fs.Backend
	h1, _, err := be.Open("big.bin", os.O_RDONLY, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := be.Read(h1, 1<<20, make([]byte, 128<<10)); err == nil {
		t.Fatal("v1 Read over buffer: want error")
	}
	if _, err := be.Bread(h1, 0, 1024, make([]byte, 128<<10)); err == nil {
		t.Fatal("v1 Bread over buffer: want error")
	}
}

// Review Focus 5: a write whose reply is lost is re-issued after a stall,
// after a rebind and after a resume HELLO; a duplicate HELLO arrives too.
// The write must reach the file exactly once.
func TestWriteExactlyOnce(t *testing.T) {
	e := newEnv(t, Config{})
	orig := bytes.Repeat([]byte{0xAA}, 64<<10)
	e.file(t, "vmc.bin", orig)
	link := linkemu.Config{Delay: 5 * time.Millisecond}
	p := newProxy(t, e.srv, link, link)
	c := dial(t, p.Disc(), 0x1004, udpfs2client.Options{StallTimeout: 300 * time.Millisecond})
	h, err := c.Open("vmc.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	payload := randBytes(4, 16<<10)

	// Lose every reply DATA packet (WRITE_DONE) from now on.
	p.setDrop(nil, func(b []byte) bool { return len(b) > 0 && b[0]&0xF == udprdma2.TypeData })
	done := make(chan error, 1)
	go func() { done <- c.Write(h, 4096, payload) }()
	waitFor(t, "write applied", 5*time.Second, func() bool { return e.fs.writes.Load() == 1 })
	waitFor(t, "stall re-issue", 5*time.Second, func() bool { return c.Stats().Reissued >= 1 })

	r := c.Stats().Reissued
	if err := c.Rebind("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "rebind re-issue", 5*time.Second, func() bool { return c.Stats().Reissued > r })
	if !c.LastHelloResumed() {
		t.Fatal("HELLO_ACK after rebind: resumed flag not set")
	}
	if e.srv.Stats().Rebinds != 1 {
		t.Fatalf("server rebinds = %d, want 1", e.srv.Stats().Rebinds)
	}
	resets, resumes := e.srv.Stats().Resets, e.srv.Stats().Resumes
	if err := c.RepeatHello(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "server handled the duplicate HELLO", 3*time.Second, func() bool { return e.srv.Stats().Resumes > resumes })
	if got := e.srv.Stats().Resets; got != resets {
		t.Fatalf("duplicate HELLO (same epoch) reset the session: %d -> %d", resets, got)
	}
	r = c.Stats().Reissued
	if err := c.Resume(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "resume re-issue", 5*time.Second, func() bool { return c.Stats().Reissued > r })

	p.setDrop(nil, nil)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("write: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("write never completed")
	}
	if n := e.fs.writes.Load(); n != 1 {
		t.Fatalf("write applied %d times", n)
	}
	retries := c.Stats().Reissued
	waitFor(t, "dedupe counter == retries", 3*time.Second, func() bool { return e.srv.Stats().WriteDups == retries })
	if retries < 3 {
		t.Fatalf("only %d retries", retries)
	}
	got, _ := os.ReadFile(filepath.Join(e.root, "vmc.bin"))
	want := append([]byte(nil), orig...)
	copy(want[4096:], payload)
	if !bytes.Equal(got, want) {
		t.Fatal("file content wrong")
	}
	// The session still works and a new write is applied.
	if err := c.Write(h, 0, []byte{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	if n := e.fs.writes.Load(); n != 2 {
		t.Fatalf("second write: applied count %d", n)
	}
	t.Logf("retries=%d dups=%d", retries, e.srv.Stats().WriteDups)
}

func TestRebindResume(t *testing.T) {
	e := newEnv(t, Config{})
	data := randBytes(5, 6<<20)
	e.file(t, "game.iso", data)
	s2c := wan
	s2c.Seed = 7
	p := newProxy(t, e.srv, wan, s2c)
	c := dial(t, p.Disc(), 0x1005, udpfs2client.Options{})
	if c.LastHelloResumed() {
		t.Fatal("first HELLO_ACK: resumed set")
	}
	h, err := c.Open("game.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		got = readPipelined(t, c, h, len(data), 64<<10, 4)
	}()
	time.Sleep(400 * time.Millisecond)
	if err := c.Rebind("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	<-readDone
	if !bytes.Equal(got, data) {
		t.Fatal("read across rebind differs")
	}
	if !c.LastHelloResumed() {
		t.Fatal("HELLO_ACK after rebind: resumed flag not set")
	}
	if e.srv.Stats().Rebinds < 1 {
		t.Fatal("server counted no rebind")
	}
}

func TestTwoSessionsIsolated(t *testing.T) {
	e := newEnv(t, Config{})
	suf := ".cso.iso"
	e.fs.slowSuffix.Store(&suf)
	e.fs.slowFor.Store(int64(300 * time.Millisecond))
	cso, err := os.ReadFile("../fs/compression/test/test.cso")
	if err != nil {
		t.Fatal(err)
	}
	e.file(t, "slow.cso", cso)
	raw := randBytes(6, 1<<20)
	e.file(t, "raw.bin", raw)
	addr := e.srv.DiscoveryAddr().String()
	a := dial(t, addr, 0x2001, udpfs2client.Options{})
	b := dial(t, addr, 0x2002, udpfs2client.Options{})
	ha, err := a.Open("slow.cso.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := b.Open("raw.bin", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // session A keeps its worker busy "decompressing"
		defer wg.Done()
		for off := int64(0); ; off += 64 << 10 {
			select {
			case <-stop:
				return
			default:
			}
			<-a.ReadAsync(ha, off%(1<<20), 64<<10)
		}
	}()
	time.Sleep(100 * time.Millisecond)
	var worst time.Duration
	for i := 0; i < 20; i++ {
		t0 := time.Now()
		got, err := b.Read(hb, int64(i)*4096, 4096)
		d := time.Since(t0)
		if err != nil || !bytes.Equal(got, raw[i*4096:(i+1)*4096]) {
			t.Fatalf("session B read %d: %v", i, err)
		}
		worst = max(worst, d)
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if worst >= 50*time.Millisecond {
		t.Fatalf("session B worst read latency %v while A decompresses (want < 50ms)", worst)
	}
	t.Logf("session B worst latency %v", worst)
}

// R4: an outage longer than the server's dead-peer deadline still resumes
// through the normal HELLO path, with the session's handles intact.
func TestResumeAfterDeadPeer(t *testing.T) {
	e := newEnv(t, Config{DeadPeer: 2 * time.Second})
	data := randBytes(8, 4<<20)
	e.file(t, "game.iso", data)
	link := linkemu.Config{Delay: 10 * time.Millisecond}
	p := newProxy(t, e.srv, link, link)
	c := dial(t, p.Disc(), 0x1006, udpfs2client.Options{StallTimeout: 500 * time.Millisecond})
	h, err := c.Open("game.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		got = readPipelined(t, c, h, len(data), 256<<10, 4)
	}()
	time.Sleep(100 * time.Millisecond)
	p.setDrop(dropAll, dropAll) // total outage
	waitFor(t, "server dead-peer", 10*time.Second, func() bool { return e.srv.Stats().DeadPeers >= 1 })
	time.Sleep(time.Second) // stay dead a while longer
	p.setDrop(nil, nil)
	select {
	case <-readDone:
	case <-time.After(30 * time.Second):
		t.Fatal("read did not resume after dead peer")
	}
	if !bytes.Equal(got, data) {
		t.Fatal("read across dead-peer outage differs")
	}
	if !c.LastHelloResumed() {
		t.Fatal("resume after dead peer: resumed flag not set")
	}
	// The handle opened before the outage still works.
	if b, err := c.Read(h, 0, 1000); err != nil || !bytes.Equal(b, data[:1000]) {
		t.Fatalf("handle after resume: %v", err)
	}
	if e.srv.Stats().Sessions != 1 {
		t.Fatalf("sessions = %d, want the one resumed session", e.srv.Stats().Sessions)
	}
}

// Sessions (and the handles they own) are dropped only after the idle TTL.
func TestSessionIdleGC(t *testing.T) {
	e := newEnv(t, Config{IdleTTL: 300 * time.Millisecond})
	e.file(t, "a.bin", []byte("hello"))
	c := dial(t, e.srv.DiscoveryAddr().String(), 0x1007, udpfs2client.Options{})
	h, err := c.Open("a.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	if e.srv.Stats().Sessions != 1 || !e.fs.IsOpen(int32(h)) {
		t.Fatal("no session or handle not open")
	}
	c.Close()
	waitFor(t, "session GC", 3*time.Second, func() bool { return e.srv.Stats().Sessions == 0 })
	// The session leaves the table before its handles are released
	waitFor(t, "handles released", 3*time.Second, func() bool { return !e.fs.IsOpen(int32(h)) })
	e.srv.handles.mu.Lock()
	n := len(e.srv.handles.m)
	e.srv.handles.mu.Unlock()
	if n != 0 || e.fs.IsOpen(int32(h)) {
		t.Fatalf("after GC: %d handle-table entries, FS slot %d open=%v", n, h, e.fs.IsOpen(int32(h)))
	}
	// The handle was closed with the session: the file opens for writing again.
	c2 := dial(t, e.srv.DiscoveryAddr().String(), 0x1008, udpfs2client.Options{})
	if _, err := c2.Open("a.bin", oRDWR); err != nil {
		t.Fatalf("reopen after GC: %v", err)
	}
}

// MTU probe: a HELLO is answered only if 14+max_payload fits the server's
// cap and the padding actually arrived.
func TestHelloProbe(t *testing.T) {
	e := newEnv(t, Config{MaxPayload: 1280})
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var lastLen int
	hello := func(p uint16, pad uint32, epoch uint8) *udprdma2.Hello {
		b := udprdma2.MarshalHello(udprdma2.Hello{ServiceID: udprdma2.ServiceID, Version: udprdma2.Version,
			SessionID: 0xABCD, MaxPayload: p, Epoch: epoch, PadLen: pad})
		conn.WriteToUDP(b, e.srv.DiscoveryAddr())
		conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		buf := make([]byte, 2048)
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			return nil
		}
		typ, _, v, err := udprdma2.Parse(buf[:n])
		if err != nil || typ != udprdma2.TypeHelloAck {
			t.Fatalf("reply type %d err %v", typ, err)
		}
		h := v.(udprdma2.Hello)
		lastLen = n
		return &h
	}
	if h := hello(1408, 1400, 1); h != nil {
		t.Fatal("1408 > cap answered")
	}
	if h := hello(1280, 100, 1); h != nil {
		t.Fatal("unpadded probe answered")
	}
	h := hello(1280, 1272, 1)
	if h == nil || h.MaxPayload != 1280 || h.Epoch != 1 || h.SessionID != 0xABCD || h.Flags&1 != 0 {
		t.Fatalf("1280 probe: %+v", h)
	}
	if lastLen < udprdma2.DataHdrLen+1280 {
		t.Fatalf("HELLO_ACK not padded to the probe: %d bytes", lastLen)
	}
	h = hello(1152, 1144, 2)
	if h == nil || h.MaxPayload != 1152 || h.Flags&1 != 0 {
		// R21: the session has run no request yet, so it is fresh: resumed = 0.
		t.Fatalf("1152 probe on fresh existing session: %+v", h)
	}
	if h := hello(1152, 1144, 2); h == nil || h.Epoch != 2 {
		t.Fatal("repeated HELLO not re-acknowledged")
	}
	payload := func() int {
		e.srv.mu.Lock()
		defer e.srv.mu.Unlock()
		return e.srv.peers[0xABCD].sess.MaxPayload()
	}
	// The payload is that of the most recent HELLO answered in the epoch.
	hello(1152, 1144, 3)
	hello(1280, 1272, 3)
	if got := payload(); got != 1280 {
		t.Fatalf("payload after probes 1152,1280 in one epoch: %d", got)
	}
	hello(1152, 1144, 3)
	if got := payload(); got != 1152 {
		t.Fatalf("payload after probes 1280,1152 in one epoch: %d", got)
	}
	// Older epochs (serial arithmetic) are ignored: not answered, no reset.
	resets := e.srv.Stats().Resets
	if h := hello(1280, 1272, 2); h != nil {
		t.Fatal("older-epoch HELLO answered")
	}
	if h := hello(1280, 1272, 3+128); h != nil {
		t.Fatal("HELLO 128 epochs ahead answered")
	}
	if e.srv.Stats().Resets != resets || payload() != 1152 {
		t.Fatal("ignored HELLO changed the session")
	}
	if h := hello(1280, 1272, 3+127); h == nil {
		t.Fatal("HELLO 127 epochs ahead not answered")
	}
}

// The client probes 1408, 1280, 1152 and agrees with the server on the
// payload the server can carry.
func TestClientProbeAgrees(t *testing.T) {
	e := newEnv(t, Config{MaxPayload: 1280})
	c := dial(t, e.srv.DiscoveryAddr().String(), 0x1010, udpfs2client.Options{HelloInterval: 50 * time.Millisecond})
	e.file(t, "f.bin", randBytes(9, 300000))
	h, err := c.Open("f.bin", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := c.Read(h, 0, 300000); err != nil || len(b) != 300000 {
		t.Fatalf("read: %v", err)
	}
	e.srv.mu.Lock()
	got := e.srv.peers[0x1010].sess.MaxPayload()
	e.srv.mu.Unlock()
	if got != 1280 {
		t.Fatalf("server payload %d, want 1280", got)
	}
}

// R20: a duplicate of the HELLO that created or last reset the session
// echoes that HELLO's resumed flag. After a server restart the client's
// resume HELLO (epoch E) creates a new session (resumed = 0); its second
// copy (unicast + broadcast, or the 300 ms repeat) must still say 0, or a
// client whose first HELLO_ACK was lost re-issues requests with stale
// handles.
func TestHelloDuplicateEchoesResumed(t *testing.T) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	hello := func(srv *Server, epoch uint8) *udprdma2.Hello {
		t.Helper()
		b := udprdma2.MarshalHello(udprdma2.Hello{ServiceID: udprdma2.ServiceID, Version: udprdma2.Version,
			SessionID: 0x5EED, MaxPayload: 1280, Epoch: epoch, PadLen: 1272})
		conn.WriteToUDP(b, srv.DiscoveryAddr())
		conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		buf := make([]byte, 2048)
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("epoch %d: no HELLO_ACK: %v", epoch, err)
		}
		typ, _, v, err := udprdma2.Parse(buf[:n])
		if err != nil || typ != udprdma2.TypeHelloAck {
			t.Fatalf("reply type %d err %v", typ, err)
		}
		h := v.(udprdma2.Hello)
		return &h
	}
	resumed := func(h *udprdma2.Hello) bool { return h.Flags&1 != 0 }

	a := newEnv(t, Config{})
	if h := hello(a.srv, 5); resumed(h) {
		t.Fatal("new session: resumed set")
	}
	if h := hello(a.srv, 5); resumed(h) {
		t.Fatal("duplicate of the creating HELLO: resumed set")
	}
	// The session runs a request (leaves R21's fresh state).
	a.srv.mu.Lock()
	a.srv.peers[0x5EED].ran.Store(true)
	a.srv.mu.Unlock()
	if h := hello(a.srv, 6); !resumed(h) {
		t.Fatal("resume of a live session: resumed not set")
	}
	if h := hello(a.srv, 6); !resumed(h) {
		t.Fatal("duplicate of the resuming HELLO: resumed not set")
	}

	// "Restart": a fresh server knows nothing of session 0x5EED.
	b := newEnv(t, Config{})
	if h := hello(b.srv, 7); resumed(h) {
		t.Fatal("first HELLO after restart: resumed set")
	}
	for i := 0; i < 3; i++ {
		if h := hello(b.srv, 7); resumed(h) {
			t.Fatalf("duplicate %d of the HELLO that recreated the session: resumed set", i+1)
		}
	}
	// R21: still fresh (no request ran), so even the next epoch says 0.
	if h := hello(b.srv, 8); resumed(h) {
		t.Fatal("next epoch on the fresh recreated session: resumed set")
	}
}

// R21: a session that has executed no request since it was created is
// fresh; every HELLO to it is answered resumed = 0, whatever the epoch delta.
// Scenario: the server restarts; the client's resume HELLO (epoch E)
// recreates the session but every answer is lost for a whole 3 s step; the
// client advances to E+1, which resets the (fresh) session: still 0.
func TestFreshSessionNeverResumed(t *testing.T) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	send := func(srv *Server, epoch uint8) {
		b := udprdma2.MarshalHello(udprdma2.Hello{ServiceID: udprdma2.ServiceID, Version: udprdma2.Version,
			SessionID: 0xF4E5, MaxPayload: 1280, Epoch: epoch, PadLen: 1272})
		conn.WriteToUDP(b, srv.DiscoveryAddr())
	}
	recv := func() *udprdma2.Hello {
		conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		buf := make([]byte, 2048)
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("no HELLO_ACK: %v", err)
		}
		_, _, v, err := udprdma2.Parse(buf[:n])
		if err != nil {
			t.Fatal(err)
		}
		h := v.(udprdma2.Hello)
		return &h
	}
	b := newEnv(t, Config{}) // the restarted server
	// Epoch E: recreates the session; ten copies, every answer "lost".
	for i := 0; i < 10; i++ {
		send(b.srv, 40)
		recv()
	}
	// The 3 s step advances the epoch: E+1 resets the session.
	for i := 0; i < 3; i++ {
		send(b.srv, 41)
		if h := recv(); h.Epoch != 41 || h.Flags&1 != 0 {
			t.Fatalf("HELLO %d at E+1 on a fresh session: %+v (want resumed = 0)", i, h)
		}
	}
	// Up to + 8 still fresh.
	send(b.srv, 48)
	if h := recv(); h.Flags&1 != 0 {
		t.Fatalf("E+8 on a fresh session: resumed set")
	}
}

// R21 does not affect a real resume: after requests ran, a HELLO with a
// new epoch is answered resumed = 1 and the handles still work.
func TestResumeAfterRequestsStillResumed(t *testing.T) {
	e := newEnv(t, Config{})
	data := randBytes(9, 256<<10)
	e.file(t, "f.bin", data)
	c := dial(t, e.srv.DiscoveryAddr().String(), 0x1021, udpfs2client.Options{})
	h, err := c.Open("f.bin", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.Read(h, 0, 4096); err != nil || !bytes.Equal(got, data[:4096]) {
		t.Fatalf("read before resume: %v", err)
	}
	if err := c.Resume(); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !c.LastHelloResumed() {
		t.Fatal("resume after requests: resumed = 0")
	}
	if got, err := c.Read(h, 4096, 4096); err != nil || !bytes.Equal(got, data[4096:8192]) {
		t.Fatalf("read after resume: %v", err)
	}
}

// R22 regression: a slow probe settle leaves the server one epoch ahead of
// the client (probes E and E+1 both reach the server; only E's answer gets
// through). Requests run, then a stall and a resume at E+1 (a same-epoch
// HELLO for the server) must be answered resumed = 1 and the handle must
// still read.
func TestSlowSettleResumeKeepsHandles(t *testing.T) {
	e := newEnv(t, Config{})
	data := randBytes(11, 512<<10)
	e.file(t, "f.bin", data)
	// One-way 200 ms > the 300 ms probe interval / 2: probe E+1 leaves the
	// client before E's answer comes back, and reaches the server.
	lnk := linkemu.Config{Delay: 200 * time.Millisecond, Seed: 3}
	p := newProxy(t, e.srv, lnk, lnk)
	var acks atomic.Int32
	p.mu.Lock()
	p.dropS2C = settleDrop(&acks, false)
	p.mu.Unlock()
	c := dial(t, p.Disc(), 0x5E77, udpfs2client.Options{StallTimeout: 2 * time.Second})
	srvEpoch := func() uint8 {
		e.srv.mu.Lock()
		defer e.srv.mu.Unlock()
		pr := e.srv.peers[0x5E77]
		pr.mu.Lock()
		defer pr.mu.Unlock()
		return pr.epoch
	}
	t.Logf("server epoch %d after probing (HELLO_ACKs seen %d)", srvEpoch(), acks.Load())
	h, err := c.Open("f.bin", oRDONLY)
	if err != nil {
		t.Fatalf("open: %v (stats %+v)", err, c.Stats())
	}
	if got, err := c.Read(h, 0, 4096); err != nil || !bytes.Equal(got, data[:4096]) {
		t.Fatalf("read: %v", err)
	}
	if err := c.Resume(); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !c.LastHelloResumed() {
		t.Fatal("resume after requests ran: resumed = 0 (live handles dropped)")
	}
	if got, err := c.Read(h, 8192, 4096); err != nil || !bytes.Equal(got, data[8192:12288]) {
		t.Fatalf("read after resume: %v", err)
	}
	t.Logf("client stats %+v", c.Stats())
}

// settleDrop returns a proxy S2C filter that drops the HELLO_ACK for probe
// E+1, E being the client's first probe epoch (taken from the first
// HELLO_ACK, the answer to probe E), so the client settles on E with the
// server at E+1. With all, every later HELLO_ACK (the settle confirm and
// on) is dropped too.
func settleDrop(acks *atomic.Int32, all bool) func(b []byte) bool {
	var first atomic.Int32 // first ack epoch + 1; 0 = none yet
	return func(b []byte) bool {
		typ, _, v, err := udprdma2.Parse(b)
		if err != nil || typ != udprdma2.TypeHelloAck {
			return false
		}
		acks.Add(1)
		ep := v.(udprdma2.Hello).Epoch
		first.CompareAndSwap(0, int32(ep)+1)
		e := uint8(first.Load() - 1)
		if ep == e+1 {
			return true
		}
		return all && int8(ep-e) > 1
	}
}

// The settle confirm is bounded by DialTimeout: the server answers probe E
// only (the answer to E+1 and every later HELLO_ACK lost), so Dial must
// fail within DialTimeout plus slack instead of repeating the confirm
// forever.
func TestSettleConfirmHonorsDialTimeout(t *testing.T) {
	e := newEnv(t, Config{})
	lnk := linkemu.Config{Delay: 200 * time.Millisecond, Seed: 5}
	p := newProxy(t, e.srv, lnk, lnk)
	var acks atomic.Int32
	p.mu.Lock()
	p.dropS2C = settleDrop(&acks, true)
	p.mu.Unlock()
	const timeout = 2 * time.Second
	start := time.Now()
	done := make(chan error, 1)
	go func() {
		c, err := udpfs2client.Dial(p.Disc(), 0x5E78, udpfs2client.Options{
			LocalAddr: "127.0.0.1:0", DialTimeout: timeout})
		if c != nil {
			c.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		el := time.Since(start)
		if err == nil {
			t.Fatal("dial succeeded with every HELLO_ACK after probe E dropped")
		}
		if el > timeout+time.Second {
			t.Fatalf("dial took %v (DialTimeout %v)", el, timeout)
		}
		if acks.Load() < 3 {
			t.Fatalf("only %d HELLO_ACKs seen: settle confirm never sent", acks.Load())
		}
		t.Logf("dial failed after %v (%d HELLO_ACKs): %v", el, acks.Load(), err)
	case <-time.After(timeout + 5*time.Second):
		t.Fatal("dial hung past DialTimeout (settle confirm unbounded)")
	}
}
