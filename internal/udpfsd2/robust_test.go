package udpfsd2

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/internal/linkemu"
	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udpfs2client"
)

func u32(b []byte, at int, v uint32) { le.PutUint32(b[at:], v) }

// Malformed handles on every handle-taking op get an error reply, never a
// server crash; a panic inside an op becomes -EIO.
func TestBadHandleNoPanic(t *testing.T) {
	e := newEnv(t, Config{})
	e.file(t, "a.bin", randBytes(10, 8192))
	c := dial(t, e.srv.DiscoveryAddr().String(), 0x3001, udpfs2client.Options{})
	for _, h := range []int32{0, -1, 1000, 64, 65} {
		reqs := map[string][]byte{}
		mk := func(name string, typ udpfs.MsgType, n int) []byte {
			b := make([]byte, n)
			b[0] = byte(typ)
			u32(b, 4, uint32(h))
			reqs[name] = b
			return b
		}
		r := mk("READ", udpfs.MsgReadReq, 20)
		u32(r, 8, 100)
		r = mk("READ12", udpfs.MsgReadReq, 12)
		u32(r, 8, 100)
		r = mk("BREAD", udpfs.MsgBreadReq, 16)
		le.PutUint16(r[2:], 1)
		mk("LSEEK", udpfs.MsgLseekReq, 16)
		mk("DREAD", udpfs.MsgDreadReq, 8)
		mk("CLOSE", udpfs.MsgCloseReq, 8)
		for name, hdr := range reqs {
			rh, _, err := c.Raw(hdr, nil, 4096)
			if err != nil || len(rh) < 8 {
				t.Fatalf("h=%d %s: %v", h, name, err)
			}
			res := int32(le.Uint32(rh[4:]))
			if name == "CLOSE" && h == 0 {
				continue // closing the block device is a no-op
			}
			if res >= 0 && !(name == "LSEEK" && le.Uint32(rh[8:]) != 0xFFFFFFFF) {
				t.Fatalf("h=%d %s: result %d, want an error", h, name, res)
			}
		}
		w := make([]byte, 20)
		w[0] = byte(udpfs.MsgWriteReq)
		u32(w, 4, uint32(h))
		u32(w, 8, 4)
		if rh, _, err := c.Raw(w, []byte{1, 2, 3, 4}, 0); err != nil || int32(le.Uint32(rh[4:])) >= 0 {
			t.Fatalf("h=%d WRITE: %v", h, err)
		}
		bw := make([]byte, 16)
		bw[0] = byte(udpfs.MsgBwriteReq)
		le.PutUint16(bw[2:], 1)
		u32(bw, 4, uint32(h))
		if rh, _, err := c.Raw(bw, make([]byte, 512), 0); err != nil || int32(le.Uint32(rh[4:])) >= 0 {
			t.Fatalf("h=%d BWRITE: %v", h, err)
		}
		if _, err := c.Read(udpfs2client.Handle(h), 0, 10); err == nil {
			t.Fatalf("h=%d Read: no error", h)
		}
	}
	// The backend itself is bounds-checked too (the v1 server calls it directly).
	for _, h := range []int32{-1, 0, 65, 1000} {
		be := e.fs.Backend
		be.ReadAt(h, 0, make([]byte, 10))
		be.WriteAt(h, 0, []byte{1})
		be.Read(h, 10, make([]byte, 10))
		be.Bread(h, 0, 1, make([]byte, 4096))
		be.Lseek(h, 0, 0)
		be.Dread(h)
		if h != 0 && be.Close(h) == nil {
			t.Fatalf("backend Close(%d) succeeded", h)
		}
	}
	// A panic in an op is an -EIO reply and the session lives on.
	h, err := c.Open("a.bin", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	e.fs.panicAt.Store(4096)
	_, err = c.Read(h, 4096, 10)
	var en udpfs.Errno
	if !errors.As(err, &en) || en != -udpfs.EIO {
		t.Fatalf("panicking read: %v, want EIO", err)
	}
	if b, err := c.Read(h, 0, 10); err != nil || len(b) != 10 {
		t.Fatalf("read after panic: %v", err)
	}
}

// A handle opened by the loader session and used by the game session stays
// open when the loader session expires (owners are a set), and a stale
// CLOSE of an unknown handle is -EBADF.
func TestHandleSurvivesLoaderGC(t *testing.T) {
	e := newEnv(t, Config{IdleTTL: 400 * time.Millisecond})
	data := randBytes(11, 64<<10)
	e.file(t, "game.iso", data)
	addr := e.srv.DiscoveryAddr().String()
	loader := dial(t, addr, 0x4001, udpfs2client.Options{})
	h, err := loader.Open("game.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	game := dial(t, addr, 0x4002, udpfs2client.Options{})
	if b, err := game.Read(h, 0, 100); err != nil || !bytes.Equal(b, data[:100]) {
		t.Fatalf("game read via loader handle: %v", err)
	}
	loader.Close()
	// Keep the game session alive past the loader's expiry.
	deadline := time.Now().Add(3 * time.Second)
	for e.srv.Stats().Sessions != 1 {
		if time.Now().After(deadline) {
			t.Fatal("loader session not expired")
		}
		if _, err := game.Read(h, 0, 10); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if b, err := game.Read(h, 1000, 100); err != nil || !bytes.Equal(b, data[1000:1100]) {
		t.Fatalf("handle after loader GC: %v", err)
	}
	if !e.fs.IsOpen(int32(h)) {
		t.Fatal("FS slot closed by loader GC")
	}
	if err := game.CloseFile(h); err != nil {
		t.Fatal(err)
	}
	var en udpfs.Errno
	if err := game.CloseFile(h); !errors.As(err, &en) || en != -udpfs.EBADF {
		t.Fatalf("second CLOSE: %v, want EBADF", err)
	}
	// Round-robin allocation: reopening does not hand out the same number.
	h2, err := game.Open("game.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	if h2 == h {
		t.Fatalf("handle %d reused immediately", h)
	}
}

// R13: the client keeps one mutating request outstanding while reads keep
// pipelining; a non-conforming client is counted, not refused.
func TestMutatingSerializedReadsPipeline(t *testing.T) {
	e := newEnv(t, Config{})
	e.fs.slowWrite.Store(int64(300 * time.Millisecond))
	data := randBytes(12, 1<<20)
	e.file(t, "f.bin", data)
	link := linkemu.Config{Delay: 25 * time.Millisecond}
	p := newProxy(t, e.srv, link, link)
	c := dial(t, p.Disc(), 0x5001, udpfs2client.Options{})
	h, err := c.Open("f.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var bDone time.Time
	wg.Add(2)
	go func() { defer wg.Done(); c.Write(h, 0, []byte("AAAA")) }()
	time.Sleep(10 * time.Millisecond)
	go func() { defer wg.Done(); c.Write(h, 4, []byte("BBBB")); bDone = time.Now() }()
	time.Sleep(10 * time.Millisecond)
	var reads []<-chan udpfs2client.ReadResult
	for i := 0; i < 8; i++ {
		reads = append(reads, c.ReadAsync(h, int64(65536*(i+1)), 4096))
	}
	var readsDone time.Time
	for i, ch := range reads {
		r := <-ch
		if r.Err != nil || !bytes.Equal(r.Data, data[65536*(i+1):65536*(i+1)+4096]) {
			t.Fatalf("read %d: %v", i, r.Err)
		}
	}
	readsDone = time.Now()
	wg.Wait()
	if !readsDone.Before(bDone) {
		t.Fatalf("reads finished %v after the second write: they waited behind it", readsDone.Sub(bDone))
	}
	if n := e.srv.Stats().MutatingOverlap; n != 0 {
		t.Fatalf("conforming client: MutatingOverlap = %d", n)
	}
	got, _ := os.ReadFile(filepath.Join(e.root, "f.bin"))
	if string(got[:8]) != "AAAABBBB" {
		t.Fatalf("writes: %q", got[:8])
	}

	// A client that breaks R13 still gets both writes done, and is counted.
	bad := dial(t, p.Disc(), 0x5002, udpfs2client.Options{UnsafePipelineMutating: true})
	var bwg sync.WaitGroup
	for i := 0; i < 2; i++ {
		bwg.Add(1)
		go func(i int) { defer bwg.Done(); bad.Write(h, int64(8+4*i), []byte("CCCC")) }(i)
	}
	bwg.Wait()
	if n := e.srv.Stats().MutatingOverlap; n == 0 {
		t.Fatal("overlapping writes not counted")
	}
}

// R14b: a resume answered with resumed=0 (the server lost the session)
// fails the outstanding write; it is never re-issued and nothing lands.
func TestSessionLostFailsRequests(t *testing.T) {
	e := newEnv(t, Config{IdleTTL: 300 * time.Millisecond})
	orig := bytes.Repeat([]byte{0x55}, 8192)
	e.file(t, "vmc.bin", orig)
	link := linkemu.Config{Delay: 5 * time.Millisecond}
	p := newProxy(t, e.srv, link, link)
	c := dial(t, p.Disc(), 0x6001, udpfs2client.Options{StallTimeout: time.Hour})
	h, err := c.Open("vmc.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	p.setDrop(dropAll, nil) // the write never reaches the server
	done := make(chan error, 1)
	go func() { done <- c.Write(h, 0, bytes.Repeat([]byte{0xEE}, 4096)) }()
	waitFor(t, "session GC", 5*time.Second, func() bool { return e.srv.Stats().Sessions == 0 })
	p.setDrop(nil, nil)
	if err := c.Resume(); !errors.Is(err, udpfs2client.ErrSessionLost) {
		t.Fatalf("Resume: %v, want ErrSessionLost", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, udpfs2client.ErrSessionLost) {
			t.Fatalf("write: %v, want ErrSessionLost", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write not failed")
	}
	if c.LastHelloResumed() || c.Stats().SessionsLost != 1 {
		t.Fatal("session loss not reported")
	}
	if _, err := c.Read(h, 0, 10); !errors.Is(err, udpfs2client.ErrSessionLost) {
		t.Fatalf("old handle: %v, want ErrSessionLost", err)
	}
	time.Sleep(300 * time.Millisecond) // nothing late either
	if n := e.fs.writes.Load(); n != 0 {
		t.Fatalf("%d writes reached the FS", n)
	}
	got, _ := os.ReadFile(filepath.Join(e.root, "vmc.bin"))
	if !bytes.Equal(got, orig) {
		t.Fatal("file changed")
	}
	// The new session works: reopen and write.
	h2, err := c.Open("vmc.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Write(h2, 0, []byte{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
}

// R14e: stall-driven resume while the server is still executing the
// request. The re-issue reaches the server while it holds the original and
// is dropped; the original reply completes the read.
func TestStallResumeDroppedReissue(t *testing.T) {
	e := newEnv(t, Config{})
	suf := "slow.bin"
	e.fs.slowSuffix.Store(&suf)
	e.fs.slowFor.Store(int64(400 * time.Millisecond))
	data := randBytes(13, 64<<10)
	e.file(t, "slow.bin", data)
	link := linkemu.Config{Delay: 5 * time.Millisecond}
	p := newProxy(t, e.srv, link, link)
	c := dial(t, p.Disc(), 0x7001, udpfs2client.Options{StallTimeout: 100 * time.Millisecond})
	h, err := c.Open("slow.bin", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	b, err := c.Read(h, 0, 64<<10)
	if err != nil || !bytes.Equal(b, data) {
		t.Fatalf("read: %v", err)
	}
	st := e.srv.Stats()
	if c.Stats().Resumes == 0 || st.ReissuesDropped == 0 {
		t.Fatalf("resumes %d, reissues dropped %d: stall path not exercised", c.Stats().Resumes, st.ReissuesDropped)
	}
	if d := time.Since(t0); d > 2*time.Second {
		t.Fatalf("read took %v", d)
	}
	e.fs.slowFor.Store(0)
	if b, err := c.Read(h, 100, 100); err != nil || !bytes.Equal(b, data[100:200]) {
		t.Fatalf("read after: %v", err)
	}
	t.Logf("client resumes %d, server reissues dropped %d", c.Stats().Resumes, st.ReissuesDropped)
}

// Bounded memory: the per-session FIFO never exceeds its cap, and the
// session count is capped by evicting the oldest idle session.
func TestBoundedQueues(t *testing.T) {
	e := newEnv(t, Config{MaxSessions: 2})
	suf := "slow.bin"
	e.fs.slowSuffix.Store(&suf)
	e.fs.slowFor.Store(int64(5 * time.Millisecond))
	data := randBytes(14, 1<<20)
	e.file(t, "slow.bin", data)
	addr := e.srv.DiscoveryAddr().String()
	c := dial(t, addr, 0x8001, udpfs2client.Options{})
	h, err := c.Open("slow.bin", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	e.srv.mu.Lock()
	pr := e.srv.peers[0x8001]
	e.srv.mu.Unlock()
	stop := make(chan struct{})
	maxQ := 0
	var mwg sync.WaitGroup
	mwg.Add(1)
	go func() {
		defer mwg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			pr.mu.Lock()
			maxQ = max(maxQ, len(pr.fifo))
			pr.mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()
	var chs []<-chan udpfs2client.ReadResult
	for i := 0; i < 200; i++ {
		chs = append(chs, c.ReadAsync(h, int64(i*4096), 4096))
	}
	for i, ch := range chs {
		if r := <-ch; r.Err != nil || !bytes.Equal(r.Data, data[i*4096:(i+1)*4096]) {
			t.Fatalf("read %d: %v", i, r.Err)
		}
	}
	close(stop)
	mwg.Wait()
	if maxQ > maxQueuedRequests {
		t.Fatalf("FIFO reached %d > %d", maxQ, maxQueuedRequests)
	}
	t.Logf("max FIFO %d", maxQ)

	time.Sleep(20 * time.Millisecond)
	dial(t, addr, 0x8002, udpfs2client.Options{})
	dial(t, addr, 0x8003, udpfs2client.Options{})
	if st := e.srv.Stats(); st.Sessions != 2 || st.Evicted != 1 {
		t.Fatalf("sessions %d evicted %d, want 2 and 1", st.Sessions, st.Evicted)
	}
	e.srv.mu.Lock()
	_, oldest := e.srv.peers[0x8001]
	e.srv.mu.Unlock()
	if oldest {
		t.Fatal("the idle-longest session was not the one evicted")
	}
}
