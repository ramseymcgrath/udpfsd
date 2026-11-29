package udpfsd2

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udpfs2client"
	"github.com/pcm720/udpfsd/udprdma2"
)

// R27 (I2): the loader session opens the VMC and goes idle; the in-game
// session from the same IP never touches it. Idle GC of the loader must not
// close the handle: it passes to the live session, and the next save works.
func TestHandleInheritedBySameIPSession(t *testing.T) {
	e := newEnv(t, Config{IdleTTL: 400 * time.Millisecond})
	e.file(t, "vmc.bin", make([]byte, 8192))
	e.file(t, "game.iso", randBytes(21, 4096))
	addr := e.srv.DiscoveryAddr().String()
	loader := dial(t, addr, 0x5001, udpfs2client.Options{})
	vmc, err := loader.Open("vmc.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	game := dial(t, addr, 0x5002, udpfs2client.Options{})
	iso, err := game.Open("game.iso", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	loader.Close()
	// The game session stays live (reads its own file only) past the
	// loader's expiry and several more GC passes.
	deadline := time.Now().Add(3 * time.Second)
	for e.srv.Stats().Sessions != 1 {
		if time.Now().After(deadline) {
			t.Fatal("loader session not expired")
		}
		if _, err := game.Read(iso, 0, 16); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if _, err := game.Read(iso, 0, 16); err != nil {
			t.Fatal(err)
		}
	}
	if !e.fs.IsOpen(int32(vmc)) {
		t.Fatal("VMC handle closed by the loader's idle GC")
	}
	save := bytes.Repeat([]byte{0x5A}, 512)
	if err := game.Write(vmc, 1024, save); err != nil {
		t.Fatalf("save after loader GC: %v", err)
	}
	if b, err := game.Read(vmc, 1024, 512); err != nil || !bytes.Equal(b, save) {
		t.Fatalf("read back: %v", err)
	}
	// Once the heir expires too (no live session from the IP), it closes.
	game.Close()
	waitFor(t, "game session GC", 3*time.Second, func() bool { return e.srv.Stats().Sessions == 0 })
	if e.fs.IsOpen(int32(vmc)) {
		t.Fatal("handle still open with no live session from its IP")
	}
}

// A session from another IP does not inherit (needs a second loopback
// address: Linux has all of 127/8, macOS only 127.0.0.1).
func TestHandleNotInheritedByOtherIP(t *testing.T) {
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 2)})
	if err != nil {
		t.Skipf("no second loopback address: %v", err)
	}
	probe.Close()
	e := newEnv(t, Config{IdleTTL: 400 * time.Millisecond})
	e.file(t, "vmc.bin", make([]byte, 4096))
	addr := e.srv.DiscoveryAddr().String()
	loader := dial(t, addr, 0x5101, udpfs2client.Options{})
	vmc, err := loader.Open("vmc.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	other := dial(t, addr, 0x5102, udpfs2client.Options{LocalAddr: "127.0.0.2:0"})
	loader.Close()
	deadline := time.Now().Add(3 * time.Second)
	for e.srv.Stats().Sessions != 1 {
		if time.Now().After(deadline) {
			t.Fatal("loader session not expired")
		}
		other.Open("vmc.bin", oRDONLY) // keep the other session live
		time.Sleep(50 * time.Millisecond)
	}
	if e.fs.IsOpen(int32(vmc)) {
		t.Fatal("handle inherited by a session from another IP")
	}
}

// M4: a new session that takes an address (an IOP reboot: same IP and
// port, new session_id) quiesces the old session's transport, so it stops
// retransmitting its un-ACKed reply there. The old session keeps its
// handles and resumes with its own HELLO.
func TestDisplacedSessionQuiesced(t *testing.T) {
	e := newEnv(t, Config{})
	e.file(t, "a.bin", []byte("data"))
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() { // drain: never ACK anything
		buf := make([]byte, 2048)
		for {
			if _, _, err := conn.ReadFromUDP(buf); err != nil {
				return
			}
		}
	}()
	hello := func(sid uint32, epoch uint8) {
		conn.WriteToUDP(udprdma2.MarshalHello(udprdma2.Hello{ServiceID: udprdma2.ServiceID,
			Version: udprdma2.Version, SessionID: sid, MaxPayload: 1152, Epoch: epoch, PadLen: 1144}),
			e.srv.DiscoveryAddr())
	}
	peerOf := func(sid uint32) *peer {
		e.srv.mu.Lock()
		defer e.srv.mu.Unlock()
		return e.srv.peers[sid]
	}
	hello(0x6001, 7)
	waitFor(t, "session A", 2*time.Second, func() bool { return peerOf(0x6001) != nil })
	a := peerOf(0x6001)
	// One request (CLOSE of an unknown handle: a one-packet -EBADF reply)
	// whose reply we never ACK: A retransmits it on RTO.
	req := make([]byte, 8)
	req[0] = byte(udpfs.MsgCloseReq)
	le.PutUint32(req[4:], 12345)
	conn.WriteToUDP(udprdma2.MarshalData(udprdma2.Data{Seq: 1, RequestID: 1, Epoch: 7,
		Flags: udprdma2.FlagFIRST | udprdma2.FlagFIN, AppHdr: req}), e.srv.DataAddr())
	waitFor(t, "first reply", 2*time.Second, func() bool { return a.txBytes.Load() > 0 })
	first := a.txBytes.Load()
	waitFor(t, "a retransmission", 5*time.Second, func() bool { return a.txBytes.Load() > first })

	hello(0x6002, 40) // new session, same address
	waitFor(t, "session B", 2*time.Second, func() bool { return peerOf(0x6002) != nil })
	time.Sleep(50 * time.Millisecond)
	before := a.txBytes.Load()
	time.Sleep(2500 * time.Millisecond) // > several RTOs at the backed-off rate
	if got := a.txBytes.Load(); got != before {
		t.Fatalf("displaced session kept sending: %d -> %d bytes", before, got)
	}
	if peerOf(0x6001) == nil {
		t.Fatal("displaced session dropped (it must keep its handles)")
	}
	// A's client comes back (its own HELLO, next epoch): A sends again.
	hello(0x6001, 8)
	waitFor(t, "A un-quiesced", 2*time.Second, func() bool { return !a.quiet.Load() })
	conn.WriteToUDP(udprdma2.MarshalData(udprdma2.Data{Seq: 1, RequestID: 2, Epoch: 8,
		Flags: udprdma2.FlagFIRST | udprdma2.FlagFIN, AppHdr: req}), e.srv.DataAddr())
	waitFor(t, "A replies after resume", 2*time.Second, func() bool { return a.txBytes.Load() > before })
}

// A file replaced on disk while another session holds it open (a re-signed
// MANIFEST.txt) must be opened anew: sharing the old handle served the old
// contents next to the new MANIFEST.sha256.
func TestOpenAfterReplaceGetsNewFile(t *testing.T) {
	e := newEnv(t, Config{})
	oldData, newData := []byte("old manifest\n"), []byte("new manifest!\n")
	e.file(t, "m.txt", oldData)
	addr := e.srv.DiscoveryAddr().String()
	holder := dial(t, addr, 0x6001, udpfs2client.Options{})
	if _, err := holder.Open("m.txt", oRDONLY); err != nil { // never closed
		t.Fatal(err)
	}
	tmp := filepath.Join(e.root, "m.txt.tmp")
	if err := os.WriteFile(tmp, newData, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(e.root, "m.txt")); err != nil {
		t.Fatal(err)
	}
	reader := dial(t, addr, 0x6002, udpfs2client.Options{})
	h, err := reader.Open("m.txt", oRDONLY)
	if err != nil {
		t.Fatal(err)
	}
	b, err := reader.Read(h, 0, len(newData))
	if err != nil || !bytes.Equal(b, newData) {
		t.Fatalf("read %q (%v), want the replaced file %q", b, err, newData)
	}
}

// An unchanged file is still shared (the reboot/VMC case), not reopened.
func TestOpenUnchangedFileStillShared(t *testing.T) {
	e := newEnv(t, Config{})
	e.file(t, "vmc.bin", make([]byte, 4096))
	addr := e.srv.DiscoveryAddr().String()
	a := dial(t, addr, 0x6101, udpfs2client.Options{})
	ha, err := a.Open("vmc.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	b := dial(t, addr, 0x6102, udpfs2client.Options{})
	hb, err := b.Open("vmc.bin", oRDWR)
	if err != nil {
		t.Fatal(err)
	}
	if ha != hb {
		t.Fatalf("second open got handle %d, want the shared %d", hb, ha)
	}
}
