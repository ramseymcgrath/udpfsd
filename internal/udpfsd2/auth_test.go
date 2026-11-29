package udpfsd2

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/udpfs"
	"github.com/pcm720/udpfsd/udpfs2client"
	"github.com/pcm720/udpfsd/udprdma2"
)

var (
	keyA = bytes.Repeat([]byte{0xA1}, udprdma2.AuthKeyLen)
	keyB = bytes.Repeat([]byte{0xB2}, udprdma2.AuthKeyLen)
	devA = udprdma2.DeviceID{0x00, 0x15, 0xc1, 0, 0, 0xA}
	devB = udprdma2.DeviceID{0x00, 0x15, 0xc1, 0, 0, 0xB}
)

func tryDial(e *env, sid uint32, opts udpfs2client.Options) (*udpfs2client.Client, error) {
	opts.LocalAddr = "127.0.0.1:0"
	opts.DialTimeout = 700 * time.Millisecond
	opts.HelloInterval = 50 * time.Millisecond
	return udpfs2client.Dial(e.srv.DataAddr().String(), sid, opts)
}

// With keys configured the server answers only HELLOs signed with the key
// of the device they name. HELLOs go to the data port here, as a client
// behind a NAT sends them.
func TestKeysRequired(t *testing.T) {
	e := newEnv(t, Config{Keys: udprdma2.KeySet{devA: keyA, devB: keyB}})
	want := randBytes(7, 200_000)
	e.file(t, "game.iso", want)

	for name, opts := range map[string]udpfs2client.Options{
		"unsigned":       {},
		"wrong key":      {Key: keyB, Device: devA},
		"unknown device": {Key: keyA, Device: udprdma2.DeviceID{1, 2, 3, 4, 5, 6}},
	} {
		if c, err := tryDial(e, 0x100, opts); err == nil {
			c.Close()
			t.Fatalf("%s: connected", name)
		}
	}
	if n := e.srv.Stats().Sessions; n != 0 {
		t.Fatalf("%d sessions after rejected HELLOs", n)
	}
	if n := e.srv.Stats().AuthRejected; n < 3 {
		t.Fatalf("AuthRejected = %d", n)
	}

	c, err := tryDial(e, 0x200, udpfs2client.Options{Key: keyA, Device: devA})
	if err != nil {
		t.Fatalf("right key: %v", err)
	}
	defer c.Close()
	h, err := c.Open("game.iso", udpfs.Flag_ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Read(h, 0, len(want))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read: %v, %d bytes", err, len(got))
	}
}

// A session stays with the device that opened it: device B's valid key does
// not let it take over device A's session id.
func TestSessionPinnedToDevice(t *testing.T) {
	e := newEnv(t, Config{Keys: udprdma2.KeySet{devA: keyA, devB: keyB}})
	a, err := tryDial(e, 0x300, udpfs2client.Options{Key: keyA, Device: devA})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if b, err := tryDial(e, 0x300, udpfs2client.Options{Key: keyB, Device: devB}); err == nil {
		b.Close()
		t.Fatal("device B took over device A's session")
	}
	if st := e.srv.Stats(); st.Sessions != 1 || st.Rebinds != 0 {
		t.Fatalf("stats %+v", st)
	}
	// B is welcome with a session of its own
	b, err := tryDial(e, 0x301, udpfs2client.Options{Key: keyB, Device: devB})
	if err != nil {
		t.Fatal(err)
	}
	b.Close()
}

// Without keys the server takes signed and unsigned clients alike (a PS2
// that has key= set still works against a LAN server without -keys).
func TestNoKeysAcceptsBoth(t *testing.T) {
	e := newEnv(t, Config{})
	for i, opts := range []udpfs2client.Options{{}, {Key: keyA, Device: devA}} {
		c, err := tryDial(e, uint32(0x400+i), opts)
		if err != nil {
			t.Fatalf("client %d: %v", i, err)
		}
		c.Close()
	}
	if n := e.srv.Stats().AuthRejected; n != 0 {
		t.Fatalf("AuthRejected = %d", n)
	}
}

// A NAT that gives the client a new address mid-session: the signed resume
// HELLO moves the session, handle intact, and reads carry on. Direct to the
// data port, as over the internet.
func TestSignedRebindKeepsSession(t *testing.T) {
	e := newEnv(t, Config{Keys: udprdma2.KeySet{devA: keyA}})
	want := randBytes(9, 300_000)
	e.file(t, "game.iso", want)
	c, err := tryDial(e, 0x500, udpfs2client.Options{Key: keyA, Device: devA})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	h, err := c.Open("game.iso", udpfs.Flag_ReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.Read(h, 0, 100_000); err != nil || !bytes.Equal(got, want[:100_000]) {
		t.Fatalf("read before: %v", err)
	}
	if err := c.Rebind("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Read(h, 100_000, 200_000); err != nil || !bytes.Equal(got, want[100_000:]) {
		t.Fatalf("read after rebind: %v", err)
	}
	if st := e.srv.Stats(); st.Rebinds != 1 || st.Sessions != 1 || st.AuthRejected != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// Someone who recorded the client's HELLO sends the copy from their own
// address while the session is live: the session must stay where it is.
func TestReplayedHelloDoesNotMoveSession(t *testing.T) {
	e := newEnv(t, Config{Keys: udprdma2.KeySet{devA: keyA}})
	want := randBytes(11, 100_000)
	e.file(t, "game.iso", want)

	// The "client": one signed HELLO, sent by hand so we hold its bytes.
	hello := udprdma2.MarshalHello(udprdma2.Hello{ServiceID: udprdma2.ServiceID, Version: udprdma2.Version,
		SessionID: 0x600, MaxPayload: 1280, Epoch: 9, PadLen: 1280 - 8})
	if err := udprdma2.SignHello(hello, keyA, devA); err != nil {
		t.Fatal(err)
	}
	exchange := func() (answered bool) {
		c, err := net.DialUDP("udp4", nil, e.srv.DataAddr())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		c.Write(hello)
		c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		_, err = c.Read(make([]byte, 2000))
		return err == nil
	}
	owner, err := net.DialUDP("udp4", nil, e.srv.DataAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	owner.Write(hello)
	owner.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := owner.Read(make([]byte, 2000)); err != nil {
		t.Fatalf("owner's HELLO not answered: %v", err)
	}

	if exchange() {
		t.Fatal("the replayed HELLO was answered")
	}
	st := e.srv.Stats()
	if st.Rebinds != 0 || st.Sessions != 1 || st.AuthRejected != 1 {
		t.Fatalf("stats %+v", st)
	}
	// The owner's own retransmission (same address) is still answered.
	owner.Write(hello)
	owner.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := owner.Read(make([]byte, 2000)); err != nil {
		t.Fatalf("owner's retransmitted HELLO not answered: %v", err)
	}
}

// A "*" key lets in any device that signs with it, still not an unsigned
// client or a wrong key, and a device with its own line must use its own.
func TestAnyDeviceKey(t *testing.T) {
	e := newEnv(t, Config{Keys: udprdma2.KeySet{udprdma2.AnyDevice: keyA, devB: keyB}})
	e.file(t, "game.iso", randBytes(9, 10_000))
	stranger := udprdma2.DeviceID{1, 2, 3, 4, 5, 6}

	for name, opts := range map[string]udpfs2client.Options{
		"unsigned":                {},
		"wrong key":               {Key: keyB, Device: stranger},
		"shared key, own-key dev": {Key: keyA, Device: devB},
	} {
		if c, err := tryDial(e, 0x100, opts); err == nil {
			c.Close()
			t.Fatalf("%s: connected", name)
		}
	}
	for i, dev := range []udprdma2.DeviceID{stranger, devA} {
		c, err := tryDial(e, uint32(0x200+i), udpfs2client.Options{Key: keyA, Device: dev})
		if err != nil {
			t.Fatalf("shared key from %s: %v", dev, err)
		}
		if _, err := c.Open("game.iso", udpfs.Flag_ReadOnly); err != nil {
			t.Fatal(err)
		}
		c.Close()
	}
}

// After AuthFailLimit refused HELLOs an address is ignored, right key or
// not, until AuthLockout has passed.
func TestAuthLockout(t *testing.T) {
	e := newEnv(t, Config{Keys: udprdma2.KeySet{devA: keyA}, AuthFailLimit: 5, AuthLockout: 1500 * time.Millisecond})
	if c, err := tryDial(e, 0x700, udpfs2client.Options{Key: keyB, Device: devA}); err == nil {
		c.Close()
		t.Fatal("wrong key connected")
	}
	st := e.srv.Stats()
	if st.AuthLockouts != 1 || st.AuthLockedDrops == 0 {
		t.Fatalf("lockouts %d, dropped %d after a burst of bad HELLOs", st.AuthLockouts, st.AuthLockedDrops)
	}
	if st.AuthRejected != 5 {
		t.Fatalf("AuthRejected = %d: HELLOs past the limit must not be checked", st.AuthRejected)
	}
	opts := udpfs2client.Options{Key: keyA, Device: devA, LocalAddr: "127.0.0.1:0",
		DialTimeout: 300 * time.Millisecond, HelloInterval: 50 * time.Millisecond}
	if c, err := udpfs2client.Dial(e.srv.DataAddr().String(), 0x701, opts); err == nil {
		c.Close()
		t.Fatal("right key connected from a locked-out address")
	}
	time.Sleep(1300 * time.Millisecond)
	c, err := tryDial(e, 0x702, udpfs2client.Options{Key: keyA, Device: devA})
	if err != nil {
		t.Fatalf("after the lockout ran out: %v", err)
	}
	c.Close()
}

// An address with a live session is never locked out: forged bad HELLOs
// "from" a console must not keep it from resuming or opening a session.
func TestAuthLockoutSparesLiveSession(t *testing.T) {
	e := newEnv(t, Config{Keys: udprdma2.KeySet{devA: keyA}, AuthFailLimit: 5, AuthLockout: time.Minute})
	live, err := tryDial(e, 0x710, udpfs2client.Options{Key: keyA, Device: devA})
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if c, err := tryDial(e, 0x711, udpfs2client.Options{}); err == nil { // unsigned burst
		c.Close()
		t.Fatal("unsigned connected")
	}
	if e.srv.Stats().AuthLockouts != 1 {
		t.Fatal("address not locked out")
	}
	c, err := tryDial(e, 0x712, udpfs2client.Options{Key: keyA, Device: devA})
	if err != nil {
		t.Fatalf("second session from an address with a live one: %v", err)
	}
	c.Close()
}

// MaxDevices: the shared key works for the first devices that use it, and
// for no other afterwards; the list survives a restart.
func TestSharedKeyDeviceLimit(t *testing.T) {
	file := filepath.Join(t.TempDir(), "devices")
	keys := udprdma2.KeySet{udprdma2.AnyDevice: keyA, devB: keyB}
	devC := udprdma2.DeviceID{0x00, 0x15, 0xc1, 0, 0, 0xC}
	e := newEnv(t, Config{Keys: keys, MaxDevices: 1, DevicesFile: file})
	shared := func(e *env, sid uint32, dev udprdma2.DeviceID) error {
		c, err := tryDial(e, sid, udpfs2client.Options{Key: keyA, Device: dev})
		if err == nil {
			c.Close()
		}
		return err
	}
	if err := shared(e, 0x800, devA); err != nil {
		t.Fatalf("first device: %v", err)
	}
	if err := shared(e, 0x801, devC); err == nil {
		t.Fatal("a second device used the shared key past the limit")
	}
	if err := shared(e, 0x802, devA); err != nil {
		t.Fatalf("known device again: %v", err)
	}
	// A device with its own key line is not counted
	if c, err := tryDial(e, 0x803, udpfs2client.Options{Key: keyB, Device: devB}); err != nil {
		t.Fatalf("device with its own key: %v", err)
	} else {
		c.Close()
	}
	if b, _ := os.ReadFile(file); !strings.Contains(string(b), devA.String()) || strings.Contains(string(b), devC.String()) {
		t.Fatalf("devices file:\n%s", b)
	}
	// After a restart the list is read back
	e2 := newEnv(t, Config{Keys: keys, MaxDevices: 1, DevicesFile: file})
	if err := shared(e2, 0x810, devC); err == nil {
		t.Fatal("after restart: a new device was let in")
	}
	if err := shared(e2, 0x811, devA); err != nil {
		t.Fatalf("after restart: known device: %v", err)
	}
}
