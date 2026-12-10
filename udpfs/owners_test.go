package udpfs

import (
	"encoding/binary"
	"net"
	"testing"

	"github.com/pcm720/udpfsd/udprdma"
)

// recFS records which handles reach the backend.
type recFS struct {
	used   []int32
	closed []int32
}

func (f *recFS) Open(string, int, bool) (int32, StatInfo, error) { return 5, StatInfo{}, nil }
func (f *recFS) Close(h int32) error                             { f.closed = append(f.closed, h); return nil }
func (f *recFS) Read(h int32, _ uint32, _ []byte) (int32, []byte, error) {
	f.used = append(f.used, h)
	return 0, nil, nil
}
func (f *recFS) WriteStart(h int32) error { f.used = append(f.used, h); return nil }
func (f *recFS) WriteChunk(int32, uint16, uint16, uint16, []byte) (bool, error) {
	return false, nil
}
func (f *recFS) CompleteWrite(int32) (int32, error) { return 0, nil }
func (f *recFS) Lseek(h int32, _ int64, _ int) (int64, error) {
	f.used = append(f.used, h)
	return 0, nil
}
func (f *recFS) Dread(h int32) (bool, string, StatInfo, error) {
	f.used = append(f.used, h)
	return false, "", StatInfo{}, nil
}
func (f *recFS) Getstat(string) (StatInfo, error) { return StatInfo{}, nil }
func (f *recFS) Mkdir(string) error               { return nil }
func (f *recFS) Remove(string) error              { return nil }
func (f *recFS) Rmdir(string) error               { return nil }
func (f *recFS) Bread(h int32, _ int64, _ uint16, _ []byte) ([]byte, error) {
	f.used = append(f.used, h)
	return nil, nil
}
func (f *recFS) BwriteStart(h int32, _ int64, _ uint16) error {
	f.used = append(f.used, h)
	return nil
}

func testConn(fs FS, owners *HandleOwners, ip string, port int) (*Connection, *net.UDPAddr) {
	addr := &net.UDPAddr{IP: net.ParseIP(ip), Port: port}
	sess := udprdma.NewSession(*addr, func(*net.UDPAddr, []byte) {}, nil)
	return NewConnection(sess, fs, owners, false, false), addr
}

func handleReq(h int32, n int) []byte {
	p := make([]byte, n)
	binary.LittleEndian.PutUint32(p[4:8], uint32(h))
	return p
}

func TestHandlesScopedToClientIP(t *testing.T) {
	fs := &recFS{}
	owners := NewHandleOwners()
	a, addrA := testConn(fs, owners, "192.168.1.10", 1000)
	a2, addrA2 := testConn(fs, owners, "192.168.1.10", 2000) // same PS2, in-game session
	b, addrB := testConn(fs, owners, "192.168.1.20", 1000)

	open := append(make([]byte, 8), []byte("DVD/game.iso\x00")...)
	a.handleOpen(addrA, open)
	const h = 5

	// Another host can't touch the handle.
	b.handleRead(addrB, handleReq(h, 12))
	b.handleLseek(addrB, handleReq(h, 16))
	b.handleDread(addrB, handleReq(h, 8))
	b.handleBread(addrB, handleReq(h, 16))
	b.handleBwriteReq(addrB, handleReq(h, 16))
	b.handleWriteReq(addrB, handleReq(h, 12))
	b.handleClose(addrB, handleReq(h, 8))
	if len(fs.used) != 0 || len(fs.closed) != 0 {
		t.Fatalf("other host reached the backend: used %v, closed %v", fs.used, fs.closed)
	}

	// A second session from the same PS2 can.
	a2.handleRead(addrA2, handleReq(h, 12))
	if len(fs.used) != 1 {
		t.Fatalf("same-IP session was refused: used %v", fs.used)
	}

	// The block device handle is shared.
	b.handleBread(addrB, handleReq(BlockDeviceHandle, 16))
	if len(fs.used) != 2 {
		t.Fatalf("block device refused: used %v", fs.used)
	}

	// After the slot is reused by another host, the old owner's cleanup
	// leaves it alone.
	owners.set(h, clientIP(addrB))
	a.Close()
	if len(fs.closed) != 0 {
		t.Fatalf("stale owner closed a reused handle: %v", fs.closed)
	}
	// The new owner can still use and close it.
	b.handleClose(addrB, handleReq(h, 8))
	if len(fs.closed) != 1 || fs.closed[0] != h {
		t.Fatalf("owner's close: %v", fs.closed)
	}
}

func TestOwnershipChangesAtomically(t *testing.T) {
	owners := NewHandleOwners()
	ipA, ipB := clientIP(&net.UDPAddr{IP: net.ParseIP("10.0.0.1")}), clientIP(&net.UDPAddr{IP: net.ParseIP("10.0.0.2")})
	owners.open(ipA, func() (int32, StatInfo, error) { return 7, StatInfo{}, nil })

	// While A's close runs, nobody can check or take the slot; once it
	// returns, the slot is closed and unowned.
	closed := make(chan struct{})
	done := make(chan bool)
	go func() {
		owners.closeOwned(7, ipA, func(int32) error {
			go func() { done <- owners.owns(7, ipA) }() // blocks until close returns
			close(closed)
			return nil
		})
	}()
	<-closed
	if <-done {
		t.Fatal("handle still owned after close")
	}
	// B reopening the slot takes it over; A can no longer close it.
	owners.open(ipB, func() (int32, StatInfo, error) { return 7, StatInfo{}, nil })
	if owned, _ := owners.closeOwned(7, ipA, func(int32) error { t.Fatal("A closed B's handle"); return nil }); owned {
		t.Fatal("stale owner still owns the slot")
	}
}
