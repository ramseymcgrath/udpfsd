package udpfsd2

import (
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/pcm720/udpfsd/internal/fs"
	"github.com/pcm720/udpfsd/udpfs"
)

// sectorFS reports a fixed sector size and records positional I/O, so tests
// can check that a rejected request never reached the backend.
type sectorFS struct {
	*fs.Backend
	ss            int
	reads, writes atomic.Int64
}

func (f *sectorFS) SectorSize(int32) int { return f.ss }

func (f *sectorFS) ReadAt(h int32, off int64, buf []byte) (int, error) {
	f.reads.Add(1)
	return f.Backend.ReadAt(h, off, buf)
}

func (f *sectorFS) WriteAt(h int32, off int64, b []byte) (int, error) {
	f.writes.Add(1)
	return f.Backend.WriteAt(h, off, b)
}

func newSectorServer(t *testing.T, ss int) (*Server, *sectorFS) {
	t.Helper()
	dev := filepath.Join(t.TempDir(), "dev.img")
	if err := os.WriteFile(dev, make([]byte, 4096), 0644); err != nil {
		t.Fatal(err)
	}
	be, err := fs.NewBackend(fs.WithBlockDevice(dev))
	if err != nil {
		t.Fatal(err)
	}
	sfs := &sectorFS{Backend: be, ss: ss}
	srv, err := New(Config{FS: sfs, DiscoveryAddr: "127.0.0.1:0", DataAddr: "127.0.0.1:0", AuthFailLimit: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	return srv, sfs
}

func blockReq(t udpfs.MsgType, count uint16, sector int64) []byte {
	b := make([]byte, 16)
	b[0] = byte(t)
	le.PutUint16(b[2:], count)
	le.PutUint32(b[4:], uint32(udpfs.BlockDeviceHandle))
	le.PutUint64(b[8:], uint64(sector))
	return b
}

func replyCode(r reply) int32 { return int32(le.Uint32(r.hdr[4:])) }

func TestBreadValidatesSize(t *testing.T) {
	cases := []struct {
		name   string
		ss     int
		count  uint16
		sector int64
	}{
		{"zero sector size", 0, 1, 0},
		{"negative sector size", -512, 1, 0},
		{"offset overflow", 512, 1, 1 << 62},
		{"negative sector", 512, 1, -1},
		{"count above MaxRead", 512, MaxRead/512 + 1, 0},
		{"count overflow", math.MaxInt/2 + 1, 2, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv, sfs := newSectorServer(t, c.ss)
			r := srv.execute(nil, blockReq(udpfs.MsgBreadReq, c.count, c.sector), nil)
			if got := replyCode(r); got != -udpfs.EINVAL {
				t.Fatalf("BREAD: result %d, want %d", got, -udpfs.EINVAL)
			}
			if n := sfs.reads.Load(); n != 0 {
				t.Fatalf("BREAD reached the backend %d times", n)
			}
		})
	}

	srv, _ := newSectorServer(t, 512)
	r := srv.execute(nil, blockReq(udpfs.MsgBreadReq, 2, 1), nil)
	if got := replyCode(r); got != 1024 || len(r.data) != 1024 {
		t.Fatalf("valid BREAD: result %d, %d bytes", got, len(r.data))
	}
}

func TestBwriteValidatesOffset(t *testing.T) {
	cases := []struct {
		name   string
		ss     int
		sector int64
	}{
		{"zero sector size", 0, 0},
		{"negative sector size", -512, 0},
		{"offset overflow", 512, 1 << 62},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv, sfs := newSectorServer(t, c.ss)
			r := srv.execute(nil, blockReq(udpfs.MsgBwriteReq, 1, c.sector), make([]byte, 512))
			if got := replyCode(r); got != -udpfs.EINVAL {
				t.Fatalf("BWRITE: result %d, want %d", got, -udpfs.EINVAL)
			}
			if n := sfs.writes.Load(); n != 0 {
				t.Fatalf("BWRITE reached the backend %d times", n)
			}
		})
	}
}

func TestReadRejectsAboveMaxRead(t *testing.T) {
	srv, sfs := newSectorServer(t, 512)
	req := make([]byte, readReqV2Len)
	req[0] = byte(udpfs.MsgReadReq)
	le.PutUint32(req[4:], uint32(udpfs.BlockDeviceHandle))
	le.PutUint32(req[8:], MaxRead+1)
	if got := replyCode(srv.execute(nil, req, nil)); got != -udpfs.EINVAL {
		t.Fatalf("positional READ above MaxRead: result %d", got)
	}
	if got := replyCode(srv.execute(nil, req[:12], nil)); got != -udpfs.EINVAL {
		t.Fatalf("legacy READ above MaxRead: result %d", got)
	}
	if n := sfs.reads.Load(); n != 0 {
		t.Fatalf("READ reached the backend %d times", n)
	}
}
