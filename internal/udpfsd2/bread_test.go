package udpfsd2

import (
	"bytes"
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
	dev           string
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
	be, err := fs.NewBackend(fs.WithBlockDevice(dev), fs.WithSectorSize(ss))
	if err != nil {
		t.Fatal(err)
	}
	sfs := &sectorFS{Backend: be, dev: dev, ss: ss}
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

func TestBlockDeviceRanges(t *testing.T) {
	const ss = 1024
	for _, tc := range []struct {
		name   string
		sector int64
		count  uint16
	}{
		{"zero count", 0, 0},
		{"negative sector", -1, 1},
		{"offset overflow", 1 << 62, 1},
		{"end overflow", math.MaxInt64 / ss, 1},
		{"crosses end", 3, 2},
		{"starts at end", 4, 1},
		{"count exceeds device", 0, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, sfs := newSectorServer(t, ss)
			read := srv.execute(nil, blockReq(udpfs.MsgBreadReq, tc.count, tc.sector), nil)
			if got := replyCode(read); got != -udpfs.EINVAL || sfs.reads.Load() != 0 {
				t.Errorf("BREAD: result %d, backend reads %d", got, sfs.reads.Load())
			}
			data := bytes.Repeat([]byte{0xaa}, int(tc.count)*ss)
			write := srv.execute(nil, blockReq(udpfs.MsgBwriteReq, tc.count, tc.sector), data)
			if got := replyCode(write); got != -udpfs.EINVAL || sfs.writes.Load() != 0 {
				t.Errorf("BWRITE: result %d, backend writes %d", got, sfs.writes.Load())
			}
			image, err := os.ReadFile(sfs.dev)
			if err != nil || !bytes.Equal(image, make([]byte, 4096)) {
				t.Fatalf("image changed: size %d, err %v", len(image), err)
			}
		})
	}
}

func TestBlockWritePayloadLength(t *testing.T) {
	srv, sfs := newSectorServer(t, 512)
	for _, size := range []int{511, 513} {
		r := srv.execute(nil, blockReq(udpfs.MsgBwriteReq, 1, 7), bytes.Repeat([]byte{0xaa}, size))
		if got := replyCode(r); got != -udpfs.EINVAL || sfs.writes.Load() != 0 {
			t.Fatalf("size %d: result %d, backend writes %d", size, got, sfs.writes.Load())
		}
	}
	data := bytes.Repeat([]byte{0xaa}, 512)
	if got := replyCode(srv.execute(nil, blockReq(udpfs.MsgBwriteReq, 1, 7), data)); got != 512 {
		t.Fatalf("BWRITE last sector: result %d", got)
	}
	r := srv.execute(nil, blockReq(udpfs.MsgBreadReq, 1, 7), nil)
	if replyCode(r) != 512 || !bytes.Equal(r.data, data) {
		t.Fatalf("BREAD last sector: result %d", replyCode(r))
	}
}

func TestRegularFileSectorIO(t *testing.T) {
	e := newEnv(t, Config{})
	original := randBytes(1, 515)
	e.file(t, "file", original)
	open := make([]byte, 8)
	open[0] = byte(udpfs.MsgOpenReq)
	le.PutUint16(open[2:], udpfs.Flag_ReadWrite)
	h := replyCode(e.srv.execute(nil, append(open, "file\x00"...), nil))
	if h <= 0 {
		t.Fatalf("OPEN: result %d", h)
	}
	request := func(op udpfs.MsgType, sector int64, count uint16, data []byte) reply {
		req := blockReq(op, count, sector)
		le.PutUint32(req[4:], uint32(h))
		return e.srv.execute(nil, req, data)
	}
	for _, tc := range []struct {
		sector int64
		count  uint16
	}{
		{0, 0}, {-1, 1}, {1 << 62, 1}, {math.MaxInt64 / 512, 1},
	} {
		if got := replyCode(request(udpfs.MsgBreadReq, tc.sector, tc.count, nil)); got != -udpfs.EINVAL {
			t.Errorf("BREAD sector %d count %d: result %d", tc.sector, tc.count, got)
		}
		if got := replyCode(request(udpfs.MsgBwriteReq, tc.sector, tc.count, make([]byte, int(tc.count)*512))); got != -udpfs.EINVAL {
			t.Errorf("BWRITE sector %d count %d: result %d", tc.sector, tc.count, got)
		}
	}
	for sector, want := range [][]byte{original, original[512:], nil} {
		r := request(udpfs.MsgBreadReq, int64(sector), 2, nil)
		if replyCode(r) != int32(len(want)) || !bytes.Equal(r.data, want) {
			t.Fatalf("BREAD sector %d: result %d, size %d", sector, replyCode(r), len(r.data))
		}
	}
	data := bytes.Repeat([]byte{0xaa}, 512)
	if got := replyCode(request(udpfs.MsgBwriteReq, 4, 1, data)); got != 512 {
		t.Fatalf("BWRITE: result %d", got)
	}
	want := make([]byte, 5*512)
	copy(want, original)
	copy(want[4*512:], data)
	got, err := os.ReadFile(filepath.Join(e.root, "file"))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("file after BWRITE: size %d, err %v", len(got), err)
	}
	if r := request(udpfs.MsgBreadReq, 5, 1, nil); replyCode(r) != 0 || len(r.data) != 0 {
		t.Fatalf("BREAD at EOF: result %d, size %d", replyCode(r), len(r.data))
	}
}
