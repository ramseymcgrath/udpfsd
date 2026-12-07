package fs

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/pcm720/udpfsd/udpfs"
)

// blockBackend returns a backend with a 4 KiB block device whose bytes are
// their index mod 256.
func blockBackend(t *testing.T, opts ...BackendOptFunc) *Backend {
	t.Helper()
	dev := filepath.Join(t.TempDir(), "dev.img")
	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i)
	}
	if err := os.WriteFile(dev, data, 0644); err != nil {
		t.Fatal(err)
	}
	be, err := NewBackend(append([]BackendOptFunc{WithBlockDevice(dev)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return be
}

func wantEINVAL(t *testing.T, what string, err error) {
	t.Helper()
	var e udpfs.Errno
	if !errors.As(err, &e) || e != udpfs.Errno(-udpfs.EINVAL) {
		t.Fatalf("%s: got %v, want EINVAL", what, err)
	}
}

func TestWithSectorSizeRejectsNonPositive(t *testing.T) {
	for _, ss := range []int{0, -1, -512} {
		be := blockBackend(t, WithSectorSize(ss))
		if got := be.SectorSize(udpfs.BlockDeviceHandle); got != 512 {
			t.Errorf("WithSectorSize(%d): sector size %d, want default 512", ss, got)
		}
	}
	be := blockBackend(t, WithSectorSize(2048))
	if got := be.SectorSize(udpfs.BlockDeviceHandle); got != 2048 {
		t.Errorf("WithSectorSize(2048): sector size %d", got)
	}
}

func TestBreadRejectsBadSectorSize(t *testing.T) {
	for _, ss := range []int{0, -1, -512} {
		be := blockBackend(t)
		be.sectorSize = ss // bypass WithSectorSize
		buf := make([]byte, 4096)
		_, err := be.Bread(udpfs.BlockDeviceHandle, 0, 1, buf)
		wantEINVAL(t, "Bread with sector size "+strconv.Itoa(ss), err)
	}
}

func TestBreadOffsetOverflow(t *testing.T) {
	be := blockBackend(t)
	buf := make([]byte, 4096)
	// 1<<62 * 512 wraps to 0 in int64 and would read sector 0
	_, err := be.Bread(udpfs.BlockDeviceHandle, 1<<62, 1, buf)
	wantEINVAL(t, "sectorNr 1<<62", err)
	_, err = be.Bread(udpfs.BlockDeviceHandle, -1, 1, buf)
	wantEINVAL(t, "negative sectorNr", err)
}

func TestBreadCountOverflow(t *testing.T) {
	be := blockBackend(t)
	be.sectorSize = math.MaxInt/2 + 1 // 2*sectorSize wraps negative
	buf := make([]byte, 4096)
	_, err := be.Bread(udpfs.BlockDeviceHandle, 0, 2, buf)
	wantEINVAL(t, "sectorCount*sectorSize overflow", err)
}

func TestBreadBounds(t *testing.T) {
	be := blockBackend(t)
	buf := make([]byte, 1024)
	_, err := be.Bread(udpfs.BlockDeviceHandle, 0, 3, buf)
	wantEINVAL(t, "byte count above buffer", err)

	got, err := be.Bread(udpfs.BlockDeviceHandle, 1, 2, buf)
	if err != nil {
		t.Fatalf("valid Bread: %v", err)
	}
	want := make([]byte, 1024)
	for i := range want {
		want[i] = byte(512 + i)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("valid Bread returned wrong data")
	}
}

func TestReadRejectsOversize(t *testing.T) {
	be := blockBackend(t)
	buf := make([]byte, 16)
	_, _, err := be.Read(udpfs.BlockDeviceHandle, 17, buf)
	wantEINVAL(t, "READ size above buffer", err)
	n, _, err := be.Read(udpfs.BlockDeviceHandle, 16, buf)
	if err != nil || n != 16 {
		t.Fatalf("valid Read: n=%d err=%v", n, err)
	}
}

func TestBlockDeviceRanges(t *testing.T) {
	be := blockBackend(t, WithSectorSize(1024))
	const h = udpfs.BlockDeviceHandle
	buf := make([]byte, 5*1024)
	original, err := os.ReadFile(be.blockDevice)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		sector int64
		count  uint16
	}{
		{"zero count", 0, 0},
		{"negative sector", -1, 1},
		{"offset overflow", 1 << 62, 1},
		{"end overflow", math.MaxInt64 / 1024, 1},
		{"crosses end", 3, 2},
		{"starts at end", 4, 1},
		{"count exceeds device", 0, 5},
	} {
		t.Run(tc.name+"/Bread", func(t *testing.T) {
			_, err := be.Bread(h, tc.sector, tc.count, buf)
			wantEINVAL(t, "Bread", err)
		})
		t.Run(tc.name+"/BwriteStart", func(t *testing.T) {
			wantEINVAL(t, "BwriteStart", be.BwriteStart(h, tc.sector, tc.count))
		})
	}
	got, err := os.ReadFile(be.blockDevice)
	if err != nil || !bytes.Equal(got, original) {
		t.Fatalf("image changed after invalid range: size %d, err %v", len(got), err)
	}

	got, err = be.Bread(h, 3, 1, buf)
	if err != nil || !bytes.Equal(got, original[3*1024:]) {
		t.Fatalf("reading last sector: size %d, err %v", len(got), err)
	}

	be.sectorSize = -512
	wantEINVAL(t, "BwriteStart with negative sector size", be.BwriteStart(h, 0, 1))
}

func TestBlockWritePayloadLength(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"short", 511}, {"exact", 512}, {"oversize", 513},
	} {
		t.Run(tc.name, func(t *testing.T) {
			be := blockBackend(t)
			want, err := os.ReadFile(be.blockDevice)
			if err != nil {
				t.Fatal(err)
			}
			const h = udpfs.BlockDeviceHandle
			if err := be.BwriteStart(h, 7, 1); err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte{0xaa}, tc.size)
			for i, chunk := range [][]byte{data[:256], data[256:]} {
				done, err := be.WriteChunk(h, uint16(i), uint16(len(chunk)), 2, chunk)
				if err != nil || done != (i == 1) {
					t.Fatalf("chunk %d: done %t, err %v", i, done, err)
				}
			}
			n, err := be.CompleteWrite(h)
			if tc.size == 512 {
				if err != nil || n != 0 {
					t.Fatalf("CompleteWrite: n %d, err %v", n, err)
				}
				copy(want[7*512:], data)
			} else if !errors.Is(err, udpfs.Errno(-udpfs.EINVAL)) {
				t.Errorf("CompleteWrite: got %v, want EINVAL", err)
			}
			got, err := os.ReadFile(be.blockDevice)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("unexpected image after CompleteWrite: size %d, err %v", len(got), err)
			}
		})
	}
}

func TestRegularFileSectorIO(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "file")
	original := bytes.Repeat([]byte{0x33}, 515)
	if err := os.WriteFile(path, original, 0644); err != nil {
		t.Fatal(err)
	}
	be := blockBackend(t, WithFSRoot(root), WithSectorSize(2048))
	h, _, err := be.Open("file", os.O_RDWR, false)
	if err != nil {
		t.Fatal(err)
	}
	defer be.Close(h)
	buf := make([]byte, 1024)
	for _, tc := range []struct {
		sector int64
		count  uint16
	}{
		{0, 0}, {-1, 1}, {1 << 62, 1}, {math.MaxInt64 / 512, 1},
	} {
		t.Run("invalid sector "+strconv.FormatInt(tc.sector, 10), func(t *testing.T) {
			_, err := be.Bread(h, tc.sector, tc.count, buf)
			wantEINVAL(t, "Bread", err)
			wantEINVAL(t, "BwriteStart", be.BwriteStart(h, tc.sector, tc.count))
		})
	}
	for sector, want := range [][]byte{original, original[512:], nil} {
		got, err := be.Bread(h, int64(sector), 2, buf)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Bread sector %d: size %d, err %v", sector, len(got), err)
		}
	}
	if err := be.BwriteStart(h, 4, 1); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0xaa}, 512)
	if done, err := be.WriteChunk(h, 0, 512, 1, data); err != nil || !done {
		t.Fatalf("WriteChunk: done %t, err %v", done, err)
	}
	if _, err := be.CompleteWrite(h); err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 5*512)
	copy(want, original)
	copy(want[4*512:], data)
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("file after BWRITE: size %d, err %v", len(got), err)
	}
	got, err = be.Bread(h, 5, 1, buf)
	if err != nil || len(got) != 0 {
		t.Fatalf("Bread at EOF: size %d, err %v", len(got), err)
	}
}
