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

func TestBlockWriteOffsetOverflow(t *testing.T) {
	be := blockBackend(t)
	h := int32(udpfs.BlockDeviceHandle)
	if err := be.BwriteStart(h, 1<<62, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := be.WriteChunk(h, 0, 512, 1, bytes.Repeat([]byte{0xAA}, 512)); err != nil {
		t.Fatal(err)
	}
	_, err := be.CompleteWrite(h)
	wantEINVAL(t, "BWRITE sectorNr 1<<62", err)

	be.sectorSize = -512
	if err := be.BwriteStart(h, 0, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := be.WriteChunk(h, 0, 512, 1, bytes.Repeat([]byte{0xAA}, 512)); err != nil {
		t.Fatal(err)
	}
	_, err = be.CompleteWrite(h)
	wantEINVAL(t, "BWRITE negative sector size", err)
}
