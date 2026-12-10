package fs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pcm720/udpfsd/udpfs"
)

func TestBlockWriteStaysInsideImage(t *testing.T) {
	img := filepath.Join(t.TempDir(), "disk.img")
	if err := os.WriteFile(img, make([]byte, 8*512), 0o644); err != nil {
		t.Fatal(err)
	}
	be, err := NewBackend(WithBlockDevice(img))
	if err != nil {
		t.Fatal(err)
	}
	bd := int32(udpfs.BlockDeviceHandle)
	for _, c := range []struct {
		sector int64
		count  uint16
		ok     bool
	}{
		{0, 8, true},        // whole image
		{7, 1, true},        // last sector
		{7, 2, false},       // ends past the image
		{8, 1, false},       // starts past the image
		{-1, 1, false},      // negative
		{1 << 62, 1, false}, // offset would overflow
	} {
		err := be.BwriteStart(bd, c.sector, c.count)
		if (err == nil) != c.ok {
			t.Errorf("BwriteStart(%d, %d): err=%v, want ok=%v", c.sector, c.count, err, c.ok)
		}
	}

	// The assembled payload has to match the sector count exactly.
	if err := be.BwriteStart(bd, 0, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := be.WriteChunk(bd, 0, 512, 1, make([]byte, 512)); err != nil {
		t.Fatal(err)
	}
	if _, err := be.CompleteWrite(bd); err == nil {
		t.Error("CompleteWrite accepted 1 sector for a 2-sector write")
	}
	if st, _ := os.Stat(img); st.Size() != 8*512 {
		t.Errorf("image is now %d bytes", st.Size())
	}

	// Reads past the end stay short reads, but a negative start is refused.
	buf := make([]byte, 4096)
	if _, err := be.Bread(bd, -1, 1, buf); err == nil {
		t.Error("Bread accepted a negative sector")
	}
	if data, err := be.Bread(bd, 6, 4, buf); err != nil || len(data) != 2*512 {
		t.Errorf("Bread at the end: %d bytes, %v", len(data), err)
	}
}
