package fs

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/pcm720/udpfsd/udpfs"
)

func TestWriteChunksRoundTrip(t *testing.T) {
	be, root := writableBackend(t, "VMC")
	h, _, err := be.Open("VMC/a.bin", os.O_RDWR|os.O_CREATE, false)
	if err != nil {
		t.Fatal(err)
	}
	defer be.Close(h)
	if err := be.WriteStart(h); err != nil {
		t.Fatal(err)
	}
	for i, part := range []string{"hello, ", "world"} {
		done, err := be.WriteChunk(h, uint16(i), uint16(len(part)), 2, []byte(part))
		if err != nil || done != (i == 1) {
			t.Fatalf("chunk %d: done=%v err=%v", i, done, err)
		}
	}
	if n, err := be.CompleteWrite(h); err != nil || n != 12 {
		t.Fatalf("CompleteWrite: %d %v", n, err)
	}
	if f := be.getFile(h); f.wr.dataBuffer != nil {
		t.Error("write buffer kept after CompleteWrite")
	}
	got, _ := os.ReadFile(filepath.Join(root, "VMC", "a.bin"))
	if !bytes.Equal(got, []byte("hello, world")) {
		t.Fatalf("file holds %q", got)
	}
}

func TestWriteChunksBounded(t *testing.T) {
	be, _ := writableBackend(t, "VMC")
	h, _, err := be.Open("VMC/a.bin", os.O_RDWR|os.O_CREATE, false)
	if err != nil {
		t.Fatal(err)
	}
	defer be.Close(h)

	// The chunk count can't change mid-transaction.
	be.WriteStart(h)
	be.WriteChunk(h, 0, 4, 3, []byte("abcd"))
	if _, err := be.WriteChunk(h, 1, 4, 60000, []byte("efgh")); err != udpfs.Errno(-udpfs.EINVAL) {
		t.Fatalf("changed chunk count: got %v", err)
	}

	// The transaction can't grow past MaxWriteTransaction.
	be.WriteStart(h)
	chunk := make([]byte, 60000)
	var i uint16
	for ; int(i)*len(chunk) <= MaxWriteTransaction; i++ {
		if _, err := be.WriteChunk(h, i, uint16(len(chunk)), 0xFFFF, chunk); err != nil {
			break
		}
	}
	if int(i)*len(chunk) > MaxWriteTransaction {
		t.Fatalf("accepted %d bytes, limit %d", int(i)*len(chunk), MaxWriteTransaction)
	}
	if f := be.getFile(h); f.wr.dataBuffer != nil {
		t.Error("write buffer kept after rejecting the transaction")
	}
}

func TestBufferedWritesBoundedAcrossHandles(t *testing.T) {
	be, _ := writableBackend(t, "VMC")
	chunk := make([]byte, 60000)
	total := 0
	var err error
	for i := 0; i < int(maxHandles) && err == nil; i++ {
		var h int32
		h, _, err = be.Open(filepath.Join("VMC", string(rune('a'+i%26))+string(rune('a'+i/26))), os.O_RDWR|os.O_CREATE, false)
		if err != nil {
			t.Fatal(err)
		}
		be.WriteStart(h)
		for n := uint16(0); n < 60; n++ { // ~3.6 MiB per handle, under the per-write cap
			if _, err = be.WriteChunk(h, n, uint16(len(chunk)), 0xFFFF, chunk); err != nil {
				break
			}
			total += len(chunk)
		}
	}
	if err == nil {
		t.Fatalf("buffered %d bytes across handles without hitting the limit", total)
	}
	if total > MaxBufferedWrites {
		t.Fatalf("buffered %d bytes, limit %d", total, MaxBufferedWrites)
	}
}

func TestWriteChunkSizeMismatch(t *testing.T) {
	be, _ := writableBackend(t, "VMC")
	h, _, _ := be.Open("VMC/a.bin", os.O_RDWR|os.O_CREATE, false)
	be.WriteStart(h)
	if _, err := be.WriteChunk(h, 0, 100, 1, []byte("short")); err != udpfs.Errno(-udpfs.EINVAL) {
		t.Fatalf("got %v, want EINVAL", err)
	}
}

func TestInvalidSectorSize(t *testing.T) {
	for _, size := range []int{-512, 1, 513, 8192, int(^uint(0) >> 1)} {
		if _, err := NewBackend(WithSectorSize(size)); err == nil {
			t.Errorf("sector size %d accepted", size)
		}
	}
}
