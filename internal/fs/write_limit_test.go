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
