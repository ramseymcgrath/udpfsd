package zso

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pcm720/udpfsd/internal/fs/compression/common"
	"github.com/pierrec/lz4/v4"
)

// writeZISO writes a ZISO header, the given offset table and body.
func writeZISO(t *testing.T, size uint64, blockSize uint32, align uint8, offsets []uint32, body []byte) string {
	t.Helper()
	var b bytes.Buffer
	b.WriteString("ZISO")
	binary.Write(&b, binary.LittleEndian, uint32(24))
	binary.Write(&b, binary.LittleEndian, size)
	binary.Write(&b, binary.LittleEndian, blockSize)
	b.Write([]byte{1, align, 0, 0})
	for _, o := range offsets {
		binary.Write(&b, binary.LittleEndian, o)
	}
	b.Write(body)
	path := filepath.Join(t.TempDir(), "bad.zso")
	if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOpenRejectsOversizedHeader(t *testing.T) {
	cases := map[string]string{
		"huge size":  writeZISO(t, 1<<50, 2048, 0, nil, nil),
		"huge block": writeZISO(t, 1<<31, 1<<31, 0, []uint32{32, 32}, nil),
		"bad align":  writeZISO(t, 2048, 2048, 7, []uint32{32, 32}, nil),
	}
	for name, path := range cases {
		if z, err := Open(path); err == nil {
			z.Close()
			t.Errorf("%s: Open succeeded", name)
		}
	}
}

func TestReadBlockRejectsOversizedBlock(t *testing.T) {
	body := make([]byte, 64)
	z, err := Open(writeZISO(t, 2048, 2048, 0, []uint32{32, 0x7FFFFFFF}, body))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	if _, err := z.ReadBlock(0); err == nil {
		t.Fatal("ReadBlock accepted a 2 GiB block")
	}
}

func TestReadBlockGarbageFailsFast(t *testing.T) {
	// 4 KiB of data that isn't LZ4: the retry loop has to give up after the
	// alignment budget, not after one attempt per byte.
	body := bytes.Repeat([]byte{0xF0}, 4096)
	z, err := Open(writeZISO(t, 2048, 2048, 0, []uint32{32, 32 + 4096}, body))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	if _, err := z.ReadBlock(0); err == nil {
		t.Fatal("ReadBlock decoded garbage")
	}
}

func TestReadBlockShortOutput(t *testing.T) {
	src := bytes.Repeat([]byte("udpfs"), 100) // 500 bytes, less than a block
	dst := make([]byte, lz4.CompressBlockBound(len(src)))
	n, err := lz4.CompressBlock(src, dst, nil)
	if err != nil || n == 0 {
		t.Fatalf("compress: %d %v", n, err)
	}
	offsets := []uint32{32, uint32(32 + n)}

	// A 500-byte image: the only block is the last one and may be short.
	z, err := Open(writeZISO(t, 500, 2048, 0, offsets, dst[:n]))
	if err != nil {
		t.Fatal(err)
	}
	out, err := z.ReadBlock(0)
	z.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2048 || !bytes.Equal(out[:len(src)], src) {
		t.Fatalf("got %d bytes, want a full 2048-byte block starting with the data", len(out))
	}

	// In a 2048-byte image the same block is truncated.
	z, err = Open(writeZISO(t, 2048, 2048, 0, offsets, dst[:n]))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	if _, err := z.ReadBlock(0); err == nil {
		t.Fatal("ReadBlock accepted a block that decodes short")
	}
}

func TestReadBlockRetriesBounded(t *testing.T) {
	// Largest block and alignment allowed, filled with data that isn't LZ4.
	bs := common.MaxBlockSize
	body := bytes.Repeat([]byte{0xF0}, common.MaxStoredBlock(bs, common.MaxAlign))
	z, err := Open(writeZISO(t, uint64(bs), uint32(bs), common.MaxAlign,
		[]uint32{1, uint32(1 + len(body)>>common.MaxAlign)}, append(make([]byte, 64-32), body...)))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	start := time.Now()
	if _, err := z.ReadBlock(0); err == nil {
		t.Fatal("ReadBlock decoded garbage")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("one bad block took %v", d)
	}
}

func TestGetStatClosesFile(t *testing.T) {
	if _, err := os.ReadDir("/dev/fd"); err != nil {
		t.Skip("no /dev/fd")
	}
	path := filepath.Join(testDir, "test.zso")
	count := func() int { e, _ := os.ReadDir("/dev/fd"); return len(e) }
	before := count()
	for range 200 {
		if GetStat(path) == nil {
			t.Fatal("GetStat failed")
		}
	}
	if after := count(); after > before+5 {
		t.Fatalf("open descriptors went from %d to %d", before, after)
	}
}
