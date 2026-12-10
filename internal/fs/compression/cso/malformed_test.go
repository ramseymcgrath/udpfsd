package cso

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// writeCSO writes a CSO header, the given offset table and body.
func writeCSO(t *testing.T, size uint64, blockSize uint32, align uint8, offsets []uint32, body []byte) string {
	t.Helper()
	var b bytes.Buffer
	b.WriteString("CISO")
	binary.Write(&b, binary.LittleEndian, uint32(24))
	binary.Write(&b, binary.LittleEndian, size)
	binary.Write(&b, binary.LittleEndian, blockSize)
	b.Write([]byte{1, align, 0, 0})
	for _, o := range offsets {
		binary.Write(&b, binary.LittleEndian, o)
	}
	b.Write(body)
	path := filepath.Join(t.TempDir(), "bad.cso")
	if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOpenRejectsOversizedHeader(t *testing.T) {
	cases := map[string]string{
		// Would need a 2 TiB offset table.
		"huge size": writeCSO(t, 1<<50, 2048, 0, nil, nil),
		// One block, but the block size is past the limit.
		"huge block": writeCSO(t, 1<<31, 1<<31, 0, []uint32{32, 32}, nil),
		"bad align":  writeCSO(t, 2048, 2048, 7, []uint32{32, 32}, nil),
		"zero size":  writeCSO(t, 0, 2048, 0, []uint32{32}, nil),
	}
	for name, path := range cases {
		if c, err := Open(path); err == nil {
			c.Close()
			t.Errorf("%s: Open succeeded", name)
		}
	}
}

func TestReadBlockRejectsInflateBomb(t *testing.T) {
	var z bytes.Buffer
	w, _ := flate.NewWriter(&z, flate.BestCompression)
	w.Write(make([]byte, 1<<20)) // 1 MiB of zeros in one 2 KiB block
	w.Close()
	if z.Len() > 2*2048 {
		t.Fatalf("test stream is %d bytes, want it under the stored-size cap", z.Len())
	}
	path := writeCSO(t, 2048, 2048, 0, []uint32{32, uint32(32 + z.Len())}, z.Bytes())
	c, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ReadBlock(0); err == nil {
		t.Fatal("ReadBlock accepted a block that inflates past the block size")
	}
}

func TestReadBlockRejectsBadOffsets(t *testing.T) {
	body := make([]byte, 64)
	for name, offsets := range map[string][]uint32{
		"backwards": {64, 32},
		"too large": {32, 0x7FFFFFFF},
	} {
		c, err := Open(writeCSO(t, 2048, 2048, 0, offsets, body))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := c.ReadBlock(0); err == nil {
			t.Errorf("%s: ReadBlock succeeded", name)
		}
		c.Close()
	}
}

func TestGetStatClosesFile(t *testing.T) {
	if _, err := os.ReadDir("/dev/fd"); err != nil {
		t.Skip("no /dev/fd")
	}
	path := filepath.Join(testDir, "test.cso")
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

func TestReadBlockRejectsTruncatedBlock(t *testing.T) {
	var z bytes.Buffer
	w, _ := flate.NewWriter(&z, flate.BestCompression)
	w.Write(make([]byte, 100)) // 100 bytes in a full 2 KiB block
	w.Close()
	c, err := Open(writeCSO(t, 4096, 2048, 0, []uint32{36, uint32(36 + z.Len()), uint32(36 + z.Len())}, z.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ReadBlock(0); err == nil {
		t.Fatal("ReadBlock accepted a block that inflates short")
	}
}
