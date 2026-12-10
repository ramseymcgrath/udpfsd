package cso

import (
	"bytes"
	"compress/flate"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/pcm720/udpfsd/internal/fs/compression/common"
)

var (
	csoMagic   = []byte{'C', 'I', 'S', 'O'}
	Extensions = []string{".cso", ".ciso"}
)

// CSO implements BlockReader for CSO/CISO (zlib block-based) format.
type CSO struct {
	f         *os.File
	stat      *common.CompressedInfo
	offsets   []uint32
	blockSize int
	numBlocks int
	size      int64
	align     uint8
}

// Open opens a CSO file and parses its header.
func Open(path string) (*CSO, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return OpenFile(f)
}

// OpenFile parses the header of a CSO file that is already open. It takes
// ownership of f: f is closed on error and by Close.
func OpenFile(f *os.File) (*CSO, error) {
	c := &CSO{f: f}
	if err := c.parseHeader(); err != nil {
		f.Close()
		return nil, err
	}
	return c, nil
}

func (c *CSO) parseHeader() error {
	_, err := c.f.Seek(0, io.SeekStart)
	if err != nil {
		return err
	}
	b := make([]byte, 24)
	if _, err := io.ReadFull(c.f, b); err != nil {
		return err
	}
	// Validate CISO header
	if !bytes.Equal(b[0:4], csoMagic) {
		return fmt.Errorf("invalid CSO magic: 0x%08X", b[0:4])
	}
	c.size = int64(binary.LittleEndian.Uint64(b[8:16]))
	c.blockSize = int(binary.LittleEndian.Uint32(b[16:20]))
	c.align = b[21]
	if c.blockSize <= 0 || c.size <= 0 {
		return fmt.Errorf("invalid CSO: block size %d, size %d", c.blockSize, c.size)
	}
	fstat, err := c.f.Stat()
	if err != nil {
		return err
	}
	c.numBlocks = int((c.size + int64(c.blockSize) - 1) / int64(c.blockSize))
	if err := common.CheckGeometry(c.blockSize, c.align, c.size, c.numBlocks+1, 24, fstat.Size()); err != nil {
		return fmt.Errorf("invalid CSO: %w", err)
	}

	// Seek to the start of the block map and initialize offset map
	_, err = c.f.Seek(24, io.SeekStart)
	if err != nil {
		return err
	}
	offsetBytes := make([]byte, (c.numBlocks+1)*4)
	if _, err := io.ReadFull(c.f, offsetBytes); err != nil {
		return err
	}
	c.offsets = make([]uint32, c.numBlocks+1)
	for i := 0; i <= c.numBlocks; i++ {
		c.offsets[i] = binary.LittleEndian.Uint32(offsetBytes[i*4 : (i+1)*4])
	}

	c.stat = common.NewCompressedInfo(filepath.Base(c.f.Name()), c.size, fstat.ModTime())
	return nil
}

func (c *CSO) BlockSize() int          { return c.blockSize }
func (c *CSO) NumBlocks() int          { return c.numBlocks }
func (c *CSO) UncompressedSize() int64 { return c.size }

func (c *CSO) ReadBlock(blockIdx int) ([]byte, error) {
	if blockIdx < 0 || blockIdx >= c.numBlocks {
		return nil, fmt.Errorf("block index %d out of range", blockIdx)
	}
	// Get block properties
	isPlain := (c.offsets[blockIdx] & 0x80000000) != 0
	readOffset := int64(c.offsets[blockIdx]&0x7FFFFFFF) << c.align
	readSize := c.blockSize
	if !isPlain {
		// If the block is compressed, get the read size by getting the next block offset
		readSize = int((int64(c.offsets[blockIdx+1]&0x7FFFFFFF) << c.align) - readOffset)
	}
	if readSize <= 0 || readSize > common.MaxStoredBlock(c.blockSize, c.align) {
		return nil, fmt.Errorf("block %d: invalid stored size %d", blockIdx, readSize)
	}
	// Read the block
	_, err := c.f.Seek(readOffset, io.SeekStart)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, readSize)
	if _, err := io.ReadFull(c.f, buf); err != nil {
		return nil, err
	}
	if isPlain {
		return buf, nil
	}
	// Try raw deflate first, then zlib
	want := common.ExpectedBlockLen(blockIdx, c.blockSize, c.size)
	out, err := decompressDeflate(buf, c.blockSize, want)
	if err != nil {
		out, err = decompressZlib(buf, c.blockSize, want)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func decompressDeflate(compressed []byte, blockSize, want int) ([]byte, error) {
	dec := flate.NewReader(bytes.NewReader(compressed))
	defer dec.Close()
	return readBlock(dec, blockSize, want)
}

func decompressZlib(compressed []byte, blockSize, want int) ([]byte, error) {
	r, err := zlib.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return readBlock(r, blockSize, want)
}

// readBlock reads one decompressed block, zero-padded to blockSize. A block
// that inflates to more than blockSize, or to less than want, is an error, so
// a crafted block can't make the server inflate without limit or serve a
// truncated block.
func readBlock(r io.Reader, blockSize, want int) ([]byte, error) {
	out := make([]byte, blockSize+1)
	n, err := io.ReadFull(r, out)
	switch {
	case err == nil:
		return nil, fmt.Errorf("block inflates to more than %d bytes", blockSize)
	case n < want:
		return nil, fmt.Errorf("block inflates to %d bytes, want %d", n, want)
	case err == io.EOF || err == io.ErrUnexpectedEOF:
		clear(out[n:])
		return out[:blockSize], nil
	default:
		return nil, err
	}
}

func (c *CSO) Stat() os.FileInfo {
	return c.stat
}

func (c *CSO) Close() error {
	if c.f == nil {
		return nil
	}
	err := c.f.Close()
	c.f = nil
	return err
}

func GetStat(path string) *common.CompressedInfo {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	return GetStatFile(f)
}

// GetStatFile reads the image size from the header of an open file. It
// doesn't close f.
func GetStatFile(f *os.File) *common.CompressedInfo {
	path := f.Name()

	b := make([]byte, 16)
	if _, err := io.ReadFull(f, b); err != nil {
		return nil
	}
	// Validate CISO header
	if !bytes.Equal(b[0:4], csoMagic) {
		return nil
	}
	size := int64(binary.LittleEndian.Uint64(b[8:16]))

	var modTime time.Time
	if fstat, err := f.Stat(); err == nil {
		modTime = fstat.ModTime()
	}
	return common.NewCompressedInfo(filepath.Base(path), int64(size), modTime)
}
