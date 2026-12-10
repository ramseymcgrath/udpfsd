package compression

import (
	"fmt"
	"io"
	"os"
)

// CachedReader wraps a BlockReader with an LRU-style block cache and implements FileObject interface
type CachedReader struct {
	br        BlockReader
	info      os.FileInfo
	cache     *blockCache
	blockSize int
	numBlocks int
	size      int64
	pos       int64
}

// NewCachedReader wraps a BlockReader with the default cache size (32 blocks).
func NewCachedReader(br BlockReader, cacheSize int, info os.FileInfo) *CachedReader {
	if cacheSize <= 0 {
		cacheSize = 32
	}
	return &CachedReader{
		br:        br,
		blockSize: br.BlockSize(),
		numBlocks: br.NumBlocks(),
		size:      br.UncompressedSize(),
		cache:     newBlockCache(cacheSize),
		info:      info,
	}
}

func (c *CachedReader) Read(p []byte) (n int, err error) {
	n, err = c.ReadAt(p, c.pos)
	c.pos += int64(n)
	if err == io.EOF && n > 0 {
		err = nil
	}
	return n, err
}

// ReadAt reads len(p) bytes of uncompressed data starting at off, without
// using or moving the Read position. It returns io.EOF when off is at or past
// the end, or when fewer than len(p) bytes remain. Not safe for concurrent
// use (the block cache is unsynchronized); callers serialize per reader.
func (c *CachedReader) ReadAt(p []byte, off int64) (n int, err error) {
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if off >= c.size {
		return 0, io.EOF
	}
	short := false
	if remaining := c.size - off; int64(len(p)) > remaining {
		p = p[:remaining]
		short = true
	}
	read := 0
	pos := off
	for len(p) > 0 && pos < c.size {
		blockIdx := int(pos / int64(c.blockSize))
		offsetInBlock := int(pos % int64(c.blockSize))
		lastBlockSize := c.blockSize
		if blockIdx == c.numBlocks-1 && c.size%int64(c.blockSize) != 0 {
			lastBlockSize = int(c.size % int64(c.blockSize))
		}
		avail := lastBlockSize - offsetInBlock
		if avail <= 0 {
			break
		}
		toRead := len(p)
		if toRead > avail {
			toRead = avail
		}
		block, err := c.getBlock(blockIdx)
		if err != nil {
			return read, err
		}
		copy(p, block[offsetInBlock:offsetInBlock+toRead])
		p = p[toRead:]
		read += toRead
		pos += int64(toRead)
	}
	if short {
		return read, io.EOF
	}
	return read, nil
}

func (c *CachedReader) Write([]byte) (int, error) {
	return 0, nil
}

func (c *CachedReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		c.pos = offset
	case io.SeekCurrent:
		c.pos += offset
	case io.SeekEnd:
		c.pos = c.size + offset
	default:
		return c.pos, fmt.Errorf("invalid whence %d", whence)
	}
	if c.pos < 0 {
		c.pos = 0
	}
	if c.pos > c.size {
		c.pos = c.size
	}
	return c.pos, nil
}

func (c *CachedReader) Close() error {
	return c.br.Close()
}

func (c *CachedReader) Stat() (os.FileInfo, error) {
	return c.info, nil
}

func (c *CachedReader) Name() string {
	return c.info.Name()
}

func (c *CachedReader) getBlock(blockIdx int) ([]byte, error) {
	if b, ok := c.cache.get(blockIdx); ok {
		return b, nil
	}
	b, err := c.br.ReadBlock(blockIdx)
	if err != nil {
		return nil, err
	}
	if len(b) != c.blockSize {
		return nil, fmt.Errorf("block %d: got %d bytes, want %d", blockIdx, len(b), c.blockSize)
	}
	c.cache.put(blockIdx, b)
	return b, nil
}
