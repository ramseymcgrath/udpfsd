package common

import (
	"fmt"
	"os"
	"time"
)

// CompressedInfo holds uncompressed size and format name for stat/listdir.
type CompressedInfo struct {
	modTime time.Time
	name    string
	size    int64
}

func NewCompressedInfo(name string, size int64, modTime time.Time) *CompressedInfo {
	return &CompressedInfo{
		name:    name,
		size:    size,
		modTime: modTime,
	}
}

func (c *CompressedInfo) Name() string {
	return c.name
}
func (c *CompressedInfo) Size() int64 {
	return c.size
}
func (c *CompressedInfo) Mode() os.FileMode {
	return 0
}
func (c *CompressedInfo) ModTime() time.Time {
	return c.modTime
}
func (c *CompressedInfo) IsDir() bool {
	return false
}
func (c *CompressedInfo) Sys() any {
	return nil
}

// Limits on CSO/ZSO header fields. Real images use 2 KiB blocks and an
// alignment of 0 to 2; the bounds only stop a damaged or crafted header from
// making the server allocate or loop without limit.
const (
	MaxBlockSize = 1 << 20
	MaxAlign     = 12
)

// CheckGeometry validates block size, alignment and the offset table size
// (entries 4-byte entries starting at tableStart) against the file size.
func CheckGeometry(blockSize int, align uint8, size int64, entries int, tableStart, fileSize int64) error {
	if blockSize <= 0 || blockSize > MaxBlockSize {
		return fmt.Errorf("invalid block size %d", blockSize)
	}
	if align > MaxAlign {
		return fmt.Errorf("invalid alignment %d", align)
	}
	if size <= 0 {
		return fmt.Errorf("invalid uncompressed size %d", size)
	}
	if entries <= 0 || tableStart < 0 || int64(entries) > (fileSize-tableStart)/4 {
		return fmt.Errorf("offset table (%d entries) does not fit in the file", entries)
	}
	return nil
}

// MaxStoredBlock is the largest on-disk size accepted for one block: a
// compressed block never needs much more than the block itself, plus the
// alignment padding after it.
func MaxStoredBlock(blockSize int, align uint8) int {
	return 2*blockSize + 1<<align
}
