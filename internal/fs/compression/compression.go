package compression

import (
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/pcm720/udpfsd/internal/fs/compression/chd"
	"github.com/pcm720/udpfsd/internal/fs/compression/common"
	"github.com/pcm720/udpfsd/internal/fs/compression/cso"
	"github.com/pcm720/udpfsd/internal/fs/compression/zso"
	"github.com/pcm720/udpfsd/internal/fs/interfaces"
)

// BlockReader is the interface that compressed format backends must implement.
type BlockReader interface {
	ReadBlock(blockIdx int) ([]byte, error)
	BlockSize() int
	NumBlocks() int
	UncompressedSize() int64
	Close() error
	Stat() os.FileInfo
}

// Open opens a compressed file by extension and returns a FileWrapper (cached).
// Returns nil if the format is not supported.
func Open(path string, cacheSize int) interfaces.FileObject {
	var br BlockReader
	var err error
	info := &common.CompressedInfo{}
	ext := strings.ToLower(filepath.Ext(path))
	switch {
	case slices.Contains(zso.Extensions, ext):
		z, err := zso.Open(path)
		if err != nil {
			return nil
		}
		br = z
	case slices.Contains(cso.Extensions, ext):
		c, err := cso.Open(path)
		if err != nil {
			return nil
		}
		br = c
	case slices.Contains(chd.Extensions, ext):
		br, err = chd.Open(path)
		if err != nil {
			return nil
		}
	default:
		return nil
	}
	if err != nil || br == nil {
		return nil
	}
	if cacheSize <= 0 {
		cacheSize = 32
	}

	return NewCachedReader(br, cacheSize, info)
}

// Returns a slice of supported compression formats
func GetSupportedFormats() []string {
	formats := []string{"ZSO", "CSO"}
	if chd.Available {
		formats = append(formats, "CHD")
	}
	return formats
}

// Returns a slice of supported compression formats
func GetSupportedExtensions() []string {
	var exts []string
	exts = append(exts, cso.Extensions...)
	exts = append(exts, zso.Extensions...)
	if chd.Available {
		exts = append(exts, chd.Extensions...)
	}
	return exts
}

// Retrieves os.FileInfo for compressed ISO
// Returns nil if file is invalid
func GetStat(path string) os.FileInfo {
	ext := strings.ToLower(filepath.Ext(path))
	var fstat *common.CompressedInfo = nil
	switch {
	case slices.Contains(zso.Extensions, ext):
		fstat = zso.GetStat(path)
	case slices.Contains(cso.Extensions, ext):
		fstat = cso.GetStat(path)
	case slices.Contains(chd.Extensions, ext):
		fstat = chd.GetStat(path)
	}
	if fstat == nil {
		return nil
	}
	return fstat
}

// OpenFile is Open for an image the caller already opened (for example
// through an os.Root, so the open can't leave the served directory). It
// takes ownership of f. CHD is opened by libchdr from hostPath, so the
// file at hostPath must still be the one the caller opened.
func OpenFile(f *os.File, hostPath string, cacheSize int) interfaces.FileObject {
	var br BlockReader
	ext := strings.ToLower(filepath.Ext(hostPath))
	switch {
	case slices.Contains(zso.Extensions, ext):
		z, err := zso.OpenFile(f)
		if err != nil {
			return nil
		}
		br = z
	case slices.Contains(cso.Extensions, ext):
		c, err := cso.OpenFile(f)
		if err != nil {
			return nil
		}
		br = c
	case slices.Contains(chd.Extensions, ext):
		same := sameFile(f, hostPath)
		f.Close()
		if !same {
			return nil
		}
		c, err := chd.Open(hostPath)
		if err != nil || c == nil {
			return nil
		}
		br = c
	default:
		f.Close()
		return nil
	}
	if cacheSize <= 0 {
		cacheSize = 32
	}
	return NewCachedReader(br, cacheSize, &common.CompressedInfo{})
}

// GetStatFile is GetStat for an image the caller already opened. It
// doesn't close f.
func GetStatFile(f *os.File, hostPath string) os.FileInfo {
	ext := strings.ToLower(filepath.Ext(hostPath))
	var fstat *common.CompressedInfo
	switch {
	case slices.Contains(zso.Extensions, ext):
		fstat = zso.GetStatFile(f)
	case slices.Contains(cso.Extensions, ext):
		fstat = cso.GetStatFile(f)
	case slices.Contains(chd.Extensions, ext):
		if sameFile(f, hostPath) {
			fstat = chd.GetStat(hostPath)
		}
	}
	if fstat == nil {
		return nil
	}
	return fstat
}

// sameFile reports whether hostPath still names the file f has open.
func sameFile(f *os.File, hostPath string) bool {
	a, err := f.Stat()
	if err != nil {
		return false
	}
	b, err := os.Stat(hostPath)
	return err == nil && os.SameFile(a, b)
}
