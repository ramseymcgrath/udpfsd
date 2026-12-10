// Filesystem backend for UDPFS
package fs

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pcm720/udpfsd/udpfs"
)

const (
	maxHandles        int32 = 64
	handleMaxLastUsed       = time.Hour
)

// Backend implements udpfs.FS for a root directory and optional block device.
type Backend struct {
	// Handles
	lastUsed [maxHandles]time.Time // Last used timestamp for every handle
	handles  [maxHandles]handle    // Handle
	nextSlot int                   // round-robin allocation cursor

	writeBuffered atomic.Int64 // bytes held by unfinished v1 writes
	bdHandle      *blockDeviceHandle

	// Device data
	fsRoot               string
	blockDevice          string
	sectorSize           int
	compressionCacheSize int

	// root does every file operation below fsRoot (see rootfs.go).
	root           rootFS
	followSymlinks bool

	sync.Mutex
	readOnly          bool
	enableCompression bool
	// writable, when not nil, lists the host directories under fsRoot that
	// may be changed; everything else under fsRoot is read-only.
	writable []string
}

type BackendOptFunc func(s *Backend)

func WithFSRoot(path string) func(s *Backend) {
	return func(s *Backend) {
		if path != "" {
			s.fsRoot = path
		}
	}
}

// WithFollowSymlinks lets symlinks below the FS root point anywhere on the
// host. By default a path that leaves the root through a symlink is refused.
func WithFollowSymlinks() func(s *Backend) {
	return func(s *Backend) {
		s.followSymlinks = true
	}
}

func WithBlockDevice(path string) func(s *Backend) {
	return func(s *Backend) {
		if path != "" {
			s.blockDevice = path
		}
	}
}

func WithSectorSize(size int) func(s *Backend) {
	return func(s *Backend) {
		if size != 0 {
			s.sectorSize = size
		}
	}
}

// validSectorSize accepts powers of two from 512 to 4096 bytes.
func validSectorSize(size int) bool {
	return size >= 512 && size <= 4096 && size&(size-1) == 0
}

func WithReadOnly() func(s *Backend) {
	return func(s *Backend) {
		s.readOnly = true
	}
}

// WithWritablePaths makes the file system read-only except for the listed
// directories (relative to the FS root, e.g. "VMC", "nhddl") and what is
// below them: files there may be created, written and removed. An empty
// list changes nothing. The directories are resolved in NewBackend.
func WithWritablePaths(dirs []string) func(s *Backend) {
	return func(s *Backend) {
		for _, d := range dirs {
			if d = strings.TrimSpace(d); d != "" {
				s.writable = append(s.writable, d)
			}
		}
	}
}

func WithCompression() func(s *Backend) {
	return func(s *Backend) {
		s.enableCompression = true
	}
}

func WithCompressionCacheSize(ccsize int) func(s *Backend) {
	return func(s *Backend) {
		if ccsize != 0 {
			s.compressionCacheSize = ccsize
		}
	}
}

// Ensure Backend implements udpfs.FS at compile time.
var _ udpfs.FS = (*Backend)(nil)

// FS implementation assumes block device handle is 0
const assertedBlockDeviceHandle = 0
const (
	_ uint = assertedBlockDeviceHandle - udpfs.BlockDeviceHandle
	_ uint = udpfs.BlockDeviceHandle - assertedBlockDeviceHandle
)

// NewBackend initializes the filesystem implementation
func NewBackend(opts ...BackendOptFunc) (*Backend, error) {
	s := &Backend{
		sectorSize:           512,
		readOnly:             false,
		enableCompression:    false,
		compressionCacheSize: 0,
	}
	for _, o := range opts {
		o(s)
	}
	if !validSectorSize(s.sectorSize) {
		return nil, fmt.Errorf("invalid sector size %d: use 512, 1024, 2048 or 4096", s.sectorSize)
	}

	if s.fsRoot != "" {
		abs, err := filepath.Abs(s.fsRoot)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(abs)
		if err != nil || !info.IsDir() {
			return nil, fmt.Errorf("%s is not a directory", s.fsRoot)
		}
		s.fsRoot = abs
		if s.followSymlinks {
			s.root = hostRoot(abs)
		} else {
			r, err := os.OpenRoot(abs)
			if err != nil {
				return nil, err
			}
			s.root = r
		}
	}
	if s.writable != nil && s.fsRoot == "" {
		return nil, fmt.Errorf("writable paths need an FS root")
	}
	if err := s.resolveWritable(); err != nil {
		return nil, err
	}
	if s.blockDevice != "" {
		mode := os.O_RDONLY
		if !s.readOnly {
			mode = os.O_RDWR
		}
		f, err := os.OpenFile(s.blockDevice, mode, 0)
		if err != nil {
			return nil, fmt.Errorf("block device: %w", err)
		}

		info, _ := f.Stat()
		s.bdHandle = &blockDeviceHandle{
			fileHandle:       s.newFileHandle(f, s.readOnly).(*fileHandle),
			totalSectorCount: info.Size() / int64(s.sectorSize),
		}
	}
	// Print information about the mounted filesystem/block device to stdout
	s.PrintFSInfo()
	return s, nil
}

func (s *Backend) Shutdown() {
	for fd := range s.handles {
		s.freeHandle(int32(fd + 1))
	}
	if r, ok := s.root.(*os.Root); ok {
		r.Close()
	}
}
