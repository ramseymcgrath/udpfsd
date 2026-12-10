package fs

import (
	"io"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pcm720/udpfsd/internal/fs/interfaces"
	"github.com/pcm720/udpfsd/udpfs"
)

// handle is either a file or a directory.
type handle interface {
	io.Closer
}

type blockDeviceHandle struct {
	*fileHandle
	totalSectorCount int64
}

type fileHandle struct {
	obj     interfaces.FileObject
	Name    func() string
	Read    func(p []byte) (n int, err error)
	Write   func(p []byte) (n int, err error)
	Seek    func(offset int64, whence int) (int64, error)
	Stat    func() (os.FileInfo, error)
	closeFn func() error

	wr writeState
	sync.Mutex

	readOnly bool
}

// MaxWriteTransaction caps the bytes buffered for one v1 WRITE_REQ or
// BWRITE_REQ, and MaxBufferedWrites the bytes buffered by unfinished writes
// on all handles together.
const (
	MaxWriteTransaction = udpfs.MaxWriteTransaction
	MaxBufferedWrites   = 16 << 20
)

type writeState struct {
	dataBuffer     []byte
	sectorNumber   int64
	sectorCount    uint16
	totalChunks    uint16
	receivedChunks uint16
	blockWrite     bool
	budget         *atomic.Int64 // Backend.writeBuffered
}

// reset drops any buffered write and returns its bytes to the budget.
func (w *writeState) reset() {
	if w.budget != nil {
		w.budget.Add(-int64(len(w.dataBuffer)))
	}
	*w = writeState{budget: w.budget}
}

func (f *fileHandle) Close() error {
	f.wr.reset()
	if f.closeFn != nil {
		return f.closeFn()
	}
	return nil
}

type dirHandle struct {
	dirPath string
	entries []os.DirEntry
	index   int
	sync.Mutex
}

func (d *dirHandle) Close() error { return nil }

// slot maps an external handle (1..maxHandles; 0 is the block device) to
// its table index. ok is false for anything out of range, so malformed
// requests never index outside the table.
func slot(handle int32) (int, bool) {
	if handle < 1 || handle > maxHandles {
		return 0, false
	}
	return int(handle - 1), true
}

// allocHandle takes the next free slot after the last one allocated
// (round robin), so a just-closed handle number is not handed out again
// at once and a stale number held by a client is unlikely to hit a newer
// file.
func (s *Backend) allocHandle(h handle) int32 {
	s.Lock()
	defer s.Unlock()
	oldestHandle, oldestHandleTimestamp := 0, time.Now()
	for n := 0; n < int(maxHandles); n++ {
		i := (s.nextSlot + n) % int(maxHandles)
		if s.handles[i] == nil {
			s.handles[i] = h
			s.lastUsed[i] = time.Now()
			s.nextSlot = (i + 1) % int(maxHandles)
			// Handle 0 is reserved for block device, so our external handles start with 1
			return int32(i + 1)
		}
		// Determine the oldest handle
		if s.lastUsed[i].Before(oldestHandleTimestamp) {
			oldestHandle = i
			oldestHandleTimestamp = s.lastUsed[i]
		}
	}

	if time.Since(oldestHandleTimestamp) >= handleMaxLastUsed {
		// If the oldest handle hasn't been used for at least handleMaxLastUsed,
		// close and reallocate its index to the new handle
		log.Printf("fs: no free handles left, evicting handle %d", oldestHandle+1)
		s.handles[oldestHandle].Close()
		s.handles[oldestHandle] = h
		s.lastUsed[oldestHandle] = time.Now()
		s.nextSlot = (oldestHandle + 1) % int(maxHandles)
		return int32(oldestHandle + 1)
	}
	log.Println("fs: no free handles left")
	return -udpfs.EMFILE
}

// freeHandle closes handle. It reports false for a handle that is out of
// range or not open.
func (s *Backend) freeHandle(handle int32) bool {
	if handle == udpfs.BlockDeviceHandle {
		// Block device is opened for server lifetime
		return true
	}
	i, ok := slot(handle)
	if !ok {
		return false
	}
	s.Lock()
	defer s.Unlock()
	if h := s.handles[i]; h != nil {
		h.Close()
		s.handles[i] = nil
		return true
	}
	return false
}

// IsOpen reports whether handle refers to an open file or directory (the
// block device handle counts as open when a block device is configured).
func (s *Backend) IsOpen(handle int32) bool {
	if handle == udpfs.BlockDeviceHandle {
		return s.bdHandle != nil
	}
	i, ok := slot(handle)
	if !ok {
		return false
	}
	s.Lock()
	defer s.Unlock()
	return s.handles[i] != nil
}

func (s *Backend) getFile(handle int32) *fileHandle {
	if handle < 0 {
		return nil
	}

	if handle == udpfs.BlockDeviceHandle {
		if s.bdHandle == nil {
			return nil
		}
		return s.bdHandle.fileHandle
	}
	i, ok := slot(handle)
	if !ok {
		return nil
	}
	s.Lock()
	defer s.Unlock()
	fh, ok := s.handles[i].(*fileHandle)
	if !ok || fh == nil {
		return nil
	}
	s.lastUsed[i] = time.Now()
	return fh
}

func (s *Backend) getFileByPath(hostPath string) *fileHandle {
	s.Lock()
	defer s.Unlock()

	for idx, f := range s.handles {
		if fh, ok := f.(*fileHandle); ok {
			if fh.Name() == hostPath {
				s.lastUsed[idx] = time.Now()
				return fh
			}
		}
	}
	return nil
}

// getFileState returns whether the file at hostPath is currently open, and if so whether for writing.
func (s *Backend) getFileState(hostPath string) (open bool, readOnly bool) {
	s.Lock()
	defer s.Unlock()

	for _, f := range s.handles {
		if fh, ok := f.(*fileHandle); ok && fh.Name() == hostPath {
			return true, fh.readOnly
		}
	}
	return false, true
}

func (s *Backend) getDir(handle int32) *dirHandle {
	i, ok := slot(handle)
	if !ok {
		return nil
	}
	s.Lock()
	defer s.Unlock()
	dh, ok := s.handles[i].(*dirHandle)
	if !ok || dh == nil {
		return nil
	}
	s.lastUsed[i] = time.Now()
	return dh
}

func (s *Backend) newFileHandle(f interfaces.FileObject, readOnly bool) handle {
	return &fileHandle{
		obj:      f,
		Read:     f.Read,
		Write:    f.Write,
		Seek:     f.Seek,
		Name:     f.Name,
		Stat:     f.Stat,
		closeFn:  f.Close,
		readOnly: readOnly,
		wr:       writeState{budget: &s.writeBuffered},
	}
}

// HandleIsCurrent reports whether handle, opened on clientPath, still
// refers to the file now at that path. A file replaced on disk (a new file
// renamed over it) leaves an open handle on the old one, which must not be
// handed to a new open. False when the path is gone or now names another
// file; true when it cannot tell (e.g. a decompressing wrapper).
func (s *Backend) HandleIsCurrent(handle int32, clientPath string) bool {
	f := s.getFile(handle)
	if f == nil {
		return false
	}
	resolved, ok := s.resolvePath(clientPath)
	if !ok {
		return false
	}
	now, err := s.root.Stat(s.rel(resolved))
	if err != nil {
		return false
	}
	f.Lock()
	held, err := f.Stat()
	f.Unlock()
	if err != nil {
		return true
	}
	if _, isFile := f.obj.(*os.File); !isFile {
		return true
	}
	return os.SameFile(held, now)
}
