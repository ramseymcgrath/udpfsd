package fs

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/pcm720/udpfsd/internal/fs/compression"
)

// LogBackendInfo logs root dir and block device at startup.
func (s *Backend) PrintFSInfo() {
	s.Lock()
	defer s.Unlock()
	if s.fsRoot != "" {
		log.Printf("fs: mounted root filesystem %s (read-only: %t)", s.fsRoot, s.readOnly)
		if s.writable != nil && !s.readOnly {
			log.Printf("fs: read-only except below %s", strings.Join(s.writable, ", "))
		}
	}
	if s.bdHandle != nil {
		log.Printf("fs: mounted block device %s, (sectors: %d, sector size: %d, read-only: %t)", s.blockDevice, s.bdHandle.totalSectorCount, s.sectorSize, s.readOnly)
	}
	if s.enableCompression {
		formats := compression.GetSupportedFormats()
		log.Printf("fs: enabled decompression for %s\n", strings.Join(formats, ", "))
	}
}

func (s *Backend) resolvePath(clientPath string) (string, bool) {
	if s.fsRoot == "" {
		return "", false
	}

	// Normalize client path and join with fs root
	clientPath = strings.TrimLeft(clientPath, "/\\")
	// Convert backslashes to forward slashes before FromSlash
	clientPath = filepath.Clean(filepath.FromSlash(strings.ReplaceAll(clientPath, "\\", "/")))
	joined := filepath.Join(s.fsRoot, clientPath)
	resolved, err := filepath.Abs(joined)
	if err != nil {
		return "", false
	}

	// Ensure resolved path is still under fs root
	cleanFsRoot := filepath.Clean(s.fsRoot)
	// Trim trailing separator for consistent comparison (Clean adds it to roots)
	comparableRoot := strings.TrimSuffix(cleanFsRoot, string(os.PathSeparator))
	if !strings.HasPrefix(resolved, comparableRoot+string(os.PathSeparator)) && resolved != cleanFsRoot {
		return "", false
	}
	return resolved, true
}

// resolveWritable turns the WithWritablePaths names into host paths. A name
// that leaves the FS root (or is the root itself) is an error: it would
// silently make everything writable.
func (s *Backend) resolveWritable() error {
	if s.writable == nil {
		return nil
	}
	names := s.writable
	s.writable = []string{}
	root := filepath.Clean(s.fsRoot)
	for _, n := range names {
		r, ok := s.resolvePath(n)
		if !ok || r == root {
			return fmt.Errorf("writable path %q is not a directory below the FS root", n)
		}
		s.writable = append(s.writable, r)
	}
	return nil
}

// canModify reports whether the file or directory at hostPath (from
// resolvePath) may be created, written or removed.
func (s *Backend) canModify(hostPath string) bool {
	if s.readOnly {
		return false
	}
	if s.writable == nil {
		return true
	}
	for _, w := range s.writable {
		// strictly below w: the writable directory itself stays
		if strings.HasPrefix(hostPath, w+string(os.PathSeparator)) {
			return true
		}
	}
	return false
}

func (s *Backend) pathExists(p string) bool {
	if s.root == nil {
		return false
	}
	_, err := s.root.Stat(s.rel(p))
	return err == nil
}
