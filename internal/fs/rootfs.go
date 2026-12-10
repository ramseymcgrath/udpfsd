package fs

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// rootFS runs the backend's file operations on names relative to the FS
// root. By default it is an *os.Root, which refuses any path, including a
// symlink, that leads outside the root; WithFollowSymlinks swaps in
// hostRoot, which follows symlinks wherever they point.
type rootFS interface {
	OpenFile(name string, flag int, perm os.FileMode) (*os.File, error)
	Stat(name string) (os.FileInfo, error)
	Mkdir(name string, perm os.FileMode) error
	MkdirAll(name string, perm os.FileMode) error
	Remove(name string) error
}

// hostRoot is the -follow-symlinks mode: names are joined to the root.
type hostRoot string

func (r hostRoot) path(name string) string { return filepath.Join(string(r), name) }

func (r hostRoot) OpenFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	return os.OpenFile(r.path(name), flag, perm)
}
func (r hostRoot) Stat(name string) (os.FileInfo, error)     { return os.Stat(r.path(name)) }
func (r hostRoot) Mkdir(name string, perm os.FileMode) error { return os.Mkdir(r.path(name), perm) }
func (r hostRoot) MkdirAll(name string, perm os.FileMode) error {
	return os.MkdirAll(r.path(name), perm)
}
func (r hostRoot) Remove(name string) error { return os.Remove(r.path(name)) }

// rel turns a host path from resolvePath into a name for s.root.
func (s *Backend) rel(hostPath string) string {
	r, err := filepath.Rel(s.fsRoot, hostPath)
	if err != nil || r == ".." || strings.HasPrefix(r, ".."+string(os.PathSeparator)) {
		// resolvePath never returns such a path; make the operation fail.
		return ".." + string(os.PathSeparator) + "invalid"
	}
	return r
}

// readDir lists a directory below the root, sorted by name like os.ReadDir.
func (s *Backend) readDir(hostPath string) ([]os.DirEntry, error) {
	d, err := s.root.OpenFile(s.rel(hostPath), os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	entries, err := d.ReadDir(-1)
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, err
}
