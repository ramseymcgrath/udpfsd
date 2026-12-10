package fs

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// symlinkRoot builds an FS root holding symlinks that lead out of it, and
// one that stays inside.
func symlinkRoot(t *testing.T, opts ...BackendOptFunc) (*Backend, string, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	root, outside := t.TempDir(), t.TempDir()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("host secret"), 0o644))
	cso, err := os.ReadFile(filepath.Join("compression", "test", "test.cso"))
	must(err)
	must(os.WriteFile(filepath.Join(outside, "game.cso"), cso, 0o644))
	for _, d := range []string{"DVD", "VMC", "real"} {
		must(os.Mkdir(filepath.Join(root, d), 0o755))
	}
	must(os.WriteFile(filepath.Join(root, "real", "ok.txt"), []byte("inside"), 0o644))
	must(os.Symlink(outside, filepath.Join(root, "VMC", "escape")))                             // dir out of the root
	must(os.Symlink(filepath.Join(outside, "secret.txt"), filepath.Join(root, "DVD", "x.txt"))) // file out of the root
	must(os.Symlink(filepath.Join(outside, "game.cso"), filepath.Join(root, "DVD", "linked.cso")))
	must(os.Symlink("../real", filepath.Join(root, "DVD", "inside"))) // stays in the root

	opts = append([]BackendOptFunc{WithFSRoot(root), WithWritablePaths([]string{"VMC"}), WithCompression()}, opts...)
	be, err := NewBackend(opts...)
	must(err)
	t.Cleanup(be.Shutdown)
	return be, root, outside
}

func TestSymlinksCantLeaveRoot(t *testing.T) {
	be, _, outside := symlinkRoot(t)

	for _, p := range []string{"DVD/x.txt", "VMC/escape/secret.txt", "DVD/linked.cso.iso"} {
		if h, _, err := be.Open(p, os.O_RDONLY, false); err == nil && h > 0 {
			t.Errorf("opened %s through a symlink out of the root", p)
		}
	}
	if h, _, err := be.Open("VMC/escape", os.O_RDONLY, true); err == nil && h > 0 {
		t.Error("listed a directory out of the root")
	}
	if h, _, err := be.Open("VMC/escape/new.bin", os.O_RDWR|os.O_CREATE, false); err == nil && h > 0 {
		t.Error("created a file through a symlink out of the root")
	}
	if err := be.Mkdir("VMC/escape/newdir"); err == nil {
		t.Error("made a directory through a symlink out of the root")
	}
	if err := be.Remove("VMC/escape/secret.txt"); err == nil {
		t.Error("removed a file through a symlink out of the root")
	}
	for _, name := range []string{"new.bin", "newdir"} {
		if _, err := os.Stat(filepath.Join(outside, name)); err == nil {
			t.Errorf("%s appeared outside the root", name)
		}
	}
	if _, err := os.Stat(filepath.Join(outside, "secret.txt")); err != nil {
		t.Error("file outside the root was removed")
	}

	// A symlink that stays inside the root still works.
	h, _, err := be.Open("DVD/inside/ok.txt", os.O_RDONLY, false)
	if err != nil || h <= 0 {
		t.Fatalf("symlink inside the root: %d %v", h, err)
	}
	be.Close(h)

	// Listing DVD skips the refused image instead of stopping.
	d, _, err := be.Open("DVD", os.O_RDONLY, true)
	if err != nil || d <= 0 {
		t.Fatal(err)
	}
	var names []string
	for {
		ok, name, _, err := be.Dread(d)
		if err != nil || !ok {
			break
		}
		names = append(names, name)
	}
	be.Close(d)
	for _, n := range names {
		if n == "linked.cso.iso" {
			t.Errorf("listing showed an image out of the root: %v", names)
		}
	}
	if len(names) < 2 {
		t.Errorf("listing stopped early: %v", names)
	}
}

func TestFollowSymlinksOptIn(t *testing.T) {
	be, _, _ := symlinkRoot(t, WithFollowSymlinks())
	for _, p := range []string{"DVD/x.txt", "VMC/escape/secret.txt", "DVD/linked.cso.iso"} {
		h, _, err := be.Open(p, os.O_RDONLY, false)
		if err != nil || h <= 0 {
			t.Errorf("%s with -follow-symlinks: %d %v", p, h, err)
			continue
		}
		be.Close(h)
	}
}
