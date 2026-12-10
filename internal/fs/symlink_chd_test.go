//go:build cgo && !nochd

package fs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCHDOpensThroughRoot(t *testing.T) {
	be, root, outside := symlinkRoot(t)
	chd, err := os.ReadFile(filepath.Join("compression", "test", "test_dvd.chd"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "DVD", "game.chd"), chd, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "out.chd"), chd, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "out.chd"), filepath.Join(root, "DVD", "out.chd")); err != nil {
		t.Fatal(err)
	}

	h, _, err := be.Open("DVD/game.chd.iso", os.O_RDONLY, false)
	if err != nil || h <= 0 {
		t.Fatalf("CHD inside the root: h=%d err=%v", h, err)
	}
	buf := make([]byte, 2048)
	if n, _, err := be.Read(h, 2048, buf); err != nil || n != 2048 {
		t.Fatalf("read: %d %v", n, err)
	}
	be.Close(h)

	if h, _, err := be.Open("DVD/out.chd.iso", os.O_RDONLY, false); err == nil && h > 0 {
		t.Error("opened a CHD through a symlink out of the root")
	}
}
