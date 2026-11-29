package fs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writableBackend(t *testing.T, dirs ...string) (*Backend, string) {
	t.Helper()
	root := t.TempDir()
	for _, d := range []string{"DVD", "VMC", "VMCX"} {
		if err := os.Mkdir(filepath.Join(root, d), 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "DVD", "game.iso"), []byte("game"), 0644); err != nil {
		t.Fatal(err)
	}
	be, err := NewBackend(WithFSRoot(root), WithWritablePaths(dirs))
	if err != nil {
		t.Fatal(err)
	}
	return be, root
}

func TestWritablePaths(t *testing.T) {
	be, root := writableBackend(t, "VMC", " nhddl ")
	denied := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, os.ErrPermission) {
			t.Fatalf("%s: got %v, want permission denied", what, err)
		}
	}
	// Reading is unaffected
	h, _, err := be.Open("DVD/game.iso", os.O_RDONLY, false)
	if err != nil {
		t.Fatalf("read open: %v", err)
	}
	be.Close(h)

	// Outside the writable directories: no write, create, truncate, remove
	_, _, err = be.Open("DVD/game.iso", os.O_RDWR, false)
	denied("open for writing", err)
	_, _, err = be.Open("DVD/game.iso", os.O_RDONLY|os.O_TRUNC, false)
	denied("truncate", err)
	_, _, err = be.Open("DVD/new.iso", os.O_RDONLY|os.O_CREATE, false)
	denied("create with a read-only mode", err)
	_, _, err = be.Open("new/dir/file", os.O_RDWR|os.O_CREATE, false)
	denied("create with new directories", err)
	denied("remove", be.Remove("DVD/game.iso"))
	denied("rmdir", be.Rmdir("DVD"))
	denied("mkdir", be.Mkdir("CFG"))
	// Not by a path that only starts like, or climbs out of, a writable one
	_, _, err = be.Open("VMCX/a.bin", os.O_RDWR|os.O_CREATE, false)
	denied("VMCX is not VMC", err)
	_, _, err = be.Open("VMC/../DVD/game.iso", os.O_RDWR, false)
	denied("../ out of VMC", err)
	_, _, err = be.Open("VMC\\..\\DVD\\game.iso", os.O_RDWR, false)
	denied("..\\ out of VMC", err)
	// The writable directory itself stays
	denied("rmdir VMC", be.Rmdir("VMC"))
	denied("remove VMC", be.Remove("VMC"))
	for _, p := range []string{"DVD/new.iso", "new", "CFG", "VMCX/a.bin"} {
		if _, err := os.Stat(filepath.Join(root, p)); err == nil {
			t.Fatalf("%s was created", p)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(root, "DVD", "game.iso")); string(b) != "game" {
		t.Fatalf("game.iso changed: %q", b)
	}

	// Inside: everything works, also in a directory made on demand
	h, _, err = be.Open("VMC/card.bin", os.O_RDWR|os.O_CREATE, false)
	if err != nil {
		t.Fatalf("create in VMC: %v", err)
	}
	if _, err := be.WriteAt(h, 0, []byte("save")); err != nil {
		t.Fatalf("write in VMC: %v", err)
	}
	be.Close(h)
	if b, _ := os.ReadFile(filepath.Join(root, "VMC", "card.bin")); string(b) != "save" {
		t.Fatalf("card.bin = %q", b)
	}
	if err := be.Mkdir("VMC/sub"); err != nil {
		t.Fatalf("mkdir in VMC: %v", err)
	}
	if err := be.Rmdir("VMC/sub"); err != nil {
		t.Fatalf("rmdir in VMC: %v", err)
	}
	h, _, err = be.Open("nhddl/last.txt", os.O_WRONLY|os.O_CREATE, false) // nhddl/ does not exist yet
	if err != nil {
		t.Fatalf("create in a writable directory that is made on demand: %v", err)
	}
	be.Close(h)
	if err := be.Remove("VMC/card.bin"); err != nil {
		t.Fatalf("remove in VMC: %v", err)
	}
}

// Without the option the whole root stays writable, and -ro wins over it.
func TestWritablePathsDefaultsAndReadOnly(t *testing.T) {
	be, _ := writableBackend(t)
	if err := be.Mkdir("CFG"); err != nil {
		t.Fatalf("no writable list: %v", err)
	}
	root := t.TempDir()
	os.Mkdir(filepath.Join(root, "VMC"), 0755)
	ro, err := NewBackend(WithFSRoot(root), WithWritablePaths([]string{"VMC"}), WithReadOnly())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ro.Open("VMC/card.bin", os.O_RDWR|os.O_CREATE, false); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("read-only server wrote to VMC: %v", err)
	}
}

// A name that would make the whole root (or something outside it) writable
// is refused at startup.
func TestWritablePathsRejected(t *testing.T) {
	root := t.TempDir()
	for _, bad := range []string{".", "..", "../x", "/", "VMC/.."} {
		if _, err := NewBackend(WithFSRoot(root), WithWritablePaths([]string{bad})); err == nil {
			t.Fatalf("writable path %q accepted", bad)
		}
	}
}
