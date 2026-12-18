package query

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPortalExplicitDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "spill")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var f portalFile
	defer f.close()
	if err := f.openIn(dir); err != nil {
		t.Fatal(err)
	}
	if err := f.write([]byte("private")); err != nil {
		t.Fatal(err)
	}
	if err := f.flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	var g portalFile
	defer g.close()
	if err := g.openIn(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected a fresh lookup of the explicit directory, got %v", err)
	}
}
