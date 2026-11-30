package durable

import (
	"io"
	"os"
	"path/filepath"
	"testing"
)

// Given an open sidecar handle and an open scratch base, when a new sidecar
// is renamed over the name and the scratch name is unlinked, then both
// succeed and both handles keep reading their original bytes.
func TestTinBaseFilesAllowReplaceAndUnlinkWhileOpen(t *testing.T) {
	dir := t.TempDir()
	sidecar := filepath.Join(dir, "primary.tin")
	if err := os.WriteFile(sidecar, []byte("old sidecar"), 0o600); err != nil {
		t.Fatal(err)
	}
	base, err := openTinBaseFile(sidecar)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	tmp := sidecar + tinSidecarTempSuffix
	if err := os.WriteFile(tmp, []byte("new sidecar"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := replaceTinSidecar(tmp, sidecar); err != nil {
		t.Fatalf("rename over an open sidecar: %v", err)
	}
	got, err := os.ReadFile(sidecar)
	if err != nil || string(got) != "new sidecar" {
		t.Fatalf("sidecar after rename = %q, %v", got, err)
	}
	old := make([]byte, len("old sidecar"))
	if _, err := base.ReadAt(old, 0); err != nil || string(old) != "old sidecar" {
		t.Fatalf("open handle after rename = %q, %v", old, err)
	}

	scratch, err := createTinScratchFile(dir, filepath.Base(sidecar)+tinCompactInfix+"*")
	if err != nil {
		t.Fatal(err)
	}
	defer scratch.Close()
	if _, err := scratch.Write([]byte("scratch base")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(scratch.Name()); err != nil {
		t.Fatalf("unlink an open scratch base: %v", err)
	}
	buf := make([]byte, len("scratch base"))
	if _, err := io.ReadFull(io.NewSectionReader(scratch, 0, int64(len(buf))), buf); err != nil || string(buf) != "scratch base" {
		t.Fatalf("open scratch after unlink = %q, %v", buf, err)
	}
}
