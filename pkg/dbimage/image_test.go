package dbimage

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
)

func TestImageCopyIsIndependent(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "in"), filepath.Join(dir, "out")
	data := []byte("immutable checkpoint")
	if err := os.WriteFile(src, data, 0600); err != nil {
		t.Fatal(err)
	}
	f := File{Path: src, Digest: sha256.Sum256(data)}
	buf := make([]byte, 16)
	for range 2 {
		if err := f.Install(dst, buf); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(dst, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := f.Install(dst, buf); err == nil {
		t.Fatal("reused damaged destination")
	}
	if got, err := Digest(src, buf); err != nil || got != f.Digest {
		t.Fatal("source changed", err)
	}
	f.Digest[0] ^= 1
	bad := filepath.Join(dir, "bad")
	if err := f.Install(bad, buf); err == nil {
		t.Fatal("accepted incorrect digest")
	}
	if _, err := os.Stat(bad); !os.IsNotExist(err) {
		t.Fatal("published incorrect copy")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() && len(entry.Name()) >= 7 && entry.Name()[:7] == ".image-" {
			t.Fatalf("leftover staging dir %s", entry.Name())
		}
	}
}

func TestPromotionGate(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, Directory)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	j := Job{Root: root, ID: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", Schemas: []string{"items"}, Completed: 3}
	for _, phase := range []string{"seeding", "prepared", "cancelled", "active", "pending", "damaged"} {
		j.Phase = phase
		if phase == "pending" {
			j.Phase = "active"
			j.Pending = "unfinished"
		}
		b, err := j.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if phase == "damaged" {
			b[len(b)-1] ^= 1
		}
		if err = os.WriteFile(filepath.Join(dir, "job"), b, 0600); err != nil {
			t.Fatal(err)
		}
		for _, sub := range []string{"node-1", "node-1/group-2"} {
			if err = CheckManifest(filepath.Join(root, sub, "serve-rf3.vibejson")); (err == nil) != (phase == "active") {
				t.Fatal(phase, sub, err)
			}
		}
	}
}
