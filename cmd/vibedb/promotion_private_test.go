//go:build !norepl && (linux || darwin)

package main

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestVoterPrivateCreation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "identity")
	data := bytes.Repeat([]byte("private"), 1024)
	if err := writeDevExclusive(path, data); err != nil {
		t.Fatal(err)
	}
	st, err := os.Lstat(path)
	if err != nil || !privateVoterFile(st) {
		t.Fatalf("invalid mode or ownership: %v %v", st, err)
	}
	if err := writeDevExclusive(path, nil); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second create: %v", err)
	}
	link := filepath.Join(dir, "alias")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if err := writeDevExclusive(link, nil); err == nil {
		t.Fatal("followed link")
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, data) {
		t.Fatal("original changed", err)
	}
}

func BenchmarkVoterPrivateCreation(b *testing.B) {
	path := filepath.Join(b.TempDir(), "identity")
	data := bytes.Repeat([]byte("private"), 1024)
	b.ReportAllocs()
	for b.Loop() {
		if err := writeDevExclusive(path, data); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if err := os.Remove(path); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
}

type voterRenameSink struct {
	bytes.Buffer
	beforeWrite func([]byte)
}

func (s *voterRenameSink) Write(p []byte) (int, error) {
	s.beforeWrite(p)
	return s.Buffer.Write(p)
}

func TestVoterSeedPinsEachDirectory(t *testing.T) {
	src, c := voterFixture(t)
	group := filepath.Join(src, "node-2/group-1")
	replacement := t.TempDir()
	if err := os.WriteFile(filepath.Join(replacement, "member.vdb"), []byte("foreign"), 0600); err != nil {
		t.Fatal(err)
	}
	var sink voterRenameSink
	moved := false
	sink.beforeWrite = func(p []byte) {
		if moved || len(p) != 512 || !bytes.HasPrefix(p, []byte("node-2/group-1\x00")) {
			return
		}
		if err := os.Rename(group, filepath.Join(src, "original")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(replacement, group); err != nil {
			t.Fatal(err)
		}
		moved = true
	}
	if err := writeVoterFiles(&sink, src, c, 1); err != nil {
		t.Fatal(err)
	}
	if !moved {
		t.Fatal("did not replace directory")
	}
	dest := t.TempDir()
	if err := readVoterFiles(&sink, dest, 2); err != nil {
		t.Fatal(err)
	}
	const member = "node-2/group-1/member.vdb"
	if data, err := os.ReadFile(filepath.Join(dest, member)); err != nil || string(data) != member {
		t.Fatal("seed followed a renamed directory", err)
	}
	if err := writeVoterFiles(&sink, src, c, 1); err == nil {
		t.Fatal("followed pre-existing directory link")
	}
}

func TestVoterSeedWideDirectory(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "node-2")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const count = 125
	for i := count - 1; i >= 0; i-- {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("part-%03d", i)), []byte{byte(i)}, 0600); err != nil {
			t.Fatal(err)
		}
	}
	var out bytes.Buffer
	w := voterSeedWriter{out: &out}
	if err := w.writeTree(root, dir, 2, make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(&out)
	for i := 0; i < count; i++ {
		h, err := tr.Next()
		if err != nil {
			t.Fatalf("entry %d: %v", i, err)
		}
		data, err := io.ReadAll(tr)
		if err != nil || h.Name != fmt.Sprintf("node-2/part-%03d", i) || !bytes.Equal(data, []byte{byte(i)}) {
			t.Fatalf("entry %d: %s %x %v", i, h.Name, data, err)
		}
	}
	if _, err := tr.Next(); err != io.EOF {
		t.Fatalf("expected archive end, got %v", err)
	}
}
