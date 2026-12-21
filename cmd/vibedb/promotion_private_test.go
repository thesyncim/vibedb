//go:build linux || darwin

package main

import (
	"bytes"
	"errors"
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
