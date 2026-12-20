package snapshot

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestOversizedWALRecovery(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink while open")
	}
	root, id := t.TempDir(), strings.Repeat("b", 64)
	var w walLog
	if err := w.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	if err := w.appendRecord("", 0, []byte("previous")); err != nil {
		t.Fatal(err)
	}
	prev := w.pos
	data := bytes.Repeat([]byte{0x5a}, walMax+123)
	if err := w.appendRecord("", 0, data); err != nil {
		t.Fatal(err)
	}
	n := w.pos.End - prev.End
	r := walLog{pos: prev}
	defer r.releaseSpool()
	if err := r.read(io.NewSectionReader(w.f, prev.End, n-1)); err != io.ErrUnexpectedEOF || r.spool != nil || r.pos != prev {
		t.Fatal("interrupted read", err)
	}
	if err := r.read(io.NewSectionReader(w.f, prev.End, n)); err != nil || r.spool == nil || !bytes.Equal(r.buf[walHeader:len(r.buf)-32], data) {
		t.Fatal("retry", err)
	}
	r.advance()
	r.releaseSpool()
	if r.pos != w.pos {
		t.Fatal("retry changed digest")
	}
	path := filepath.Join(root, id+".wal")
	if _, err := w.f.WriteAt([]byte{0}, prev.End+walHeader); err != nil {
		t.Fatal(err)
	}
	var bad walLog
	err := bad.open(root, id)
	if bad.f != nil {
		bad.f.Close()
	}
	if err != errWAL || bad.spool != nil {
		t.Fatal("corrupt frame", err)
	}
	if err := os.Truncate(path, w.pos.End-1); err != nil {
		t.Fatal(err)
	}
	var recovered walLog
	if err := recovered.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer recovered.f.Close()
	info, err := recovered.f.Stat()
	if err != nil || info.Size() != prev.End || recovered.pos != prev {
		t.Fatal("torn frame", err, recovered.pos)
	}
}

func BenchmarkOversizedWALReceive(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("requires unlink while open")
	}
	var w walLog
	if err := w.open(b.TempDir(), strings.Repeat("c", 64)); err != nil {
		b.Fatal(err)
	}
	defer w.f.Close()
	base := w.pos
	if err := w.appendRecord("", 0, make([]byte, 25<<20)); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(w.pos.End)
	b.ReportAllocs()
	r := walLog{pos: base}
	if err := r.read(io.NewSectionReader(w.f, 0, w.pos.End)); err != nil {
		b.Fatal(err)
	}
	r.releaseSpool()
	for b.Loop() {
		if err := r.read(io.NewSectionReader(w.f, 0, w.pos.End)); err != nil {
			b.Fatal(err)
		}
		r.releaseSpool()
	}
}
