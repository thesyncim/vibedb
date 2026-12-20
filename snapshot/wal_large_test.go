package snapshot

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLargeWALAppendRecovery(t *testing.T) {
	root, id := t.TempDir(), strings.Repeat("a", 64)
	var w walLog
	if err := w.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	if err := w.appendRecord("", 0, []byte("previous")); err != nil {
		t.Fatal(err)
	}
	prev := w.pos
	data := bytes.Repeat([]byte{0x5a}, 64<<10)
	if err := w.appendRecord("", 0, data); err != nil {
		t.Fatal(err)
	}
	if cap(w.buf) >= len(data) {
		t.Fatal("publisher retained payload scratch")
	}
	r := walLog{pos: prev}
	if err := r.read(io.NewSectionReader(w.f, prev.End, w.pos.End-prev.End)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, r.buf[walHeader:len(r.buf)-32]) {
		t.Fatal("payload mismatch")
	}
	r.advance()
	if r.pos != w.pos {
		t.Fatal("position mismatch")
	}
	if err := w.f.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, id+".wal")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, end := range []int64{prev.End + walHeader, w.pos.End - 32, w.pos.End - 1, w.pos.End} {
		if err := os.WriteFile(path, raw[:end], 0600); err != nil {
			t.Fatal(err)
		}
		var reopened walLog
		if err := reopened.open(root, id); err != nil {
			t.Fatal(err)
		}
		reopened.f.Close()
		want := prev
		if end == w.pos.End {
			want = w.pos
		}
		stat, err := os.Stat(path)
		if err != nil || stat.Size() != want.End || reopened.pos != want {
			t.Fatalf("incorrect recovery at %d: %v", end, err)
		}
	}
	raw[prev.End+walHeader] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	var corrupt walLog
	err = corrupt.open(root, id)
	if corrupt.f != nil {
		corrupt.f.Close()
	}
	if err != errWAL {
		t.Fatalf("corrupted payload: %v", err)
	}
}
