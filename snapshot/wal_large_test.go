package snapshot

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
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

func TestRestoreGroupInitializesNilBlocksDigest(t *testing.T) {
	root, id := t.TempDir(), strings.Repeat("c", 64)
	var w walLog
	if err := w.open(root, id); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	// Build a minimal group frame whose entry writes one byte at offset 1.
	const payloadLen = 1
	name := "a.vjc.rjournal"
	entry := make([]byte, 21+len(name)+payloadLen)
	entry[0] = byte(len(name))
	entry[1] = 1
	entry[17] = payloadLen
	copy(entry[21:], name)
	entry[21+len(name)] = 0x42
	if err := w.appendRecord("", 0, entry); err != nil {
		t.Fatal(err)
	}
	pos, err := ParsePosition(id)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate prior readBody(walPayload) leaving blocks != nil with digest == nil.
	r := walLog{pos: pos, blocks: &walBlocks{}}
	f, err := os.Open(filepath.Join(root, id+".wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	size, err := r.readSize(f)
	if err != nil {
		t.Fatal(err)
	}
	var gotName string
	var gotOff int64
	var gotData []byte
	var inflater storeio.ImageInflater
	err = r.restoreGroup(f, size, &inflater, func(n string, off int64, _ uint64, data []byte) error {
		gotName, gotOff, gotData = n, off, append([]byte(nil), data...)
		return nil
	})
	if err != nil || gotName != name || gotOff != 1 || !bytes.Equal(gotData, []byte{0x42}) {
		t.Fatalf("restoreGroup got (%q,%d,%x,%v)", gotName, gotOff, gotData, err)
	}
}
