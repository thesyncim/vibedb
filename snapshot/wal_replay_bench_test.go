package snapshot

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Measure physical replay and the destination syncs. The payload is
// synthetic, so no database open or logical recovery is included.
func BenchmarkLargeJournalReplay(b *testing.B) {
	root, dir := b.TempDir(), b.TempDir()
	var w walLog
	if err := w.open(root, strings.Repeat("e", 64)); err != nil {
		b.Fatal(err)
	}
	defer w.f.Close()
	m := snapshotManifest{Version: 2, Files: newManifestFiles()}
	const size = 25 << 19
	frame := make([]byte, 0, 2*size+1024)
	for _, name := range []string{"a.vjc.rjournal", "b.vjc.rjournal"} {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			b.Fatal(err)
		}
		if err = f.Truncate(1024 + size); err != nil {
			b.Fatal(err)
		}
		if err = f.Close(); err != nil {
			b.Fatal(err)
		}
		m.Files.Set(name, [32]byte{})
		frame = append(frame, byte(len(name)))
		frame = binary.LittleEndian.AppendUint64(frame, 1024)
		frame = binary.LittleEndian.AppendUint64(frame, 0)
		frame = binary.LittleEndian.AppendUint32(frame, size)
		frame = append(frame, name...)
		frame = frame[:len(frame)+size]
	}
	if err := w.appendRecord("", 0, frame); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(2 * size)
	for b.Loop() {
		if err := replayWAL(root, dir, m, w.pos, false); err != nil {
			b.Fatal(err)
		}
	}
}

func alternatingReplay(t testing.TB, tables int) (string, string, snapshotManifest, Position) {
	t.Helper()
	root, dir := t.TempDir(), t.TempDir()
	var w walLog
	if err := w.open(root, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	m := snapshotManifest{Version: 2, Files: newManifestFiles()}
	for i := range tables {
		name := string(rune('a'+i)) + ".vjc.rjournal"
		if err := os.WriteFile(filepath.Join(dir, name), make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
		m.Files.Set(name, [32]byte{})
	}
	var buf [512]byte
	for j := range 16 {
		for i := range tables {
			name := string(rune('a'+i)) + ".vjc.rjournal"
			buf[0], buf[511] = byte(i+1), byte(j+1)
			if err := w.appendRecord(name, uint64(j*512), buf[:]); err != nil {
				t.Fatal(err)
			}
		}
	}
	return root, dir, m, w.pos
}

func TestAlternatingJournalReplay(t *testing.T) {
	for _, tables := range []int{2, 9} {
		root, dir, m, pos := alternatingReplay(t, tables)
		if err := replayWAL(root, dir, m, pos, false); err != nil {
			t.Fatal(err)
		}
		for _, entry := range m.Files {
			name := entry.Name
			raw, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil || len(raw) != 8192 {
				t.Fatal(name, len(raw), err)
			}
			for j := range 16 {
				if raw[j*512] != name[0]-'a'+1 || raw[512*j+511] != byte(j+1) {
					t.Fatalf("%s wrong patch at %d", name, j)
				}
			}
		}
	}
}

func BenchmarkAlternatingJournalReplay(b *testing.B) {
	root, dir, m, pos := alternatingReplay(b, 2)
	b.ReportAllocs()
	b.SetBytes(32 * 512)
	for b.Loop() {
		if err := replayWAL(root, dir, m, pos, false); err != nil {
			b.Fatal(err)
		}
	}
}

func TestReplayRejectsSecondMarkerCreation(t *testing.T) {
	root, dir := t.TempDir(), t.TempDir()
	var w walLog
	if err := w.open(root, strings.Repeat("b", 64)); err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()
	const journal = "a.vjc.rjournal"
	if err := os.WriteFile(filepath.Join(dir, journal), []byte{0}, 0600); err != nil {
		t.Fatal(err)
	}
	m := snapshotManifest{Version: 2, Files: manifestFiles{{journal, [32]byte{}}}}
	var frame []byte
	for _, name := range []string{"txn.vtm", journal, "txn.vtm"} {
		frame = append(frame, byte(len(name)))
		frame = binary.LittleEndian.AppendUint64(frame, 0)
		var size uint64
		if name == "txn.vtm" {
			size = 4096
		}
		frame = binary.LittleEndian.AppendUint64(frame, size)
		frame = binary.LittleEndian.AppendUint32(frame, 1)
		frame = append(frame, name...)
		frame = append(frame, 1)
	}
	if err := w.appendRecord("", 0, frame); err != nil {
		t.Fatal(err)
	}
	if err := replayWAL(root, dir, m, w.pos, false); err != errWAL {
		t.Fatalf("second create returned %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, journal))
	if err != nil || len(raw) != 1 || raw[0] != 1 {
		t.Fatal("did not reach second creation", err)
	}
}
