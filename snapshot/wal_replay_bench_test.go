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
	m := snapshotManifest{Version: 2, Files: make(map[string][32]byte)}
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
		m.Files[name] = [32]byte{}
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
