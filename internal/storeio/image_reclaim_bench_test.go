package storeio

import (
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/spill"
)

// Separate work under the split mutex from the final filesystem release.
func BenchmarkSplitReleasePhases(b *testing.B) {
	dir := b.TempDir()
	const prefix = 2 << 20
	if runtime.GOOS == "windows" {
		b.Skip("requires unlink of open files")
	}
	var data [64 << 10]byte
	for i := range data {
		data[i] = byte(i)
	}
	s := ImageSplit{windows: make([]splitWindow, 1), through: 2}
	defer s.Close()
	var read, release time.Duration
	for b.Loop() {
		f, err := spill.OpenScratch(dir)
		if err != nil {
			b.Fatal(err)
		}
		s.scratch = f
		s.file = &s.scratch
		if _, err = s.file.WriteAt(data[:], prefix); err != nil {
			b.Fatal(err)
		}
		s.dropRaw()
		s.tail = prefix + len(data)
		s.windows[0] = splitWindow{base: 1, end: uint64(s.tail)}
		start := time.Now()
		s.mu.Lock()
		detached := s.reclaim(1<<16 | prefix/RecoveryJournalMinSectorSize)
		s.mu.Unlock()
		mid := time.Now()
		if err := detached.Close(); err != nil {
			b.Fatal(err)
		}
		read += mid.Sub(start)
		release += time.Since(mid)
		if s.file != nil || len(s.raw) != len(data) || s.raw[len(data)-1] != 255 {
			b.Fatal("suffix lost")
		}
	}
	b.ReportMetric(float64(read)/float64(b.N), "locked-ns/op")
	b.ReportMetric(float64(release)/float64(b.N), "release-ns/op")
}
