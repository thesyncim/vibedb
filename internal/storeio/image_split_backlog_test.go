package storeio

import (
	"testing"
	"unsafe"
)

// Exercise empty structural rotations so the only growth is metadata.
func splitBacklog(t testing.TB, s *ImageSplit, n int) RecoveryPosition {
	t.Helper()
	var p RecoveryPosition
	p.Sequence = 1
	for i := 1; i <= n; i++ {
		p.Header.BaseGeneration = uint64(i)
		p.Generation = uint64(i)
		if !s.saveWindow(nil, 0, p, p.Generation+1) {
			t.Fatalf("window %d", i)
		}
	}
	p.Header.BaseGeneration++
	p.Generation++
	return p
}

func BenchmarkSplitBacklogCatchup(b *testing.B) {
	var s ImageSplit
	defer s.Close()
	p := splitBacklog(b, &s, maxArchiveWindows)
	// Include returning the short lease and resetting the fixture. The
	// large backing array is read-only and can be reused across samples.
	history := s.windows
	retained := 0
	b.ReportAllocs()
	for b.Loop() {
		s.Acknowledge(p)
		retained = cap(s.windows)
		s.dropWindows()
		s.windows = history
		s.reclaimable.Store(true)
	}
	b.ReportMetric(float64(retained)*float64(unsafe.Sizeof(splitWindow{})), "retained-B/table")
}

func TestSplitBacklogCatchup(t *testing.T) {
	var s ImageSplit
	defer s.Close()
	p := splitBacklog(t, &s, maxArchiveWindows)
	last := s.windows[len(s.windows)-1]
	s.pending = true
	s.Acknowledge(p)
	if len(s.windows) == 0 || s.windows[len(s.windows)-1] != last {
		t.Fatal("lost pending boundary")
	}
	if cap(s.windows) > len(firstWindows{}) {
		t.Fatal("retained exhausted metadata", cap(s.windows))
	}
}

func TestSplitBacklogPartialAck(t *testing.T) {
	var s ImageSplit
	defer s.Close()
	p := splitBacklog(t, &s, maxArchiveWindows)
	p.Header.BaseGeneration -= 2
	s.trim(p.Header.BaseGeneration, 0)
	if len(s.windows) != 2 || s.windows[0].base != p.Header.BaseGeneration || s.windows[1].base != p.Header.BaseGeneration+1 || cap(s.windows) > len(firstWindows{}) {
		t.Fatal("live suffix", len(s.windows), cap(s.windows))
	}
}

func TestSplitBacklogNextBurst(t *testing.T) {
	var s ImageSplit
	defer s.Close()
	p := splitBacklog(t, &s, maxArchiveWindows)
	s.Acknowledge(p)
	// The next 128 KiB used to exceed the 64 KiB left after the backlog.
	// Deny scratch creation to verify that replay can stay incremental.
	t.Setenv("TMPDIR", t.TempDir()+"/missing")
	data := make([]byte, 128<<10)
	data[len(data)-1] = 7
	p.Offset = uint64(len(data))
	if !s.saveScannedWindow(nil, 0, p, p.Generation+1, data) || s.file != nil || len(s.raw) != len(data) || s.raw[len(data)-1] != 7 {
		t.Fatal("next burst could not use reclaimed memory")
	}
}

func TestSplitBacklogPinnedRelease(t *testing.T) {
	s, r, p := splitPackFixture(t, true)
	history := make([]splitWindow, len(s.windows), maxArchiveWindows)
	copy(history, s.windows)
	s.dropWindows()
	s.windows = history
	var pin SplitPin
	if !s.Pin(r, p, &pin) {
		t.Fatal("pin failed")
	}
	defer pin.Release()
	s.Acknowledge(r.Position())
	if cap(s.windows) != cap(history) || s.file == nil {
		t.Fatal("released pinned history")
	}
	dst := p
	dst.Header.Capacity = 4 << 20
	out := SplitOutput{Write: func([]byte) error { return nil }}
	if _, err := pin.Stream("items", p, dst, &out); err != nil {
		t.Fatal(err)
	}
	pin.Release()
	if cap(s.windows) > len(firstWindows{}) || s.file != nil {
		t.Fatal("retained history after release")
	}
}
