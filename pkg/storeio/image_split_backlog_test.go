package storeio

import (
	"os"
	"runtime"
	"slices"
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

func splitBacklogArchive(t testing.TB) (*ImageSplit, *os.File, int, *RecoveryJournal, [32]byte, RecoveryPosition, RecoveryPosition, []byte) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink of open files")
	}
	var s ImageSplit
	t.Cleanup(s.Close)

	if unsafe.Sizeof(splitWindow{}) != splitWindowBytes || maxArchiveWindows != 30720 {
		t.Fatal("unexpected boundary budget")
	}
	source, from, records := imageBatchFixture(t, 1)
	end := source.Position()
	if !s.saveWindow(source.file, 0, end, end.Generation+1) {
		t.Fatal("initial records")
	}
	h := end.Header
	h.BaseGeneration = end.Generation + 1
	h.BaseSequence = end.Sequence - 1
	for i := 1; i < maxArchiveWindows; i++ {
		if !s.saveWindow(nil, 0, h.windowStart(), h.BaseGeneration+1) {
			t.Fatal("rotation", i)
		}
		h.BaseGeneration++
	}
	_, proof, ok := source.ImagePrefix(end)
	if !ok {
		t.Fatal("source proof")
	}
	h.ImageProof = proof
	key := [32]byte{2}
	s.confirmed = h.BaseGeneration
	s.anchor.proof = h.ImageProof
	s.startup = true
	if !s.Park(key) || s.AppendSplitArchive(nil, h) != nil || !s.HasArchiveSpill() {
		t.Fatal("expected streaming archive")
	}
	f, err := os.CreateTemp(t.TempDir(), "history")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	var buf [257]byte
	if err = s.WriteArchiveSpill(f, h, buf[:]); err != nil {
		t.Fatal(err)
	}
	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != int64(archiveHeader+48*maxArchiveWindows+len(records)+32) {
		t.Fatal(st.Size())
	}
	r := &RecoveryJournal{file: source.file, header: h, nextSequence: h.BaseSequence + 1}
	return &s, f, int(st.Size()), r, key, from, end, records
}

func BenchmarkSplitBacklogArchive(b *testing.B) {
	_, f, size, r, key, _, _, _ := splitBacklogArchive(b)
	b.Run("hint", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if base, seq, ok := SplitArchiveFileBase(f, size, r.Header()); !ok || base != 1 || seq != 0 {
				b.Fatal("hint")
			}
		}
	})
	b.Run("restore", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var restored ImageSplit
			ok, current := restored.RestoreArchiveChain(f, nil, size, r, key, 1, 0)
			restored.Close()
			if !ok || !current {
				b.Fatal("restore")
			}
		}
	})
}

func TestSplitBacklogStreamedArchive(t *testing.T) {
	s, f, size, r, key, from, end, records := splitBacklogArchive(t)
	h := r.Header()
	var restored ImageSplit
	defer restored.Close()
	if ok, current := restored.RestoreArchiveChain(f, nil, size, r, key, 1, 0); !ok || !current || !slices.Equal(s.windows, restored.windows) {
		t.Fatal("failed large restart", ok, current)
	}
	if !restored.verifyRetained(from, r.Position(), from.imageProof([32]byte{}), h.BaseSequence, h.ImageProof, make([]byte, 64<<10)) {
		t.Fatal("lost proof")
	}
	var delta ImageDelta
	next, err := restored.Append(&delta, r, "items", from, from, TxnMarkerHeader{})
	if err != nil || next != end {
		t.Fatal("replay", next, end, err)
	}
	_, _, _, data, err := delta.Take()
	if err != nil || !slices.Equal(data, records) {
		t.Fatal("journal payload changed", err)
	}
	if err = f.Truncate(int64(size - 1)); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := SplitArchiveFileBase(f, size-1, h); ok {
		t.Fatal("accepted torn archive")
	}
}

func TestSplitBoundaryValidation(t *testing.T) {
	for _, args := range [][6]uint64{{1, 1, 0, 1 << 32, 2, 3}, {1, 1, 1 << 32, 1 << 32, 1, 2}, {1, 1, 0, 0, 2, 2}, {1, 1, 0, 0, 0, 1}, {1, 1, 0, 0, 1, 0}} {
		if _, ok := splitBoundary(args[0], args[1], args[2], args[3], args[4], args[5]); ok {
			t.Fatal("accepted invalid boundary", args)
		}
	}
}
