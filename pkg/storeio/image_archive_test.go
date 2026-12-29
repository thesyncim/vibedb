package storeio

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

func parkedSplitFixture(t testing.TB) (*ImageSplit, *RecoveryJournal, RecoveryPosition, *ImageRotation, [32]byte) {
	t.Helper()
	r, p, rotation := rotationFixture(t)
	s := new(ImageSplit)
	t.Cleanup(s.Close)
	key := [32]byte{42}
	if !s.PreserveFold(r, p.Header.BaseGeneration, p.Header.BaseSequence, 0) || !s.Park(key) {
		t.Fatal("failed to park split")
	}
	return s, r, p, rotation, key
}

func TestImageSplitArchive(t *testing.T) {
	s, r, p, rotation, key := parkedSplitFixture(t)
	h := r.Header()
	raw := s.AppendSplitArchive(nil, h)
	if len(raw) == 0 {
		t.Fatal("empty archive")
	}
	load := func(b []byte, h RecoveryJournalHeader, k [32]byte) bool {
		var a ImageSplit
		return a.RestoreSplitArchive(b, h, k, p.Header.BaseGeneration, p.Header.BaseSequence)
	}
	wrong := h
	wrong.BaseGeneration++
	if load(raw, wrong, key) || load(raw, h, [32]byte{1}) || load(raw[:len(raw)-1], h, key) {
		t.Fatal("accepted stale or incomplete archive")
	}
	for _, off := range []int{4, archiveHeader + 24, archiveHeader + 48 + RecoveryJournalRecordPrefixSize} {
		b := append([]byte(nil), raw...)
		if off == 4 {
			binary.LittleEndian.PutUint32(b[off:], ^uint32(0))
		} else {
			b[off] ^= 1
		}
		if load(b, h, key) {
			t.Fatal("bad checksum accepted")
		}
		sum := sha256.Sum256(b[:len(b)-32])
		copy(b[len(b)-32:], sum[:])
		var a ImageSplit
		var buf [64 << 10]byte
		if a.RestoreSplitArchive(b, h, key, p.Header.BaseGeneration, p.Header.BaseSequence) && a.RecoverRotation(r, p, rotation, buf[:]) {
			t.Fatal("accepted tampered history", off)
		}
		a.Close()
	}
	var a ImageSplit
	defer a.Close()
	var buf [64 << 10]byte
	if !a.RestoreSplitArchive(raw, h, key, p.Header.BaseGeneration, p.Header.BaseSequence) || a.TakeArchive(h.BaseGeneration) || !a.RecoverRotation(r, p, rotation, buf[:]) || a.TakeArchive(h.BaseGeneration-1) || !a.TakeArchive(h.BaseGeneration) {
		t.Fatal("wrong recovery or cleanup boundary")
	}
}

func BenchmarkImageSplitArchive(b *testing.B) {
	s, r, p, rotation, key := parkedSplitFixture(b)
	h := r.Header()
	raw := s.AppendSplitArchive(nil, h)
	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if len(s.AppendSplitArchive(raw[:0], h)) != len(raw) {
				b.Fatal("size changed")
			}
		}
	})
	b.Run("restore", func(b *testing.B) {
		var buf [64 << 10]byte
		b.ReportAllocs()
		for b.Loop() {
			var a ImageSplit
			if !a.RestoreSplitArchive(raw, h, key, p.Header.BaseGeneration, p.Header.BaseSequence) || !a.RecoverRotation(r, p, rotation, buf[:]) {
				b.Fatal("lost split")
			}
			// The benchmark retains ownership of raw for the next iteration.
			a.raw = nil
			a.Close()
		}
	})
}

// Stop after the new journal header is durable, before Confirm can
// replace the archive. The old record area is still intact.
func interruptedArchive(t testing.TB, split bool) (*RecoveryJournal, RecoveryPosition, []byte, [32]byte) {
	t.Helper()
	s, r, p, _, key := parkedSplitFixture(t)
	raw := s.AppendSplitArchive(nil, r.Header())
	for i := 0; i < 3; i++ {
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("late"), Value: []byte("record")}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	gen := r.LiveEndGeneration()
	if split {
		s.Capture(r, gen)
		gen++
	} else {
		s.CaptureCheckpoint(r, gen)
	}
	if err := r.Recycle(gen, false); err != nil {
		t.Fatal(err)
	}
	return r, p, raw, key
}

func TestImageInterruptedSplitArchive(t *testing.T) {
	for _, mode := range []string{"split", "checkpoint", "damaged", "overwritten"} {
		t.Run(mode, func(t *testing.T) {
			r, p, raw, key := interruptedArchive(t, mode != "checkpoint")
			path := r.file.Name()
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			j := reopenTestJournal(t, path)
			defer j.Close()
			if mode == "damaged" {
				if _, err := j.file.WriteAt([]byte{0}, recoveryJournalRegionStart); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "overwritten" {
				if _, err := j.AppendBatch(j.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("new"), Value: []byte("value")}}); err != nil {
					t.Fatal(err)
				}
				if err := j.Sync(false); err != nil {
					t.Fatal(err)
				}
			}
			var s ImageSplit
			defer s.Close()
			ok, _ := s.RestoreArchiveChain(nil, raw, len(raw), j, key, p.Header.BaseGeneration, p.Header.BaseSequence)
			if mode == "damaged" || mode == "overwritten" {
				if ok {
					t.Fatal("accepted invalid window")
				}
				return
			}
			if !ok || len(s.windows) != 2 || !s.Park(key) {
				t.Fatal("missing history")
			}
			updated := s.AppendSplitArchive(nil, j.Header())
			var next ImageSplit
			defer next.Close()
			var buf [64 << 10]byte
			if !next.RestoreSplitArchive(updated, j.Header(), key, p.Header.BaseGeneration, p.Header.BaseSequence) || !next.RecoverRotation(j, p, p.PendingRotation(j.Header(), [32]byte{}), buf[:]) {
				t.Fatal("lost proof after archive repair")
			}
			var d ImageDelta
			got, err := next.Append(&d, j, "items", p, p, TxnMarkerHeader{})
			if err != nil || got.Sequence != j.Position().Sequence || got.Generation != p.Generation+6 {
				t.Fatal(got, err)
			}
		})
	}
}

func BenchmarkImageInterruptedSplitArchive(b *testing.B) {
	r, p, raw, key := interruptedArchive(b, true)
	b.ReportAllocs()
	for b.Loop() {
		var s ImageSplit
		if ok, _ := s.RestoreArchiveChain(nil, append([]byte(nil), raw...), len(raw), r, key, p.Header.BaseGeneration, p.Header.BaseSequence); !ok {
			b.Fatal("repair failed")
		}
		s.Close()
	}
}

// A third descriptor forces the tentative list out of the two-slot lease.
// A torn frame must preserve both verified boundaries across that growth.
func TestImageArchiveTentativeGrowth(t *testing.T) {
	var s ImageSplit
	s.parked = [32]byte{1}
	h := RecoveryJournalHeader{SectorSize: 512, BaseGeneration: 1, ImageProof: [32]byte{2}}
	var raw []byte
	var previous RecoveryJournalHeader
	for i := 1; i <= 3; i++ {
		previous = h
		w := splitWindow{base: h.BaseGeneration, generation: h.BaseGeneration, sequence: 1}
		h.BaseGeneration++
		frame := s.archivePrefix(nil, h, []splitWindow{w})
		sum := sha256.Sum256(frame)
		raw = append(raw, frame...)
		raw = append(raw, sum[:]...)
	}
	for _, cut := range []int{0, 1, sha256.Size, sha256.Size + 1} {
		var restored ImageSplit
		header, count := h, 3
		if cut > 0 {
			header, count = previous, 2
		}
		r := &RecoveryJournal{header: header}
		data := raw[:len(raw)-cut]
		ok, current := restored.RestoreArchiveChain(nil, data, len(data), r, s.parked, 1, 0)
		if !ok || current != (cut == 0) || len(restored.windows) != count {
			t.Fatalf("cut %d ok %v current %v windows %d", cut, ok, current, len(restored.windows))
		}
		for i, w := range restored.windows {
			if w.base != uint64(i+1) {
				t.Fatalf("cut %d window %d: %+v", cut, i, w)
			}
		}
		restored.Close()
	}
}
