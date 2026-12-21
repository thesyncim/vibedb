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
