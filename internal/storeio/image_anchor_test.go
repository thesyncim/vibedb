package storeio

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

func TestImageProofRecycle(t *testing.T) {
	for _, mode := range []string{"checkpoint", "split", "unpublished"} {
		t.Run(mode, func(t *testing.T) {
			r, path := createTestJournal(t, 64<<10)
			write := func() {
				if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: []byte("v")}}); err != nil {
					t.Fatal(err)
				}
				if err := r.Sync(false); err != nil {
					t.Fatal(err)
				}
			}
			write()
			p := r.Position()
			raw := make([]byte, p.Offset)
			if _, err := r.file.ReadAt(raw, recoveryJournalRegionStart); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(raw)
			var s ImageSplit
			defer s.Close()
			s.Acknowledge(p)
			s.Anchor(p, sum)
			if mode == "unpublished" {
				write()
			}
			end := r.LiveEndGeneration()
			if mode == "checkpoint" {
				s.CaptureCheckpoint(r, end)
			} else {
				s.Capture(r, end)
				end++
			}
			if err := r.Recycle(end, false); err != nil {
				t.Fatal(err)
			}
			s.Confirm(r, end)
			base := r.Position()
			write()
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			r = reopenTestJournal(t, path)
			defer r.Close()
			h := r.Position().Header
			got, ok := p.AfterRecycle(h, sum)
			if mode == "unpublished" {
				if ok || p.PendingRotation(h, sum) == nil {
					t.Fatal("missing suffix must require a WAL proof")
				}
				var recovered ImageSplit
				defer recovered.Close()
				var buf [RecoveryJournalHeaderSize]byte
				wrong := sum
				wrong[0] ^= 1
				if recovered.RecoverRotation(r, p, p.PendingRotation(h, wrong), buf[:]) {
					t.Fatal("wrong proof accepted")
				}
				if !recovered.RecoverRotation(r, p, p.PendingRotation(h, sum), buf[:]) {
					t.Fatal("lost intact unread suffix")
				}
				clear(buf[:]) // Retention must own its bytes after verification.
				var delta ImageDelta
				next, err := recovered.Append(&delta, r, "items", p, p, TxnMarkerHeader{})
				if err != nil || next.Sequence != r.Position().Sequence || next.Generation != p.Generation+2 {
					t.Fatal(next, err)
				}
				recovered.Acknowledge(r.Position())
				if len(recovered.raw) != 0 || recovered.file != nil {
					t.Fatal("retained acknowledged bytes")
				}
				write()
				var overwritten ImageSplit
				defer overwritten.Close()
				if overwritten.RecoverRotation(r, p, p.PendingRotation(h, sum), buf[:]) {
					t.Fatal("overwritten suffix accepted")
				}
				return
			}
			if !ok || got != base {
				t.Fatal("lost proof", got, base)
			}
			sum[0] ^= 1
			if _, ok = p.AfterRecycle(h, sum); ok {
				t.Fatal("different history accepted")
			}
			if err := r.Recycle(r.LiveEndGeneration(), false); err != nil {
				t.Fatal(err)
			}
			if r.Position().Header.ImageProof != ([32]byte{}) {
				t.Fatal("stale proof retained")
			}
		})
	}
}

func TestImageProofHeaderValidation(t *testing.T) {
	h := testJournalHeader(t, 64<<10)
	h.RecycleCount = 2
	h.ImageProof[0] = 1
	var raw [RecoveryJournalHeaderSize]byte
	for _, mode := range []string{"missing-flag", "empty-proof", "reserved"} {
		if _, err := EncodeRecoveryJournalHeader(raw[:], h); err != nil {
			t.Fatal(err)
		}
		switch mode {
		case "missing-flag":
			raw[88] &^= byte(recoveryJournalFlagImageProof)
		case "empty-proof":
			raw[108] = 0
		case "reserved":
			raw[140] = 1
		}
		sum := PageChecksum(raw[:504])
		binary.LittleEndian.PutUint32(raw[504:], sum)
		binary.LittleEndian.PutUint32(raw[508:], ^sum)
		if _, err := DecodeRecoveryJournalHeader(raw[:]); err == nil {
			t.Fatal(mode)
		}
	}
}

func TestImageProofRejectsDifferentHistory(t *testing.T) {
	r, p, data := imageBatchFixture(t, 1)
	var s ImageSplit
	defer s.Close()
	s.Acknowledge(p)
	s.Anchor(p, [32]byte{})
	end := r.LiveEndGeneration()
	s.Capture(r, end)
	if err := r.Recycle(end+1, false); err != nil {
		t.Fatal(err)
	}
	s.Confirm(r, end+1)
	base := r.Position()
	state := p.PendingRotation(base.Header, [32]byte{})
	if state == nil {
		t.Fatal("missing rotation")
	}
	// Generate valid checksums for a different payload at the same sequence.
	other := append([]byte(nil), data...)
	other[RecoveryJournalRecordPrefixSize+RecoveryBatchEntryHeaderSize] ^= 1
	rewriteBatchGeneration(other, p.Generation+1)
	var g ImageGroup
	if _, err := g.Journal(p, p.Generation, other, nil); err != nil {
		t.Fatal("invalid fixture", err)
	}
	if _, err := g.Journal(p, p.Generation, other, state); err != ErrJournalGap {
		t.Fatal("accepted different history", err)
	}
	if _, err := g.Journal(p, p.Generation, data, state); err != nil {
		t.Fatal("failed retry", err)
	}
	got, tail, ok := state.Advance(data)
	if !ok || got != base || len(tail) != 0 {
		t.Fatal(got, base, len(tail))
	}
}

func BenchmarkImageProofExtension(b *testing.B) {
	r, p, data := imageBatchFixture(b, 256)
	end := r.Position()
	var s ImageSplit
	s.Anchor(p, [32]byte{})
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		a := s.anchor
		if !a.extend(r, end) {
			b.Fatal("gap")
		}
	}
}

func TestImageProofObservedCommit(t *testing.T) {
	r, p, _ := imageBatchFixture(t, 64)
	var s ImageSplit
	s.Anchor(p, [32]byte{})
	want := s.anchor
	if !want.extend(r, r.Position()) {
		t.Fatal("failed to scan fixture")
	}
	var scratch ImageDelta
	for p != r.Position() {
		next, raw, err := r.ReadCommit("items", p, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		s.ObserveCommit(p, next, raw)
		s.ObserveCommit(p, next, raw)
		p = next
	}
	if s.anchor != want {
		t.Fatal("retry changed proof")
	}
}

func BenchmarkImageProofObservedCommit(b *testing.B) {
	r, p, _ := imageBatchFixture(b, 1)
	var scratch ImageDelta
	next, raw, err := r.ReadCommit("items", p, &scratch)
	if err != nil {
		b.Fatal(err)
	}
	var s ImageSplit
	s.Anchor(p, [32]byte{})
	start := s.anchor
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for b.Loop() {
		s.anchor = start
		s.ObserveCommit(p, next, raw)
		if s.anchor.position != next {
			b.Fatal("did not consume commit")
		}
	}
}

func BenchmarkImageProofOrigin(b *testing.B) {
	_, p, _ := imageBatchFixture(b, 1)
	b.ReportAllocs()
	for b.Loop() {
		if p.Origin([32]byte{}).proof == ([32]byte{}) {
			b.Fatal("no proof")
		}
	}
}

func TestImageParkedHistory(t *testing.T) {
	s, r, p := splitSpillFixtureProof(t, true)
	if s.file == nil {
		t.Fatal("expected spill")
	}
	key := [32]byte{1}
	if !s.Park(key) || s.Claim([32]byte{2}, key) || !s.Claim(key, [32]byte{}) || s.Claim(key, [32]byte{}) {
		t.Fatal("checkpoint ownership")
	}
	end := r.Position()
	rotation := p.PendingRotation(end.Header, [32]byte{})
	var buf [64 << 10]byte
	if !s.RecoverRotation(r, p, rotation, buf[:]) {
		t.Fatal("lost spill")
	}
	if _, err := s.file.WriteAt([]byte("bad"), 0); err != nil {
		t.Fatal(err)
	}
	if s.RecoverRotation(r, p, rotation, buf[:]) {
		t.Fatal("accepted corrupt spill")
	}
	s.Close()
	if s.file != nil || s.Park(key) || s.Claim(key, [32]byte{}) {
		t.Fatal("closed retention still usable")
	}
}

func BenchmarkImageParkedHistory(b *testing.B) {
	s, r, p := splitSpillFixtureProof(b, true)
	end := r.Position()
	rotation := p.PendingRotation(end.Header, [32]byte{})
	var buf [64 << 10]byte
	b.SetBytes(int64(s.tail - s.head))
	b.ReportAllocs()
	for b.Loop() {
		if !s.RecoverRotation(r, p, rotation, buf[:]) {
			b.Fatal("lost spill")
		}
	}
}

func rotationFixture(b testing.TB) (*RecoveryJournal, RecoveryPosition, *ImageRotation) {
	r, p, _ := imageBatchFixture(b, 1)
	var s ImageSplit
	s.Acknowledge(p)
	s.Anchor(p, [32]byte{})
	gen := r.LiveEndGeneration()
	s.Capture(r, gen)
	if err := r.Recycle(gen+1, false); err != nil {
		b.Fatal(err)
	}
	s.Confirm(r, gen+1)
	s.Close()
	return r, p, p.PendingRotation(r.Header(), [32]byte{})
}

func TestImageStartupSplitProof(t *testing.T) {
	r, p, rotation := rotationFixture(t)
	var s ImageSplit
	defer s.Close()
	if s.PreserveFold(r, p.Header.BaseGeneration+1, p.Header.BaseSequence, 0) || !s.PreserveFold(r, p.Header.BaseGeneration, p.Header.BaseSequence, 0) {
		t.Fatal("incorrect split hint match")
	}
	var buf [64 << 10]byte
	s.raw[0] ^= 1
	if s.RecoverRotation(r, p, rotation, buf[:]) {
		t.Fatal("accepted corrupt startup history")
	}
	s.raw[0] ^= 1
	if !s.RecoverRotation(r, p, rotation, buf[:]) {
		t.Fatal("rejected intact history")
	}
}

func BenchmarkImageStartupSplit(b *testing.B) {
	r, p, rotation := rotationFixture(b)
	var buf [64 << 10]byte
	b.ReportAllocs()
	for b.Loop() {
		var s ImageSplit
		if !s.PreserveFold(r, p.Header.BaseGeneration, p.Header.BaseSequence, 0) || !s.RecoverRotation(r, p, rotation, buf[:]) {
			b.Fatal("lost startup split")
		}
		s.Close()
	}
}

func BenchmarkImageRotationRecovery(b *testing.B) {
	r, p, rotation := rotationFixture(b)
	var buf [64 << 10]byte
	b.ReportAllocs()
	for b.Loop() {
		var recovered ImageSplit
		if !recovered.RecoverRotation(r, p, rotation, buf[:]) {
			b.Fatal("lost rotation")
		}
		recovered.Close()
	}
}

func TestImageRotationReclaimsOnClose(t *testing.T) {
	r, _ := createTestAdaptiveJournal(t, 0, 2<<20)
	defer r.Close()
	p := r.Position()
	entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: testIncompressibleBytes(3900, 3)}}
	for i := 0; i < 20; i++ {
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	var s ImageSplit
	defer s.Close()
	s.Acknowledge(p)
	s.Anchor(p, [32]byte{})
	gen := r.LiveEndGeneration()
	used := r.Cursor()
	if used <= p.Header.Capacity {
		t.Fatal("fixture did not grow")
	}
	s.Capture(r, gen)
	if err := r.Recycle(gen+1, false); err != nil {
		t.Fatal(err)
	}
	s.Confirm(r, gen+1)
	if r.Capacity() < used {
		t.Fatal("truncated pending records")
	}
	var recovered ImageSplit
	defer recovered.Close()
	var buf [64 << 10]byte
	if !recovered.RecoverRotation(r, p, p.PendingRotation(r.Header(), [32]byte{}), buf[:]) || uint64(len(recovered.raw)) != used {
		t.Fatal("failed to restore a suffix larger than the read window")
	}
	if err := r.RecycleForClose(gen+1, false); err != nil {
		t.Fatal(err)
	}
	info, err := r.file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != recoveryJournalRegionStart+4096 {
		t.Fatal("unexpected closed size", info.Size())
	}
}
