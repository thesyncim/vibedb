package storeio

import (
	"bytes"
	"crypto/sha256"
	"os"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/internal/imageblock"
)

func foldedJournal(t testing.TB) (*RecoveryJournal, RecoveryPosition, []byte) {
	t.Helper()
	r, p, data := imageBatchFixture(t, 1)
	next, err := p.NextCommit(data[:512], p.Header)
	if err != nil {
		t.Fatal(err)
	}
	return reopenFold(t, r), next, data[512:]
}

func reopenFold(t testing.TB, r *RecoveryJournal) *RecoveryJournal {
	t.Helper()
	path := r.file.Name()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	r, err = OpenRecoveryJournal(f)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	r.BindReplayFold()
	if err = r.Recycle(r.LiveEndGeneration(), false); err != nil {
		t.Fatal(err)
	}
	return r
}

func spilledFold(t testing.TB) (*RecoveryJournal, RecoveryPosition, []byte) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink of open files")
	}
	r, _, _ := imageBatchFixture(t, 1)
	if err := r.GrowCapacity(2<<20, false); err != nil {
		t.Fatal(err)
	}
	p := r.Position()
	value := testIncompressibleBytes(48<<10, 4)
	entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("key"), Value: value}}
	for i := range 24 {
		value[0] = byte(i)
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	raw := make([]byte, r.Position().Offset-p.Offset)
	if _, err := r.file.ReadAt(raw, int64(p.FileOffset())); err != nil {
		t.Fatal(err)
	}
	return reopenFold(t, r), p, raw
}

func TestImageRecoverFoldSpill(t *testing.T) {
	r, p, expected := spilledFold(t)
	var s ImageSplit
	defer s.Close()
	var buf [RecoveryJournalHeaderSize]byte
	if !s.RecoverFold(r, p, [32]byte{}, buf[:]) || s.file == nil || cap(s.raw) != 0 {
		t.Fatal("missing spill")
	}
	s.Acknowledge(p)
	var d ImageDelta
	next, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{})
	if err != nil || next.Sequence != r.Position().Sequence {
		t.Fatal(next, err)
	}
	_, off, _, raw, err := d.Take()
	if err != nil || off != p.FileOffset() || len(d) != 0 || !bytes.Equal(raw, expected) {
		t.Fatal("incorrect spill contents", err)
	}
	s.Acknowledge(r.Position())
	if s.file != nil || s.tail != 0 {
		t.Fatal("spill survived acknowledgement")
	}
}

func BenchmarkImageRecoverFoldSpill(b *testing.B) {
	r, p, expected := spilledFold(b)
	var buf [RecoveryJournalHeaderSize]byte
	b.SetBytes(int64(len(expected)))
	b.ReportAllocs()
	for b.Loop() {
		var s ImageSplit
		if !s.RecoverFold(r, p, [32]byte{}, buf[:]) || s.file == nil {
			b.Fatal("missing spill")
		}
		s.Close()
	}
}

func TestImageRecoverFold(t *testing.T) {
	for _, name := range []string{"intact", "truncated", "corrupt", "different", "new-write", "other-store", "wrong-generation", "another-recycle"} {
		t.Run(name, func(t *testing.T) {
			r, p, data := foldedJournal(t)
			var s ImageSplit
			defer s.Close()
			switch name {
			case "truncated":
				if err := r.file.Truncate(int64(p.FileOffset()) + 512); err != nil {
					t.Fatal(err)
				}
			case "corrupt", "different":
				data[RecoveryJournalRecordPrefixSize+RecoveryBatchEntryHeaderSize] ^= 1
				if name == "different" {
					rewriteBatchGeneration(data, p.Generation+1)
					if _, err := p.NextCommit(data[:512], p.Header); err != nil {
						t.Fatal("invalid substitute", err)
					}
				}
				if _, err := r.file.WriteAt(data, int64(p.FileOffset())); err != nil {
					t.Fatal(err)
				}
			case "new-write":
				if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("x"), Value: []byte("new")}}); err != nil {
					t.Fatal(err)
				}
			case "other-store":
				p.Header.StoreID[0] ^= 1
			case "wrong-generation":
				p.Generation++
			case "another-recycle":
				if err := r.Recycle(r.LiveEndGeneration()+1, false); err != nil {
					t.Fatal(err)
				}
			}
			var buf [RecoveryJournalHeaderSize]byte
			if ok := s.RecoverFold(r, p, [32]byte{}, buf[:]); ok != (name == "intact") {
				t.Fatal("recovered", ok)
			}
			if name != "intact" {
				return
			}
			s.Acknowledge(p)
			var d ImageDelta
			next, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{})
			if err != nil || next.Sequence != r.Position().Sequence {
				t.Fatal(next, err)
			}
			_, off, _, raw, err := d.Take()
			if err != nil || off != p.FileOffset() || len(d) != 0 || !bytes.Equal(raw, data) {
				t.Fatal("incorrect folded suffix", err)
			}
		})
	}
}

func BenchmarkImageRecoverFold(b *testing.B) {
	r, p, _ := foldedJournal(b)
	var buf [RecoveryJournalHeaderSize]byte
	b.Run("cold", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var s ImageSplit
			if !s.RecoverFold(r, p, [32]byte{}, buf[:]) {
				b.Fatal("missing suffix")
			}
			s.Close()
		}
	})
	b.Run("reuse", func(b *testing.B) {
		var s ImageSplit
		defer s.Close()
		if !s.RecoverFold(r, p, [32]byte{}, buf[:]) {
			b.Fatal("missing suffix")
		}
		benchalloc.Run(b, true, func() {
			s.raw = s.raw[:0]
			s.windows = s.windows[:0]
			if !s.RecoverFold(r, p, [32]byte{}, buf[:]) {
				b.Fatal("missing suffix")
			}
		})
	})
}

func BenchmarkImageOpeningScan(b *testing.B) {
	r, _, data := imageBatchFixture(b, 256)
	b.SetBytes(int64(len(data)))
	benchalloc.Run(b, true, func() {
		if err := r.scanTail(); err != nil {
			b.Fatal(err)
		}
	})
}

// A stale owner can close twice after the next tracker has acquired the
// buffers. Neither that close nor another active publisher may clear them.
func TestImageRecoverFoldOwnership(t *testing.T) {
	r, p, expected := foldedJournal(t)
	var buf [RecoveryJournalHeaderSize]byte
	var old, current, other ImageSplit
	defer current.Close()
	defer other.Close()
	if !old.RecoverFold(r, p, [32]byte{}, buf[:]) {
		t.Fatal("initial recovery")
	}
	old.Close()
	if !current.RecoverFold(r, p, [32]byte{}, buf[:]) || !other.RecoverFold(r, p, [32]byte{}, buf[:]) {
		t.Fatal("recovery after close")
	}
	old.Close()
	other.Close()
	if len(current.windows) != 1 || uint64(current.windows[0].start) != p.Offset || !bytes.Equal(current.raw, expected) {
		t.Fatal("publisher storage aliased")
	}
}

func TestImageRecoverFoldOverwrite(t *testing.T) {
	for _, mode := range []string{"prefix", "all-published", "missing-proof", "changed-proof", "overlap", "changed-suffix"} {
		t.Run(mode, func(t *testing.T) {
			r, p, data := imageBatchFixture(t, 1)
			from, err := p.NextCommit(data[:512], p.Header)
			if err != nil {
				t.Fatal(err)
			}
			digest, proof, ok := r.ImagePrefix(from)
			if !ok || digest != sha256.Sum256(data[:512]) {
				t.Fatal("checkpoint digest")
			}
			if mode == "all-published" {
				proof = from.ExtendImagePrefix(proof, data[512:])
				from = r.Position()
			}
			r = reopenFold(t, r)
			writes := 1
			switch mode {
			case "all-published":
				writes = 4 // overwrite every old sector and advance beyond it
			case "missing-proof":
				proof = [32]byte{}
			case "changed-proof":
				proof[0] ^= 1
			case "overlap":
				writes = 2
			case "changed-suffix":
				data[512+RecoveryJournalRecordPrefixSize+RecoveryBatchEntryHeaderSize] ^= 1
				rewriteBatchGeneration(data[512:], from.Generation+1)
				if _, err = r.file.WriteAt(data[512:], int64(from.FileOffset())); err != nil {
					t.Fatal(err)
				}
			}
			for i := range writes {
				if _, err = r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte{byte(i + 1)}, Value: []byte("after")}}); err != nil {
					t.Fatal(err)
				}
			}
			if err = r.Sync(false); err != nil {
				t.Fatal(err)
			}
			var s ImageSplit
			defer s.Close()
			var buf [RecoveryJournalHeaderSize]byte
			want := mode == "prefix" || mode == "all-published"
			if got := s.RecoverFold(r, from, proof, buf[:]); got != want {
				t.Fatal("recovered", got)
			}
			if want && !bytes.Equal(s.raw, data[from.Offset:]) {
				t.Fatal("retained wrong records")
			}
		})
	}
}

func BenchmarkImagePrefix(b *testing.B) {
	r, _, data := imageBatchFixture(b, 256)
	end := r.Position()
	want := sha256.Sum256(data)
	b.SetBytes(int64(len(data)))
	benchalloc.Run(b, true, func() {
		sum, proof, ok := r.ImagePrefix(end)
		if !ok || sum != want || proof == [32]byte{} {
			b.Fatal("invalid checkpoint proof")
		}
	})
}

func BenchmarkImageRecoverFoldOverwrite(b *testing.B) {
	r, p, data := imageBatchFixture(b, 1)
	from, err := p.NextCommit(data[:512], p.Header)
	if err != nil {
		b.Fatal(err)
	}
	_, proof, ok := r.ImagePrefix(from)
	if !ok {
		b.Fatal("no proof")
	}
	r = reopenFold(b, r)
	if _, err = r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("new"), Value: []byte("value")}}); err != nil {
		b.Fatal(err)
	}
	var s ImageSplit
	defer s.Close()
	var buf [RecoveryJournalHeaderSize]byte
	benchalloc.Run(b, true, func() {
		s.raw = s.raw[:0]
		s.windows = s.windows[:0]
		if !s.RecoverFold(r, from, proof, buf[:]) {
			b.Fatal("missing suffix")
		}
	})
}

func TestPreserveFoldBeforeOverwrite(t *testing.T) {
	for _, mode := range []string{"intact", "stale", "corrupt", "bad-proof", "spill"} {
		t.Run(mode, func(t *testing.T) {
			r, p, data := imageBatchFixture(t, 1)
			if mode == "spill" {
				if err := r.GrowCapacity(2<<20, false); err != nil {
					t.Fatal(err)
				}
				p.Header = r.Header()
				value := testIncompressibleBytes(48<<10, 5)
				for range 24 {
					if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("big"), Value: value}}); err != nil {
						t.Fatal(err)
					}
				}
				if err := r.Sync(false); err != nil {
					t.Fatal(err)
				}
			}
			from, err := p.NextCommit(data[:512], p.Header)
			if err != nil {
				t.Fatal(err)
			}
			_, proof, ok := r.ImagePrefix(from)
			if !ok {
				t.Fatal("checkpoint")
			}
			r = reopenFold(t, r)
			var s ImageSplit
			defer s.Close()
			base := from.Header.BaseGeneration
			if mode == "stale" {
				base++
			}
			if kept := s.PreserveFold(r, base, from.Header.BaseSequence, from.Offset); kept != (mode != "stale") {
				t.Fatal("retained", kept)
			}
			if mode == "stale" {
				return
			}
			if (s.file != nil) != (mode == "spill") {
				t.Fatal("spill", s.file != nil)
			}
			if mode == "corrupt" {
				s.raw[RecoveryJournalRecordPrefixSize+RecoveryBatchEntryHeaderSize] ^= 1
				rewriteBatchGeneration(s.raw, from.Generation+1)
			}
			if mode == "bad-proof" {
				proof[0] ^= 1
			}
			for range 4 {
				if _, err = r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("new"), Value: []byte("replace")}}); err != nil {
					t.Fatal(err)
				}
			}
			if err = r.Sync(false); err != nil {
				t.Fatal(err)
			}
			var buf [imageblock.Size]byte
			if got := s.RecoverFold(r, from, proof, buf[:]); got != (mode == "intact" || mode == "spill") {
				t.Fatal("recovered", got)
			}
		})
	}
}

func BenchmarkPreserveFoldBeforeOverwrite(b *testing.B) {
	r, p, data := imageBatchFixture(b, 1)
	from, err := p.NextCommit(data[:512], p.Header)
	if err != nil {
		b.Fatal(err)
	}
	_, proof, ok := r.ImagePrefix(from)
	if !ok {
		b.Fatal("no proof")
	}
	r = reopenFold(b, r)
	var buf [RecoveryJournalHeaderSize]byte
	b.ReportAllocs()
	for b.Loop() {
		var s ImageSplit
		if !s.PreserveFold(r, from.Header.BaseGeneration, from.Header.BaseSequence, from.Offset) || !s.RecoverFold(r, from, proof, buf[:]) {
			b.Fatal("missing suffix")
		}
		s.Close()
	}
}

func TestPreserveFoldInsidePublishedRecord(t *testing.T) {
	r, p, _ := imageBatchFixture(t, 1)
	entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("big"), Value: testIncompressibleBytes(40<<10, 6)}}
	for range 2 {
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
			t.Fatal(err)
		}
	}
	from := r.Position()
	if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	_, proof, ok := r.ImagePrefix(from)
	if !ok || from.Offset <= imageblock.Size || from.Offset >= 2*imageblock.Size {
		t.Fatal("invalid fixture")
	}
	r = reopenFold(t, r)
	var s ImageSplit
	defer s.Close()
	if !s.PreserveFold(r, p.Header.BaseGeneration, p.Header.BaseSequence, imageblock.Size) {
		t.Fatal("no retention")
	}
	// The copied prefix starts inside a value and has no record header.
	if len(s.raw) == 0 {
		t.Fatal("no retained bytes")
	}
	s.raw[0] ^= 1
	var buf [RecoveryJournalHeaderSize]byte
	if !s.RecoverFold(r, from, proof, buf[:]) || uint64(len(s.raw)) != r.openedEnd-from.Offset {
		t.Fatal("prefix was not trimmed before verification")
	}
	s.Acknowledge(r.Position())
	if cap(s.raw) != 0 || s.reclaimable.Load() {
		t.Fatal("startup buffer retained after acknowledgement")
	}
}

func TestReopenFoldProof(t *testing.T) {
	r, p, _ := foldedJournal(t)
	end, proof := r.openedEnd, r.openedProof
	if r.header.ImageProof != proof || end == 0 {
		t.Fatal("missing fold proof")
	}
	r.openedEnd, r.openedProof = 0, [32]byte{}
	base, seq := p.Header.BaseGeneration, p.Header.BaseSequence
	if r.reopenFold(base+1, seq) || r.reopenFold(base, seq+1) {
		t.Fatal("stale hint")
	}
	if !r.reopenFold(base, seq) || r.openedEnd != end || r.openedProof != proof {
		t.Fatal("failed to reconstruct")
	}
	r.openedEnd, r.openedProof = 0, [32]byte{}
	r.header.ImageProof[0] ^= 1
	if r.reopenFold(base, seq) {
		t.Fatal("wrong proof")
	}
	r.header.ImageProof = proof
	if _, err := r.file.WriteAt(make([]byte, 512), recoveryJournalRegionStart); err != nil {
		t.Fatal(err)
	}
	if r.reopenFold(base, seq) || r.openedEnd != 0 {
		t.Fatal("accepted damaged record")
	}
}

func BenchmarkReopenFoldProof(b *testing.B) {
	r, p, _ := foldedJournal(b)
	b.SetBytes(int64(r.openedEnd))
	b.ReportAllocs()
	for b.Loop() {
		r.openedEnd = 0
		if !r.reopenFold(p.Header.BaseGeneration, p.Header.BaseSequence) {
			b.Fatal("reopen")
		}
	}
}
