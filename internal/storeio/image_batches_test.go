package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/internal/spill"
)

func imageBatchFixture(t testing.TB, count int) (*RecoveryJournal, RecoveryPosition, []byte) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "journal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	r, err := CreateRecoveryJournal(f, RecoveryJournalHeader{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PageSize: 4096, SectorSize: RecoveryJournalMinSectorSize, BaseGeneration: 1, Capacity: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	p := r.Position()
	entries := make([]RecoveryBatchEntry, count)
	for i := range entries {
		entries[i] = RecoveryBatchEntry{Kind: RecoveryRecordKindPut, Key: []byte(fmt.Sprintf("k%06d", i)), Value: []byte("value")}
	}
	for gen := uint64(2); gen < 5; gen++ {
		if _, err := r.AppendBatch(gen, entries); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	var delta ImageDelta
	if err := r.AppendImage(&delta, "items", p); err != nil {
		t.Fatal(err)
	}
	_, _, _, data, err := delta.Take()
	if err != nil {
		t.Fatal(err)
	}
	return r, p, data
}

func BenchmarkJournalImageBatches(b *testing.B) {
	for _, count := range []int{1, 64, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			r, p, data := imageBatchFixture(b, count)
			b.Run("publish", func(b *testing.B) {
				var d ImageDelta
				if err := r.AppendImage(&d, "items", p); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					d = d[:0]
					if err := r.AppendImage(&d, "items", p); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("receive", func(b *testing.B) {
				var decoder ImageDecoder
				dst := make([]RecoveryBatchEntry, 0, 3*count)
				b.ReportAllocs()
				for b.Loop() {
					rows, err := decoder.ImageRows(dst, p.Header, data, TxnMarkerHeader{}, nil)
					if err != nil || len(rows) != 3*count {
						b.Fatal(len(rows), err)
					}
					clear(rows)
				}
			})
		})
	}
}

func TestImageBatchReuse(t *testing.T) {
	r, p, data := imageBatchFixture(t, 256)
	var d ImageDelta
	var decoder ImageDecoder
	dst := make([]RecoveryBatchEntry, 1, 769)
	dst[0].Key = []byte("prefix")
	allocs := testing.AllocsPerRun(30, func() {
		d = d[:0]
		if err := r.AppendImage(&d, "items", p); err != nil {
			t.Fatal(err)
		}
		rows, err := decoder.ImageRows(dst, p.Header, data, TxnMarkerHeader{}, nil)
		if err != nil || len(rows) != 769 || string(rows[0].Key) != "prefix" || string(rows[257].Key) != "k000000" || string(rows[768].Key) != "k000255" {
			t.Fatal(len(rows), err)
		}
		clear(rows[1:])
	})
	if allocs != 0 {
		t.Fatalf("warm publish and receive: %g allocations", allocs)
	}
}

func TestImageBatchRejectsDuplicateKeyWithValidChecksum(t *testing.T) {
	r, p, data := imageBatchFixture(t, 64)
	// Corrupt the second key in the last record so rejection has to
	// release rows already decoded into the caller's backing array.
	last := data[2*(len(data)/3):]
	key := RecoveryJournalRecordPrefixSize + RecoveryBatchEntryHeaderSize
	second := key + len("k000000") + len("value") + RecoveryBatchEntryHeaderSize
	copy(last[second:], last[key:key+len("k000000")])
	end := RecoveryJournalRecordPrefixSize + int(binary.LittleEndian.Uint32(last[28:]))
	crc := PageChecksum(last[:end])
	binary.LittleEndian.PutUint32(last[end:], crc)
	binary.LittleEndian.PutUint32(last[end+4:], ^crc)
	if _, err := r.file.WriteAt(data, int64(p.FileOffset())); err != nil {
		t.Fatal(err)
	}
	var delta ImageDelta
	if err := r.AppendImage(&delta, "items", p); err == nil {
		t.Fatal("published duplicate")
	}
	var decoder ImageDecoder
	dst := make([]RecoveryBatchEntry, 192)
	if _, err := decoder.ImageRows(dst[:0], p.Header, data, TxnMarkerHeader{}, nil); err == nil {
		t.Fatal("accepted duplicate")
	}
	for i, row := range dst {
		if row.Key != nil || row.Value != nil {
			t.Fatalf("row %d retained rejected frame", i)
		}
	}
}

func imageDecisionFixture(t testing.TB, width int) ([]byte, []TxnTableRef) {
	t.Helper()
	refs := make([]TxnTableRef, width)
	for i := range refs {
		refs[i] = TxnTableRef{StoreID: [16]byte{byte(i + 1)}, JournalID: [16]byte{2, byte(i)}, PreparedGeneration: uint64(i + 1)}
	}
	raw := make([]byte, 8192)
	n, err := encodeTxnDecisionRecord(raw, 1, 1, refs)
	if err != nil {
		t.Fatal(err)
	}
	return raw[:n], refs
}

func BenchmarkImageDecision(b *testing.B) {
	for _, width := range []int{2, 16, TxnMarkerMaxTables} {
		b.Run(fmt.Sprint(width), func(b *testing.B) {
			raw, refs := imageDecisionFixture(b, width)
			var decisions ImageDecisions
			b.ReportAllocs()
			for b.Loop() {
				decisions.Reset(raw)
				for _, ref := range refs {
					next := 0
					h := RecoveryJournalHeader{StoreID: ref.StoreID, JournalID: ref.JournalID}
					r := RecoveryRecord{Generation: ref.PreparedGeneration, Conditional: RecoveryConditionalHeader{TxnID: 1}}
					if ok, err := decisions.committed(h, r, TxnMarkerHeader{}, &next); !ok || err != nil {
						b.Fatal(ok, err)
					}
				}
			}
		})
	}
}

func TestImageDecisionReuse(t *testing.T) {
	raw, refs := imageDecisionFixture(t, TxnMarkerMaxTables)
	var d ImageDecisions
	d.Reset(raw)
	check := func(txn uint64, generation uint64) (bool, error) {
		next := 0
		h := RecoveryJournalHeader{StoreID: refs[0].StoreID, JournalID: refs[0].JournalID}
		r := RecoveryRecord{Generation: generation, Conditional: RecoveryConditionalHeader{TxnID: txn}}
		return d.committed(h, r, TxnMarkerHeader{}, &next)
	}
	if ok, err := check(1, 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := check(1, 2); ok || err != ErrJournalGap {
		t.Fatal("cached generation mismatch", ok, err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		d.Reset(raw)
		if ok, err := check(1, 1); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("wide decision allocated %v", allocs)
	}
	// The WAL reader refills the same backing array on every frame.
	if _, err := encodeTxnDecisionRecord(raw, 2, 2, refs); err != nil {
		t.Fatal(err)
	}
	d.Reset(raw)
	if ok, err := check(1, 1); ok || err != nil {
		t.Fatal("stale commit", ok, err)
	}
	if ok, err := check(2, 1); !ok || err != nil {
		t.Fatal(ok, err)
	}
	raw[TxnMarkerRecordPrefixSize] ^= 1
	d.Reset(raw)
	if ok, err := check(2, 1); ok || err == nil {
		t.Fatal("corrupt decision accepted", ok, err)
	}
	d.Reset(nil)
	if ok, err := check(2, 1); ok || err != nil {
		t.Fatal("absent decision", ok, err)
	}
}

func TestImageSplitRequiresVerifiedBatches(t *testing.T) {
	r, p, raw := imageBatchFixture(t, 4)
	end := r.Position()
	for _, fault := range []string{"checksum", "sequence", "generation", "truncated", "wrong-end", "valid"} {
		t.Run(fault, func(t *testing.T) {
			data := append([]byte(nil), raw...)
			source, limit := p.Generation, end
			dst := p
			dst.Generation = 10
			switch fault {
			case "checksum":
				data[RecoveryJournalRecordPrefixSize] ^= 1
			case "sequence":
				dst.Sequence++
			case "generation":
				source++
			case "truncated":
				data = data[:len(data)-1]
			case "wrong-end":
				limit.Sequence++
			}
			err := appendImageBatches(data, source, limit, &dst, nil)
			if fault != "valid" {
				if err == nil {
					t.Fatal("invalid split accepted")
				}
				return
			}
			if err != nil || dst.Sequence != end.Sequence || dst.Generation != 13 || dst.Offset != end.Offset {
				t.Fatal(dst, err)
			}
			// A second scan checks the translated checksums and generations.
			from := p
			from.Generation = 10
			if err := appendImageBatches(data, 10, dst, &from, nil); err != nil || from != dst {
				t.Fatal(from, err)
			}
		})
	}
}

func TestImageSplitLateAcknowledgement(t *testing.T) {
	r, p, _ := imageBatchFixture(t, 1)
	var s ImageSplit
	s.Acknowledge(p)
	split := func() {
		before := r.Position()
		s.Capture(r, before.Generation)
		if err := r.Recycle(before.Generation+1, false); err != nil {
			t.Fatal(err)
		}
		s.Confirm(r, before.Generation+1)
	}
	write := func() {
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: []byte("v")}}); err != nil {
			t.Fatal(err)
		}
		if err := r.Sync(false); err != nil {
			t.Fatal(err)
		}
	}
	split()
	write()
	cut := r.Position()
	var d ImageDelta
	replica, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{})
	if err != nil {
		t.Fatal(err)
	}
	// Delay the external WAL sync until two further splits have completed.
	write()
	split()
	write()
	split()
	write()
	s.Acknowledge(cut)
	d = d[:0]
	next, err := s.Append(&d, r, "items", cut, replica, TxnMarkerHeader{})
	if err != nil || next.Generation != replica.Generation+3 || next.Sequence != cut.Sequence+3 || len(s.windows) != 2 || uint64(s.windows[0].start) != cut.Offset {
		t.Fatal(next, err, s.windows)
	}
	s.windows[1].base++
	if _, err := s.Append(&d, r, "items", cut, replica, TxnMarkerHeader{}); err != ErrJournalGap {
		t.Fatal("broken boundary accepted", err)
	}
}

// testIncompressibleBytes returns deterministic pseudo-random bytes so test
// fixtures that exercise journal growth, spill, or cross-record packing stay
// above sector/retention thresholds even with per-record VJW1 LZ4 enabled.
func testIncompressibleBytes(n int, seed uint64) []byte {
	b := make([]byte, n)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	for i := 0; i+8 <= len(b); i += 8 {
		binary.LittleEndian.PutUint64(b[i:], rng.Uint64())
	}
	for i := (len(b) / 8) * 8; i < len(b); i++ {
		b[i] = byte(rng.Uint32())
	}
	return b
}

func splitSpillFixture(t testing.TB) (*ImageSplit, *RecoveryJournal, RecoveryPosition) {
	t.Helper()
	return splitSpillFixtureProof(t, false)
}

func splitSpillFixtureProof(t testing.TB, proof bool) (*ImageSplit, *RecoveryJournal, RecoveryPosition) {
	t.Helper()
	r, p, _ := imageBatchFixture(t, 1)
	s := new(ImageSplit)
	t.Cleanup(s.Close)
	s.Acknowledge(p)
	if proof {
		s.Anchor(p, [32]byte{})
	}
	entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: testIncompressibleBytes(2<<10, 1)}}
	for i := range 4 {
		for range 170 {
			if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.Sync(false); err != nil {
			t.Fatal(err)
		}
		if i == 3 {
			break
		}
		gen := r.LiveEndGeneration()
		s.Capture(r, gen)
		if err := r.Recycle(gen+1, false); err != nil {
			t.Fatal(err)
		}
		s.Confirm(r, gen+1)
	}
	return s, r, p
}

func TestImageSplitRetentionBudget(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink of open files")
	}
	for _, mode := range []string{"ack", "close", "truncated", "corrupt", "unavailable", "late-ack"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			if mode == "unavailable" {
				dir += "/absent"
			}
			t.Setenv("TMPDIR", dir)
			s, r, p := splitSpillFixture(t)
			var d ImageDelta
			replica := p
			replica.Header.Capacity = 4 << 20
			if mode == "unavailable" {
				if _, err := s.Append(&d, r, "items", p, replica, TxnMarkerHeader{}); err != ErrJournalGap || s.file != nil {
					t.Fatal("missing scratch accepted", err)
				}
				return
			}
			if s.file == nil || s.tail < splitRetentionBytes || cap(s.raw)+cap(s.windows)*splitWindowBytes > splitRetentionBytes {
				t.Fatal("spill budget", s.tail, cap(s.raw))
			}
			f := s.file
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatal("scratch still linked", err)
			}
			switch mode {
			case "close":
				s.Close()
				s.Capture(r, r.LiveEndGeneration())
				if s.file != nil {
					t.Fatal("cancelled capture recreated file")
				}
			case "late-ack":
				cut := r.Position()
				next, err := s.Append(&d, r, "items", p, replica, TxnMarkerHeader{})
				if err != nil {
					t.Fatal(err)
				}
				// The next split races the preceding frame's sync.
				gen := r.LiveEndGeneration()
				done := make(chan struct{})
				go func() { s.Acknowledge(cut); close(done) }()
				s.Capture(r, gen)
				<-done
				if err := r.Recycle(gen+1, false); err != nil {
					t.Fatal(err)
				}
				s.Confirm(r, gen+1)
				if _, err := r.AppendBatch(gen+2, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("last"), Value: []byte("v")}}); err != nil {
					t.Fatal(err)
				}
				if err := r.Sync(false); err != nil {
					t.Fatal(err)
				}
				d = d[:0]
				if _, err := s.Append(&d, r, "items", cut, next, TxnMarkerHeader{}); err != nil {
					t.Fatal(err)
				}
				s.Acknowledge(r.Position())
			case "ack":
				next, err := s.Append(&d, r, "items", p, replica, TxnMarkerHeader{})
				if err != nil || next.Sequence != r.Position().Sequence || next.Generation != r.LiveEndGeneration()-3 {
					t.Fatal(next, err)
				}
				s.Acknowledge(r.Position())
			default:
				if mode == "truncated" {
					if err := f.Truncate(1); err != nil {
						t.Fatal(err)
					}
				} else if _, err := f.WriteAt([]byte{0xff}, 0); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Append(&d, r, "items", p, replica, TxnMarkerHeader{}); err != ErrJournalGap {
					t.Fatal("damaged scratch accepted", err)
				}
				s.Close()
			}
			if _, err := f.ReadAt([]byte{0}, 0); err == nil || s.file != nil {
				t.Fatal("spill still open")
			}
		})
	}
}

func TestImageSplitReclaimBeforeConfirm(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink of open files")
	}
	for _, extra := range []int{0, 1, 2} {
		t.Run(fmt.Sprint(extra), func(t *testing.T) {
			s, r, p := splitSpillFixture(t)
			cut := r.Position()
			replica := p
			replica.Header.Capacity = 4 << 20
			var d ImageDelta
			next, err := s.Append(&d, r, "items", p, replica, TxnMarkerHeader{})
			if err != nil {
				t.Fatal(err)
			}
			entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("x"), Value: testIncompressibleBytes(48<<10, 2)}}
			for range extra {
				if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Sync(false); err != nil {
				t.Fatal(err)
			}
			gen := r.LiveEndGeneration()
			s.Capture(r, gen)
			s.Acknowledge(cut)
			if (s.file != nil) != (extra == 2) {
				t.Fatalf("incorrect spill lifetime with %d pending records", extra)
			}
			if err := r.Recycle(gen+1, false); err != nil {
				t.Fatal(err)
			}
			s.Confirm(r, gen+1)
			if _, err := r.AppendBatch(gen+2, entry); err != nil {
				t.Fatal(err)
			}
			if err := r.Sync(false); err != nil {
				t.Fatal(err)
			}
			d = d[:0]
			end, err := s.Append(&d, r, "items", cut, next, TxnMarkerHeader{})
			if err != nil || end.Sequence != next.Sequence+uint64(extra)+1 || end.Generation != next.Generation+uint64(extra)+1 {
				t.Fatal(end, err)
			}
			s.Acknowledge(r.Position())
			if s.file != nil {
				t.Fatal("file still open after catch-up")
			}
		})
	}
}

// Time acknowledgement and file release without charging spill creation.
func BenchmarkImageSplitReclaim(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("requires unlink of open files")
	}
	dir := b.TempDir()
	const prefix = 2 << 20
	for _, n := range []int{0, 512, 16 << 10, 64 << 10} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.StopTimer()
			data := make([]byte, n)
			s := ImageSplit{windows: make([]splitWindow, 1), through: 2}
			defer s.Close()
			p := RecoveryPosition{Header: RecoveryJournalHeader{BaseGeneration: 1}, Offset: prefix}
			b.ReportAllocs()
			for range b.N {
				f, err := spill.OpenScratch(dir)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = f.WriteAt(data, prefix); err != nil {
					f.Close()
					b.Fatal(err)
				}
				s.scratch = f
				s.file = &s.scratch
				s.reclaimable.Store(true)
				// retain drops the in-memory prefix once the spill owns it.
				s.dropRaw()
				s.tail = prefix + n
				s.windows[0] = splitWindow{base: 1, end: uint32(s.tail)}
				b.StartTimer()
				s.Acknowledge(p)
				b.StopTimer()
				if s.file != nil || len(s.raw) != n {
					s.Close()
					b.Fatal("spill not reclaimed")
				}
			}
		})
	}
}

func TestSplitBindingsVerifyOriginalDecision(t *testing.T) {
	raw, refs := imageDecisionFixture(t, 2)
	marker := TxnMarkerHeader{MarkerID: [16]byte{3}, Epoch: 4}
	h := RecoveryJournalHeader{StoreID: refs[1].StoreID, JournalID: refs[1].JournalID}
	rec := RecoveryRecord{Generation: 2, Conditional: RecoveryConditionalHeader{TxnID: 1, MarkerID: marker.MarkerID, MarkerEpoch: marker.Epoch}}
	for _, fault := range []string{"epoch", "marker", "generation", "txn", "store", "journal", "corrupt", "absent", "valid"} {
		t.Run(fault, func(t *testing.T) {
			data := append([]byte(nil), raw...)
			b := splitBindings{marker: marker}
			hdr, r := h, rec
			switch fault {
			case "epoch":
				r.Conditional.MarkerEpoch++
			case "marker":
				r.Conditional.MarkerID[1]++
			case "generation":
				r.Generation++
			case "txn":
				r.Conditional.TxnID++
			case "store":
				hdr.StoreID[1]++
			case "journal":
				hdr.JournalID[1]++
			case "corrupt":
				data[TxnMarkerRecordPrefixSize] ^= 1
			case "absent":
				data = nil
			}
			b.decisions.Reset(data)
			if b.translate(hdr, r, 1) != (fault == "valid") {
				t.Fatal("unexpected translation")
			}
			if fault == "valid" {
				decision, _, err := decodeTxnMarkerRecord(data, 1)
				if err != nil || decision.TxnID != 1 || decision.Targets[0] != refs[0] || decision.Targets[1].PreparedGeneration != 1 {
					t.Fatal(decision, err)
				}
			}
		})
	}
}

func BenchmarkSplitBindings(b *testing.B) {
	for _, width := range []int{2, TxnMarkerMaxTables} {
		b.Run(fmt.Sprint(width), func(b *testing.B) {
			raw, refs := imageDecisionFixture(b, width)
			last := refs[width-1]
			h := RecoveryJournalHeader{StoreID: last.StoreID, JournalID: last.JournalID}
			rec := RecoveryRecord{Generation: last.PreparedGeneration, Conditional: RecoveryConditionalHeader{TxnID: 1}}
			var bindings splitBindings
			b.ReportAllocs()
			for b.Loop() {
				bindings.decisions.Reset(raw)
				bindings.next = 0
				gen := rec.Generation ^ 1
				if !bindings.translate(h, rec, gen) {
					b.Fatal("translation failed")
				}
				rec.Generation = gen
			}
		})
	}
}

func BenchmarkImageSplitRepeatedSpill(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("requires unlink of open files")
	}
	src, err := os.CreateTemp(b.TempDir(), "journal")
	if err != nil {
		b.Fatal(err)
	}
	defer src.Close()
	const n = splitRetentionBytes + 512
	if err := src.Truncate(int64(recoveryJournalRegionStart + n)); err != nil {
		b.Fatal(err)
	}
	var s ImageSplit
	defer s.Close()
	b.ReportAllocs()
	b.SetBytes(n)
	for b.Loop() {
		if !s.retain(src, 0, n, splitRetentionBytes, nil) {
			b.Fatal("retain")
		}
		s.through = 2
		s.Acknowledge(RecoveryPosition{Header: RecoveryJournalHeader{BaseGeneration: 2}})
		if s.file != nil || len(s.raw) != 0 {
			b.Fatal("spill still pending")
		}
	}
}

func TestImageSplitDetachedClose(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink of open files")
	}
	s, _, _ := splitSpillFixture(t)
	if s.file == nil {
		t.Fatal("missing spill")
	}
	old := s.detach()
	defer old.Close()
	// The next capture can acquire the writer lock before the previous
	// acknowledgement closes the detached file.
	fresh, err := spill.OpenScratch("")
	if err != nil {
		t.Fatal(err)
	}
	s.scratch = fresh
	s.file = &s.scratch
	s.reclaimable.Store(true)
	if _, err = s.file.WriteAt([]byte("next"), 0); err != nil {
		t.Fatal(err)
	}
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	var buf [4]byte
	if _, err = s.file.ReadAt(buf[:], 0); err != nil || string(buf[:]) != "next" {
		t.Fatal(buf, err)
	}
}

func TestImageSplitDetachLargeBuffer(t *testing.T) {
	s, r, p := splitPackFixture(t, false)
	if cap(s.raw) <= 64<<10 {
		t.Fatal(cap(s.raw))
	}
	s.Acknowledge(p)
	if len(s.raw) == 0 {
		t.Fatal("discarded live records")
	}
	var d ImageDelta
	if _, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{}); err != nil {
		t.Fatal(err)
	}
	s.Acknowledge(r.Position())
	if cap(s.raw) != 0 || s.reclaimable.Load() {
		t.Fatal("retained acknowledged records")
	}
}

func BenchmarkImageSplitMemoryReuse(b *testing.B) {
	src, err := os.CreateTemp(b.TempDir(), "journal")
	if err != nil {
		b.Fatal(err)
	}
	defer src.Close()
	const n = 512 << 10
	if err := src.Truncate(int64(recoveryJournalRegionStart + n)); err != nil {
		b.Fatal(err)
	}
	var s ImageSplit
	defer s.Close()
	s.through = 2
	b.ReportAllocs()
	b.SetBytes(n)
	benchalloc.Run(b, true, func() {
		if !s.retain(src, 0, n, splitRetentionBytes, nil) {
			b.Fatal("retain")
		}
		s.Acknowledge(RecoveryPosition{Header: RecoveryJournalHeader{BaseGeneration: 2}})
		if cap(s.raw) != 0 {
			b.Fatal("buffer still attached")
		}
	})
}

func TestImageSplitReclaimShortRead(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires unlink of open files")
	}
	f, err := spill.OpenScratch(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := ImageSplit{scratch: f, through: 2, tail: 1024, windows: []splitWindow{{base: 1, end: 1024}}}
	s.file = &s.scratch
	s.reclaimable.Store(true)
	defer s.Close()
	data := bytes.Repeat([]byte{0x73}, 1024)
	if _, err := s.file.WriteAt(data[:768], 0); err != nil {
		t.Fatal(err)
	}
	ack := RecoveryPosition{Header: RecoveryJournalHeader{BaseGeneration: 1}, Offset: 512}
	s.Acknowledge(ack)
	if s.file == nil || len(s.raw) != 0 || s.head != 512 || !s.reclaimable.Load() {
		t.Fatal("published incomplete suffix or lost spill")
	}
	if _, err := s.file.WriteAt(data[768:], 768); err != nil {
		t.Fatal(err)
	}
	s.Acknowledge(ack)
	if s.file != nil || !bytes.Equal(s.raw, data[512:]) || s.reclaimable.Load() {
		t.Fatal("failed to retry suffix")
	}
}
