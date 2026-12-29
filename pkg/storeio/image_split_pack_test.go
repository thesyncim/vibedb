package storeio

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"testing"
)

func splitPackFixture(t testing.TB, spill bool) (*ImageSplit, *RecoveryJournal, RecoveryPosition) {
	t.Helper()
	if spill {
		if runtime.GOOS == "windows" {
			t.Skip("requires unlink of open files")
		}
		return splitSpillFixture(t)
	}
	r, p, _ := imageBatchFixture(t, 1)
	s := new(ImageSplit)
	t.Cleanup(s.Close)
	s.Acknowledge(p)
	entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: testIncompressibleBytes(2<<10, 8)}}
	for pass := range 3 {
		for range 48 {
			if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.Sync(false); err != nil {
			t.Fatal(err)
		}
		if pass == 2 {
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

func TestPackedSplitReplay(t *testing.T) {
	for _, mode := range []string{"memory", "spill", "wrapped"} {
		t.Run(mode, func(t *testing.T) {
			s, r, p := splitPackFixture(t, mode != "memory")
			if mode == "wrapped" {
				wrapImageSpill(t, s)
			}
			marker := TxnMarkerHeader{MarkerID: [16]byte{9}, Epoch: 1}
			gen := r.LiveEndGeneration() + 1
			if _, err := r.AppendConditionalBatch(gen, marker.MarkerID, 1, 1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("last"), Value: []byte("value")}}); err != nil {
				t.Fatal(err)
			}
			if err := r.Sync(false); err != nil {
				t.Fatal(err)
			}
			replica := p
			replica.Header.Capacity = 4 << 20
			raw := make([]byte, 8192)
			n, err := encodeTxnDecisionRecord(raw, 1, 1, []TxnTableRef{{StoreID: p.Header.StoreID, JournalID: p.Header.JournalID, PreparedGeneration: gen}})
			if err != nil {
				t.Fatal(err)
			}
			seed := func() ImageDelta {
				var d ImageDelta
				b, err := d.reserve("txn.vtm", txnMarkerRegionStart, 0, uint64(n))
				if err != nil {
					t.Fatal(err)
				}
				copy(b, raw[:n])
				return d
			}
			prefix := seed()
			filler, err := prefix.reserve("other", recoveryJournalRegionStart, 0, uint64(MaxImageDelta-128<<10))
			if err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewPCG(1234, 567))
			for i := range filler {
				filler[i] = byte(rng.Uint32())
			}
			// Force growth while packing, before the final conditional record.
			start := len(prefix)
			prefix = append(prefix, make([]byte, 32)...)
			prefix = prefix[: start : start+32]
			packed := prefix
			got, err := s.Append(&packed, r, "items", p, replica, marker)
			if err != nil {
				t.Fatal(err)
			}
			// Read the same retained records again without frame pressure.
			plain := seed()
			want, err := s.Append(&plain, r, "items", p, replica, marker)
			if err != nil || got != want {
				t.Fatal(got, want, err)
			}
			// A failed transfer must leave retention intact for both passes.
			fail := seed()
			sink := SplitOutput{Write: func([]byte) error { return os.ErrClosed }}
			if _, err := s.AppendTo(&fail, r, "items", p, replica, marker, &sink); err != os.ErrClosed {
				t.Fatal("lost sink failure", err)
			}
			measure, emit := seed(), seed()
			var count SplitOutput
			end, err := s.AppendTo(&measure, r, "items", p, replica, marker, &count)
			if err != nil || end != want {
				t.Fatal("size pass", end, err)
			}
			var blocks ImageDelta
			sink = SplitOutput{Write: func(raw []byte) error { blocks = append(blocks, raw...); return nil }}
			end, err = s.AppendTo(&emit, r, "items", p, replica, marker, &sink)
			if err != nil || end != want || count.Size != uint64(len(blocks)) || !bytes.Equal(emit, measure) || !bytes.Equal(emit, plain[:len(emit)]) {
				t.Fatal("translated decision mismatch", err)
			}
			reference := plain[len(emit):]
			_, at, _, body, err := reference.Take()
			if err != nil {
				t.Fatal(err)
			}
			for len(blocks) > 0 {
				name, off, size, part, err := blocks.Take()
				if err != nil || string(name) != "items" || off != at || size != 0 || !bytes.HasPrefix(body, part) {
					t.Fatal("bad streamed entry", off, at, err)
				}
				at += uint64(len(part))
				body = body[len(part):]
			}
			if len(body) != 0 {
				t.Fatal("missing records")
			}
			var z ImageInflater
			for i := range 2 {
				if i == 1 {
					if _, _, _, _, err := packed.Take(); err != nil {
						t.Fatal(err)
					}
					if len(packed) >= 128<<10 {
						t.Fatal("not packed")
					}
				}
				name, off, size, data, err := z.Take(&packed)
				expected, at, length, original, e := plain.Take()
				if err != nil || e != nil || !bytes.Equal(name, expected) || off != at || size != length || !bytes.Equal(data, original) {
					t.Fatal(i, err, e, "translated frame mismatch")
				}
			}
			if len(packed) != 0 || len(plain) != 0 {
				t.Fatal("trailing data")
			}
			if s.file != nil {
				if err := s.file.Truncate(int64((s.tail - 1) % splitSpillBytes)); err != nil {
					t.Fatal(err)
				}
			} else {
				s.raw[len(s.raw)-1024] ^= 1
			}
			// A damaged late window must not expose any of the packed
			// blocks produced before the damage was detected.
			before := len(prefix)
			if _, err := s.Append(&prefix, r, "items", p, replica, marker); err != ErrJournalGap || len(prefix) != before {
				t.Fatal("published partial suffix", err, len(prefix))
			}

		})
	}
}

func BenchmarkPackedSplitReplay(b *testing.B) {
	for _, mode := range []string{"memory", "spill"} {
		b.Run(mode, func(b *testing.B) {
			s, r, p := splitPackFixture(b, mode == "spill")
			replica := p
			replica.Header.Capacity = 4 << 20
			// Leave room for the translated blocks but not for the raw suffix.
			// An already packed sibling is never recompressed during overflow.
			var d ImageDelta
			if _, err := d.reserve("other", recoveryJournalRegionStart|packedImageOffset, RecoveryJournalMaxCapacityBytes, uint64(MaxImageDelta-128<<10)); err != nil {
				b.Fatal(err)
			}
			start := len(d)
			end, err := s.Append(&d, r, "items", p, replica, TxnMarkerHeader{})
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(end.Offset - replica.Offset))
			b.ReportAllocs()
			for b.Loop() {
				d = d[:start]
				_, err := s.Append(&d, r, "items", p, replica, TxnMarkerHeader{})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(d)-start), "added-B/op")
		})
	}
}

func TestImageSplitCheckpointReplay(t *testing.T) {
	r, p, _ := imageBatchFixture(t, 1)
	s := new(ImageSplit)
	defer s.Close()
	s.Acknowledge(p)
	for _, split := range []bool{false, true, false} {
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
		s.Confirm(r, gen)
		var d ImageDelta
		got, err := s.Append(&d, r, "table", p, p, TxnMarkerHeader{})
		if err != nil || got.Sequence != r.Position().Sequence || got.Generation != p.Generation+got.Sequence-p.Sequence {
			t.Fatalf("split=%t got=%+v err=%v", split, got, err)
		}
		if _, err = r.AppendBatch(gen+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: []byte("v")}}); err != nil {
			t.Fatal(err)
		}
		if err = r.Sync(false); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkImageCheckpointReplay(b *testing.B) {
	r, p, _ := imageBatchFixture(b, 1)
	s := new(ImageSplit)
	defer s.Close()
	s.Acknowledge(p)
	gen := r.LiveEndGeneration()
	s.CaptureCheckpoint(r, gen)
	if err := r.Recycle(gen, false); err != nil {
		b.Fatal(err)
	}
	s.Confirm(r, gen)
	var d ImageDelta
	b.ReportAllocs()
	for b.Loop() {
		d = d[:0]
		got, err := s.Append(&d, r, "table", p, p, TxnMarkerHeader{})
		if err != nil || got.Generation != gen {
			b.Fatal(got, err)
		}
	}
}

func acknowledgedCheckpoint(t testing.TB) (*ImageSplit, *RecoveryJournal, RecoveryPosition) {
	t.Helper()
	r, _, _ := imageBatchFixture(t, 1)
	p := r.Position()
	s := new(ImageSplit)
	t.Cleanup(s.Close)
	s.Acknowledge(p)
	s.CaptureCheckpoint(r, p.Generation)
	if err := r.Recycle(p.Generation, false); err != nil {
		t.Fatal(err)
	}
	return s, r, p
}

func TestImageSplitAcknowledgedCheckpoint(t *testing.T) {
	s, r, p := acknowledgedCheckpoint(t)
	d := ImageDelta{1, 2, 3}
	reject := func(pos RecoveryPosition) {
		t.Helper()
		if _, err := s.Append(&d, r, "table", pos, p, TxnMarkerHeader{}); err != ErrJournalGap {
			t.Fatal("accepted invalid checkpoint", err)
		}
	}
	reject(p)
	s.Confirm(r, p.Generation)
	bad := p
	bad.Generation--
	reject(bad)
	bad = p
	bad.Offset--
	reject(bad)
	bad = p
	bad.Header.JournalID[0] ^= 1
	reject(bad)
	for range 2 {
		got, err := s.Append(&d, r, "table", p, p, TxnMarkerHeader{})
		if err != nil || got != p || !bytes.Equal(d, []byte{1, 2, 3}) {
			t.Fatal(got, err, d)
		}
	}
}

func BenchmarkImageAcknowledgedCheckpoint(b *testing.B) {
	s, r, p := acknowledgedCheckpoint(b)
	s.Confirm(r, p.Generation)
	var d ImageDelta
	b.ReportAllocs()
	for b.Loop() {
		got, err := s.Append(&d, r, "table", p, p, TxnMarkerHeader{})
		if err != nil || got != p || len(d) != 0 {
			b.Fatal(got, err)
		}
	}
}

func TestImageRowCheckpointKeyedRecords(t *testing.T) {
	r, _, _ := imageBatchFixture(t, 1)
	p := r.Position()
	var s ImageSplit
	defer s.Close()
	s.Acknowledge(p)
	key := []byte("key")
	if _, err := r.Append(RecoveryRecordKindPut, p.Generation+1, key, []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	gen := r.LiveEndGeneration()
	s.CaptureCheckpoint(r, gen)
	if err := r.Recycle(gen, false); err != nil {
		t.Fatal(err)
	}
	s.Confirm(r, gen)
	if _, err := r.Append(RecoveryRecordKindDelete, gen+1, key, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	var d ImageDelta
	got, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{})
	if err != nil || got.Sequence != p.Sequence+2 {
		t.Fatal(got, err)
	}
	_, off, _, raw, err := d.Take()
	if err != nil || off != p.FileOffset() {
		t.Fatal(off, err)
	}
	var decoder ImageDecoder
	rows, err := decoder.ImageRows(nil, p.Header, raw, TxnMarkerHeader{}, nil)
	if err != nil || len(rows) != 2 || !bytes.Equal(rows[0].Key, key) || !bytes.Equal(rows[0].Value, []byte("value")) || rows[1].Kind != RecoveryRecordKindDelete || !bytes.Equal(rows[1].Key, key) {
		t.Fatal(rows, err)
	}
	stale := p
	stale.Generation--
	d = d[:0]
	if _, err := s.Append(&d, r, "items", p, stale, TxnMarkerHeader{}); err != ErrJournalGap {
		t.Fatal("translated a keyed record across generation mismatch", err)
	}
}

// Place the first retained record across the file boundary, as if earlier
// acknowledgements had released all but the last sector of a window.
func wrapImageSpill(t *testing.T, s *ImageSplit) {
	t.Helper()
	n := s.tail - s.head
	raw := make([]byte, n)
	if _, err := s.file.ReadAt(raw, int64(s.head)); err != nil {
		t.Fatal(err)
	}
	src, err := os.CreateTemp(t.TempDir(), "journal")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err = src.WriteAt(raw, recoveryJournalRegionStart); err != nil {
		t.Fatal(err)
	}
	s.head = splitSpillBytes - 512
	s.tail = s.head + 512
	if _, err = s.file.WriteAt(raw[:512], int64(s.head)); err != nil {
		t.Fatal(err)
	}
	if !s.retain(src, 512, uint64(n), splitRetentionBytes, nil) {
		t.Fatal("failed to reuse acknowledged prefix")
	}
	if s.tail-s.head != n || s.tail <= splitSpillBytes {
		t.Fatal(s.head, s.tail)
	}
	// Simulate a full ring without provisioning half a GiB of test data.
	tail := s.tail
	s.tail = s.head + splitSpillBytes
	if s.retain(src, 0, 512, splitRetentionBytes, nil) {
		t.Fatal("overwrote live suffix")
	}
	s.tail = tail
}

func TestWrappedSpillAcknowledgement(t *testing.T) {
	s, _, _ := splitPackFixture(t, true)
	wrapImageSpill(t, s)
	if cap(s.raw) != 0 {
		t.Fatal("idle spill retained a transfer block")
	}
	// The first window crosses the end of the file. Acknowledge it and
	// compare the remaining bytes before and after head normalization.
	w := s.windows[1]
	n := s.tail - s.head - int(s.windows[0].end-s.windows[0].start)
	before := make([]byte, n)
	if err := readImageSpill(s.file, before, int64(s.tail-n)); err != nil {
		t.Fatal(err)
	}
	s.Acknowledge(RecoveryPosition{Header: RecoveryJournalHeader{BaseGeneration: w.base}, Offset: uint64(w.start)})
	if s.file == nil || s.head >= splitSpillBytes || s.tail-s.head != n {
		t.Fatal(s.head, s.tail, n)
	}
	after := make([]byte, n)
	if err := readImageSpill(s.file, after, int64(s.head)); err != nil || !bytes.Equal(before, after) {
		t.Fatal("suffix changed", err)
	}
	last := s.windows[len(s.windows)-1]
	s.Acknowledge(RecoveryPosition{Header: RecoveryJournalHeader{BaseGeneration: last.base}, Offset: uint64(last.end) - 512})
	if s.file != nil || !bytes.Equal(s.raw, before[n-512:]) {
		t.Fatal("lost final sector")
	}
}

func acknowledgedSplits(t testing.TB) (*ImageSplit, *RecoveryJournal, RecoveryPosition) {
	t.Helper()
	s, r, p := acknowledgedCheckpoint(t)
	s.Confirm(r, p.Generation)
	for range 2 {
		gen := r.LiveEndGeneration()
		s.Capture(r, gen)
		if err := r.Recycle(gen+1, false); err != nil {
			t.Fatal(err)
		}
		s.Confirm(r, gen+1)
	}
	return s, r, p
}

func TestImageSplitEmptyChain(t *testing.T) {
	s, r, p := acknowledgedSplits(t)
	d := ImageDelta{1, 2, 3}
	s.windows[1].generation++
	if _, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{}); err != ErrJournalGap {
		t.Fatal(err)
	}
	s.windows[1].generation--
	for range 2 {
		got, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{})
		if err != nil || got != p || !bytes.Equal(d, []byte{1, 2, 3}) {
			t.Fatal(got, err, d)
		}
	}
	next := r.Position()
	s.Acknowledge(next)
	if _, err := r.AppendBatch(next.Generation+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	d = d[:0]
	got, err := s.Append(&d, r, "items", next, p, TxnMarkerHeader{})
	if err != nil || got.Sequence != p.Sequence+1 || got.Generation != p.Generation+1 {
		t.Fatal(got, err)
	}
	_, off, _, raw, err := d.Take()
	if err != nil || off != p.FileOffset() || len(d) != 0 {
		t.Fatal(off, err)
	}
	rec, n, err := scanRecoveryRecord(raw, p.Header.SectorSize, p.Sequence, nil, true)
	if err != nil || n != len(raw) || rec.Generation != got.Generation {
		t.Fatal(rec, n, err)
	}
}

func BenchmarkImageAcknowledgedSplit(b *testing.B) {
	s, r, p := acknowledgedSplits(b)
	var d ImageDelta
	b.ReportAllocs()
	for b.Loop() {
		got, err := s.Append(&d, r, "items", p, p, TxnMarkerHeader{})
		if err != nil || got != p || len(d) != 0 {
			b.Fatal(got, err)
		}
	}
}

func BenchmarkMeasureSplitReplay(b *testing.B) { benchmarkSplitReplay(b, true) }
func BenchmarkStreamSplitReplay(b *testing.B)  { benchmarkSplitReplay(b, false) }

func benchmarkSplitReplay(b *testing.B, sizing bool) {
	s, r, p := splitPackFixture(b, true)
	replica := p
	replica.Header.Capacity = 4 << 20
	var d ImageDelta
	var measure SplitOutput
	end, err := s.AppendTo(&d, r, "items", p, replica, TxnMarkerHeader{}, &measure)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(end.Offset - replica.Offset))
	b.ReportAllocs()
	sink := SplitOutput{Write: func([]byte) error { return nil }}
	if sizing {
		sink.Write = nil
	}
	for b.Loop() {
		sink.Size = 0
		next, err := s.AppendTo(&d, r, "items", p, replica, TxnMarkerHeader{}, &sink)
		if err != nil || next != end || sink.Size != measure.Size {
			b.Fatal(next, err)
		}
	}
}

func TestSplitSizingAndVerification(t *testing.T) {
	for _, width := range []int{0, 1024, 48000} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			r, p, _ := imageBatchFixture(t, 1)
			s := new(ImageSplit)
			defer s.Close()
			s.Acknowledge(p)
			value := make([]byte, width)
			var last uint64
			for i := 0; i < 160 && r.Position().Offset < 512<<10; i++ {
				last = r.Position().Offset - p.Offset
				if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: value}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Sync(false); err != nil {
				t.Fatal(err)
			}
			g := r.LiveEndGeneration()
			s.Capture(r, g)
			if err := r.Recycle(g+1, false); err != nil {
				t.Fatal(err)
			}
			s.Confirm(r, g+1)
			var d ImageDelta
			run := func(out *SplitOutput) (RecoveryPosition, error) {
				return s.AppendTo(&d, r, "items", p, p, TxnMarkerHeader{}, out)
			}
			var measure SplitOutput
			end, err := run(&measure)
			if err != nil {
				t.Fatal(err)
			}
			var written uint64
			sink := SplitOutput{Write: func(raw []byte) error { written += uint64(len(raw)); return nil }}
			if next, err := run(&sink); err != nil || next != end || written != measure.Size || written == 0 {
				t.Fatal(next, end, written, measure.Size, err)
			}
			s.raw[last] ^= 1
			if _, err := run(&sink); err == nil {
				t.Fatal("accepted corrupt final record")
			}
		})
	}
}

func BenchmarkMixedSplitSizing(b *testing.B) { benchmarkMixedSplit(b, false, false, false) }
func BenchmarkMixedSplitReplay(b *testing.B) {
	b.Run("same", func(b *testing.B) { benchmarkMixedSplit(b, true, false, false) })
	b.Run("translated", func(b *testing.B) { benchmarkMixedSplit(b, true, true, false) })
	b.Run("file", func(b *testing.B) { benchmarkMixedSplit(b, true, true, true) })
}
func benchmarkMixedSplit(b *testing.B, replay, translated, file bool) {
	r, p, _ := imageBatchFixture(b, 1)
	s := new(ImageSplit)
	defer s.Close()
	s.Acknowledge(p)
	value := make([]byte, 96<<10)
	for i := 0; i < 64; i++ {
		size := 1024 * (i % 8)
		if i%16 == 0 {
			size = len(value)
		}
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: value[:size]}}); err != nil {
			b.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		b.Fatal(err)
	}
	if !file {
		g := r.LiveEndGeneration()
		s.Capture(r, g)
		if err := r.Recycle(g+1, false); err != nil {
			b.Fatal(err)
		}
		s.Confirm(r, g+1)
	}
	dst := p
	if translated {
		dst.Generation++
	}
	var d ImageDelta
	sink := SplitOutput{Write: func([]byte) error { return nil }}
	end, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &sink)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		var measure SplitOutput
		if replay {
			measure.Write = sink.Write
		}
		next, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &measure)
		if err != nil || next != end || measure.Size != sink.Size {
			b.Fatal(next, err, measure.Size, sink.Size)
		}
	}
	b.ReportMetric(float64(sink.Size), "WAL-B/op")
}

func TestWideSplitRetry(t *testing.T) {
	r, p, _ := imageBatchFixture(t, 1)
	s := new(ImageSplit)
	defer s.Close()
	s.Acknowledge(p)
	for _, n := range []int{72, 1, 160, 1, 94} {
		if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: testIncompressibleBytes(n<<10, uint64(n))}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	run := func(translate, fail bool) []byte {
		t.Helper()
		dst := p
		if translate {
			dst.Generation++
		}
		var d ImageDelta
		var got []byte
		out := SplitOutput{Write: func(raw []byte) error {
			if fail && len(raw) > imageBlock {
				clear(raw)
				return os.ErrClosed
			}
			got = append(got, raw...)
			return nil
		}}
		_, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &out)
		if fail && err != os.ErrClosed || !fail && err != nil {
			t.Fatalf("fail=%v error=%v", fail, err)
		}
		return got
	}
	plain, translated := run(false, false), run(true, false)
	g := r.LiveEndGeneration()
	s.Capture(r, g)
	if err := r.Recycle(g+1, false); err != nil {
		t.Fatal(err)
	}
	s.Confirm(r, g+1)
	run(false, true)
	run(true, true)
	if !bytes.Equal(plain, run(false, false)) || !bytes.Equal(translated, run(true, false)) {
		t.Fatal("retry changed journal bytes")
	}
}
