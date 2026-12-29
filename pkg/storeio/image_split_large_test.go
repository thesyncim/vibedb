package storeio

import (
	"bytes"
	"encoding/binary"
	"os"
	"runtime"
	"testing"
)

func largeSplitFixture(t testing.TB, size int) (*ImageSplit, *RecoveryJournal, RecoveryPosition) {
	f, err := os.CreateTemp(t.TempDir(), "journal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	r, err := CreateRecoveryJournal(f, RecoveryJournalHeader{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PageSize: 4096, SectorSize: 512, BaseGeneration: 1, Capacity: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	p := r.Position()
	for _, n := range []int{100, size, 300} {
		if _, err = r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: testIncompressibleBytes(n, uint64(size)+uint64(n))}}); err != nil {
			t.Fatal(err)
		}
	}
	if err = r.Sync(false); err != nil {
		t.Fatal(err)
	}
	s := new(ImageSplit)
	t.Cleanup(s.Close)
	s.Acknowledge(p)
	return s, r, p
}

func BenchmarkLargeSplitReplay(b *testing.B) {
	s, r, p := largeSplitFixture(b, 2<<20)
	dst := p
	dst.Generation++
	var d ImageDelta
	out := SplitOutput{Write: func([]byte) error { return nil }}
	if _, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &out); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		out.Size = 0
		if _, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &out); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(out.Size), "WAL-B/op")
}

func TestLargeSplitReplay(t *testing.T) {
	for _, delta := range []int{-53, -49, -45, 0, 500, 700} {
		s, r, p := largeSplitFixture(t, (2<<20)+delta)
		dst := p
		dst.Generation++
		var ref ImageDelta
		want, err := s.Append(&ref, r, "items", p, dst, TxnMarkerHeader{})
		if err != nil {
			t.Fatal(err)
		}
		_, _, _, expected, err := ref.Take()
		if err != nil {
			t.Fatal(err)
		}
		verify := func(fail bool) {
			var d, got ImageDelta
			out := SplitOutput{Write: func(block []byte) error {
				if len(block) > imageBlock {
					t.Fatal("unbounded block", len(block))
				}
				if fail && len(got) > 1<<20 {
					return os.ErrClosed
				}
				got = append(got, block...)
				return nil
			}}
			end, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &out)
			if fail {
				if err != os.ErrClosed {
					t.Fatal(err)
				}
				return
			}
			if err != nil || end != want {
				t.Fatal(err, end, want)
			}
			at := 0
			for len(got) > 0 {
				name, off, _, raw, err := got.Take()
				if err != nil || string(name) != "items" || off != dst.FileOffset()+uint64(at) || !bytes.Equal(raw, expected[at:at+len(raw)]) {
					t.Fatal(delta, at, err)
				}
				at += len(raw)
			}
			if at != len(expected) {
				t.Fatal(at, len(expected))
			}
		}
		verify(true)
		verify(false)
		if runtime.GOOS == "windows" {
			continue
		}
		g := r.LiveEndGeneration()
		s.Capture(r, g)
		if err := r.Recycle(g+1, false); err != nil {
			t.Fatal(err)
		}
		s.Confirm(r, g+1)
		wrapImageSpill(t, s)
		verify(false)
		off := (int64(s.head) + (2 << 20)) % splitSpillBytes
		if _, err := s.file.WriteAt([]byte{0}, off); err != nil {
			t.Fatal(err)
		}
		var d ImageDelta
		out := SplitOutput{Write: func([]byte) error { return nil }}
		if _, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &out); err == nil {
			t.Fatal("corrupt large row accepted")
		}
	}
}

func TestLargeRowHeaderParity(t *testing.T) {
	_, r, p := largeSplitFixture(t, 2<<20)
	var d ImageDelta
	if err := r.AppendImage(&d, "items", p); err != nil {
		t.Fatal(err)
	}
	_, _, _, raw, err := d.Take()
	if err != nil {
		t.Fatal(err)
	}
	raw = raw[RecoveryJournalMinSectorSize:]
	n, ok := imageRecordSize(raw, p.Header.SectorSize)
	if !ok {
		t.Fatal("missing record")
	}
	raw = raw[:n]
	// Recompute the checksum after each malformed header so the regular
	// scanner reaches semantic validation.
	for _, at := range []int{0, 4, 6, 8, 24, 32, 34, 36, 40} {
		raw[at] ^= 1
		rewriteBatchGeneration(raw, p.Generation+2)
		if _, _, err := scanRecoveryRecord(raw, p.Header.SectorSize, p.Sequence+1, nil, true); err == nil {
			t.Fatal("scanner accepted", at)
		}
		var entries splitEntries
		if entries.begin(raw, n, p.Header.SectorSize, p.Generation+1, p.Sequence+1) && entries.consume(nil, make([]byte, imageBlock), raw[entries.start:entries.body], 0) == nil && entries.complete() {
			t.Fatal("stream accepted", at)
		}
		raw[at] ^= 1
	}
}

func largeBatchFixture(t testing.TB, conditional bool) (*ImageSplit, *RecoveryJournal, RecoveryPosition, TxnMarkerHeader, ImageDelta) {
	s, r, p := largeSplitFixture(t, 10)
	// Split an entry header across blocks and compare keys longer than a block.
	entries := []RecoveryBatchEntry{
		{Kind: RecoveryRecordKindPut, Key: []byte("a"), Value: make([]byte, imageBlock-49)},
		{Kind: RecoveryRecordKindPut, Key: append(bytes.Repeat([]byte("b"), imageBlock+15), 1), Value: make([]byte, 1<<20)},
		{Kind: RecoveryRecordKindPut, Key: append(bytes.Repeat([]byte("b"), imageBlock+15), 2), Value: make([]byte, 600<<10)},
		{Kind: RecoveryRecordKindPut, Key: []byte("c")},
	}
	var marker TxnMarkerHeader
	var seed ImageDelta
	g := r.LiveEndGeneration() + 1
	if conditional {
		marker = TxnMarkerHeader{MarkerID: [16]byte{9}, Epoch: 1}
		if _, err := r.AppendConditionalBatch(g, marker.MarkerID, 1, 1, entries); err != nil {
			t.Fatal(err)
		}
		raw := make([]byte, 8192)
		n, err := encodeTxnDecisionRecord(raw, 1, 1, []TxnTableRef{{StoreID: p.Header.StoreID, JournalID: p.Header.JournalID, PreparedGeneration: g}})
		if err != nil {
			t.Fatal(err)
		}
		buf, err := seed.reserve("txn.vtm", txnMarkerRegionStart, 0, uint64(n))
		if err != nil {
			t.Fatal(err)
		}
		copy(buf, raw[:n])
	} else if _, err := r.AppendBatch(g, entries); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(false); err != nil {
		t.Fatal(err)
	}
	return s, r, p, marker, seed
}

func BenchmarkLargeBatchReplay(b *testing.B) {
	for _, conditional := range []bool{false, true} {
		name := "ordinary"
		if conditional {
			name = "conditional"
		}
		b.Run(name, func(b *testing.B) {
			s, r, p, m, seed := largeBatchFixture(b, conditional)
			dst := p
			dst.Generation++
			d := ImageDelta(bytes.Clone(seed))
			out := SplitOutput{Write: func([]byte) error { return nil }}
			if _, err := s.AppendTo(&d, r, "items", p, dst, m, &out); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				copy(d, seed)
				out.Size = 0
				if _, err := s.AppendTo(&d, r, "items", p, dst, m, &out); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(out.Size), "WAL-B/op")
		})
	}
}

func TestLargeBatchReplay(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		s, r, p, m, seed := largeBatchFixture(t, conditional)
		dst := p
		dst.Generation++
		reference := ImageDelta(bytes.Clone(seed))
		want, err := s.Append(&reference, r, "items", p, dst, m)
		if err != nil {
			t.Fatal(err)
		}
		tail := reference[len(seed):]
		_, _, _, expected, err := tail.Take()
		if err != nil {
			t.Fatal(err)
		}
		verify := func() {
			t.Helper()
			var got ImageDelta
			d := ImageDelta(bytes.Clone(seed))
			var measure SplitOutput
			if _, err := s.AppendTo(&d, r, "items", p, dst, m, &measure); err != nil || !bytes.Equal(d, reference[:len(seed)]) {
				t.Fatal("sizing decision", err)
			}
			copy(d, seed)
			out := SplitOutput{Write: func(block []byte) error {
				if len(block) > imageBlock {
					t.Fatal("oversized write", len(block))
				}
				got = append(got, block...)
				return nil
			}}
			end, err := s.AppendTo(&d, r, "items", p, dst, m, &out)
			if err != nil || end != want || out.Size != measure.Size || !bytes.Equal(d, reference[:len(seed)]) {
				t.Fatal("replay", err, end, want)
			}
			at := 0
			for len(got) > 0 {
				name, off, _, raw, err := got.Take()
				if err != nil || string(name) != "items" || off != dst.FileOffset()+uint64(at) || !bytes.Equal(raw, expected[at:at+len(raw)]) {
					t.Fatal(at, err)
				}
				at += len(raw)
			}
			if at != len(expected) {
				t.Fatal(at)
			}
		}
		verify()
		discard := SplitOutput{Write: func([]byte) error { return nil }}
		if conditional {
			var missing ImageDelta
			if _, err := s.AppendTo(&missing, r, "items", p, dst, m, &discard); err == nil {
				t.Fatal("accepted missing decision")
			}
			if runtime.GOOS != "windows" {
				g := r.LiveEndGeneration()
				s.Capture(r, g)
				if err := r.Recycle(g+1, false); err != nil {
					t.Fatal(err)
				}
				s.Confirm(r, g+1)
				wrapImageSpill(t, s)
				verify()
			}
			continue
		}
		// The last byte distinguishes two keys with a common prefix over 64 KiB.
		const start = 3 * RecoveryJournalMinSectorSize
		batch := expected[start:]
		rec, _, err := scanRecoveryRecord(batch, p.Header.SectorSize, p.Sequence+3, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		wireKind := binary.LittleEndian.Uint16(batch[4:6])
		key := rec.Entries[2].Key
		for _, last := range []byte{1, 0} {
			key[len(key)-1] = last
			out := batch
			if wireKind == recoveryRecordKindCompressedBatch {
				rawPadded := RecoveryJournalRecordPrefixSize + RecoveryJournalRecordTrailerSize
				for _, e := range rec.Entries {
					rawPadded += RecoveryBatchEntryHeaderSize + len(e.Key) + len(e.Value)
				}
				rawPadded = (rawPadded + int(p.Header.SectorSize) - 1) &^ (int(p.Header.SectorSize) - 1)
				body, _, _, compPadded, ok := encodeVJWBatchBody(rec.Entries, p.Header.SectorSize, rawPadded, nil, nil)
				if !ok {
					t.Fatal("failed to re-encode compressed batch")
				}
				out = make([]byte, compPadded)
				if _, err := encodeRecoveryCompressedBatchRecord(out, p.Header.SectorSize, wireKind, rec.Sequence, r.LiveEndGeneration(), uint32(len(rec.Entries)), body, compPadded); err != nil {
					t.Fatal(err)
				}
				r.cursor = start + uint64(len(out))
			} else {
				rewriteBatchGeneration(out, r.LiveEndGeneration())
			}
			if _, err := r.file.WriteAt(out, int64(p.FileOffset()+start)); err != nil {
				t.Fatal(err)
			}
			var d ImageDelta
			if _, err := s.AppendTo(&d, r, "items", p, dst, m, &discard); err == nil {
				t.Fatal("accepted duplicate or descending key", last)
			}
		}
	}
}

func BenchmarkConditionalCut(b *testing.B) {
	for _, replay := range []bool{false, true} {
		name := "size"
		if replay {
			name = "size-and-replay"
		}
		b.Run(name, func(b *testing.B) {
			s, r, p, m, seed := largeBatchFixture(b, true)
			dst := p
			dst.Generation++
			d := ImageDelta(bytes.Clone(seed))
			out := SplitOutput{Write: func([]byte) error { return nil }}
			if _, err := s.AppendTo(&d, r, "items", p, dst, m, &out); err != nil {
				b.Fatal(err)
			}
			size := out.Size
			b.ReportAllocs()
			for b.Loop() {
				copy(d, seed)
				var measure SplitOutput
				if _, err := s.AppendTo(&d, r, "items", p, dst, m, &measure); err != nil || measure.Size != size {
					b.Fatal(err, measure.Size)
				}
				if replay {
					copy(d, seed)
					out.Size = 0
					if _, err := s.AppendTo(&d, r, "items", p, dst, m, &out); err != nil || out.Size != size {
						b.Fatal(err, out.Size)
					}
				}
			}
		})
	}
}

func TestConditionalSizingDefersPayloadValidation(t *testing.T) {
	s, r, p, marker, seed := largeBatchFixture(t, true)
	dst := p
	dst.Generation++
	// Damage the value beyond the first read window. Sizing can propose
	// a decision, but replay cannot bind it until the source CRC passes.
	if _, err := r.file.WriteAt([]byte{1}, int64(p.FileOffset())+1<<20); err != nil {
		t.Fatal(err)
	}
	d := ImageDelta(bytes.Clone(seed))
	var measure SplitOutput
	if _, err := s.AppendTo(&d, r, "items", p, dst, marker, &measure); err != nil || bytes.Equal(d, seed) {
		t.Fatal("missing provisional decision", err)
	}
	copy(d, seed)
	out := SplitOutput{Write: func([]byte) error { return nil }}
	if _, err := s.AppendTo(&d, r, "items", p, dst, marker, &out); err == nil || !bytes.Equal(d, seed) || out.Size == 0 || out.Size >= measure.Size {
		t.Fatal("corrupt prepare", err, out.Size, measure.Size)
	}
	marker.Epoch++
	if _, err := s.AppendTo(&d, r, "items", p, dst, marker, &measure); err == nil {
		t.Fatal("accepted wrong marker epoch")
	}
}
