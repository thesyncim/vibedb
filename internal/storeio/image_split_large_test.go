package storeio

import (
	"bytes"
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
		if _, err = r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: bytes.Repeat([]byte{7}, n)}}); err != nil {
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
		if largeRowBody(raw, n, p.Generation+1, p.Sequence+1) != 0 {
			t.Fatal("stream accepted", at)
		}
		raw[at] ^= 1
	}
}
