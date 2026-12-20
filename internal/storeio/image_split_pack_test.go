package storeio

import (
	"bytes"
	"math/rand/v2"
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
	for pass := range 3 {
		for range 4 {
			if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: make([]byte, 48<<10)}}); err != nil {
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
	for _, mode := range []string{"memory", "spill"} {
		t.Run(mode, func(t *testing.T) {
			s, r, p := splitPackFixture(t, mode == "spill")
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
				if err := s.file.Truncate(int64(s.tail - 1)); err != nil {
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
