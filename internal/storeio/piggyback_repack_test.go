package storeio

import (
	"errors"
	"math/rand"
	"slices"
	"testing"
	"time"
)

func TestPiggybackRepackWorstFirstAndCoalesce(t *testing.T) {
	const target = 16 << 10
	r := NewPiggybackRepacker(RepackConfig{
		MinBloatPct:         5,
		CoalesceFillPct:     35,
		MaxLeavesPerStep:    1,
		MaxCoalescesPerStep: 1,
	}, 8)

	s0, err := r.AddLeaf(100, target, 12000, 1000) // ~7.7% bloat
	if err != nil {
		t.Fatal(err)
	}
	s1, err := r.AddLeaf(101, target, 4000, 12000) // 75% bloat (worst)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := r.AddLeaf(102, target, 3000, 0) // 18.3% fill (under-filled)
	if err != nil {
		t.Fatal(err)
	}
	s3, err := r.AddLeaf(103, target, 2500, 0) // 15.3% fill (under-filled neighbor)
	if err != nil {
		t.Fatal(err)
	}

	worst, live, dead := r.WorstLeaf()
	if worst != s1 || live != 4000 || dead != 12000 {
		t.Fatalf("WorstLeaf = (%d, %d, %d), want (%d, 4000, 12000)", worst, live, dead, s1)
	}

	var repacked []uint64
	var coalesced [][2]uint64
	st, err := r.StepRepackInto(
		16<<10,
		func(id uint64) (uint32, error) {
			repacked = append(repacked, id)
			return 4000, nil
		},
		func(leftID, rightID uint64) (uint32, error) {
			coalesced = append(coalesced, [2]uint64{leftID, rightID})
			return 5500, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if st.LeavesRepacked != 1 || !slices.Equal(repacked, []uint64{101}) {
		t.Fatalf("expected leaf 101 repacked, got stats=%+v ids=%v", st, repacked)
	}
	if st.PairsCoalesced != 1 || len(coalesced) != 1 || coalesced[0] != [2]uint64{101, 102} {
		t.Fatalf("expected pair [101,102] coalesced, got stats=%+v pairs=%v", st, coalesced)
	}
	if r.LiveLeaves() != 3 {
		t.Fatalf("LiveLeaves = %d, want 3", r.LiveLeaves())
	}
	if l, d, ok := r.LeafBytes(s0); !ok || l != 12000 || d != 1000 {
		t.Fatalf("leaf s0 mutated unexpectedly: (%d, %d, %v)", l, d, ok)
	}
	if l, d, ok := r.LeafBytes(s1); !ok || l != 5500 || d != 0 {
		t.Fatalf("coalesced leaf s1 = (%d, %d, %v), want (5500, 0, true)", l, d, ok)
	}
	if _, _, ok := r.LeafBytes(s2); ok {
		t.Fatal("coalesced-away leaf s2 must be dead")
	}
	if l, d, ok := r.LeafBytes(s3); !ok || l != 2500 || d != 0 {
		t.Fatalf("leaf s3 mutated unexpectedly: (%d, %d, %v)", l, d, ok)
	}

	// Empty dead leaf drops instantly with 0 bytes copied.
	sEmpty, err := r.AddLeaf(104, target, 500, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RecordDelete(sEmpty, 500); err != nil {
		t.Fatal(err)
	}
	st2, err := r.StepRepackInto(0, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st2.LeavesDropped != 1 || st2.BytesCopied != 0 || st2.BytesReclaimed != 500 {
		t.Fatalf("empty dead leaf drop stats = %+v, want dropped=1 copied=0 reclaimed=500", st2)
	}
}

func TestPiggybackRepackChurn100kSpaceAmpAndLatency(t *testing.T) {
	// Continuous 100,000-op churn: 50% deletes (paired with replacements to keep
	// live dataset steady) + 50% overwrites across 64 leaves, strictly zero
	// background goroutines.
	const (
		numLeaves   = 64
		targetBytes = uint32(16 << 10)
		rowBytes    = uint32(128)
		rowsPerLeaf = int(targetBytes / rowBytes)
		totalOps    = 100_000
		flushEvery  = 16
	)
	r := NewPiggybackRepacker(RepackConfig{
		MinBloatPct:         5,
		CoalesceFillPct:     35,
		MaxLeavesPerStep:    2,
		MaxCoalescesPerStep: 1,
	}, numLeaves)

	slots := make([]int32, numLeaves)
	for i := range numLeaves {
		s, err := r.AddLeaf(uint64(i+1), targetBytes, uint32(rowsPerLeaf)*rowBytes, 0)
		if err != nil {
			t.Fatal(err)
		}
		slots[i] = s
	}

	rng := rand.New(rand.NewSource(20261223))
	stepDurs := make([]time.Duration, 0, totalOps/flushEvery+1)
	var maxSpaceAmp float64

	// Reusable leaf payload for realistic gather-compact cost measurement.
	payload := make([]int64, rowsPerLeaf)
	liveMask := make([]uint64, (rowsPerLeaf+63)/64)
	for i := range liveMask {
		liveMask[i] = ^uint64(0)
	}
	compactDst := make([]int64, 0, rowsPerLeaf)

	for op := range totalOps {
		idx := rng.Intn(numLeaves)
		slot := slots[idx]
		live, _, ok := r.LeafBytes(slot)
		if !ok {
			continue
		}
		if op&1 == 0 {
			// Delete one row and re-insert one replacement row in an alive
			// leaf so live dataset stays steady while generating tombstones.
			if live >= rowBytes {
				if err := r.RecordDelete(slot, rowBytes); err != nil {
					t.Fatal(err)
				}
				dstSlot := slot
				for range 8 {
					cand := slots[rng.Intn(numLeaves)]
					if _, _, alive := r.LeafBytes(cand); alive {
						dstSlot = cand
						break
					}
				}
				if err := r.RecordInsert(dstSlot, rowBytes); err != nil {
					t.Fatal(err)
				}
			}
		} else {
			// Overwrite one live row in place.
			if live >= rowBytes {
				if err := r.RecordOverwrite(slot, rowBytes, rowBytes); err != nil {
					t.Fatal(err)
				}
			}
		}
		if (op+1)%flushEvery == 0 {
			t0 := time.Now()
			if _, err := r.StepRepackInto(
				targetBytes*2,
				func(leafID uint64) (uint32, error) {
					compactDst = GatherCompactMaskInto(payload, liveMask, compactDst)
					l, _, ok := r.LeafBytes(slots[leafID-1])
					if !ok {
						return 0, errors.New("leaf not alive")
					}
					return l, nil
				},
				nil,
			); err != nil {
				t.Fatal(err)
			}
			stepDurs = append(stepDurs, time.Since(t0))
			if sa := r.SpaceAmplification(); sa > maxSpaceAmp {
				maxSpaceAmp = sa
			}
		}
	}

	finalAmp := r.SpaceAmplification()
	slices.Sort(stepDurs)
	p50 := stepDurs[len(stepDurs)/2]
	p99 := stepDurs[(len(stepDurs)*99)/100]
	t.Logf("100k churn: finalSpaceAmp=%.4fx maxSpaceAmp=%.4fx live=%d dead=%d step_p50=%v step_p99=%v",
		finalAmp, maxSpaceAmp, r.TotalLiveBytes(), r.TotalDeadBytes(), p50, p99)

	if finalAmp > 1.10 {
		t.Fatalf("steady-state space amplification %.4fx exceeds 1.10x cap", finalAmp)
	}
	if maxSpaceAmp > 1.10 {
		t.Fatalf("peak space amplification %.4fx exceeds 1.10x cap", maxSpaceAmp)
	}
}

func TestPiggybackRepackCodecAndFailClosed(t *testing.T) {
	r := NewPiggybackRepacker(RepackConfig{MinBloatPct: 7, CoalesceFillPct: 30}, 4)
	if _, err := r.AddLeaf(1, 4096, 3000, 500); err != nil {
		t.Fatal(err)
	}
	if _, err := r.AddLeaf(2, 4096, 2000, 1000); err != nil {
		t.Fatal(err)
	}
	raw, err := r.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	var decoded PiggybackRepacker
	if err := UnmarshalRepackerInto(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.LiveLeaves() != 2 || decoded.TotalLiveBytes() != 5000 || decoded.TotalDeadBytes() != 1500 {
		t.Fatalf("decoded totals mismatch: leaves=%d live=%d dead=%d",
			decoded.LiveLeaves(), decoded.TotalLiveBytes(), decoded.TotalDeadBytes())
	}

	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"bad_version", func(b []byte) []byte { b[4] = 99; return b }},
		{"bad_reserved", func(b []byte) []byte { b[7] = 1; return b }},
		{"bad_crc", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"trailing_byte", func(b []byte) []byte { return append(b, 0) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), raw...)
			buf = tc.edit(buf)
			if err := UnmarshalRepackerInto(buf, &decoded); !errors.Is(err, ErrRepackCorrupt) {
				t.Fatalf("case %s: err = %v, want ErrRepackCorrupt", tc.name, err)
			}
		})
	}

	// Bounds checks fail closed.
	if err := r.RecordDelete(0, 99999); !errors.Is(err, ErrRepackBounds) {
		t.Fatalf("expected ErrRepackBounds on delete underflow, got %v", err)
	}
	if err := r.RecordOverwrite(99, 1, 1); !errors.Is(err, ErrRepackBounds) {
		t.Fatalf("expected ErrRepackBounds on invalid slot, got %v", err)
	}
}

func TestPiggybackRepackZeroAllocsWarm(t *testing.T) {
	const target = 16 << 10
	r := NewPiggybackRepacker(RepackConfig{MinBloatPct: 5, CoalesceFillPct: 35, MaxLeavesPerStep: 1}, 16)
	slots := make([]int32, 16)
	for i := range slots {
		s, err := r.AddLeaf(uint64(i+1), target, target, 0)
		if err != nil {
			t.Fatal(err)
		}
		slots[i] = s
	}
	raw, err := r.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	encBuf := make([]byte, 0, len(raw)+32)
	var decoded PiggybackRepacker
	_ = UnmarshalRepackerInto(raw, &decoded)

	if err := r.RecordOverwrite(slots[0], 1024, 1024); err != nil {
		t.Fatal(err)
	}
	if _, err := r.StepRepackInto(target, nil, nil); err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(200, func() {
		if err := r.RecordOverwrite(slots[0], 1024, 1024); err != nil {
			t.Fatal(err)
		}
		if _, err := r.StepRepackInto(target, nil, nil); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("RecordOverwrite+StepRepackInto allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		var mErr error
		encBuf, mErr = r.MarshalAppend(encBuf[:0])
		if mErr != nil {
			t.Fatal(mErr)
		}
	}); a != 0 {
		t.Fatalf("MarshalAppend allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		if uErr := UnmarshalRepackerInto(raw, &decoded); uErr != nil {
			t.Fatal(uErr)
		}
	}); a != 0 {
		t.Fatalf("UnmarshalRepackerInto allocs = %.2f, want 0", a)
	}
}

func BenchmarkPiggybackStepRepack(b *testing.B) {
	const (
		numLeaves = 256
		target    = 16 << 10
	)
	r := NewPiggybackRepacker(RepackConfig{MinBloatPct: 5, CoalesceFillPct: 35, MaxLeavesPerStep: 1}, numLeaves)
	for i := range numLeaves {
		if _, err := r.AddLeaf(uint64(i+1), target, target, 0); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		slot := int32(i % numLeaves)
		if err := r.RecordOverwrite(slot, 1024, 1024); err != nil {
			b.Fatal(err)
		}
		if _, err := r.StepRepackInto(target, nil, nil); err != nil {
			b.Fatal(err)
		}
	}
}
