package storeio

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

func buildTestPosting(t testing.TB, ids []uint32) ([]byte, RoaringView) {
	t.Helper()
	var sc RoaringScratch
	raw, err := BuildVRP1Into(nil, ids, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var v RoaringView
	if err := OpenVRP1Into(raw, &v); err != nil {
		t.Fatalf("OpenVRP1Into failed: %v", err)
	}
	return raw, v
}

func makeContainerKindIDs(kind RoaringKind, key uint16, seed uint64) []uint32 {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	high := uint32(key) << 16
	switch kind {
	case RoaringRun:
		var out []uint32
		pos := 10
		for range 12 {
			ln := 500 + rng.IntN(1000)
			if pos+ln > 65500 {
				break
			}
			for j := range ln {
				out = append(out, high|uint32(pos+j))
			}
			pos += ln + 100 + rng.IntN(500)
		}
		return out
	case RoaringArray:
		m := make(map[uint16]struct{}, 16)
		for len(m) < 16 {
			m[uint16(rng.IntN(65536))] = struct{}{}
		}
		out := make([]uint32, 0, len(m))
		for k := range m {
			out = append(out, high|uint32(k))
		}
		slices.Sort(out)
		return out
	case RoaringEliasFano:
		m := make(map[uint16]struct{}, 650)
		for len(m) < 650 {
			m[uint16(rng.IntN(65536))] = struct{}{}
		}
		out := make([]uint32, 0, len(m))
		for k := range m {
			out = append(out, high|uint32(k))
		}
		slices.Sort(out)
		return out
	case RoaringBitmap:
		var out []uint32
		for i := range 65536 {
			if rng.IntN(4) == 0 {
				out = append(out, high|uint32(i))
			}
		}
		return out
	}
	return nil
}

func refSetAnd(a, b []uint32) []uint32 {
	var out []uint32
	ia, ib := 0, 0
	for ia < len(a) && ib < len(b) {
		if a[ia] < b[ib] {
			ia++
		} else if b[ib] < a[ia] {
			ib++
		} else {
			out = append(out, a[ia])
			ia++
			ib++
		}
	}
	return out
}

func refSetOr(a, b []uint32) []uint32 {
	out := make([]uint32, 0, len(a)+len(b))
	ia, ib := 0, 0
	for ia < len(a) || ib < len(b) {
		if ib >= len(b) || (ia < len(a) && a[ia] < b[ib]) {
			out = append(out, a[ia])
			ia++
		} else if ia >= len(a) || b[ib] < a[ia] {
			out = append(out, b[ib])
			ib++
		} else {
			out = append(out, a[ia])
			ia++
			ib++
		}
	}
	return out
}

func refSetAndNot(a, b []uint32) []uint32 {
	var out []uint32
	ib := 0
	for _, va := range a {
		for ib < len(b) && b[ib] < va {
			ib++
		}
		if ib >= len(b) || b[ib] != va {
			out = append(out, va)
		}
	}
	return out
}

func TestRoaringPostingsAllPairsAndOps(t *testing.T) {
	kinds := []RoaringKind{RoaringArray, RoaringBitmap, RoaringRun, RoaringEliasFano}
	kindNames := []string{"Array", "Bitmap", "Run", "EF"}
	var sc RoaringScratch

	for i, ka := range kinds {
		idsA := append(makeContainerKindIDs(ka, 0, uint64(100+i)), makeContainerKindIDs(ka, 2, uint64(200+i))...)
		_, va := buildTestPosting(t, idsA)
		if va.ContainerKind(0) != ka || va.Count() != uint64(len(idsA)) {
			t.Fatalf("A kind=%v got %v count=%d want %d", ka, va.ContainerKind(0), va.Count(), len(idsA))
		}
		// Check Contains (present + absent).
		for _, id := range idsA {
			if !va.Contains(id) {
				t.Fatalf("A(%s) missing id %d", kindNames[i], id)
			}
		}
		if va.Contains(1<<16 | 7) {
			t.Fatalf("A(%s) false positive on empty chunk", kindNames[i])
		}
		// Check AppendIDsInto round-trip.
		gotAll := va.AppendIDsInto(nil)
		if !slices.Equal(gotAll, idsA) {
			t.Fatalf("A(%s) AppendIDsInto mismatch", kindNames[i])
		}

		for j, kb := range kinds {
			idsB := append(makeContainerKindIDs(kb, 0, uint64(300+j)), makeContainerKindIDs(kb, 3, uint64(400+j))...)
			_, vb := buildTestPosting(t, idsB)
			if vb.ContainerKind(0) != kb {
				t.Fatalf("B kind=%v got %v", kb, vb.ContainerKind(0))
			}

			t.Run(kindNames[i]+"x"+kindNames[j], func(t *testing.T) {
				wantAnd := refSetAnd(idsA, idsB)
				wantOr := refSetOr(idsA, idsB)
				wantAndNot := refSetAndNot(idsA, idsB)

				if got := CountAnd(&va, &vb); got != uint64(len(wantAnd)) {
					t.Fatalf("CountAnd=%d want %d", got, len(wantAnd))
				}

				rawAnd, err := AndInto(nil, &va, &vb, &sc)
				if err != nil {
					t.Fatal(err)
				}
				var vAnd RoaringView
				if err := OpenVRP1Into(rawAnd, &vAnd); err != nil {
					t.Fatalf("Open And: %v", err)
				}
				if got := vAnd.AppendIDsInto(nil); !slices.Equal(got, wantAnd) {
					t.Fatalf("And mismatch: got %d want %d", len(got), len(wantAnd))
				}

				rawOr, err := OrInto(nil, &va, &vb, &sc)
				if err != nil {
					t.Fatal(err)
				}
				var vOr RoaringView
				if err := OpenVRP1Into(rawOr, &vOr); err != nil {
					t.Fatalf("Open Or: %v", err)
				}
				if got := vOr.AppendIDsInto(nil); !slices.Equal(got, wantOr) {
					t.Fatalf("Or mismatch: got %d want %d", len(got), len(wantOr))
				}

				rawSub, err := AndNotInto(nil, &va, &vb, &sc)
				if err != nil {
					t.Fatal(err)
				}
				var vSub RoaringView
				if err := OpenVRP1Into(rawSub, &vSub); err != nil {
					t.Fatalf("Open AndNot: %v", err)
				}
				if got := vSub.AppendIDsInto(nil); !slices.Equal(got, wantAndNot) {
					t.Fatalf("AndNot mismatch: got %d want %d", len(got), len(wantAndNot))
				}
			})
		}
	}

	// Verify SIMD bitmap kernels exactly match scalar on all ops.
	bmpA := make([]byte, vrpBmpBytes)
	bmpB := make([]byte, vrpBmpBytes)
	rng := rand.New(rand.NewPCG(7, 13))
	for i := range bmpA {
		bmpA[i] = byte(rng.UintN(256))
		bmpB[i] = byte(rng.UintN(256))
	}
	if rpBitmapPopCount(bmpA) != rpBitmapPopCountScalar(bmpA) {
		t.Fatal("rpBitmapPopCount != scalar")
	}
	if rpBitmapAndCount(bmpA, bmpB) != rpBitmapAndCountScalar(bmpA, bmpB) {
		t.Fatal("rpBitmapAndCount != scalar")
	}
	d1, d2 := make([]byte, vrpBmpBytes), make([]byte, vrpBmpBytes)
	if rpBitmapAndInto(d1, bmpA, bmpB) != rpBitmapAndIntoScalar(d2, bmpA, bmpB) || !bytes.Equal(d1, d2) {
		t.Fatal("rpBitmapAndInto != scalar")
	}
	if rpBitmapOrInto(d1, bmpA, bmpB) != rpBitmapOrIntoScalar(d2, bmpA, bmpB) || !bytes.Equal(d1, d2) {
		t.Fatal("rpBitmapOrInto != scalar")
	}
	if rpBitmapAndNotInto(d1, bmpA, bmpB) != rpBitmapAndNotIntoScalar(d2, bmpA, bmpB) || !bytes.Equal(d1, d2) {
		t.Fatal("rpBitmapAndNotInto != scalar")
	}
	// All-ones 65,536-bit boundary check (guarantees zero uint8/uint16 accumulator overflow).
	allOnes := bytes.Repeat([]byte{0xff}, vrpBmpBytes)
	if got := rpBitmapPopCount(allOnes); got != 65536 {
		t.Fatalf("all-ones popcount=%d want 65536", got)
	}
	if got := rpBitmapAndCount(allOnes, allOnes); got != 65536 {
		t.Fatalf("all-ones andcount=%d want 65536", got)
	}
	if got := rpBitmapAndInto(d1, allOnes, allOnes); got != 65536 {
		t.Fatalf("all-ones andinto=%d want 65536", got)
	}
	if got := rpBitmapOrInto(d1, allOnes, allOnes); got != 65536 {
		t.Fatalf("all-ones orinto=%d want 65536", got)
	}
	if got := rpBitmapAndNotInto(d1, allOnes, bmpA); got != 65536-rpBitmapPopCountScalar(bmpA) {
		t.Fatalf("all-ones andnotinto=%d want %d", got, 65536-rpBitmapPopCountScalar(bmpA))
	}
}

func TestRoaringPostingsFailClosed(t *testing.T) {
	// Empty posting list round-trip.
	emptyRaw, emptyV := buildTestPosting(t, nil)
	if emptyV.Count() != 0 || emptyV.Chunks() != 0 || emptyV.Contains(0) {
		t.Fatalf("empty posting invalid: count=%d chunks=%d", emptyV.Count(), emptyV.Chunks())
	}
	// Duplicates deduplicated cleanly; unsorted rejected.
	var sc RoaringScratch
	dupRaw, err := BuildVRP1Into(nil, []uint32{5, 5, 10, 10, 10, 65536, 65536}, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var dupV RoaringView
	if err := OpenVRP1Into(dupRaw, &dupV); err != nil || dupV.Count() != 3 {
		t.Fatalf("dup open err=%v count=%d", err, dupV.Count())
	}
	if _, err := BuildVRP1Into(nil, []uint32{10, 5}, &sc); err == nil {
		t.Fatal("accepted unsorted input")
	}

	// Truncations and bit flips fail closed.
	ids := makeContainerKindIDs(RoaringRun, 0, 1)
	raw, _ := buildTestPosting(t, ids)
	var v RoaringView
	for i := range len(raw) {
		if err := OpenVRP1Into(raw[:i], &v); !errors.Is(err, ErrVRP1Corrupt) {
			t.Fatalf("trunc %d: %v", i, err)
		}
	}
	for _, pos := range []int{0, 4, 8, 12, 20, 22, len(raw) - 5, len(raw) - 1} {
		bad := bytes.Clone(raw)
		bad[pos] ^= 1
		if err := OpenVRP1Into(bad, &v); !errors.Is(err, ErrVRP1Corrupt) {
			t.Fatalf("flip %d: %v", pos, err)
		}
	}
	_ = emptyRaw
}

func TestRoaringPostingsZeroAllocs(t *testing.T) {
	idsA := append(makeContainerKindIDs(RoaringRun, 0, 1), makeContainerKindIDs(RoaringBitmap, 1, 2)...)
	idsA = append(idsA, makeContainerKindIDs(RoaringArray, 2, 3)...)
	idsA = append(idsA, makeContainerKindIDs(RoaringEliasFano, 3, 7)...)
	idsB := append(makeContainerKindIDs(RoaringRun, 0, 4), makeContainerKindIDs(RoaringBitmap, 1, 5)...)
	idsB = append(idsB, makeContainerKindIDs(RoaringArray, 2, 6)...)
	idsB = append(idsB, makeContainerKindIDs(RoaringEliasFano, 3, 8)...)

	var sc RoaringScratch
	bufA := make([]byte, 0, 64<<10)
	bufB := make([]byte, 0, 64<<10)
	outBuf := make([]byte, 0, 64<<10)
	idsOut := make([]uint32, 0, len(idsA)+len(idsB))
	var vA, vB RoaringView
	var err error

	// Warm buffers & scratch.
	bufA, err = BuildVRP1Into(bufA[:0], idsA, &sc)
	if err != nil {
		t.Fatal(err)
	}
	bufB, err = BuildVRP1Into(bufB[:0], idsB, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := OpenVRP1Into(bufA, &vA); err != nil {
		t.Fatal(err)
	}
	if err := OpenVRP1Into(bufB, &vB); err != nil {
		t.Fatal(err)
	}
	outBuf, _ = AndInto(outBuf[:0], &vA, &vB, &sc)
	outBuf, _ = OrInto(outBuf[:0], &vA, &vB, &sc)
	outBuf, _ = AndNotInto(outBuf[:0], &vA, &vB, &sc)
	idsOut = vA.AppendIDsInto(idsOut[:0])

	checks := []struct {
		name string
		fn   func()
	}{
		{"BuildVRP1Into", func() { bufA, _ = BuildVRP1Into(bufA[:0], idsA, &sc) }},
		{"OpenVRP1Into", func() { _ = OpenVRP1Into(bufA, &vA) }},
		{"Contains", func() { _ = vA.Contains(idsA[len(idsA)/2]) }},
		{"CountAnd", func() { _ = CountAnd(&vA, &vB) }},
		{"AndInto", func() { outBuf, _ = AndInto(outBuf[:0], &vA, &vB, &sc) }},
		{"OrInto", func() { outBuf, _ = OrInto(outBuf[:0], &vA, &vB, &sc) }},
		{"AndNotInto", func() { outBuf, _ = AndNotInto(outBuf[:0], &vA, &vB, &sc) }},
		{"AppendIDsInto", func() { idsOut = vA.AppendIDsInto(idsOut[:0]) }},
	}
	for _, c := range checks {
		if a := testing.AllocsPerRun(50, c.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func FuzzRoaringPostings(f *testing.F) {
	ids := makeContainerKindIDs(RoaringRun, 0, 1)
	raw, _ := BuildVRP1Into(nil, ids, nil)
	f.Add(raw, uint32(100))
	f.Add([]byte{1, 2, 3}, uint32(0))
	f.Fuzz(func(t *testing.T, data []byte, probe uint32) {
		var v RoaringView
		if err := OpenVRP1Into(data, &v); err == nil {
			_ = v.Contains(probe)
			if v.Count() < 10000 {
				var sc RoaringScratch
				_, _ = AndInto(nil, &v, &v, &sc)
			}
		}
	})
}

func encodeVarintDelta(ids []uint32) []byte {
	out := make([]byte, 0, len(ids)*2)
	var prev uint32
	for i, id := range ids {
		d := id
		if i > 0 {
			d = id - prev
		}
		out = binary.AppendUvarint(out, uint64(d))
		prev = id
	}
	return out
}

func varintDeltaAndCount(a, b []byte) uint64 {
	var cnt uint64
	pa, pb := 0, 0
	var va, vb uint32
	var hasA, hasB bool
	for {
		if !hasA {
			if pa >= len(a) {
				break
			}
			d, n := binary.Uvarint(a[pa:])
			pa += n
			va += uint32(d)
			hasA = true
		}
		if !hasB {
			if pb >= len(b) {
				break
			}
			d, n := binary.Uvarint(b[pb:])
			pb += n
			vb += uint32(d)
			hasB = true
		}
		if va < vb {
			hasA = false
		} else if vb < va {
			hasB = false
		} else {
			cnt++
			hasA, hasB = false, false
		}
	}
	return cnt
}

func rpFlateSize(b []byte) int {
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Len()
}

func makeRoaringCorpora() []struct {
	name string
	idsA []uint32
	idsB []uint32
} {
	const N = 1_000_000
	// 1. contiguous_bulk (500k contiguous docs)
	cA := make([]uint32, 500_000)
	cB := make([]uint32, 500_000)
	for i := range 500_000 {
		cA[i] = uint32(i)
		cB[i] = uint32(250_000 + i)
	}
	// 2. clustered_runs (250k docs in 100-doc clusters)
	var clA, clB []uint32
	for s := 0; s < N; s += 400 {
		for j := range 100 {
			clA = append(clA, uint32(s+j))
			clB = append(clB, uint32(s+50+j))
		}
	}
	// 3. uniform_dense_25pct (~250k docs)
	rng := rand.New(rand.NewPCG(42, 99))
	var dA, dB []uint32
	for i := range uint32(N) {
		if rng.IntN(4) == 0 {
			dA = append(dA, i)
		}
		if rng.IntN(4) == 0 {
			dB = append(dB, i)
		}
	}
	// 4. uniform_sparse_1pct (~10k docs)
	var sA, sB []uint32
	for i := range uint32(N) {
		if rng.IntN(100) == 0 {
			sA = append(sA, i)
		}
		if rng.IntN(100) == 0 {
			sB = append(sB, i)
		}
	}
	// 5. skewed_zipf_mixed (~100k docs across run + dense + sparse chunks)
	var zA, zB []uint32
	for i := range 60_000 {
		zA = append(zA, uint32(i))
		zB = append(zB, uint32(10_000+i))
	}
	for i := 200_000; i < 320_000; i++ {
		if rng.IntN(4) == 0 {
			zA = append(zA, uint32(i))
		}
		if rng.IntN(4) == 0 {
			zB = append(zB, uint32(i))
		}
	}
	for i := 400_000; i < N; i++ {
		if rng.IntN(60) == 0 {
			zA = append(zA, uint32(i))
		}
		if rng.IntN(60) == 0 {
			zB = append(zB, uint32(i))
		}
	}
	return []struct {
		name string
		idsA []uint32
		idsB []uint32
	}{
		{"contiguous_bulk", cA, cB},
		{"clustered_runs", clA, clB},
		{"uniform_dense_25pct", dA, dB},
		{"uniform_sparse_1pct", sA, sB},
		{"skewed_zipf_mixed", zA, zB},
	}
}

func TestRoaringPostingsCorpusReport(t *testing.T) {
	const rawBmpBytes = 1_000_000 / 8 // 125,000 B
	for _, c := range makeRoaringCorpora() {
		raw, _ := buildTestPosting(t, c.idsA)
		vd := encodeVarintDelta(c.idsA)
		flateRaw := rpFlateSize(vd)
		nd := float64(len(c.idsA))
		t.Logf("%-20s docs=%6d | rawU32=4.00 | varint=%5.3f | rawBmp=%5.3f | flate=%5.3f | VRP1=%6.4f B/doc (%d B)",
			c.name, len(c.idsA),
			float64(len(vd))/nd,
			float64(rawBmpBytes)/nd,
			float64(flateRaw)/nd,
			float64(len(raw))/nd, len(raw))
	}
}

func BenchmarkRoaringPostings(b *testing.B) {
	var sc RoaringScratch
	outBuf := make([]byte, 0, 256<<10)
	for _, c := range makeRoaringCorpora() {
		rawA, vA := buildTestPosting(b, c.idsA)
		rawB, vB := buildTestPosting(b, c.idsB)
		vdA := encodeVarintDelta(c.idsA)
		vdB := encodeVarintDelta(c.idsB)
		_ = rawA
		_ = rawB
		// Pre-warm outBuf to avoid reporting cold growth in b.Loop().
		outBuf, _ = AndInto(outBuf[:0], &vA, &vB, &sc)
		outBuf, _ = OrInto(outBuf[:0], &vA, &vB, &sc)

		b.Run(c.name+"/VRP1_CountAnd", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if CountAnd(&vA, &vB) == ^uint64(0) {
					b.Fatal()
				}
			}
		})
		b.Run(c.name+"/Varint_CountAnd", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if varintDeltaAndCount(vdA, vdB) == ^uint64(0) {
					b.Fatal()
				}
			}
		})
		b.Run(c.name+"/VRP1_AndInto", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var err error
				outBuf, err = AndInto(outBuf[:0], &vA, &vB, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(c.name+"/VRP1_OrInto", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var err error
				outBuf, err = OrInto(outBuf[:0], &vA, &vB, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
