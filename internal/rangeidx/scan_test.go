package rangeidx

import (
	"math/rand"
	"slices"
	"testing"
)

func TestSIMDMatchesScalarBitExact(t *testing.T) {
	t.Logf("Active SIMD backend: %s", SIMDBackend())
	rng := rand.New(rand.NewSource(20261212))

	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 257, 1031}
	for _, n := range lengths {
		lowers := make([]int32, n)
		uppers := make([]int32, n)
		docIDs := make([]uint64, n)
		for i := 0; i < n; i++ {
			r := randomNonEmptyRange(rng)
			lowers[i] = r.Lower
			uppers[i] = r.Upper
			docIDs[i] = uint64(i)*7 + 1
		}

		// Build a tombstone bitset deleting ~25% of slots.
		words := (n + 63) / 64
		var deleted []uint64
		if words > 0 {
			deleted = make([]uint64, words)
			for i := 0; i < n; i++ {
				if rng.Intn(4) == 0 {
					deleted[i>>6] |= uint64(1) << (uint(i) & 63)
				}
			}
		}

		// Point queries across boundaries and random days.
		days := []int32{NegInfDay, MinFiniteDay, -1000, -1, 0, 1, 1000, 18000, 20000, MaxFiniteDay, PosInfDay}
		for q := 0; q < 10; q++ {
			days = append(days, int32(rng.Intn(40000)-20000))
		}
		var got, want []uint64
		for _, del := range [][]uint64{nil, deleted} {
			for _, day := range days {
				got = scanPointBlockImpl(lowers, uppers, docIDs, del, 0, day, got[:0])
				want = scanPointBlockScalar(lowers, uppers, docIDs, del, 0, day, want[:0])
				if !slices.Equal(got, want) {
					t.Fatalf("scanPointBlock mismatch n=%d day=%d del=%v: got=%v want=%v", n, day, del != nil, got, want)
				}

				got = scanUpperEqBlockImpl(uppers, docIDs, del, 0, day, got[:0])
				want = scanUpperEqBlockScalar(uppers, docIDs, del, 0, day, want[:0])
				if !slices.Equal(got, want) {
					t.Fatalf("scanUpperEqBlock mismatch n=%d target=%d: got=%v want=%v", n, day, got, want)
				}
			}

			// Range queries across all binary predicates.
			for q := 0; q < 15; q++ {
				qr := randomNonEmptyRange(rng)

				got = scanOverlapBlockImpl(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, got[:0])
				want = scanOverlapBlockScalar(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, want[:0])
				if !slices.Equal(got, want) {
					t.Fatalf("scanOverlapBlock mismatch n=%d q=%v: got=%v want=%v", n, qr, got, want)
				}

				got = scanContainedByBlockImpl(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, got[:0])
				want = scanContainedByBlockScalar(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, want[:0])
				if !slices.Equal(got, want) {
					t.Fatalf("scanContainedByBlock mismatch n=%d q=%v: got=%v want=%v", n, qr, got, want)
				}

				got = scanContainsRangeBlockImpl(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, got[:0])
				want = scanContainsRangeBlockScalar(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, want[:0])
				if !slices.Equal(got, want) {
					t.Fatalf("scanContainsRangeBlock mismatch n=%d q=%v: got=%v want=%v", n, qr, got, want)
				}

				got = scanAdjacentBlockImpl(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, got[:0])
				want = scanAdjacentBlockScalar(lowers, uppers, docIDs, del, 0, qr.Lower, qr.Upper, want[:0])
				if !slices.Equal(got, want) {
					t.Fatalf("scanAdjacentBlock mismatch n=%d q=%v: got=%v want=%v", n, qr, got, want)
				}
			}
		}

		// findFirstOverlap with and without excludeDocID.
		for q := 0; q < 15; q++ {
			qr := randomNonEmptyRange(rng)
			var excl uint64
			if n > 0 {
				excl = docIDs[rng.Intn(n)]
			}
			for _, hasExcl := range []bool{false, true} {
				gID, gSlot, gOK := findFirstOverlapImpl(lowers, uppers, docIDs, qr.Lower, qr.Upper, excl, hasExcl)
				wID, wSlot, wOK := findFirstOverlapScalar(lowers, uppers, docIDs, qr.Lower, qr.Upper, excl, hasExcl)
				if gID != wID || gSlot != wSlot || gOK != wOK {
					t.Fatalf("findFirstOverlap mismatch n=%d q=%v excl=%d(%v): got=(%d,%d,%v) want=(%d,%d,%v)",
						n, qr, excl, hasExcl, gID, gSlot, gOK, wID, wSlot, wOK)
				}
			}
		}
	}
}

func randomNonEmptyRange(rng *rand.Rand) DateRange {
	switch rng.Intn(12) {
	case 0:
		return DateRange{Lower: NegInfDay, Upper: PosInfDay}
	case 1:
		return DateRange{Lower: NegInfDay, Upper: int32(rng.Intn(30000) - 5000)}
	case 2:
		return DateRange{Lower: int32(rng.Intn(30000) - 5000), Upper: PosInfDay}
	case 3:
		// Single-day range
		d := int32(rng.Intn(30000) - 5000)
		return DateRange{Lower: d, Upper: d + 1}
	default:
		lo := int32(rng.Intn(30000) - 5000)
		span := int32(rng.Intn(2000) + 1)
		return DateRange{Lower: lo, Upper: lo + span}
	}
}

func randomAnyRange(rng *rand.Rand) DateRange {
	if rng.Intn(14) == 0 {
		return EmptyRange
	}
	return randomNonEmptyRange(rng)
}
