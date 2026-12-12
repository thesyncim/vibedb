package rangeidx

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

func TestRangeIndexDifferentialOracle10k(t *testing.T) {
	rng := rand.New(rand.NewSource(424242))
	idx := NewRangeIndex()
	oracle := make(map[uint64]DateRange, 10000)

	// 10,000 random mutations mixing bounded, unbounded, empty ranges, updates, and deletes.
	const totalOps = 10000
	var nextID uint64 = 1
	liveIDs := make([]uint64, 0, totalOps)

	for step := 0; step < totalOps; step++ {
		op := rng.Intn(10)
		switch {
		case op < 6 || len(liveIDs) == 0:
			// Insert new docID (including edge docID=0 on step 0 and MaxUint64 on step 1).
			id := nextID
			if step == 0 {
				id = 0
			} else if step == 1 {
				id = math.MaxUint64
			} else {
				nextID++
			}
			r := randomAnyRange(rng)
			idx.Insert(id, r)
			oracle[id] = r.Canonical()
			liveIDs = append(liveIDs, id)
		case op < 8:
			// Update existing docID.
			pick := rng.Intn(len(liveIDs))
			id := liveIDs[pick]
			r := randomAnyRange(rng)
			if !idx.Update(id, r) {
				t.Fatalf("step %d: Update(%d) returned false for live docID", step, id)
			}
			oracle[id] = r.Canonical()
		default:
			// Delete existing docID.
			pick := rng.Intn(len(liveIDs))
			id := liveIDs[pick]
			liveIDs[pick] = liveIDs[len(liveIDs)-1]
			liveIDs = liveIDs[:len(liveIDs)-1]
			if !idx.Delete(id) {
				t.Fatalf("step %d: Delete(%d) returned false for live docID", step, id)
			}
			delete(oracle, id)
		}

		// Periodically verify uncompacted state (with active delta + tombstones).
		if step == 500 || step == 2500 || step == 7500 {
			verifyRangeIndexMatchesOracle(t, idx, oracle, rng, 20)
		}
	}

	if idx.Len() != len(oracle) {
		t.Fatalf("Len() = %d, want %d", idx.Len(), len(oracle))
	}

	// Verify uncompacted state (delta + tombstones active).
	verifyRangeIndexMatchesOracle(t, idx, oracle, rng, 60)

	// Compact and re-verify.
	idx.Compact()
	verifyRangeIndexMatchesOracle(t, idx, oracle, rng, 80)

	// Persist to .vrng, VerifyFile, Reopen, and re-verify!
	path := filepath.Join(t.TempDir(), "global_oracle.vrng")
	if err := idx.SaveToFile(path); err != nil {
		t.Fatalf("SaveToFile: %v", err)
	}
	if err := VerifyFile(path); err != nil {
		t.Fatalf("VerifyFile: %v", err)
	}
	reopened, err := OpenRangeIndex(path)
	if err != nil {
		t.Fatalf("OpenRangeIndex: %v", err)
	}
	if reopened.Len() != len(oracle) {
		t.Fatalf("reopened.Len() = %d, want %d", reopened.Len(), len(oracle))
	}
	verifyRangeIndexMatchesOracle(t, reopened, oracle, rng, 80)
}

func verifyRangeIndexMatchesOracle(t *testing.T, idx *RangeIndex, oracle map[uint64]DateRange, rng *rand.Rand, queries int) {
	t.Helper()
	var got, want []uint64

	// Spot-check Get & Contains.
	for id, wantR := range oracle {
		gotR, ok := idx.Get(id)
		if !ok || gotR != wantR {
			t.Fatalf("Get(%d) = (%v, %v), want (%v, true)", id, gotR, ok, wantR)
		}
		break
	}

	// Point queries (@> day).
	days := []int32{NegInfDay, MinFiniteDay, -5000, 0, 5000, 15000, MaxFiniteDay, PosInfDay}
	for q := 0; q < queries; q++ {
		days = append(days, int32(rng.Intn(35000)-7000))
	}
	for _, day := range days {
		got = idx.LookupPointInto(day, got[:0])
		slices.Sort(got)

		want = want[:0]
		for id, r := range oracle {
			if r.ContainsPoint(day) {
				want = append(want, id)
			}
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("LookupPointInto(%d): len(got)=%d len(want)=%d", day, len(got), len(want))
		}

		// Also verify SIMD matches scalar on the live RangeIndex!
		scalarGot := idx.lookupPointScalarInto(day, nil)
		slices.Sort(scalarGot)
		if !slices.Equal(got, scalarGot) {
			t.Fatalf("SIMD vs scalar LookupPoint mismatch on day=%d", day)
		}
	}

	// Range queries (&&, <@, @>, -|-).
	testRanges := []DateRange{
		EmptyRange,
		{NegInfDay, PosInfDay},
		{NegInfDay, 1000},
		{1000, PosInfDay},
		{5000, 5001},
	}
	for q := 0; q < queries; q++ {
		testRanges = append(testRanges, randomAnyRange(rng))
	}
	for _, qr := range testRanges {
		// Overlap &&
		got = idx.LookupOverlapInto(qr, got[:0])
		slices.Sort(got)
		want = want[:0]
		for id, r := range oracle {
			if r.Overlaps(qr) {
				want = append(want, id)
			}
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("LookupOverlapInto(%v): len(got)=%d len(want)=%d", qr, len(got), len(want))
		}
		scalarGot := idx.lookupOverlapScalarInto(qr, nil)
		slices.Sort(scalarGot)
		if !slices.Equal(got, scalarGot) {
			t.Fatalf("SIMD vs scalar LookupOverlap mismatch on q=%v", qr)
		}

		// ContainedBy <@
		got = idx.LookupContainedByInto(qr, got[:0])
		slices.Sort(got)
		want = want[:0]
		for id, r := range oracle {
			if r.ContainedBy(qr) {
				want = append(want, id)
			}
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("LookupContainedByInto(%v): len(got)=%d len(want)=%d", qr, len(got), len(want))
		}

		// ContainsRange @>
		got = idx.LookupContainsRangeInto(qr, got[:0])
		slices.Sort(got)
		want = want[:0]
		for id, r := range oracle {
			if r.ContainsRange(qr) {
				want = append(want, id)
			}
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("LookupContainsRangeInto(%v): len(got)=%d len(want)=%d", qr, len(got), len(want))
		}

		// Adjacent -|-
		got = idx.LookupAdjacentInto(qr, got[:0])
		slices.Sort(got)
		want = want[:0]
		for id, r := range oracle {
			if r.Adjacent(qr) {
				want = append(want, id)
			}
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("LookupAdjacentInto(%v): len(got)=%d len(want)=%d", qr, len(got), len(want))
		}
	}
}

func TestPartitionedRangeIndexDifferentialOracle10k(t *testing.T) {
	rng := rand.New(rand.NewSource(998877))

	for _, mode := range []string{"exclusion_disjoint", "mixed_overlapping"} {
		t.Run(mode, func(t *testing.T) {
			idx := NewPartitionedRangeIndex()
			oracle := make(map[string]map[uint64]DateRange)

			// 250 partitions (including empty key "", short inline keys <=24B, long keys >24B,
			// and a hot partition >64 entries to exercise docSet).
			keys := make([][]byte, 250)
			keys[0] = []byte("")
			for i := 1; i < len(keys); i++ {
				if i%5 == 0 {
					keys[i] = []byte(fmt.Sprintf("diploma:%06d/article_key:extended_statutory_path_%03d", i/20, i%20))
				} else {
					keys[i] = []byte(fmt.Sprintf("diploma:%03d/art:%03d", i/20, i%20))
				}
			}

			type keyDoc struct {
				keyIdx int
				docID  uint64
			}
			live := make([]keyDoc, 0, 10000)
			var nextID uint64 = 1

			oracleConflict := func(k string, r DateRange, excl uint64, hasExcl bool) bool {
				if r.IsEmpty() {
					return false
				}
				for id, existing := range oracle[k] {
					if hasExcl && id == excl {
						continue
					}
					if existing.Overlaps(r) {
						return true
					}
				}
				return false
			}

			const totalOps = 10000
			for step := 0; step < totalOps; step++ {
				// Bias ~15% of ops onto partition 1 so it grows past partDocSetThreshold (64).
				var ki int
				if rng.Intn(7) == 0 {
					ki = 1
				} else {
					ki = rng.Intn(len(keys))
				}
				key := keys[ki]
				ks := string(key)

				op := rng.Intn(10)
				switch {
				case op < 6 || len(live) == 0:
					id := nextID
					if step == 0 {
						id = 0 // verify docID=0 works cleanly
					} else if step == 1 {
						id = math.MaxUint64
					} else {
						nextID++
					}
					r := randomAnyRange(rng)

					if mode == "exclusion_disjoint" {
						// Verify CheckExclude agrees with oracle (use a sentinel not equal to any existing).
						_, gotCheck := idx.CheckExclude(key, r, math.MaxUint64-1)
						wantCheck := oracleConflict(ks, r, math.MaxUint64-1, true)
						if gotCheck != wantCheck {
							t.Fatalf("step %d CheckExclude(%q, %v) = %v, want %v", step, ks, r, gotCheck, wantCheck)
						}

						err := idx.InsertChecked(key, id, r)
						wantConflict := oracleConflict(ks, r, 0, false)
						if wantConflict {
							var ev *ExclusionViolationError
							if !errors.As(err, &ev) || ev.SQLState() != "23P01" {
								t.Fatalf("step %d InsertChecked expected 23P01 ExclusionViolationError, got %v", step, err)
							}
							if !ev.Existing.Overlaps(r) {
								t.Fatalf("step %d reported non-overlapping Existing=%v for Incoming=%v", step, ev.Existing, r)
							}
						} else {
							if err != nil {
								t.Fatalf("step %d InsertChecked unexpected err: %v", step, err)
							}
							if oracle[ks] == nil {
								oracle[ks] = make(map[uint64]DateRange)
							}
							oracle[ks][id] = r.Canonical()
							live = append(live, keyDoc{ki, id})
						}
					} else {
						// Mixed mode: allow unchecked overlapping Insert + occasional InsertChecked.
						if rng.Intn(3) == 0 {
							err := idx.InsertChecked(key, id, r)
							wantConflict := oracleConflict(ks, r, 0, false)
							if wantConflict {
								var ev *ExclusionViolationError
								if !errors.As(err, &ev) || ev.SQLState() != "23P01" {
									t.Fatalf("step %d mixed InsertChecked expected 23P01, got %v", step, err)
								}
							} else {
								if err != nil {
									t.Fatalf("step %d mixed InsertChecked unexpected err: %v", step, err)
								}
								if oracle[ks] == nil {
									oracle[ks] = make(map[uint64]DateRange)
								}
								oracle[ks][id] = r.Canonical()
								live = append(live, keyDoc{ki, id})
							}
						} else {
							idx.Insert(key, id, r)
							if oracle[ks] == nil {
								oracle[ks] = make(map[uint64]DateRange)
							}
							oracle[ks][id] = r.Canonical()
							live = append(live, keyDoc{ki, id})
						}
					}

				case op < 8:
					// Update existing entry (excluding self docID!).
					pick := rng.Intn(len(live))
					kd := live[pick]
					ukey := keys[kd.keyIdx]
					uks := string(ukey)
					newR := randomAnyRange(rng)

					_, gotCheck := idx.CheckExclude(ukey, newR, kd.docID)
					wantConflict := oracleConflict(uks, newR, kd.docID, true)
					if gotCheck != wantConflict {
						t.Fatalf("step %d self-excl CheckExclude(%q, %v, %d) = %v, want %v", step, uks, newR, kd.docID, gotCheck, wantConflict)
					}

					err := idx.Update(ukey, kd.docID, newR)
					if wantConflict {
						var ev *ExclusionViolationError
						if !errors.As(err, &ev) || ev.SQLState() != "23P01" {
							t.Fatalf("step %d Update expected 23P01, got %v", step, err)
						}
						// Verify failed Update did not mutate existing range!
						gotR, ok := idx.Get(ukey, kd.docID)
						if !ok || gotR != oracle[uks][kd.docID] {
							t.Fatalf("step %d failed Update mutated existing entry: got (%v,%v), want %v", step, gotR, ok, oracle[uks][kd.docID])
						}
					} else {
						if err != nil {
							t.Fatalf("step %d Update unexpected err: %v", step, err)
						}
						oracle[uks][kd.docID] = newR.Canonical()
					}

				default:
					// Delete existing entry.
					pick := rng.Intn(len(live))
					kd := live[pick]
					live[pick] = live[len(live)-1]
					live = live[:len(live)-1]
					dkey := keys[kd.keyIdx]
					dks := string(dkey)
					if !idx.Delete(dkey, kd.docID) {
						t.Fatalf("step %d Delete(%q, %d) returned false", step, dks, kd.docID)
					}
					delete(oracle[dks], kd.docID)
				}

				if step == 3000 || step == 7000 {
					idx.Compact()
					verifyPartitionedMatchesOracle(t, idx, oracle, keys, rng, 15)
				}
			}

			// Verify before Compact, after Compact, and after .vrng Save/Verify/Open.
			verifyPartitionedMatchesOracle(t, idx, oracle, keys, rng, 30)
			idx.Compact()
			verifyPartitionedMatchesOracle(t, idx, oracle, keys, rng, 30)

			path := filepath.Join(t.TempDir(), mode+".vrng")
			if err := idx.SaveToFile(path); err != nil {
				t.Fatalf("SaveToFile: %v", err)
			}
			if err := VerifyFile(path); err != nil {
				t.Fatalf("VerifyFile: %v", err)
			}
			reopened, err := OpenPartitionedRangeIndex(path)
			if err != nil {
				t.Fatalf("OpenPartitionedRangeIndex: %v", err)
			}
			if reopened.Len() != idx.Len() {
				t.Fatalf("reopened.Len() = %d, want %d", reopened.Len(), idx.Len())
			}
			verifyPartitionedMatchesOracle(t, reopened, oracle, keys, rng, 30)
		})
	}
}

func verifyPartitionedMatchesOracle(
	t *testing.T,
	idx *PartitionedRangeIndex,
	oracle map[string]map[uint64]DateRange,
	keys [][]byte,
	rng *rand.Rand,
	sampleQueries int,
) {
	t.Helper()
	wantTotal := 0
	for _, m := range oracle {
		wantTotal += len(m)
	}
	if idx.Len() != wantTotal {
		t.Fatalf("PartitionedRangeIndex.Len() = %d, want %d", idx.Len(), wantTotal)
	}

	var got, want []uint64
	for ki := 0; ki < len(keys); ki++ {
		if ki > 25 && rng.Intn(5) != 0 {
			continue
		}
		key := keys[ki]
		ks := string(key)
		pm := oracle[ks]

		// Verify every Get in this partition.
		for id, r := range pm {
			gotR, ok := idx.Get(key, id)
			if !ok || gotR != r {
				t.Fatalf("Get(%q, %d) = (%v, %v), want (%v, true)", ks, id, gotR, ok, r)
			}
		}

		// Point queries.
		for q := 0; q < sampleQueries; q++ {
			day := int32(rng.Intn(35000) - 7000)
			if q == 0 {
				day = MinFiniteDay
			} else if q == 1 {
				day = MaxFiniteDay
			}
			got = idx.LookupPointInto(key, day, got[:0])
			slices.Sort(got)
			want = want[:0]
			for id, r := range pm {
				if r.ContainsPoint(day) {
					want = append(want, id)
				}
			}
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("LookupPointInto(%q, %d): got=%v want=%v", ks, day, got, want)
			}
		}

		// Range queries.
		for q := 0; q < sampleQueries; q++ {
			qr := randomAnyRange(rng)
			if q == 0 {
				qr = EmptyRange
			} else if q == 1 {
				qr = DateRange{NegInfDay, PosInfDay}
			}

			// Overlap &&
			got = idx.LookupOverlapInto(key, qr, got[:0])
			slices.Sort(got)
			want = want[:0]
			for id, r := range pm {
				if r.Overlaps(qr) {
					want = append(want, id)
				}
			}
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("LookupOverlapInto(%q, %v): got=%v want=%v", ks, qr, got, want)
			}

			// ContainedBy <@
			got = idx.LookupContainedByInto(key, qr, got[:0])
			slices.Sort(got)
			want = want[:0]
			for id, r := range pm {
				if r.ContainedBy(qr) {
					want = append(want, id)
				}
			}
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("LookupContainedByInto(%q, %v): got=%v want=%v", ks, qr, got, want)
			}

			// ContainsRange @>
			got = idx.LookupContainsRangeInto(key, qr, got[:0])
			slices.Sort(got)
			want = want[:0]
			for id, r := range pm {
				if r.ContainsRange(qr) {
					want = append(want, id)
				}
			}
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("LookupContainsRangeInto(%q, %v): got=%v want=%v", ks, qr, got, want)
			}

			// Adjacent -|-
			got = idx.LookupAdjacentInto(key, qr, got[:0])
			slices.Sort(got)
			want = want[:0]
			for id, r := range pm {
				if r.Adjacent(qr) {
					want = append(want, id)
				}
			}
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("LookupAdjacentInto(%q, %v): got=%v want=%v", ks, qr, got, want)
			}
		}
	}
}

func TestPartitionedDuplicateAndNotFoundErrors(t *testing.T) {
	idx := NewPartitionedRangeIndex()
	key := []byte("diploma:1/art:1")
	r1 := DateRange{Lower: 100, Upper: 200}
	r2 := DateRange{Lower: 200, Upper: 300}

	if err := idx.InsertChecked(key, 10, r1); err != nil {
		t.Fatalf("InsertChecked r1: %v", err)
	}
	// Duplicate docID with non-overlapping range -> ErrDuplicateDocID.
	if err := idx.InsertChecked(key, 10, r2); !errors.Is(err, ErrDuplicateDocID) {
		t.Fatalf("InsertChecked dup docID err = %v, want ErrDuplicateDocID", err)
	}
	// Same docID in a DIFFERENT partition is allowed.
	if err := idx.InsertChecked([]byte("diploma:1/art:2"), 10, r1); err != nil {
		t.Fatalf("same docID in distinct partition should succeed: %v", err)
	}
	// Update non-existent docID -> ErrNotFound.
	if err := idx.Update(key, 999, r2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Update missing docID err = %v, want ErrNotFound", err)
	}
	// UpsertChecked inserts missing docID and updates existing docID excluding self.
	if err := idx.UpsertChecked(key, 20, r2); err != nil {
		t.Fatalf("UpsertChecked insert: %v", err)
	}
	if err := idx.UpsertChecked(key, 20, DateRange{Lower: 200, Upper: 400}); err != nil {
		t.Fatalf("UpsertChecked self-expanding update: %v", err)
	}
	// UpsertChecked conflicting with docID 10 must return 23P01.
	err := idx.UpsertChecked(key, 20, DateRange{Lower: 150, Upper: 400})
	var ev *ExclusionViolationError
	if !errors.As(err, &ev) || ev.SQLState() != "23P01" || ev.ConflictDocID != 10 {
		t.Fatalf("UpsertChecked conflict = %v, want 23P01 on docID=10", err)
	}
}

func TestConcurrentSafety(t *testing.T) {
	globalIdx := NewRangeIndex()
	partIdx := NewPartitionedRangeIndex()

	var wg sync.WaitGroup
	// Concurrent writers and readers across both indices.
	for g := 0; g < 4; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := []byte(fmt.Sprintf("p:%d", g))
			for i := 0; i < 300; i++ {
				id := uint64(g*1000 + i + 1)
				lo := int32(i * 10)
				r := DateRange{Lower: lo, Upper: lo + 10}
				globalIdx.Insert(id, r)
				if err := partIdx.InsertChecked(key, id, r); err != nil {
					t.Errorf("InsertChecked(%s, %d): %v", key, id, err)
					return
				}
				if i%50 == 0 {
					globalIdx.Compact()
					partIdx.Compact()
				}
			}
		}()
	}

	for g := 0; g < 4; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := []byte(fmt.Sprintf("p:%d", g))
			dst := make([]uint64, 0, 64)
			for i := 0; i < 400; i++ {
				day := int32((i * 7) % 3000)
				dst = globalIdx.LookupPointInto(day, dst)
				dst = globalIdx.LookupOverlapInto(DateRange{Lower: day, Upper: day + 50}, dst)
				dst = partIdx.LookupPointInto(key, day, dst)
				_, _ = partIdx.CheckExclude(key, DateRange{Lower: day, Upper: day + 5}, 0)
			}
		}()
	}

	wg.Wait()
	if globalIdx.Len() != 1200 {
		t.Fatalf("globalIdx.Len() = %d, want 1200", globalIdx.Len())
	}
	if partIdx.Len() != 1200 {
		t.Fatalf("partIdx.Len() = %d, want 1200", partIdx.Len())
	}
}
