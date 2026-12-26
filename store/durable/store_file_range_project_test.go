package durable

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// rangeRows collects what ProjectRangeFields passes on.
type rangeRows struct {
	ids, versions []int64
	odd           bool // a field of another kind
}

func (r *rangeRows) add(id, version *PointFieldValue) {
	r.odd = r.odd || id.Kind != PointFieldInt64 || version.Kind != PointFieldInt64
	r.ids = append(r.ids, id.IntVal)
	r.versions = append(r.versions, version.IntVal)
}

func (r *rangeRows) VisitFieldBlock(block *FieldBlock, first, last int) bool {
	for row := first; row < last; row++ {
		r.add(block.Value(0, row), block.Value(1, row))
	}
	return true
}

func (r *rangeRows) VisitFields(fields []PointFieldValue) bool {
	r.add(&fields[0], &fields[1])
	return true
}

func rangeKey(id int) []byte { return fmt.Appendf(nil, "r%06d", id) }

func rangeDoc(id, version int) []byte {
	return fmt.Appendf(nil, `{"group":%d,"id":%d,"pad":"%x","version":%d}`, id%20, id, id*id, version)
}

// rangeTable has rows 0 to 1999 at version 0, on an indexed table or, with a
// packed logical cut, on one without an index.
func rangeTable(t *testing.T, indexed bool) *Table {
	docs := make(map[string][]byte)
	for id := range 2000 {
		docs[string(rangeKey(id))] = rangeDoc(id, 0)
	}
	options := primaryExactOverlayTestOptions("/group")
	options.Durability = DurabilitySync
	if !indexed {
		options.Indexes = nil
	}
	table := buildIndexedPrimaryFile(t, t.TempDir(), "range-*", docs, options)
	return table
}

var rangeFields = []string{"id", "version"}

// A range shows the rows of the table in key order through writes, folds,
// deletes and splits.
func TestProjectRangeFieldsMatchesTable(t *testing.T) {
	for _, indexed := range []bool{true, false} {
		t.Run(fmt.Sprintf("indexed=%t", indexed), func(t *testing.T) {
			table := rangeTable(t, indexed)
			rng := rand.New(rand.NewPCG(3, 5))
			rows := make(map[int]int)
			for id := range 2000 {
				rows[id] = 0
			}
			var scratch FieldRangeScratch
			answered, asked := 0, 0
			for round := 1; round <= 300; round++ {
				for range rng.IntN(40) {
					id := rng.IntN(6000)
					if round%3 == 0 { // some rows close together
						id = round*13 + rng.IntN(80)
					}
					var err error
					if _, exists := rows[id]; exists && rng.IntN(3) == 0 {
						delete(rows, id)
						_, err = table.Delete(rangeKey(id))
					} else {
						rows[id] = round
						_, err = table.Put(rangeKey(id), rangeDoc(id, round))
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				if round%25 == 0 {
					s, err := table.Snapshot() // folds
					if err != nil {
						t.Fatal(err)
					}
					if err := s.Close(); err != nil {
						t.Fatal(err)
					}
				}
				for range 20 {
					low := rng.IntN(6100)
					high := low + rng.IntN(1+rng.IntN(1500))
					limit := -1
					if rng.IntN(3) == 0 {
						limit = rng.IntN(100)
					}
					var want, versions []int64
					for id := low; id < high && len(want) != limit; id++ {
						if version, exists := rows[id]; exists {
							want, versions = append(want, int64(id)), append(versions, int64(version))
						}
					}
					var got rangeRows
					asked++
					if !table.ProjectRangeFields(rangeKey(low), rangeKey(high), limit, rangeFields, &scratch, &got) {
						continue
					}
					answered++
					if got.odd || !slices.Equal(got.ids, want) || !slices.Equal(got.versions, versions) {
						t.Fatalf("round %d, [%d, %d) limit %d:\n got %v at %v\nwant %v at %v", round, low, high, limit, got.ids, got.versions, want, versions)
					}
				}
			}
			if answered < asked*9/10 {
				t.Fatalf("answered %d of %d ranges", answered, asked)
			}
		})
	}
}

// A range is of one moment: each batch gives five rows far apart one version
// and moves a row elsewhere, while folds and splits move the leaves.
func TestProjectRangeFieldsIsOfOneMoment(t *testing.T) {
	for _, indexed := range []bool{true, false} {
		t.Run(fmt.Sprintf("indexed=%t", indexed), func(t *testing.T) {
			table := rangeTable(t, indexed)
			if _, err := table.Put(rangeKey(5000), rangeDoc(5000, 0)); err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			var writers sync.WaitGroup
			write := func(seed uint64, step func(rng *rand.Rand, i int) error) {
				writers.Add(1)
				go func() {
					defer writers.Done()
					rng := rand.New(rand.NewPCG(seed, 1))
					for i := 1; ; i++ {
						select {
						case <-done:
							return
						default:
						}
						if err := step(rng, i); err != nil {
							t.Error(err)
							return
						}
					}
				}()
			}
			at := 5000
			write(1, func(rng *rand.Rand, i int) error {
				return table.Update(func(batch *WriteBatch) error {
					for n := range 5 {
						if err := batch.Put(rangeKey(n*400), rangeDoc(n*400, i)); err != nil {
							return err
						}
					}
					if err := batch.Delete(rangeKey(at)); err != nil {
						return err
					}
					at = 2000 + rng.IntN(4000)
					return batch.Put(rangeKey(at), rangeDoc(at, 0))
				})
			})
			write(2, func(rng *rand.Rand, i int) error {
				if i%60 == 0 {
					s, err := table.Snapshot()
					if err != nil {
						return err
					}
					return s.Close()
				}
				id := 1 + rng.IntN(1999)
				if id%400 == 0 {
					id++
				}
				_, err := table.Put(rangeKey(id), rangeDoc(id, i))
				return err
			})
			defer writers.Wait()
			defer close(done)

			var scratch FieldRangeScratch
			var got rangeRows
			answered := 0
			for range 4000 {
				got.ids, got.versions = got.ids[:0], got.versions[:0]
				if !table.ProjectRangeFields(rangeKey(0), rangeKey(9999), -1, rangeFields, &scratch, &got) {
					continue
				}
				answered++
				if len(got.ids) != 2001 || !slices.IsSorted(got.ids) {
					t.Fatalf("%d rows, sorted %t", len(got.ids), slices.IsSorted(got.ids))
				}
				for n := range 5 {
					if got.ids[n*400] != int64(n*400) || got.versions[n*400] != got.versions[0] {
						t.Fatalf("row %d has version %d beside %d", got.ids[n*400], got.versions[n*400], got.versions[0])
					}
				}
			}
			t.Logf("answered %d of 4000", answered)
			if answered == 0 {
				t.Fatal("no range answered")
			}
		})
	}
}

// interruptedRange changes the table once, when it gets the first rows of a range.
type interruptedRange struct {
	rangeRows
	change func()
}

func (r *interruptedRange) VisitFieldBlock(block *FieldBlock, first, last int) bool {
	r.interrupt()
	return r.rangeRows.VisitFieldBlock(block, first, last)
}

func (r *interruptedRange) VisitFields(fields []PointFieldValue) bool {
	r.interrupt()
	return r.rangeRows.VisitFields(fields)
}

func (r *interruptedRange) interrupt() {
	if change := r.change; change != nil {
		r.change = nil
		change()
	}
}

// Writes, folds and emptied leaves in the middle of a range do not show in it.
func TestProjectRangeFieldsKeepsItsMoment(t *testing.T) {
	for _, indexed := range []bool{true, false} {
		for _, waiting := range []bool{true, false} {
			table := rangeTable(t, indexed)
			check := func(err error) {
				if err != nil {
					t.Helper()
					t.Fatal(err)
				}
			}
			fold := func() {
				s, err := table.Snapshot()
				check(err)
				check(s.Close())
			}
			for id := range 2000 {
				_, err := table.Put(rangeKey(id), rangeDoc(id, 1))
				check(err)
			}
			if !waiting {
				fold()
			}
			for name, change := range map[string]func(){
				"nothing": func() {},
				"fold":    fold,
				"update": func() {
					_, err := table.Put(rangeKey(1999), rangeDoc(1999, 7))
					check(err)
				},
				"delete": func() {
					for id := 1000; id < 1999; id++ {
						_, err := table.Delete(rangeKey(id))
						check(err)
					}
					fold()
				},
			} {
				var want rangeRows
				var scratch FieldRangeScratch
				if !table.ProjectRangeFields(rangeKey(0), rangeKey(9999), -1, rangeFields, &scratch, &want) {
					t.Fatalf("indexed %t, waiting %t: not answered", indexed, waiting)
				}
				overlay := table.overlay()
				folds, pending := overlay.folds.Load(), overlay.hasPending()
				got := interruptedRange{change: change}
				ok := table.ProjectRangeFields(rangeKey(0), rangeKey(9999), -1, rangeFields, &scratch, &got)
				if ok && (!slices.Equal(got.ids, want.ids) || !slices.Equal(got.versions, want.versions)) {
					t.Errorf("indexed %t, waiting %t, %s: %d rows, want %d", indexed, waiting, name, len(got.ids), len(want.ids))
				}
				if name == "fold" && pending && overlay.folds.Load() == folds {
					t.Error("a fold went uncounted")
				}
				if name == "nothing" && !ok {
					t.Error("not answered")
				}
			}
		}
	}
}

// A range allocates nothing, whether its rows are in leaves or wait for a fold.
func TestProjectRangeFieldsDoesNotAllocate(t *testing.T) {
	table := rangeTable(t, false)
	for id := 100; id < 160; id += 7 {
		if _, err := table.Put(rangeKey(id), rangeDoc(id, 1)); err != nil {
			t.Fatal(err)
		}
	}
	var scratch FieldRangeScratch
	var got rangeRows
	low, high := rangeKey(90), rangeKey(154)
	run := func() {
		got.ids, got.versions = got.ids[:0], got.versions[:0]
		if !table.ProjectRangeFields(low, high, -1, rangeFields, &scratch, &got) || len(got.ids) != 64 {
			t.Fatalf("%d rows", len(got.ids))
		}
	}
	run()
	if allocs := alloctest.PerRun(200, run); allocs != 0 {
		t.Fatalf("%v allocations", allocs)
	}
}
