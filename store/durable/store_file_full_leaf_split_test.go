package durable

import (
	"fmt"
	"math/rand/v2"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Small writes to a leaf of the largest extent split it once and then wait in
// memory. They do not rewrite it one by one until it is full.
func TestSmallWritesSplitFullLeafOnce(t *testing.T) {
	for _, tail := range []bool{false, true} {
		for _, point := range []bool{false, true} {
			t.Run(fmt.Sprintf("tail=%t/point=%t", tail, point), func(t *testing.T) {
				rng := rand.New(rand.NewPCG(3, 9))
				doc := func(at int) []byte {
					return fmt.Appendf(nil, `{"id":%d,"noise":"%016x%012x"}`, at, rng.Uint64(), rng.Uint64()>>16)
				}
				key := func(at int) string { return fmt.Sprintf("k%08d", at) }
				want := map[string][]byte{}
				file, err := os.CreateTemp(t.TempDir(), "full-*")
				if err != nil {
					t.Fatal(err)
				}
				table, err := Create(file, Options{Durability: DurabilitySync, MaxBatchDocuments: 128})
				if err != nil {
					t.Fatal(err)
				}
				defer table.Close()
				rows, full := 0, false
				router := table.primaryRouter.Load()
				for ; !full; rows += 100 {
					if rows == 20000 {
						t.Fatal("no leaf has the largest extent, so this tests nothing")
					}
					if err := table.Update(func(batch *WriteBatch) error {
						for at := rows; at < rows+100; at++ {
							want[key(at*10)] = doc(at)
							if err := batch.Put([]byte(key(at*10)), want[key(at*10)]); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					folded, err := table.Snapshot()
					if err != nil {
						t.Fatal(err)
					}
					folded.Close()
					router = table.primaryRouter.Load()
					for rank := range router.Len() {
						route, _ := router.RouteAtRank(rank)
						full = full || route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes
					}
				}
				const writes = 1500
				rewrites := 0
				for n := range writes {
					at := rng.IntN(rows * 10)
					if tail {
						at = rows*10 + n
					}
					value := doc(at)
					before, _ := table.primaryRouter.Load().Route([]byte(key(at)))
					var err error
					if point {
						_, err = table.Put([]byte(key(at)), value)
					} else {
						err = table.Update(func(batch *WriteBatch) error { return batch.Put([]byte(key(at)), value) })
					}
					if err != nil {
						t.Fatal(err)
					}
					want[key(at)] = value
					if after, _ := table.primaryRouter.Load().Route([]byte(key(at))); after.Ref != before.Ref {
						rewrites++
					}
				}
				if limit := 10 * router.Len(); rewrites > limit {
					t.Fatalf("%d of %d writes rewrote a leaf, want at most %d", rewrites, writes, limit)
				}
				snapshot, err := table.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				defer snapshot.Close()
				seen := 0
				if err := snapshot.RangeRaw(func(k, v []byte) error {
					if seen++; string(want[string(k)]) != string(v) {
						return fmt.Errorf("row %s is %s, want %s", k, v, want[string(k)])
					}
					return nil
				}); err != nil || seen != len(want) {
					t.Fatalf("%d rows, want %d: %v", seen, len(want), err)
				}
				t.Logf("%d rewrites, %d leaves before, %d after", rewrites, router.Len(), table.primaryRouter.Load().Len())
			})
		}
	}
}
