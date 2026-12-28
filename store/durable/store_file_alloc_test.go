package durable

import (
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// Measure a whole block in one run. AllocsPerRun rounds fractional counts
// down, which hides the immutable root allocation every fileStateSlabEntries
// publications. One full slab keeps the async committer queue warm without
// growing cold descriptor slots. The packed logical-cut lane needs no physical roots.
const pointAllocationBlock = fileStateSlabEntries

func TestFileStoreWarmedPointMutationAllocations(t *testing.T) {
	for _, tc := range []struct {
		name       string
		durability DurabilityMode
		putAllocs  float64
		pairAllocs float64
	}{
		{name: "buffered-packed", durability: DurabilityBufferedVisible},
		{name: "async-physical", durability: DurabilityAsyncVisible,
			putAllocs: pointAllocationBlock / fileStateSlabEntries, pairAllocs: 2 * pointAllocationBlock / fileStateSlabEntries},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testFileStoreWarmedPointMutationAllocations(
				t, tc.durability, tc.putAllocs, tc.pairAllocs,
			)
		})
	}
}

func TestWriteBatchWarmedRecordAllocations(t *testing.T) {
	options, err := testFileStoreOptions().normalized()
	if err != nil {
		t.Fatal(err)
	}
	collection := &Table{tableResources: tableResources{options: options}}
	batch := collection.newOwnedWriteBatch(4)
	key := []byte("alpha")
	values := [][]byte{[]byte(`{"n":1}`), []byte(`{"n":2}`)}
	for index := range values {
		if err := batch.Put(key, values[index]); err != nil {
			t.Fatal(err)
		}
	}
	batch.reset()
	allocations := alloctest.PerRun(1_000, func() {
		batch.reset()
		for index := range values {
			if putErr := batch.Put(key, values[index]); putErr != nil {
				panic(putErr)
			}
		}
	})
	if allocations != 0 {
		t.Fatalf("warmed WriteBatch record allocations = %.2f, want 0", allocations)
	}
}

func testFileStoreWarmedPointMutationAllocations(
	t *testing.T,
	durability DurabilityMode,
	wantPutAllocs, wantPairAllocs float64,
) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "buffered-put-alloc-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Durability = durability
	options.QueueSlots = 512
	options.GroupLimit = 512
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	// key is converted once, outside the measured closure: the store speaks
	// []byte, so the caller owns the conversion and a per-call []byte(key) would
	// be counted as an allocation the store never makes.
	key := []byte("allocation-key")
	otherKey := []byte("allocation-key-other")
	value := []byte(`{"value":"same-size-buffered-replacement"}`)
	if _, err := collection.Put(key, value); err != nil {
		t.Fatal(err)
	}
	// Keep the routed leaf non-empty when key is deleted. Otherwise the
	// measurement includes the deliberately exceptional empty-leaf structural
	// reclamation transaction instead of steady delete churn.
	if _, err := collection.Put(otherKey, value); err != nil {
		t.Fatal(err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	// Warm every table-owned high-water scratch before measuring.
	if _, err := collection.Put(key, value); err != nil {
		t.Fatal(err)
	}
	replaceAllocs := alloctest.PerRun(1, func() {
		for range pointAllocationBlock {
			if created, putErr := collection.Put(key, value); putErr != nil || created {
				panic("same-size replacement failed")
			}
		}
	})
	if replaceAllocs != wantPutAllocs {
		t.Fatalf(
			"%d same-size Puts allocated %.0f times, want %.0f",
			pointAllocationBlock, replaceAllocs, wantPutAllocs,
		)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	deleteRestoreAllocs := alloctest.PerRun(1, func() {
		for range pointAllocationBlock {
			if deleted, deleteErr := collection.Delete(key); deleteErr != nil || !deleted {
				panic("delete failed")
			}
			if created, putErr := collection.Put(key, value); putErr != nil || !created {
				panic("restore failed")
			}
		}
	})
	if deleteRestoreAllocs != wantPairAllocs {
		t.Fatalf(
			"%d delete+restore pairs allocated %.0f times, want %.0f",
			pointAllocationBlock, deleteRestoreAllocs, wantPairAllocs,
		)
	}
}
