package durable

import (
	"path/filepath"
	"testing"
)

// productionRetirement installs a compaction and retires it one step at a
// time with the production batch limit, and reports the list's entry count,
// how many batches retired it, the largest batch, and the largest limit
// retirement allowed for a batch.
type productionRetirement struct {
	entries, batches, largest, limit uint64
}

func retireWithProductionBatches(t *testing.T, collection *Collection) productionRetirement {
	t.Helper()
	if onlineRetirementBatchCap != 0 {
		t.Fatal("a test batch cap is set")
	}
	if _, err := collection.compactOnlineAttempt(); err != nil {
		t.Fatalf("install: %v", err)
	}
	var result productionRetirement
	result.entries = onlineMigrationManifestForTest(t, collection).RetirementList.Entries
	for step := 0; ; step++ {
		before := onlineMigrationManifestForTest(t, collection).RetirementOrdinal
		collection.writer.Lock()
		limit := uint64(max(collection.onlineRetirementBatchLimit(), 0))
		collection.writer.Unlock()
		kind, _, err := collection.stepOnlineMigrationRetirement()
		if err != nil {
			t.Fatalf("retirement step %d: %v", step, err)
		}
		if kind == onlineRetirementCleared {
			return result
		}
		if kind == onlineRetirementBatch {
			after := onlineMigrationManifestForTest(t, collection).RetirementOrdinal
			result.batches++
			result.largest = max(result.largest, after-before)
			result.limit = max(result.limit, limit)
		}
		if step > 100000 {
			t.Fatal("retirement does not terminate")
		}
	}
}

// TestCompactOnlineRetirementTakesManyProductionBatches retires churned
// a churned store whose list is more than twice what one batch may retire
// under a 1024-entry retired-extent table, with no test cap on the batch
// size, and checks that batches fill to the production limit.
func TestCompactOnlineRetirementTakesManyProductionBatches(t *testing.T) {
	for _, fixture := range []retireFixture{
		{rows: 3000, churnRounds: 3, durability: DurabilitySync, maxRetired: 1024},
	} {
		t.Run(fixture.String(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "batches.vibe")
			want := fixture.write(t, path)
			file, collection := openRetireFixture(t, path, fixture.options())
			got := retireWithProductionBatches(t, collection)
			t.Logf("%d list entries in %d batches, largest %d, limit %d",
				got.entries, got.batches, got.largest, got.limit)
			if got.batches < 3 || got.batches*got.limit < got.entries {
				t.Fatalf("%d entries retired in %d batches of at most %d; the fixture must need at least three",
					got.entries, got.batches, got.limit)
			}
			if got.largest != got.limit {
				t.Fatalf("largest batch %d never reached the limit %d", got.largest, got.limit)
			}
			checkCompactedCollection(t, fixture.String(), collection, file, want)
		})
	}
}
