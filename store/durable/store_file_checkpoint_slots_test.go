package durable

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func checkpointSlotWriter(t testing.TB, c *Table) func() {
	t.Helper()
	key := []byte("key")
	docs := [2][]byte{[]byte(`{"val":0}`), []byte(`{"val":1}`)}
	i := 0
	return func() {
		if _, err := c.Put(key, docs[i]); err != nil {
			t.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		i ^= 1
	}
}

func BenchmarkSyncCheckpointPublications(b *testing.B) {
	c, _, _ := syncCutTableProfile(b, false)
	fold := checkpointSlotWriter(b, c)
	for range 8 {
		fold()
	}
	b.ReportAllocs()
	// Count all publications. One state slab per 58 folds rounds to zero/op.
	slabs, remaining := 0, len(c.unpublishedStates)
	for b.Loop() {
		fold()
		n := len(c.unpublishedStates)
		if n > remaining {
			slabs++
		}
		remaining = n
	}
	b.ReportMetric(float64(slabs), "slabs")
}

func TestSyncCheckpointPublicationOwners(t *testing.T) {
	c, _, _ := syncCutTableProfile(t, false)
	fold := checkpointSlotWriter(t, c)
	for range 4 {
		fold()
	}
	if n := alloctest.PerRun(8, fold); n != 0 {
		t.Fatalf("warm checkpoint allocated %g", n)
	}
	orig := c.state.Load()
	if !c.reusableFileState(orig) {
		t.Fatal("expected reusable checkpoint")
	}
	saved := *orig
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if snap.state != orig {
		t.Fatal("snapshot did not capture checkpoint")
	}
	for range 6 {
		fold()
		if *orig != saved {
			t.Fatal("changed snapshot publication")
		}
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	view, epoch, ok := c.enterReadEpoch()
	if !ok {
		t.Fatal("epoch entry")
	}
	func() {
		defer epoch.Exit()
		before := *view.state
		remaining := len(c.unpublishedStates)
		for range 5 {
			fold()
			if len(c.unpublishedStates) != remaining {
				t.Fatal("one pinned epoch exhausted slots")
			}
			if *view.state != before {
				t.Fatal("changed epoch publication")
			}
		}
	}()
	before := len(c.unpublishedStates)
	seen := map[*fileStoreState]bool{}
	for range 2*fileStateSlabEntries + 3 {
		fold()
		seen[c.state.Load()] = true
	}
	if len(seen) > 3 || len(c.unpublishedStates) != before || len(seen) < 2 {
		t.Fatalf("distinct=%d slab remaining %d -> %d", len(seen), before, len(c.unpublishedStates))
	}
}

func TestSyncCheckpointConcurrentObservers(t *testing.T) {
	c, _, _ := syncCutTableProfile(t, false)
	fold := checkpointSlotWriter(t, c)
	fold()
	var stop atomic.Bool
	var wg sync.WaitGroup
	defer func() { stop.Store(true); wg.Wait() }()
	for range 3 {
		wg.Go(func() {
			for !stop.Load() {
				if c.IsEmpty() || c.Len() != 1 || c.Generation() == 0 {
					t.Error("lost publication")
					return
				}
				_ = c.primaryMutationCombinerEligible()
				if view, epoch, ok := c.enterReadEpoch(); ok {
					if view.documentCount != 1 || view.state.root.Generation > view.generation {
						t.Error("torn root")
					}
					epoch.Exit()
				}
			}
		})
	}
	for range 32 {
		fold()
	}
}

func TestPublicationEpochEntryFloor(t *testing.T) {
	var epochs primaryRCUEpochs
	claim, ok := epochs.Enter(initialPublicationFloor)
	if !ok {
		t.Fatal("slot claim")
	}
	defer claim.Exit()
	if !epochs.pinsPublication(7) {
		t.Fatal("reused a slot while sampling")
	}
	claim.owner.slots[claim.index].word.Store(primaryRCUEpochActive | 7)
	if !epochs.pinsPublication(7) || epochs.pinsPublication(8) {
		t.Fatal("wrong publication protected")
	}
}

func TestBulkStreamBaseSlotChangesGeneration(t *testing.T) {
	var c Table
	var slot fileStoreState
	slot.root.Generation = 9
	c.state.Store(&slot)
	s := BulkLeafStream{table: &c, baseState: &slot, leafGen: 10}
	if !s.baseCurrentLocked() {
		t.Fatal("lost original root")
	}
	slot.root.Generation = 11
	if s.baseCurrentLocked() {
		t.Fatal("same address accepted at a newer generation")
	}
}
