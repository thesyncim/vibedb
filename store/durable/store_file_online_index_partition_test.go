package durable

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// wideLeafCount counts leaves wider than the posting geometry.
func wideLeafCount(t *testing.T, c *Table) (wide, total int) {
	t.Helper()
	c.writer.Lock()
	defer c.writer.Unlock()
	router := c.primaryRouter.Load()
	for rank := 0; rank < router.Len(); rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			t.Fatal("route")
		}
		lease, err := router.AcquireLeaf(c.cache, route)
		if err != nil {
			t.Fatal(err)
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, route.Bucket,
		)
		if !ok {
			lease.Release()
			t.Fatal("stripe")
		}
		if stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
			wide++
		}
		lease.Release()
	}
	return wide, router.Len()
}

// Declaring a tin index repartitions scan-oriented stripes while a writer
// keeps committing. The pass walks forward by key, so concurrent splits and
// the partitions themselves never restart it, and each wide stripe is cut in
// one structural transaction rather than by repeated halving.
func TestOnlineTinRepartitionFinishesUnderContinuousWrites(t *testing.T) {
	const rows = 30_000
	built, keys, _ := buildRedundantPrimaryCorpus(t, rows)
	options := Options{Backend: BackendPortable, ResidentBytes: 64 << 20}
	file := createPrimaryPointFile(t, built, options, "wide.vjc")
	options.Durability = DurabilityBufferedVisible
	c, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if wide, _ := wideLeafCount(t, c); wide == 0 {
		t.Fatal("fixture has no wide stripes")
	}
	before := c.primaryLeafSplits.Load()

	var stop atomic.Bool
	var wg sync.WaitGroup
	var writes, maxPut atomic.Int64
	var writeErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		for at := 0; !stop.Load(); at++ {
			// Insert new keys between existing ones everywhere, so stripes
			// already behind the cursor grow.
			key := fmt.Sprintf("%s~%d", keys[(at*7919)%rows], at)
			start := time.Now()
			_, err := c.Put([]byte(key), redundantPrimaryDocument(at))
			if d := time.Since(start); d > time.Duration(maxPut.Load()) {
				maxPut.Store(int64(d))
			}
			if err != nil {
				writeErr = err
				return
			}
			writes.Add(1)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err = c.CreateIndexContext(ctx, store.IndexDefinition{
		Name: "name_tin", Paths: []string{"/name"}, Kind: store.IndexTin,
	})
	stop.Store(true)
	wg.Wait()
	if err != nil {
		t.Fatalf("CreateIndex(tin) under %d concurrent writes: %v", writes.Load(), err)
	}
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	wide, total := wideLeafCount(t, c)
	partitions := c.primaryLeafSplits.Load() - before
	t.Logf("writes=%d maxPut=%v leaves=%d wide=%d structural=%d", writes.Load(), time.Duration(maxPut.Load()), total, wide, partitions)
	if wide != 0 {
		t.Fatalf("%d of %d leaves still wider than the posting geometry", wide, total)
	}
	// One structural transaction per original stripe (plus tablet spills),
	// far fewer than the leaves it produced.
	if int(partitions)*4 > total {
		t.Fatalf("%d structural transactions for %d leaves: stripes were halved, not partitioned",
			partitions, total)
	}
}
