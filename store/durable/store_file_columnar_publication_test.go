package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func sortDedupeColumnarKeys(keys [][]byte) ([][]byte, columnarOrder) {
	if columnarKeysSorted(keys) {
		return keys, columnarOrder{}
	}
	var scratch columnarSortScratch
	return sortDedupeColumnarKeysWithScratch(keys, &scratch)
}

func TestFileColumnarBulkBatchesAppendReopenVerify(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bulk_append.vdb")
	f := openTestColumnarFile(t, path)
	opts := Options{
		Durability:        DurabilitySync,
		ResidentBytes:     32 << 20,
		MaxDocumentBytes:  16 << 10,
		MaxBatchDocuments: 64,
		MaxKeyBytes:       256,
	}
	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const (
		totalRows = 20000
		chunkRows = 4000
	)
	for start := 0; start < totalRows; start += chunkRows {
		end := min(start+chunkRows, totalRows)
		var keys [][]byte
		var batches []*columnbatch.Batch
		for sub := start; sub < end; sub += 1000 {
			n := min(1000, end-sub)
			k, b := buildColumnarTestBatch(sub, n)
			keys = append(keys, k...)
			batches = append(batches, b)
		}
		// Verify append-only ContainsAnyColumnarKey returns false before insert.
		dupKey, found, cerr := col.ContainsAnyColumnarKey(keys)
		if cerr != nil {
			t.Fatalf("ContainsAnyColumnarKey before [%d,%d): %v", start, end, cerr)
		}
		if found {
			t.Fatalf("ContainsAnyColumnarKey unexpectedly found %q before insert", dupKey)
		}
		putErr := col.PutColumnarBatches(keys, batches)
		for _, b := range batches {
			columnbatch.PutBatch(b)
		}
		if putErr != nil {
			t.Fatalf("PutColumnarBatches [%d,%d): %v", start, end, putErr)
		}
		// Verify ContainsAnyColumnarKey detects existing key after insert.
		probeKeys := [][]byte{keys[len(keys)/2]}
		gotDup, gotFound, cerr := col.ContainsAnyColumnarKey(probeKeys)
		if cerr != nil || !gotFound || !bytes.Equal(gotDup, probeKeys[0]) {
			t.Fatalf("ContainsAnyColumnarKey existing = (%q, %v, %v), want (%q, true, nil)", gotDup, gotFound, cerr, probeKeys[0])
		}
	}
	if col.Len() != totalRows {
		t.Fatalf("Len() = %d, want %d", col.Len(), totalRows)
	}

	// Verify ScanColumnarParallel across 1, 2, 4, 8 workers matches exact row count & sum.
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	var wantSum int64
	for i := 0; i < totalRows; i++ {
		wantSum += int64(i)
	}
	for _, workers := range []int{1, 2, 4, 8} {
		var rowsSeen atomic.Int64
		var idSum atomic.Int64
		if err := snap.ScanColumnarParallel(workers, []int{0}, func(_ int, b *columnbatch.Batch) error {
			rowsSeen.Add(int64(b.Rows))
			var local int64
			for i := 0; i < b.Rows; i++ {
				local += b.Cols[0].I64[i]
			}
			idSum.Add(local)
			return nil
		}); err != nil {
			t.Fatalf("ScanColumnarParallel(workers=%d): %v", workers, err)
		}
		if rowsSeen.Load() != totalRows || idSum.Load() != wantSum {
			t.Fatalf("ScanColumnarParallel(workers=%d): rows=%d sum=%d, want rows=%d sum=%d",
				workers, rowsSeen.Load(), idSum.Load(), totalRows, wantSum)
		}
	}
	// Verify error propagation in ScanColumnarParallel.
	sentinel := errors.New("stop-parallel")
	if err := snap.ScanColumnarParallel(4, []int{0}, func(_ int, _ *columnbatch.Batch) error {
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("ScanColumnarParallel error = %v, want %v", err, sentinel)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}

	// Update + delete + verify Len() accuracy and Verify() after reopen.
	updKeys, updBatch := buildColumnarTestBatch(100, 10)
	if err := col.PutColumnarBatch(updKeys, updBatch); err != nil {
		columnbatch.PutBatch(updBatch)
		t.Fatalf("PutColumnarBatch update: %v", err)
	}
	columnbatch.PutBatch(updBatch)
	if col.Len() != totalRows {
		t.Fatalf("Len() after update = %d, want %d", col.Len(), totalRows)
	}
	delKeys := [][]byte{updKeys[0], updKeys[5], updKeys[9]}
	deleted, err := col.DeleteColumnarKeys(delKeys)
	if err != nil || deleted != 3 {
		t.Fatalf("DeleteColumnarKeys = (%d, %v), want (3, nil)", deleted, err)
	}
	if col.Len() != totalRows-3 {
		t.Fatalf("Len() after delete = %d, want %d", col.Len(), totalRows-3)
	}
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("f.Close: %v", err)
	}

	// Reopen and Verify().
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("reopen file: %v", err)
	}
	defer f2.Close()
	col2, err := Open(f2, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer col2.Close()
	if col2.Len() != totalRows-3 {
		t.Fatalf("reopened Len() = %d, want %d", col2.Len(), totalRows-3)
	}
	if _, err := Verify(f2); err != nil {
		t.Fatalf("Verify after reopen: %v", err)
	}
}

func BenchmarkColumnarTabletRewrite(b *testing.B) {
	for _, rows := range []int{50, 1024} {
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			f, err := os.CreateTemp(b.TempDir(), "tablet")
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			table, err := Create(f, Options{Durability: DurabilitySync})
			if err != nil {
				b.Fatal(err)
			}
			defer table.Close()
			keys, initial := buildColumnarTestBatch(0, rows)
			defer columnbatch.PutBatch(initial)
			_, other := buildColumnarTestBatch(1, rows)
			defer columnbatch.PutBatch(other)
			batches := [2]*columnbatch.Batch{other, initial}
			for _, batch := range batches {
				if err := table.PutColumnarBatch(keys, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if err := table.PutColumnarBatch(keys, batches[i&1]); err != nil {
					b.Fatal(err)
				}
				i++
			}
		})
	}
}

func TestColumnarRewriteLifetime(t *testing.T) {
	w := new(columnarRewrite)
	borrowed := []byte("caller")
	w.decoded = [][]byte{borrowed, borrowed}
	w.decoded = w.decoded[:1]
	output := w.outputKeys(2)
	output[:2][1] = borrowed
	w.arena = make([]byte, 3*storeio.CommonPrimaryLeafMaxExtentBytes)
	a := w.stage(borrowed)
	b := w.stage(w.arena)
	c := w.stage([]byte("next"))
	borrowed[0] = 'C'
	w.arena[0] = 1
	if string(a) != "caller" || b[0] != 0 || string(c) != "next" || cap(a) != len(a) {
		t.Fatal("staged images alias input or other images")
	}
	w.reset()
	if w.arena != nil || len(w.staged) != 0 || cap(w.staged) > storeio.CommonPrimaryLeafMaxExtentBytes {
		t.Fatal("oversized scratch retained")
	}
	for _, keys := range [][][]byte{w.decoded, w.output} {
		for _, key := range keys[:cap(keys)] {
			if key != nil {
				t.Fatal("retained borrowed key")
			}
		}
	}
}

func TestColumnarRewriteFenceArenaAndBounds(t *testing.T) {
	w := new(columnarRewrite)
	f1, err := w.fence([]byte("aaa"), []byte("aab"))
	if err != nil {
		t.Fatal(err)
	}
	f2, err := w.fence([]byte("aab"), []byte("bbb"))
	if err != nil {
		t.Fatal(err)
	}
	if string(f1) != "aab" || string(f2) != "b" || cap(f1) != len(f1) || cap(f2) != len(f2) {
		t.Fatalf("unexpected fences: f1=%q(cap=%d) f2=%q(cap=%d)", f1, cap(f1), f2, cap(f2))
	}
	// Overflowing remaining arena space falls back without invalidating f1/f2.
	w.fences = w.fences[:cap(w.fences)-1]
	f3, err := w.fence([]byte("bbc"), []byte("bbd"))
	if err != nil {
		t.Fatal(err)
	}
	if string(f1) != "aab" || string(f2) != "b" || string(f3) != "bbd" {
		t.Fatalf("fence arena fallback corrupted earlier fences: f1=%q f2=%q f3=%q", f1, f2, f3)
	}
	// rangesFor clears prior entries and reset drops oversized slice.
	r := w.rangesFor(3)
	r[2] = columnarLeafRange{start: 5, end: 9}
	r = w.rangesFor(3)
	if r[2] != (columnarLeafRange{}) {
		t.Fatalf("rangesFor failed to clear prior entry: %+v", r[2])
	}
	_ = w.rangesFor(columnarMaxRetainedRanges + 1)
	w.reset()
	if w.ranges != nil || len(w.fences) != 0 || cap(w.fences) > columnarFenceArenaBytes {
		t.Fatalf("unexpected post-reset state: ranges=%d fences=%d/%d", len(w.ranges), len(w.fences), cap(w.fences))
	}
	// Overflow-safe fit estimation.
	if got := (columnarFit{rows: 1 << 20, bytes: 1}).fill(10); got != 10 {
		t.Fatalf("columnarFit.fill overflowed: got %d, want 10", got)
	}
	if got := (columnarFit{rows: 0, bytes: 100}).fill(10); got != 10 {
		t.Fatalf("columnarFit.fill zero rows: got %d, want 10", got)
	}
	// Overflow-safe budget check.
	tbl := &Table{
		tableResources: tableResources{
			options: normalizedFileStoreOptions{
				maxTransactionPages: 64,
				Options:             Options{MaxRetiredExtents: 64},
			},
		},
		tableFreeLimits: tableFreeLimits{
			freeFoldLimit: 4,
		},
	}
	if !tbl.structuralTxExceedsBudget(int(^uint(0)>>1), 0, 1) {
		t.Fatal("structuralTxExceedsBudget failed to reject overflowing stagedLeaves")
	}
	if !tbl.structuralTxExceedsBudget(0, int(^uint(0)>>1), 1) {
		t.Fatal("structuralTxExceedsBudget failed to reject overflowing retiredLeaves")
	}
}

func TestColumnarOrderNestedOffsets(t *testing.T) {
	for _, tc := range []struct {
		keys []string
		want []int
	}{
		{[]string{"a", "b", "c", "d"}, []int{0, 1, 2, 3}},
		{[]string{"d", "a", "b", "b", "c"}, []int{1, 3, 4, 0}},
	} {
		keys := make([][]byte, len(tc.keys))
		for i, k := range tc.keys {
			keys[i] = []byte(k)
		}
		sorted, order := sortDedupeColumnarKeys(keys)
		if len(sorted) != len(tc.want) {
			t.Fatal(len(sorted))
		}
		for i, idx := range tc.want {
			if order.from(i/2).from(i-i/2).row(0) != idx || !bytes.Equal(sorted[i], keys[idx]) {
				t.Fatalf("row %d should map to %d", i, idx)
			}
		}
	}
}

func TestColumnarRewriteRouterLifetime(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "router.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, batch := buildColumnarTestBatch(0, 1024)
	defer columnbatch.PutBatch(batch)
	write := func() {
		batch.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, batch); err != nil {
			t.Fatal(err)
		}
	}
	write()
	router := table.primaryRouter.Load()
	generation := router.Generation()
	write()
	if table.primaryRouter.Load() != router || router.Generation() <= generation {
		t.Fatal("unobserved rewrite rebuilt router or failed to advance generation")
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	generation = router.Generation()
	before, _ := router.RouteAtRank(0)
	write()
	after, _ := router.RouteAtRank(0)
	if table.primaryRouter.Load() == router || router.Generation() != generation || before.Ref != after.Ref {
		t.Fatal("rewrite modified pinned router")
	}
}

func TestColumnarRewriteSparsePublication(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "sparse.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	for i := range 12 {
		keys, b := buildColumnarTestBatch(i*1024, 1024)
		err := table.PutColumnarBatch(keys, b)
		columnbatch.PutBatch(b)
		if err != nil {
			t.Fatal(err)
		}
	}
	r := table.primaryRouter.Load()
	if r.Len() < 3 {
		t.Fatalf("fixture has only %d leaves", r.Len())
	}
	keys, b := buildColumnarTestBatch(6144, 1)
	defer columnbatch.PutBatch(b)
	b.Cols[1].I64[0]++
	refs := make([]storeio.PageRef, r.Len())
	for step := range 2 {
		for i := range refs {
			route, _ := r.RouteAtRank(i)
			refs[i] = route.Ref
		}
		if step == 0 {
			if err := table.PutColumnarBatch(keys, b); err != nil {
				t.Fatal(err)
			}
		} else if n, err := table.DeleteColumnarKeys(keys); err != nil || n != 1 {
			t.Fatalf("delete %d %v", n, err)
		}
		if table.primaryRouter.Load() != r {
			t.Fatal("sparse edit rebuilt router")
		}
		changed := 0
		for i, ref := range refs {
			route, _ := r.RouteAtRank(i)
			if route.Ref != ref {
				changed++
				if i == 0 || i == len(refs)-1 {
					t.Fatalf("expected interior edit at step %d, got %d of %d", step, i, len(refs))
				}
				if route.Ref.Generation != r.Generation() {
					t.Fatal("stale generation")
				}
			}
		}
		if changed != 1 {
			t.Fatalf("step %d changed %d references", step, changed)
		}
	}
}

func TestColumnarPhysicalPublicationLifetime(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "publication.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	write := func() {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	write()
	checkReuse := func() {
		write()
		first := table.state.Load()
		if !table.reusableColumnarState(first) {
			t.Fatal("expected reusable state")
		}
		before := *first
		write()
		if table.state.Load() == first || *first != before {
			t.Fatal("overwrote current root")
		}
		write()
		if table.state.Load() != first || first.root.Generation <= before.root.Generation {
			t.Fatal("displaced root was not reused")
		}
	}
	checkReuse()
	func() {
		view, epoch, ok := table.enterReadEpoch()
		if !ok {
			t.Fatal("epoch entry")
		}
		defer epoch.Exit()
		before := *view.state
		for range 3 {
			write()
		}
		if before != *view.state {
			t.Fatal("changed epoch-pinned record")
		}
	}()
	checkReuse()
	func() {
		snap, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		before := *snap.state
		for range 5 {
			write()
			if !table.reusableColumnarState(table.state.Load()) {
				t.Fatal("one pinned snapshot forced immutable roots")
			}
		}
		if before != *snap.state {
			t.Fatal("changed snapshot record")
		}
	}()
	checkReuse()
}

func TestColumnarPhysicalPublicationObservers(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "observer.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var last uint64
		for !stop.Load() {
			gen, n := table.Generation(), table.Len()
			if gen < last || (n != 0 && n != 50) {
				t.Errorf("observer saw generation %d after %d, rows %d", gen, last, n)
				return
			}
			last = gen
			if view, epoch, ok := table.enterReadEpoch(); ok {
				before := *view.state
				_ = table.StateMetrics()
				after := *view.state
				epoch.Exit()
				if before != after {
					t.Error("unstable record")
					return
				}
			}
		}
	}()
	defer func() { stop.Store(true); wg.Wait() }()
	for range 24 {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
}

// A writer can have no registered readers while a queued callback, an older
// durable watermark or a checkpoint still owns one of the publications.
func TestColumnarPhysicalPublicationOwners(t *testing.T) {
	var table Table
	pub := new(columnarPublications)
	slots := &pub.roots
	slots[2].root.Generation = 7
	leases, err := storeio.NewGenerationLeases(storeio.GenerationLeaseOptions{MaxLeases: 1})
	if err != nil {
		t.Fatal(err)
	}
	table.leases = leases
	pin, err := leases.Acquire(7)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Release()
	slots[0].root.Generation = 1
	slots[1].root.Generation = 2
	table.columnarCuts.Store(pub)
	table.state.Store(&slots[1])
	before := *slots
	next := fileStoreState{}
	next.root.Generation = 3
	check := func(owner string) {
		t.Helper()
		got := table.columnarStateLocked(next, false)
		if *slots != before || table.reusableColumnarState(got) || *got != next {
			t.Fatalf("overwrote %s", owner)
		}
	}
	table.visibleState.Store(&slots[0])
	check("visible root")
	table.visibleState.Store(&slots[1])
	table.durableState.Store(&slots[0])
	check("durable root")
	table.durableState.Store(&slots[1])
	table.primaryCheckpointBase = &slots[0]
	check("checkpoint")
	table.primaryCheckpointBase = nil
	table.pendingVisible = []*fileStoreState{&slots[0], nil, nil, &slots[1]}
	table.pendingHead = 3
	table.pendingCount = 2
	check("pending callback")
	table.pendingCount = 1
	if got := table.columnarStateLocked(next, false); got != &slots[0] || *got != next {
		t.Fatal("unowned root was not reused")
	}
}

func TestColumnarPinnedRouterGenerations(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "pinned.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	write := func() {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	write()
	snapshots := [2]*Snapshot{}
	values := [2]int64{}
	for i := range snapshots {
		snap, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		snapshots[i] = snap
		values[i] = b.Cols[1].I64[0]
		write()
		detached := table.primaryRouter.Load()
		if detached == snap.primaryRouter {
			t.Fatal("modified a pinned router")
		}
		for range 4 {
			write()
			if table.primaryRouter.Load() != detached {
				t.Fatal("rebuilt a private tablet")
			}
		}
	}
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	for i, snap := range snapshots {
		if snap.primaryRouter.Generation() != snap.Generation() {
			t.Fatal("advanced pinned router")
		}
		found, err := snap.GetColumnarInto(keys[0], []int{1}, dst)
		if err != nil || !found || dst.Cols[0].Int64(0) != values[i] {
			t.Fatalf("snapshot %d: found=%t err=%v", i, found, err)
		}
	}
}

func TestColumnarPinnedRouterRotation(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "rotate.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	for i := range 12 {
		keys, b := buildColumnarTestBatch(i*1024, 1024)
		err := table.PutColumnarBatch(keys, b)
		columnbatch.PutBatch(b)
		if err != nil {
			t.Fatal(err)
		}
	}
	original := table.primaryRouter.Load()
	if original.Len() < 3 {
		t.Fatalf("fixture has only %d leaves", original.Len())
	}
	ids := [2]int{0, 12287}
	want := [2]int64{1, 288}
	var snap Snapshot
	defer snap.Close()
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var alternate *storeio.ResidentPrimaryRouter
	for round := range 6 {
		if err := table.SnapshotInto(&snap); err != nil {
			t.Fatal(err)
		}
		pinned := snap.primaryRouter
		before := want
		// Reuse a router that missed both edits from the previous round.
		// The second leaf must be current even before this round edits it.
		for i, id := range ids {
			keys, b := buildColumnarTestBatch(id, 1)
			want[i]++
			b.Cols[1].I64[0] = want[i]
			err := table.PutColumnarBatch(keys, b)
			columnbatch.PutBatch(b)
			if err != nil {
				t.Fatal(err)
			}
			live := table.primaryRouter.Load()
			if round == 0 && i == 0 {
				alternate = live
			}
			if live == pinned || (round%2 == 0 && live != alternate) || (round%2 == 1 && live != original) {
				t.Fatalf("unexpected router at round %d edit %d", round, i)
			}
			if pinned.Generation() != snap.Generation() {
				t.Fatal("modified pinned router")
			}
			for j, probe := range ids {
				key := []byte(fmt.Sprintf("row:%08d", probe))
				if found, err := table.GetColumnarInto(key, []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != want[j] {
					t.Fatalf("live row %d round %d edit %d: %v", probe, round, i, err)
				}
				if found, err := snap.GetColumnarInto(key, []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != before[j] {
					t.Fatalf("snapshot row %d round %d edit %d: %v", probe, round, i, err)
				}
			}
		}
	}
}

func TestColumnarPinnedCleanFrameReuse(t *testing.T) {
	f := openTestColumnarFile(t, filepath.Join(t.TempDir(), "clean.vdb"))
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	keys, b := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(b)
	write := func() {
		b.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	write()
	write()
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	old := b.Cols[1].I64[0]
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	read := func() {
		found, err := snap.GetColumnarInto(keys[0], []int{1}, dst)
		if err != nil || !found || dst.Cols[0].Int64(0) != old {
			t.Fatalf("old row found=%v err=%v", found, err)
		}
	}
	read()
	initial := table.cache.Stats()
	for range 24 {
		write()
	}
	after := table.cache.Stats()
	if after.ReadyFrames > initial.ReadyFrames+4 {
		t.Fatalf("retained superseded frames: %d -> %d", initial.ReadyFrames, after.ReadyFrames)
	}
	read()
	if table.cache.Stats().PageReads != after.PageReads {
		t.Fatal("warm snapshot reread a page")
	}
	newer, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer newer.Close()
	want := b.Cols[1].I64[0]
	write()
	before := table.cache.Stats().PageReads
	if found, err := newer.GetColumnarInto(keys[0], []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != want {
		t.Fatalf("newer snapshot found=%v err=%v", found, err)
	}
	if table.cache.Stats().PageReads != before {
		t.Fatal("newer snapshot reread a page")
	}
	read()
	if table.cache.Stats().PageReads <= before {
		t.Fatal("expected a reload from the snapshot's durable root")
	}
	if found, err := table.GetColumnarInto(keys[0], []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != b.Cols[1].I64[0] {
		t.Fatalf("live row found=%v err=%v", found, err)
	}
}
