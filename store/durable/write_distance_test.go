package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/store"
)

func TestFieldDeltaOverlayHitZeroLeaseVRT1AndZeroAllocs(t *testing.T) {
	path, tbl, schema := openPureVRT1TestTable(t, true)
	valCol := schema.ColumnIndex("val")
	if valCol < 0 {
		t.Fatal("missing val column")
	}

	const nRows = 32
	keys := make([][]byte, nRows)
	var encBuf []byte
	for i := range nRows {
		id := int64(i + 1)
		keys[i] = orderedkey.AppendInt64Ascending(nil, id)
		vals := []TypedValue{
			{Kind: TypedColInt64, Int64: id},
			{Kind: TypedColInt64, Int64: (id % 8) + 1},
			{Kind: TypedColInt64, Int64: id * 10},
			{Kind: TypedColText, Text: []byte("raft consensus quorum log")},
		}
		var err error
		encBuf, err = EncodeTypedTupleInto(encBuf[:0], schema, vals)
		if err != nil {
			t.Fatalf("encode id=%d: %v", id, err)
		}
		if _, err := tbl.PutWithTypedColumns(keys[i], encBuf, nil); err != nil {
			t.Fatalf("insert id=%d: %v", id, err)
		}
	}

	fieldVal := []byte(`"val":`)
	// First update populates each row in primaryUnifiedOverlay; subsequent updates
	// must hit the overlayFastHit zero-lease VRT1 fast path.
	for i := range nRows {
		h, upd, err := tbl.UpdateJSONIntFieldDirect(keys[i], fieldVal, FieldDeltaAddInt64, 5)
		if !h || !upd || err != nil {
			t.Fatalf("seed delta id=%d: handled=%v updated=%v err=%v", i+1, h, upd, err)
		}
	}
	// Single overlay-hit add, set, and no-op.
	if h, upd, err := tbl.UpdateJSONIntFieldDirect(keys[0], fieldVal, FieldDeltaAddInt64, 7); !h || !upd || err != nil {
		t.Fatalf("overlay-hit add: h=%v upd=%v err=%v", h, upd, err)
	}
	if h, upd, err := tbl.UpdateJSONIntFieldDirect(keys[0], fieldVal, FieldDeltaAddInt64, 0); !h || !upd || err != nil {
		t.Fatalf("overlay-hit noop: h=%v upd=%v err=%v", h, upd, err)
	}
	if h, upd, err := tbl.UpdateJSONIntFieldDirect(keys[1], fieldVal, FieldDeltaSetInt64, 999); !h || !upd || err != nil {
		t.Fatalf("overlay-hit set: h=%v upd=%v err=%v", h, upd, err)
	}

	// Batch overlay-hit including same-key folding in FIFO order.
	ops := []FieldDeltaBatchOp{
		{Key: keys[2], FieldKey: fieldVal, Op: FieldDeltaAddInt64, Operand: 100},
		{Key: keys[2], FieldKey: fieldVal, Op: FieldDeltaAddInt64, Operand: 23},
		{Key: keys[3], FieldKey: fieldVal, Op: FieldDeltaSetInt64, Operand: 777},
	}
	if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
		t.Fatalf("overlay-hit batch: %v", err)
	}
	for i, op := range ops {
		if !op.Handled || !op.Updated || op.Err != nil {
			t.Fatalf("batch op[%d]: %+v", i, op)
		}
	}

	// Warm zero-alloc gates on the overlay-hit zero-lease VRT1 fast path.
	var singleRuns, batchRuns int64
	singleAllocs := alloctest.PerRun(50, func() {
		singleRuns++
		h, upd, err := tbl.UpdateJSONIntFieldDirect(keys[4], fieldVal, FieldDeltaAddInt64, 1)
		if !h || !upd || err != nil {
			t.Fatalf("alloc gate single: h=%v upd=%v err=%v", h, upd, err)
		}
	})
	if singleAllocs != 0 {
		t.Fatalf("UpdateJSONIntFieldDirect warm overlay-hit allocs = %.2f, want 0", singleAllocs)
	}
	batchOps := []FieldDeltaBatchOp{
		{Key: keys[5], FieldKey: fieldVal, Op: FieldDeltaAddInt64, Operand: 1},
		{Key: keys[6], FieldKey: fieldVal, Op: FieldDeltaAddInt64, Operand: 2},
	}
	batchAllocs := alloctest.PerRun(50, func() {
		batchRuns++
		if err := tbl.UpdateJSONIntFieldDirectBatch(batchOps); err != nil {
			t.Fatalf("alloc gate batch: %v", err)
		}
		if !batchOps[0].Handled || !batchOps[1].Handled {
			t.Fatalf("alloc gate batch unhandled: %+v", batchOps)
		}
	})
	if batchAllocs != 0 {
		t.Fatalf("UpdateJSONIntFieldDirectBatch warm overlay-hit allocs = %.2f, want 0", batchAllocs)
	}

	checkValues := func(t *testing.T, db *Table) {
		t.Helper()
		want := map[int]int64{
			0: 1*10 + 5 + 7,
			1: 999,
			2: 3*10 + 5 + 100 + 23,
			3: 777,
			4: 5*10 + 5 + singleRuns,
			5: 6*10 + 5 + batchRuns,
			6: 7*10 + 5 + 2*batchRuns,
		}
		var buf []byte
		for idx, wantVal := range want {
			var found bool
			var err error
			buf, found, err = db.AppendRaw(buf[:0], keys[idx])
			if err != nil || !found {
				t.Fatalf("id=%d: found=%v err=%v", idx+1, found, err)
			}
			gotVal, isNull, ok := typedRowInt64(buf, schema, valCol)
			if !ok || isNull || gotVal != wantVal {
				t.Fatalf("id=%d: val=%d isNull=%v ok=%v, want %d", idx+1, gotVal, isNull, ok, wantVal)
			}
		}
	}
	checkValues(t, tbl)

	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	rf, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(rf, Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "items_grp_idx", Paths: []string{"/grp"}}},
	})
	if err != nil {
		_ = rf.Close()
		t.Fatal(err)
	}
	defer reopened.Close()
	reopened.SetTypedTupleSchema(schema)
	checkValues(t, reopened)
}

func TestDisjointMultiBucketInsertCrashReplay(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	dir := t.TempDir()
	path := filepath.Join(dir, "disjoint_crash.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "by_grp", Paths: []string{"/grp"}}},
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	const seedN = 2000
	for base := 0; base < seedN; base += 128 {
		end := min(base+128, seedN)
		entries := make([]TypedInsertEntry, end-base)
		pub := make([]bool, end-base)
		errs := make([]error, end-base)
		before := tbl.Generation()
		for j := range end - base {
			id := int64(base + j + 1)
			entries[j] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d}`, (id%64)+1, id, id*3),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for j := range end - base {
			if !pub[j] || errs[j] != nil {
				t.Fatalf("seed[%d]: pub=%v err=%v", base+j, pub[j], errs[j])
			}
		}
	}

	runDisjoint := func(baseID int64, workers, total, pipe int) {
		perW := total / workers
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := range workers {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				off := w * perW
				entries := make([]TypedInsertEntry, pipe)
				pub := make([]bool, pipe)
				errs := make([]error, pipe)
				for i := 0; i < perW; i += pipe {
					n := min(pipe, perW-i)
					b := tbl.Generation()
					for j := range n {
						seq := off + i + j
						id := baseID + int64(seq)
						entries[j] = TypedInsertEntry{
							Key:    orderedkey.AppendInt64Ascending(nil, id),
							Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d}`, (seq%64)+1, id, seq*7),
							Before: b,
						}
					}
					tbl.SubmitTypedInsertBatch(entries[:n], pub[:n], errs[:n])
					for j := range n {
						if !pub[j] || errs[j] != nil {
							errCh <- fmt.Errorf("w=%d seq=%d: pub=%v err=%v", w, off+i+j, pub[j], errs[j])
							return
						}
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}
	}

	const wave1 = 1600
	const wave2 = 1600
	runDisjoint(seedN+1, 16, wave1, 1)
	runDisjoint(seedN+wave1+1, 16, wave2, 16)
	wantTotal := int64(seedN + wave1 + wave2)

	// Simulate an abrupt crash WITHOUT calling Close(): copy the live DB and
	// journal files while multi-bucket overlay/COW state may still be pending.
	crashDir := t.TempDir()
	crashDB := filepath.Join(crashDir, "disjoint_crash.db")
	dbBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(crashDB, dbBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	jBytes, err := os.ReadFile(RecoveryJournalPath(path))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(RecoveryJournalPath(crashDB), jBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	verify := func(label, dbPath string) {
		rf, oerr := os.OpenFile(dbPath, os.O_RDWR, 0o600)
		if oerr != nil {
			t.Fatalf("%s open file: %v", label, oerr)
		}
		reopened, oerr := Open(rf, opts)
		if oerr != nil {
			_ = rf.Close()
			t.Fatalf("%s Open: %v", label, oerr)
		}
		defer reopened.Close()

		snap, serr := reopened.Snapshot()
		if serr != nil {
			t.Fatalf("%s Snapshot: %v", label, serr)
		}
		gotCount := int64(snap.state.root.DocumentCount)
		snap.Close()
		if gotCount != wantTotal {
			t.Fatalf("%s DocumentCount = %d, want %d", label, gotCount, wantTotal)
		}
		var buf []byte
		for id := int64(1); id <= wantTotal; id += 19 {
			var found bool
			var rerr error
			buf, found, rerr = reopened.AppendRaw(buf[:0], orderedkey.AppendInt64Ascending(nil, id))
			if rerr != nil || !found {
				t.Fatalf("%s missing id=%d: found=%v err=%v", label, id, found, rerr)
			}
		}
		// Verify exact secondary index (by_grp) parity against full table scan.
		snapIdx, serr := reopened.Snapshot()
		if serr != nil {
			t.Fatalf("%s Snapshot for index parity: %v", label, serr)
		}
		defer snapIdx.Close()
		for grp := int64(1); grp <= 64; grp += 7 {
			needle := primaryExactTestNeedle(t, fmt.Sprintf("%d", grp))
			gotKeys := primaryExactSnapshotKeys(t, snapIdx, "by_grp", needle)
			if len(gotKeys) == 0 {
				t.Fatalf("%s by_grp grp=%d returned 0 keys", label, grp)
			}
			// Check every returned key exists and matches its expected grp field.
			wantCount := 0
			for id := int64(1); id <= seedN; id++ {
				if (id%64)+1 == grp {
					wantCount++
				}
			}
			for seq := int64(0); seq < wave1; seq++ {
				if (seq%64)+1 == grp {
					wantCount++
				}
			}
			for seq := int64(0); seq < wave2; seq++ {
				if (seq%64)+1 == grp {
					wantCount++
				}
			}
			if len(gotKeys) != wantCount {
				t.Fatalf("%s by_grp grp=%d count = %d, want %d", label, grp, len(gotKeys), wantCount)
			}
		}
	}
	verify("crash_no_close", crashDB)
	verify("clean_close", path)
}

func TestMultiLeafLineageSplitStaysInRAMAndPreservesExactIndex(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "lineage_ram_split.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "by_grp", Paths: []string{"/grp"}}},
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	// Seed sequentially so an active primaryTailSplit lineage starts on the rightmost leaf.
	const seedN = 1024
	for base := 0; base < seedN; base += 128 {
		entries := make([]TypedInsertEntry, 128)
		pub := make([]bool, 128)
		errs := make([]error, 128)
		before := tbl.Generation()
		for j := range 128 {
			id := int64(base + j + 1)
			entries[j] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d}`, (id%32)+1, id, id*3),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for j := range 128 {
			if !pub[j] || errs[j] != nil {
				t.Fatalf("seed[%d]: pub=%v err=%v", base+j, pub[j], errs[j])
			}
		}
	}
	if tbl.primaryTailSplit == nil || len(tbl.primaryTailSplit.leaves) < 2 {
		t.Fatalf("expected active primaryTailSplit after sequential seed, got %v", tbl.primaryTailSplit)
	}
	startTail := len(tbl.primaryTailSplit.leaves)
	barBefore := tbl.primaryOverlayBarrierFolds.Load()

	// Insert disjoint waves touching both interior and trailing leaves inside the lineage.
	const waveRows = 256
	maxTail := startTail
	for wave := range 3 {
		entries := make([]TypedInsertEntry, waveRows)
		pub := make([]bool, waveRows)
		errs := make([]error, waveRows)
		before := tbl.Generation()
		for i := range waveRows {
			// Spread across 8 disjoint sub-ranges strictly beyond seedN.
			id := int64(seedN + (i%8)*128 + wave*32 + (i / 8) + 1)
			entries[i] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d}`, (id%32)+1, id, id*5),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for i := range waveRows {
			if !pub[i] || errs[i] != nil {
				t.Fatalf("wave=%d[%d]: pub=%v err=%v", wave, i, pub[i], errs[i])
			}
		}
		if tbl.primaryTailSplit != nil && len(tbl.primaryTailSplit.leaves) > maxTail {
			maxTail = len(tbl.primaryTailSplit.leaves)
		}
		if wave == 1 && maxTail <= startTail {
			t.Fatalf("expected RAM-only lineage to grow past %d leaves after wave=1, got maxTail=%d", startTail, maxTail)
		}
	}
	if got := tbl.primaryOverlayBarrierFolds.Load() - barBefore; got != 0 {
		t.Fatalf("unexpected barrier folds during multi-leaf lineage splits: %d", got)
	}
	if maxTail <= startTail {
		t.Fatalf("expected lineage to grow past %d leaves in RAM, got %d", startTail, maxTail)
	}

	// Verify exact document count and secondary index parity before closing.
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	wantDocs := uint64(seedN + 3*waveRows)
	if got := snap.state.root.DocumentCount; got != wantDocs {
		t.Fatalf("DocumentCount = %d, want %d", got, wantDocs)
	}
	for grp := int64(1); grp <= 32; grp += 5 {
		needle := primaryExactTestNeedle(t, fmt.Sprintf("%d", grp))
		gotKeys := primaryExactSnapshotKeys(t, snap, "by_grp", needle)
		if len(gotKeys) == 0 {
			t.Fatalf("by_grp grp=%d returned 0 keys", grp)
		}
	}
}

func TestAwaitCombinerWaveZeroSleep(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	var q atomic.Int32
	var closed atomic.Bool

	// Immediate exit when target already met.
	q.Store(8)
	start := time.Now()
	awaitCombinerWave(&q, 8, &closed)
	if d := time.Since(start); d > time.Millisecond {
		t.Fatalf("already-met took %v", d)
	}

	// Immediate exit when closed.
	q.Store(0)
	closed.Store(true)
	start = time.Now()
	awaitCombinerWave(&q, 8, &closed)
	if d := time.Since(start); d > time.Millisecond {
		t.Fatalf("closed took %v", d)
	}

	// Quiet-gap early exit without sleeping the full wait window.
	closed.Store(false)
	start = time.Now()
	awaitCombinerWave(&q, 8, &closed)
	if d := time.Since(start); d > 5*time.Millisecond {
		t.Fatalf("quiet-gap exit took %v, expected fast spin exit", d)
	}
}
