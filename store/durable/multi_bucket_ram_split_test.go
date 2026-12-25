package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/store"
)

func TestMultiBucketRAMSplitKeepsOverlayLiveAndPreservesExactIndex(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "multibucket_ram_split.db")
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

	const seedN = 10000
	for base := 0; base < seedN; base += 256 {
		n := min(256, seedN-base)
		entries := make([]TypedInsertEntry, n)
		pub := make([]bool, n)
		errs := make([]error, n)
		before := tbl.Generation()
		for j := range n {
			id := int64(base + j + 1)
			entries[j] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d,"body":"consensus raft quorum wal checkpoint replica shard leader"}`, (id%64)+1, id, id*3),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for j := range n {
			if !pub[j] || errs[j] != nil {
				t.Fatalf("seed[%d]: pub=%v err=%v", base+j, pub[j], errs[j])
			}
		}
	}

	barBefore := tbl.primaryOverlayBarrierFolds.Load()
	ckptBefore := tbl.automaticCheckpoints.Load()
	// A fold can end the split before the burst does.
	var split atomic.Bool
	runDisjoint := func(baseID int64, conns, total, pipe int) {
		var wg sync.WaitGroup
		per := total / conns
		for w := range conns {
			wg.Add(1)
			off := w * per
			go func() {
				defer wg.Done()
				entries := make([]TypedInsertEntry, pipe)
				pub := make([]bool, pipe)
				errs := make([]error, pipe)
				for i := 0; i < per; i += pipe {
					n := min(pipe, per-i)
					before := tbl.Generation()
					for j := range n {
						id := baseID + int64(off+i+j)
						entries[j] = TypedInsertEntry{
							Key:    orderedkey.AppendInt64Ascending(nil, id),
							Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d,"body":"consensus raft quorum wal checkpoint replica shard leader"}`, (id%64)+1, id, id*7),
							Before: before,
						}
					}
					tbl.SubmitTypedInsertBatch(entries[:n], pub[:n], errs[:n])
					if tbl.overlay().ramSplitActive.Load() {
						split.Store(true)
					}
					for j := range n {
						if !pub[j] || errs[j] != nil {
							t.Errorf("baseID=%d w=%d i=%d: pub=%v err=%v", baseID, w, i+j, pub[j], errs[j])
							return
						}
					}
				}
			}()
		}
		wg.Wait()
	}

	runDisjoint(seedN+1, 16, 2000, 1)
	if !split.Load() && tbl.primaryTailSplit == nil {
		t.Fatalf("expected RAM split or lineage active after 16c pipe=1 disjoint burst (ovB=%d pp=%d bar=%d ckpt=%d)",
			tbl.overlay().bucketCount.Load(), len(tbl.primaryPendingParents),
			tbl.primaryOverlayBarrierFolds.Load()-barBefore,
			tbl.automaticCheckpoints.Load()-ckptBefore)
	}
	if got := tbl.primaryOverlayBarrierFolds.Load() - barBefore; got != 0 {
		t.Fatalf("unexpected barrier folds during 16c pipe=1 burst: %d", got)
	}
	if got := tbl.automaticCheckpoints.Load() - ckptBefore; got != 0 {
		t.Fatalf("unexpected automatic checkpoints during 16c pipe=1 burst: %d", got)
	}

	// Interleaved Snapshot flushes ramSplits + remaining overlay cleanly without ErrGenerationOrder.
	snap1, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot after pipe=1 burst: %v", err)
	}
	if got := snap1.state.root.DocumentCount; got != seedN+2000 {
		snap1.Close()
		t.Fatalf("snap1 DocumentCount = %d, want %d", got, seedN+2000)
	}
	snap1.Close()
	if tbl.overlay().ramSplitActive.Load() {
		t.Fatalf("expected ramSplitActive=false after Snapshot flush")
	}

	// Run a second disjoint burst with pipe=16 right after the Snapshot flush.
	barBefore = tbl.primaryOverlayBarrierFolds.Load()
	runDisjoint(seedN+2001, 16, 2000, 16)
	if got := tbl.primaryOverlayBarrierFolds.Load() - barBefore; got != 0 {
		t.Fatalf("unexpected barrier folds during 16c pipe=16 burst: %d", got)
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot after pipe=16 burst: %v", err)
	}
	defer snap2.Close()
	const wantTotal = seedN + 4000
	if got := snap2.state.root.DocumentCount; got != wantTotal {
		t.Fatalf("snap2 DocumentCount = %d, want %d", got, wantTotal)
	}
	for grp := int64(1); grp <= 64; grp += 9 {
		wantCount := 0
		for id := int64(1); id <= wantTotal; id++ {
			if (id%64)+1 == grp {
				wantCount++
			}
		}
		needle := primaryExactTestNeedle(t, fmt.Sprintf("%d", grp))
		gotKeys := primaryExactSnapshotKeys(t, snap2, "by_grp", needle)
		if len(gotKeys) != wantCount {
			t.Fatalf("by_grp=%d count = %d, want %d", grp, len(gotKeys), wantCount)
		}
	}
}

func TestMultiBucketRAMSplitCrashReplay(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "multibucket_ram_crash.db")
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

	const seedN = 10000
	for base := 0; base < seedN; base += 256 {
		n := min(256, seedN-base)
		entries := make([]TypedInsertEntry, n)
		pub := make([]bool, n)
		errs := make([]error, n)
		before := tbl.Generation()
		for j := range n {
			id := int64(base + j + 1)
			entries[j] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d,"body":"consensus raft quorum wal checkpoint replica shard leader"}`, (id%64)+1, id, id*3),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for j := range n {
			if !pub[j] || errs[j] != nil {
				t.Fatalf("seed[%d]: pub=%v err=%v", base+j, pub[j], errs[j])
			}
		}
	}

	// Deterministic multi-bucket setup: insert 1 row into 8 disjoint existing
	// keys' regions so primaryUnifiedOverlay holds multiple dirty buckets (ovB >= 2)
	// before the concurrent 16c burst triggers RAM-only splits.
	seedOverlay := make([]TypedInsertEntry, 8)
	pubSeed := make([]bool, 8)
	errSeed := make([]error, 8)
	beforeSeed := tbl.Generation()
	for i := range 8 {
		id := int64((i+1)*1000 + 1)
		seedOverlay[i] = TypedInsertEntry{
			Key:    orderedkey.AppendInt64Ascending(nil, id),
			Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d,"body":"consensus raft quorum wal checkpoint replica shard leader"}`, (id%64)+1, id, id*11),
			Before: beforeSeed,
		}
	}
	tbl.SubmitTypedInsertBatch(seedOverlay, pubSeed, errSeed)
	for i := range 8 {
		if !pubSeed[i] || errSeed[i] != nil {
			t.Fatalf("seedOverlay[%d]: pub=%v err=%v", i, pubSeed[i], errSeed[i])
		}
	}
	// Drive 16 disjoint workers so ramSplitActive=true and ovB>1 simultaneously.
	const burstN = 4000
	var wg sync.WaitGroup
	per := burstN / 16
	for w := range 16 {
		wg.Add(1)
		off := w * per
		go func() {
			defer wg.Done()
			entries := make([]TypedInsertEntry, 16)
			pub := make([]bool, 16)
			errs := make([]error, 16)
			for i := 0; i < per; i += 16 {
				n := min(16, per-i)
				before := tbl.Generation()
				for j := range n {
					id := int64(seedN + off + i + j + 1)
					entries[j] = TypedInsertEntry{
						Key:    orderedkey.AppendInt64Ascending(nil, id),
						Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d,"body":"consensus raft quorum wal checkpoint replica shard leader"}`, (id%64)+1, id, id*5),
						Before: before,
					}
				}
				tbl.SubmitTypedInsertBatch(entries[:n], pub[:n], errs[:n])
				for j := range n {
					if !pub[j] || errs[j] != nil {
						t.Errorf("w=%d i=%d: pub=%v err=%v", w, i+j, pub[j], errs[j])
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	if !tbl.overlay().ramSplitActive.Load() && tbl.primaryTailSplit == nil {
		t.Fatalf("expected ramSplitActive or tailSplit active before simulated crash (ovB=%d pp=%d)",
			tbl.overlay().bucketCount.Load(), len(tbl.primaryPendingParents))
	}

	// Simulate an abrupt crash WITHOUT calling Close().
	crashDir := t.TempDir()
	crashDB := filepath.Join(crashDir, "crash.db")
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
			t.Fatalf("%s open: %v", label, oerr)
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
		defer snap.Close()
		const wantTotal = seedN + burstN
		if got := snap.state.root.DocumentCount; got != wantTotal {
			t.Fatalf("%s DocumentCount = %d, want %d", label, got, wantTotal)
		}
		var buf []byte
		for id := int64(1); id <= wantTotal; id += 37 {
			var found bool
			var rerr error
			buf, found, rerr = reopened.AppendRaw(buf[:0], orderedkey.AppendInt64Ascending(nil, id))
			if rerr != nil || !found {
				t.Fatalf("%s missing id=%d: found=%v err=%v", label, id, found, rerr)
			}
		}
		for grp := int64(1); grp <= 64; grp += 11 {
			wantCount := 0
			for id := int64(1); id <= wantTotal; id++ {
				if (id%64)+1 == grp {
					wantCount++
				}
			}
			needle := primaryExactTestNeedle(t, fmt.Sprintf("%d", grp))
			gotKeys := primaryExactSnapshotKeys(t, snap, "by_grp", needle)
			if len(gotKeys) != wantCount {
				t.Fatalf("%s by_grp=%d count = %d, want %d", label, grp, len(gotKeys), wantCount)
			}
		}
	}
	verify("crash_no_close", crashDB)
	verify("clean_close", path)
}
