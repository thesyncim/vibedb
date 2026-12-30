package durable

import (
	"bytes"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

func (c *Table) buildOnlineCompactionGeneration(
	snapshot *Snapshot,
	manifestStore *storeio.GenerationMigrationManifestStore,
	manifest storeio.GenerationMigrationManifest,
) (onlineCompactionBuild, error) {
	growFn := func(bytes, logicalIDs uint64) (storeio.UnrootedGenerationReservation, storeio.GenerationMigrationManifest, error) {
		return c.growOnlineMigrationStaging(manifestStore, bytes, logicalIDs)
	}
	result, sink, err := c.buildOnlineCompactionGenerationStage(snapshot, manifestStore, manifest, growFn)
	if err != nil {
		return result, err
	}
	if err := sink.Sync(); err != nil {
		return result, err
	}
	if result.retirement, err = c.stageOnlineCompactionRetirementList(manifestStore, manifest, sink, result); err != nil {
		return result, err
	}
	return result, nil
}

func TestOnlineCompactionManifestAndChainedExtentSurviveReopen(t *testing.T) {
	file, _ := buildPrimaryOpenTestFile(t)
	collection, err := Open(file, Options{})
	if err != nil {
		t.Fatal(err)
	}
	collection.writer.Lock()
	manifestStore, manifest, err := collection.beginOnlineGenerationMigrationLocked()
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	state := collection.state.Load()
	if state.root.MigrationManifestOffset == 0 || manifest.SourceGeneration != state.root.Generation ||
		manifest.SourcePrimaryRoot != state.root.PrimaryRoot {
		t.Fatalf("state=%+v manifest=%+v", state.root, manifest)
	}
	data, linked, err := collection.growOnlineMigrationStaging(manifestStore, 64<<10, 16)
	if err != nil {
		t.Fatal(err)
	}
	if data.Length != uint64(collection.options.MaxPageSize) || linked.StagingExtentCount != 1 ||
		linked.StagingChainTail == (storeio.PageRef{}) || linked.PendingExtentBytes != 0 {
		t.Fatalf("data=%+v linked=%+v", data, linked)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedState := reopened.state.Load()
	if reopenedState.root.MigrationManifestOffset != state.root.MigrationManifestOffset {
		t.Fatalf("manifest locator after reopen=%d want=%d", reopenedState.root.MigrationManifestOffset, state.root.MigrationManifestOffset)
	}
	reopenedStore, err := storeio.OpenGenerationMigrationManifestStore(file, int64(reopenedState.root.MigrationManifestOffset))
	if err != nil {
		t.Fatal(err)
	}
	reopenedManifest, err := reopenedStore.Load()
	if err != nil || reopenedManifest.StagingChainTail != linked.StagingChainTail ||
		reopenedManifest.TargetFileEnd != linked.TargetFileEnd {
		t.Fatalf("reopened manifest=%+v err=%v", reopenedManifest, err)
	}
	if _, err := reopened.CompactOnline(); err != nil {
		t.Fatalf("resume compaction after allocation crash cut: %v", err)
	}
	if resumed := reopened.state.Load(); resumed.root.MigrationManifestOffset != 0 {
		t.Fatalf("resumed manifest locator=%d", resumed.root.MigrationManifestOffset)
	}
}

func TestCompactOnlineRebuildsExactIndexesAndResidentEpoch(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "online-compact-indexed-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testBatchOptions(16)
	options.Indexes = []store.IndexDefinition{{Name: "country", Paths: []string{"/country"}}}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	for key, country := range map[string]string{"a": "pt", "b": "us", "c": "pt"} {
		if _, err := collection.Put([]byte(key), []byte(`{"country":"`+country+`"}`)); err != nil {
			t.Fatal(err)
		}
	}
	needle := primaryExactTestNeedle(t, `"pt"`)
	if got := primaryExactTestKeys(t, collection, "country", needle); len(got) != 2 {
		t.Fatalf("before keys=%v", got)
	}
	oldEpoch := collection.primaryEpoch
	if _, err := collection.CompactOnline(); err != nil {
		t.Fatal(err)
	}
	if collection.primaryEpoch == oldEpoch {
		t.Fatal("resident exact epoch was not atomically replaced")
	}
	if got := primaryExactTestKeys(t, collection, "country", needle); len(got) != 2 {
		t.Fatalf("after keys=%v", got)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := primaryExactTestKeys(t, reopened, "country", needle); len(got) != 2 {
		t.Fatalf("reopened keys=%v", got)
	}
}

func TestCompactOnlinePreservesOpaqueInlineAndOverflowValues(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "online-compact-opaque-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testBatchOptions(8)
	options.OpaqueValues = true
	options.InlineValueBytes = 64
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	inline := []byte{0xff, 0, 1, 2}
	overflow := bytes.Repeat([]byte{0, 0xfe, 0x80}, 100)
	if _, err := collection.Put([]byte("inline"), inline); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("overflow"), overflow); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.CompactOnline(); err != nil {
		t.Fatal(err)
	}
	assertOpaqueValue(t, collection, []byte("inline"), inline)
	assertOpaqueValue(t, collection, []byte("overflow"), overflow)
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertOpaqueValue(t, reopened, []byte("inline"), inline)
	assertOpaqueValue(t, reopened, []byte("overflow"), overflow)
}

func TestCompactOnlineInstallsReopenableServingRoot(t *testing.T) {
	file, _ := buildPrimaryOpenTestFile(t)
	collection, err := Open(file, Options{})
	if err != nil {
		t.Fatal(err)
	}
	before := collection.state.Load()
	report, err := collection.CompactOnline()
	if err != nil {
		t.Fatal(err)
	}
	after := collection.state.Load()
	if report.Documents != 1000 || report.SourceFileEnd < before.fileEnd ||
		after.root.PrimaryRoot == before.root.PrimaryRoot || after.root.Generation <= before.root.Generation ||
		report.StagingAllocatedBytes == 0 || report.InstalledFileEnd > after.fileEnd ||
		after.root.MigrationManifestOffset != 0 || collection.Stats().PendingRetiredExtents == 0 {
		t.Fatalf("report=%+v before=%+v after=%+v", report, before, after)
	}
	rows := 0
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.RangeRaw(func(_, _ []byte) error { rows++; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if rows != 1000 {
		t.Fatalf("rows=%d", rows)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if verified, verifyErr := Verify(file); verifyErr != nil || !verified.OK() {
		layout, _ := storeio.MutableStoreLayout(uint32(after.root.PageSize))
		for slot, offset := range layout.RootOffsets {
			buf := make([]byte, storeio.InlineSuperblockSize)
			_, _ = file.ReadAt(buf, int64(offset))
			inline, decodeErr := storeio.DecodeInlineSuperblock(buf)
			t.Logf("slot=%d inline=%+v decode=%v", slot, inline, decodeErr)
		}
		t.Fatalf("verify before reopen: report=%+v err=%v", verified, verifyErr)
	}
	reopened, err := Open(file, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rows = 0
	snapshot, err = reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.RangeRaw(func(_, _ []byte) error { rows++; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if rows != 1000 {
		t.Fatalf("reopened rows=%d", rows)
	}
}

func TestOnlineCompactionRecoveryAbandonsReadyManifestWhoseInstallNeverLanded(t *testing.T) {
	verifyAllRows := func(t *testing.T, coll *Table, want map[string][]byte) {
		t.Helper()
		snap, err := coll.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		got := make(map[string][]byte, len(want))
		if err := snap.RangeRaw(func(k, v []byte) error {
			got[string(k)] = append([]byte(nil), v...)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("live rows=%d want=%d", len(got), len(want))
		}
		for k, wantV := range want {
			if !bytes.Equal(got[k], wantV) {
				t.Fatalf("key %q value mismatch", k)
			}
		}
	}

	snapshotMap := func(t *testing.T, coll *Table) map[string][]byte {
		t.Helper()
		snap, err := coll.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		want := make(map[string][]byte, 1000)
		if err := snap.RangeRaw(func(k, v []byte) error {
			want[string(k)] = append([]byte(nil), v...)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return want
	}

	t.Run("source_generation_below_target", func(t *testing.T) {
		file, _ := buildPrimaryOpenTestFile(t)
		collection, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		want := snapshotMap(t, collection)

		collection.writer.Lock()
		manifestStore, manifest, err := collection.beginOnlineGenerationMigrationLocked()
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		state := collection.state.Load()
		if state.root.Generation != manifest.SourceGeneration ||
			state.root.Generation >= manifest.TargetGeneration {
			t.Fatalf("unexpected pre-crash state gen=%d source=%d target=%d",
				state.root.Generation, manifest.SourceGeneration, manifest.TargetGeneration)
		}
		// The Ready advance landed but the install root did not: the root
		// carries no install marker, so open abandons the migration.
		ready := manifest
		ready.Phase = storeio.GenerationMigrationReady
		ready.CapturedSequence = state.root.Generation
		ready.AppliedSequence = state.root.Generation
		ready.TargetPrimaryRoot = storeio.PageRef{
			Offset:     state.fileEnd,
			Length:     uint32(collection.options.PageSize),
			LogicalID:  state.root.NextLogicalID,
			Generation: manifest.TargetGeneration,
			Kind:       storeio.PagePrimaryCatalog,
		}
		setReadyRetirementListForTest(&ready, storeio.GenerationMigrationRetirementListHead{}, collection.options.PageSize)
		if err := manifestStore.Advance(ready); err != nil {
			t.Fatal(err)
		}
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		// Guard check: direct retirement must refuse while source root is active.
		if err := reopened.retirePublishedOnlineMigration(); err == nil {
			t.Fatal("retirePublishedOnlineMigration succeeded while source root is active")
		}
		// CompactOnline must abandon the unpublished manifest and preserve all
		// live source data instead of retiring SourcePrimaryRoot.
		if _, err := reopened.CompactOnline(); err != nil {
			t.Fatalf("CompactOnline recovery failed: %v", err)
		}
		if after := reopened.state.Load(); after.root.MigrationManifestOffset != 0 {
			t.Fatalf("MigrationManifestOffset=%d want 0", after.root.MigrationManifestOffset)
		}
		verifyAllRows(t, reopened, want)
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
		if report, err := Verify(file); err != nil || !report.OK() {
			t.Fatalf("Verify failed: report=%+v err=%v", report, err)
		}
		reopened2, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened2.Close()
		verifyAllRows(t, reopened2, want)
	})

	t.Run("after_staging_grow_captured_sequence_matches_root", func(t *testing.T) {
		file, _ := buildPrimaryOpenTestFile(t)
		collection, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		want := snapshotMap(t, collection)

		collection.writer.Lock()
		manifestStore, _, err := collection.beginOnlineGenerationMigrationLocked()
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		data, linked, err := collection.growOnlineMigrationStaging(manifestStore, 64<<10, 16)
		if err != nil {
			t.Fatal(err)
		}
		state := collection.state.Load()
		if state.root.Generation < linked.TargetGeneration ||
			state.root.PrimaryRoot != linked.SourcePrimaryRoot {
			t.Fatalf("unexpected post-grow state=%+v manifest=%+v", state.root, linked)
		}
		// The manifest is Ready while the root is still the post-grow source
		// root (Generation == CapturedSequence >= TargetGeneration) with no
		// install marker.
		ready := linked
		ready.Phase = storeio.GenerationMigrationReady
		ready.CapturedSequence = state.root.Generation
		ready.AppliedSequence = state.root.Generation
		ready.TargetPrimaryRoot = storeio.PageRef{
			Offset:     data.Offset,
			Length:     uint32(collection.options.PageSize),
			LogicalID:  data.FirstLogicalID,
			Generation: linked.TargetGeneration,
			Kind:       storeio.PagePrimaryCatalog,
		}
		setReadyRetirementListForTest(&ready, storeio.GenerationMigrationRetirementListHead{}, collection.options.PageSize)
		if err := manifestStore.Advance(ready); err != nil {
			t.Fatal(err)
		}
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reopened.CompactOnline(); err != nil {
			t.Fatalf("CompactOnline recovery after staging grow failed: %v", err)
		}
		if after := reopened.state.Load(); after.root.MigrationManifestOffset != 0 {
			t.Fatalf("MigrationManifestOffset=%d want 0", after.root.MigrationManifestOffset)
		}
		verifyAllRows(t, reopened, want)
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
		if report, err := Verify(file); err != nil || !report.OK() {
			t.Fatalf("Verify failed: report=%+v err=%v", report, err)
		}
		reopened2, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened2.Close()
		verifyAllRows(t, reopened2, want)
	})

	t.Run("ready_manifest_after_durable_target_superblock", func(t *testing.T) {
		file, _ := buildPrimaryOpenTestFile(t)
		collection, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		want := snapshotMap(t, collection)

		collection.writer.Lock()
		manifestStore, manifest, err := collection.beginOnlineGenerationMigrationLocked()
		if err != nil {
			collection.writer.Unlock()
			t.Fatal(err)
		}
		snap, err := collection.pinSnapshotLocked()
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		build, err := collection.buildOnlineCompactionGeneration(snap, manifestStore, manifest)
		if closeErr := snap.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if err != nil {
			t.Fatal(err)
		}

		collection.writer.Lock()
		current := collection.state.Load()
		generation := current.root.Generation + 1
		tx, err := collection.beginWriteTransaction(1, storeio.WriteTransactionOptions{
			StoreID: collection.storeID, Generation: generation,
			PageSize: uint32(collection.options.PageSize), FileEnd: current.fileEnd,
			NextLogicalID: current.root.NextLogicalID,
		})
		if err != nil {
			collection.writer.Unlock()
			t.Fatal(err)
		}
		target := current.root
		target.Generation = generation
		target.MigrationInstalledGeneration = generation
		target.PrimaryRoot = build.primary
		target.ExactIndexRoot = build.exact
		if build.catalog.Head != (storeio.PageRef{}) {
			target.PageCatalogHead = build.catalog.Head
			target.PageCatalogDigest = build.catalog.Digest
			target.PageCatalogBytes = build.catalog.Bytes
		}
		descriptor, err := emptyMigrationPublicationDescriptor()
		if err != nil {
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		ready, err := manifestStore.Load()
		if err != nil {
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		ready.Phase = storeio.GenerationMigrationReady
		ready.CapturedSequence = current.root.Generation
		ready.AppliedSequence = current.root.Generation
		ready.TargetPrimaryRoot = build.primary
		ready.TargetExactIndexRoot = build.exact
		ready.TargetCatalogHead = build.catalog.Head
		setReadyRetirementListForTest(&ready, build.retirement, collection.options.PageSize)
		if err := manifestStore.Advance(ready); err != nil {
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		nextState := &fileStoreState{root: target, fileEnd: current.fileEnd, freeHead: current.freeHead}
		collection.snapshotGate.Lock()
		collection.beginReaderFence()
		if err := storeio.PublishStagedStateConditional(tx, current.root, target, collection.inlineFree, descriptor); err != nil {
			collection.endReaderFence()
			collection.snapshotGate.Unlock()
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		build.router.AdvanceGeneration(generation)
		collection.primaryRouter.Store(build.router)
		collection.pageValidator.update(nextState)
		collection.publishFileState(nextState)
		collection.endReaderFence()
		collection.snapshotGate.Unlock()
		if collection.deferredCanonicalLane() {
			err = collection.flushPublishedPhysicalLocked()
		} else {
			err = collection.waitPublished(generation)
		}
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		// Crash before manifestStore.Advance(GenerationMigrationPublished):
		// target superblock is durable on disk while manifest is still Ready.
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reopened.CompactOnline(); err != nil {
			t.Fatalf("CompactOnline recovery after durable target superblock failed: %v", err)
		}
		if after := reopened.state.Load(); after.root.MigrationManifestOffset != 0 {
			t.Fatalf("MigrationManifestOffset=%d want 0", after.root.MigrationManifestOffset)
		}
		verifyAllRows(t, reopened, want)
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
		if report, err := Verify(file); err != nil || !report.OK() {
			t.Fatalf("Verify failed: report=%+v err=%v", report, err)
		}
		reopened2, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened2.Close()
		verifyAllRows(t, reopened2, want)
	})

	t.Run("ready_manifest_before_target_superblock_with_foreground_write_after_reopen", func(t *testing.T) {
		file, _ := buildPrimaryOpenTestFile(t)
		collection, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		want := snapshotMap(t, collection)

		collection.writer.Lock()
		manifestStore, _, err := collection.beginOnlineGenerationMigrationLocked()
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		data, linked, err := collection.growOnlineMigrationStaging(manifestStore, 64<<10, 16)
		if err != nil {
			t.Fatal(err)
		}
		state := collection.state.Load()
		ready := linked
		ready.Phase = storeio.GenerationMigrationReady
		ready.CapturedSequence = state.root.Generation
		ready.AppliedSequence = state.root.Generation
		ready.TargetPrimaryRoot = storeio.PageRef{
			Offset:     data.Offset,
			Length:     uint32(collection.options.PageSize),
			LogicalID:  data.FirstLogicalID,
			Generation: linked.TargetGeneration,
			Kind:       storeio.PagePrimaryCatalog,
		}
		setReadyRetirementListForTest(&ready, storeio.GenerationMigrationRetirementListHead{}, collection.options.PageSize)
		if err := manifestStore.Advance(ready); err != nil {
			t.Fatal(err)
		}
		// Crash after Ready manifest was synced, BEFORE target superblock was durable.
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		// Normal foreground write after reopen mutates PrimaryRoot and advances
		// Generation past CapturedSequence while sharing pages with SourcePrimaryRoot.
		postCrashVal := []byte(`{"post_crash":true}`)
		if _, err := reopened.Put([]byte("post-crash-key"), postCrashVal); err != nil {
			t.Fatal(err)
		}
		want["post-crash-key"] = postCrashVal
		if _, err := reopened.CompactOnline(); err != nil {
			t.Fatalf("CompactOnline after post-crash foreground write failed: %v", err)
		}
		if after := reopened.state.Load(); after.root.MigrationManifestOffset != 0 {
			t.Fatalf("MigrationManifestOffset=%d want 0", after.root.MigrationManifestOffset)
		}
		verifyAllRows(t, reopened, want)
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
		if report, err := Verify(file); err != nil || !report.OK() {
			t.Fatalf("Verify failed: report=%+v err=%v", report, err)
		}
		reopened2, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened2.Close()
		verifyAllRows(t, reopened2, want)
	})

	t.Run("ready_manifest_after_durable_target_superblock_with_foreground_write_after_reopen", func(t *testing.T) {
		file, _ := buildPrimaryOpenTestFile(t)
		collection, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		want := snapshotMap(t, collection)

		collection.writer.Lock()
		manifestStore, manifest, err := collection.beginOnlineGenerationMigrationLocked()
		if err != nil {
			collection.writer.Unlock()
			t.Fatal(err)
		}
		snap, err := collection.pinSnapshotLocked()
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		build, err := collection.buildOnlineCompactionGeneration(snap, manifestStore, manifest)
		if closeErr := snap.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if err != nil {
			t.Fatal(err)
		}

		collection.writer.Lock()
		current := collection.state.Load()
		generation := current.root.Generation + 1
		tx, err := collection.beginWriteTransaction(1, storeio.WriteTransactionOptions{
			StoreID: collection.storeID, Generation: generation,
			PageSize: uint32(collection.options.PageSize), FileEnd: current.fileEnd,
			NextLogicalID: current.root.NextLogicalID,
		})
		if err != nil {
			collection.writer.Unlock()
			t.Fatal(err)
		}
		target := current.root
		target.Generation = generation
		target.MigrationInstalledGeneration = generation
		target.PrimaryRoot = build.primary
		target.ExactIndexRoot = build.exact
		if build.catalog.Head != (storeio.PageRef{}) {
			target.PageCatalogHead = build.catalog.Head
			target.PageCatalogDigest = build.catalog.Digest
			target.PageCatalogBytes = build.catalog.Bytes
		}
		descriptor, err := emptyMigrationPublicationDescriptor()
		if err != nil {
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		ready, err := manifestStore.Load()
		if err != nil {
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		ready.Phase = storeio.GenerationMigrationReady
		ready.CapturedSequence = current.root.Generation
		ready.AppliedSequence = current.root.Generation
		ready.TargetPrimaryRoot = build.primary
		ready.TargetExactIndexRoot = build.exact
		ready.TargetCatalogHead = build.catalog.Head
		setReadyRetirementListForTest(&ready, build.retirement, collection.options.PageSize)
		if err := manifestStore.Advance(ready); err != nil {
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		nextState := &fileStoreState{root: target, fileEnd: current.fileEnd, freeHead: current.freeHead}
		collection.snapshotGate.Lock()
		collection.beginReaderFence()
		if err := storeio.PublishStagedStateConditional(tx, current.root, target, collection.inlineFree, descriptor); err != nil {
			collection.endReaderFence()
			collection.snapshotGate.Unlock()
			_ = tx.Abort()
			collection.writer.Unlock()
			t.Fatal(err)
		}
		build.router.AdvanceGeneration(generation)
		collection.primaryRouter.Store(build.router)
		collection.pageValidator.update(nextState)
		collection.publishFileState(nextState)
		collection.endReaderFence()
		collection.snapshotGate.Unlock()
		if collection.deferredCanonicalLane() {
			err = collection.flushPublishedPhysicalLocked()
		} else {
			err = collection.waitPublished(generation)
		}
		collection.writer.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		// Crash after target superblock is durable, BEFORE manifest Published advance.
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		postCrashVal := []byte(`{"post_crash_on_target":true}`)
		if _, err := reopened.Put([]byte("post-crash-target-key"), postCrashVal); err != nil {
			t.Fatal(err)
		}
		want["post-crash-target-key"] = postCrashVal
		if _, err := reopened.CompactOnline(); err != nil {
			t.Fatalf("CompactOnline after durable target + foreground write failed: %v", err)
		}
		if after := reopened.state.Load(); after.root.MigrationManifestOffset != 0 {
			t.Fatalf("MigrationManifestOffset=%d want 0", after.root.MigrationManifestOffset)
		}
		verifyAllRows(t, reopened, want)
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
		if report, err := Verify(file); err != nil || !report.OK() {
			t.Fatalf("Verify failed: report=%+v err=%v", report, err)
		}
		reopened2, err := Open(file, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened2.Close()
		verifyAllRows(t, reopened2, want)
	})
}

// setReadyRetirementListForTest gives a hand-made Ready manifest the
// retirement list a real build writes. A zero head fabricates a one-page list
// past the target root, for manifests whose target is never installed and
// whose list is therefore never read.
func setReadyRetirementListForTest(
	m *storeio.GenerationMigrationManifest, head storeio.GenerationMigrationRetirementListHead, pageSize int,
) {
	if head == (storeio.GenerationMigrationRetirementListHead{}) {
		offset := m.TargetPrimaryRoot.Offset + uint64(pageSize)
		head = storeio.GenerationMigrationRetirementListHead{
			Tail: storeio.PageRef{
				Offset: offset, LogicalID: m.TargetPrimaryRoot.LogicalID + 1,
				Generation: m.TargetGeneration, Length: uint32(pageSize),
				Kind: storeio.PageMigrationRetirementList,
			},
			Pages: 1, Entries: 1, Start: offset,
		}
	}
	m.RetirementList = head
	m.RetirementCursor = storeio.GenerationMigrationRetirementCursor{Page: head.Tail}
}
