package durable

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

func onlineIndexCrashSeed(t *testing.T) *store.Table {
	t.Helper()
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for row := range 200 {
		if err := builder.Append(
			[]byte(fmt.Sprintf("k%04d", row)),
			fmt.Appendf(nil, `{"group":"g%02d","row":%d}`, row%10, row),
		); err != nil {
			t.Fatal(err)
		}
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	return built
}

func runOnlineIndexFaultPass(
	t *testing.T,
	built *store.Table,
	options Options,
	controller *faultController,
	plan storeio.FaultPlan,
) (image journalCrashImage, records []storeio.FaultCommitRecord, faulted bool) {
	t.Helper()
	previousFactory := storeCommitterFactory
	storeCommitterFactory = controller.factory()
	defer func() { storeCommitterFactory = previousFactory }()
	controller.plan = plan
	controller.device = nil

	path := filepath.Join(t.TempDir(), "online-index-crash.vibe")
	file, err := os.OpenFile(
		path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateFromPrimary(built, file, options); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	collection, err := Open(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	device := controller.device
	if device == nil {
		_ = collection.Close()
		_ = file.Close()
		t.Fatal("fault device was not installed")
	}
	_, buildErr := collection.CreateIndex(store.IndexDefinition{
		Name: "by_group", Paths: []string{"/group"},
	})
	if buildErr == nil && !device.Faulted() {
		buildErr = collection.flushPhysicalForTest()
	}
	if !device.Faulted() && buildErr != nil {
		_ = collection.Close()
		_ = file.Close()
		t.Fatalf("clean online index build: %v", buildErr)
	}
	records = device.Records()
	faulted = device.Faulted()
	image.store, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	image.journal, err = os.ReadFile(path + ".rjournal")
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	_ = collection.Close()
	_ = file.Close()
	return image, records, faulted
}

func assertOnlineIndexCrashImage(
	t *testing.T,
	options Options,
	image journalCrashImage,
	label string,
) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "online-index-recover.vibe")
	if err := os.WriteFile(path, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if len(image.journal) != 0 {
		if err := os.WriteFile(path+".rjournal", image.journal, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options.Indexes = nil
	collection, err := Open(file, options)
	if err != nil {
		t.Fatalf("%s: atomic online-index image did not reopen: %v", label, err)
	}
	defer collection.Close()
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	indexes := snapshot.AppendIndexes(nil)
	_ = snapshot.Close()
	if len(indexes) == 0 {
		return // old root and old catalog won the crash
	}
	if len(indexes) != 1 || indexes[0].Name != "by_group" ||
		indexes[0].State != store.IndexReady {
		t.Fatalf("%s: recovered partial catalog = %+v", label, indexes)
	}
	needle := primaryExactTestNeedle(t, `"g03"`)
	if got, want := len(primaryExactTestKeys(
		t, collection, "by_group", needle,
	)), 20; got != want {
		t.Fatalf("%s: recovered index rows = %d, want %d",
			label, got, want)
	}
}

func TestOnlineCreateIndexAtomicCrashBoundary(t *testing.T) {
	built := onlineIndexCrashSeed(t)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Durability:         DurabilityBufferedVisible,
		CheckpointStrength: CheckpointFilesystem,
		GroupLimit:         1, CommitCoalesce: 0,
	}
	controller := &faultController{}
	_, records, faulted := runOnlineIndexFaultPass(
		t, built, options, controller,
		storeio.FaultPlan{Phase: storeio.FaultNone},
	)
	if faulted || len(records) == 0 {
		t.Fatalf("clean online build faulted=%v commits=%d",
			faulted, len(records))
	}
	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite,
		storeio.FaultAfterBarrier,
		storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync,
		storeio.FaultTornRoot,
	}
	exercised := 0
	for commit, record := range records {
		for _, phase := range phases {
			indexes := []int{0}
			if phase == storeio.FaultAfterDataWrite {
				indexes = make([]int, len(record.DataPages))
				for i := range indexes {
					indexes[i] = i
				}
			}
			for _, dataIndex := range indexes {
				plan := storeio.FaultPlan{
					Commit: commit, Phase: phase, DataIndex: dataIndex,
				}
				image, _, didFault := runOnlineIndexFaultPass(
					t, built, options, controller, plan,
				)
				if !didFault {
					continue
				}
				exercised++
				assertOnlineIndexCrashImage(
					t, options, image,
					fmt.Sprintf(
						"commit=%d phase=%d data=%d",
						commit, phase, dataIndex,
					),
				)
			}
		}
	}
	if exercised == 0 {
		t.Fatal("online index crash sweep exercised no fault point")
	}
}

func TestOnlineCreateIndexMatchesCanonicalAggregation(t *testing.T) {
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for row := range 900 {
		var raw []byte
		if row%7 == 0 {
			raw = fmt.Appendf(nil, `{"row":%d}`, row)
		} else {
			raw = fmt.Appendf(nil, `{"row":%d,"unique":%d}`, row, row)
		}
		if err := builder.Append([]byte(fmt.Sprintf("k%04d", row)), raw); err != nil {
			t.Fatal(err)
		}
	}
	source, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	definition := store.IndexDefinition{
		Name: "by_unique", Paths: []string{"/unique"},
	}
	options := Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
	}

	onlineFile, err := os.CreateTemp(t.TempDir(), "online-differential-*")
	if err != nil {
		t.Fatal(err)
	}
	defer onlineFile.Close()
	if _, err := CreateFromPrimary(source, onlineFile, options); err != nil {
		t.Fatal(err)
	}
	online, err := Open(onlineFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer online.Close()
	online.writer.Lock()
	if err := online.repartitionPrimaryForExactIndexLocked(context.Background()); err != nil {
		online.writer.Unlock()
		t.Fatal(err)
	}
	online.writer.Unlock()
	exact, err := store.CompileExactIndex(definition)
	if err != nil {
		t.Fatal(err)
	}
	build := onlineIndexBuild{
		exact: exact, buckets: make(map[storeio.BucketID]onlineIndexBucket),
	}
	for {
		online.writer.Lock()
		complete, reconcileErr := build.reconcileOneLocked(online)
		online.writer.Unlock()
		if reconcileErr != nil {
			t.Fatal(reconcileErr)
		}
		if complete {
			break
		}
	}
	live := make(
		map[uint32]*[storeio.TermPostingTileChunks]uint64,
		len(build.buckets)*4,
	)
	terms := make(map[string]map[uint32]uint64)
	for bucketID, bucket := range build.buckets {
		for quadrant, bits := range bucket.live {
			if bits == 0 {
				continue
			}
			tileID := uint32(bucketID)<<2 | uint32(quadrant)
			mask := new([storeio.TermPostingTileChunks]uint64)
			mask[0] = bits
			live[tileID] = mask
		}
		for walk := bucket.walk(); walk.Next(); {
			tiles := terms[string(walk.Key())]
			if tiles == nil {
				tiles = make(map[uint32]uint64, 4)
				terms[string(walk.Key())] = tiles
			}
			for quadrant, bits := range walk.Masks() {
				if bits != 0 {
					tiles[uint32(bucketID)<<2|uint32(quadrant)] = bits
				}
			}
		}
	}
	ordered, err := buildPrimaryExactTerms(online.storeID, terms, live)
	if err != nil {
		t.Fatal(err)
	}
	want, err := storeio.AppendIndexTermLeaf(nil, online.storeID, ordered)
	if err != nil {
		t.Fatal(err)
	}
	order, err := orderOnlineIndex(build.buckets)
	if err != nil {
		t.Fatal(err)
	}
	var merged []storeio.IndexTermLeafTerm
	for r := range order.Ranges {
		if err := order.Ranges[r].EachRun(
			online.storeID, func(tileID uint32) bool { return live[tileID] != nil },
			func(run *onlineIndexTermRun, _, _ bool) error {
				merged, *run = append(merged, run.Terms...), onlineIndexTermRun{}
				return nil
			},
		); err != nil {
			t.Fatal(err)
		}
	}
	got, err := storeio.AppendIndexTermLeaf(nil, online.storeID, merged)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf(
			"merged canonical index differs from aggregation: got=%d want=%d",
			len(got), len(want),
		)
	}
	if _, err := online.CreateIndex(definition); err != nil {
		t.Fatal(err)
	}
	var wantLeaves [][]byte
	err = storeio.CutIndexTermLeaves(
		ordered,
		storeio.IndexTermLeafPackCutBudget(uint32(online.options.MaxPageSize)),
		func(leafTerms []storeio.IndexTermLeafTerm, _ bool) error {
			encoded, encodeErr := storeio.AppendIndexTermLeaf(
				nil, online.storeID, leafTerms,
			)
			if encodeErr == nil {
				wantLeaves = append(wantLeaves, encoded)
			}
			return encodeErr
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if online.primaryEpoch == nil || len(online.primaryEpoch.exact) != 1 ||
		len(online.primaryEpoch.exact[0].leaves) != len(wantLeaves) {
		t.Fatal("published online index differs from canonical aggregation")
	}
	for leafAt := range wantLeaves {
		if !slices.Equal(
			online.primaryEpoch.exact[0].leaves[leafAt].encoded,
			wantLeaves[leafAt],
		) {
			t.Fatalf("published online leaf %d differs from canonical aggregation",
				leafAt)
		}
	}
}

func TestOnlineCreateIndexFreeSetFoldAfterLoad(t *testing.T) {
	t.Run("forced_fold_on_catalog_replacement", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "forced_fold_index.vjc")
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		options := Options{
			Backend: BackendPortable, ResidentBytes: 16 << 20,
			MaxBatchDocuments: 1,
		}
		collection, err := Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		for row := range 250 {
			raw := fmt.Appendf(
				nil, `{"id":%d,"a":"a%02d","b":"b%02d","c":"c%02d","d":%d}`,
				row, row%17, row%19, row%23, row%29,
			)
			if _, err := collection.Put(
				fmt.Appendf(nil, "k%05d", row), raw,
			); err != nil {
				t.Fatal(err)
			}
		}
		defs := []store.IndexDefinition{
			{Name: "idx_a", Paths: []string{"/a"}},
			{Name: "idx_b", Paths: []string{"/b"}},
			{Name: "idx_c", Paths: []string{"/c"}},
			{Name: "idx_d", Paths: []string{"/d"}},
		}
		for _, def := range defs {
			// Force the free-log fold to fire on the exact commit that replaces
			// the canonical page catalog.
			collection.writer.Lock()
			collection.freeFoldRequired = true
			collection.writer.Unlock()
			if _, err := collection.CreateIndex(def); err != nil {
				t.Fatalf("CreateIndex(%s) during forced fold: %v", def.Name, err)
			}
		}
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
		reopenFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Verify(reopenFile); err != nil {
			t.Fatalf("Verify after CreateIndex: %v", err)
		}
		reopened, err := Open(reopenFile, options)
		if err != nil {
			t.Fatalf("Open after CreateIndex fold: %v", err)
		}
		defer func() {
			if closeErr := reopened.Close(); closeErr != nil {
				t.Fatalf("Close reopened: %v", closeErr)
			}
		}()
		if reopened.Len() != 250 {
			t.Fatalf("reopened.Len() = %d, want 250", reopened.Len())
		}
	})

	t.Run("natural_load_then_many_indexes", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "natural_load_many_indexes.vjc")
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		options := Options{
			Backend: BackendPortable, ResidentBytes: 16 << 20,
			MaxBatchDocuments: 1,
		}
		collection, err := Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		for row := range 600 {
			raw := fmt.Appendf(
				nil, `{"id":%d,"c0":%d,"c1":%d,"c2":%d,"c3":%d,"c4":%d,"c5":%d}`,
				row, row%11, row%13, row%17, row%19, row%23, row%29,
			)
			if _, err := collection.Put(
				fmt.Appendf(nil, "row-%06d", row), raw,
			); err != nil {
				t.Fatal(err)
			}
		}
		for i := range 6 {
			def := store.IndexDefinition{
				Name:  fmt.Sprintf("idx_c%d", i),
				Paths: []string{fmt.Sprintf("/c%d", i)},
			}
			if _, err := collection.CreateIndex(def); err != nil {
				t.Fatalf("CreateIndex(%s): %v", def.Name, err)
			}
		}
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
		reopenFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Verify(reopenFile); err != nil {
			t.Fatalf("Verify after natural CreateIndex sequence: %v", err)
		}
		reopened, err := Open(reopenFile, options)
		if err != nil {
			t.Fatalf("Open after natural CreateIndex sequence: %v", err)
		}
		defer func() {
			if closeErr := reopened.Close(); closeErr != nil {
				t.Fatalf("Close reopened: %v", closeErr)
			}
		}()
	})

	t.Run("crash_at_every_write_point_during_fold", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "crash_fold_index.vjc")
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		options := testFileStoreOptions()
		options.Durability = DurabilityAsyncVisible
		options.ResidentBytes = 16 << 20
		options.MaxBatchDocuments = 1
		collection, recorder := createRecordedStore(t, file, options)
		defer func() {
			if closeErr := collection.Close(); closeErr != nil {
				t.Fatalf("Close: %v", closeErr)
			}
		}()
		for row := range 120 {
			raw := fmt.Appendf(
				nil, `{"id":%d,"a":"a%02d","b":"b%02d"}`,
				row, row%13, row%17,
			)
			if _, err := collection.Put(
				fmt.Appendf(nil, "k%05d", row), raw,
			); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := collection.CreateIndex(store.IndexDefinition{
			Name: "idx_a", Paths: []string{"/a"},
		}); err != nil {
			t.Fatalf("CreateIndex(idx_a): %v", err)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
		oldGen := collection.Generation()
		commits := recorder.capture(t, collection, func() {
			collection.writer.Lock()
			collection.freeFoldRequired = true
			collection.writer.Unlock()
			if _, err := collection.CreateIndex(store.IndexDefinition{
				Name: "idx_b", Paths: []string{"/b"},
			}); err != nil {
				t.Fatalf("CreateIndex(idx_b) during forced fold: %v", err)
			}
			// A physical build publishes its staging reservation, then the
			// index; the sweep tears both.
			if newGen := collection.Generation(); newGen != oldGen+2 {
				t.Fatalf("expected reservation and publication generations: oldGen=%d newGen=%d", oldGen, newGen)
			}
			// The async committer may not have written the CreateIndex root
			// yet; the sweep tears device commits, so drain it first.
			if err := collection.Flush(); err != nil {
				t.Fatal(err)
			}
		})
		tearDeviceCommits(t, options, commits, "create-index-fold")
	})

	t.Run("multipage_catalog_fold_crash_safety", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "multipage_catalog_fold.vjc")
		file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		options := testFileStoreOptions()
		options.Durability = DurabilityAsyncVisible
		options.ResidentBytes = 16 << 20
		options.MaxBatchDocuments = 1
		collection, recorder := createRecordedStore(t, file, options)
		defer func() {
			if closeErr := collection.Close(); closeErr != nil {
				t.Fatalf("Close: %v", closeErr)
			}
		}()
		for row := range 40 {
			raw := fmt.Appendf(nil, `{"id":%d,"v":%d}`, row, row%7)
			if _, err := collection.Put(
				fmt.Appendf(nil, "m%04d", row), raw,
			); err != nil {
				t.Fatal(err)
			}
		}
		// Add enough long-named alias indexes on /v to force the canonical
		// page catalog to span multiple segments (count > 1).
		suffix := strings.Repeat("x", 96)
		for i := range 64 {
			def := store.IndexDefinition{
				Name:  fmt.Sprintf("idx_%02d_%s", i, suffix),
				Paths: []string{"/v"},
			}
			if _, err := collection.CreateIndex(def); err != nil {
				t.Fatalf("CreateIndex(%d): %v", i, err)
			}
			count, ok := collection.options.pageCatalog.SegmentCountFor(
				uint32(collection.options.PageSize),
			)
			if ok && count > 1 {
				break
			}
		}
		beforeCount, ok := collection.options.pageCatalog.SegmentCountFor(
			uint32(collection.options.PageSize),
		)
		if !ok || beforeCount <= 1 {
			t.Fatalf("expected multi-page canonical catalog, got count=%d ok=%v", beforeCount, ok)
		}
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
		oldGen := collection.Generation()
		commits := recorder.capture(t, collection, func() {
			collection.writer.Lock()
			collection.freeFoldRequired = true
			collection.writer.Unlock()
			if _, err := collection.CreateIndex(store.IndexDefinition{
				Name:  "idx_final_multipage_fold_" + suffix,
				Paths: []string{"/v"},
			}); err != nil {
				t.Fatalf("CreateIndex(multipage fold): %v", err)
			}
			if newGen := collection.Generation(); newGen != oldGen+1 {
				t.Fatalf("expected one CreateIndex generation: oldGen=%d newGen=%d", oldGen, newGen)
			}
			// The async committer may not have written the CreateIndex root
			// yet; the sweep tears device commits, so drain it first.
			if err := collection.Flush(); err != nil {
				t.Fatal(err)
			}
		})
		tearDeviceCommits(t, options, commits, "create-index-multipage-fold")
	})
}

func TestOnlineCreateIndexEvictedExactRootAdmission(t *testing.T) {
	path := filepath.Join(t.TempDir(), "evicted_exact_root.vjc")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	options := testFileStoreOptions()
	options.Durability = DurabilityAsyncVisible
	options.ResidentBytes = 16 << 20
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := collection.Close(); closeErr != nil {
			t.Fatalf("Close: %v", closeErr)
		}
	}()

	const docs = 64
	for row := range docs {
		raw := fmt.Appendf(
			nil, `{"id":%d,"a":"a%02d","b":"b%02d","c":"c%02d"}`,
			row, row%8, row%8, row%8,
		)
		if _, err := collection.Put(
			fmt.Appendf(nil, "k%04d", row), raw,
		); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := collection.CreateIndex(store.IndexDefinition{
		Name: "idx_a", Paths: []string{"/a"},
	}); err != nil {
		t.Fatalf("CreateIndex(idx_a): %v", err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	gen1State := collection.state.Load()
	if gen1State.root.IndexCount != 1 || gen1State.root.ExactIndexRoot == (storeio.PageRef{}) {
		t.Fatalf("gen1 exact root = %+v count=%d", gen1State.root.ExactIndexRoot, gen1State.root.IndexCount)
	}
	snap1, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := snap1.Close(); closeErr != nil {
			t.Fatalf("snap1.Close: %v", closeErr)
		}
	}()

	if _, err := collection.CreateIndex(store.IndexDefinition{
		Name: "idx_b", Paths: []string{"/b"},
	}); err != nil {
		t.Fatalf("CreateIndex(idx_b): %v", err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	gen2State := collection.state.Load()
	if gen2State.root.IndexCount != 2 || gen2State.root.ExactIndexRoot == (storeio.PageRef{}) {
		t.Fatalf("gen2 exact root = %+v count=%d", gen2State.root.ExactIndexRoot, gen2State.root.IndexCount)
	}

	// Evict both historical and current exact roots so Acquire must reload them
	// from storage and run fileStorePageValidator.validate.
	collection.cache.Invalidate(gen1State.root.ExactIndexRoot)
	collection.cache.Invalidate(gen2State.root.ExactIndexRoot)

	lease1, err := collection.cache.Acquire(gen1State.root.ExactIndexRoot)
	if err != nil {
		t.Fatalf("Acquire evicted historical 1-index exact root: %v", err)
	}
	root1, err := storeio.OpenPrimaryExactRootPage(
		lease1.Page(), gen1State.root.ExactIndexRoot, collection.primaryExactBounds(gen1State),
	)
	lease1.Release()
	if err != nil {
		t.Fatalf("OpenPrimaryExactRootPage(gen1): %v", err)
	}
	if root1.Len() != 1 {
		t.Fatalf("gen1 root Len() = %d, want 1", root1.Len())
	}

	lease2, err := collection.cache.Acquire(gen2State.root.ExactIndexRoot)
	if err != nil {
		t.Fatalf("Acquire evicted current 2-index exact root: %v", err)
	}
	root2, err := storeio.OpenPrimaryExactRootPage(
		lease2.Page(), gen2State.root.ExactIndexRoot, collection.primaryExactBounds(gen2State),
	)
	lease2.Release()
	if err != nil {
		t.Fatalf("OpenPrimaryExactRootPage(gen2): %v", err)
	}
	if root2.Len() != 2 {
		t.Fatalf("gen2 root Len() = %d, want 2", root2.Len())
	}

	// Pinned gen-1 snapshot still queries idx_a cleanly after cache eviction.
	needle := primaryExactTestNeedle(t, `"a03"`)
	masks, err := snap1.AppendIndexMasks(nil, "idx_a", needle)
	if err != nil {
		t.Fatalf("snap1.AppendIndexMasks(idx_a): %v", err)
	}
	if len(masks) == 0 {
		t.Fatal("snap1.AppendIndexMasks(idx_a) returned empty masks")
	}

	// Evict gen-2 exact root again and create a 3rd index so
	// stageOnlineExactRootLocked must reload gen-2's root from disk.
	collection.cache.Invalidate(gen2State.root.ExactIndexRoot)
	if _, err := collection.CreateIndex(store.IndexDefinition{
		Name: "idx_c", Paths: []string{"/c"},
	}); err != nil {
		t.Fatalf("CreateIndex(idx_c) after evicting exact root: %v", err)
	}
	if got := collection.state.Load().root.IndexCount; got != 3 {
		t.Fatalf("IndexCount after CreateIndex(idx_c) = %d, want 3", got)
	}
}

func (c *Table) repartitionPrimaryForExactIndexLocked(ctx context.Context) error {
	return c.repartitionPrimaryForExactIndexOwnedLocked(ctx, indexDDLOwner{})
}

// The build guard is deliberately absent from every mutation path. It is used
// only to serialize DDL; optimistic leaf-reference reconciliation is what makes
// ordinary reads and writes pay exactly zero for an online build.
func (c *Table) onlineIndexBuilding() bool {
	return c != nil && c.onlineIndexBuild.Load()
}
