package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func TestOnlineCreateIndexPermanentlyDisablesPackedReadSampling(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 128, concurrentPrimaryTestOptions(),
	)
	collection := fixture.collection
	if !collection.packedLogicalCutEnabled() {
		t.Fatal("fresh unindexed table did not enable packed cut")
	}
	if _, err := collection.CreateIndex(store.IndexDefinition{
		Name: "by_group", Paths: []string{"/group"},
	}); err != nil {
		t.Fatal(err)
	}
	if collection.packedLogicalCutEnabled() {
		t.Fatal("online-indexed table retained packed cut sampling")
	}
	physical := collection.visibleState.Load()
	if physical == nil {
		t.Fatal("online index did not publish a physical state")
	}
	cut := collection.logicalCut.Load()
	if fileLogicalCutGeneration(cut) != physical.root.Generation ||
		fileLogicalCutDelta(cut) != 0 {
		t.Fatalf("post-index cut = (%d,%d), physical generation %d",
			fileLogicalCutGeneration(cut), fileLogicalCutDelta(cut),
			physical.root.Generation)
	}

	previousHook := fileLogicalViewAfterStateLoadHook
	samples := 0
	fileLogicalViewAfterStateLoadHook = func() { samples++ }
	defer func() { fileLogicalViewAfterStateLoadHook = previousHook }()
	key := []byte(fixture.keys[7])
	want := fixture.values[7]
	dst := make([]byte, 0, 256)
	allocs := alloctest.PerRun(200, func() {
		out, found, err := collection.AppendRaw(dst[:0], key)
		if err != nil || !found || !bytes.Equal(out, want) {
			panic("post-index physical read failed")
		}
		dst = out[:0]
	})
	if allocs != 0 {
		t.Fatalf("post-index AppendRaw allocations = %.2f, want 0", allocs)
	}
	if collection.Len() != 128 || collection.Generation() == 0 {
		t.Fatal("post-index logical metadata is invalid")
	}
	if samples != 0 {
		t.Fatalf("post-index reads sampled packed cut %d times, want 0", samples)
	}
	previousCanonicalizeHook := concurrentPrimaryPutCanonicalizeHook
	canonicalizeCalls := 0
	concurrentPrimaryPutCanonicalizeHook = func(bool) { canonicalizeCalls++ }
	defer func() {
		concurrentPrimaryPutCanonicalizeHook = previousCanonicalizeHook
	}()
	if created, err := collection.Put(key, want); err != nil || created {
		t.Fatalf("post-index replacement = created %v, err %v", created, err)
	}
	concurrentPrimaryPutCanonicalizeHook = previousCanonicalizeHook
	if canonicalizeCalls != 0 {
		t.Fatalf("post-index Put entered concurrent canonicalizer %d times, want 0",
			canonicalizeCalls)
	}
}

func TestOnlineCreateIndexPublishesAtomicallyAndReopens(t *testing.T) {
	path := t.TempDir() + "/online.vjc"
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
	const documents = 2_000
	for row := range documents {
		raw := fmt.Appendf(
			nil, `{"id":%d,"group":"g%02d"}`, row, row%20,
		)
		if _, err := collection.Put(
			[]byte(fmt.Sprintf("k%05d", row)), raw,
		); err != nil {
			t.Fatal(err)
		}
	}
	before, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	info, err := collection.CreateIndex(store.IndexDefinition{
		Name: "by_group", Paths: []string{"/group"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if info.State != store.IndexReady || info.CoveredChunks != 1 {
		t.Fatalf("CreateIndex info = %+v", info)
	}
	needle := primaryExactTestNeedle(t, `"g07"`)
	if indexes := before.AppendIndexes(nil); len(indexes) != 0 {
		t.Fatalf("pre-publication snapshot saw indexes: %+v", indexes)
	}
	if _, err := before.AppendIndexMasks(nil, "by_group", needle); !errors.Is(
		err, store.ErrIndexNotFound,
	) {
		t.Fatalf("pre-publication snapshot probe = %v, want index not found", err)
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}
	got := primaryExactTestKeys(t, collection, "by_group", needle)
	if len(got) != documents/20 {
		t.Fatalf("indexed rows = %d, want %d", len(got), documents/20)
	}
	if _, err := collection.Put(
		[]byte("k00007"), []byte(`{"id":7,"group":"after"}`),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put(
		[]byte("new"), []byte(`{"id":2000,"group":"after"}`),
	); err != nil {
		t.Fatal(err)
	}
	afterNeedle := primaryExactTestNeedle(t, `"after"`)
	if after := primaryExactTestKeys(
		t, collection, "by_group", afterNeedle,
	); len(after) != 2 {
		t.Fatalf("post-cutover indexed rows = %d, want 2", len(after))
	}
	got = primaryExactTestKeys(t, collection, "by_group", needle)
	if len(got) != documents/20-1 {
		t.Fatalf("post-cutover old-term rows = %d, want %d",
			len(got), documents/20-1)
	}
	root := collection.state.Load().root
	if root.IndexCount != 1 || root.ExactIndexRoot == (storeio.PageRef{}) {
		t.Fatalf("published index root/count = %+v/%d",
			root.ExactIndexRoot, root.IndexCount)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	file, err = os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err = Open(file, Options{
		Backend: BackendPortable, ResidentBytes: 16 << 20,
		MaxBatchDocuments: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	reopened := primaryExactTestKeys(t, collection, "by_group", needle)
	if !slices.Equal(reopened, got) {
		t.Fatalf("reopened keys differ: got %d want %d",
			len(reopened), len(got))
	}
	if after := primaryExactTestKeys(
		t, collection, "by_group", afterNeedle,
	); len(after) != 2 {
		t.Fatalf("reopened post-cutover rows = %d, want 2", len(after))
	}
}

func TestOnlineCreateIndexReconcilesConcurrentLeafRewrites(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "online-concurrent-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, Options{
		Backend: BackendPortable, ResidentBytes: 16 << 20,
		MaxBatchDocuments: 1,
		Indexes: []store.IndexDefinition{
			{Name: "by_seed", Paths: []string{"/seed"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	const documents = 6_000
	for row := range documents {
		raw := fmt.Appendf(
			nil, `{"id":%d,"group":"g%02d"}`, row, row%100,
		)
		if _, err := collection.Put(
			[]byte(fmt.Sprintf("k%05d", row)), raw,
		); err != nil {
			t.Fatal(err)
		}
	}

	done := make(chan error, 1)
	go func() {
		_, buildErr := collection.CreateIndex(store.IndexDefinition{
			Name: "by_group", Paths: []string{"/group"},
		})
		done <- buildErr
	}()
	stopCapabilityProbe := make(chan struct{})
	capabilityProbeDone := make(chan struct{})
	go func() {
		defer close(capabilityProbeDone)
		for {
			select {
			case <-stopCapabilityProbe:
				return
			default:
				_ = collection.SupportsUpdate()
				runtime.Gosched()
			}
		}
	}()
	for spins := 0; !collection.onlineIndexBuilding(); spins++ {
		if spins == 10_000 {
			t.Fatal("online index build did not start")
		}
		runtime.Gosched()
	}
	if _, err := collection.CreateIndex(store.IndexDefinition{
		Name: "by_id", Paths: []string{"/id"},
	}); !errors.Is(err, ErrIndexBuildInProgress) {
		t.Fatalf("overlapping online index build = %v, want %v",
			err, ErrIndexBuildInProgress)
	}
	const rewrites = 256
	for row := range rewrites {
		raw := fmt.Appendf(
			nil, `{"id":%d,"group":"after"}`, row,
		)
		if _, err := collection.Put(
			[]byte(fmt.Sprintf("k%05d", row)), raw,
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-done; err != nil {
		close(stopCapabilityProbe)
		<-capabilityProbeDone
		t.Fatal(err)
	}
	close(stopCapabilityProbe)
	<-capabilityProbeDone
	needle := primaryExactTestNeedle(t, `"after"`)
	if got := len(primaryExactTestKeys(
		t, collection, "by_group", needle,
	)); got != rewrites {
		t.Fatalf("concurrent rewrite rows = %d, want %d", got, rewrites)
	}
}

func TestOnlineCreateIndexReusesImmutableLeavesAndAliases(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "online-reuse-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, Options{
		Backend: BackendPortable, ResidentBytes: 64 << 20,
		Indexes: []store.IndexDefinition{
			{Name: "by_z", Paths: []string{"/z"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	for row := range 400 {
		raw := fmt.Appendf(
			nil, `{"id":%d,"a":"a%02d","z":"z%02d"}`,
			row, row%17, row%13,
		)
		if _, err := collection.Put(
			[]byte(fmt.Sprintf("k%04d", row)), raw,
		); err != nil {
			t.Fatal(err)
		}
	}

	collection.writer.Lock()
	err = collection.flushPendingForStructural()
	collection.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	oldState := collection.state.Load()
	oldLease, err := collection.cache.Acquire(oldState.root.ExactIndexRoot)
	if err != nil {
		t.Fatal(err)
	}
	oldRoot, err := storeio.OpenPrimaryExactRootPage(
		oldLease.Page(), oldState.root.ExactIndexRoot,
		collection.primaryExactBounds(oldState),
	)
	if err != nil {
		oldLease.Release()
		t.Fatal(err)
	}
	byZID, _ := lookupIndexNameID(collection.options.indexNameIDs, "by_z")
	oldEntry, ok := oldRoot.Entry(byZID)
	oldLease.Release()
	if !ok || oldEntry.Catalog == (storeio.PageRef{}) {
		t.Fatalf("old by_z catalog = %+v ok=%v", oldEntry.Catalog, ok)
	}

	if _, err := collection.CreateIndex(store.IndexDefinition{
		Name: "by_a", Paths: []string{"/a"},
	}); err != nil {
		t.Fatal(err)
	}
	newState := collection.state.Load()
	newLease, err := collection.cache.Acquire(newState.root.ExactIndexRoot)
	if err != nil {
		t.Fatal(err)
	}
	newRoot, err := storeio.OpenPrimaryExactRootPage(
		newLease.Page(), newState.root.ExactIndexRoot,
		collection.primaryExactBounds(newState),
	)
	if err != nil {
		newLease.Release()
		t.Fatal(err)
	}
	byZID, _ = lookupIndexNameID(collection.options.indexNameIDs, "by_z")
	reused, ok := newRoot.Entry(byZID)
	newLease.Release()
	if !ok || reused != oldEntry {
		t.Fatalf("by_z catalog rewritten: got %+v want %+v", reused, oldEntry)
	}

	rootBeforeAlias := newState.root.ExactIndexRoot
	if _, err := collection.CreateIndex(store.IndexDefinition{
		Name: "by_z_alias", Paths: []string{"/z"},
	}); err != nil {
		t.Fatal(err)
	}
	if got := collection.state.Load().root.ExactIndexRoot; got != rootBeforeAlias {
		t.Fatalf("alias rewrote exact root: got %+v want %+v",
			got, rootBeforeAlias)
	}
	needle := primaryExactTestNeedle(t, `"z03"`)
	if got, want := len(primaryExactTestKeys(
		t, collection, "by_z_alias", needle,
	)), 31; got != want {
		t.Fatalf("alias rows = %d, want %d", got, want)
	}
	if _, err := collection.Put(
		[]byte("k0000"),
		[]byte(`{"id":0,"a":"a-after","z":"z-after"}`),
	); err != nil {
		t.Fatal(err)
	}
	for _, probe := range []struct {
		index string
		value string
	}{
		{index: "by_a", value: `"a-after"`},
		{index: "by_z", value: `"z-after"`},
		{index: "by_z_alias", value: `"z-after"`},
	} {
		if got := len(primaryExactTestKeys(
			t, collection, probe.index,
			primaryExactTestNeedle(t, probe.value),
		)); got != 1 {
			t.Fatalf("%s post-cutover rows = %d, want 1", probe.index, got)
		}
	}
}

func TestOnlineCreateIndexDatabaseSnapshotsPinCatalogEpoch(t *testing.T) {
	options := testDatabaseOptions()
	// Leave the immutable transaction arena the same headroom production SQL
	// defaults carry. The generic database tests deliberately set a one-document
	// ceiling to exercise the opposite, tight-capacity boundary.
	options.MaxBatchDocuments = 4
	db, err := OpenDatabase(
		t.TempDir(), DatabaseOptions{Options: options},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.CreateTable("orders", options); err != nil {
		t.Fatal(err)
	}
	orders, ok := db.Table("orders")
	if !ok {
		t.Fatal("orders table is absent")
	}
	mustPut(t, orders, "o1", `{"status":"ready"}`)

	before, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer before.Close()
	if _, err := orders.CreateIndex(store.IndexDefinition{
		Name: "by_status", Paths: []string{"/status"},
	}); err != nil {
		t.Fatal(err)
	}
	oldOrders, ok := before.Table("orders")
	if !ok {
		t.Fatal("orders is absent from old database snapshot")
	}
	if indexes := oldOrders.AppendIndexes(nil); len(indexes) != 0 {
		t.Fatalf("old database snapshot saw new index: %+v", indexes)
	}

	after, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer after.Close()
	newOrders, ok := after.Table("orders")
	if !ok {
		t.Fatal("orders is absent from new database snapshot")
	}
	indexes := newOrders.AppendIndexes(nil)
	if len(indexes) != 1 || indexes[0].Name != "by_status" {
		t.Fatalf("new database snapshot indexes = %+v", indexes)
	}
	masks, err := newOrders.AppendIndexMasks(
		nil, "by_status", primaryExactTestNeedle(t, `"ready"`),
	)
	if err != nil || len(masks) != 1 || masks[0].Bits == 0 {
		t.Fatalf("new database snapshot masks = %+v, %v", masks, err)
	}
}
