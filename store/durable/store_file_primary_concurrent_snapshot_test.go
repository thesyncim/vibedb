package durable

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestConcurrentPrimaryDeleteRestoreDowngradesFinalReservation(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	targets, _ := concurrentPrimaryTestTargets(t, fixture)
	keys := [2][]byte{
		[]byte(fixture.keys[targets[0]]),
		[]byte(fixture.keys[targets[1]]),
	}
	values := [2][]byte{
		fixture.values[targets[0]], fixture.values[targets[1]],
	}
	route, ok := coll.primaryRouter.Load().Route(keys[0])
	if !ok {
		t.Fatal("route first restore key")
	}
	other, ok := coll.primaryRouter.Load().Route(keys[1])
	if !ok || other.Bucket != route.Bucket || other.Ref != route.Ref {
		t.Fatalf("restore routes differ: first=%+v second=%+v ok=%v",
			route, other, ok)
	}
	if route.Ref.Length >= uint32(coll.options.MaxPageSize) {
		t.Fatalf("fixture leaf extent = %d, want compact extent below %d",
			route.Ref.Length, coll.options.MaxPageSize)
	}

	wantWide := uint32(coll.options.MaxPageSize) +
		coll.options.primaryUnifiedOverlayParentBytes
	wantFixed := route.Ref.Length +
		coll.options.primaryUnifiedOverlayParentBytes
	for i := range keys {
		deleted, err := coll.Delete(keys[i])
		if err != nil || !deleted {
			t.Fatalf("Delete %d = %v,%v", i, deleted, err)
		}
		slot, found := coll.overlay().bucketSlot(route.Bucket)
		if !found {
			t.Fatal("delete did not publish overlay bucket")
		}
		if got := coll.overlay().buckets[slot].wideKeys.Load(); got != int32(i+1) {
			t.Fatalf("wide keys after delete %d = %d, want %d", i, got, i+1)
		}
		if got := coll.overlay().buckets[slot].reservedBytes.Load(); got != wantWide {
			t.Fatalf("reservation after delete %d = %d, want %d", i, got, wantWide)
		}
	}

	for i := range keys {
		created, err := coll.Put(keys[i], values[i])
		if err != nil || !created {
			t.Fatalf("certified restore %d = %v,%v", i, created, err)
		}
		slot, _ := coll.overlay().bucketSlot(route.Bucket)
		wantWideKeys := int32(1 - i)
		if got := coll.overlay().buckets[slot].wideKeys.Load(); got != wantWideKeys {
			t.Fatalf("wide keys after restore %d = %d, want %d",
				i, got, wantWideKeys)
		}
		wantReservation := wantWide
		if wantWideKeys == 0 {
			wantReservation = wantFixed
		}
		if got := coll.overlay().buckets[slot].reservedBytes.Load(); got != wantReservation {
			t.Fatalf("reservation after restore %d = %d, want %d",
				i, got, wantReservation)
		}
	}
	if got := coll.overlay().dirtyBytes.Load(); got != uint64(wantFixed) {
		t.Fatalf("final dirty bytes = %d, want %d", got, wantFixed)
	}
	for i := 0; i < 2; i++ {
		record := &coll.overlay().records[i]
		if record.kind != primaryUnifiedOverlayDelete || record.reservationWide != 1 {
			t.Fatalf("old tombstone %d mutated: kind=%d wide=%d",
				i, record.kind, record.reservationWide)
		}
	}
}

func TestConcurrentPrimaryDeleteRestoreWithActiveSnapshot(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	want := canonicalConcurrentPrimaryValue(t, fixture.values[0])
	snapshot, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	baseGeneration := coll.Generation()
	baseFolds := coll.Stats().PrimaryOverlayFolds
	var staged atomic.Int64
	previous := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		staged.Add(1)
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previous })

	deleted, err := coll.Delete(key)
	if err != nil || !deleted {
		t.Fatalf("snapshot-overlap Delete = %v,%v", deleted, err)
	}
	if got, found, readErr := coll.AppendRaw(nil, key); readErr != nil || found {
		t.Fatalf("current deleted read = %s,%v,%v", got, found, readErr)
	}
	if got, found, readErr := snapshot.AppendRaw(nil, key); readErr != nil ||
		!found || !bytes.Equal(got, want) {
		t.Fatalf("snapshot after delete = %s,%v,%v want %s",
			got, found, readErr, want)
	}
	created, err := coll.Put(key, fixture.values[0])
	if err != nil || !created {
		t.Fatalf("snapshot-overlap restore = %v,%v", created, err)
	}
	if got, found, readErr := snapshot.AppendRaw(nil, key); readErr != nil ||
		!found || !bytes.Equal(got, want) {
		t.Fatalf("snapshot after restore = %s,%v,%v want %s",
			got, found, readErr, want)
	}
	if got := staged.Load(); got != 2 {
		t.Fatalf("snapshot-overlap concurrent stages = %d, want 2", got)
	}
	if got := coll.Generation(); got != baseGeneration+2 {
		t.Fatalf("snapshot-overlap generation = %d, want %d",
			got, baseGeneration+2)
	}
	if got := coll.Stats().PrimaryOverlayFolds; got != baseFolds {
		t.Fatalf("snapshot-overlap folds = %d, baseline %d", got, baseFolds)
	}
}

func TestConcurrentPrimaryDeleteRestoreWithPinnedDirectEpoch(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	want := canonicalConcurrentPrimaryValue(t, fixture.values[0])
	view, epoch, ok := coll.enterReadEpoch()
	if !ok {
		t.Fatal("pin direct read epoch")
	}
	defer epoch.Exit()
	baseGeneration := view.generation
	baseFolds := coll.Stats().PrimaryOverlayFolds
	var staged atomic.Int64
	previous := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		staged.Add(1)
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previous })

	deleted, err := coll.Delete(key)
	if err != nil || !deleted {
		t.Fatalf("epoch-overlap Delete = %v,%v", deleted, err)
	}
	if got, found, readErr := coll.resolvePrimaryGraph(nil, view.state, key); readErr != nil ||
		!found || !bytes.Equal(got, want) {
		t.Fatalf("pinned generation after delete = %s,%v,%v want %s",
			got, found, readErr, want)
	}
	created, err := coll.Put(key, fixture.values[0])
	if err != nil || !created {
		t.Fatalf("epoch-overlap restore = %v,%v", created, err)
	}
	if got, found, readErr := coll.resolvePrimaryGraph(nil, view.state, key); readErr != nil ||
		!found || !bytes.Equal(got, want) {
		t.Fatalf("pinned generation after restore = %s,%v,%v want %s",
			got, found, readErr, want)
	}
	if got := staged.Load(); got != 2 {
		t.Fatalf("epoch-overlap concurrent stages = %d, want 2", got)
	}
	if got := coll.Generation(); got != baseGeneration+2 {
		t.Fatalf("epoch-overlap generation = %d, want %d",
			got, baseGeneration+2)
	}
	if got := coll.Stats().PrimaryOverlayFolds; got != baseFolds {
		t.Fatalf("epoch-overlap folds = %d, baseline %d", got, baseFolds)
	}
}

func TestConcurrentPrimaryActiveSnapshotPressureIsBounded(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	wantSnapshot := canonicalConcurrentPrimaryValue(t, fixture.values[0])
	snapshot, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	baseGeneration := coll.Generation()
	baseStats := coll.Stats()
	values := [2][]byte{
		[]byte(`{"pressure":100000}`),
		[]byte(`{"pressure":200000}`),
	}
	for generation := range primaryUnifiedOverlayRecords {
		created, putErr := coll.Put(key, values[generation&1])
		if putErr != nil || created {
			t.Fatalf("pressure fill %d = %v,%v", generation, created, putErr)
		}
	}
	if got := coll.overlay().count.Load(); got != primaryUnifiedOverlayRecords {
		t.Fatalf("pressure overlay records = %d, want %d",
			got, primaryUnifiedOverlayRecords)
	}
	debt := coll.Stats()
	if debt.PrimaryOverlayRetainedRecords != primaryUnifiedOverlayRecords ||
		debt.PrimaryOverlayArenaBytes == 0 ||
		debt.PrimaryOverlayDirtyBuckets != 1 ||
		debt.PrimaryOverlayReservedFoldBytes == 0 ||
		debt.PrimaryOverlayReservedFoldBytes > debt.PrimaryOverlayDirtyByteLimit {
		t.Fatalf(
			"overlay debt = records %d arena %d buckets %d reserved %d limit %d",
			debt.PrimaryOverlayRetainedRecords, debt.PrimaryOverlayArenaBytes,
			debt.PrimaryOverlayDirtyBuckets,
			debt.PrimaryOverlayReservedFoldBytes,
			debt.PrimaryOverlayDirtyByteLimit,
		)
	}
	final := values[primaryUnifiedOverlayRecords&1]
	created, err := coll.Put(key, final)
	if err != nil || created {
		t.Fatalf("bounded pressure Put = %v,%v", created, err)
	}
	if got := coll.Generation(); got != baseGeneration+primaryUnifiedOverlayRecords+1 {
		t.Fatalf("pressure generation = %d, want %d",
			got, baseGeneration+primaryUnifiedOverlayRecords+1)
	}
	after := coll.Stats()
	// So many records outgrow the journal's delta window, so the pressure ends in
	// a checkpoint.
	if got := after.PrimaryOverlayCheckpointFolds - baseStats.PrimaryOverlayCheckpointFolds; got != 1 {
		t.Fatalf("snapshot pressure folds = %d, want 1", got)
	}
	if got := after.AutomaticCheckpoints - baseStats.AutomaticCheckpoints; got != 1 {
		t.Fatalf("automatic checkpoints = %d, want 1", got)
	}
	if got := after.PrimaryOverlayMaterializationAttempts -
		baseStats.PrimaryOverlayMaterializationAttempts; got != 1 {
		t.Fatalf("materialization attempts = %d, want 1", got)
	}
	if got := after.PrimaryOverlayMaterializations -
		baseStats.PrimaryOverlayMaterializations; got != 1 {
		t.Fatalf("materializations = %d, want 1", got)
	}
	if got := after.PrimaryOverlayFoldNS.Count - baseStats.PrimaryOverlayFoldNS.Count; got != 1 {
		t.Fatalf("logical fold latency observations = %d, want 1", got)
	}
	if got := after.ConcurrentPrimaryFallbacks - baseStats.ConcurrentPrimaryFallbacks; got != 1 {
		t.Fatalf("snapshot pressure fallbacks = %d, want 1", got)
	}
	if got, found, readErr := snapshot.AppendRaw(nil, key); readErr != nil ||
		!found || !bytes.Equal(got, wantSnapshot) {
		t.Fatalf("snapshot after pressure = %s,%v,%v want %s",
			got, found, readErr, wantSnapshot)
	}
	assertConcurrentPrimaryRaw(
		t, coll, key, canonicalConcurrentPrimaryValue(t, final),
	)
}

func TestConcurrentPrimarySameBucketCompetingInsertsCrashRecover(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	router := coll.primaryRouter.Load()
	var (
		keys  [2][]byte
		route storeio.ResidentPrimaryRoute
	)
	foundCandidates := false
	for _, bucket := range concurrentPrimaryTestBuckets(t, fixture) {
		if len(bucket.indices) < 3 {
			continue
		}
		base := fixture.keys[bucket.indices[len(bucket.indices)/2]]
		first := []byte(base + "-insert-a")
		second := []byte(base + "-insert-b")
		firstRoute, firstOK := router.Route(first)
		secondRoute, secondOK := router.Route(second)
		if firstOK && secondOK && firstRoute.Bucket == secondRoute.Bucket &&
			firstRoute.Ref == secondRoute.Ref {
			keys = [2][]byte{first, second}
			route = firstRoute
			foundCandidates = true
			break
		}
	}
	if !foundCandidates {
		t.Fatal("no same-bucket insert candidates")
	}
	values := [2][]byte{
		canonicalConcurrentPrimaryValue(t, []byte(`{"insert":"alpha","n":1}`)),
		canonicalConcurrentPrimaryValue(t, []byte(`{"insert":"bravo","n":2}`)),
	}
	for _, key := range keys {
		if _, found, err := coll.AppendRaw(nil, key); err != nil || found {
			t.Fatalf("candidate %q already present: found=%v err=%v", key, found, err)
		}
	}
	snapshot, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	baseGeneration := coll.Generation()
	baseCount := coll.Len()
	baseFolds := coll.Stats().PrimaryOverlayFolds

	entered := make(chan struct{}, 1)
	contended := make(chan struct{}, 1)
	release := make(chan struct{})
	var (
		blocked atomic.Bool
		staged  atomic.Int64
	)
	previousStaged := concurrentPrimaryReplaceStagedHook
	previousPublish := concurrentPrimaryReplacePublishHook
	previousContended := concurrentPrimaryStripeContendedHook
	concurrentPrimaryReplaceStagedHook = func(bucket storeio.BucketID) {
		if bucket == route.Bucket {
			staged.Add(1)
		}
	}
	concurrentPrimaryReplacePublishHook = func(bucket storeio.BucketID, _ uint64) {
		if bucket == route.Bucket && blocked.CompareAndSwap(false, true) {
			entered <- struct{}{}
			<-release
		}
	}
	concurrentPrimaryStripeContendedHook = func(bucket storeio.BucketID) {
		if bucket == route.Bucket {
			contended <- struct{}{}
		}
	}
	t.Cleanup(func() {
		concurrentPrimaryReplaceStagedHook = previousStaged
		concurrentPrimaryReplacePublishHook = previousPublish
		concurrentPrimaryStripeContendedHook = previousContended
	})

	results := make(chan concurrentPrimaryPutResult, 2)
	go func() {
		created, putErr := coll.Put(keys[0], values[0])
		results <- concurrentPrimaryPutResult{created: created, err: putErr}
	}()
	awaitConcurrentPrimary(t, entered, "first insert publisher")
	go func() {
		created, putErr := coll.Put(keys[1], values[1])
		results <- concurrentPrimaryPutResult{created: created, err: putErr}
	}()
	awaitConcurrentPrimary(t, contended, "second same-bucket insert")
	close(release)
	for range 2 {
		result := awaitConcurrentPrimary(t, results, "same-bucket insert result")
		if result.err != nil || !result.created {
			t.Fatalf("same-bucket insert = %v,%v", result.created, result.err)
		}
	}
	if got := staged.Load(); got != 2 {
		t.Fatalf("concurrent insert stages = %d, want 2", got)
	}
	if got := coll.Generation(); got != baseGeneration+2 {
		t.Fatalf("insert generation = %d, want %d", got, baseGeneration+2)
	}
	if got := coll.Len(); got != baseCount+2 {
		t.Fatalf("insert count = %d, want %d", got, baseCount+2)
	}
	var slots [2]uint8
	for i := range keys {
		assertConcurrentPrimaryRaw(t, coll, keys[i], values[i])
		if got, present, readErr := snapshot.AppendRaw(nil, keys[i]); readErr != nil || present {
			t.Fatalf("old snapshot insert %d = %s,%v,%v", i, got, present, readErr)
		}
		insertRoute, routeOK := router.Route(keys[i])
		if !routeOK {
			t.Fatalf("insert route %d disappeared", i)
		}
		value, disposition, slot := coll.overlay().lookup(
			insertRoute.Bucket, insertRoute.Hash, keys[i], coll.Generation(),
		)
		if disposition != primaryUnifiedOverlayValue || !bytes.Equal(value, values[i]) {
			t.Fatalf("insert overlay %d = %s,%d", i, value, disposition)
		}
		slots[i] = slot
	}
	if slots[0] == slots[1] {
		t.Fatalf("competing inserts claimed slot %d", slots[0])
	}
	if got := coll.Stats().PrimaryOverlayFolds; got != baseFolds {
		t.Fatalf("competing insert folds = %d, baseline %d", got, baseFolds)
	}
	if got := len(coll.primaryPendingParents); got != 0 {
		t.Fatalf("competing inserts created %d structural parents", got)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	image := captureJournalImage(t, fixture.path)
	recoveryPath := filepath.Join(t.TempDir(), "concurrent-insert-recovery.vibe")
	if err := os.WriteFile(recoveryPath, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(recoveryPath+".rjournal", image.journal, 0o600); err != nil {
		t.Fatal(err)
	}
	recoveryFile, err := os.OpenFile(recoveryPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer recoveryFile.Close()
	recovered, err := Open(recoveryFile, concurrentPrimaryTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if got := recovered.Generation(); got != baseGeneration+2 {
		t.Fatalf("recovered insert generation = %d, want %d", got, baseGeneration+2)
	}
	if got := recovered.Len(); got != baseCount+2 {
		t.Fatalf("recovered insert count = %d, want %d", got, baseCount+2)
	}
	for i := range keys {
		assertConcurrentPrimaryRaw(t, recovered, keys[i], values[i])
	}
}

func TestConcurrentPrimaryReplaceLateReaderDisablesArenaReuse(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	key := []byte(fixture.keys[0])
	first := []byte(`{"arena":"left","revision":1}`)
	second := []byte(`{"arena":"next","revision":2}`)
	if len(first) != len(second) {
		t.Fatal("test values are not the same size")
	}
	if created, err := coll.Put(key, first); err != nil || created {
		t.Fatalf("first Put = %v,%v", created, err)
	}
	firstGeneration := coll.Generation()
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	used := coll.overlay().used.Load()

	staged := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	previous := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		close(staged)
		<-release
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previous })
	result := make(chan concurrentPrimaryPutResult, 1)
	go func() {
		created, err := coll.Put(key, second)
		result <- concurrentPrimaryPutResult{created: created, err: err}
	}()
	awaitConcurrentPrimary(t, staged, "same-size replacement staging")
	epoch, ok := coll.readEpochs.Enter(firstGeneration)
	if !ok {
		t.Fatal("could not pin late direct-read epoch")
	}
	defer epoch.Exit()
	releaseOnce.Do(func() { close(release) })
	put := awaitConcurrentPrimary(t, result, "reader-fenced replacement")
	if put.err != nil || put.created {
		t.Fatalf("second Put = %v,%v", put.created, put.err)
	}
	if got, want := coll.overlay().used.Load(),
		used+uint32(len(key)+len(second)); got != want {
		t.Fatalf("reader-fenced arena used = %d, want fresh-copy %d", got, want)
	}
	router := coll.primaryRouter.Load()
	route, ok := router.Route(key)
	if !ok {
		t.Fatal("route disappeared")
	}
	old, disposition, _ := coll.overlay().lookup(
		route.Bucket, route.Hash, key, firstGeneration,
	)
	if disposition != primaryUnifiedOverlayValue || !bytes.Equal(old, first) {
		t.Fatalf("old reader generation = %q,%d, want %s",
			old, disposition, first)
	}
	assertConcurrentPrimaryRaw(t, coll, key, second)
}

func TestConcurrentPrimaryReplaceDisjointStripesStageBeforePublish(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 4096, concurrentPrimaryTestOptions(),
	)
	_, targets := concurrentPrimaryTestTargets(t, fixture)
	baseGeneration := fixture.collection.Generation()
	baseStats := fixture.collection.Stats()

	staged := make(chan storeio.BucketID, 2)
	published := make(chan uint64, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	previousStaged := concurrentPrimaryReplaceStagedHook
	previousPublish := concurrentPrimaryReplacePublishHook
	concurrentPrimaryReplaceStagedHook = func(bucket storeio.BucketID) {
		staged <- bucket
		<-release
	}
	concurrentPrimaryReplacePublishHook = func(_ storeio.BucketID, generation uint64) {
		published <- generation
	}
	t.Cleanup(func() {
		concurrentPrimaryReplaceStagedHook = previousStaged
		concurrentPrimaryReplacePublishHook = previousPublish
	})

	values := [][]byte{
		canonicalConcurrentPrimaryValue(t, []byte(`{ "lane": 1, "state": "left" }`)),
		canonicalConcurrentPrimaryValue(t, []byte(`{ "lane": 2, "state": "right" }`)),
	}
	results := make(chan concurrentPrimaryPutResult, 2)
	for lane, target := range targets {
		go func() {
			created, err := fixture.collection.Put(
				[]byte(fixture.keys[target]), values[lane],
			)
			results <- concurrentPrimaryPutResult{created: created, err: err}
		}()
	}
	first := awaitConcurrentPrimary(t, staged, "first staged replacement")
	second := awaitConcurrentPrimary(t, staged, "second staged replacement")
	if first == second {
		t.Fatalf("both disjoint replacements routed to bucket %d", first)
	}
	if primaryConcurrentStripeIndex(first) == primaryConcurrentStripeIndex(second) {
		t.Fatalf(
			"buckets %d and %d unexpectedly share stripe %d",
			first, second, primaryConcurrentStripeIndex(first),
		)
	}
	// Both calls have completed canonicalization, routing, lookup, and their
	// independent bucket-stripe acquisition. Neither can reach publication
	// until this release, proving useful work overlaps before the publisher.
	releaseOnce.Do(func() { close(release) })
	for range 2 {
		result := awaitConcurrentPrimary(t, results, "disjoint replacement")
		if result.err != nil || result.created {
			t.Fatalf("disjoint replacement: created=%v err=%v", result.created, result.err)
		}
	}
	for offset := range 2 {
		if got := awaitConcurrentPrimary(t, published, "published replacement generation"); got != baseGeneration+uint64(offset)+1 {
			t.Fatalf(
				"publish hook generation %d = %d, want %d",
				offset, got, baseGeneration+uint64(offset)+1,
			)
		}
	}
	for lane, target := range targets {
		assertConcurrentPrimaryRaw(
			t, fixture.collection, []byte(fixture.keys[target]), values[lane],
		)
	}
	if got := fixture.collection.Generation(); got != baseGeneration+2 {
		t.Fatalf("generation = %d, want %d", got, baseGeneration+2)
	}
	if got := fixture.collection.Stats().ConcurrentPrimaryReplaces -
		baseStats.ConcurrentPrimaryReplaces; got != 2 {
		t.Fatalf("concurrent replacements = %d, want 2", got)
	}
}
