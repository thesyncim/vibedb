package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func TestConcurrentPrimaryDeleteRestoreKeepsStableSlotAndExactCuts(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 512, concurrentPrimaryTestOptions(),
	)
	coll := fixture.collection
	at := len(fixture.keys) / 2
	key := []byte(fixture.keys[at])
	want := canonicalConcurrentPrimaryValue(t, fixture.values[at])
	route, ok := coll.primaryRouter.Load().Route(key)
	if !ok {
		t.Fatalf("route existing key %q", key)
	}
	lease, err := coll.primaryRouter.Load().AcquireLeaf(coll.cache, route)
	if err != nil {
		t.Fatal(err)
	}
	leaf, admitted := storeio.AdmittedCompactPrimaryStripe(
		lease.Page(), coll.storeID, route.Bucket,
	)
	if !admitted {
		lease.Release()
		t.Fatal("target is not an admitted unified leaf")
	}
	rank, found := leaf.FindKey(key)
	baseSlot, slotOK := leaf.PostingSlot(rank)
	_, overflow := leaf.OverflowRef(rank)
	if !found || overflow {
		lease.Release()
		t.Fatalf("base lookup = found %v overflow %v", found, overflow)
	}
	if !slotOK {
		lease.Release()
		t.Fatal("base lookup has no posting slot")
	}
	baseValue, decoded := leaf.AppendValue(nil, rank)
	if !decoded {
		lease.Release()
		t.Fatal("base lookup value did not decode")
	}
	baseLen := len(baseValue)
	lease.Release()

	baseGeneration := coll.Generation()
	baseCount := coll.Len()
	baseOverlayCount := coll.overlay().count.Load()
	baseFolds := coll.Stats().PrimaryOverlayFolds
	var staged atomic.Int64
	previousStaged := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		staged.Add(1)
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previousStaged })

	deleted, err := coll.Delete(key)
	if err != nil || !deleted {
		t.Fatalf("Delete = %v,%v", deleted, err)
	}
	if got := coll.Generation(); got != baseGeneration+1 {
		t.Fatalf("delete generation = %d, want %d", got, baseGeneration+1)
	}
	if got := coll.Len(); got != baseCount-1 {
		t.Fatalf("delete count = %d, want %d", got, baseCount-1)
	}
	if got, present, readErr := coll.AppendRaw(nil, key); readErr != nil || present {
		t.Fatalf("deleted read = %s,%v,%v", got, present, readErr)
	}
	deleteRecord := coll.overlay().records[baseOverlayCount]
	if deleteRecord.kind != primaryUnifiedOverlayDelete ||
		deleteRecord.countDelta != -1 || deleteRecord.slot != baseSlot ||
		int(deleteRecord.rawDelta) !=
			-storeio.CommonPrimaryUnifiedInsertedTrivialBytes(key, baseLen) {
		t.Fatalf("delete record = %#v", deleteRecord)
	}
	if _, disposition, slot := coll.overlay().lookup(
		route.Bucket, route.Hash, key, baseGeneration+1,
	); disposition != primaryUnifiedOverlayDeleted || slot != baseSlot {
		t.Fatalf("delete cut = disposition %d slot %d, want deleted/%d",
			disposition, slot, baseSlot)
	}

	// A repeated Delete is a leaf-local no-op: no record or generation appears.
	deleted, err = coll.Delete(key)
	if err != nil || deleted {
		t.Fatalf("second Delete = %v,%v", deleted, err)
	}
	if got := coll.Generation(); got != baseGeneration+1 {
		t.Fatalf("no-op delete generation = %d, want %d", got, baseGeneration+1)
	}
	if got := coll.overlay().count.Load(); got != baseOverlayCount+1 {
		t.Fatalf("no-op delete overlay count = %d, want %d", got, baseOverlayCount+1)
	}

	created, err := coll.Put(key, fixture.values[at])
	if err != nil || !created {
		t.Fatalf("restore Put = %v,%v", created, err)
	}
	if got := coll.Generation(); got != baseGeneration+2 {
		t.Fatalf("restore generation = %d, want %d", got, baseGeneration+2)
	}
	if got := coll.Len(); got != baseCount {
		t.Fatalf("restore count = %d, want %d", got, baseCount)
	}
	assertConcurrentPrimaryRaw(t, coll, key, want)
	restoreRecord := coll.overlay().records[baseOverlayCount+1]
	if restoreRecord.kind != primaryUnifiedOverlayPut ||
		restoreRecord.countDelta != 1 || restoreRecord.slot != baseSlot ||
		int(restoreRecord.rawDelta) !=
			storeio.CommonPrimaryUnifiedInsertedTrivialBytes(key, len(want)) {
		t.Fatalf("restore record = %#v", restoreRecord)
	}
	if int(deleteRecord.rawDelta)+int(restoreRecord.rawDelta) != 0 {
		t.Fatalf("round-trip raw delta = %d + %d, want zero",
			deleteRecord.rawDelta, restoreRecord.rawDelta)
	}
	if value, disposition, slot := coll.overlay().lookup(
		route.Bucket, route.Hash, key, baseGeneration+2,
	); disposition != primaryUnifiedOverlayValue || slot != baseSlot ||
		!bytes.Equal(value, want) {
		t.Fatalf("restore cut = %s,%d,%d, want %s,value,%d",
			value, disposition, slot, want, baseSlot)
	}
	if _, disposition, _ := coll.overlay().lookup(
		route.Bucket, route.Hash, key, baseGeneration+1,
	); disposition != primaryUnifiedOverlayDeleted {
		t.Fatalf("historical delete cut disposition = %d", disposition)
	}
	if raw, rows := coll.overlay().pendingBucketDeltas(
		route.Bucket,
	); raw != 0 || rows != 0 {
		t.Fatalf("round-trip bucket deltas = %d,%d, want 0,0", raw, rows)
	}
	if got := staged.Load(); got != 2 {
		t.Fatalf("concurrent stages = %d, want delete+restore", got)
	}
	if got := len(coll.primaryPendingParents); got != 0 {
		t.Fatalf("delete+restore created %d structural parents", got)
	}
	if got := coll.Stats().PrimaryOverlayFolds; got != baseFolds {
		t.Fatalf("delete+restore folds = %d, baseline %d", got, baseFolds)
	}
	if current, routeOK := coll.primaryRouter.Load().Route(key); !routeOK ||
		current.Ref != route.Ref {
		t.Fatalf("resident route changed from %v to %v,%v", route.Ref, current.Ref, routeOK)
	}

	entries, complete, err := coll.overlay().checkpointEntries(
		make([]storeio.RecoveryBatchEntry, 0, 2),
		baseGeneration, baseGeneration+2,
	)
	if err != nil || !complete || len(entries) != 2 ||
		entries[0].Kind != storeio.RecoveryRecordKindDelete ||
		entries[1].Kind != storeio.RecoveryRecordKindPut ||
		!bytes.Equal(entries[1].Value, want) {
		t.Fatalf("checkpoint entries = %#v complete=%v err=%v",
			entries, complete, err)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := coll.DurableGeneration(); got != baseGeneration+2 {
		t.Fatalf("durable generation = %d, want %d", got, baseGeneration+2)
	}
	image := captureJournalImage(t, fixture.path)
	recoveryPath := filepath.Join(t.TempDir(), "delete-restore-recovery.vibe")
	if err := os.WriteFile(recoveryPath, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(
		recoveryPath+".rjournal", image.journal, 0o600,
	); err != nil {
		t.Fatal(err)
	}
	recoveryFile, err := os.OpenFile(recoveryPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer recoveryFile.Close()
	recovered, err := Open(recoveryFile, concurrentPrimaryTestOptions())
	if err != nil {
		_ = recoveryFile.Close()
		t.Fatal(err)
	}
	defer recovered.Close()
	if got := recovered.Generation(); got != baseGeneration+2 {
		t.Fatalf("recovered generation = %d, want %d", got, baseGeneration+2)
	}
	if got := recovered.Len(); got != baseCount {
		t.Fatalf("recovered count = %d, want %d", got, baseCount)
	}
	assertConcurrentPrimaryRaw(t, recovered, key, want)
}

func TestConcurrentPrimaryDeleteRestoreDisjointStripesStageInParallel(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 4096, concurrentPrimaryTestOptions(),
	)
	_, targets := concurrentPrimaryTestTargets(t, fixture)
	baseGeneration := fixture.collection.Generation()
	baseCount := fixture.collection.Len()
	baseFolds := fixture.collection.Stats().PrimaryOverlayFolds

	staged := make(chan storeio.BucketID, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	previousStaged := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(bucket storeio.BucketID) {
		staged <- bucket
		<-release
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previousStaged })

	deleteResults := make(chan concurrentPrimaryDeleteResult, 2)
	for _, target := range targets {
		go func() {
			deleted, err := fixture.collection.Delete(
				[]byte(fixture.keys[target]),
			)
			deleteResults <- concurrentPrimaryDeleteResult{
				deleted: deleted, err: err,
			}
		}()
	}
	first := awaitConcurrentPrimary(t, staged, "first staged delete")
	second := awaitConcurrentPrimary(t, staged, "second staged delete")
	if first == second ||
		primaryConcurrentStripeIndex(first) == primaryConcurrentStripeIndex(second) {
		t.Fatalf("delete buckets are not disjoint stripes: %d/%d", first, second)
	}
	releaseOnce.Do(func() { close(release) })
	for range 2 {
		result := awaitConcurrentPrimary(t, deleteResults, "disjoint delete")
		if result.err != nil || !result.deleted {
			t.Fatalf("disjoint Delete = %v,%v", result.deleted, result.err)
		}
	}
	if got := fixture.collection.Generation(); got != baseGeneration+2 {
		t.Fatalf("delete generation = %d, want %d", got, baseGeneration+2)
	}
	if got := fixture.collection.Len(); got != baseCount-2 {
		t.Fatalf("delete count = %d, want %d", got, baseCount-2)
	}

	putResults := make(chan concurrentPrimaryPutResult, 2)
	for _, target := range targets {
		go func() {
			created, err := fixture.collection.Put(
				[]byte(fixture.keys[target]), fixture.values[target],
			)
			putResults <- concurrentPrimaryPutResult{
				created: created, err: err,
			}
		}()
	}
	// release is already closed; both resurrection calls still report their
	// completed leaf-local inspection through the same deterministic seam.
	first = awaitConcurrentPrimary(t, staged, "first staged restore")
	second = awaitConcurrentPrimary(t, staged, "second staged restore")
	if first == second ||
		primaryConcurrentStripeIndex(first) == primaryConcurrentStripeIndex(second) {
		t.Fatalf("restore buckets are not disjoint stripes: %d/%d", first, second)
	}
	for range 2 {
		result := awaitConcurrentPrimary(t, putResults, "disjoint restore")
		if result.err != nil || !result.created {
			t.Fatalf("disjoint restore = %v,%v", result.created, result.err)
		}
	}
	if got := fixture.collection.Generation(); got != baseGeneration+4 {
		t.Fatalf("round-trip generation = %d, want %d", got, baseGeneration+4)
	}
	if got := fixture.collection.Len(); got != baseCount {
		t.Fatalf("round-trip count = %d, want %d", got, baseCount)
	}
	for _, target := range targets {
		assertConcurrentPrimaryRaw(
			t, fixture.collection, []byte(fixture.keys[target]),
			canonicalConcurrentPrimaryValue(t, fixture.values[target]),
		)
	}
	if got := len(fixture.collection.primaryPendingParents); got != 0 {
		t.Fatalf("parallel churn created %d structural parents", got)
	}
	if got := fixture.collection.Stats().PrimaryOverlayFolds; got != baseFolds {
		t.Fatalf("parallel churn folds = %d, baseline %d", got, baseFolds)
	}
	entries, complete, err :=
		fixture.collection.overlay().checkpointEntries(
			make([]storeio.RecoveryBatchEntry, 0, 4),
			baseGeneration, baseGeneration+4,
		)
	if err != nil || !complete || len(entries) != 4 ||
		entries[0].Kind != storeio.RecoveryRecordKindDelete ||
		entries[1].Kind != storeio.RecoveryRecordKindDelete ||
		entries[2].Kind != storeio.RecoveryRecordKindPut ||
		entries[3].Kind != storeio.RecoveryRecordKindPut {
		t.Fatalf("parallel churn journal = %#v complete=%v err=%v",
			entries, complete, err)
	}
}

func TestConcurrentPrimaryDeleteRestoreSameBucketNoLostCount(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 4096, concurrentPrimaryTestOptions(),
	)
	targets, _ := concurrentPrimaryTestTargets(t, fixture)
	keys := [2][]byte{
		[]byte(fixture.keys[targets[0]]),
		[]byte(fixture.keys[targets[1]]),
	}
	values := [2][]byte{
		fixture.values[targets[0]], fixture.values[targets[1]],
	}
	route, ok := fixture.collection.primaryRouter.Load().Route(keys[0])
	if !ok {
		t.Fatal("route first same-bucket key")
	}
	other, ok := fixture.collection.primaryRouter.Load().Route(keys[1])
	if !ok || other.Bucket != route.Bucket {
		t.Fatalf("same-bucket routes = %d/%d, ok=%v", route.Bucket, other.Bucket, ok)
	}
	baseGeneration := fixture.collection.Generation()
	baseCount := fixture.collection.Len()

	var phase atomic.Int32
	var blocked [2]atomic.Bool
	var stages [2]atomic.Int64
	entered := [2]chan struct{}{make(chan struct{}, 1), make(chan struct{}, 1)}
	contended := [2]chan struct{}{make(chan struct{}, 1), make(chan struct{}, 1)}
	release := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	previousStaged := concurrentPrimaryReplaceStagedHook
	previousPublish := concurrentPrimaryReplacePublishHook
	previousContended := concurrentPrimaryStripeContendedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		stages[phase.Load()].Add(1)
	}
	concurrentPrimaryReplacePublishHook = func(
		bucket storeio.BucketID, _ uint64,
	) {
		at := phase.Load()
		if bucket == route.Bucket && blocked[at].CompareAndSwap(false, true) {
			entered[at] <- struct{}{}
			<-release[at]
		}
	}
	concurrentPrimaryStripeContendedHook = func(bucket storeio.BucketID) {
		if bucket == route.Bucket {
			contended[phase.Load()] <- struct{}{}
		}
	}
	t.Cleanup(func() {
		concurrentPrimaryReplaceStagedHook = previousStaged
		concurrentPrimaryReplacePublishHook = previousPublish
		concurrentPrimaryStripeContendedHook = previousContended
	})

	deleteResults := make(chan concurrentPrimaryDeleteResult, 2)
	go func() {
		deleted, err := fixture.collection.Delete(keys[0])
		deleteResults <- concurrentPrimaryDeleteResult{deleted: deleted, err: err}
	}()
	awaitConcurrentPrimary(t, entered[0], "blocked same-bucket delete publisher")
	go func() {
		deleted, err := fixture.collection.Delete(keys[1])
		deleteResults <- concurrentPrimaryDeleteResult{deleted: deleted, err: err}
	}()
	awaitConcurrentPrimary(t, contended[0], "same-bucket delete contention")
	close(release[0])
	for range 2 {
		result := awaitConcurrentPrimary(t, deleteResults, "same-bucket delete")
		if result.err != nil || !result.deleted {
			t.Fatalf("same-bucket Delete = %v,%v", result.deleted, result.err)
		}
	}
	if got := fixture.collection.Generation(); got != baseGeneration+2 {
		t.Fatalf("same-bucket delete generation = %d, want %d", got, baseGeneration+2)
	}
	if got := fixture.collection.Len(); got != baseCount-2 {
		t.Fatalf("same-bucket delete count = %d, want %d", got, baseCount-2)
	}
	if got := stages[0].Load(); got != 2 {
		t.Fatalf("same-bucket fast deletes = %d, want both serialized", got)
	}

	phase.Store(1)
	putResults := make(chan concurrentPrimaryPutResult, 2)
	go func() {
		created, err := fixture.collection.Put(keys[0], values[0])
		putResults <- concurrentPrimaryPutResult{created: created, err: err}
	}()
	awaitConcurrentPrimary(t, entered[1], "blocked same-bucket restore publisher")
	go func() {
		created, err := fixture.collection.Put(keys[1], values[1])
		putResults <- concurrentPrimaryPutResult{created: created, err: err}
	}()
	awaitConcurrentPrimary(t, contended[1], "same-bucket restore contention")
	close(release[1])
	for range 2 {
		result := awaitConcurrentPrimary(t, putResults, "same-bucket restore")
		if result.err != nil || !result.created {
			t.Fatalf("same-bucket restore = %v,%v", result.created, result.err)
		}
	}
	if got := fixture.collection.Generation(); got != baseGeneration+4 {
		t.Fatalf("same-bucket round-trip generation = %d, want %d", got, baseGeneration+4)
	}
	if got := fixture.collection.Len(); got != baseCount {
		t.Fatalf("same-bucket round-trip count = %d, want %d", got, baseCount)
	}
	if got := stages[1].Load(); got != 2 {
		t.Fatalf("same-bucket fast restores = %d, want both serialized", got)
	}
	for i := range keys {
		assertConcurrentPrimaryRaw(
			t, fixture.collection, keys[i],
			canonicalConcurrentPrimaryValue(t, values[i]),
		)
	}
}

func TestConcurrentPrimaryDeleteFallbackShapes(t *testing.T) {
	type fallbackCase struct {
		name         string
		count        int
		options      func(*testing.T) Options
		open         func(*testing.T, Options) concurrentPrimaryTestFixture
		seedOverflow bool
	}
	baseOptions := func(*testing.T) Options { return concurrentPrimaryTestOptions() }
	cases := []fallbackCase{
		{
			name:    "last-row",
			count:   1,
			options: baseOptions,
		},
		{
			name:  "recovery-journal",
			count: 256,
			options: func(*testing.T) Options {
				options := concurrentPrimaryTestOptions()
				options.RecoveryJournal = true
				return options
			},
		},
		{
			name:  "exact-index",
			count: 256,
			options: func(*testing.T) Options {
				return primaryExactOverlayTestOptions("/group")
			},
		},
		{
			name:  "schema",
			count: 1,
			options: func(t *testing.T) Options {
				schema, err := store.CompileSchema(store.SchemaDefinition{
					Root: store.SchemaObject,
					Fields: []store.SchemaField{{
						Path: "/id", Types: store.SchemaInteger, Required: true,
					}},
				})
				if err != nil {
					t.Fatal(err)
				}
				options := concurrentPrimaryTestOptions()
				options.Table.Schema = schema
				return options
			},
			open: openConcurrentPrimarySeededTestFixture,
		},
		{
			name:         "overflow",
			count:        256,
			seedOverflow: true,
			options: func(*testing.T) Options {
				options := concurrentPrimaryTestOptions()
				options.InlineValueBytes = 64
				options.MaxDocumentBytes = 2048
				return options
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			options := test.options(t)
			var fixture concurrentPrimaryTestFixture
			if test.open != nil {
				fixture = test.open(t, options)
			} else {
				fixture = openConcurrentPrimaryTestFixture(t, test.count, options)
			}
			key := []byte(fixture.keys[0])
			if test.seedOverflow {
				overflowValue := fmt.Appendf(
					nil, `{"overflow":%q}`, bytes.Repeat([]byte("x"), 512),
				)
				created, err := fixture.collection.Put(key, overflowValue)
				if err != nil || created {
					t.Fatalf("seed overflow = %v,%v", created, err)
				}
			}
			baseGeneration := fixture.collection.Generation()
			baseCount := fixture.collection.Len()
			var staged atomic.Int64
			previousStaged := concurrentPrimaryReplaceStagedHook
			concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
				staged.Add(1)
			}
			t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previousStaged })
			deleted, err := fixture.collection.Delete(key)
			if err != nil || !deleted {
				t.Fatalf("fallback Delete = %v,%v", deleted, err)
			}
			if got := staged.Load(); got != 0 {
				t.Fatalf("fallback shape staged %d concurrent deletes", got)
			}
			if got := fixture.collection.Generation(); got <= baseGeneration {
				t.Fatalf("fallback generation = %d, want > %d", got, baseGeneration)
			}
			if got := fixture.collection.Len(); got != baseCount-1 {
				t.Fatalf("fallback count = %d, want %d", got, baseCount-1)
			}
			if got, present, readErr := fixture.collection.AppendRaw(nil, key); readErr != nil || present {
				t.Fatalf("fallback deleted read = %s,%v,%v", got, present, readErr)
			}
		})
	}
}

func TestConcurrentPrimaryDeleteRestoreMultiOwnerStress(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 4096, concurrentPrimaryTestOptions(),
	)
	const (
		workers = 8
		loops   = 16
	)
	targets := make([]int, 0, workers)
	seenStripes := make(map[uint32]struct{}, workers)
	for _, bucket := range concurrentPrimaryTestBuckets(t, fixture) {
		if len(bucket.indices) < 2 {
			continue
		}
		stripe := primaryConcurrentStripeIndex(bucket.id)
		if _, exists := seenStripes[stripe]; exists {
			continue
		}
		seenStripes[stripe] = struct{}{}
		targets = append(targets, bucket.indices[0])
		if len(targets) == workers {
			break
		}
	}
	if len(targets) != workers {
		t.Fatalf("found %d distinct dense stripes, want %d", len(targets), workers)
	}
	baseGeneration := fixture.collection.Generation()
	baseCount := fixture.collection.Len()
	baseFolds := fixture.collection.Stats().PrimaryOverlayFolds
	var staged atomic.Int64
	previousStaged := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		staged.Add(1)
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previousStaged })

	start := make(chan struct{})
	errorsOut := make(chan error, workers)
	var wait sync.WaitGroup
	wait.Add(workers)
	for _, target := range targets {
		go func() {
			defer wait.Done()
			<-start
			key := []byte(fixture.keys[target])
			value := fixture.values[target]
			for iteration := range loops {
				deleted, err := fixture.collection.Delete(key)
				if err != nil || !deleted {
					errorsOut <- fmt.Errorf(
						"worker %d delete %d = %v,%v",
						target, iteration, deleted, err,
					)
					return
				}
				created, err := fixture.collection.Put(key, value)
				if err != nil || !created {
					errorsOut <- fmt.Errorf(
						"worker %d restore %d = %v,%v",
						target, iteration, created, err,
					)
					return
				}
			}
		}()
	}
	close(start)
	wait.Wait()
	close(errorsOut)
	for err := range errorsOut {
		t.Fatal(err)
	}
	wantMutations := uint64(2 * workers * loops)
	if got := fixture.collection.Generation(); got != baseGeneration+wantMutations {
		t.Fatalf("stress generation = %d, want %d",
			got, baseGeneration+wantMutations)
	}
	if got := fixture.collection.Len(); got != baseCount {
		t.Fatalf("stress count = %d, want %d", got, baseCount)
	}
	if got := staged.Load(); got != int64(wantMutations) {
		t.Fatalf("stress concurrent stages = %d, want %d", got, wantMutations)
	}
	if got := fixture.collection.Stats().PrimaryOverlayFolds; got != baseFolds {
		t.Fatalf("stress folds = %d, baseline %d", got, baseFolds)
	}
	for _, target := range targets {
		assertConcurrentPrimaryRaw(
			t, fixture.collection, []byte(fixture.keys[target]),
			canonicalConcurrentPrimaryValue(t, fixture.values[target]),
		)
	}
}

func TestConcurrentPrimaryDeletePressurePublishesPrefixAndRetries(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(
		t, 4096, concurrentPrimaryTestOptions(),
	)
	_, targets := concurrentPrimaryTestTargets(t, fixture)
	fillKey := []byte(fixture.keys[targets[0]])
	for generation := range primaryUnifiedOverlayRecords - 1 {
		value := fmt.Appendf(nil, `{"pressure":%d}`, generation)
		created, err := fixture.collection.Put(fillKey, value)
		if err != nil || created {
			t.Fatalf("fill replacement %d = %v,%v", generation, created, err)
		}
	}
	if got := fixture.collection.overlay().count.Load(); got != primaryUnifiedOverlayRecords-1 {
		t.Fatalf("pre-pressure overlay count = %d, want %d",
			got, primaryUnifiedOverlayRecords-1)
	}
	baseGeneration := fixture.collection.Generation()
	baseCount := fixture.collection.Len()
	baseStats := fixture.collection.Stats()
	var staged atomic.Int64
	previousStaged := concurrentPrimaryReplaceStagedHook
	concurrentPrimaryReplaceStagedHook = func(storeio.BucketID) {
		staged.Add(1)
	}
	t.Cleanup(func() { concurrentPrimaryReplaceStagedHook = previousStaged })

	results := make(chan concurrentPrimaryDeleteResult, 2)
	for _, target := range targets {
		go func() {
			deleted, err := fixture.collection.Delete(
				[]byte(fixture.keys[target]),
			)
			results <- concurrentPrimaryDeleteResult{deleted: deleted, err: err}
		}()
	}
	for range 2 {
		result := awaitConcurrentPrimary(t, results, "pressure delete")
		if result.err != nil || !result.deleted {
			t.Fatalf("pressure Delete = %v,%v", result.deleted, result.err)
		}
	}
	if got := fixture.collection.Generation(); got != baseGeneration+2 {
		t.Fatalf("pressure delete generation = %d, want %d", got, baseGeneration+2)
	}
	if got := fixture.collection.Len(); got != baseCount-2 {
		t.Fatalf("pressure delete count = %d, want %d", got, baseCount-2)
	}
	afterDelete := fixture.collection.Stats()
	if got := afterDelete.PrimaryOverlayCheckpointFolds - baseStats.PrimaryOverlayCheckpointFolds; got != 1 {
		t.Fatalf("pressure delete folds = %d, want one foreground fold", got)
	}
	if got := afterDelete.AutomaticCheckpoints - baseStats.AutomaticCheckpoints; got != 1 {
		t.Fatalf("pressure delete automatic checkpoints = %d, want 1", got)
	}
	if got := staged.Load(); got < 3 {
		t.Fatalf("pressure delete stages = %d, want prefix plus pressure retry", got)
	}

	for _, target := range targets {
		created, err := fixture.collection.Put(
			[]byte(fixture.keys[target]), fixture.values[target],
		)
		if err != nil || !created {
			t.Fatalf("post-pressure restore %d = %v,%v", target, created, err)
		}
	}
	if got := fixture.collection.Generation(); got != baseGeneration+4 {
		t.Fatalf("pressure round-trip generation = %d, want %d", got, baseGeneration+4)
	}
	if got := fixture.collection.Len(); got != baseCount {
		t.Fatalf("pressure round-trip count = %d, want %d", got, baseCount)
	}
	for _, target := range targets {
		assertConcurrentPrimaryRaw(
			t, fixture.collection, []byte(fixture.keys[target]),
			canonicalConcurrentPrimaryValue(t, fixture.values[target]),
		)
	}
}
