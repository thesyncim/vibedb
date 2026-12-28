package durable

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func TestFilePrimaryPutDeleteSnapshotCOW(t *testing.T) {
	for _, durability := range []DurabilityMode{
		DurabilitySync,
		DurabilityBufferedVisible,
	} {
		t.Run(fmt.Sprint(durability), func(t *testing.T) {
			built, keys, values := buildFilePrimaryCorpus(t, 1_000)
			options := Options{
				Backend: BackendPortable, ResidentBytes: 32 << 20,
				Durability: durability,
			}
			file := createPrimaryPointFile(
				t, built, options, "primary-mutate.vibe",
			)
			collection, err := Open(file, options)
			if err != nil {
				t.Fatal(err)
			}
			defer collection.Close()
			snapshot, err := collection.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.Close()

			updated := []byte(`{"id":500,"updated":true}`)
			if created, err := collection.Put(
				[]byte(keys[500]), updated,
			); err != nil || created {
				t.Fatalf("update = %v,%v", created, err)
			}
			insertedKey := "primary-key-000000500-extra"
			inserted := []byte(`{"inserted":true}`)
			if created, err := collection.Put(
				[]byte(insertedKey), inserted,
			); err != nil || !created {
				t.Fatalf("insert = %v,%v", created, err)
			}
			if deleted, err := collection.Delete(
				[]byte(keys[250]),
			); err != nil || !deleted {
				t.Fatalf("delete = %v,%v", deleted, err)
			}
			if collection.Len() != 1_000 {
				t.Fatalf("Len = %d, want 1000", collection.Len())
			}
			assertPrimaryRaw(t, collection, keys[500], updated, true)
			assertPrimaryRaw(t, collection, insertedKey, inserted, true)
			assertPrimaryRaw(t, collection, keys[250], nil, false)

			buffer := make([]byte, 0, 128)
			got, ok, err := snapshot.AppendRaw(buffer[:0], []byte(keys[500]))
			if err != nil || !ok || !bytes.Equal(got, values[500]) {
				t.Fatalf("snapshot update = %q,%v,%v", got, ok, err)
			}
			got, ok, err = snapshot.AppendRaw(buffer[:0], []byte(insertedKey))
			if err != nil || ok || len(got) != 0 {
				t.Fatalf("snapshot insert = %q,%v,%v", got, ok, err)
			}
			got, ok, err = snapshot.AppendRaw(buffer[:0], []byte(keys[250]))
			if err != nil || !ok || !bytes.Equal(got, values[250]) {
				t.Fatalf("snapshot delete = %q,%v,%v", got, ok, err)
			}
			if err := snapshot.Close(); err != nil {
				t.Fatal(err)
			}
			if err := collection.Flush(); err != nil {
				t.Fatal(err)
			}
			if err := collection.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(file, options)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			assertPrimaryRaw(t, reopened, keys[500], updated, true)
			assertPrimaryRaw(t, reopened, insertedKey, inserted, true)
			assertPrimaryRaw(t, reopened, keys[250], nil, false)
		})
	}
}

func TestFilePrimaryBufferedUnifiedOverlay(t *testing.T) {
	built, keys, values := buildFilePrimaryCorpus(t, 1_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(
		t, built, options, "primary-buffered.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	first := []byte(`{"hot":"first","id":500}`)
	second := []byte(`{"hot":"other","id":500}`)
	third := []byte(`{"hot":"third","id":500}`)
	fourth := []byte(`{"hot":"final","id":500}`)
	if len(first) != len(second) || len(second) != len(third) ||
		len(third) != len(fourth) {
		t.Fatal("same-size fixture drift")
	}
	if created, err := collection.Put([]byte(keys[500]), first); err != nil || created {
		t.Fatalf("first update = %v,%v", created, err)
	}
	if created, err := collection.Put([]byte(keys[500]), second); err != nil || created {
		t.Fatalf("second update = %v,%v", created, err)
	}
	if created, err := collection.Put([]byte(keys[500]), third); err != nil || created {
		t.Fatalf("third update = %v,%v", created, err)
	}
	assertPrimaryRaw(t, collection, keys[500], third, true)
	state := collection.state.Load()
	buffer := make([]byte, 0, 128)
	got, ok, err := collection.resolvePrimaryGraphPageWalk(
		buffer[:0], state, []byte(keys[500]),
	)
	if err != nil || !ok || !bytes.Equal(got, values[500]) {
		t.Fatalf(
			"pre-checkpoint page-walk = %q,%v,%v, want sealed %q",
			got, ok, err, values[500],
		)
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	if created, err := collection.Put([]byte(keys[500]), fourth); err != nil || created {
		t.Fatalf("snapshot-forced COW = %v,%v", created, err)
	}
	assertPrimaryRaw(t, collection, keys[500], fourth, true)
	got, ok, err = snapshot.AppendRaw(buffer[:0], []byte(keys[500]))
	if err != nil || !ok || !bytes.Equal(got, third) {
		t.Fatalf("snapshot after forced COW = %q,%v,%v", got, ok, err)
	}
}

func TestFilePrimarySchemalessPutCanonicalContract(t *testing.T) {
	built, keys, _ := buildFilePrimaryCorpus(t, 1_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "id", Paths: []string{"/id"}},
		},
	}
	file := createPrimaryPointFile(
		t, built, options, "primary-schemaless-canonical.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	key := []byte(keys[500])
	beforeGeneration := collection.Generation()
	beforeLen := collection.Len()
	beforeCount := collection.overlay().count.Load()
	beforeUsed := collection.overlay().used.Load()
	for _, invalid := range [][]byte{
		[]byte(`{"unterminated":`),
		[]byte(`{"valid":true} trailing`),
	} {
		if _, putErr := collection.Put(key, invalid); putErr == nil {
			t.Fatalf("invalid Put %q succeeded", invalid)
		}
		if got := collection.Generation(); got != beforeGeneration {
			t.Fatalf(
				"invalid Put advanced generation %d -> %d",
				beforeGeneration, got,
			)
		}
		if got := collection.Len(); got != beforeLen {
			t.Fatalf("invalid Put changed Len %d -> %d", beforeLen, got)
		}
		if got := collection.overlay().count.Load(); got != beforeCount {
			t.Fatalf("invalid Put changed overlay count %d -> %d", beforeCount, got)
		}
		if got := collection.overlay().used.Load(); got != beforeUsed {
			t.Fatalf("invalid Put changed overlay bytes %d -> %d", beforeUsed, got)
		}
	}

	input := []byte(
		" \n { \"z\" : 1.0, \"a\" : [ true, null ], \"m\" : \"x\" } \t",
	)
	want, err := vibejson.AppendCanonicalize(nil, input)
	if err != nil {
		t.Fatal(err)
	}
	if created, putErr := collection.Put(key, input); putErr != nil || created {
		t.Fatalf("canonicalizing Put = %v,%v", created, putErr)
	}
	if got := collection.Generation(); got != beforeGeneration+1 {
		t.Fatalf(
			"valid Put generation = %d, want %d",
			got, beforeGeneration+1,
		)
	}
	got, found, err := collection.AppendRaw(nil, key)
	if err != nil || !found || !bytes.Equal(got, want) {
		t.Fatalf("live canonical read = %q,%v,%v, want %q", got, found, err, want)
	}
	state := collection.state.Load()
	route, err := collection.currentPrimaryResidentRoute(state, key)
	if err != nil {
		t.Fatal(err)
	}
	overlayValue, disposition, _ := collection.overlay().lookup(
		route.Bucket, route.Hash, key, state.root.Generation,
	)
	if disposition != primaryUnifiedOverlayValue ||
		!bytes.Equal(overlayValue, want) {
		t.Fatalf(
			"overlay canonical value = %q,%v, want %q",
			overlayValue, disposition, want,
		)
	}

	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, found, err = reopened.AppendRaw(nil, key)
	if err != nil || !found || !bytes.Equal(got, want) {
		t.Fatalf(
			"reopened canonical read = %q,%v,%v, want %q",
			got, found, err, want,
		)
	}
}

func TestFilePrimaryBufferedCrashBoundary(t *testing.T) {
	built, keys, values := buildFilePrimaryCorpus(t, 1_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(
		t, built, options, "primary-crash-source.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	sealedRoot := collection.state.Load().root.PrimaryRoot
	sealedSize, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	sealedRetired := collection.Stats().PendingRetiredExtents
	updated := []byte(`{"crash":"buffered","id":500}`)
	if created, err := collection.Put(
		[]byte(keys[500]), updated,
	); err != nil || created {
		t.Fatalf("buffered update = %v,%v", created, err)
	}
	assertPrimaryRaw(t, collection, keys[500], updated, true)
	if got := collection.state.Load().root.PrimaryRoot; got != sealedRoot {
		t.Fatalf(
			"acknowledgement materialized primary root %v, want sealed %v",
			got, sealedRoot,
		)
	}
	if got := len(collection.primaryPendingParents); got != 0 {
		t.Fatalf("overlay update staged %d parent rewrites, want 0", got)
	}
	if !collection.overlay().hasPending() {
		t.Fatal("buffered update left no pending unified row overlay")
	}
	if got := collection.Stats().PendingRetiredExtents; got != sealedRetired {
		t.Fatalf(
			"pre-checkpoint retired extents = %d, want %d",
			got, sealedRetired,
		)
	}
	afterAckSize, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if afterAckSize.Size() != sealedSize.Size() {
		t.Fatalf(
			"acknowledgement file size = %d, want sealed %d",
			afterAckSize.Size(), sealedSize.Size(),
		)
	}

	before := clonePrimaryCrashFile(t, file, "before-checkpoint.vibe")
	beforeTable, err := Open(before, options)
	if err != nil {
		t.Fatal(err)
	}
	assertPrimaryRaw(t, beforeTable, keys[500], values[500], true)
	if err := beforeTable.Close(); err != nil {
		t.Fatal(err)
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}

	if err := collection.flushPhysicalForTest(); err != nil {
		t.Fatal(err)
	}
	if len(collection.primaryPendingParents) != 0 {
		t.Fatal("checkpoint retained pending primary parents")
	}
	if collection.overlay().hasPending() {
		t.Fatal("checkpoint retained pending unified row overlay")
	}
	after := clonePrimaryCrashFile(t, file, "after-checkpoint.vibe")
	afterTable, err := Open(after, options)
	if err != nil {
		t.Fatal(err)
	}
	assertPrimaryRaw(t, afterTable, keys[500], updated, true)
	if err := afterTable.Close(); err != nil {
		t.Fatal(err)
	}
	if err := after.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFilePrimaryBufferedOverlayFoldRewritesParentChainOnce(t *testing.T) {
	built, keys, values := buildFilePrimaryCorpus(t, 5_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(
		t, built, options, "primary-deferred-parents.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	state := collection.state.Load()
	firstIndex := 500
	firstKey := keys[firstIndex]
	firstResident, err := collection.currentPrimaryResidentRoute(
		state, []byte(firstKey),
	)
	if err != nil {
		t.Fatal(err)
	}
	secondIndex := -1
	var secondResident storeio.ResidentPrimaryRoute
	for index, candidate := range keys {
		route, routeErr := collection.currentPrimaryResidentRoute(
			state, []byte(candidate),
		)
		if routeErr != nil {
			t.Fatal(routeErr)
		}
		if route.Bucket != firstResident.Bucket {
			secondIndex = index
			secondResident = route
			break
		}
	}
	if secondIndex < 0 {
		t.Fatal("fixture did not span two routed leaves")
	}
	secondKey := keys[secondIndex]
	sealedRefs := make([]storeio.PageRef, 0, 12)
	addSealed := func(ref storeio.PageRef) {
		if slices.Contains(sealedRefs, ref) {
			return
		}
		sealedRefs = append(sealedRefs, ref)
	}
	for _, selected := range []struct {
		key      string
		resident storeio.ResidentPrimaryRoute
	}{
		{key: firstKey, resident: firstResident},
		{key: secondKey, resident: secondResident},
	} {
		var path filePrimaryMutationPath
		if err := collection.acquirePrimaryRoutingPath(
			&path, state, []byte(selected.key),
			selected.resident,
		); err != nil {
			t.Fatal(err)
		}
		addSealed(path.leafRoute.Ref)
		addSealed(path.anchorRoute.Ref)
		addSealed(path.tabletRoute.Ref)
		addSealed(path.catalogRef)
		if path.hasBranch {
			addSealed(path.branchRef)
		}
		addSealed(state.root.PrimaryRoot)
		path.Release()
	}
	wantRetired := uint64(len(sealedRefs))
	sealedRoot := state.root.PrimaryRoot
	before := collection.Stats()
	updates := []struct {
		key          string
		value        []byte
		dirtyBuckets int
	}{
		{
			key:          firstKey,
			value:        []byte(`{"value":"first deferred value"}`),
			dirtyBuckets: 1,
		},
		{
			key:          secondKey,
			value:        []byte(`{"value":"second deferred leaf"}`),
			dirtyBuckets: 2,
		},
		{
			key:          firstKey,
			value:        []byte(`{"value":"final"}`),
			dirtyBuckets: 2,
		},
	}
	for index, update := range updates {
		if created, putErr := collection.Put(
			[]byte(update.key), update.value,
		); putErr != nil || created {
			t.Fatalf(
				"Put %d = %v,%v", index, created, putErr,
			)
		}
		if got := collection.state.Load().root.PrimaryRoot; got != sealedRoot {
			t.Fatalf(
				"Put %d rewrote root %v, want %v",
				index, got, sealedRoot,
			)
		}
		if got := len(collection.primaryPendingParents); got != 0 {
			t.Fatalf(
				"Put %d entered structural pending-parent lane: %d",
				index, got,
			)
		}
		dirty, dirtyErr := collection.overlay().appendWaitingLeaves(nil)
		if gotDirty := len(dirty); dirtyErr != nil || gotDirty != update.dirtyBuckets {
			t.Fatalf(
				"Put %d dirty class-5 buckets = %d,%v, want %d,nil",
				index, gotDirty, dirtyErr, update.dirtyBuckets,
			)
		}
		assertPrimaryRaw(
			t, collection, update.key, update.value, true,
		)
	}
	pageWalk, ok, err := collection.resolvePrimaryGraphPageWalk(
		nil, collection.state.Load(), []byte(firstKey),
	)
	if err != nil || !ok ||
		!bytes.Equal(pageWalk, values[firstIndex]) {
		t.Fatalf(
			"pre-checkpoint walk = %q,%v,%v, want sealed %q",
			pageWalk, ok, err, values[firstIndex],
		)
	}
	if err := collection.flushPhysicalForTest(); err != nil {
		t.Fatal(err)
	}
	if collection.overlay().hasPending() ||
		len(collection.primaryPendingParents) != 0 {
		t.Fatal("checkpoint retained class-5 overlay or structural parents")
	}
	after := collection.Stats()
	if got := after.PendingRetiredExtents -
		before.PendingRetiredExtents; got != wantRetired {
		t.Fatalf(
			"checkpoint retired extents = %d, want one chain (%d)",
			got, wantRetired,
		)
	}
	if after.PublishedGeneration != collection.Generation() ||
		after.DurableGeneration != collection.Generation() {
		t.Fatalf(
			"checkpoint generations = published %d durable %d visible %d",
			after.PublishedGeneration, after.DurableGeneration,
			collection.Generation(),
		)
	}
	pageWalk, ok, err = collection.resolvePrimaryGraphPageWalk(
		pageWalk[:0], collection.state.Load(), []byte(firstKey),
	)
	if err != nil || !ok ||
		!bytes.Equal(pageWalk, updates[len(updates)-1].value) {
		t.Fatalf(
			"checkpoint walk = %q,%v,%v, want %q",
			pageWalk, ok, err, updates[len(updates)-1].value,
		)
	}
	pageWalk, ok, err = collection.resolvePrimaryGraphPageWalk(
		pageWalk[:0], collection.state.Load(), []byte(secondKey),
	)
	if err != nil || !ok ||
		!bytes.Equal(pageWalk, updates[1].value) {
		t.Fatalf(
			"second checkpoint walk = %q,%v,%v, want %q",
			pageWalk, ok, err, updates[1].value,
		)
	}
}

func TestFilePrimaryBufferedOverlayCapacityForcesFold(t *testing.T) {
	built, keys, _ := buildFilePrimaryCorpus(t, 5_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(
		t, built, options, "primary-pending-capacity.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	// Make record pressure deterministic without changing the production
	// overlay budget. One record fills the window; the next Put must fold it,
	// recycle the reader-free arena, and retry in a new window.
	collection.overlay().ensureBacking()
	collection.overlay().records =
		collection.overlay().records[:1]

	state := collection.state.Load()
	first := keys[0]
	firstRoute, err := collection.currentPrimaryResidentRoute(
		state, []byte(first),
	)
	if err != nil {
		t.Fatal(err)
	}
	second := ""
	for _, candidate := range keys[1:] {
		route, routeErr := collection.currentPrimaryResidentRoute(
			state, []byte(candidate),
		)
		if routeErr != nil {
			t.Fatal(routeErr)
		}
		if route.Bucket != firstRoute.Bucket {
			second = candidate
			break
		}
	}
	if second == "" {
		t.Fatal("fixture did not span two routed leaves")
	}
	firstValue := []byte(`{"capacity":"first"}`)
	secondValue := []byte(`{"capacity":"second"}`)
	if _, err := collection.Put([]byte(first), firstValue); err != nil {
		t.Fatal(err)
	}
	firstGeneration := collection.Generation()
	before := collection.Stats()
	if _, err := collection.Put([]byte(second), secondValue); err != nil {
		t.Fatal(err)
	}
	after := collection.Stats()
	if after.PrimaryOverlayFolds != before.PrimaryOverlayFolds+1 {
		t.Fatalf(
			"primary overlay folds = %d, want %d",
			after.PrimaryOverlayFolds,
			before.PrimaryOverlayFolds+1,
		)
	}
	if after.AutomaticCheckpoints != before.AutomaticCheckpoints {
		t.Fatalf("device-silent fold changed automatic checkpoints %d -> %d",
			before.AutomaticCheckpoints, after.AutomaticCheckpoints)
	}
	if got := collection.committer.PublishedGeneration(); got != firstGeneration {
		t.Fatalf(
			"capacity published generation = %d, want first folded cut %d",
			got, firstGeneration,
		)
	}
	if after.DurableGeneration != before.DurableGeneration {
		t.Fatalf(
			"device generation advanced from %d to %d during device-silent fold",
			before.DurableGeneration, after.DurableGeneration,
		)
	}
	if len(collection.primaryPendingParents) != 0 {
		t.Fatalf("new overlay window entered structural lane: %d parents",
			len(collection.primaryPendingParents))
	}
	if !collection.overlay().hasPending() {
		t.Fatal("second Put did not occupy the recycled overlay window")
	}
	assertPrimaryRaw(t, collection, first, firstValue, true)
	assertPrimaryRaw(t, collection, second, secondValue, true)
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if collection.DurableGeneration() != collection.Generation() {
		t.Fatalf("Flush left durable generation %d behind visible %d",
			collection.DurableGeneration(), collection.Generation())
	}
}

func TestFilePrimaryOverlayFoldStatsExcludeDeviceCheckpoints(t *testing.T) {
	open := func(t *testing.T) (*Table, []string) {
		t.Helper()
		built, keys, _ := buildFilePrimaryCorpus(t, 1_000)
		options := Options{
			Backend: BackendPortable, ResidentBytes: 32 << 20,
			Durability: DurabilityBufferedVisible,
		}
		file := createPrimaryPointFile(
			t, built, options, "primary-overlay-fold-stats.vibe",
		)
		collection, err := Open(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return collection, keys
	}
	assertFold := func(
		t *testing.T, collection *Table, before Stats,
		wantDeviceCommits uint64, reason primaryMaterializationReason,
	) {
		t.Helper()
		after := collection.Stats()
		if after.PrimaryOverlayFolds != before.PrimaryOverlayFolds+1 {
			t.Fatalf("primary overlay folds = %d, want %d",
				after.PrimaryOverlayFolds, before.PrimaryOverlayFolds+1)
		}
		if after.AutomaticCheckpoints != before.AutomaticCheckpoints {
			t.Fatalf("automatic checkpoints changed %d -> %d",
				before.AutomaticCheckpoints, after.AutomaticCheckpoints)
		}
		if got := after.DeviceCommits - before.DeviceCommits; got != wantDeviceCommits {
			t.Fatalf("device commit delta = %d, want %d",
				got, wantDeviceCommits)
		}
		if got := after.PrimaryOverlayMaterializationAttempts -
			before.PrimaryOverlayMaterializationAttempts; got != 1 {
			t.Fatalf("materialization attempts = %d, want 1", got)
		}
		if got := after.PrimaryOverlayMaterializations -
			before.PrimaryOverlayMaterializations; got != 1 {
			t.Fatalf("materializations = %d, want 1", got)
		}
		if got := after.PrimaryOverlayFoldNS.Count -
			before.PrimaryOverlayFoldNS.Count; got != 1 {
			t.Fatalf("fold latency observations = %d, want 1", got)
		}
		var gotReason uint64
		switch reason {
		case primaryMaterializationPressure:
			gotReason = after.PrimaryOverlayPressureFolds - before.PrimaryOverlayPressureFolds
		case primaryMaterializationSnapshot:
			gotReason = after.PrimaryOverlaySnapshotFolds - before.PrimaryOverlaySnapshotFolds
		case primaryMaterializationBarrier:
			gotReason = after.PrimaryOverlayBarrierFolds - before.PrimaryOverlayBarrierFolds
		default:
			t.Fatalf("unsupported device-silent reason %d", reason)
		}
		if gotReason != 1 {
			t.Fatalf("reason %d folds = %d, want 1", reason, gotReason)
		}
	}

	t.Run("delete-pressure", func(t *testing.T) {
		collection, keys := open(t)
		collection.overlay().ensureBacking()
		collection.overlay().records =
			collection.overlay().records[:1]
		if _, err := collection.Put(
			[]byte(keys[0]), []byte(`{"fold":"before-delete"}`),
		); err != nil {
			t.Fatal(err)
		}
		before := collection.Stats()
		if deleted, err := collection.Delete([]byte(keys[1])); err != nil ||
			!deleted {
			t.Fatalf("Delete = %v,%v", deleted, err)
		}
		assertFold(t, collection, before, 0, primaryMaterializationPressure)
	})

	t.Run("batch-pre-fold", func(t *testing.T) {
		quiet, quietKeys := open(t)
		quietBefore := quiet.Stats()
		if err := quiet.Update(func(batch *WriteBatch) error {
			return batch.Put(
				[]byte(quietKeys[1]), []byte(`{"fold":"quiet-batch"}`),
			)
		}); err != nil {
			t.Fatal(err)
		}
		quietDeviceCommits := quiet.Stats().DeviceCommits - quietBefore.DeviceCommits
		if quietDeviceCommits != 0 {
			t.Fatalf("quiet equivalent batch device commits = %d, want 0", quietDeviceCommits)
		}

		collection, keys := open(t)
		if _, err := collection.Put(
			[]byte(keys[0]), []byte(`{"fold":"before-batch"}`),
		); err != nil {
			t.Fatal(err)
		}
		before := collection.Stats()
		beforeDurableGeneration := collection.DurableGeneration()
		if err := collection.Update(func(batch *WriteBatch) error {
			// Existing-key Updates stay on the ordinary overlay. A batch
			// delete declines to COW, which must still barrier-fold the
			// pending Put.
			return batch.Delete([]byte(keys[1]))
		}); err != nil {
			t.Fatal(err)
		}
		// The foreground barrier fold materializes the pending overlay into the
		// next visible root without an incidental structural split; this remains
		// device-silent while the fold, barrier reason, and batch result are counted.
		assertFold(t, collection, before, 0, primaryMaterializationBarrier)
		after := collection.Stats()
		if after.PrimaryLeafSplits != before.PrimaryLeafSplits {
			t.Fatalf("batch-pre-fold leaf splits = %d, before %d",
				after.PrimaryLeafSplits, before.PrimaryLeafSplits)
		}
		if collection.DurableGeneration() != beforeDurableGeneration {
			t.Fatalf("batch-pre-fold advanced durable generation %d -> %d",
				beforeDurableGeneration, collection.DurableGeneration())
		}
		assertPrimaryRaw(t, collection, keys[0], []byte(`{"fold":"before-batch"}`), true)
		assertPrimaryRaw(t, collection, keys[1], nil, false)
	})

	t.Run("snapshot-fold", func(t *testing.T) {
		collection, keys := open(t)
		if _, err := collection.Put(
			[]byte(keys[0]), []byte(`{"fold":"before-snapshot"}`),
		); err != nil {
			t.Fatal(err)
		}
		before := collection.Stats()
		snapshot, err := collection.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snapshot.Close()
		assertFold(t, collection, before, 0, primaryMaterializationSnapshot)
	})

	t.Run("checkpoint-fold", func(t *testing.T) {
		collection, keys := open(t)
		if _, err := collection.Put(
			[]byte(keys[0]), []byte(`{"fold":"before-checkpoint"}`),
		); err != nil {
			t.Fatal(err)
		}
		before := collection.Stats()
		if err := collection.Flush(); err != nil {
			t.Fatal(err)
		}
		after := collection.Stats()
		if after.PrimaryOverlayFolds != before.PrimaryOverlayFolds ||
			after.PrimaryOverlayCheckpointFolds != before.PrimaryOverlayCheckpointFolds+1 ||
			after.PrimaryOverlayFoldNS.Count != before.PrimaryOverlayFoldNS.Count+1 {
			t.Fatalf("checkpoint fold stats before=%+v after=%+v", before, after)
		}
	})
}
