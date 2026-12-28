package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestBufferedJournalDeltaCrashReplayAndClose pins the complete cheap Flush
// lifecycle. Each round captures the lost pre-sync append and the synced batch,
// reopens both twice, and checks both rows and exact postings. Flush keeps the
// physical root unchanged; Close finally folds the overlay and recycles the
// journal.
func TestBufferedJournalDeltaCrashReplayAndClose(t *testing.T) {
	const documents = 320
	options := journalDeltaTestOptions()
	getFault, restoreFault := installJournalFaultSeam(t)
	defer restoreFault()
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), documents, options,
	)
	rootLazyBufferedJournal(t, coll)
	fault := getFault()
	if fault == nil {
		t.Fatal("journal fault seam was not installed")
	}
	path := coll.file.Name()

	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}
	baseGeneration := coll.Generation()
	baseRoute, err := coll.currentPrimaryResidentRoute(
		coll.state.Load(), []byte(templateHeavyOverlayKey(20)),
	)
	if err != nil {
		t.Fatal(err)
	}

	previousPre := recoveryJournalDeltaPreSyncHook
	previousPost := recoveryJournalDeltaPostSyncHook
	defer func() {
		recoveryJournalDeltaPreSyncHook = previousPre
		recoveryJournalDeltaPostSyncHook = previousPost
	}()

	type mutation func()
	putGroup := func(at, group int) mutation {
		return func() {
			key := templateHeavyOverlayKey(at)
			raw := journalDeltaGroupDoc(at, group)
			_, putErr := coll.Put([]byte(key), raw)
			if putErr != nil {
				t.Fatalf("Put(%s): %v", key, putErr)
			}
			want[key] = journalDeltaCanonical(t, raw)
			groups[key] = group
		}
	}
	deleteKey := func(at int) mutation {
		return func() {
			key := templateHeavyOverlayKey(at)
			deleted, deleteErr := coll.Delete([]byte(key))
			if deleteErr != nil || !deleted {
				t.Fatalf("Delete(%s) = %v,%v", key, deleted, deleteErr)
			}
			delete(want, key)
			delete(groups, key)
		}
	}

	rounds := [][]mutation{
		{
			putGroup(20, 40),
			deleteKey(21),
			putGroup(21, 41), // delete then restore in one delta cut
			deleteKey(22),
		},
		{
			deleteKey(20),
			putGroup(20, 42), // restore across the second delta cut
			putGroup(21, 43),
			deleteKey(23),
		},
	}
	for round, mutations := range rounds {
		priorWant := cloneStringMap(want)
		priorGroups := cloneIntMap(groups)
		priorGeneration := coll.DurableGeneration()
		priorJournal, readErr := os.ReadFile(path + ".rjournal")
		if readErr != nil {
			t.Fatal(readErr)
		}
		for _, mutate := range mutations {
			mutate()
		}
		target := coll.Generation()
		if target != priorGeneration+uint64(len(mutations)) {
			t.Fatalf("round %d generation = %d, want %d",
				round, target, priorGeneration+uint64(len(mutations)))
		}
		if !coll.overlay().hasPending() {
			t.Fatalf("round %d produced no unified overlay", round)
		}

		var preSync, postSync *journalCrashImage
		var preTarget, postTarget uint64
		recoveryJournalDeltaPreSyncHook = func(target uint64) {
			image := journalDeltaImageBeforeSync(t, path, priorJournal)
			preSync = &image
			preTarget = target
		}
		recoveryJournalDeltaPostSyncHook = func(target uint64) {
			image := captureJournalImage(t, path)
			postSync = &image
			postTarget = target
		}
		beforeStats := coll.Stats()
		beforeAppends, beforeSyncs := fault.Appends(), fault.Syncs()
		if err := coll.Flush(); err != nil {
			t.Fatalf("round %d delta Flush: %v", round, err)
		}
		afterStats := coll.Stats()
		if preSync == nil || postSync == nil ||
			preTarget != target || postTarget != target {
			t.Fatalf("round %d hooks pre=%v/%d post=%v/%d target=%d",
				round, preSync != nil, preTarget, postSync != nil, postTarget, target)
		}
		if afterStats.JournalDeltaCheckpoints !=
			beforeStats.JournalDeltaCheckpoints+1 ||
			afterStats.JournalDeltaRecords !=
				beforeStats.JournalDeltaRecords+uint64(len(mutations)) ||
			afterStats.JournalDeltaBytes <= beforeStats.JournalDeltaBytes {
			t.Fatalf("round %d delta stats before=%+v after=%+v",
				round, beforeStats, afterStats)
		}
		if fault.Appends() != beforeAppends+1 ||
			fault.Syncs() != beforeSyncs+1 {
			t.Fatalf("round %d journal work append %d->%d sync %d->%d",
				round, beforeAppends, fault.Appends(), beforeSyncs, fault.Syncs())
		}
		if coll.DurableGeneration() != target ||
			coll.committer.DurableGeneration() >= target {
			t.Fatalf("round %d logical/physical durable = %d/%d target=%d",
				round, coll.DurableGeneration(),
				coll.committer.DurableGeneration(), target)
		}
		if !coll.overlay().hasPending() {
			t.Fatalf("round %d delta Flush physically folded the overlay", round)
		}
		route, routeErr := coll.currentPrimaryResidentRoute(
			coll.state.Load(), []byte(templateHeavyOverlayKey(20)),
		)
		if routeErr != nil {
			t.Fatal(routeErr)
		}
		if route.Ref != baseRoute.Ref {
			t.Fatalf("round %d delta Flush changed physical leaf %v -> %v",
				round, baseRoute.Ref, route.Ref)
		}

		assertJournalDeltaImage(
			t, options, *preSync, priorWant, priorGroups,
			priorGeneration, fmt.Sprintf("round-%d/pre-sync", round),
		)
		assertJournalDeltaImage(
			t, options, *postSync, cloneStringMap(want), cloneIntMap(groups),
			target, fmt.Sprintf("round-%d/post-sync", round),
		)

		// The live read rule and exact overlay must match the same final state
		// without forcing Snapshot's physical fold.
		for at := range documents {
			key := templateHeavyOverlayKey(at)
			expected, expectedFound := want[key]
			got, found, readErr := coll.AppendRaw(nil, []byte(key))
			if readErr != nil || found != expectedFound ||
				expectedFound && string(got) != expected {
				t.Fatalf("round %d live %s = %q,%v,%v want %q,%v",
					round, key, got, found, readErr, expected, expectedFound)
			}
		}
		for _, group := range []int{20, 21, 22, 23, 40, 41, 42, 43} {
			got := probeKeysMidWindow(t, coll, "group", fmt.Sprintf("%d", group))
			expected := oracleGroupKeys(groups, group)
			if !slices.Equal(got, expected) {
				t.Fatalf("round %d live group=%d: got %v want %v",
					round, group, got, expected)
			}
		}

		// An idle Flush is a true no-op: no record, no barrier, no counter.
		recoveryJournalDeltaPreSyncHook = func(uint64) {
			t.Fatal("idle Flush called pre-sync hook")
		}
		recoveryJournalDeltaPostSyncHook = func(uint64) {
			t.Fatal("idle Flush called post-sync hook")
		}
		idleStats := coll.Stats()
		idleAppends, idleSyncs := fault.Appends(), fault.Syncs()
		if err := coll.Flush(); err != nil {
			t.Fatalf("round %d idle Flush: %v", round, err)
		}
		if got := coll.Stats(); got.JournalDeltaCheckpoints !=
			idleStats.JournalDeltaCheckpoints ||
			got.JournalDeltaRecords != idleStats.JournalDeltaRecords ||
			got.JournalDeltaBytes != idleStats.JournalDeltaBytes ||
			fault.Appends() != idleAppends || fault.Syncs() != idleSyncs {
			t.Fatalf("round %d idle Flush performed work", round)
		}
	}

	finalGeneration := coll.Generation()
	finalWant := cloneStringMap(want)
	finalGroups := cloneIntMap(groups)
	if err := coll.Close(); err != nil {
		t.Fatalf("Close full fold: %v", err)
	}
	if err := coll.file.Close(); err != nil {
		t.Fatal(err)
	}
	journalFile, err := os.Open(path + ".rjournal")
	if err != nil {
		t.Fatal(err)
	}
	journal, err := storeio.OpenRecoveryJournal(journalFile)
	if err != nil {
		_ = journalFile.Close()
		t.Fatal(err)
	}
	if journal.Cursor() != 0 || journal.BaseGeneration() != finalGeneration {
		t.Fatalf("Close journal cursor/base = %d/%d want 0/%d",
			journal.Cursor(), journal.BaseGeneration(), finalGeneration)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if reopened.Generation() != finalGeneration ||
		reopened.DurableGeneration() != finalGeneration {
		t.Fatalf("post-Close generation = %d/%d want %d",
			reopened.Generation(), reopened.DurableGeneration(), finalGeneration)
	}
	if got := primaryStoreContent(t, reopened); !mapsEqual(got, finalWant) {
		t.Fatalf("post-Close content differs: got %d want %d", len(got), len(finalWant))
	}
	for _, group := range []int{20, 21, 22, 23, 40, 41, 42, 43} {
		got := primaryExactTestKeys(
			t, reopened, "group",
			primaryExactTestNeedle(t, fmt.Sprintf("%d", group)),
		)
		slices.Sort(got)
		if expected := oracleGroupKeys(finalGroups, group); !slices.Equal(got, expected) {
			t.Fatalf("post-Close group=%d: got %v want %v", group, got, expected)
		}
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if baseGeneration >= finalGeneration {
		t.Fatalf("workload did not advance generation: %d -> %d",
			baseGeneration, finalGeneration)
	}
}

// TestBufferedJournalDeltaContinuesAcrossDeviceSilentFolds mirrors the mixed
// workload's 64-mutation checkpoint cadence through one complete indexed row
// overlay window. The full overlay is materialized into a staged physical root
// without a device fence; the following scheduled checkpoint drains that older
// root, restores one-fold dirty headroom, and journals its current suffix rather
// than materializing and fencing the suffix a second time.
func TestBufferedJournalDeltaContinuesAcrossDeviceSilentFolds(t *testing.T) {
	lowerExactWindow(t)
	const checkpointEvery = 64
	const mutations = journalDeltaTestPressureMutations + checkpointEvery

	options := journalDrainOptions()
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), 320, options,
	)
	rootLazyBufferedJournal(t, coll)
	path := coll.file.Name()
	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, 320)
	for at := range 320 {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}

	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)
	baseline := coll.Stats()
	physicalBase := coll.committer.DurableGeneration()
	stagedFolds := make(map[uint64]struct{}, 2)

	for mutation := 1; mutation <= mutations; mutation++ {
		group := 40 + mutation&1
		raw := journalDeltaGroupDoc(20, group)
		if created, err := coll.Put(key, raw); err != nil || created {
			t.Fatalf("Put %d = %v,%v", mutation, created, err)
		}
		want[keyString] = journalDeltaCanonical(t, raw)
		groups[keyString] = group
		if mutation%checkpointEvery != 0 {
			continue
		}

		before := coll.Stats()
		target := coll.Generation()
		publishedBeforeFlush := coll.committer.PublishedGeneration()
		if publishedBeforeFlush > physicalBase {
			stagedFolds[publishedBeforeFlush] = struct{}{}
			base := coll.primaryCheckpointBase
			if base == nil || base.root.Generation != publishedBeforeFlush ||
				publishedBeforeFlush > coll.journalDeltaGeneration.Load() {
				t.Fatalf(
					"Flush %d invalid staged fold: published=%d base=%v watermark=%d",
					mutation/checkpointEvery, publishedBeforeFlush, base != nil,
					coll.journalDeltaGeneration.Load(),
				)
			}
		}
		if err := coll.Flush(); err != nil {
			t.Fatalf("scheduled Flush %d: %v", mutation/checkpointEvery, err)
		}
		after := coll.Stats()
		scheduledDrain := mutation == mutations
		wantCheckpointDelta := uint64(1)
		wantRecordDelta := uint64(checkpointEvery)
		wantPhysical := physicalBase
		if scheduledDrain {
			if publishedBeforeFlush <= physicalBase ||
				publishedBeforeFlush >= target {
				t.Fatalf(
					"scheduled drain staged generation = %d, want in (%d, %d)",
					publishedBeforeFlush, physicalBase, target,
				)
			}
			wantPhysical = publishedBeforeFlush
		}
		if after.JournalDeltaCheckpoints !=
			before.JournalDeltaCheckpoints+wantCheckpointDelta {
			t.Fatalf("Flush %d delta checkpoints = %d, want %d",
				mutation/checkpointEvery,
				after.JournalDeltaCheckpoints,
				before.JournalDeltaCheckpoints+wantCheckpointDelta)
		}
		if after.JournalDeltaRecords !=
			before.JournalDeltaRecords+wantRecordDelta {
			t.Fatalf("Flush %d delta records = %d, want %d",
				mutation/checkpointEvery,
				after.JournalDeltaRecords,
				before.JournalDeltaRecords+wantRecordDelta)
		}
		if after.JournalDeltaFullFallbacks !=
			baseline.JournalDeltaFullFallbacks {
			t.Fatalf("Flush %d performed a full fallback: %d -> %d",
				mutation/checkpointEvery,
				baseline.JournalDeltaFullFallbacks,
				after.JournalDeltaFullFallbacks)
		}
		if after.AutomaticCheckpoints != baseline.AutomaticCheckpoints {
			t.Fatalf("Flush %d forced persistence: %d -> %d",
				mutation/checkpointEvery,
				baseline.AutomaticCheckpoints,
				after.AutomaticCheckpoints)
		}
		if after.PrimaryOverlayCheckpointFolds !=
			before.PrimaryOverlayCheckpointFolds {
			t.Fatalf("Flush %d checkpoint-folded the current suffix: %d -> %d",
				mutation/checkpointEvery,
				before.PrimaryOverlayCheckpointFolds,
				after.PrimaryOverlayCheckpointFolds)
		}
		if got := coll.committer.DurableGeneration(); got != wantPhysical {
			t.Fatalf("Flush %d physical durable = %d, want %d",
				mutation/checkpointEvery, got, wantPhysical)
		}
		if coll.DurableGeneration() != target ||
			coll.journalDeltaGeneration.Load() != target {
			t.Fatalf("Flush %d logical/watermark = %d/%d, want %d",
				mutation/checkpointEvery,
				coll.DurableGeneration(),
				coll.journalDeltaGeneration.Load(), target)
		}
		if scheduledDrain {
			if available := coll.cache.DirtyCapacityAvailable(); available < coll.options.maxTransactionBytes {
				t.Fatalf("scheduled drain dirty headroom = %d, want >= %d",
					available, coll.options.maxTransactionBytes)
			}
			if got := coll.committer.Stats().QueuedGenerations; got != 0 {
				t.Fatalf("scheduled drain queued generations = %d, want 0", got)
			}
		}

	}

	finalStats := coll.Stats()
	if got := finalStats.PrimaryOverlayFolds -
		baseline.PrimaryOverlayFolds; got != 1 {
		t.Fatalf("primary overlay folds = %d, want 1", got)
	}
	if len(stagedFolds) != 1 {
		t.Fatalf("distinct staged fold generations = %d, want 1",
			len(stagedFolds))
	}
	if got, wantCheckpoints := finalStats.JournalDeltaCheckpoints-
		baseline.JournalDeltaCheckpoints,
		uint64(mutations/checkpointEvery); got != wantCheckpoints {
		t.Fatalf("delta checkpoints = %d, want %d", got, wantCheckpoints)
	}
	if got := finalStats.PrimaryOverlayCheckpointFolds -
		baseline.PrimaryOverlayCheckpointFolds; got != 0 {
		t.Fatalf("primary overlay checkpoint folds = %d, want 0", got)
	}
	if finalStats.PrimaryOverlayReservedFoldBytes == 0 {
		t.Fatal("resource drain discarded the current overlay suffix")
	}

	finalGeneration := coll.Generation()
	crashImage := captureJournalImage(t, path)
	assertJournalDeltaImage(
		t, options, crashImage, cloneStringMap(want), cloneIntMap(groups),
		finalGeneration, "device-silent-fold/crash",
	)

	if err := coll.Close(); err != nil {
		t.Fatalf("final Close: %v", err)
	}
	closedImage := captureJournalImage(t, path)
	if err := coll.file.Close(); err != nil {
		t.Fatal(err)
	}
	assertJournalDeltaImage(
		t, options, closedImage, cloneStringMap(want), cloneIntMap(groups),
		finalGeneration, "device-silent-fold/close",
	)
}

// TestBufferedJournalDeltaScheduledPhysicalDrain bounds the resource lag behind
// journal durability. One device-silent fold reaches the configured
// queue threshold; the next explicit Flush must fence that older
// root, restore the reserve, and journal the current suffix instead of leaving a
// later mutation to force an automatic checkpoint. Descriptor pressure can
// request the same drain independently.
func TestBufferedJournalDeltaScheduledPhysicalDrain(t *testing.T) {
	lowerExactWindow(t)
	const (
		documents       = 320
		checkpointEvery = 64
		mutations       = journalDeltaTestPressureMutations + checkpointEvery
	)
	options := journalDrainOptions()
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), documents, options,
	)
	rootLazyBufferedJournal(t, coll)
	path := coll.file.Name()
	physicalBase := coll.committer.DurableGeneration()
	baseline := coll.Stats()

	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)
	var stagedBeforeDrain uint64

	for mutation := 1; mutation <= mutations; mutation++ {
		group := 40 + mutation&1
		raw := journalDeltaGroupDoc(20, group)
		if created, err := coll.Put(key, raw); err != nil || created {
			t.Fatalf("Put %d = %v,%v", mutation, created, err)
		}
		want[keyString] = journalDeltaCanonical(t, raw)
		groups[keyString] = group
		if mutation%checkpointEvery != 0 {
			continue
		}
		if mutation == mutations {
			stagedBeforeDrain = coll.committer.PublishedGeneration()
		}
		if err := coll.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", mutation/checkpointEvery, err)
		}
	}

	target := coll.Generation()
	stats := coll.Stats()
	if stagedBeforeDrain <= physicalBase || stagedBeforeDrain >= target {
		t.Fatalf("staged generation = %d, want in (%d, %d)",
			stagedBeforeDrain, physicalBase, target)
	}
	if stats.AutomaticCheckpoints != baseline.AutomaticCheckpoints {
		t.Fatalf("scheduled drain counted as automatic: %d -> %d",
			baseline.AutomaticCheckpoints, stats.AutomaticCheckpoints)
	}
	if stats.JournalDeltaFullFallbacks !=
		baseline.JournalDeltaFullFallbacks {
		t.Fatalf("scheduled drain counted as delta fallback: %d -> %d",
			baseline.JournalDeltaFullFallbacks,
			stats.JournalDeltaFullFallbacks)
	}
	if got := coll.committer.DurableGeneration(); got != stagedBeforeDrain {
		t.Fatalf("physical durable = %d, want older staged cut %d below target %d",
			got, stagedBeforeDrain, target)
	}
	if got := coll.committer.Stats().QueuedGenerations; got != 0 {
		t.Fatalf("queued generations after scheduled drain = %d, want 0", got)
	}
	if coll.DurableGeneration() != target ||
		coll.journalDeltaGeneration.Load() != target ||
		coll.journalDeltaAppendedGeneration.Load() != target {
		t.Fatalf(
			"generation visible/durable/appended = %d/%d/%d, want %d",
			coll.DurableGeneration(), coll.journalDeltaGeneration.Load(),
			coll.journalDeltaAppendedGeneration.Load(), target,
		)
	}
	if got, wantCheckpoints := stats.JournalDeltaCheckpoints-
		baseline.JournalDeltaCheckpoints,
		uint64(mutations/checkpointEvery); got != wantCheckpoints {
		t.Fatalf("journal delta checkpoints = %d, want %d",
			got, wantCheckpoints)
	}
	if got := stats.PrimaryOverlayCheckpointFolds -
		baseline.PrimaryOverlayCheckpointFolds; got != 0 {
		t.Fatalf("current suffix checkpoint folds = %d, want 0", got)
	}
	if stats.PrimaryOverlayReservedFoldBytes == 0 {
		t.Fatal("scheduled resource drain discarded the current overlay suffix")
	}
	if available := coll.cache.DirtyCapacityAvailable(); available < coll.options.maxTransactionBytes {
		t.Fatalf("dirty headroom = %d, want >= %d",
			available, coll.options.maxTransactionBytes)
	}

	crashImage := captureJournalImage(t, path)
	assertJournalDeltaImage(
		t, options, crashImage, cloneStringMap(want), cloneIntMap(groups),
		target, "scheduled-physical-drain",
	)
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	if err := coll.file.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestBufferedJournalDeltaSameKeyHeadroomRotatesAtExplicitFlush proves journal
// bytes are bounded independently of committer and dirty-frame pressure. One
// hot key fills records much faster than it fills the physical overlay queue;
// the explicit Flush preflight must rotate before the remaining journal region
// can no longer hold both its suffix and one future full overlay carry.
func TestBufferedJournalDeltaSameKeyHeadroomRotatesAtExplicitFlush(t *testing.T) {
	const (
		documents       = 320
		checkpointEvery = 64
		checkpoints     = 640
		mutations       = checkpointEvery * checkpoints
	)
	options := journalDeltaTestOptions()
	// This lane submits exactly one bounded inline replacement at a time. Keep
	// its advertised transaction shape exact so the 1,024-generation pressure
	// queue measures journal rotations rather than preallocating multi-document
	// descriptor capacity the workload cannot issue.
	options.MaxBatchDocuments = 1
	options.MaxDocumentBytes = 1 << 10
	options.QueueSlots = 1024
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	if normalized.MaxBatchDocuments != 1 || normalized.MaxDocumentBytes != 1<<10 ||
		normalized.QueueSlots != 1024 {
		t.Fatalf("point rotation bounds = docs:%d bytes:%d queue:%d",
			normalized.MaxBatchDocuments, normalized.MaxDocumentBytes, normalized.QueueSlots)
	}
	if descriptors := fileVisibilitySlots(normalized.QueueSlots) * normalized.maxTransactionPages; descriptors > storeio.MaxCommitDescriptors {
		t.Fatalf("point rotation descriptor arena = %d, maximum %d",
			descriptors, storeio.MaxCommitDescriptors)
	}
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), documents, options,
	)
	rootLazyBufferedJournal(t, coll)
	path := coll.file.Name()
	baseline := coll.Stats()
	baseRecycle := coll.journal.Header().RecycleCount
	baseGeneration := coll.Generation()

	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)
	var padBuf [400]byte
	var rng uint64 = 0x9e3779b97f4a7c15
	var rotations uint64
	var tailReclaimAdvances uint64
	for mutation := 1; mutation <= mutations; mutation++ {
		group := 40 + mutation&1
		for i := range padBuf {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			padBuf[i] = "0123456789abcdef"[rng&15]
		}
		raw := fmt.Appendf(nil,
			`{"group":%d,"padding":"%s"}`, group, padBuf[:],
		)
		if created, err := coll.Put(key, raw); err != nil || created {
			t.Fatalf("Put %d = %v,%v", mutation, created, err)
		}
		if mutation == mutations {
			want[keyString] = journalDeltaCanonical(t, raw)
			groups[keyString] = group
		}
		if mutation%checkpointEvery == 0 {
			flushNum := mutation / checkpointEvery
			preRecycle := coll.journal.Header().RecycleCount
			preDelta := coll.Stats().JournalDeltaCheckpoints
			preGen := coll.Generation()
			if err := coll.Flush(); err != nil {
				t.Fatalf("Flush %d: %v", flushNum, err)
			}
			dRecycle := coll.journal.Header().RecycleCount - preRecycle
			dDelta := coll.Stats().JournalDeltaCheckpoints - preDelta
			dGen := coll.Generation() - preGen
			switch {
			case dDelta == 1 && dRecycle == 0 && dGen == 0:
			case dDelta == 0 && dRecycle == 1+dGen:
				// One physical headroom rotation recycles the journal once for
				// the data checkpoint, plus once per inline tail-reclaim root
				// advance that advances BaseGeneration with the physical root.
				rotations++
				tailReclaimAdvances += dGen
			default:
				t.Fatalf("Flush %d unexpected accounting: dDelta=%d dRecycle=%d dGen=%d",
					flushNum, dDelta, dRecycle, dGen)
			}
		}
	}

	stats := coll.Stats()
	recycles := coll.journal.Header().RecycleCount - baseRecycle
	if rotations < 2 {
		t.Fatalf("journal headroom rotations = %d, want multiple", rotations)
	}
	if stats.AutomaticCheckpoints != baseline.AutomaticCheckpoints {
		t.Fatalf("journal headroom forced automatic checkpoints: %d -> %d",
			baseline.AutomaticCheckpoints, stats.AutomaticCheckpoints)
	}
	if stats.JournalDeltaFullFallbacks !=
		baseline.JournalDeltaFullFallbacks {
		t.Fatalf("journal headroom used full fallback: %d -> %d",
			baseline.JournalDeltaFullFallbacks,
			stats.JournalDeltaFullFallbacks)
	}
	if got, wantCheckpoints := stats.JournalDeltaCheckpoints-
		baseline.JournalDeltaCheckpoints+rotations,
		uint64(checkpoints); got != wantCheckpoints {
		t.Fatalf("delta checkpoints + rotations = %d, want %d",
			got, wantCheckpoints)
	}
	if got, wantRecycles := recycles, rotations+tailReclaimAdvances; got != wantRecycles {
		t.Fatalf("journal recycles = %d, want %d (rotations=%d tailReclaimAdvances=%d)",
			got, wantRecycles, rotations, tailReclaimAdvances)
	}
	target := coll.Generation()
	if wantGen := baseGeneration + uint64(mutations) + tailReclaimAdvances; target != wantGen {
		t.Fatalf("generation = %d, want %d", target, wantGen)
	}
	if coll.DurableGeneration() != target {
		t.Fatalf("durable generation = %d, want %d",
			coll.DurableGeneration(), target)
	}
	assertJournalDeltaImage(
		t, options, captureJournalImage(t, path),
		cloneStringMap(want), cloneIntMap(groups), target,
		"same-key-headroom-rotation",
	)
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	if err := coll.file.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBufferedJournalBroadBatchAndDeepQueueFailDescriptorBound(t *testing.T) {
	options := journalDeltaTestOptions()
	options.QueueSlots = 1024
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	descriptors := fileVisibilitySlots(normalized.QueueSlots) * normalized.maxTransactionPages
	if descriptors <= storeio.MaxCommitDescriptors {
		t.Fatalf("broad descriptor arena = %d, want above safety maximum %d",
			descriptors, storeio.MaxCommitDescriptors)
	}
	path := filepath.Join(t.TempDir(), "broad-descriptor-bound.db")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	if _, err := Create(file, options); !errors.Is(err, storeio.ErrTooManyPages) {
		t.Fatalf("broad batch/deep queue construction error = %v, want %v",
			err, storeio.ErrTooManyPages)
	}
}
