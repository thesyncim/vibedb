package durable

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"syscall"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestBufferedJournalDeltaNonAlignedPressureCarryCrashReplay uses a checkpoint
// cadence that does not divide the effective indexed-overlay mutation window.
// The first pressure fold therefore carries the suffix after the preceding
// scheduled Flush without syncing; the next scheduled Flush appends the rest
// and fences both batches once. A crash may lose that unsynced carry and recover
// the preceding scheduled cut, or retain its complete bytes and recover the
// pressure cut. The next scheduled Flush consumes the one-fold physical reserve
// by fencing the older staged cut, then journals its current suffix. Later
// checkpoints prove the watermarks remain consecutive across that resource
// drain and journal recycle.
func TestBufferedJournalDeltaNonAlignedPressureCarryCrashReplay(t *testing.T) {
	lowerExactWindow(t)
	const (
		documents             = 320
		checkpointEvery       = 100
		pressure              = journalDeltaTestPressureMutations
		durableBeforeMutation = pressure / checkpointEvery * checkpointEvery
		durableAfterMutation  = (pressure + checkpointEvery - 1) /
			checkpointEvery * checkpointEvery
		mutations = (2*pressure + checkpointEvery - 1) /
			checkpointEvery * checkpointEvery
	)
	options := journalDrainOptions()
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
	baseGeneration := coll.Generation()
	physicalBase := coll.committer.DurableGeneration()
	baseline := coll.Stats()

	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)

	type crashCut struct {
		image      journalCrashImage
		want       map[string]string
		groups     map[string]int
		generation uint64
	}
	var (
		durableBefore  crashCut
		carriedFirst   crashCut
		durableAfter   crashCut
		carryCuts      []uint64
		lastSyncs      = fault.Syncs()
		resourceRoot   uint64
		resourceDrains int
	)
	previousCarryHook := recoveryJournalDeltaCarryHook
	defer func() { recoveryJournalDeltaCarryHook = previousCarryHook }()
	recoveryJournalDeltaCarryHook = func(target uint64) {
		if got := fault.Syncs(); got != lastSyncs {
			t.Fatalf("carry target=%d issued a sync: %d -> %d",
				target, lastSyncs, got)
		}
		carryCuts = append(carryCuts, target)
		if target == baseGeneration+pressure {
			carriedFirst = crashCut{
				image:      captureJournalImage(t, path),
				want:       cloneStringMap(want),
				groups:     cloneIntMap(groups),
				generation: target,
			}
		}
	}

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

		beforeSyncs := fault.Syncs()
		target := coll.Generation()
		reason := coll.bufferedJournalDeltaPhysicalDrainReason(0)
		if reason == bufferedJournalDeltaDrainResource {
			resourceRoot = coll.committer.PublishedGeneration()
			if resourceRoot <= physicalBase || resourceRoot >= target {
				t.Fatalf("scheduled resource root = %d, want in (%d, %d)",
					resourceRoot, physicalBase, target)
			}
			resourceDrains++
		}
		if err := coll.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", mutation/checkpointEvery, err)
		}
		wantSyncs := 1
		if reason == bufferedJournalDeltaDrainResource {
			wantSyncs = 2
		}
		if got := fault.Syncs(); got != beforeSyncs+wantSyncs {
			t.Fatalf("Flush %d syncs = %d, want %d",
				mutation/checkpointEvery, got-beforeSyncs, wantSyncs)
		}
		lastSyncs = fault.Syncs()
		if coll.DurableGeneration() != target ||
			coll.journalDeltaGeneration.Load() != target ||
			coll.journalDeltaAppendedGeneration.Load() != target {
			t.Fatalf(
				"Flush %d generation visible/durable/appended = %d/%d/%d, want %d",
				mutation/checkpointEvery, coll.Generation(),
				coll.journalDeltaGeneration.Load(),
				coll.journalDeltaAppendedGeneration.Load(), target,
			)
		}
		cut := crashCut{
			image:      captureJournalImage(t, path),
			want:       cloneStringMap(want),
			groups:     cloneIntMap(groups),
			generation: target,
		}
		switch mutation {
		case durableBeforeMutation:
			durableBefore = cut
		case durableAfterMutation:
			durableAfter = cut
		}
	}

	if got, expected := carryCuts, []uint64{
		baseGeneration + pressure,
		baseGeneration + 2*pressure,
	}; !slices.Equal(got, expected) {
		t.Fatalf("carry generations = %v, want %v", got, expected)
	}
	if resourceDrains != 2 {
		t.Fatalf("resource drains = %d, want 2", resourceDrains)
	}
	stats := coll.Stats()
	if got := stats.PrimaryOverlayFolds -
		baseline.PrimaryOverlayFolds; got != 2 {
		t.Fatalf("overlay folds = %d, want 2", got)
	}
	if got := stats.JournalDeltaRecords -
		baseline.JournalDeltaRecords; got != mutations {
		t.Fatalf("journal delta records = %d, want %d", got,
			mutations)
	}
	if got := stats.JournalDeltaCheckpoints -
		baseline.JournalDeltaCheckpoints; got != mutations/checkpointEvery {
		t.Fatalf("journal delta checkpoints = %d, want %d",
			got, mutations/checkpointEvery)
	}
	if stats.AutomaticCheckpoints != baseline.AutomaticCheckpoints ||
		stats.JournalDeltaFullFallbacks != baseline.JournalDeltaFullFallbacks {
		t.Fatalf("non-aligned carry forced persistence: before=%+v after=%+v",
			baseline, stats)
	}
	if got := coll.committer.DurableGeneration(); got != resourceRoot {
		t.Fatalf("physical durable = %d, want resource root %d", got, resourceRoot)
	}
	if got := stats.PrimaryOverlayCheckpointFolds -
		baseline.PrimaryOverlayCheckpointFolds; got != 0 {
		t.Fatalf("resource drain checkpoint folds = %d, want 0", got)
	}
	if available := coll.cache.DirtyCapacityAvailable(); available < coll.options.maxTransactionBytes {
		t.Fatalf("resource drain dirty headroom = %d, want >= %d",
			available, coll.options.maxTransactionBytes)
	}

	// Losing the unsynced append is legal buffered-visible behavior.
	assertJournalDeltaImage(
		t, options, durableBefore.image, durableBefore.want, durableBefore.groups,
		durableBefore.generation, "non-aligned/lost-carry",
	)
	// If the complete unsynced append reached storage, its framed batch is a
	// valid recoverable prefix even though no explicit durability was promised.
	assertJournalDeltaImage(
		t, options, carriedFirst.image, carriedFirst.want, carriedFirst.groups,
		carriedFirst.generation, "non-aligned/retained-carry",
	)
	// The following explicit Flush must make both the carried batch and its
	// remaining suffix durable through the exact target generation and index.
	assertJournalDeltaImage(
		t, options, durableAfter.image, durableAfter.want, durableAfter.groups,
		durableAfter.generation, "non-aligned/post-flush",
	)

	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	if err := coll.file.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestBufferedJournalDeltaTornUnsyncedCarryTruncates programs a simulated crash
// at the non-aligned pressure append. FaultJournal writes only the framing
// prefix and returns as if the process stopped at that instruction, so the live
// return value is intentionally irrelevant. Recovery must stop at the preceding
// explicitly flushed batch rather than exposing any fragment of the carry.
func TestBufferedJournalDeltaTornUnsyncedCarryTruncates(t *testing.T) {
	lowerExactWindow(t)
	const (
		documents       = 320
		checkpointEvery = 100
	)
	options := journalPressureOptions()
	getFault, restoreFault := installJournalFaultSeam(t)
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), documents, options,
	)
	rootLazyBufferedJournal(t, coll)
	fault := getFault()
	if fault == nil {
		restoreFault()
		t.Fatal("journal fault seam was not installed")
	}
	path := coll.file.Name()
	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)

	for mutation := 1; mutation <= journalDeltaTestPressureMutations; mutation++ {
		group := 40 + mutation&1
		raw := journalDeltaGroupDoc(20, group)
		if created, err := coll.Put(key, raw); err != nil || created {
			restoreFault()
			t.Fatalf("Put %d = %v,%v", mutation, created, err)
		}
		want[keyString] = journalDeltaCanonical(t, raw)
		groups[keyString] = group
		if mutation == checkpointEvery {
			if err := coll.Flush(); err != nil {
				restoreFault()
				t.Fatalf("baseline Flush: %v", err)
			}
		}
	}
	baselineGeneration := coll.journalDeltaGeneration.Load()
	baselineAppended := coll.journalDeltaAppendedGeneration.Load()
	if baselineGeneration != baselineAppended {
		restoreFault()
		t.Fatalf("baseline durable/appended = %d/%d",
			baselineGeneration, baselineAppended)
	}
	baselineWant := cloneStringMap(want)
	baselineGroups := cloneIntMap(groups)
	// The oracle above includes mutations after checkpointEvery through the
	// pressure boundary, which were not explicitly flushed. Reconstruct the
	// exact last-scheduled-Flush value for the recovery cut.
	baselineRaw := journalDeltaGroupDoc(20, 40+checkpointEvery&1)
	baselineWant[keyString] = journalDeltaCanonical(t, baselineRaw)
	baselineGroups[keyString] = 40 + checkpointEvery&1

	beforeSyncs := fault.Syncs()
	fault.Program(storeio.JournalFaultPlan{
		Phase:       storeio.JournalFaultTornAppend,
		AppendIndex: fault.Appends(),
	})
	_, _ = coll.Put(key, journalDeltaGroupDoc(20, 42))
	if !fault.Faulted() {
		restoreFault()
		t.Fatal("torn carry seam did not fire")
	}
	if got := fault.Syncs(); got != beforeSyncs {
		restoreFault()
		t.Fatalf("torn carry issued %d sync(s)", got-beforeSyncs)
	}
	image := captureJournalImage(t, path)
	_ = coll.Close()
	_ = coll.file.Close()
	restoreFault()

	assertJournalDeltaImage(
		t, options, image, baselineWant, baselineGroups,
		baselineGeneration, "non-aligned/torn-carry",
	)
}

// TestBufferedJournalDeltaRetainsCarryAcrossOlderStagedFlush exercises the
// recovery branch materializePrimaryParentsLocked uses when committer staging
// is exhausted. One effective pressure window is journal-durable and then
// staged device-silently; 17 more generations are carried unsynced before that
// older staged root is flushed. That physical
// flush must not recycle the newer journal or regress either watermark.
// Recovery without the carry still reaches the explicitly durable cut; after
// the current overlay is materialized, Flush fences the carry without appending
// it twice and recovery reaches the exact indexed target.
func TestBufferedJournalDeltaRetainsCarryAcrossOlderStagedFlush(t *testing.T) {
	lowerExactWindow(t)
	const (
		documents = 320
		mutations = journalDeltaTestPressureMutations + 17
	)
	options := journalPressureOptions()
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
	journalBase := coll.journal.BaseGeneration()
	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)
	var (
		durableWantCut    map[string]string
		durableGroupsCut  map[string]int
		durableJournalCut []byte
	)

	for mutation := 1; mutation <= mutations; mutation++ {
		group := 40 + mutation&1
		raw := journalDeltaGroupDoc(20, group)
		if created, err := coll.Put(key, raw); err != nil || created {
			t.Fatalf("Put %d = %v,%v", mutation, created, err)
		}
		want[keyString] = journalDeltaCanonical(t, raw)
		groups[keyString] = group
		if mutation <= journalDeltaTestPressureMutations &&
			mutation%64 == 0 {
			if err := coll.Flush(); err != nil {
				t.Fatalf("aligned Flush %d: %v", mutation/64, err)
			}
			if mutation == journalDeltaTestPressureMutations {
				durableWantCut = cloneStringMap(want)
				durableGroupsCut = cloneIntMap(groups)
				var readErr error
				durableJournalCut, readErr =
					os.ReadFile(path + ".rjournal")
				if readErr != nil {
					t.Fatal(readErr)
				}
			}
		}
	}
	stagedGeneration := coll.committer.PublishedGeneration()
	journalDurable := coll.journalDeltaGeneration.Load()
	target := coll.Generation()
	if stagedGeneration != journalDurable || journalDurable+17 != target {
		t.Fatalf("staged/journal/current generation = %d/%d/%d, want deltas 0/17",
			stagedGeneration, journalDurable, target)
	}
	if durableWantCut == nil || durableGroupsCut == nil ||
		durableJournalCut == nil {
		t.Fatal("explicitly durable crash cut was not captured")
	}

	beforeAppends, beforeSyncs := fault.Appends(), fault.Syncs()
	coll.writer.Lock()
	handled, err := coll.carryBufferedJournalDeltaBeforeFoldLocked()
	if err != nil || !handled {
		coll.writer.Unlock()
		t.Fatalf("carry = %v,%v", handled, err)
	}
	if got := coll.journalDeltaAppendedGeneration.Load(); got != target {
		coll.writer.Unlock()
		t.Fatalf("carried generation = %d, want %d", got, target)
	}
	if err := coll.flushBufferedPublishedLocked(); err != nil {
		coll.writer.Unlock()
		t.Fatalf("older staged Flush: %v", err)
	}
	if got := coll.committer.DurableGeneration(); got != stagedGeneration {
		coll.writer.Unlock()
		t.Fatalf("physical durable = %d, want %d", got, stagedGeneration)
	}
	if got := coll.journalDeltaGeneration.Load(); got != journalDurable {
		coll.writer.Unlock()
		t.Fatalf("older physical Flush regressed durable watermark to %d, want %d",
			got, journalDurable)
	}
	if got := coll.journalDeltaAppendedGeneration.Load(); got != target {
		coll.writer.Unlock()
		t.Fatalf("older physical Flush discarded appended watermark %d, want %d",
			got, target)
	}
	if got := coll.journal.BaseGeneration(); got != journalBase {
		coll.writer.Unlock()
		t.Fatalf("older physical Flush recycled journal base %d, want %d",
			got, journalBase)
	}
	lostCarryImage := journalDeltaImageBeforeSync(
		t, path, durableJournalCut,
	)
	if err := coll.materializePrimaryParentsLocked(primaryMaterializationCheckpoint); err != nil {
		coll.writer.Unlock()
		t.Fatalf("materialize carried cut: %v", err)
	}
	coll.writer.Unlock()

	if got := fault.Appends(); got != beforeAppends+1 {
		t.Fatalf("carry appends = %d, want 1", got-beforeAppends)
	}
	if got := fault.Syncs(); got != beforeSyncs {
		t.Fatalf("carry/staged Flush journal syncs = %d, want 0",
			got-beforeSyncs)
	}
	if got := coll.DurableGeneration(); got < journalDurable {
		t.Fatalf("public durable regressed to %d from %d",
			got, journalDurable)
	}
	assertJournalDeltaImage(
		t, options, lostCarryImage, durableWantCut, durableGroupsCut,
		journalDurable, "staged-exhaustion/lost-carry",
	)

	if err := coll.Flush(); err != nil {
		t.Fatalf("explicit Flush: %v", err)
	}
	if got := fault.Appends(); got != beforeAppends+1 {
		t.Fatalf("explicit Flush duplicated carry: appends=%d, want 1",
			got-beforeAppends)
	}
	if got := fault.Syncs(); got != beforeSyncs+1 {
		t.Fatalf("explicit Flush syncs = %d, want 1", got-beforeSyncs)
	}
	if coll.DurableGeneration() != target ||
		coll.journalDeltaGeneration.Load() != target ||
		coll.journalDeltaAppendedGeneration.Load() != target {
		t.Fatalf("post-Flush visible/durable/appended = %d/%d/%d, want %d",
			coll.Generation(), coll.journalDeltaGeneration.Load(),
			coll.journalDeltaAppendedGeneration.Load(), target)
	}

	image := captureJournalImage(t, path)
	assertJournalDeltaImage(
		t, options, image, cloneStringMap(want), cloneIntMap(groups),
		target, "staged-exhaustion/post-flush",
	)
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	if err := coll.file.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestBufferedJournalDeltaSnapshotKeepsPhysicalBase protects the distinction
// between the journal's logical durable watermark and the last rooted physical
// checkpoint. Snapshot materializes the first delta at the same generation;
// the following physical fold must build on that materialized root, not on the
// older root that preceded the journal-only Flush.
func TestBufferedJournalDeltaSnapshotKeepsPhysicalBase(t *testing.T) {
	options := journalDeltaTestOptions()
	coll := buildTemplateHeavyOverlayTable(t, t.TempDir(), 128, options)
	rootLazyBufferedJournal(t, coll)
	want := primaryStoreContent(t, coll)

	keyA := templateHeavyOverlayKey(20)
	rawA := journalDeltaGroupDoc(20, 40)
	if created, err := coll.Put([]byte(keyA), rawA); err != nil || created {
		t.Fatalf("first Put = %v,%v", created, err)
	}
	want[keyA] = journalDeltaCanonical(t, rawA)
	if err := coll.Flush(); err != nil {
		t.Fatalf("delta Flush: %v", err)
	}
	firstGeneration := coll.Generation()
	if coll.DurableGeneration() != firstGeneration ||
		coll.committer.DurableGeneration() >= firstGeneration {
		t.Fatalf("logical/physical durable = %d/%d, want %d/<%d",
			coll.DurableGeneration(), coll.committer.DurableGeneration(),
			firstGeneration, firstGeneration)
	}

	snapshot, err := coll.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatalf("snapshot Close: %v", err)
	}
	if coll.committer.PublishedGeneration() != firstGeneration {
		t.Fatalf("materialized generation = %d, want %d",
			coll.committer.PublishedGeneration(), firstGeneration)
	}

	keyB := templateHeavyOverlayKey(21)
	rawB := journalDeltaGroupDoc(21, 41)
	if created, err := coll.Put([]byte(keyB), rawB); err != nil || created {
		t.Fatalf("second Put = %v,%v", created, err)
	}
	want[keyB] = journalDeltaCanonical(t, rawB)
	if err := coll.flushPhysicalForTest(); err != nil {
		t.Fatalf("physical Flush: %v", err)
	}
	if got := primaryStoreContent(t, coll); !mapsEqual(got, want) {
		t.Fatalf("same-generation materialization lost data: got %d rows want %d",
			len(got), len(want))
	}
	for group, expected := range map[int][]string{
		40: {keyA},
		41: {keyB},
	} {
		got := primaryExactTestKeys(
			t, coll, "group",
			primaryExactTestNeedle(t, fmt.Sprintf("%d", group)),
		)
		slices.Sort(got)
		if !slices.Equal(got, expected) {
			t.Fatalf("group=%d: got %v want %v", group, got, expected)
		}
	}
}

// TestBufferedJournalDeltaCarryAppendFailureIsSticky fails the unsynced carry
// attempted at overlay pressure. Even this injected ENOSPC may follow a raw
// checksummed body write on a real device, so its outcome is unknown and it
// poisons every later mutation/checkpoint/Close. The deterministic fault writes
// no bytes, leaving this particular crash image at the original generation.
func TestBufferedJournalDeltaCarryAppendFailureIsSticky(t *testing.T) {
	lowerExactWindow(t)
	const documents = 320
	options := journalPressureOptions()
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
	baseGeneration := coll.Generation()
	baseWant := primaryStoreContent(t, coll)
	baseGroups := make(map[string]int, documents)
	for at := range documents {
		baseGroups[templateHeavyOverlayKey(at)] = at % 37
	}
	key := []byte(templateHeavyOverlayKey(20))
	for mutation := 1; mutation <= journalDeltaTestPressureMutations; mutation++ {
		if _, err := coll.Put(
			key, journalDeltaGroupDoc(20, 40+mutation&1),
		); err != nil {
			t.Fatalf("Put %d: %v", mutation, err)
		}
	}

	beforeAppends, beforeSyncs := fault.Appends(), fault.Syncs()
	beforeStats := coll.Stats()
	fault.Program(storeio.JournalFaultPlan{
		Phase:       storeio.JournalFaultENOSPCAppend,
		AppendIndex: beforeAppends,
	})
	_, carryErr := coll.Put(key, journalDeltaGroupDoc(20, 42))
	if carryErr == nil || !fault.Faulted() {
		t.Fatalf("faulted carry Put = %v, fired=%v",
			carryErr, fault.Faulted())
	}
	if !errors.Is(carryErr, ErrCommitOutcomeUnknown) ||
		!errors.Is(carryErr, syscall.ENOSPC) {
		t.Fatalf("delta append failure = %v, want unknown+ENOSPC", carryErr)
	}
	if got := fault.Appends(); got != beforeAppends+1 {
		t.Fatalf("carry append attempts = %d, want 1", got-beforeAppends)
	}
	if got := fault.Syncs(); got != beforeSyncs {
		t.Fatalf("failed carry issued %d sync(s)", got-beforeSyncs)
	}
	if got := coll.journalDeltaGeneration.Load(); got != baseGeneration {
		t.Fatalf("failed carry advanced durable watermark to %d, want %d",
			got, baseGeneration)
	}
	if got := coll.journalDeltaAppendedGeneration.Load(); got != baseGeneration {
		t.Fatalf("failed carry advanced appended watermark to %d, want %d",
			got, baseGeneration)
	}
	if got := coll.Stats(); got.PrimaryOverlayFolds !=
		beforeStats.PrimaryOverlayFolds ||
		got.AutomaticCheckpoints != beforeStats.AutomaticCheckpoints {
		t.Fatalf("failed carry folded/checkpointed overlay: before=%+v after=%+v",
			beforeStats, got)
	}
	if persistence := coll.PersistenceError(); !errors.Is(persistence, ErrCommitOutcomeUnknown) ||
		!errors.Is(persistence, syscall.ENOSPC) || !errors.Is(carryErr, persistence) {
		t.Fatalf("PersistenceError=%v, carry=%v", persistence, carryErr)
	}
	image := captureJournalImage(t, path)
	if _, err := coll.Put(key, journalDeltaGroupDoc(20, 43)); !errors.Is(err, carryErr) {
		t.Fatalf("Put after poison = %v, want %v", err, carryErr)
	}
	if err := coll.Flush(); !errors.Is(err, carryErr) {
		t.Fatalf("Flush after poison = %v, want %v", err, carryErr)
	}
	if err := coll.Close(); !errors.Is(err, carryErr) {
		t.Fatalf("Close after poison = %v, want %v", err, carryErr)
	}
	assertJournalDeltaImage(
		t, options, image, baseWant, baseGroups, baseGeneration,
		"carry-append-failure",
	)
}

// TestBufferedJournalDeltaBarrierFailureOutcomeUnknownMayReplay covers the
// ordinary buffered-visible Flush lane's true append-then-sync boundary. A
// complete delta record is present when its fence returns EIO, so the failed
// Flush cannot say whether that logical generation will replay after reopen.
func TestBufferedJournalDeltaBarrierFailureOutcomeUnknownMayReplay(t *testing.T) {
	options := journalDeltaTestOptions()
	getFault, restoreFault := installJournalFaultSeam(t)
	defer restoreFault()
	coll := buildTemplateHeavyOverlayTable(t, t.TempDir(), 320, options)
	rootLazyBufferedJournal(t, coll)
	fault := getFault()
	if fault == nil {
		t.Fatal("journal fault seam was not installed")
	}
	path := coll.file.Name()
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)
	raw := journalDeltaGroupDoc(20, 71)
	if created, err := coll.Put(key, raw); err != nil || created {
		t.Fatalf("Put = %v,%v, want replacement", created, err)
	}
	target := coll.Generation()
	beforeAppends, beforeSyncs := fault.Appends(), fault.Syncs()
	fault.Program(storeio.JournalFaultPlan{
		Phase:     storeio.JournalFaultSyncError,
		SyncIndex: beforeSyncs,
	})

	flushErr := coll.Flush()
	requireUnknownJournalOutcome(t, flushErr)
	if !fault.Faulted() {
		t.Fatal("programmed delta journal sync fault never fired")
	}
	if got := fault.Appends(); got != beforeAppends+1 {
		t.Fatalf("delta appends = %d, want %d", got, beforeAppends+1)
	}
	if got := fault.Syncs(); got != beforeSyncs+1 {
		t.Fatalf("delta syncs = %d, want %d", got, beforeSyncs+1)
	}
	if got := coll.journalDeltaGeneration.Load(); got >= target {
		t.Fatalf("failed delta barrier advanced durable watermark to %d, target %d",
			got, target)
	}
	requireUnknownJournalOutcome(t, coll.PersistenceError())

	image := captureJournalImage(t, path)
	_ = coll.Close()
	recovered := reopenJournalImage(t, options, image)
	requireJournalKey(t, recovered, keyString, journalDeltaCanonical(t, raw))
	got := primaryExactTestKeys(
		t, recovered, "group", primaryExactTestNeedle(t, "71"),
	)
	if !slices.Equal(got, []string{keyString}) {
		t.Fatalf("replayed exact index group=71: got %v want [%s]", got, keyString)
	}
}

// TestBufferedJournalDeltaResourceDrainSuffixSyncFailureMayReplay crosses both
// barriers in the resource-only drain. The older staged root and its recycle
// fence succeed, then the current suffix is appended and its Sync fails. The
// physical root and durable watermark therefore stop at the older cut, while
// the appended target has an unknown crash outcome and poisons the table.
func TestBufferedJournalDeltaResourceDrainSuffixSyncFailureMayReplay(t *testing.T) {
	lowerExactWindow(t)
	options := journalDrainOptions()
	getFault, restoreFault := installJournalFaultSeam(t)
	defer restoreFault()
	coll := buildTemplateHeavyOverlayTable(t, t.TempDir(), 320, options)
	rootLazyBufferedJournal(t, coll)
	fault := getFault()
	if fault == nil {
		t.Fatal("journal fault seam was not installed")
	}
	path := coll.file.Name()
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)
	var finalRaw []byte
	for mutation := 1; mutation <= journalDeltaTestPressureMutations+1; mutation++ {
		finalRaw = journalDeltaGroupDoc(20, 40+mutation&1)
		if created, err := coll.Put(key, finalRaw); err != nil || created {
			t.Fatalf("Put %d = %v,%v", mutation, created, err)
		}
	}
	target := coll.Generation()
	stagedGeneration := coll.committer.PublishedGeneration()
	if stagedGeneration != target-1 ||
		coll.bufferedJournalDeltaPhysicalDrainReason(0) !=
			bufferedJournalDeltaDrainResource {
		t.Fatalf("staged/target/reason = %d/%d/%d, want target-1/target/resource",
			stagedGeneration, target,
			coll.bufferedJournalDeltaPhysicalDrainReason(0))
	}

	beforeAppends, beforeSyncs := fault.Appends(), fault.Syncs()
	fault.Program(storeio.JournalFaultPlan{
		Phase:     storeio.JournalFaultSyncError,
		SyncIndex: beforeSyncs + 1,
	})
	flushErr := coll.Flush()
	requireUnknownJournalOutcome(t, flushErr)
	if !fault.Faulted() {
		t.Fatal("programmed suffix sync fault never fired")
	}
	if got := fault.Appends(); got != beforeAppends+1 {
		t.Fatalf("suffix appends = %d, want 1", got-beforeAppends)
	}
	if got := fault.Syncs(); got != beforeSyncs+2 {
		t.Fatalf("resource/suffix syncs = %d, want 2", got-beforeSyncs)
	}
	if got := coll.committer.DurableGeneration(); got != stagedGeneration {
		t.Fatalf("physical durable = %d, want staged %d", got, stagedGeneration)
	}
	if got := coll.journalDeltaGeneration.Load(); got != stagedGeneration {
		t.Fatalf("journal durable = %d, want staged %d", got, stagedGeneration)
	}
	if got := coll.journalDeltaAppendedGeneration.Load(); got != target {
		t.Fatalf("journal appended = %d, want target %d", got, target)
	}
	requireUnknownJournalOutcome(t, coll.PersistenceError())

	image := captureJournalImage(t, path)
	if err := coll.Close(); !errors.Is(err, flushErr) {
		t.Fatalf("Close after poison = %v, want %v", err, flushErr)
	}
	recovered := reopenJournalImage(t, options, image)
	if got := recovered.Generation(); got != target {
		t.Fatalf("replayed generation = %d, want %d", got, target)
	}
	requireJournalKey(t, recovered, keyString, journalDeltaCanonical(t, finalRaw))
	group := 40 + (journalDeltaTestPressureMutations+1)&1
	got := primaryExactTestKeys(
		t, recovered, "group", primaryExactTestNeedle(t, fmt.Sprintf("%d", group)),
	)
	if !slices.Equal(got, []string{keyString}) {
		t.Fatalf("replayed exact index group=%d: got %v want [%s]",
			group, got, keyString)
	}
}

// TestBufferedJournalDeltaSyncFailureIsSticky proves the logical durable
// watermark advances only after the journal barrier. Pressure first carries a
// complete effective indexed-overlay window without syncing. The following
// Flush takes the scheduled resource-drain path, whose first journal barrier
// fails while recycling the now-durable older staged root and before the
// one-record suffix is admitted. Neither watermark reaches the target, and
// every later write/checkpoint/Close returns the same poison.
func TestBufferedJournalDeltaSyncFailureIsSticky(t *testing.T) {
	lowerExactWindow(t)
	options := journalDrainOptions()
	getFault, restoreFault := installJournalFaultSeam(t)
	defer restoreFault()
	coll := buildTemplateHeavyOverlayTable(t, t.TempDir(), 320, options)
	rootLazyBufferedJournal(t, coll)
	fault := getFault()
	if fault == nil {
		t.Fatal("journal fault seam was not installed")
	}
	key := []byte(templateHeavyOverlayKey(20))
	for mutation := 1; mutation <= journalDeltaTestPressureMutations+1; mutation++ {
		if _, err := coll.Put(
			key, journalDeltaGroupDoc(20, 40+mutation&1),
		); err != nil {
			t.Fatalf("Put %d: %v", mutation, err)
		}
	}
	before := coll.journalDeltaGeneration.Load()
	target := coll.Generation()
	stagedGeneration := coll.committer.PublishedGeneration()
	if stagedGeneration != target-1 {
		t.Fatalf("staged generation = %d, want %d", stagedGeneration, target-1)
	}
	if got := coll.journalDeltaAppendedGeneration.Load(); got != target-1 {
		t.Fatalf("pressure appended generation = %d, want %d", got, target-1)
	}
	beforeAppends, beforeSyncs := fault.Appends(), fault.Syncs()
	fault.Program(storeio.JournalFaultPlan{
		Phase:     storeio.JournalFaultSyncError,
		SyncIndex: beforeSyncs,
	})
	postCalled := false
	previousPostSyncHook := recoveryJournalDeltaPostSyncHook
	recoveryJournalDeltaPostSyncHook = func(uint64) { postCalled = true }
	defer func() {
		recoveryJournalDeltaPostSyncHook = previousPostSyncHook
	}()
	flushErr := coll.Flush()
	if flushErr == nil || !fault.Faulted() {
		t.Fatalf("faulted delta Flush = %v, fired=%v", flushErr, fault.Faulted())
	}
	// The resource drain has made the older staged cut durable in the primary
	// root; the fault is its following journal recycle barrier, not an
	// append-then-sync acknowledgement. Its data outcome is therefore definite,
	// while the current suffix remains unappended and unacknowledged.
	if errors.Is(flushErr, ErrCommitOutcomeUnknown) {
		t.Fatalf("post-root recycle failure misclassified as unknown: %v", flushErr)
	}
	if got := fault.Appends(); got != beforeAppends {
		t.Fatalf("suffix appends = %d, want 0", got-beforeAppends)
	}
	if got := fault.Syncs(); got != beforeSyncs+1 {
		t.Fatalf("failed barriers = %d, want 1", got-beforeSyncs)
	}
	if postCalled {
		t.Fatal("post-sync hook ran after a failed journal barrier")
	}
	if got := coll.journalDeltaGeneration.Load(); got != before {
		t.Fatalf("failed barrier advanced delta generation %d -> %d", before, got)
	}
	if got := coll.journalDeltaAppendedGeneration.Load(); got != target-1 {
		t.Fatalf("failed barrier appended generation = %d, want %d", got, target-1)
	}
	if got := coll.committer.DurableGeneration(); got != stagedGeneration {
		t.Fatalf("failed barrier physical durable = %d, want staged %d",
			got, stagedGeneration)
	}
	if persistence := coll.PersistenceError(); !errors.Is(flushErr, persistence) {
		t.Fatalf("PersistenceError=%v, Flush=%v", persistence, flushErr)
	} else if errors.Is(persistence, ErrCommitOutcomeUnknown) {
		t.Fatalf("sticky recycle poison misclassified as unknown: %v", persistence)
	}
	if _, err := coll.Put(key, journalDeltaGroupDoc(20, 41)); !errors.Is(err, flushErr) {
		t.Fatalf("Put after poison = %v, want %v", err, flushErr)
	}
	if err := coll.Flush(); !errors.Is(err, flushErr) {
		t.Fatalf("second Flush = %v, want %v", err, flushErr)
	}
	if err := coll.Close(); !errors.Is(err, flushErr) {
		t.Fatalf("Close after poison = %v, want %v", err, flushErr)
	}
}

// TestBufferedJournalDeltaCloseFoldsUnsyncedCarry closes immediately after
// pressure carried one complete overlay and left the newest mutation in the
// replacement overlay. Close must physically publish the entire visible cut,
// recycle the unsynced journal, and reopen with exact rows and postings.
func TestBufferedJournalDeltaCloseFoldsUnsyncedCarry(t *testing.T) {
	lowerExactWindow(t)
	const documents = 320
	options := journalPressureOptions()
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
	baseGeneration := coll.Generation()
	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}
	keyString := templateHeavyOverlayKey(20)
	key := []byte(keyString)
	beforeSyncs := fault.Syncs()
	for mutation := 1; mutation <= journalDeltaTestPressureMutations+1; mutation++ {
		group := 40 + mutation&1
		raw := journalDeltaGroupDoc(20, group)
		if _, err := coll.Put(key, raw); err != nil {
			t.Fatalf("Put %d: %v", mutation, err)
		}
		want[keyString] = journalDeltaCanonical(t, raw)
		groups[keyString] = group
	}
	target := coll.Generation()
	if target != baseGeneration+journalDeltaTestPressureMutations+1 {
		t.Fatalf("target generation = %d, want %d",
			target, baseGeneration+journalDeltaTestPressureMutations+1)
	}
	if got := coll.journalDeltaAppendedGeneration.Load(); got != target-1 {
		t.Fatalf("pressure appended generation = %d, want %d", got, target-1)
	}
	if got := coll.journalDeltaGeneration.Load(); got != baseGeneration {
		t.Fatalf("pressure durable generation = %d, want %d",
			got, baseGeneration)
	}
	if got := fault.Syncs(); got != beforeSyncs {
		t.Fatalf("pressure issued %d journal sync(s)", got-beforeSyncs)
	}

	if err := coll.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	image := captureJournalImage(t, path)
	journalFile, err := os.Open(path + ".rjournal")
	if err != nil {
		t.Fatal(err)
	}
	journal, err := storeio.OpenRecoveryJournal(journalFile)
	if err != nil {
		_ = journalFile.Close()
		t.Fatal(err)
	}
	if journal.Cursor() != 0 || journal.BaseGeneration() != target {
		t.Fatalf("Close journal cursor/base = %d/%d, want 0/%d",
			journal.Cursor(), journal.BaseGeneration(), target)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	assertJournalDeltaImage(
		t, options, image, want, groups, target, "close-unsynced-carry",
	)
}
