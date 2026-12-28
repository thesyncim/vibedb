package durable

import (
	"bytes"
	"errors"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func primaryNativeFoldTestReplacement(t *testing.T, src []byte) []byte {
	t.Helper()
	value := append([]byte(nil), src...)
	at := bytes.Index(value, []byte(`"group":`))
	if at < 0 {
		t.Fatal("row has no group scalar")
	}
	at += len(`"group":`)
	if value[at] == '9' {
		value[at] = '8'
	} else {
		value[at]++
	}
	if len(value) != len(src) || bytes.Equal(value, src) {
		t.Fatal("replacement is not a fixed-size change")
	}
	return value
}

// primaryNativeFoldVisibleState adapts the physical root pointer to the
// reader-visible logical cut. These tests intentionally call fold internals
// directly; ordinary production entry points perform this adaptation before
// invoking the planner when a packed overlay suffix is pending.
func primaryNativeFoldVisibleState(
	t *testing.T, collection *Table,
) *fileStoreState {
	t.Helper()
	view, err := collection.visibleLogicalView()
	if err != nil || view.state == nil {
		t.Fatalf("visible logical state: state=%v err=%v", view.state, err)
	}
	state := *view.state
	state.root.Generation = view.generation
	state.root.DocumentCount = view.documentCount
	return &state
}

func primaryNativeFoldDistinctRows(
	t *testing.T,
	collection *Table,
	keys []string,
	want int,
) []int {
	t.Helper()
	state := primaryNativeFoldVisibleState(t, collection)
	seen := make(map[storeio.BucketID]struct{}, want)
	selected := make([]int, 0, want)
	for index := range keys {
		route, err := collection.currentPrimaryResidentRoute(
			state, []byte(keys[index]),
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := seen[route.Bucket]; ok {
			continue
		}
		seen[route.Bucket] = struct{}{}
		selected = append(selected, index)
		if len(selected) == want {
			return selected
		}
	}
	t.Fatalf("fixture provided %d distinct leaves, want %d", len(selected), want)
	return nil
}

func TestPrimaryMutationScratchAccountsCompactColumnPlanner(t *testing.T) {
	built, keys, values := buildRedundantPrimaryCorpus(t, 2_000)
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		Durability: DurabilityBufferedVisible,
	}
	file := createPrimaryPointFile(
		t, built, options, "compact-column-scratch-accounting.vibe",
	)
	defer file.Close()
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	before := collection.Stats()
	value := primaryNativeFoldTestReplacement(t, values[0])
	created, err := collection.Put([]byte(keys[0]), value)
	if err != nil || created {
		t.Fatalf("Put = created %v, err %v", created, err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	after := collection.Stats()
	if after.PrimaryCompactColumnPatches <= before.PrimaryCompactColumnPatches {
		t.Fatalf(
			"compact patches = %d, started at %d",
			after.PrimaryCompactColumnPatches, before.PrimaryCompactColumnPatches,
		)
	}
	if after.PrimaryMutationScratchBytes <= before.PrimaryMutationScratchBytes {
		t.Fatalf(
			"mutation scratch = %d, started at %d; compact planner growth was not charged",
			after.PrimaryMutationScratchBytes, before.PrimaryMutationScratchBytes,
		)
	}
}

// TestRecoveryJournalPrimaryNativeFoldMatchesSerial proves that retaining the
// bounded foreground codec pool is independent of concurrent publication. The
// explicit recovery-journal lane stays serialized, appends and syncs before it
// acknowledges, and then produces the same physical checkpoint as the complete
// serial planner.
func TestRecoveryJournalPrimaryNativeFoldMatchesSerial(t *testing.T) {
	built, keys, values := buildRedundantPrimaryCorpus(t, 2_000)
	options := Options{
		Backend:            BackendPortable,
		ResidentBytes:      32 << 20,
		Durability:         DurabilityBufferedVisible,
		CheckpointStrength: CheckpointFilesystem,
		RecoveryJournal:    true,
	}
	nativeFile := createPrimaryPointFile(
		t, built, options, "journal-native-fold.vibe",
	)
	serialFile := clonePrimaryCrashFile(
		t, nativeFile, "journal-serial-fold.vibe",
	)
	defer serialFile.Close()
	native, err := Open(nativeFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()
	serial, err := Open(serialFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer serial.Close()
	if native.primaryConcurrentContexts != nil ||
		len(native.primaryNativeFoldContexts) != 1 ||
		!native.primaryNativeFoldEligible() {
		t.Fatalf(
			"journal fold lanes concurrent=%v contexts=%d eligible=%v",
			native.primaryConcurrentContexts != nil,
			len(native.primaryNativeFoldContexts),
			native.primaryNativeFoldEligible(),
		)
	}
	if len(serial.primaryNativeFoldContexts) == 0 {
		t.Fatal("serial oracle did not retain a fold context")
	}
	coordinator := &native.primaryNativeFoldContexts[0]
	if len(coordinator.page) == 0 || len(native.primaryLeafScratch) == 0 ||
		&coordinator.page[0] != &native.primaryLeafScratch[0] ||
		coordinator.builder != native.primaryUnifiedBuilder ||
		coordinator.jobs != nil || coordinator.done != nil {
		t.Fatal("journal coordinator did not borrow writer fold scratch")
	}
	nativeInitialScratch := native.Stats().PrimaryMutationScratchBytes
	serial.primaryNativeFoldContexts = nil
	serialInitialScratch := serial.Stats().PrimaryMutationScratchBytes
	if got := nativeInitialScratch - serialInitialScratch; got != uint64(unsafe.Sizeof(primaryNativeFoldContext{})) {
		t.Fatalf(
			"journal coordinator retained scratch = %d, want context-only %d",
			got, unsafe.Sizeof(primaryNativeFoldContext{}),
		)
	}

	value := primaryNativeFoldTestReplacement(t, values[0])
	for _, collection := range []*Table{native, serial} {
		created, putErr := collection.Put([]byte(keys[0]), value)
		if putErr != nil || created {
			t.Fatalf("Put = created %v, err %v", created, putErr)
		}
	}
	nativeBefore, serialBefore := native.Stats(), serial.Stats()
	if err := native.Flush(); err != nil {
		t.Fatalf("native Flush: %v", err)
	}
	if err := serial.Flush(); err != nil {
		t.Fatalf("serial Flush: %v", err)
	}
	nativeAfter, serialAfter := native.Stats(), serial.Stats()
	if got := nativeAfter.PrimaryCompactColumnPatchAttempts -
		nativeBefore.PrimaryCompactColumnPatchAttempts; got != 1 {
		t.Fatalf("native compact patch attempts = %d, want 1", got)
	}
	if got := nativeAfter.PrimaryCompactColumnPatches -
		nativeBefore.PrimaryCompactColumnPatches; got != 1 {
		t.Fatalf("native compact patches = %d, want 1", got)
	}
	// foldPrimaryColumns runs TryPatchCompactLeafInPlace on the serial fold
	// path when native fold contexts are absent (1 attempt), falling back to
	// MergeCompactPrimaryStripe on non-indexed leaves (0 patches).
	if got := serialAfter.PrimaryCompactColumnPatchAttempts -
		serialBefore.PrimaryCompactColumnPatchAttempts; got != 1 {
		t.Fatalf("serial compact patch attempts = %d, want 1", got)
	}
	if got := serialAfter.PrimaryCompactColumnPatches -
		serialBefore.PrimaryCompactColumnPatches; got != 0 {
		t.Fatalf("serial compact patches = %d, want 0", got)
	}
	if nativeAfter.PrimaryMutationScratchBytes >
		serialAfter.PrimaryMutationScratchBytes+
			uint64(unsafe.Sizeof(primaryNativeFoldContext{})) {
		t.Fatalf(
			"post-fold journal scratch regressed: native=%d serial=%d context=%d",
			nativeAfter.PrimaryMutationScratchBytes,
			serialAfter.PrimaryMutationScratchBytes,
			unsafe.Sizeof(primaryNativeFoldContext{}),
		)
	}
	if nativeAfter.PrimaryOverlayMaterializations !=
		nativeBefore.PrimaryOverlayMaterializations+1 ||
		nativeAfter.PrimaryOverlayCheckpointFolds !=
			nativeBefore.PrimaryOverlayCheckpointFolds+1 ||
		nativeAfter.PrimaryOverlayFoldNS.Count !=
			nativeBefore.PrimaryOverlayFoldNS.Count+1 {
		t.Fatalf("native fold telemetry before=%+v after=%+v",
			nativeBefore, nativeAfter)
	}

	nativeState, serialState := native.state.Load(), serial.state.Load()
	if nativeState == nil || serialState == nil ||
		nativeState.root != serialState.root ||
		nativeState.fileEnd != serialState.fileEnd {
		t.Fatalf("fold states differ: native=%+v serial=%+v",
			nativeState, serialState)
	}
	nativeRoute, err := native.currentPrimaryResidentRoute(
		nativeState, []byte(keys[0]),
	)
	if err != nil {
		t.Fatal(err)
	}
	serialRoute, err := serial.currentPrimaryResidentRoute(
		serialState, []byte(keys[0]),
	)
	if err != nil {
		t.Fatal(err)
	}
	if nativeRoute.Ref != serialRoute.Ref {
		t.Fatalf("fold refs differ: native=%+v serial=%+v",
			nativeRoute.Ref, serialRoute.Ref)
	}
	nativeLease, err := native.cache.Acquire(nativeRoute.Ref)
	if err != nil {
		t.Fatal(err)
	}
	serialLease, err := serial.cache.Acquire(serialRoute.Ref)
	if err != nil {
		nativeLease.Release()
		t.Fatal(err)
	}
	equal := bytes.Equal(nativeLease.Page(), serialLease.Page())
	nativeLease.Release()
	serialLease.Release()
	if !equal {
		t.Fatal("journal native fold differs from serial physical leaf")
	}
	assertPrimaryRaw(t, native, keys[0], value, true)
	assertPrimaryRaw(t, serial, keys[0], value, true)
}

// TestRecoveryJournalPrimaryNativeFoldDeleteFallback pins the safe decline:
// a final tombstone cannot preserve a compact scalar envelope, so the retained
// native context performs no patch attempt and the complete planner removes
// the row. Flush still recycles the per-mutation journal through the ordinary
// whole-cut durability boundary.
func TestRecoveryJournalPrimaryNativeFoldDeleteFallback(t *testing.T) {
	built, keys, _ := buildRedundantPrimaryCorpus(t, 2_000)
	options := Options{
		Backend:            BackendPortable,
		ResidentBytes:      32 << 20,
		Durability:         DurabilityBufferedVisible,
		CheckpointStrength: CheckpointFilesystem,
		RecoveryJournal:    true,
	}
	file := createPrimaryPointFile(
		t, built, options, "journal-native-delete-fallback.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if len(collection.primaryNativeFoldContexts) == 0 {
		t.Fatal("journal store did not retain native fold contexts")
	}
	deleted, err := collection.Delete([]byte(keys[0]))
	if err != nil || !deleted {
		t.Fatalf("Delete = %v,%v", deleted, err)
	}
	before := collection.Stats()
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	after := collection.Stats()
	if after.PrimaryCompactColumnPatchAttempts !=
		before.PrimaryCompactColumnPatchAttempts ||
		after.PrimaryCompactColumnPatches != before.PrimaryCompactColumnPatches ||
		after.PrimaryOverlayMaterializations !=
			before.PrimaryOverlayMaterializations+1 ||
		after.PrimaryOverlayCheckpointFolds !=
			before.PrimaryOverlayCheckpointFolds+1 {
		t.Fatalf("delete fallback telemetry before=%+v after=%+v", before, after)
	}
	assertPrimaryRaw(t, collection, keys[0], nil, false)
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertPrimaryRaw(t, reopened, keys[0], nil, false)
}

// TestRecoveryJournalPrimaryNativeFoldCorruptOverlayFailsClosed verifies that
// native qualification never converts a damaged overlay record into a partial
// checkpoint. The complete planner reports corruption, publishes no state, and
// a corrected retry consumes the already-durable journaled mutation normally.
func TestRecoveryJournalPrimaryNativeFoldCorruptOverlayFailsClosed(t *testing.T) {
	built, keys, values := buildRedundantPrimaryCorpus(t, 2_000)
	options := Options{
		Backend:            BackendPortable,
		ResidentBytes:      32 << 20,
		Durability:         DurabilityBufferedVisible,
		CheckpointStrength: CheckpointFilesystem,
		RecoveryJournal:    true,
	}
	file := createPrimaryPointFile(
		t, built, options, "journal-native-corrupt-overlay.vibe",
	)
	collection, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	value := primaryNativeFoldTestReplacement(t, values[0])
	created, err := collection.Put([]byte(keys[0]), value)
	if err != nil || created {
		t.Fatalf("Put = created %v, err %v", created, err)
	}
	if collection.overlay().count.Load() != 1 {
		t.Fatalf("overlay records = %d, want 1",
			collection.overlay().count.Load())
	}
	record := &collection.overlay().records[0]
	record.kind = 0xff
	stateBefore := collection.state.Load()
	statsBefore := collection.Stats()
	err = collection.Flush()
	if !errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
		t.Fatalf("corrupt Flush error = %v, want ErrCommonPrimaryLeafCorrupt", err)
	}
	statsFailed := collection.Stats()
	if collection.state.Load() != stateBefore {
		t.Fatal("corrupt native fold published a state")
	}
	if statsFailed.PrimaryCompactColumnPatchAttempts !=
		statsBefore.PrimaryCompactColumnPatchAttempts ||
		statsFailed.PrimaryCompactColumnPatches !=
			statsBefore.PrimaryCompactColumnPatches ||
		statsFailed.PrimaryOverlayMaterializationFailures !=
			statsBefore.PrimaryOverlayMaterializationFailures+1 ||
		statsFailed.PrimaryOverlayMaterializations !=
			statsBefore.PrimaryOverlayMaterializations ||
		statsFailed.PrimaryOverlayFoldNS.Count !=
			statsBefore.PrimaryOverlayFoldNS.Count {
		t.Fatalf("corrupt fold telemetry before=%+v after=%+v",
			statsBefore, statsFailed)
	}

	record.kind = primaryUnifiedOverlayPut
	if err := collection.Flush(); err != nil {
		t.Fatalf("corrected Flush: %v", err)
	}
	statsRetry := collection.Stats()
	if statsRetry.PrimaryCompactColumnPatchAttempts !=
		statsFailed.PrimaryCompactColumnPatchAttempts+1 ||
		statsRetry.PrimaryCompactColumnPatches !=
			statsFailed.PrimaryCompactColumnPatches+1 ||
		statsRetry.PrimaryOverlayMaterializations !=
			statsFailed.PrimaryOverlayMaterializations+1 ||
		statsRetry.PrimaryOverlayMaterializationFailures !=
			statsFailed.PrimaryOverlayMaterializationFailures {
		t.Fatalf("corrected fold telemetry failed=%+v retry=%+v",
			statsFailed, statsRetry)
	}
	assertPrimaryRaw(t, collection, keys[0], value, true)
}
