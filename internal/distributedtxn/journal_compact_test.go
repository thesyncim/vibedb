package distributedtxn

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestJournalCompactReclaimsRetiredManifestAndReopensExact(t *testing.T) {
	descriptor, pages := buildManifest(t, 50_000)
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	coordinatorID := journalID(171)
	coordinatorRaw, err := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
		ID: coordinatorID, State: CoordinatorStaging, Revision: 1,
		CatalogGeneration: 11, RecoveryDeadline: 99, Manifest: descriptor,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.StageManifestCoordinator(coordinatorRaw); err != nil {
		t.Fatal(err)
	}
	targets := make([]TransactionTargetRef, MaxManifestPageTargets)
	identities := make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
	for _, page := range pages {
		if _, err = j.StageManifestSegment(coordinatorID, page, targets, identities); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = j.SealManifestCoordinator(coordinatorID, 1, CoordinatorCommitted); err != nil {
		t.Fatal(err)
	}
	retired, err := j.TransitionCoordinator(coordinatorID, 2, CoordinatorRetired)
	if err != nil {
		t.Fatal(err)
	}

	targetID := journalID(191)
	targetRaw := journalTarget(t, targetID, bytes.Repeat([]byte("m"), 8<<10))
	if _, err = j.StageTarget(targetRaw); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionTarget(targetID, 1, TargetAborted); err != nil {
		t.Fatal(err)
	}
	released, err := j.TransitionTarget(targetID, 2, TargetReleased)
	if err != nil {
		t.Fatal(err)
	}
	fenceID := journalID(211)
	fenced, err := j.AbortTarget(fenceID, 1)
	if err != nil {
		t.Fatal(err)
	}

	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	opportunity := j.CompactionOpportunity()
	if !opportunity.Recommended || opportunity.RetainedBytes != uint64(before.Size()) ||
		opportunity.CompactedBytes == 0 || opportunity.ReclaimableBytes < MinimumJournalCompactionReclaimBytes {
		t.Fatalf("compaction opportunity = %+v", opportunity)
	}
	if err = j.Compact(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	usage := j.Usage()
	if after.Size() != int64(usage.RetainedBytes) {
		t.Fatalf("compacted file=%d accounting=%d", after.Size(), usage.RetainedBytes)
	}
	if after.Size()*32 >= before.Size() {
		t.Fatalf("compaction ratio = %d/%d, want <1/32", after.Size(), before.Size())
	}
	if usage.ActiveManifestBytes != 0 || usage.ControlReserveBytes != 0 {
		t.Fatalf("terminal compacted usage = %+v", usage)
	}
	if opportunity = j.CompactionOpportunity(); opportunity.Recommended ||
		opportunity.ReclaimableBytes != 0 || opportunity.CompactedBytes != usage.RetainedBytes {
		t.Fatalf("post-compact opportunity = %+v usage=%+v", opportunity, usage)
	}
	if got, err := j.StageManifestCoordinator(coordinatorRaw); err != nil || got != retired {
		t.Fatalf("retired coordinator retry = %+v, %v", got, err)
	}
	if got, err := j.StageTarget(targetRaw); err != nil || got != released {
		t.Fatalf("released participant retry = %+v, %v", got, err)
	}
	if got, err := j.TransactionTargetStage(targetID); err != nil || got != nil {
		t.Fatalf("terminal compacted participant stage len=%d err=%v, want pruned nil", len(got), err)
	}
	if got, err := j.TransactionTargetStage(fenceID); err != nil || got != nil {
		t.Fatalf("fence stage = %x, %v", got, err)
	}
	if _, err = j.ManifestPage(coordinatorID, 0, targets, identities); !errors.Is(err, ErrJournalNotFound) {
		t.Fatalf("retired manifest page = %v", err)
	}
	firstSize := after.Size()
	if err = j.Compact(); err != nil {
		t.Fatal(err)
	}
	second, err := os.Stat(path)
	if err != nil || second.Size() != firstSize {
		t.Fatalf("idempotent compact size=%d want=%d err=%v", second.Size(), firstSize, err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path+".compact", bytes.Repeat([]byte("orphan"), 1024), 0o600); err != nil {
		t.Fatal(err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if _, err = os.Stat(path + ".compact"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale compaction workspace survived reopen: %v", err)
	}
	if got, ok := j.CoordinatorStatus(coordinatorID); !ok || got != retired {
		t.Fatalf("reopened coordinator = %+v,%v", got, ok)
	}
	if got, ok := j.TargetStatus(targetID); !ok || got != released {
		t.Fatalf("reopened participant = %+v,%v", got, ok)
	}
	if got, ok := j.TargetStatus(fenceID); !ok || got != fenced {
		t.Fatalf("reopened fence = %+v,%v", got, ok)
	}
	if got, err := j.TransactionTargetStage(targetID); err != nil || got != nil {
		t.Fatalf("reopened compacted participant stage len=%d err=%v, want pruned nil", len(got), err)
	}
	if _, err := j.ManifestCoordinator(coordinatorID); !errors.Is(err, ErrJournalNotFound) {
		t.Fatalf("reopened compacted retired coordinator = %v, want ErrJournalNotFound", err)
	}
	if got, err := j.StageManifestCoordinator(coordinatorRaw); err != nil || got != retired {
		t.Fatalf("reopened retired coordinator retry = %+v, %v", got, err)
	}
	if got, err := j.StageTarget(targetRaw); err != nil || got != released {
		t.Fatalf("reopened released participant retry = %+v, %v", got, err)
	}
}

func TestJournalCompactShrinksLargeTerminalTombstones(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	// Stage large 1 MiB payloads for both TargetReleased and TargetAborted, plus
	// an inline CoordinatorRetired tombstone, then compact and prove on-disk bytes
	// shrink to minimal fixed-size tombstones while preserving idempotent retries.
	releasedID := journalID(51)
	releasedRaw := journalTarget(t, releasedID, bytes.Repeat([]byte("r"), 1<<20))
	if _, err = j.StageTarget(releasedRaw); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionTarget(releasedID, 1, TargetPrepared); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionTarget(releasedID, 2, TargetApplied); err != nil {
		t.Fatal(err)
	}
	releasedStatus, err := j.TransitionTarget(releasedID, 3, TargetReleased)
	if err != nil {
		t.Fatal(err)
	}

	abortedID := journalID(52)
	abortedRaw := journalTarget(t, abortedID, bytes.Repeat([]byte("a"), 1<<20))
	if _, err = j.StageTarget(abortedRaw); err != nil {
		t.Fatal(err)
	}
	abortedStatus, err := j.TransitionTarget(abortedID, 1, TargetAborted)
	if err != nil {
		t.Fatal(err)
	}

	coordID := journalID(53)
	coordRaw := journalCoordinator(t, coordID)
	if _, err = j.StageCoordinator(coordRaw); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionCoordinator(coordID, 1, CoordinatorCommitted); err != nil {
		t.Fatal(err)
	}
	retiredStatus, err := j.TransitionCoordinator(coordID, 2, CoordinatorRetired)
	if err != nil {
		t.Fatal(err)
	}

	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if before.Size() < 2<<20 {
		t.Fatalf("before size=%d, want >= 2 MiB", before.Size())
	}
	opp := j.CompactionOpportunity()
	if !opp.Recommended || opp.ReclaimableBytes < 2<<20 {
		t.Fatalf("compaction opportunity=%+v, want >= 2 MiB reclaimable", opp)
	}
	if err = j.Compact(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	wantBytes := int64(
		journalEncodedEntryBytes(compactedCoordinatorTombstoneBytes) +
			2*journalEncodedEntryBytes(compactedTargetTombstoneBytes),
	)
	if after.Size() != wantBytes || int64(j.Usage().RetainedBytes) != wantBytes {
		t.Fatalf("after size=%d retained=%d want=%d", after.Size(), j.Usage().RetainedBytes, wantBytes)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify exact status, idempotent retry, and conflict rejection.
	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if got, err := j.StageTarget(releasedRaw); err != nil || got != releasedStatus {
		t.Fatalf("reopened released retry=%+v err=%v", got, err)
	}
	if got, err := j.StageTarget(abortedRaw); err != nil || got != abortedStatus {
		t.Fatalf("reopened aborted retry=%+v err=%v", got, err)
	}
	if got, err := j.StageCoordinator(coordRaw); err != nil || got != retiredStatus {
		t.Fatalf("reopened retired retry=%+v err=%v", got, err)
	}
	// Mutated payload with same ID must still conflict!
	conflicting := journalTarget(t, releasedID, []byte("different-payload"))
	if _, err := j.StageTarget(conflicting); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("conflicting target retry err=%v, want ErrJournalConflict", err)
	}
}

func TestJournalCompactMultipleCyclesWithMixedActiveAndPrunedTombstones(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}

	// Cycle 1: active manifest coordinator + active target + fence + retired coordinator + released target.
	descriptor, pages := buildManifest(t, 4097)
	activeCoordID := journalID(61)
	activeCoordRaw, err := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
		ID: activeCoordID, State: CoordinatorStaging, Revision: 1,
		CatalogGeneration: 17, RecoveryDeadline: 123, Manifest: descriptor,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.StageManifestCoordinator(activeCoordRaw); err != nil {
		t.Fatal(err)
	}
	targetsScratch := make([]TransactionTargetRef, MaxManifestPageTargets)
	identitiesScratch := make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
	if _, err = j.StageManifestSegment(activeCoordID, pages[0], targetsScratch, identitiesScratch); err != nil {
		t.Fatal(err)
	}
	releasedTargetID := journalID(65)
	releasedTargetRaw := journalTarget(t, releasedTargetID, bytes.Repeat([]byte("x"), 64<<10))
	if _, err = j.StageTarget(releasedTargetRaw); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionTarget(releasedTargetID, 1, TargetPrepared); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionTarget(releasedTargetID, 2, TargetApplied); err != nil {
		t.Fatal(err)
	}
	releasedStatus, err := j.TransitionTarget(releasedTargetID, 3, TargetReleased)
	if err != nil {
		t.Fatal(err)
	}

	activeTargetID := journalID(62)
	activeTargetRaw := journalTarget(t, activeTargetID, []byte("active-target-stage"))
	if _, err = j.StageTarget(activeTargetRaw); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionTarget(activeTargetID, 1, TargetPrepared); err != nil {
		t.Fatal(err)
	}
	fenceID := journalID(63)
	fencedStatus, err := j.AbortTarget(fenceID, 1)
	if err != nil {
		t.Fatal(err)
	}
	retiredCoordID := journalID(64)
	retiredCoordRaw := journalCoordinator(t, retiredCoordID)
	if _, err = j.StageCoordinator(retiredCoordRaw); err != nil {
		t.Fatal(err)
	}
	if _, err = j.TransitionCoordinator(retiredCoordID, 1, CoordinatorAborted); err != nil {
		t.Fatal(err)
	}
	retiredStatus, err := j.TransitionCoordinator(retiredCoordID, 2, CoordinatorRetired)
	if err != nil {
		t.Fatal(err)
	}

	if err = j.Compact(); err != nil {
		t.Fatalf("cycle 1 compact: %v", err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}

	// Cycle 2: reopen, abort the previously active target, add another active target,
	// and compact again over already-pruned tombstones.
	j, err = OpenJournal(path)
	if err != nil {
		t.Fatalf("cycle 2 open: %v", err)
	}
	abortedActiveStatus, err := j.TransitionTarget(activeTargetID, 2, TargetAborted)
	if err != nil {
		t.Fatal(err)
	}
	nextActiveTargetID := journalID(66)
	nextActiveTargetRaw := journalTarget(t, nextActiveTargetID, bytes.Repeat([]byte("y"), 64<<10))
	if _, err = j.StageTarget(nextActiveTargetRaw); err != nil {
		t.Fatal(err)
	}
	if err = j.Compact(); err != nil {
		t.Fatalf("cycle 2 compact: %v", err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen after cycle 2 and verify all active records + pruned tombstones survive intact.
	j, err = OpenJournal(path)
	if err != nil {
		t.Fatalf("cycle 3 open: %v", err)
	}
	defer j.Close()
	if got, err := j.ManifestCoordinator(activeCoordID); err != nil || got.Manifest != descriptor {
		t.Fatalf("active manifest coordinator=%+v err=%v", got, err)
	}
	if got, err := j.TransactionTargetStage(nextActiveTargetID); err != nil || !bytes.Equal(got, nextActiveTargetRaw) {
		t.Fatalf("active target stage len=%d err=%v", len(got), err)
	}
	if got, ok := j.TargetStatus(fenceID); !ok || got != fencedStatus {
		t.Fatalf("fence=%+v ok=%v", got, ok)
	}
	if got, err := j.StageCoordinator(retiredCoordRaw); err != nil || got != retiredStatus {
		t.Fatalf("retired coord retry=%+v err=%v", got, err)
	}
	if got, err := j.StageTarget(releasedTargetRaw); err != nil || got != releasedStatus {
		t.Fatalf("released target retry=%+v err=%v", got, err)
	}
	if got, err := j.StageTarget(activeTargetRaw); err != nil || got != abortedActiveStatus {
		t.Fatalf("aborted target retry=%+v err=%v", got, err)
	}
}

func TestJournalCompactPreservesActiveManifestContinuation(t *testing.T) {
	descriptor, pages := buildManifest(t, 4097)
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	id := journalID(231)
	raw, err := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
		ID: id, State: CoordinatorStaging, Revision: 1,
		CatalogGeneration: 17, RecoveryDeadline: 123, Manifest: descriptor,
	})
	if err != nil {
		t.Fatal(err)
	}
	targets := make([]TransactionTargetRef, MaxManifestPageTargets)
	identities := make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.StageManifestCoordinator(raw); err != nil {
		t.Fatal(err)
	}
	if _, err = j.StageManifestSegment(id, pages[0], targets, identities); err != nil {
		t.Fatal(err)
	}
	if err = j.Compact(); err != nil {
		t.Fatal(err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, page := range pages[1:] {
		if _, err = j.StageManifestSegment(id, page, targets, identities); err != nil {
			t.Fatal(err)
		}
	}
	committed, err := j.SealManifestCoordinator(id, 1, CoordinatorCommitted)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.Compact(); err != nil {
		t.Fatal(err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if got, ok := j.CoordinatorStatus(id); !ok || got != committed {
		t.Fatalf("committed status = %+v,%v", got, ok)
	}
	reader, err := NewManifestReader(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	for index := uint32(0); index < descriptor.SegmentCount; index++ {
		page, pageErr := j.ManifestPage(id, index, targets, identities)
		if pageErr != nil {
			t.Fatal(pageErr)
		}
		if _, pageErr = reader.OpenNext(page.Segment.Raw, targets, identities); pageErr != nil {
			t.Fatal(pageErr)
		}
	}
	if err = reader.Seal(); err != nil {
		t.Fatal(err)
	}
}

func TestJournalCompactPreservesCoordinatorRecoveryPulse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	id := journalID(241)
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.StageCoordinator(journalCoordinator(t, id)); err != nil {
		t.Fatal(err)
	}
	for pulse := uint8(1); pulse <= 2; pulse++ {
		if _, err = j.PulseCoordinator(id, 1, pulse); err != nil {
			t.Fatalf("pulse %d: %v", pulse, err)
		}
	}
	wantUsage := j.Usage()
	if opportunity := j.CompactionOpportunity(); opportunity.CompactedBytes == 0 {
		t.Fatalf("compaction opportunity = %+v", opportunity)
	}
	if err = j.Compact(); err != nil {
		t.Fatal(err)
	}
	if got := j.Usage(); got != wantUsage {
		t.Fatalf("compacted usage = %+v, want %+v", got, wantUsage)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	status, found := j.CoordinatorStatus(id)
	if !found || status.Revision != 1 || status.CoordinatorState != CoordinatorStaging ||
		status.RecoveryPulse != 2 {
		t.Fatalf("reopened status = %+v, found=%v", status, found)
	}
	if got := j.Usage(); got != wantUsage {
		t.Fatalf("reopened usage = %+v, want %+v", got, wantUsage)
	}
	if status, err = j.PulseCoordinator(id, 1, 3); err != nil || status.RecoveryPulse != 3 {
		t.Fatalf("continued pulse = %+v, %v", status, err)
	}
}
