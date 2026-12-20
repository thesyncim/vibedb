package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func journalID(seed byte) ID {
	var id ID
	for i := range id {
		id[i] = seed + byte(i)
	}
	return id
}

func journalDigest(seed byte) Digest {
	var digest Digest
	for i := range digest {
		digest[i] = seed + byte(i)
	}
	return digest
}

func journalTarget(t testing.TB, id ID, mutation []byte) []byte {
	t.Helper()
	raw, err := AppendTarget(nil, TargetRecord{
		ID: id, State: TargetStaged, Revision: 1, RoutingVersion: 9,
		AllocationGeneration: 4, OwnershipEpoch: 7,
		CoordinatorDistribution: []byte("docs"), CoordinatorShard: []byte("-40"), CoordinatorAllocation: 4,
		CoordinatorRoutingVersion: 9, CoordinatorOwnershipEpoch: 7,
		MutationDigest: journalDigest(id[0] + 40), Mutation: mutation,
	})
	if err != nil {
		t.Fatalf("AppendParticipant: %v", err)
	}
	return raw
}

func journalCoordinator(t testing.TB, id ID) []byte {
	t.Helper()
	raw, err := AppendCoordinator(nil, CoordinatorRecord{
		ID: id, State: CoordinatorStaging, Revision: 1, CatalogGeneration: 9,
		RecoveryLease: 3,
		Targets: []TransactionTargetRef{
			{Distribution: []byte("docs"), Shard: []byte("-40"), RoutingVersion: 9, AllocationGeneration: 4, OwnershipEpoch: 7,
				MutationDigest: journalDigest(40), State: TargetStaged},
			{Distribution: []byte("docs"), Shard: []byte("40-"), RoutingVersion: 9, AllocationGeneration: 5, OwnershipEpoch: 8,
				MutationDigest: journalDigest(80), State: TargetStaged},
		},
	})
	if err != nil {
		t.Fatalf("AppendCoordinator: %v", err)
	}
	return raw
}

// withJournalClock runs the journal's lease clock from *now for one test.
func withJournalClock(t *testing.T, now *int64) {
	t.Helper()
	prior := journalNow
	journalNow = func() int64 { return *now }
	t.Cleanup(func() { journalNow = prior })
}

// The recovery lease check writes nothing and changes no revision. The
// owner's steps renew the lease, a reopened journal starts a full lease,
// and only a staging coordinator at its exact revision answers.
func TestJournalCoordinatorRecoveryLeaseIsWriteFreeAndRenewedByProgress(t *testing.T) {
	now := int64(1_000)
	withJournalClock(t, &now)
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	id := journalID(91)
	if _, err = j.StageCoordinator(journalCoordinator(t, id)); err != nil {
		t.Fatal(err)
	}
	usage := j.Usage()
	// journalCoordinator carries a 3ns lease.
	for _, step := range []struct {
		now     int64
		expired bool
	}{{1_000, false}, {1_003, false}, {1_004, true}, {1 << 40, true}} {
		now = step.now
		status, expired, err := j.RecoveryExpired(id, 1)
		if err != nil || expired != step.expired || status.Revision != 1 ||
			status.CoordinatorState != CoordinatorStaging {
			t.Fatalf("at %d: status=%+v expired=%v err=%v", step.now, status, expired, err)
		}
	}
	if got := j.Usage(); got != usage {
		t.Fatalf("lease checks wrote: usage=%+v want %+v", got, usage)
	}
	if _, _, err = j.RecoveryExpired(id, 2); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("stale revision err=%v", err)
	}
	if _, _, err = j.RecoveryExpired(journalID(92), 1); !errors.Is(err, ErrJournalNotFound) {
		t.Fatalf("absent coordinator err=%v", err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
	now = 5_000
	if j, err = OpenJournal(path); err != nil {
		t.Fatal(err)
	}
	if _, expired, err := j.RecoveryExpired(id, 1); err != nil || expired {
		t.Fatalf("reopened lease expired=%v err=%v, want a full lease", expired, err)
	}
	now = 5_004
	if _, expired, err := j.RecoveryExpired(id, 1); err != nil || !expired {
		t.Fatalf("reopened lease after expiry expired=%v err=%v", expired, err)
	}
	if _, err = j.TransitionCoordinator(id, 1, CoordinatorAborted); err != nil {
		t.Fatal(err)
	}
	if _, _, err = j.RecoveryExpired(id, 2); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("decided coordinator err=%v", err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestJournalIdempotentStageTransitionAndRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	id := journalID(1)
	raw := journalTarget(t, id, []byte("mutation-body-without-json"))
	staged, err := j.StageTarget(raw)
	if err != nil {
		t.Fatalf("StageParticipant: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	stagedBytes := info.Size()
	duplicate, err := j.StageTarget(raw)
	if err != nil || duplicate != staged {
		t.Fatalf("duplicate stage = %+v, %v; want %+v", duplicate, err, staged)
	}
	info, _ = os.Stat(path)
	if info.Size() != stagedBytes {
		t.Fatalf("duplicate stage grew journal from %d to %d", stagedBytes, info.Size())
	}
	prepared, err := j.TransitionTarget(id, 1, TargetPrepared)
	if err != nil || prepared.Revision != 2 || prepared.TargetState != TargetPrepared {
		t.Fatalf("prepare = %+v, %v", prepared, err)
	}
	applied, err := j.TransitionTarget(id, 2, TargetApplied)
	if err != nil || applied.Revision != 3 || applied.TargetState != TargetApplied {
		t.Fatalf("apply = %+v, %v", applied, err)
	}
	if again, err := j.TransitionTarget(id, 2, TargetApplied); err != nil || again != applied {
		t.Fatalf("duplicate apply = %+v, %v; want %+v", again, err, applied)
	}
	if _, err := j.TransitionTarget(id, 2, TargetAborted); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("conflicting transition = %v, want ErrJournalConflict", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer j.Close()
	status, ok := j.Status(id)
	if !ok || status != applied {
		t.Fatalf("recovered status = %+v,%v, want %+v,true", status, ok, applied)
	}
	record, err := j.Target(id)
	if err != nil || !bytes.Equal(record.Mutation, []byte("mutation-body-without-json")) {
		t.Fatalf("recovered participant = %+v, %v", record, err)
	}
}

func TestJournalCoordinatorAndIdentityConflict(t *testing.T) {
	j, err := OpenJournal(filepath.Join(t.TempDir(), "transactions.vtj"))
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	defer j.Close()
	id := journalID(7)
	raw := journalCoordinator(t, id)
	if _, err := j.StageCoordinator(raw); err != nil {
		t.Fatalf("StageCoordinator: %v", err)
	}
	if _, err := j.StageTarget(journalTarget(t, id, []byte("coordinator-local-mutation"))); err != nil {
		t.Fatalf("same ID coordinator participant: %v", err)
	}
	if coordinator, ok := j.CoordinatorStatus(id); !ok || coordinator.Role != RoleCoordinator {
		t.Fatalf("coordinator role = %+v,%v", coordinator, ok)
	}
	if target, ok := j.TargetStatus(id); !ok || target.Role != RoleTarget {
		t.Fatalf("participant role = %+v,%v", target, ok)
	}
	committed, err := j.TransitionCoordinator(id, 1, CoordinatorCommitted)
	if err != nil || committed.CoordinatorState != CoordinatorCommitted {
		t.Fatalf("commit = %+v, %v", committed, err)
	}
	retired, err := j.TransitionCoordinator(id, 2, CoordinatorRetired)
	if err != nil || retired.Revision != 3 || retired.CoordinatorState != CoordinatorRetired {
		t.Fatalf("retire = %+v, %v", retired, err)
	}
}

// Each manifest page the owner stages renews the recovery lease, so a slow
// but progressing owner is never reported expired; once progress stops the
// lease runs out from the last step.
func TestJournalManifestProgressRenewsRecoveryLease(t *testing.T) {
	now := int64(1_000)
	withJournalClock(t, &now)
	descriptor, pages := buildManifest(t, 100_000)
	if len(pages) < 3 {
		t.Fatalf("manifest pages=%d, want at least 3", len(pages))
	}
	j, err := OpenJournal(filepath.Join(t.TempDir(), "transactions.vtj"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	id := journalID(102)
	targets := make([]TransactionTargetRef, MaxManifestPageTargets)
	identities := make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
	coordinatorRaw, err := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
		ID: id, State: CoordinatorStaging, Revision: 1,
		CatalogGeneration: 9, RecoveryLease: 10, Manifest: descriptor,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.StageManifestCoordinator(coordinatorRaw); err != nil {
		t.Fatal(err)
	}
	// Every page lands 8ns after the last, inside the 10ns lease, so the
	// owner outlives several leases without ever expiring.
	for i, raw := range pages {
		now += 8
		if _, expired, err := j.RecoveryExpired(id, 1); err != nil || expired {
			t.Fatalf("before page %d at %d: expired=%v err=%v", i, now, expired, err)
		}
		if _, err := j.StageManifestSegment(id, raw, targets, identities); err != nil {
			t.Fatalf("stage page %d: %v", i, err)
		}
	}
	last := now
	now = last + 10
	if _, expired, err := j.RecoveryExpired(id, 1); err != nil || expired {
		t.Fatalf("at the lease edge expired=%v err=%v", expired, err)
	}
	now = last + 11
	if _, expired, err := j.RecoveryExpired(id, 1); err != nil || !expired {
		t.Fatalf("after progress stopped expired=%v err=%v", expired, err)
	}
}

func TestJournalSegmentedManifestSealPagedRecovery(t *testing.T) {
	descriptor, pages := buildManifest(t, 100_000)
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	id := journalID(101)
	targets := make([]TransactionTargetRef, MaxManifestPageTargets)
	identities := make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
	coordinatorRaw, err := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
		ID: id, State: CoordinatorStaging, Revision: 1,
		CatalogGeneration: 9, RecoveryLease: 3, Manifest: descriptor,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.StageManifestCoordinator(coordinatorRaw); err != nil {
		t.Fatal(err)
	}
	for i, raw := range pages {
		segment, err := j.StageManifestSegment(id, raw, targets, identities)
		if err != nil || segment.Index != uint32(i) {
			t.Fatalf("stage page %d = %+v, %v", i, segment, err)
		}
		if _, err := j.StageManifestSegment(id, raw, targets, identities); err != nil {
			t.Fatalf("idempotent page %d: %v", i, err)
		}
	}
	if _, err := j.TransitionCoordinator(id, 1, CoordinatorCommitted); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("unbound ordinary decision = %v", err)
	}
	committed, err := j.SealManifestCoordinator(id, 1, CoordinatorCommitted)
	if err != nil || committed.CoordinatorState != CoordinatorCommitted || committed.Revision != 2 {
		t.Fatalf("sealed commit = %+v, %v", committed, err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	status, ok := j.CoordinatorStatus(id)
	if !ok || status != committed {
		t.Fatalf("recovered status = %+v,%v", status, ok)
	}
	coordinator, err := j.ManifestCoordinator(id)
	if err != nil || coordinator.Manifest != descriptor {
		t.Fatalf("recovered coordinator = %+v, %v", coordinator, err)
	}
	reader, err := NewManifestReader(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	for index := uint32(0); index < descriptor.SegmentCount; index++ {
		page, err := j.ManifestPage(id, index, targets, identities)
		if err != nil {
			t.Fatalf("recover page %d: %v", index, err)
		}
		if _, err := reader.OpenNext(page.Segment.Raw, targets, identities); err != nil {
			t.Fatalf("verify page %d: %v", index, err)
		}
	}
	if err := reader.Seal(); err != nil {
		t.Fatal(err)
	}
}

func TestJournalSegmentedManifestRefusesMissingAndTrailingPages(t *testing.T) {
	descriptor, pages := buildManifest(t, 4097)
	j, err := OpenJournal(filepath.Join(t.TempDir(), "transactions.vtj"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	id := journalID(111)
	targets := make([]TransactionTargetRef, MaxManifestPageTargets)
	identities := make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
	if _, err := j.StageManifestSegment(id, pages[0], targets, identities); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("page before coordinator = %v", err)
	}
	raw, err := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
		ID: id, State: CoordinatorStaging, Revision: 1,
		CatalogGeneration: 9, Manifest: descriptor,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.StageManifestCoordinator(raw); err != nil {
		t.Fatal(err)
	}
	if _, err := j.StageManifestSegment(id, pages[1], targets, identities); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("sparse first page = %v", err)
	}
	for _, raw := range pages[:len(pages)-1] {
		if _, err := j.StageManifestSegment(id, raw, targets, identities); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := j.SealManifestCoordinator(id, 1, CoordinatorCommitted); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("commit with missing final page = %v", err)
	}
	aborted, err := j.SealManifestCoordinator(id, 1, CoordinatorAborted)
	if err != nil || aborted.CoordinatorState != CoordinatorAborted {
		t.Fatalf("abort incomplete manifest = %+v, %v", aborted, err)
	}
	if _, err := j.StageManifestSegment(id, pages[len(pages)-1], targets, identities); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("page after decision = %v", err)
	}
}

func TestJournalSegmentedManifestIncompleteBeginRecoversAndAborts(t *testing.T) {
	descriptor, pages := buildManifest(t, 4097)
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	id := journalID(121)
	coordinatorRaw, err := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
		ID: id, State: CoordinatorStaging, Revision: 1,
		CatalogGeneration: 9, RecoveryLease: 3, Manifest: descriptor,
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
	if _, err := j.StageManifestCoordinator(coordinatorRaw); err != nil {
		t.Fatal(err)
	}
	if _, err := j.StageManifestSegment(id, pages[0], targets, identities); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if status, ok := j.CoordinatorStatus(id); !ok ||
		status.CoordinatorState != CoordinatorStaging {
		t.Fatalf("recovered incomplete status = %+v,%v", status, ok)
	}
	if _, err := j.SealManifestCoordinator(id, 1, CoordinatorCommitted); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("commit recovered incomplete manifest = %v", err)
	}
	aborted, err := j.SealManifestCoordinator(id, 1, CoordinatorAborted)
	if err != nil || aborted.CoordinatorState != CoordinatorAborted {
		t.Fatalf("abort recovered incomplete manifest = %+v, %v", aborted, err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if status, ok := j.CoordinatorStatus(id); !ok || status != aborted {
		t.Fatalf("recovered abort = %+v,%v", status, ok)
	}
	if _, err := j.StageManifestSegment(id, pages[1], targets, identities); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("late page after recovered abort = %v", err)
	}
}

func TestJournalRefusesConcurrentShardWideTargets(t *testing.T) {
	j, err := OpenJournal(filepath.Join(t.TempDir(), "transactions.vtj"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	first := journalID(31)
	if _, err := j.StageTarget(journalTarget(t, first, []byte("first"))); err != nil {
		t.Fatalf("stage first: %v", err)
	}
	second := journalID(32)
	if _, err := j.StageTarget(journalTarget(t, second, []byte("second"))); !errors.Is(err, ErrJournalBusy) {
		t.Fatalf("stage overlapping participant = %v, want ErrJournalBusy", err)
	}
	if _, err := j.TransitionTarget(first, 1, TargetAborted); err != nil {
		t.Fatalf("abort first: %v", err)
	}
	if _, err := j.StageTarget(journalTarget(t, second, []byte("second"))); err != nil {
		t.Fatalf("stage after release: %v", err)
	}
}

func TestJournalMissingTargetAbortFencesLateStage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	id := journalID(61)
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	aborted, err := j.AbortTarget(id, 1)
	if err != nil || aborted.TargetState != TargetAborted || aborted.Revision != 2 {
		t.Fatalf("abort tombstone = %+v, %v", aborted, err)
	}
	late := journalTarget(t, id, []byte("late"))
	if _, err := j.StageTarget(late); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("late stage = %v, want ErrJournalConflict", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if status, ok := j.TargetStatus(id); !ok || status.TargetState != TargetAborted {
		t.Fatalf("recovered fence = %+v,%v", status, ok)
	}
	if _, err := j.StageTarget(late); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("late stage after restart = %v, want ErrJournalConflict", err)
	}
}

func TestJournalScopesAllowDisjointTargetsAndTraffic(t *testing.T) {
	j, err := OpenJournal(filepath.Join(t.TempDir(), "transactions.vtj"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	stage := func(id ID, scope IntentScope) error {
		mutation := []byte("scoped")
		raw, err := AppendTarget(nil, TargetRecord{
			ID: id, State: TargetStaged, Revision: 1, RoutingVersion: 9,
			AllocationGeneration: 4, OwnershipEpoch: 7,
			CoordinatorDistribution: []byte("docs"), CoordinatorShard: []byte("-40"),
			CoordinatorAllocation: 4, CoordinatorRoutingVersion: 9, CoordinatorOwnershipEpoch: 7,
			BucketBits: 8, IntentScopes: []IntentScope{scope},
			MutationDigest: journalDigest(id[0] + 40), Mutation: mutation,
		})
		if err != nil {
			return err
		}
		_, err = j.StageTarget(raw)
		return err
	}
	first, second, overlapping := journalID(81), journalID(82), journalID(83)
	if err := stage(first, IntentScope{Start: 10, End: 12}); err != nil {
		t.Fatal(err)
	}
	if err := stage(second, IntentScope{Start: 20, End: 22}); err != nil {
		t.Fatalf("disjoint participant: %v", err)
	}
	if err := stage(overlapping, IntentScope{Start: 11, End: 13}); !errors.Is(err, ErrJournalBusy) {
		t.Fatalf("overlapping participant = %v, want ErrJournalBusy", err)
	}
	if err := j.WaitNoTargetBarrier(
		context.Background(), 8, []IntentScope{{Start: 30, End: 31}},
	); err != nil {
		t.Fatalf("disjoint traffic: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- j.WaitNoTargetBarrier(
			waitCtx, 8, []IntentScope{{Start: 10, End: 11}},
		)
	}()
	select {
	case err := <-done:
		t.Fatalf("overlapping traffic returned before release: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if _, err := j.AbortTarget(first, 1); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("released traffic: %v", err)
	}
	if _, err := j.AbortTarget(second, 1); err != nil {
		t.Fatal(err)
	}
}

func TestJournalDropsTornFinalEntry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	id := journalID(9)
	if _, err := j.StageTarget(journalTarget(t, id, []byte("safe"))); err != nil {
		t.Fatalf("StageParticipant: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := file.Write([]byte{'V', 'T', 'J'}); err != nil {
		t.Fatalf("append torn entry: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close torn file: %v", err)
	}
	j, err = OpenJournal(path)
	if err != nil {
		t.Fatalf("recover torn tail: %v", err)
	}
	defer j.Close()
	if status, ok := j.Status(id); !ok || status.TargetState != TargetStaged {
		t.Fatalf("status after torn recovery = %+v,%v", status, ok)
	}
}

func TestJournalRecoverTruncatesTornEOFEveryByteOffset(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "source.vtj")
	j, err := OpenJournal(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	id1 := journalID(11)
	if _, err := j.StageTarget(journalTarget(t, id1, []byte("committed-entry-1"))); err != nil {
		t.Fatal(err)
	}
	if _, err := j.TransitionTarget(id1, 1, TargetAborted); err != nil {
		t.Fatal(err)
	}
	info1, err := os.Stat(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	prefixLen := info1.Size()

	id2 := journalID(12)
	if _, err := j.StageTarget(journalTarget(t, id2, bytes.Repeat([]byte("z"), 128))); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	fullBytes, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	prefix := fullBytes[:prefixLen]
	entry2 := fullBytes[prefixLen:]

	// 1. Short-write cut at every byte offset of entry2 [1 .. len(entry2)-1].
	for cut := 1; cut < len(entry2); cut++ {
		p := filepath.Join(dir, "short.vtj")
		buf := append(append([]byte(nil), prefix...), entry2[:cut]...)
		if err := os.WriteFile(p, buf, 0o600); err != nil {
			t.Fatal(err)
		}
		rec, err := OpenJournal(p)
		if err != nil {
			t.Fatalf("short cut %d/%d failed: %v", cut, len(entry2), err)
		}
		if st, ok := rec.TargetStatus(id1); !ok || st.TargetState != TargetAborted {
			t.Fatalf("short cut %d lost entry1: %+v %v", cut, st, ok)
		}
		if _, ok := rec.TargetStatus(id2); ok {
			t.Fatalf("short cut %d invented entry2", cut)
		}
		if rec.Usage().RetainedBytes != uint64(prefixLen) {
			t.Fatalf("short cut %d retained=%d want=%d", cut, rec.Usage().RetainedBytes, prefixLen)
		}
		_ = rec.Close()
	}

	// 2. EOF-extended-with-zeros cut at every byte offset [0 .. len(entry2)-1]
	//    (simulates filesystem updating inode size before data sectors flush).
	for cut := 0; cut < len(entry2); cut++ {
		p := filepath.Join(dir, "zeroext.vtj")
		tail := make([]byte, len(entry2))
		copy(tail, entry2[:cut])
		buf := append(append([]byte(nil), prefix...), tail...)
		if err := os.WriteFile(p, buf, 0o600); err != nil {
			t.Fatal(err)
		}
		rec, err := OpenJournal(p)
		if err != nil {
			t.Fatalf("zero-ext cut %d/%d failed: %v", cut, len(entry2), err)
		}
		if st, ok := rec.TargetStatus(id1); !ok || st.TargetState != TargetAborted {
			t.Fatalf("zero-ext cut %d lost entry1: %+v %v", cut, st, ok)
		}
		if _, ok := rec.TargetStatus(id2); ok {
			t.Fatalf("zero-ext cut %d invented entry2", cut)
		}
		if rec.Usage().RetainedBytes != uint64(prefixLen) {
			t.Fatalf("zero-ext cut %d retained=%d want=%d", cut, rec.Usage().RetainedBytes, prefixLen)
		}
		_ = rec.Close()
	}

	// 3. Torn EOF header cases: bad magic, implausible payloadBytes, and
	//    unaligned block-extended torn body (remaining > entryBytes).
	cases := map[string][]byte{
		"bad_magic_header": bytes.Repeat([]byte{0xde, 0xad, 0xbe, 0xef}, 16),
		"implausible_len": func() []byte {
			b := append([]byte(nil), entry2...)
			b[8], b[9], b[10], b[11] = 0xff, 0xff, 0xff, 0x7f
			return b
		}(),
		"unaligned_block_extended_body": func() []byte {
			b := append([]byte(nil), entry2...)
			b[len(b)-1] ^= 0xff // bad CRC
			return append(b, make([]byte, 4096)...)
		}(),
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			p := filepath.Join(dir, name+".vtj")
			buf := append(append([]byte(nil), prefix...), tail...)
			if err := os.WriteFile(p, buf, 0o600); err != nil {
				t.Fatal(err)
			}
			rec, err := OpenJournal(p)
			if err != nil {
				t.Fatalf("%s failed: %v", name, err)
			}
			defer rec.Close()
			if st, ok := rec.TargetStatus(id1); !ok || st.TargetState != TargetAborted {
				t.Fatalf("%s lost entry1: %+v %v", name, st, ok)
			}
			if rec.Usage().RetainedBytes != uint64(prefixLen) {
				t.Fatalf("%s retained=%d want=%d", name, rec.Usage().RetainedBytes, prefixLen)
			}
		})
	}
}

func TestJournalRecoverRejectsMidLogBitRot(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "midlog.vtj")
	j, err := OpenJournal(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	id1 := journalID(21)
	if _, err := j.StageTarget(journalTarget(t, id1, []byte("entry-1-payload"))); err != nil {
		t.Fatal(err)
	}
	info1, err := os.Stat(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	entry1Len := int(info1.Size())
	if _, err := j.TransitionTarget(id1, 1, TargetPrepared); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	for name, offset := range map[string]int{
		"magic":      0,
		"kind":       4,
		"length":     8,
		"header_crc": 36,
		"payload":    journalEntryHeaderBytes + 4,
		"entry_crc":  entry1Len - 1,
	} {
		t.Run(name, func(t *testing.T) {
			mutated := append([]byte(nil), original...)
			mutated[offset] ^= 0x01
			p := filepath.Join(dir, name+".vtj")
			if err := os.WriteFile(p, mutated, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenJournal(p); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("mid-log %s bit-rot err=%v, want ErrCorrupt", name, err)
			}
		})
	}
}

func TestJournalRecoverRejectsOversizedCRCValidHeaderAndExcessTail(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "base.vtj")
	j, err := OpenJournal(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	id1 := journalID(31)
	if _, err := j.StageTarget(journalTarget(t, id1, []byte("entry-1"))); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	prefix, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("crc_valid_oversized_header_at_eof", func(t *testing.T) {
		var hdr [journalEntryHeaderBytes]byte
		copy(hdr[:4], journalEntryMagic[:])
		hdr[4] = byte(journalTargetStage)
		hdr[5] = byte(TargetStaged)
		binary.LittleEndian.PutUint32(hdr[8:12], MaxTargetRecordBytes+1)
		binary.LittleEndian.PutUint64(hdr[12:20], 1)
		id2 := journalID(32)
		copy(hdr[20:36], id2[:])
		binary.LittleEndian.PutUint32(hdr[36:40], crc32.Checksum(hdr[:36], castagnoli))

		p := filepath.Join(dir, "oversized.vtj")
		buf := append(append([]byte(nil), prefix...), hdr[:]...)
		if err := os.WriteFile(p, buf, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenJournal(p); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("oversized CRC-valid header err=%v, want ErrTooLarge", err)
		}
	})

	t.Run("trailing_garbage_exceeds_max_torn_tail", func(t *testing.T) {
		p := filepath.Join(dir, "excess_garbage.vtj")
		if err := os.WriteFile(p, prefix, 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(p, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		excessSize := int64(len(prefix)) + int64(journalEntryHeaderBytes) + MaxTargetRecordBytes + 4 + (128 << 10)
		if err := f.Truncate(excessSize); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenJournal(p); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("excess trailing garbage err=%v, want ErrCorrupt", err)
		}
	})
}

func BenchmarkJournalStatus(b *testing.B) {
	path := filepath.Join(b.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		b.Fatal(err)
	}
	defer j.Close()
	id := journalID(3)
	if _, err := j.StageTarget(journalTarget(b, id, []byte("mutation"))); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, ok := j.Status(id); !ok {
			b.Fatal("missing status")
		}
	}
}

func journalIDFromUint64(n uint64) ID {
	var id ID
	binary.LittleEndian.PutUint64(id[:8], n)
	binary.LittleEndian.PutUint64(id[8:], n^0x9e3779b97f4a7c15)
	return id
}

func TestJournalGroupCommitSyncErrorPoisonsAllWaiters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	const batch2Waiters = 16
	errInjectedSync := errors.New("injected fsync failure")

	batch1Entered := make(chan struct{})
	releaseBatch1 := make(chan struct{})
	var syncCalls atomic.Int32
	var batch2WriteBytes atomic.Int64
	var lastSize atomic.Int64

	j.mu.Lock()
	j.syncHook = func(f *os.File) error {
		call := syncCalls.Add(1)
		if call == 1 {
			if info, statErr := f.Stat(); statErr == nil {
				lastSize.Store(info.Size())
			}
			close(batch1Entered)
			<-releaseBatch1
			return f.Sync()
		}
		if info, statErr := f.Stat(); statErr == nil {
			batch2WriteBytes.Store(info.Size() - lastSize.Load())
		}
		return errInjectedSync
	}
	j.mu.Unlock()

	// Start batch 1 leader and wait until it is inside Sync().
	batch1ID := journalIDFromUint64(1)
	batch1Raw := journalCoordinator(t, batch1ID)
	batch1Done := make(chan error, 1)
	go func() {
		_, stageErr := j.StageCoordinator(batch1Raw)
		batch1Done <- stageErr
	}()
	<-batch1Entered

	// Launch 16 concurrent goroutines that will all coalesce into batch 2.
	waiterIDs := make([]ID, batch2Waiters)
	waiterRaws := make([][]byte, batch2Waiters)
	for i := range batch2Waiters {
		waiterIDs[i] = journalIDFromUint64(uint64(i + 100))
		waiterRaws[i] = journalCoordinator(t, waiterIDs[i])
	}
	waiterErrs := make([]error, batch2Waiters)
	var wg sync.WaitGroup
	wg.Add(batch2Waiters)
	for i := range batch2Waiters {
		go func(idx int) {
			defer wg.Done()
			_, waiterErrs[idx] = j.StageCoordinator(waiterRaws[idx])
		}(i)
	}

	// Wait until all 16 goroutines have enqueued into j.pendingOps.
	deadline := time.Now().Add(5 * time.Second)
	for {
		j.mu.Lock()
		queued := len(j.pendingOps)
		j.mu.Unlock()
		if queued == batch2Waiters {
			break
		}
		if time.Now().After(deadline) {
			close(releaseBatch1)
			t.Fatalf("timed out waiting for %d waiters to coalesce; got %d", batch2Waiters, queued)
		}
		time.Sleep(time.Millisecond)
	}

	// Release batch 1; batch 2 will immediately flush all 16 coalesced entries
	// in a single Write + Sync and hit errInjectedSync.
	close(releaseBatch1)
	if err := <-batch1Done; err != nil {
		t.Fatalf("batch 1 failed: %v", err)
	}
	wg.Wait()

	if calls := syncCalls.Load(); calls != 2 {
		t.Fatalf("syncCalls = %d, want 2 (1 for batch1 + 1 coalesced batch2)", calls)
	}
	wantBatch2Bytes := int64(batch2Waiters) * int64(journalEncodedEntryBytes(len(waiterRaws[0])))
	if got := batch2WriteBytes.Load(); got != wantBatch2Bytes {
		t.Fatalf("batch2 combined Write size = %d, want %d", got, wantBatch2Bytes)
	}

	// Every single waiter in batch 2 must receive ErrOutcomeUnknown + errInjectedSync,
	// and none of their entries may be published in memory.
	for i, werr := range waiterErrs {
		if !errors.Is(werr, ErrOutcomeUnknown) || !errors.Is(werr, errInjectedSync) {
			t.Fatalf("waiter[%d] err = %v, want ErrOutcomeUnknown + errInjectedSync", i, werr)
		}
		if _, ok := j.CoordinatorStatus(waiterIDs[i]); ok {
			t.Fatalf("waiter[%d] was published in memory despite Sync failure", i)
		}
	}

	// Batch 1 coordinator must still be visible.
	if st, ok := j.CoordinatorStatus(batch1ID); !ok || st.CoordinatorState != CoordinatorStaging {
		t.Fatalf("batch 1 coordinator status = %+v, %v", st, ok)
	}

	// All subsequent operations (stage, transition, compact) must see the sticky poison.
	if _, err := j.StageCoordinator(journalCoordinator(t, journalIDFromUint64(999))); !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, errInjectedSync) {
		t.Fatalf("subsequent StageCoordinator err = %v, want sticky poison", err)
	}
	if _, err := j.TransitionCoordinator(batch1ID, 1, CoordinatorCommitted); !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, errInjectedSync) {
		t.Fatalf("subsequent TransitionCoordinator err = %v, want sticky poison", err)
	}
	if err := j.Compact(); !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, errInjectedSync) {
		t.Fatalf("subsequent Compact err = %v, want sticky poison", err)
	}
}

func TestJournalGroupCommitConcurrentCompactAndClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 16
	const txnsPerWorker = 12
	var committed sync.Map
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(worker int) {
			defer wg.Done()
			for k := range txnsPerWorker {
				id := journalIDFromUint64(uint64(worker*1000 + k + 1))
				raw := journalCoordinator(t, id)
				if _, err := j.StageCoordinator(raw); err != nil {
					if errors.Is(err, ErrJournalClosed) {
						return
					}
					t.Errorf("StageCoordinator(%d,%d): %v", worker, k, err)
					return
				}
				if _, err := j.TransitionCoordinator(id, 1, CoordinatorCommitted); err != nil {
					if errors.Is(err, ErrJournalClosed) {
						return
					}
					t.Errorf("TransitionCoordinator commit(%d,%d): %v", worker, k, err)
					return
				}
				if _, err := j.TransitionCoordinator(id, 2, CoordinatorRetired); err != nil {
					if errors.Is(err, ErrJournalClosed) {
						return
					}
					t.Errorf("TransitionCoordinator retire(%d,%d): %v", worker, k, err)
					return
				}
				committed.Store(id, true)
			}
		}(w)
	}

	// Concurrently compact while writers are active.
	compactDone := make(chan struct{})
	go func() {
		defer close(compactDone)
		for range 3 {
			if err := j.Compact(); err != nil && !errors.Is(err, ErrJournalClosed) {
				t.Errorf("Compact: %v", err)
				return
			}
		}
	}()

	wg.Wait()
	<-compactDone
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("reopen after concurrent group-commit + compact: %v", err)
	}
	defer reopened.Close()

	committedCount := 0
	committed.Range(func(key, _ any) bool {
		id := key.(ID)
		st, ok := reopened.CoordinatorStatus(id)
		if !ok || st.CoordinatorState != CoordinatorRetired || st.Revision != 3 {
			t.Fatalf("recovered %x = %+v, %v; want Retired rev 3", id, st, ok)
		}
		committedCount++
		return true
	})
	if committedCount != workers*txnsPerWorker {
		t.Fatalf("committedCount = %d, want %d", committedCount, workers*txnsPerWorker)
	}
}

func TestJournalGroupCommitSameIDAndOverlappingScopes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Concurrent conflicting transitions on the SAME coordinator ID.
	id := journalIDFromUint64(777)
	if _, err := j.StageCoordinator(journalCoordinator(t, id)); err != nil {
		t.Fatal(err)
	}
	var wins atomic.Int32
	var conflicts atomic.Int32
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if _, err := j.TransitionCoordinator(id, 1, CoordinatorCommitted); err == nil {
			wins.Add(1)
		} else if errors.Is(err, ErrJournalConflict) {
			conflicts.Add(1)
		} else {
			t.Errorf("unexpected commit err: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := j.TransitionCoordinator(id, 1, CoordinatorAborted); err == nil {
			wins.Add(1)
		} else if errors.Is(err, ErrJournalConflict) {
			conflicts.Add(1)
		} else {
			t.Errorf("unexpected abort err: %v", err)
		}
	}()
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != 1 {
		t.Fatalf("same-ID race: wins=%d conflicts=%d, want 1 and 1", wins.Load(), conflicts.Load())
	}

	// 2. Concurrent overlapping StageTarget scopes: exactly one must succeed,
	// the other must fail with ErrJournalBusy.
	makeScopedTarget := func(tid ID, start, end uint32) []byte {
		raw, encErr := AppendTarget(nil, TargetRecord{
			ID: tid, State: TargetStaged, Revision: 1, RoutingVersion: 9,
			AllocationGeneration: 4, OwnershipEpoch: 7,
			CoordinatorDistribution: []byte("docs"), CoordinatorShard: []byte("-40"),
			CoordinatorAllocation: 4, CoordinatorRoutingVersion: 9, CoordinatorOwnershipEpoch: 7,
			BucketBits: 8, IntentScopes: []IntentScope{{Start: start, End: end}},
			MutationDigest: journalDigest(tid[0] + 1), Mutation: []byte("m"),
		})
		if encErr != nil {
			t.Fatal(encErr)
		}
		return raw
	}
	rawA := makeScopedTarget(journalIDFromUint64(801), 0, 10)
	rawB := makeScopedTarget(journalIDFromUint64(802), 5, 15)
	var stageWins, stageBusy atomic.Int32
	wg.Add(2)
	for _, raw := range [][]byte{rawA, rawB} {
		go func(payload []byte) {
			defer wg.Done()
			if _, err := j.StageTarget(payload); err == nil {
				stageWins.Add(1)
			} else if errors.Is(err, ErrJournalBusy) {
				stageBusy.Add(1)
			} else {
				t.Errorf("unexpected StageTarget err: %v", err)
			}
		}(raw)
	}
	wg.Wait()
	if stageWins.Load() != 1 || stageBusy.Load() != 1 {
		t.Fatalf("overlapping StageTarget race: wins=%d busy=%d, want 1 and 1", stageWins.Load(), stageBusy.Load())
	}

	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopening must replay cleanly without ErrCorrupt.
	reopened, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("reopen after same-ID/scope races: %v", err)
	}
	_ = reopened.Close()
}

func TestJournalGroupCommitCloseRacesCompactAndFailingBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}

	errInjected := errors.New("injected batch1 sync error")
	batch1Entered := make(chan struct{})
	releaseBatch1 := make(chan struct{})
	var syncCalls atomic.Int32

	j.mu.Lock()
	j.syncHook = func(f *os.File) error {
		if syncCalls.Add(1) == 1 {
			close(batch1Entered)
			<-releaseBatch1
			return errInjected
		}
		return f.Sync()
	}
	j.mu.Unlock()

	// 1. Start failing batch1.
	batch1Err := make(chan error, 1)
	go func() {
		_, e := j.StageCoordinator(journalCoordinator(t, journalIDFromUint64(5001)))
		batch1Err <- e
	}()
	<-batch1Entered

	// 2. Queue 8 waiters into batch2 behind failing batch1.
	const batch2Waiters = 8
	waiterErrs := make([]error, batch2Waiters)
	var batch2WG sync.WaitGroup
	batch2WG.Add(batch2Waiters)
	for i := range batch2Waiters {
		raw := journalCoordinator(t, journalIDFromUint64(uint64(5100+i)))
		go func(idx int, payload []byte) {
			defer batch2WG.Done()
			_, waiterErrs[idx] = j.StageCoordinator(payload)
		}(i, raw)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		j.mu.Lock()
		queued := len(j.pendingOps)
		j.mu.Unlock()
		if queued == batch2Waiters {
			break
		}
		if time.Now().After(deadline) {
			close(releaseBatch1)
			t.Fatalf("timed out waiting for batch2 waiters: got %d", queued)
		}
		time.Sleep(time.Millisecond)
	}

	// 3. Concurrently invoke 2 Compact() calls and 1 Close() while batch1 is in flight.
	compactErr1 := make(chan error, 1)
	compactErr2 := make(chan error, 1)
	closeErr := make(chan error, 1)
	go func() { compactErr1 <- j.Compact() }()
	go func() { compactErr2 <- j.Compact() }()

	// Wait until Compact() has entered draining, then invoke Close().
	for {
		j.mu.Lock()
		draining := j.draining
		j.mu.Unlock()
		if draining {
			break
		}
		if time.Now().After(deadline) {
			close(releaseBatch1)
			t.Fatal("timed out waiting for Compact to enter draining")
		}
		time.Sleep(time.Millisecond)
	}
	go func() { closeErr <- j.Close() }()
	for {
		j.mu.Lock()
		closing := j.closing
		j.mu.Unlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			close(releaseBatch1)
			t.Fatal("timed out waiting for Close to enter closing")
		}
		time.Sleep(time.Millisecond)
	}

	// 4. Release batch1 and confirm clean drain without deadlock or race.
	close(releaseBatch1)

	if err := <-batch1Err; !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, errInjected) {
		t.Fatalf("batch1 err = %v, want ErrOutcomeUnknown + errInjected", err)
	}
	batch2WG.Wait()
	for i, werr := range waiterErrs {
		if !errors.Is(werr, ErrOutcomeUnknown) || !errors.Is(werr, errInjected) {
			t.Fatalf("batch2 waiter[%d] err = %v, want ErrOutcomeUnknown + errInjected", i, werr)
		}
	}
	if calls := syncCalls.Load(); calls != 1 {
		t.Fatalf("syncCalls = %d, want 1 (batch2 must not write after batch1 poisoned sticky)", calls)
	}
	if err := <-closeErr; err != nil {
		t.Fatalf("Close err = %v", err)
	}
	for idx, ch := range []chan error{compactErr1, compactErr2} {
		if err := <-ch; !errors.Is(err, ErrJournalClosed) {
			t.Fatalf("Compact[%d] err = %v, want ErrJournalClosed", idx, err)
		}
	}
}

func TestJournalGroupCommitConcurrentManifestNearLimit(t *testing.T) {
	descriptor, pages := buildManifest(t, 16)
	pageLen := uint64(len(pages[0]))
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	const numCoords = 6
	coordIDs := make([]ID, numCoords)
	for i := range numCoords {
		coordIDs[i] = journalIDFromUint64(uint64(6000 + i))
		raw, encErr := AppendManifestCoordinator(nil, ManifestCoordinatorRecord{
			ID: coordIDs[i], State: CoordinatorStaging, Revision: 1,
			CatalogGeneration: 11, RecoveryLease: 99, Manifest: descriptor,
		})
		if encErr != nil {
			t.Fatal(encErr)
		}
		if _, err := j.StageManifestCoordinator(raw); err != nil {
			t.Fatal(err)
		}
	}

	// Leave room for exactly 2 manifest pages out of 6 concurrent callers.
	j.mu.Lock()
	j.manifestBytes = MaxActiveManifestBytes - 2*pageLen
	j.mu.Unlock()

	var okCount, tooLargeCount atomic.Int32
	var wg sync.WaitGroup
	wg.Add(numCoords)
	for i := range numCoords {
		go func(id ID) {
			defer wg.Done()
			targets := make([]TransactionTargetRef, MaxManifestPageTargets)
			identities := make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
			_, stageErr := j.StageManifestSegment(id, pages[0], targets, identities)
			if stageErr == nil {
				okCount.Add(1)
			} else if errors.Is(stageErr, ErrTooLarge) {
				tooLargeCount.Add(1)
			} else {
				t.Errorf("StageManifestSegment(%x): unexpected err %v", id, stageErr)
			}
		}(coordIDs[i])
	}
	wg.Wait()

	if okCount.Load() != 2 || tooLargeCount.Load() != numCoords-2 {
		t.Fatalf("ok=%d tooLarge=%d, want 2 and %d", okCount.Load(), tooLargeCount.Load(), numCoords-2)
	}
	if usage := j.Usage(); usage.ActiveManifestBytes != MaxActiveManifestBytes {
		t.Fatalf("ActiveManifestBytes = %d, want exact ceiling %d", usage.ActiveManifestBytes, MaxActiveManifestBytes)
	}
}

func TestJournalGroupCommitBatchSizeCapPreservesTornTailBound(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Two 10 MiB targets together (~20 MiB) exceed maxGroupCommitBatchBytes (~16 MiB),
	// so they must never coalesce into a single Write larger than isTornEOFTail's bound.
	makeLargeTarget := func(id ID, scopeStart uint32) []byte {
		mutation := make([]byte, 10<<20)
		mutation[0] = id[0]
		raw, encErr := AppendTarget(nil, TargetRecord{
			ID: id, State: TargetStaged, Revision: 1, RoutingVersion: 9,
			AllocationGeneration: 4, OwnershipEpoch: 7,
			CoordinatorDistribution: []byte("docs"), CoordinatorShard: []byte("-40"),
			CoordinatorAllocation: 4, CoordinatorRoutingVersion: 9, CoordinatorOwnershipEpoch: 7,
			BucketBits: 8, IntentScopes: []IntentScope{{Start: scopeStart, End: scopeStart + 1}},
			MutationDigest: journalDigest(id[0] + 1), Mutation: mutation,
		})
		if encErr != nil {
			t.Fatal(encErr)
		}
		return raw
	}

	raw1 := makeLargeTarget(journalIDFromUint64(7001), 0)
	raw2 := makeLargeTarget(journalIDFromUint64(7002), 1)
	raw3 := makeLargeTarget(journalIDFromUint64(7003), 2)

	batch1Entered := make(chan struct{})
	releaseBatch1 := make(chan struct{})
	var syncCalls atomic.Int32
	var maxWriteSize atomic.Int64
	var lastSize atomic.Int64

	j.mu.Lock()
	j.syncHook = func(f *os.File) error {
		call := syncCalls.Add(1)
		if info, statErr := f.Stat(); statErr == nil {
			prev := lastSize.Swap(info.Size())
			delta := info.Size() - prev
			for {
				cur := maxWriteSize.Load()
				if delta <= cur || maxWriteSize.CompareAndSwap(cur, delta) {
					break
				}
			}
		}
		if call == 1 {
			close(batch1Entered)
			<-releaseBatch1
		}
		return f.Sync()
	}
	j.mu.Unlock()

	done1 := make(chan error, 1)
	go func() {
		_, e := j.StageTarget(raw1)
		done1 <- e
	}()
	<-batch1Entered

	// While batch1 is flushing, launch two 10 MiB targets concurrently.
	var wg sync.WaitGroup
	wg.Add(2)
	for _, raw := range [][]byte{raw2, raw3} {
		go func(payload []byte) {
			defer wg.Done()
			if _, e := j.StageTarget(payload); e != nil {
				t.Errorf("StageTarget: %v", e)
			}
		}(raw)
	}

	// Wait until one of the 10 MiB targets is queued in pendingOps.
	deadline := time.Now().Add(5 * time.Second)
	for {
		j.mu.Lock()
		queued := len(j.pendingOps)
		j.mu.Unlock()
		if queued >= 1 {
			break
		}
		if time.Now().After(deadline) {
			close(releaseBatch1)
			t.Fatal("timed out waiting for large target to enqueue")
		}
		time.Sleep(time.Millisecond)
	}
	close(releaseBatch1)
	if err := <-done1; err != nil {
		t.Fatalf("raw1: %v", err)
	}
	wg.Wait()

	if calls := syncCalls.Load(); calls != 3 {
		t.Fatalf("syncCalls = %d, want 3 (each 10 MiB target must stay within maxGroupCommitBatchBytes)", calls)
	}
	if got := uint64(maxWriteSize.Load()); got > maxGroupCommitBatchBytes {
		t.Fatalf("max single Write size = %d > maxGroupCommitBatchBytes (%d)", got, maxGroupCommitBatchBytes)
	}
}

func BenchmarkJournalConcurrentGroupCommit(b *testing.B) {
	run := func(b *testing.B, workers int) {
		path := filepath.Join(b.TempDir(), "bench.vtj")
		j, err := OpenJournal(path)
		if err != nil {
			b.Fatal(err)
		}
		defer j.Close()

		var syncCount atomic.Int64
		j.mu.Lock()
		j.syncHook = func(f *os.File) error {
			syncCount.Add(1)
			return f.Sync()
		}
		j.mu.Unlock()

		// AbortTarget on a fresh ID (fence tombstone) is a 44-byte zero-payload
		// durable append, isolating journal group-commit IOPS and encode-buffer reuse.
		var seq atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		if workers == 1 {
			for range b.N {
				id := journalIDFromUint64(seq.Add(1))
				if _, err := j.AbortTarget(id, 1); err != nil {
					b.Fatal(err)
				}
			}
		} else {
			var remaining atomic.Int64
			remaining.Store(int64(b.N))
			var wg sync.WaitGroup
			wg.Add(workers)
			for range workers {
				go func() {
					defer wg.Done()
					for remaining.Add(-1) >= 0 {
						id := journalIDFromUint64(seq.Add(1))
						if _, err := j.AbortTarget(id, 1); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
		}
		b.StopTimer()
		if syncs := syncCount.Load(); syncs > 0 {
			b.ReportMetric(float64(b.N)/float64(syncs), "ops/fsync")
		}
	}

	b.Run("SingleGoroutine", func(b *testing.B) { run(b, 1) })
	b.Run("Concurrent16", func(b *testing.B) { run(b, 16) })
}
