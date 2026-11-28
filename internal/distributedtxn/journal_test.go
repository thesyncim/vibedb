package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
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
		RecoveryDeadline: 3,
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

func TestJournalCoordinatorRecoveryPulseIsDurableBoundedAndRevisionNeutral(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transactions.vtj")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	id := journalID(91)
	if _, err = j.StageCoordinator(journalCoordinator(t, id)); err != nil {
		t.Fatal(err)
	}
	initialReserve := j.Usage().ControlReserveBytes
	for pulse := uint8(1); pulse <= 3; pulse++ {
		status, pulseErr := j.PulseCoordinator(id, 1, pulse)
		if pulseErr != nil || status.Revision != 1 || status.RecoveryPulse != pulse ||
			status.CoordinatorState != CoordinatorStaging {
			t.Fatalf("pulse %d status=%+v err=%v", pulse, status, pulseErr)
		}
		duplicate, duplicateErr := j.PulseCoordinator(id, 1, pulse)
		if duplicateErr != nil || duplicate != status {
			t.Fatalf("duplicate pulse %d status=%+v err=%v", pulse, duplicate, duplicateErr)
		}
		wantReserve := initialReserve - uint64(pulse)*uint64(journalEntryHeaderBytes+4)
		if got := j.Usage().ControlReserveBytes; got != wantReserve {
			t.Fatalf("pulse %d reserve=%d want=%d", pulse, got, wantReserve)
		}
	}
	if _, err = j.PulseCoordinator(id, 1, 4); !errors.Is(err, ErrJournalConflict) {
		t.Fatalf("pulse beyond immutable limit err=%v", err)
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
	if !found || status.Revision != 1 || status.RecoveryPulse != 3 ||
		status.CoordinatorState != CoordinatorStaging {
		t.Fatalf("reopened pulse status=%+v found=%v", status, found)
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
		CatalogGeneration: 9, RecoveryDeadline: 3, Manifest: descriptor,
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
		CatalogGeneration: 9, RecoveryDeadline: 3, Manifest: descriptor,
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
