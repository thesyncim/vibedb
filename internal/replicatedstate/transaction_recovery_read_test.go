package replicatedstate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestTransactionRecoveryReadRequestGrammarAndBounds(t *testing.T) {
	id := transactionCodecID(211)
	valid := []TransactionRecoveryReadRequest{
		{Kind: TransactionRecoveryLookupCoordinator, ID: id, MinimumApplied: 1, MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes},
		{Kind: TransactionRecoveryLookupTarget, ID: id, MinimumApplied: 1, MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes},
		{Kind: TransactionRecoveryReadManifestPage, ID: id, ManifestPage: 7, MinimumApplied: 1, MaxRows: 1, MaxBytes: MaxTransactionRecoveryReadBytes},
		{Kind: TransactionRecoveryScanCoordinator, MinimumApplied: 1, MaxRows: MaxTransactionRecoveryScanRows, MaxBytes: MaxTransactionRecoveryScanBytes},
	}
	for index, request := range valid {
		if err := ValidateTransactionRecoveryReadRequest(request); err != nil {
			t.Fatalf("valid request %d: %v", index, err)
		}
	}
	invalid := []TransactionRecoveryReadRequest{
		{},
		{Kind: TransactionRecoveryLookupCoordinator, ID: id, MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes},
		{Kind: TransactionRecoveryLookupCoordinator, MinimumApplied: 1, MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes},
		{Kind: TransactionRecoveryLookupTarget, ID: id, MinimumApplied: 1, MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes + 1},
		{Kind: TransactionRecoveryReadManifestPage, ID: id, MinimumApplied: 1, MaxRows: 1, MaxBytes: MaxTransactionRecoveryReadBytes + 1},
		{Kind: TransactionRecoveryLookupCoordinator, ID: id, MinimumApplied: 1, MaxRows: 1, MaxBytes: MaxTransactionRecoveryReadBytes + 1},
		{Kind: TransactionRecoveryScanCoordinator, MinimumApplied: 1, MaxRows: MaxTransactionRecoveryScanRows + 1, MaxBytes: MaxTransactionRecoveryScanBytes},
		{Kind: TransactionRecoveryScanCoordinator, MinimumApplied: 1, MaxRows: 1, MaxBytes: MaxTransactionRecoveryScanBytes + 1},
	}
	for index, request := range invalid {
		if err := ValidateTransactionRecoveryReadRequest(request); !errors.Is(err, ErrTransactionRecoveryRead) {
			t.Fatalf("invalid request %d error=%v", index, err)
		}
	}
	if allocations := testing.AllocsPerRun(1000, func() {
		if err := ValidateTransactionRecoveryReadRequest(valid[3]); err != nil {
			panic(err)
		}
	}); allocations != 0 {
		t.Fatalf("request validation allocations=%v", allocations)
	}
	if TransactionRecoverySummaryBytes != 162 || MaxTransactionRecoveryScanBytes != 41472 ||
		MaxTransactionRecoveryReadBytes != 985366 {
		t.Fatalf("recovery byte bounds summary=%d scan=%d read=%d",
			TransactionRecoverySummaryBytes, MaxTransactionRecoveryScanBytes,
			MaxTransactionRecoveryReadBytes)
	}
}

func TestTransactionRecoveryReadInlineTargetAndExclusiveScan(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, fixture.machine, 2, commandValue(fixture.binding, 1))
	coordinatorID := transactionCodecID(212)
	targetID := coordinatorID
	mutation := replication.Mutation{
		Kind: replication.MutationPut, Key: []byte{1, 2}, Value: []byte(`{"n":3}`),
	}
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{mutation}}}
	beginControl := fusedLocalBeginControl(
		t, fixture.binding, fixture.machine.manifestDigest, coordinatorID, batches,
	)
	coordinatorPayload := beginControl.Payload
	applyTransactionCommand(t, fixture.machine, 3, transactionCompletionCommand(
		t, fixture.binding, beginControl, batches,
	))

	records := make([]TransactionRecoveryRecord, 0, MaxTransactionRecoveryScanRows)
	payload := make([]byte, 0, MaxTransactionRecoveryPayloadArenaBytes)
	coordinator, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupCoordinator, ID: coordinatorID, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: uint32(TransactionRecoverySummaryBytes + len(coordinatorPayload)),
	}, records, payload)
	if err != nil || !coordinator.Complete || len(coordinator.Records) != 1 ||
		coordinator.Records[0].ID != coordinatorID ||
		!bytes.Equal(coordinator.Records[0].Payload, coordinatorPayload) || coordinator.Fence.Applied < 3 {
		t.Fatalf("coordinator recovery=%+v err=%v", coordinator, err)
	}
	if _, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryReadManifestPage, ID: coordinatorID, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: MaxTransactionRecoveryReadBytes,
	}, records, payload); !errors.Is(err, ErrTransactionRecoveryRead) {
		t.Fatalf("inline manifest-page error=%v", err)
	}
	target, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupTarget, ID: targetID, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, nil)
	if err != nil || len(target.Records) != 1 || target.Records[0].ID != targetID ||
		target.Records[0].Role != distributedtxn.ReplicatedRoleTarget ||
		len(target.Records[0].Payload) != 0 {
		t.Fatalf("participant recovery=%+v err=%v", target, err)
	}
	if allocations := testing.AllocsPerRun(100, func() {
		result, readErr := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
			Kind: TransactionRecoveryLookupTarget, ID: targetID, MinimumApplied: 3,
			MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
		}, records, nil)
		if readErr != nil || len(result.Records) != 1 {
			panic(readErr)
		}
	}); allocations > 1 && !(raceDetectorEnabled && allocations <= 3) {
		t.Fatalf("participant recovery allocations=%v", allocations)
	}
	first, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryScanCoordinator, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, nil)
	if err != nil || first.Complete || len(first.Records) != 1 || first.Records[0].ID != coordinatorID {
		t.Fatalf("first scan=%+v err=%v", first, err)
	}
	second, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryScanCoordinator, ID: first.Records[0].ID, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, nil)
	if err != nil || !second.Complete || len(second.Records) != 0 {
		t.Fatalf("continued scan=%+v err=%v", second, err)
	}
	if _, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupCoordinator, ID: coordinatorID, MinimumApplied: 5,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, payload); !errors.Is(err, ErrReadBehind) {
		t.Fatalf("minimum-applied error=%v", err)
	}
	if _, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupCoordinator, ID: coordinatorID, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, payload); !errors.Is(err, ErrReadBufferBound) {
		t.Fatalf("response byte bound error=%v", err)
	}
	if _, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupTarget, ID: transactionCodecID(250), MinimumApplied: 3,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, nil); err != nil {
		t.Fatalf("missing participant lookup error=%v", err)
	}
}

func TestTransactionRecoveryReadReturnsExactTargetCancellationWitness(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	id := transactionCodecID(253)
	mutationDigest := distributedtxn.Digest{9}
	fence := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role:        distributedtxn.ReplicatedRoleTarget,
		Operation:   distributedtxn.ReplicatedAbortReleaseTarget,
		ID:          id,
		PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
			CoordinatorAllocation:       fixture.binding.AllocationGeneration,
			MutationDigest:              mutationDigest,
			TargetOrdinal:               4096,
		},
	}, nil)
	applyTransactionCommand(t, fixture.machine, 2, fence)
	records := make([]TransactionRecoveryRecord, 0, 1)
	result, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupTarget, ID: id, MinimumApplied: 2,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, nil)
	if err != nil || len(result.Records) != 1 {
		t.Fatalf("cancellation recovery=%+v err=%v", result, err)
	}
	record := result.Records[0]
	if record.ID != id || record.Role != distributedtxn.ReplicatedRoleTarget ||
		distributedtxn.TargetState(record.State) != distributedtxn.TargetReleased ||
		record.Revision != 1 || record.PayloadCount != 0 || !record.CancellationWitness ||
		record.TargetOrdinal != 4096 || record.MutationDigest != mutationDigest ||
		record.AffectedRowsValid || record.AffectedRows != 0 || len(record.Payload) != 0 {
		t.Fatalf("cancellation recovery record=%+v", record)
	}
}

func TestTransactionRecoveryReadManifestBeyondInlineTargetLimit(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, fixture.machine, 2, commandValue(fixture.binding, 1))
	id := transactionCodecID(213)
	batches := []replication.RelationMutationBatch{{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte{1, 3}, Value: []byte(`{"n":4}`),
		}},
	}}
	mutationDigest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	pageScratch := make([]byte, distributedtxn.ManifestSegmentBytes)
	var pageZero []byte
	builder, err := distributedtxn.NewManifestBuilder(pageScratch, func(segment distributedtxn.ManifestSegment) error {
		if segment.Index == 0 {
			pageZero = bytes.Clone(segment.Raw)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < distributedtxn.MaxInlineTargets; index++ {
		var digest distributedtxn.Digest
		digest[0] = byte(index + 1)
		if err := builder.Append(distributedtxn.TransactionTargetRef{
			Distribution: []byte{1}, Shard: []byte{byte(index + 1)},
			RoutingVersion: 1, AllocationGeneration: 1, OwnershipEpoch: 1,
			AuthorityWitness: distributedtxn.AuthorityWitness(digest[:16]),
			MutationDigest:   digest, State: distributedtxn.TargetStaged,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := builder.Append(distributedtxn.TransactionTargetRef{
		Distribution:         []byte(fixture.binding.Distribution),
		Shard:                []byte(fixture.binding.Shard),
		RoutingVersion:       fixture.binding.RoutingVersion,
		AllocationGeneration: fixture.binding.AllocationGeneration,
		OwnershipEpoch:       fixture.binding.OwnershipEpoch,
		AuthorityWitness:     transactionRouteAuthorityWitness(fixture.binding, fixture.machine.manifestDigest),
		MutationDigest:       mutationDigest, State: distributedtxn.TargetStaged,
	}); err != nil {
		t.Fatal(err)
	}
	descriptor, err := builder.Seal()
	if err != nil || descriptor.TargetCount != distributedtxn.MaxInlineTargets+1 || len(pageZero) == 0 {
		t.Fatalf("manifest descriptor=%+v page=%d err=%v", descriptor, len(pageZero), err)
	}
	coordinator, err := distributedtxn.AppendManifestCoordinator(nil, distributedtxn.ManifestCoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
		CatalogGeneration: 1, RecoveryDeadline: 2, Manifest: descriptor,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := append(coordinator, pageZero...)
	command := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role:      distributedtxn.ReplicatedRoleCoordinator,
		Operation: distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		ID:        id, PayloadKind: distributedtxn.ReplicatedPayloadManifestCoordinator, Payload: start,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
			CoordinatorAllocation:       fixture.binding.AllocationGeneration,
			BucketBits:                  8, IntentScopes: []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest: mutationDigest, TargetOrdinal: distributedtxn.MaxInlineTargets,
		},
	}, batches)
	applyTransactionCommand(t, fixture.machine, 3, command)
	records := make([]TransactionRecoveryRecord, 0, 1)
	payload := make([]byte, 0, MaxTransactionRecoveryPayloadArenaBytes)
	result, err := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryReadManifestPage, ID: id, ManifestPage: 0, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: MaxTransactionRecoveryReadBytes,
	}, records, payload)
	if err != nil || len(result.Records) != 1 ||
		result.Records[0].PayloadCount != distributedtxn.MaxInlineTargets+1 ||
		!bytes.Equal(result.Records[0].Payload, pageZero) {
		t.Fatalf("manifest page recovery=%+v err=%v", result, err)
	}
}

func TestTransactionRecoveryReadFusedInitialManifestPacks(t *testing.T) {
	for _, pageCount := range []int{1, 2, distributedtxn.MaxManifestSegmentsPerCommand, distributedtxn.MaxManifestSegmentsPerCommand + 1} {
		t.Run("pages_"+strconv.Itoa(pageCount), func(t *testing.T) {
			fixture := newMachineFixture(t)
			if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
				t.Fatal(err)
			}
			applySessionOpen(t, fixture.machine, 2, commandValue(fixture.binding, 1))
			id := transactionCodecID(byte(214 + pageCount))
			mutation := replication.Mutation{
				Kind: replication.MutationPut, Key: []byte{byte(pageCount), 0x91},
				Value: []byte(`{"packed":true}`),
			}
			batches := []replication.RelationMutationBatch{{
				Relation: 1, Mutations: []replication.Mutation{mutation},
			}}
			mutationDigest, err := replication.TransactionMutationDigest(batches)
			if err != nil {
				t.Fatal(err)
			}

			pageArena := make([]byte, distributedtxn.ManifestSegmentBytes)
			pages := make([][]byte, 0, pageCount)
			builder, err := distributedtxn.NewManifestBuilder(
				pageArena,
				func(segment distributedtxn.ManifestSegment) error {
					pages = append(pages, bytes.Clone(segment.Raw))
					return nil
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			targetOrdinal := uint64(0)
			for len(pages) < pageCount-1 {
				var shard [16]byte
				for index := range shard {
					shard[index] = '0'
				}
				value := targetOrdinal
				const hex = "0123456789abcdef"
				for index := len(shard) - 1; index >= 0; index-- {
					shard[index] = hex[value&15]
					value >>= 4
				}
				var digest distributedtxn.Digest
				binary.LittleEndian.PutUint64(digest[:8], targetOrdinal+1)
				if err := builder.Append(distributedtxn.TransactionTargetRef{
					Distribution: []byte(fixture.binding.Distribution), Shard: shard[:],
					RoutingVersion: 1, AllocationGeneration: 1, OwnershipEpoch: 1,
					AuthorityWitness: distributedtxn.AuthorityWitness(digest[:16]),
					MutationDigest:   digest, State: distributedtxn.TargetStaged,
				}); err != nil {
					t.Fatalf("append filler participant %d: %v", targetOrdinal, err)
				}
				targetOrdinal++
			}
			if targetOrdinal > uint64(^uint32(0)) {
				t.Fatal("test manifest ordinal exceeded wire bound")
			}
			if err := builder.Append(distributedtxn.TransactionTargetRef{
				Distribution:         []byte(fixture.binding.Distribution),
				Shard:                []byte(fixture.binding.Shard),
				RoutingVersion:       fixture.binding.RoutingVersion,
				AllocationGeneration: fixture.binding.AllocationGeneration,
				OwnershipEpoch:       fixture.binding.OwnershipEpoch,
				AuthorityWitness:     transactionRouteAuthorityWitness(fixture.binding, fixture.machine.manifestDigest),
				MutationDigest:       mutationDigest, State: distributedtxn.TargetStaged,
			}); err != nil {
				t.Fatal(err)
			}
			descriptor, err := builder.Seal()
			if err != nil || len(pages) != pageCount ||
				descriptor.SegmentCount != uint32(pageCount) {
				t.Fatalf("seal pages=%d descriptor=%+v err=%v", len(pages), descriptor, err)
			}
			coordinator, err := distributedtxn.AppendManifestCoordinator(
				nil,
				distributedtxn.ManifestCoordinatorRecord{
					ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
					CatalogGeneration: fixture.binding.SchemaGeneration,
					RecoveryDeadline:  1, Manifest: descriptor,
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			start := bytes.Clone(coordinator)
			initialCount := min(pageCount, distributedtxn.MaxManifestSegmentsPerCommand)
			for _, page := range pages[:initialCount] {
				start = append(start, page...)
			}
			command := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
				Role:      distributedtxn.ReplicatedRoleCoordinator,
				Operation: distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
				ID:        id, PayloadKind: distributedtxn.ReplicatedPayloadManifestCoordinator,
				Payload: start,
				Target: distributedtxn.TransactionTargetStage{
					CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
					CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
					CoordinatorAllocation:       fixture.binding.AllocationGeneration,
					BucketBits:                  8, IntentScopes: []distributedtxn.IntentScope{{Start: 0, End: 256}},
					MutationDigest: mutationDigest, TargetOrdinal: uint32(targetOrdinal),
				},
			}, batches)
			applyTransactionCommand(t, fixture.machine, 3, command)
			assertTransactionManifestSnapshotAndReopen(t, fixture)
			nextApplied := uint64(4)
			if initialCount != pageCount {
				appendCommand := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
					Role:      distributedtxn.ReplicatedRoleCoordinator,
					Operation: distributedtxn.ReplicatedAppendManifestSegments, ID: id,
					ExpectedRevision: uint64(initialCount),
					PayloadKind:      distributedtxn.ReplicatedPayloadManifestSegments,
					Payload:          appendManifestPageBytes(nil, pages[initialCount:]),
				}, nil)
				applyTransactionCommand(t, fixture.machine, nextApplied, appendCommand)
				nextApplied++
				assertTransactionManifestSnapshotAndReopen(t, fixture)
			}

			records := make([]TransactionRecoveryRecord, 0, 1)
			payload := make([]byte, 0, MaxTransactionRecoveryPayloadArenaBytes)
			lookup, err := fixture.machine.TransactionRecoveryReadInto(
				TransactionRecoveryReadRequest{
					Kind: TransactionRecoveryLookupCoordinator, ID: id, MinimumApplied: 3,
					MaxRows: 1, MaxBytes: uint32(TransactionRecoverySummaryBytes + len(coordinator)),
				},
				records, payload,
			)
			if err != nil || len(lookup.Records) != 1 ||
				!bytes.Equal(lookup.Records[0].Payload, coordinator) {
				t.Fatalf("coordinator recovery=%+v err=%v", lookup, err)
			}
			for pageIndex, want := range pages {
				result, readErr := fixture.machine.TransactionRecoveryReadInto(
					TransactionRecoveryReadRequest{
						Kind: TransactionRecoveryReadManifestPage, ID: id,
						ManifestPage: uint32(pageIndex), MinimumApplied: 3,
						MaxRows: 1, MaxBytes: MaxTransactionRecoveryReadBytes,
					},
					records, payload,
				)
				if readErr != nil || len(result.Records) != 1 ||
					!bytes.Equal(result.Records[0].Payload, want) {
					t.Fatalf("page %d recovery=%+v err=%v", pageIndex, result, readErr)
				}
			}
			commit := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
				Role:      distributedtxn.ReplicatedRoleCoordinator,
				Operation: distributedtxn.ReplicatedCommitCoordinator, ID: id,
				ExpectedRevision: uint64(pageCount), PayloadKind: distributedtxn.ReplicatedPayloadNone,
			}, nil)
			applyTransactionCommand(t, fixture.machine, nextApplied, commit)
			assertTransactionManifestSnapshotAndReopen(t, fixture)
			if pageCount == 2 || pageCount == distributedtxn.MaxManifestSegmentsPerCommand+1 {
				assertManifestCreationCorruptionRejected(t, fixture, id, coordinator, pages)
				assertTransactionManifestSnapshotAndReopen(t, fixture)
			}
		})
	}
}

func assertTransactionManifestSnapshotAndReopen(t testing.TB, fixture machineFixture) {
	t.Helper()
	// Live replica health and WAL/snapshot artifact cuts use this same scanner;
	// a valid manifest must neither poison the running machine nor block reopen.
	snapshot, err := fixture.machine.Snapshot()
	if err != nil {
		t.Fatalf("snapshot manifest: %v", err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(fixture.binding, fixture.bootstrap, fixture.system,
		UserTable{Name: "docs", Target: fixture.user}, fixture.log, fixture.machine.options)
	if err != nil {
		t.Fatalf("reopen manifest: %v", err)
	}
	if reopened.state.Applied != fixture.machine.state.Applied ||
		uint64(len(reopened.transactionIntents)) != fixture.machine.state.TransactionIntentRows {
		t.Fatal("reopen lost applied index or transaction intents")
	}
}

func TestTransactionRecoveryReadFailsClosedOnCorruptPayload(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, fixture.machine, 2, commandValue(fixture.binding, 1))
	id := transactionCodecID(3)
	batches := []replication.RelationMutationBatch{{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte{1, 4}, Value: []byte(`{"n":5}`),
		}},
	}}
	beginControl := fusedLocalBeginControl(
		t, fixture.binding, fixture.machine.manifestDigest, id, batches,
	)
	coordinatorPayload := beginControl.Payload
	applyTransactionCommand(t, fixture.machine, 3, transactionCompletionCommand(
		t, fixture.binding, beginControl, batches,
	))
	key, _ := TransactionCoordinatorPayloadStorageKey(id)
	row, found, err := fixture.system.Table.AppendRaw(nil, key[:])
	if err != nil || !found {
		t.Fatalf("payload row found=%v err=%v", found, err)
	}
	row[len(row)-1] ^= 1
	if _, err := fixture.system.Table.Put(key[:], row); err != nil {
		t.Fatal(err)
	}
	records := make([]TransactionRecoveryRecord, 0, 1)
	payload := make([]byte, 0, MaxTransactionRecoveryPayloadArenaBytes)
	_, err = fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupCoordinator, ID: id, MinimumApplied: 3,
		MaxRows: 1, MaxBytes: uint32(TransactionRecoverySummaryBytes + len(coordinatorPayload)),
	}, records, payload)
	if !errors.Is(err, ErrTransactionStateCorrupt) {
		t.Fatalf("corrupt coordinator payload error=%v", err)
	}
	if _, nextErr := fixture.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupTarget, ID: transactionCodecID(251), MinimumApplied: 3,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, nil); nextErr == nil {
		t.Fatal("corrupt recovery read did not poison machine")
	}
}
