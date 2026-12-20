package replicatedstate

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestNormalEntryHasherZeroAllocParity(t *testing.T) {
	meta := normalMeta(42)
	payload := []byte("replicatedstate-normal-entry-digest-payload")
	want := normalEntryDigest(meta, payload)
	var hasher normalEntryHasher
	if got := hasher.sum(meta, payload); got != want {
		t.Fatalf("normalEntryHasher.sum = %x, want %x", got, want)
	}
	if !raceDetectorEnabled {
		allocs := testing.AllocsPerRun(50, func() {
			if got := hasher.sum(meta, payload); got != want {
				t.Fatalf("parity mismatch: %x != %x", got, want)
			}
		})
		if allocs != 0 {
			t.Fatalf("normalEntryHasher.sum allocs = %.2f, want 0", allocs)
		}
	}
}

func TestNormalBatchWorkspaceTransactionScratchReleaseAndCap(t *testing.T) {
	ws := new(normalBatchWorkspace)
	ws.excluded = make(map[[transactionControlStorageKeyBytes]byte]struct{}, 8)
	var key [transactionControlStorageKeyBytes]byte
	key[0] = transactionControlPrefix
	ws.excluded[key] = struct{}{}
	ws.controlArena = append(ws.controlArena, key[:]...)
	ws.controlUpdates = append(ws.controlUpdates, transactionRowMutation{
		key:   ws.controlArena[:transactionControlStorageKeyBytes],
		value: ws.controlArena[:transactionControlStorageKeyBytes],
	})
	_ = ws.ensureCommandScopes()
	_ = ws.ensureControlScopes()

	// Warm bounded scratch must be cleared (no live entries/pointers) and retained.
	ws.release()
	if ws.excluded == nil || len(ws.excluded) != 0 {
		t.Fatalf("warm excluded map not cleared/retained: nil=%v len=%d", ws.excluded == nil, len(ws.excluded))
	}
	if len(ws.controlUpdates) != 0 || cap(ws.controlUpdates) == 0 {
		t.Fatalf("warm controlUpdates not reset/retained: len=%d cap=%d", len(ws.controlUpdates), cap(ws.controlUpdates))
	}
	for i, row := range ws.controlUpdates[:cap(ws.controlUpdates)] {
		if row.key != nil || row.value != nil {
			t.Fatalf("controlUpdates[%d] retained pointer after release", i)
		}
	}
	if len(ws.controlArena) != 0 || cap(ws.controlArena) == 0 {
		t.Fatalf("warm controlArena not reset/retained: len=%d cap=%d", len(ws.controlArena), cap(ws.controlArena))
	}
	if len(ws.commandScopes) != 0 || cap(ws.commandScopes) != distributedtxn.MaxIntentScopes ||
		len(ws.controlScopes) != 0 || cap(ws.controlScopes) != distributedtxn.MaxIntentScopes {
		t.Fatalf("warm scope scratch not reset/retained: cmd=%d/%d ctrl=%d/%d",
			len(ws.commandScopes), cap(ws.commandScopes), len(ws.controlScopes), cap(ws.controlScopes))
	}

	// Oversized scratch must be dropped so cold large batches cannot pin memory.
	for i := 0; i <= maxNormalBatchRetainedOverlayEntries; i++ {
		var k [transactionControlStorageKeyBytes]byte
		k[0] = transactionControlPrefix
		k[1] = byte(i)
		k[2] = byte(i >> 8)
		ws.excluded[k] = struct{}{}
	}
	ws.controlUpdates = make([]transactionRowMutation, 1, maxNormalBatchRetainedOverlayEntries+1)
	ws.controlArena = make([]byte, 1, maxNormalBatchRetainedBufferBytes+1)
	ws.release()
	if ws.excluded != nil || ws.controlUpdates != nil || ws.controlArena != nil {
		t.Fatalf("oversized transaction workspace scratch retained: excl=%v updates=%d arena=%d",
			ws.excluded != nil, cap(ws.controlUpdates), cap(ws.controlArena))
	}
}

func TestApplyNormalBatchZeroAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("allocation gate runs without -race")
	}

	// 1. Replicatedstate planning, ConfState cache reuse, normalEntryHasher,
	//    workspace controlArena/controlUpdates/excluded reuse, state envelope
	//    encoding, and retiredTransactionControls tracking must perform 0 allocs/op.
	t.Run("replicatedstate-tx-and-session-planning-zero-allocs", func(t *testing.T) {
		const count = 8
		fixture := newNormalBatchFixtureWithSystemDocuments(t, MaxDistinctMutations, 8, 3*count+4)
		if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
			t.Fatal(err)
		}
		// Seed 8 single-target transactions so their control records already exist
		// (we then advance ExpectedRevision = 2 in the warm planning loop).
		txIDs := make([]distributedtxn.ID, count)
		seedCmds := make([][]byte, count)
		nextCmds := make([][]byte, count)
		for i := range count {
			txIDs[i] = transactionCodecID(byte(90 + i))
			batches := []replication.RelationMutationBatch{{
				Relation: 1,
				Mutations: []replication.Mutation{{
					Kind:  replication.MutationPut,
					Key:   []byte{0, 'z', byte(i), 0xff},
					Value: []byte{'{', '"', 'n', '"', ':', byte('0' + i), '}'},
				}},
			}}
			digest, err := replication.TransactionMutationDigest(batches)
			if err != nil {
				t.Fatal(err)
			}
			makeCmd := func(rev uint64) []byte {
				return transactionCompletionCommand(t, fixture.binding,
					distributedtxn.ReplicatedCommand{
						Role:             distributedtxn.ReplicatedRoleTarget,
						Operation:        distributedtxn.ReplicatedApplySingleTarget,
						ID:               txIDs[i],
						ExpectedRevision: rev,
						PayloadKind:      distributedtxn.ReplicatedPayloadTargetStage,
						Target: distributedtxn.TransactionTargetStage{
							CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
							CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
							CoordinatorAllocation:       fixture.binding.AllocationGeneration,
							BucketBits:                  8,
							IntentScopes:                []distributedtxn.IntentScope{{Start: uint32(i), End: uint32(i + 1)}},
							MutationDigest:              digest,
						},
					}, batches,
				)
			}
			seedCmds[i] = makeCmd(1)
			nextCmds[i] = makeCmd(2)
		}
		seedEntries := normalBatchEntries(2, seedCmds...)
		var completions raftmodel.NormalApplyBatchCompletions
		if applied, _, err := fixture.machine.ApplyNormalBatchWithCompletions(
			seedEntries, normalBatchWitnesses(seedEntries), &completions,
		); err != nil || applied != count {
			t.Fatalf("seed tx batch = %d, %v", applied, err)
		}

		// Warm one workspace owned directly (avoiding sync.Pool GC eviction during AllocsPerRun).
		m := fixture.machine
		batch := new(normalBatchWorkspace)
		nextEntries := normalBatchEntries(uint64(2+count), nextCmds...)
		runPlan := func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			defer m.releaseMutationPlan()
			completions.Reset()
			systemBase, relationSnapshots := m.liveBundleApplyCutLocked()
			batch.system.resetPoint(systemBase)
			if !batch.prepareRelationOverlays(relationSnapshots) {
				t.Fatal("prepareRelationOverlays failed")
			}
			planningSnapshots := relationSnapshots
			for ordinal := range m.relations {
				planningSnapshots.values[ordinal].overlay = batch.relationOverlay(ordinal)
			}
			if m.cachedConfState != m.state.ConfState || len(m.cachedConfBytes) == 0 {
				m.cachedConfBytes = appendConfStateDeterministic(m.cachedConfBytes[:0], m.state.ConfState)
				m.cachedConfState = m.state.ConfState
			}
			if batch.excluded == nil {
				batch.excluded = make(map[[transactionControlStorageKeyBytes]byte]struct{}, 16)
			}
			working := m.state
			for idx := range nextEntries {
				entry := nextEntries[idx]
				digest := batch.entryHasher.sum(entry.Meta, entry.Data)
				next := m.nextBatchState(working, entry.Meta, digest)
				cmd, err := replication.OpenCommand(entry.Data)
				if err != nil {
					t.Fatal(err)
				}
				txCmd, err := distributedtxn.OpenReplicatedCommandInto(
					cmd.TransactionBytes(), batch.ensureCommandScopes(),
				)
				if err != nil {
					t.Fatal(err)
				}
				txPlan, err := m.planTransactionCommand(
					cmd, entry.Meta.Index, working,
					pointSnapshot{overlay: &batch.system}, planningSnapshots,
					entryCommitClock(working.CommitClock, entry.Meta), &batch.plan, nil, batch.excluded,
				)
				if err != nil {
					t.Fatal(err)
				}
				ctrlView, err := OpenTransactionControlInto(txPlan.rows[0].value, batch.ensureControlScopes())
				if err != nil {
					t.Fatal(err)
				}
				batch.completion, err = m.appendTransactionCompletion(
					batch.completion[:0], cmd, txCmd, ctrlView.TransactionControl, txPlan.command.resultCode, true,
				)
				if err != nil {
					t.Fatal(err)
				}
				if err := completions.Store(idx, batch.completion); err != nil {
					t.Fatal(err)
				}
				if err := m.recordBatchPlan(batch, txPlan.command); err != nil {
					t.Fatal(err)
				}
				for r := range txPlan.rows {
					row := &txPlan.rows[r]
					if err := batch.system.record(row.key, row.value, row.delete); err != nil {
						t.Fatal(err)
					}
					if len(row.key) == transactionControlStorageKeyBytes && row.key[0] == transactionControlPrefix {
						ks := len(batch.controlArena)
						batch.controlArena = append(batch.controlArena, row.key...)
						ke := len(batch.controlArena)
						vs := ke
						batch.controlArena = append(batch.controlArena, row.value...)
						ve := len(batch.controlArena)
						batch.controlUpdates = append(batch.controlUpdates, transactionRowMutation{
							key: batch.controlArena[ks:ke:ke], value: batch.controlArena[vs:ve:ve], delete: row.delete,
						})
					}
				}
				working = next
			}
			var err error
			batch.state, err = appendStateWithConf(batch.state[:0], working, m.cachedConfBytes)
			if err != nil {
				t.Fatal(err)
			}
			if err := batch.system.record(stateKey, batch.state, false); err != nil {
				t.Fatal(err)
			}
			m.applyRetiredTransactionRows(batch.controlUpdates)
			batch.release()
		}
		// Warm once so maps, slices, and overlays reach steady capacity.
		runPlan()
		allocs := testing.AllocsPerRun(50, runPlan)
		if allocs != 0 {
			t.Fatalf("ApplyNormalBatch 8-tx planning + state + retired-tracking allocs = %.2f, want 0", allocs)
		}
	})

	// 2. End-to-end ApplyNormalBatch (including durable CheckpointGroup commit)
	//    must have 0 per-entry allocations in replicatedstate: an 8-entry batch
	//    must not allocate more than a 1-entry batch!
	t.Run("end-to-end-zero-per-entry-allocs", func(t *testing.T) {
		measureBatch := func(batchSize int) float64 {
			// Exercise a full retry window and retire its slots before measuring.
			// The first few commands only fill the ring. They do not warm reuse.
			const warmup, measure = 24, 32
			const totalRuns = warmup + measure + 1
			fixture := newNormalBatchFixtureWithSystemDocuments(t, MaxDistinctMutations, 8, 3*batchSize+1)
			if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
				t.Fatal(err)
			}
			sessions := make([]replication.Command, batchSize)
			openEntries := make([]raftmodel.NormalApply, batchSize)
			for i := range sessions {
				prototype := commandValue(fixture.binding, 1)
				prototype.ClientID = id128(byte(i + 1))
				prototype.ClientEpoch = 2 + uint64(i)
				sessions[i] = prototype
				openEntries[i] = raftmodel.NormalApply{
					Meta: normalMeta(2 + uint64(i)),
					Data: encodeCommand(t, sessionOpenFor(prototype)),
				}
			}
			if applied, _, err := fixture.machine.ApplyNormalBatch(
				openEntries, normalBatchWitnesses(openEntries),
			); err != nil || applied != batchSize {
				t.Fatalf("open sessions = %d, %v", applied, err)
			}
			waves := make([][]raftmodel.NormalApply, totalRuns)
			firstApplied := uint64(2 + batchSize)
			for run := range totalRuns {
				entries := make([]raftmodel.NormalApply, batchSize)
				for i := range entries {
					cmd := commandValue(fixture.binding, uint64(run+1))
					cmd.ClientID = sessions[i].ClientID
					cmd.ClientEpoch = sessions[i].ClientEpoch
					cmd.Batches[0].Mutations = []replication.Mutation{{
						Kind:  replication.MutationPut,
						Key:   []byte{0, byte(i), 0xff},
						Value: []byte{'{', '"', 'n', '"', ':', byte('0' + (run+i)%10), '}'},
					}}
					entries[i] = raftmodel.NormalApply{
						Meta: normalMeta(firstApplied + uint64(i)),
						Data: encodeCommand(t, cmd),
					}
				}
				waves[run] = entries
				firstApplied += uint64(batchSize)
			}
			witnesses := make([][32]byte, batchSize)
			for run := range warmup {
				if applied, _, err := fixture.machine.ApplyNormalBatch(waves[run], witnesses); err != nil || applied != batchSize {
					t.Fatalf("warmup run %d = %d, %v", run, applied, err)
				}
			}
			nextRun := warmup
			return testing.AllocsPerRun(measure, func() {
				applied, _, err := fixture.machine.ApplyNormalBatch(waves[nextRun], witnesses)
				if err != nil || applied != batchSize {
					t.Fatalf("run %d = %d, %v", nextRun, applied, err)
				}
				nextRun++
			})
		}
		allocs1 := measureBatch(1)
		allocs8 := measureBatch(8)
		if allocs8 != allocs1 || allocs1 > 1 {
			t.Fatalf("per-entry allocs detected in ApplyNormalBatch: 1-entry=%.2f 8-entry=%.2f (want equal and at most one callback handle)", allocs1, allocs8)
		}
	})
}

func TestPointReadBatchAdmittedInto64KeysZeroAllocsAndIntentGuard(t *testing.T) {
	const batchKeys = 64
	fixture := newRelationBundleFixtureWithTableOptions(
		t, true, false,
		durable.Options{MaxDocumentBytes: 64 << 10, MaxBatchDocuments: MaxDistinctMutations},
		durable.Options{MaxDocumentBytes: 64 << 10, MaxBatchDocuments: MaxDistinctMutations},
	)
	if fixture.machine.checkpointGroup == nil {
		t.Fatal("expected checkpoint-group backed machine")
	}

	mutations := make([]replication.Mutation, batchKeys/2)
	reads := make([]PointRead, batchKeys)
	expected := make([][]byte, batchKeys)
	for i := range batchKeys {
		key := []byte(fmt.Sprintf("k-%03d", i))
		reads[i] = PointRead{Relation: 1, Key: key}
		if i < batchKeys/2 {
			val := []byte(fmt.Sprintf(`{"email":"u%03d@example.com","n":%d}`, i, i))
			mutations[i] = replication.Mutation{
				Kind:  replication.MutationPut,
				Key:   key,
				Value: val,
			}
			expected[i] = val
		}
	}
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), fixture.command(t, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: mutations},
	))
	if err != nil {
		t.Fatal(err)
	}
	if fixture.machine.state.TransactionIntentRows != 0 {
		t.Fatalf("TransactionIntentRows = %d, want 0", fixture.machine.state.TransactionIntentRows)
	}
	packed, err := AppendPointReadBatch(nil, reads)
	if err != nil {
		t.Fatal(err)
	}

	const maxResultBytes = 128 << 10
	verifyResult := func(t *testing.T, data []byte) {
		t.Helper()
		view, openErr := OpenPointReadBatchValue(data)
		if openErr != nil || view.Count() != batchKeys {
			t.Fatalf("OpenPointReadBatchValue count=%d err=%v", view.Count(), openErr)
		}
		cursor := view.Cursor()
		for i := range batchKeys {
			raw, found, ok := cursor.Next()
			wantFound := expected[i] != nil
			if !ok || found != wantFound || !bytes.Equal(raw, expected[i]) {
				t.Fatalf("key %d: found=%v (want %v) raw=%q want=%q", i, found, wantFound, raw, expected[i])
			}
		}
	}

	dstAdmitted := make([]byte, 0, maxResultBytes)
	resAdmitted, err := fixture.machine.PointReadBatchAdmittedInto(
		packed, publication.Applied, maxResultBytes, dstAdmitted, acceptBatchAdmission{},
	)
	if err != nil {
		t.Fatal(err)
	}
	verifyResult(t, resAdmitted.Data)

	dstUnadmitted := make([]byte, 0, maxResultBytes)
	resUnadmitted, err := fixture.machine.PointReadBatchInto(
		packed, publication.Applied, maxResultBytes, dstUnadmitted,
	)
	if err != nil {
		t.Fatal(err)
	}
	verifyResult(t, resUnadmitted.Data)
	if !bytes.Equal(resAdmitted.Data, resUnadmitted.Data) {
		t.Fatal("admitted and unadmitted batch bytes diverged")
	}

	if !raceDetectorEnabled {
		allocsAdmitted := testing.AllocsPerRun(50, func() {
			res, readErr := fixture.machine.PointReadBatchAdmittedInto(
				packed, publication.Applied, maxResultBytes, dstAdmitted, acceptBatchAdmission{},
			)
			if readErr != nil {
				t.Fatal(readErr)
			}
			dstAdmitted = res.Data[:0]
		})
		if allocsAdmitted != 0 {
			t.Fatalf("64-key PointReadBatchAdmittedInto allocs = %.2f, want 0", allocsAdmitted)
		}

		allocsUnadmitted := testing.AllocsPerRun(50, func() {
			res, readErr := fixture.machine.PointReadBatchInto(
				packed, publication.Applied, maxResultBytes, dstUnadmitted,
			)
			if readErr != nil {
				t.Fatal(readErr)
			}
			dstUnadmitted = res.Data[:0]
		})
		if allocsUnadmitted != 0 {
			t.Fatalf("64-key PointReadBatchInto (nil admission) allocs = %.2f, want 0", allocsUnadmitted)
		}
	}

	// Staging an active intent on key 63 must re-engage the intent scan and reject the cut.
	stage := transactionTargetStagePrepareCommand(t, fixture, transactionCodecID(211),
		[]replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind:  replication.MutationPutAbsentOrEqual,
				Key:   reads[batchKeys-1].Key,
				Value: []byte(`{"email":"intent@example.com","n":999}`),
			}},
		}},
	)
	applyTransactionCommand(t, fixture.machine, 4, stage)
	if fixture.machine.state.TransactionIntentRows == 0 {
		t.Fatal("expected TransactionIntentRows > 0 after prepare")
	}
	if blocked, blockErr := fixture.machine.PointReadBatchAdmittedInto(
		packed, 4, maxResultBytes, dstAdmitted, acceptBatchAdmission{},
	); !errors.Is(blockErr, ErrTransactionIntentActive) || blocked.Data != nil {
		t.Fatalf("active-intent 64-key batch = (%x, %v), want ErrTransactionIntentActive", blocked.Data, blockErr)
	}
}

func TestMaxDistinctMutations256AcceptedAnd257Rejected(t *testing.T) {
	if MaxDistinctMutations != 256 {
		t.Fatalf("MaxDistinctMutations = %d, want 256", MaxDistinctMutations)
	}
	fixture := newNormalBatchFixtureWithSystemDocuments(t, MaxDistinctMutations, 8, 32)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	prototype := commandValue(fixture.binding, 1)
	applySessionOpen(t, fixture.machine, 2, prototype)

	makeMutations := func(count int, prefix byte) []replication.Mutation {
		muts := make([]replication.Mutation, count)
		for i := range count {
			muts[i] = replication.Mutation{
				Kind:  replication.MutationPut,
				Key:   []byte{0, prefix, byte(i >> 8), byte(i), 0xff},
				Value: []byte(fmt.Sprintf(`{"n":%d}`, i)),
			}
		}
		return muts
	}

	// 1. Exactly 256 distinct mutations succeed cleanly via ApplyNormalBatch.
	cmd256 := commandValue(fixture.binding, 1)
	cmd256.ClientEpoch = 2
	cmd256.Batches[0].Mutations = makeMutations(256, 'a')
	encoded256 := encodeCommand(t, cmd256)
	if err := fixture.machine.AdmitCommand(encoded256); err != nil {
		t.Fatalf("AdmitCommand(256 mutations) = %v, want nil", err)
	}
	entries256 := normalBatchEntries(3, encoded256)
	applied, pub, err := fixture.machine.ApplyNormalBatch(entries256, normalBatchWitnesses(entries256))
	if err != nil || applied != 1 || pub.Applied != 3 {
		t.Fatalf("ApplyNormalBatch(256) = (%d, %+v, %v)", applied, pub, err)
	}
	if code := completionResultCode(t, fixture.machine, encoded256); code != ResultApplied {
		t.Fatalf("256-mutation completion code = %d, want ResultApplied", code)
	}
	if got := fixture.user.Table.Len(); got != 256 {
		t.Fatalf("user collection len after 256 mutations = %d, want 256", got)
	}

	// Verify all 256 keys via PointReadBatchAdmittedInto.
	reads256 := make([]PointRead, 256)
	for i := range 256 {
		reads256[i] = PointRead{Relation: 1, Key: cmd256.Batches[0].Mutations[i].Key}
	}
	packed256, err := AppendPointReadBatch(nil, reads256)
	if err != nil {
		t.Fatal(err)
	}
	batchRes, err := fixture.machine.PointReadBatchAdmittedInto(
		packed256, pub.Applied, 256<<10, nil, acceptBatchAdmission{},
	)
	if err != nil {
		t.Fatalf("PointReadBatchAdmittedInto(256) = %v", err)
	}
	view256, err := OpenPointReadBatchValue(batchRes.Data)
	if err != nil || view256.Count() != 256 {
		t.Fatalf("OpenPointReadBatchValue(256) count=%d err=%v", view256.Count(), err)
	}
	cur := view256.Cursor()
	for i := range 256 {
		raw, found, ok := cur.Next()
		if !ok || !found || !bytes.Equal(raw, cmd256.Batches[0].Mutations[i].Value) {
			t.Fatalf("row %d mismatch: found=%v raw=%q want=%q", i, found, raw, cmd256.Batches[0].Mutations[i].Value)
		}
	}

	// 2. Direct single-target transaction with 256 distinct mutations also succeeds via ApplyNormalBatch.
	txBatches256 := []replication.RelationMutationBatch{{
		Relation:  1,
		Mutations: makeMutations(256, 'a'),
	}}
	for i := range txBatches256[0].Mutations {
		txBatches256[0].Mutations[i].Value = []byte(fmt.Sprintf(`{"n":%d}`, 1000+i))
	}
	txDigest256, err := replication.TransactionMutationDigest(txBatches256)
	if err != nil {
		t.Fatal(err)
	}
	txCmd256 := transactionCompletionCommand(t, fixture.binding,
		distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleTarget,
			Operation:        distributedtxn.ReplicatedApplySingleTarget,
			ID:               transactionCodecID(201),
			ExpectedRevision: 1,
			PayloadKind:      distributedtxn.ReplicatedPayloadTargetStage,
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
				CoordinatorAllocation:       fixture.binding.AllocationGeneration,
				BucketBits:                  8,
				IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
				MutationDigest:              txDigest256,
			},
		}, txBatches256,
	)
	var completions raftmodel.NormalApplyBatchCompletions
	txEntries := normalBatchEntries(4, txCmd256)
	applied, pub, err = fixture.machine.ApplyNormalBatchWithCompletions(
		txEntries, normalBatchWitnesses(txEntries), &completions,
	)
	if err != nil || applied != 1 || pub.Applied != 4 {
		t.Fatalf("ApplyNormalBatchWithCompletions(256 tx) = (%d, %+v, %v)", applied, pub, err)
	}
	rawComp, foundComp := completions.Completion(0)
	if !foundComp {
		t.Fatal("missing 256-tx completion")
	}
	openedComp, err := replication.OpenCompletion(rawComp)
	if err != nil || openedComp.ResultCode != ResultApplied {
		t.Fatalf("256-tx completion = (%+v, %v), want ResultApplied", openedComp, err)
	}

	// 3. 257 distinct mutations must still be rejected cleanly (at admission AND at apply).
	cmd257 := commandValue(fixture.binding, 2)
	cmd257.ClientEpoch = 2
	cmd257.Batches[0].Mutations = makeMutations(257, 'b')
	encoded257 := encodeCommand(t, cmd257)
	if err := fixture.machine.AdmitCommand(encoded257); !errors.Is(err, ErrAdmissionBound) {
		t.Fatalf("AdmitCommand(257 mutations) = %v, want ErrAdmissionBound", err)
	}
	entries257 := normalBatchEntries(5, encoded257)
	applied, pub, err = fixture.machine.ApplyNormalBatch(entries257, normalBatchWitnesses(entries257))
	if err != nil || applied != 1 || pub.Applied != 5 {
		t.Fatalf("ApplyNormalBatch(257) = (%d, %+v, %v)", applied, pub, err)
	}
	if code := completionResultCode(t, fixture.machine, encoded257); code != ResultTargetBound {
		t.Fatalf("257-mutation completion code = %d, want ResultTargetBound", code)
	}
	if got := fixture.user.Table.Len(); got != 256 {
		t.Fatalf("user collection len after rejected 257-mutation batch = %d, want 256 (no partial writes)", got)
	}
}

func BenchmarkApplyNormalBatchSteadyState8Entries(b *testing.B) {
	const entriesPerBatch = 8
	fixture := newNormalBatchFixtureWithSystemDocuments(b, MaxDistinctMutations, 8, 3*entriesPerBatch+1)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		b.Fatal(err)
	}
	sessions := make([]replication.Command, entriesPerBatch)
	openEntries := make([]raftmodel.NormalApply, entriesPerBatch)
	for i := range sessions {
		prototype := commandValue(fixture.binding, 1)
		prototype.ClientID = id128(byte(i + 1))
		prototype.ClientEpoch = 2 + uint64(i)
		sessions[i] = prototype
		openEntries[i] = raftmodel.NormalApply{
			Meta: normalMeta(2 + uint64(i)),
			Data: encodeCommand(b, sessionOpenFor(prototype)),
		}
	}
	if applied, _, err := fixture.machine.ApplyNormalBatch(
		openEntries, normalBatchWitnesses(openEntries),
	); err != nil || applied != entriesPerBatch {
		b.Fatalf("open sessions = %d, %v", applied, err)
	}

	entries := make([]raftmodel.NormalApply, entriesPerBatch)
	witnesses := make([][32]byte, entriesPerBatch)
	commandOrdinal := uint64(1)
	firstApplied := uint64(2 + entriesPerBatch)

	// Warm up before timing.
	for i := range entries {
		cmd := commandValue(fixture.binding, commandOrdinal)
		cmd.ClientID = sessions[i].ClientID
		cmd.ClientEpoch = sessions[i].ClientEpoch
		cmd.Batches[0].Mutations = []replication.Mutation{{
			Kind:  replication.MutationPut,
			Key:   []byte{0, byte(i), 0xff},
			Value: []byte{'{', '"', 'n', '"', ':', byte('0' + i%10), '}'},
		}}
		entries[i] = raftmodel.NormalApply{
			Meta: normalMeta(firstApplied + uint64(i)),
			Data: encodeCommand(b, cmd),
		}
	}
	if applied, _, err := fixture.machine.ApplyNormalBatch(entries, witnesses); err != nil || applied != entriesPerBatch {
		b.Fatalf("warmup = %d, %v", applied, err)
	}
	commandOrdinal++
	firstApplied += entriesPerBatch

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		if iter > 0 && iter%512 == 0 {
			if err := fixture.group.Checkpoint(); err != nil {
				b.Fatal(err)
			}
		}
		for i := range entries {
			cmd := commandValue(fixture.binding, commandOrdinal)
			cmd.ClientID = sessions[i].ClientID
			cmd.ClientEpoch = sessions[i].ClientEpoch
			cmd.Batches[0].Mutations = []replication.Mutation{{
				Kind:  replication.MutationPut,
				Key:   []byte{0, byte(i), 0xff},
				Value: []byte{'{', '"', 'n', '"', ':', byte('0' + (i+int(commandOrdinal))%10), '}'},
			}}
			entries[i] = raftmodel.NormalApply{
				Meta: normalMeta(firstApplied + uint64(i)),
				Data: encodeCommand(b, cmd),
			}
		}
		b.StartTimer()
		applied, _, err := fixture.machine.ApplyNormalBatch(entries, witnesses)
		if err != nil || applied != entriesPerBatch {
			b.Fatalf("ApplyNormalBatch = %d, %v", applied, err)
		}
		commandOrdinal++
		firstApplied += entriesPerBatch
	}
}

func BenchmarkApplyNormalBatchSingleTargetTx(b *testing.B) {
	const entriesPerBatch = 8
	fixture := newNormalBatchFixtureWithSystemDocuments(b, MaxDistinctMutations, 8, 2*entriesPerBatch+4)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		b.Fatal(err)
	}
	entries := make([]raftmodel.NormalApply, entriesPerBatch)
	witnesses := make([][32]byte, entriesPerBatch)
	var completions raftmodel.NormalApplyBatchCompletions
	firstApplied := uint64(2)
	txSeq := uint64(1)

	buildWave := func() {
		for i := range entries {
			key := []byte{0, 'd', byte(i), 0xff}
			batches := []replication.RelationMutationBatch{{
				Relation: 1,
				Mutations: []replication.Mutation{{
					Kind:  replication.MutationPut,
					Key:   key,
					Value: []byte{'{', '"', 'n', '"', ':', byte('0' + (int(txSeq)+i)%10), '}'},
				}},
			}}
			digest, err := replication.TransactionMutationDigest(batches)
			if err != nil {
				b.Fatal(err)
			}
			var id distributedtxn.ID
			id[0] = byte(txSeq)
			id[1] = byte(txSeq >> 8)
			id[2] = byte(txSeq >> 16)
			id[3] = byte(i + 1)
			cmd := transactionCompletionCommand(b, fixture.binding,
				distributedtxn.ReplicatedCommand{
					Role:             distributedtxn.ReplicatedRoleTarget,
					Operation:        distributedtxn.ReplicatedApplySingleTarget,
					ID:               id,
					ExpectedRevision: 1,
					PayloadKind:      distributedtxn.ReplicatedPayloadTargetStage,
					Target: distributedtxn.TransactionTargetStage{
						CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
						CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
						CoordinatorAllocation:       fixture.binding.AllocationGeneration,
						BucketBits:                  8,
						IntentScopes:                []distributedtxn.IntentScope{{Start: uint32(i), End: uint32(i + 1)}},
						MutationDigest:              digest,
					},
				}, batches,
			)
			entries[i] = raftmodel.NormalApply{
				Meta: normalMeta(firstApplied + uint64(i)),
				Data: cmd,
			}
		}
	}

	buildWave()
	if applied, _, err := fixture.machine.ApplyNormalBatchWithCompletions(entries, witnesses, &completions); err != nil || applied != entriesPerBatch {
		b.Fatalf("warmup = %d, %v", applied, err)
	}
	txSeq++
	firstApplied += entriesPerBatch

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		if iter > 0 && iter%512 == 0 {
			if err := fixture.group.Checkpoint(); err != nil {
				b.Fatal(err)
			}
		}
		buildWave()
		b.StartTimer()
		applied, _, err := fixture.machine.ApplyNormalBatchWithCompletions(entries, witnesses, &completions)
		if err != nil || applied != entriesPerBatch {
			b.Fatalf("ApplyNormalBatchWithCompletions = %d, %v", applied, err)
		}
		txSeq++
		firstApplied += entriesPerBatch
	}
}

func BenchmarkPointReadBatchAdmittedInto64Keys(b *testing.B) {
	const batchKeys = 64
	fixture := newRelationBundleFixtureWithTableOptions(
		b, true, false,
		durable.Options{MaxDocumentBytes: 64 << 10, MaxBatchDocuments: MaxDistinctMutations},
		durable.Options{MaxDocumentBytes: 64 << 10, MaxBatchDocuments: MaxDistinctMutations},
	)
	mutations := make([]replication.Mutation, batchKeys)
	reads := make([]PointRead, batchKeys)
	for i := range batchKeys {
		key := []byte(fmt.Sprintf("k-%03d", i))
		reads[i] = PointRead{Relation: 1, Key: key}
		mutations[i] = replication.Mutation{
			Kind:  replication.MutationPut,
			Key:   key,
			Value: []byte(fmt.Sprintf(`{"email":"u%03d@example.com","n":%d}`, i, i)),
		}
	}
	publication, err := fixture.machine.ApplyNormal(normalMeta(3), fixture.command(b, 1,
		replication.RelationMutationBatch{Relation: 1, Mutations: mutations},
	))
	if err != nil {
		b.Fatal(err)
	}
	packed, err := AppendPointReadBatch(nil, reads)
	if err != nil {
		b.Fatal(err)
	}
	const maxResultBytes = 128 << 10

	b.Run("unadmitted-reused-dst", func(b *testing.B) {
		dst := make([]byte, 0, maxResultBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			res, readErr := fixture.machine.PointReadBatchInto(packed, publication.Applied, maxResultBytes, dst)
			if readErr != nil {
				b.Fatal(readErr)
			}
			dst = res.Data[:0]
		}
	})
	b.Run("admitted-reused-dst", func(b *testing.B) {
		dst := make([]byte, 0, maxResultBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			res, readErr := fixture.machine.PointReadBatchAdmittedInto(
				packed, publication.Applied, maxResultBytes, dst, acceptBatchAdmission{},
			)
			if readErr != nil {
				b.Fatal(readErr)
			}
			dst = res.Data[:0]
		}
	})
}
