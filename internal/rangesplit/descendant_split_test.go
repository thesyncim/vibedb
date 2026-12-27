package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"os"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// TestRepeatedDescendantSplitsEndToEnd qualifies repeated descendant splits:
// root -> (childA [retained], childB [non-retained]), then
// childA -> (grandchildA1 [retained], grandchildA2 [non-retained]),
// verifying retained prune, capture finish/reclamation, routing epoch transitions,
// concurrent reads/writes, reopen durability, and exact data integrity across all 3 ranges.
func TestRepeatedDescendantSplitsEndToEnd(t *testing.T) {
	const bucketBits = distribution.DefaultVirtualBucketBits
	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}

	// Range geometry:
	// root: [0, Max)
	// Split #1 boundary mid1 = 0x80... => childA=[0, mid1), childB=[mid1, Max)
	// Split #2 boundary mid2 = 0x40... => grandchildA1=[0, mid2), grandchildA2=[mid2, mid1)
	var mid1, mid2 distribution.KeyspacePoint
	mid1[0] = 0x80
	mid2[0] = 0x40

	rootRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	childARange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid1}}
	childBRange := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Max: true}}
	grandA1Range := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid2}}
	grandA2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Point: mid1}}

	manifest1, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID: "shard-root", Range: rootRange, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	splitPlan1 := qualPlanBinarySplit(t, manifest1, "shard-root", 1, rootRange, 1, 1, mid1, "shard-b", 2, "node-b", 1)
	part1, err := NewPartitioner(splitPlan1, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}

	rootBinding := replicatedstate.Binding{
		ClusterID: sourceCaptureID(1), ClusterIncarnation: sourceCaptureID(2),
		TopologyRecoveryEpoch: 3,
		ShardIncarnation:      sourceCaptureID(4), GroupID: sourceCaptureID(5),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 1,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	root := newQualSingleShard(t, rootBinding)
	root.openClientSessions(t, []byte("tenant"))

	oracle := make(map[string][]byte)
	var a2Keys, bKeys []string
	nextIdx := 1
	for i := 0; i < 6; i++ {
		k1, d1, n := qualDocInRange(t, prog, grandA1Range, "a1", nextIdx)
		nextIdx = n
		k2, d2, n := qualDocInRange(t, prog, grandA2Range, "a2", nextIdx)
		nextIdx = n
		k3, d3, n := qualDocInRange(t, prog, childBRange, "b", nextIdx)
		nextIdx = n
		a2Keys = append(a2Keys, k2)
		bKeys = append(bKeys, k3)
		root.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationPut, Key: []byte(k1), Value: d1},
				{Kind: replication.MutationPut, Key: []byte(k2), Value: d2},
				{Kind: replication.MutationPut, Key: []byte(k3), Value: d3},
			},
		})
		oracle[k1] = d1
		oracle[k2] = d2
		oracle[k3] = d3
	}

	// ---- SPLIT #1: root -> (childA [retained], childB [non-retained]) ----
	cap1, err := NewSourceCapture(part1, replicatedstate.TransitionCaptureTableName, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.machine.BeginTransitionCapture(cap1); err != nil {
		t.Fatal(err)
	}

	// Edge case: FinishTransitionCapture MUST fail before ownership seal!
	if err := root.machine.FinishTransitionCapture(cap1, root.currentState(t).Applied); err == nil {
		t.Fatal("FinishTransitionCapture succeeded before ownership seal")
	}

	cut1, err := root.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var artBuf1 bytes.Buffer
	artOpts1 := ChildArtifactOptions{TargetChunkBytes: MinChildArtifactChunkBytes}
	artOpts1.Writers[1] = &artBuf1
	artOpts1.PayloadBuffers[1] = make([]byte, 0, MaxChildArtifactChunkBytes)
	var artWS1 ChildArtifactWorkspace
	set1, err := part1.WriteChildArtifacts(cut1, artOpts1, &artWS1)
	if closeErr := cut1.Close(); err != nil || closeErr != nil {
		t.Fatalf("split1 artifacts err=%v close=%v", err, closeErr)
	}
	tail1, err := part1.InitialTailCursor(set1)
	if err != nil {
		t.Fatal(err)
	}

	// Stage childB
	childBDir := t.TempDir()
	childBSys, childBSysF := openQualTable(t, childBDir, "system", durable.Options{OpaqueValues: true}, true)
	childBUser, childBUserF := openQualTable(t, childBDir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	childBCap, childBCapF := openQualTable(t, childBDir, replicatedstate.TransitionCaptureTableName, qualCaptureOptions(), true)
	childBTxn, err := durable.NewTxnLog(childBDir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stageB, err := NewChildStage(part1, set1.Children[1], childBUser, nil)
	if err != nil {
		t.Fatal(err)
	}
	var stageBCursorRaw []byte
	persistB := func(raw []byte) error {
		stageBCursorRaw = append(stageBCursorRaw[:0], raw...)
		return nil
	}
	if _, err := stageB.ReceiveArtifact(bytes.NewReader(artBuf1.Bytes()), persistB); err != nil {
		t.Fatal(err)
	}

	// Concurrent writes during Split #1 tail catch-up
	newBK, newBD, n := qualDocInRange(t, prog, childBRange, "b-tail", nextIdx)
	nextIdx = n
	updA2D := qualCanonicalDoc(t, a2Keys[0], 9991)
	root.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
		Relation: 1,
		Mutations: []replication.Mutation{
			{Kind: replication.MutationPut, Key: []byte(newBK), Value: newBD},
			{Kind: replication.MutationPut, Key: []byte(a2Keys[0]), Value: updA2D},
			{Kind: replication.MutationDelete, Key: []byte(bKeys[0])},
		},
	})
	oracle[newBK] = newBD
	oracle[a2Keys[0]] = updA2D
	delete(oracle, bKeys[0])

	// Concurrent reads while tail catches up (exercises -race!)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			snap, err := root.machine.Snapshot()
			if err == nil {
				_ = snap.Close()
			}
		}
	}()
	drainQualTail(t, part1, cap1, &tail1, stageB, persistB)
	wg.Wait()

	// Seal Split #1
	root.applyConfAndSeal(t, childARange)
	drainQualTail(t, part1, cap1, &tail1, stageB, persistB)
	if !tail1.Sealed() {
		t.Fatal("tail1 not sealed")
	}

	stageBCursor, ok := stageB.Cursor()
	if !ok {
		t.Fatal("missing stageB cursor")
	}
	var cutWS1 CutoverWorkspace
	cert1, err := part1.CertifyCutover(cap1, tail1, []ChildStageCursor{stageBCursor}, &cutWS1)
	if err != nil {
		t.Fatalf("CertifyCutover #1: %v", err)
	}

	// Activate childB as an independent replicated shard!
	childBBinding := replicatedstate.Binding{
		ClusterID: rootBinding.ClusterID, ClusterIncarnation: rootBinding.ClusterIncarnation,
		TopologyRecoveryEpoch: rootBinding.TopologyRecoveryEpoch,
		ShardIncarnation:      sourceCaptureID(14), GroupID: sourceCaptureID(15),
		ActivePolicyGeneration: rootBinding.ActivePolicyGeneration, ProtectionEpoch: rootBinding.ProtectionEpoch,
		Distribution: "orders", Shard: "shard-b",
		AllocationGeneration: uint64(part1.children[1].AllocationGeneration),
		OwnershipEpoch:       uint64(part1.children[1].OwnershipEpoch),
		SchemaGeneration:     1,
		RoutingVersion:       uint64(part1.target),
		RouteGeneration:      cert1.SourceCoordinates().RouteGeneration,
		OwnedRange:           childBRange,
	}
	childBOpts := qualMachineOptions(t, childBCap, 1, childBUser.MaxBatchDocuments())
	childBMachine, childBBase, _, err := stageB.InitializeReplicatedChild(cert1, ChildActivationTarget{
		Binding:         childBBinding,
		StaticBootstrap: qualBootstrapSnapshot(),
		System:          qualTableTarget(childBSys, true),
		User:            replicatedstate.UserTable{Name: "docs", Target: qualTableTarget(childBUser, false)},
		TxnLog:          childBTxn,
		MachineOptions:  childBOpts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChild childB: %v", err)
	}
	childB := &qualShard{
		dir: childBDir, binding: childBBinding, bootstrap: qualBootstrapSnapshot(),
		system: childBSys, relations: []*durable.Table{childBUser}, capture: childBCap,
		txnLog: childBTxn, machineOpts: childBOpts, machine: childBMachine,
		clientID: sourceCaptureID(51), pruneClientID: sourceCaptureID(52),
		files: []*os.File{childBSysF, childBUserF, childBCapF},
	}
	_ = childBBase
	childBState := childB.currentState(t)
	childB.applied, childB.term, childB.replicaSetVersion = childBState.Applied, childBState.LastTerm, childBState.ReplicaSetVersion
	t.Cleanup(func() { childB.closeAll() })
	childB.openClientSessions(t, []byte("tenant"))

	// Retained prune #1 on root (now childA), interleaved with concurrent in-range write to childA
	op1 := sha256.Sum256([]byte("descendant-split-op-1"))
	proof1, err := NewRetainedPruneAuthorityProof(part1, cert1, splitPlan1.Manifest(), cert1.SourceCoordinates().RouteGeneration, op1)
	if err != nil {
		t.Fatal(err)
	}
	pruner1, err := NewCertifiedRetainedPruner(part1, cert1, proof1, nil)
	if err != nil {
		t.Fatal(err)
	}
	var prune1Persisted []byte
	persistPrune1 := func(raw []byte) error {
		prune1Persisted = append(prune1Persisted[:0], raw...)
		return nil
	}
	var pruneWS1 RetainedPruneWorkspace
	concurrentA1Key, concurrentA1Doc, n := qualDocInRange(t, prog, grandA1Range, "a1-during-prune1", nextIdx)
	nextIdx = n
	wroteDuringPrune1 := false
	for steps := 0; steps < 200; steps++ {
		if pruner1.Cursor().Phase() == RetainedPruneComplete {
			break
		}
		snap, err := root.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		batch, hasBatch, err := pruner1.Advance(snap, cap1, RetainedPruneLimits{MaxKeys: 2, MaxKeyBytes: 1024, MaxScanRows: 8}, persistPrune1, &pruneWS1)
		if closeErr := snap.Close(); err != nil || closeErr != nil {
			t.Fatalf("pruner1 step=%d err=%v close=%v", steps, err, closeErr)
		}
		if hasBatch {
			root.applyPruneBatch(t, batch, cert1, op1)
			if !wroteDuringPrune1 {
				wroteDuringPrune1 = true
				root.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
					Relation:  1,
					Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: []byte(concurrentA1Key), Value: concurrentA1Doc}},
				})
				oracle[concurrentA1Key] = concurrentA1Doc
			}
		}
	}
	if err := part1.VerifyRetainedPruneCompletion(cert1, op1, pruner1.Cursor()); err != nil {
		t.Fatalf("VerifyRetainedPruneCompletion #1: %v", err)
	}

	// Finish capture #1, test crash/reopen with post-finish writes, then reclaim reserved capture!
	headerDigest1, ok := cap1.HeaderDigest()
	if !ok {
		t.Fatal("missing capture #1 header digest")
	}
	if err := root.machine.FinishTransitionCapture(cap1, root.currentState(t).Applied); err != nil {
		t.Fatalf("FinishTransitionCapture #1: %v", err)
	}
	if !cap1.CaptureStopped() {
		t.Fatal("capture #1 not stopped")
	}
	postFinishKey, postFinishDoc, n := qualDocInRange(t, prog, grandA2Range, "a2-post-finish1", nextIdx)
	nextIdx = n
	root.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
		Relation:  1,
		Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: []byte(postFinishKey), Value: postFinishDoc}},
	})
	oracle[postFinishKey] = postFinishDoc

	root.reopenSingle(t)
	recoveredCap1, err := NewSourceCapture(part1, replicatedstate.TransitionCaptureTableName, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.machine.BeginTransitionCapture(recoveredCap1); err != nil {
		t.Fatalf("recover finished capture #1 after reopen: %v", err)
	}
	if !recoveredCap1.CaptureStopped() {
		t.Fatal("recovered capture #1 did not preserve stopped state")
	}
	if _, err := root.machine.ReclaimRetiredSplitCapture(headerDigest1, root.binding.OwnershipEpoch, 64); err == nil {
		t.Fatal("reclamation accepted non-advanced ownership epoch")
	}
	reclaimed := false
	for i := 0; i < 64 && !reclaimed; i++ {
		done, err := root.machine.ReclaimRetiredSplitCapture(headerDigest1, 1, 8)
		if err != nil {
			t.Fatalf("ReclaimRetiredSplitCapture #1: %v", err)
		}
		reclaimed = done
	}
	if !reclaimed || root.capture.Len() != 0 {
		t.Fatalf("capture #1 not fully reclaimed: done=%v len=%d", reclaimed, root.capture.Len())
	}

	// ---- SPLIT #2: childA -> (grandchildA1 [retained], grandchildA2 [non-retained]) ----
	splitPlan2 := qualPlanBinarySplit(t, splitPlan1.Manifest(), "shard-root", 1, childARange, 2, 2, mid2, "shard-a2", 3, "node-c", 2)
	part2, err := NewPartitioner(splitPlan2, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}

	cap2, err := NewSourceCapture(part2, replicatedstate.TransitionCaptureTableName, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.machine.BeginTransitionCapture(cap2); err != nil {
		t.Fatalf("BeginTransitionCapture #2: %v", err)
	}
	cut2, err := root.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var artBuf2 bytes.Buffer
	artOpts2 := ChildArtifactOptions{TargetChunkBytes: MinChildArtifactChunkBytes}
	artOpts2.Writers[1] = &artBuf2
	artOpts2.PayloadBuffers[1] = make([]byte, 0, MaxChildArtifactChunkBytes)
	var artWS2 ChildArtifactWorkspace
	set2, err := part2.WriteChildArtifacts(cut2, artOpts2, &artWS2)
	if closeErr := cut2.Close(); err != nil || closeErr != nil {
		t.Fatalf("split2 artifacts err=%v close=%v", err, closeErr)
	}
	tail2, err := part2.InitialTailCursor(set2)
	if err != nil {
		t.Fatal(err)
	}

	grandA2Dir := t.TempDir()
	grandA2Sys, grandA2SysF := openQualTable(t, grandA2Dir, "system", durable.Options{OpaqueValues: true}, true)
	grandA2User, grandA2UserF := openQualTable(t, grandA2Dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	grandA2Cap, grandA2CapF := openQualTable(t, grandA2Dir, replicatedstate.TransitionCaptureTableName, qualCaptureOptions(), true)
	grandA2Txn, err := durable.NewTxnLog(grandA2Dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stageA2, err := NewChildStage(part2, set2.Children[1], grandA2User, nil)
	if err != nil {
		t.Fatal(err)
	}
	var stageA2CursorRaw []byte
	persistA2 := func(raw []byte) error {
		stageA2CursorRaw = append(stageA2CursorRaw[:0], raw...)
		return nil
	}
	if _, err := stageA2.ReceiveArtifact(bytes.NewReader(artBuf2.Bytes()), persistA2); err != nil {
		t.Fatal(err)
	}

	// Concurrent writes during Split #2 tail catch-up on BOTH childA AND childB!
	newA2K, newA2D, n := qualDocInRange(t, prog, grandA2Range, "a2-tail2", nextIdx)
	newB2K, newB2D, _ := qualDocInRange(t, prog, childBRange, "b-concurrent-split2", n)
	root.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
		Relation: 1,
		Mutations: []replication.Mutation{
			{Kind: replication.MutationPut, Key: []byte(newA2K), Value: newA2D},
			{Kind: replication.MutationDelete, Key: []byte(a2Keys[1])},
		},
	})
	oracle[newA2K] = newA2D
	delete(oracle, a2Keys[1])

	childB.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
		Relation:  1,
		Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: []byte(newB2K), Value: newB2D}},
	})
	oracle[newB2K] = newB2D

	drainQualTail(t, part2, cap2, &tail2, stageA2, persistA2)
	root.applyConfAndSeal(t, grandA1Range)
	drainQualTail(t, part2, cap2, &tail2, stageA2, persistA2)
	if !tail2.Sealed() {
		t.Fatal("tail2 not sealed")
	}

	stageA2Cursor, ok := stageA2.Cursor()
	if !ok {
		t.Fatal("missing stageA2 cursor")
	}
	var cutWS2 CutoverWorkspace
	cert2, err := part2.CertifyCutover(cap2, tail2, []ChildStageCursor{stageA2Cursor}, &cutWS2)
	if err != nil {
		t.Fatalf("CertifyCutover #2: %v", err)
	}

	// Activate grandchildA2
	grandA2Binding := replicatedstate.Binding{
		ClusterID: rootBinding.ClusterID, ClusterIncarnation: rootBinding.ClusterIncarnation,
		TopologyRecoveryEpoch: rootBinding.TopologyRecoveryEpoch,
		ShardIncarnation:      sourceCaptureID(24), GroupID: sourceCaptureID(25),
		ActivePolicyGeneration: rootBinding.ActivePolicyGeneration, ProtectionEpoch: rootBinding.ProtectionEpoch,
		Distribution: "orders", Shard: "shard-a2",
		AllocationGeneration: uint64(part2.children[1].AllocationGeneration),
		OwnershipEpoch:       uint64(part2.children[1].OwnershipEpoch),
		SchemaGeneration:     1,
		RoutingVersion:       uint64(part2.target),
		RouteGeneration:      cert2.SourceCoordinates().RouteGeneration,
		OwnedRange:           grandA2Range,
	}
	grandA2Opts := qualMachineOptions(t, grandA2Cap, 1, grandA2User.MaxBatchDocuments())
	grandA2Machine, grandA2Base, _, err := stageA2.InitializeReplicatedChild(cert2, ChildActivationTarget{
		Binding:         grandA2Binding,
		StaticBootstrap: qualBootstrapSnapshot(),
		System:          qualTableTarget(grandA2Sys, true),
		User:            replicatedstate.UserTable{Name: "docs", Target: qualTableTarget(grandA2User, false)},
		TxnLog:          grandA2Txn,
		MachineOptions:  grandA2Opts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChild grandA2: %v", err)
	}
	grandA2 := &qualShard{
		dir: grandA2Dir, binding: grandA2Binding, bootstrap: qualBootstrapSnapshot(),
		system: grandA2Sys, relations: []*durable.Table{grandA2User}, capture: grandA2Cap,
		txnLog: grandA2Txn, machineOpts: grandA2Opts, machine: grandA2Machine,
		clientID: sourceCaptureID(61), pruneClientID: sourceCaptureID(62),
		files: []*os.File{grandA2SysF, grandA2UserF, grandA2CapF},
	}
	_ = grandA2Base
	grandA2State := grandA2.currentState(t)
	grandA2.applied, grandA2.term, grandA2.replicaSetVersion = grandA2State.Applied, grandA2State.LastTerm, grandA2State.ReplicaSetVersion
	t.Cleanup(func() { grandA2.closeAll() })

	// Retained prune #2 on root (now grandchildA1)
	op2 := sha256.Sum256([]byte("descendant-split-op-2"))
	proof2, err := NewRetainedPruneAuthorityProof(part2, cert2, splitPlan2.Manifest(), cert2.SourceCoordinates().RouteGeneration, op2)
	if err != nil {
		t.Fatal(err)
	}
	pruner2, err := NewCertifiedRetainedPruner(part2, cert2, proof2, nil)
	if err != nil {
		t.Fatal(err)
	}
	var prune2Persisted []byte
	persistPrune2 := func(raw []byte) error {
		prune2Persisted = append(prune2Persisted[:0], raw...)
		return nil
	}
	var pruneWS2 RetainedPruneWorkspace
	for steps := 0; steps < 200; steps++ {
		if pruner2.Cursor().Phase() == RetainedPruneComplete {
			break
		}
		snap, err := root.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		batch, hasBatch, err := pruner2.Advance(snap, cap2, RetainedPruneLimits{MaxKeys: 2, MaxKeyBytes: 1024, MaxScanRows: 8}, persistPrune2, &pruneWS2)
		if closeErr := snap.Close(); err != nil || closeErr != nil {
			t.Fatalf("pruner2 step=%d err=%v close=%v", steps, err, closeErr)
		}
		if hasBatch {
			root.applyPruneBatch(t, batch, cert2, op2)
		}
	}
	if err := part2.VerifyRetainedPruneCompletion(cert2, op2, pruner2.Cursor()); err != nil {
		t.Fatalf("VerifyRetainedPruneCompletion #2: %v", err)
	}
	headerDigest2, ok := cap2.HeaderDigest()
	if !ok {
		t.Fatal("missing capture #2 header digest")
	}
	if err := root.machine.FinishTransitionCapture(cap2, root.currentState(t).Applied); err != nil {
		t.Fatalf("FinishTransitionCapture #2: %v", err)
	}
	reclaimed = false
	for i := 0; i < 64 && !reclaimed; i++ {
		done, err := root.machine.ReclaimRetiredSplitCapture(headerDigest2, 2, 8)
		if err != nil {
			t.Fatalf("ReclaimRetiredSplitCapture #2: %v", err)
		}
		reclaimed = done
	}
	if !reclaimed || root.capture.Len() != 0 {
		t.Fatalf("capture #2 not reclaimed: done=%v len=%d", reclaimed, root.capture.Len())
	}

	// ---- Reopen ALL 3 resulting shards and verify exact data integrity ----
	root.reopenSingle(t)
	grandA2.reopenSingle(t)
	childB.reopenSingle(t)

	if st := root.currentState(t).Binding; st.RoutingVersion != 3 || st.OwnershipEpoch != 3 || st.RouteGeneration != 3 || st.OwnedRange != grandA1Range {
		t.Fatalf("grandchildA1 binding mismatch: %+v", st)
	}
	if st := grandA2.currentState(t).Binding; st.RoutingVersion != 3 || st.OwnershipEpoch != 1 || st.RouteGeneration != 3 || st.OwnedRange != grandA2Range {
		t.Fatalf("grandchildA2 binding mismatch: %+v", st)
	}
	if st := childB.currentState(t).Binding; st.RoutingVersion != 2 || st.OwnershipEpoch != 1 || st.RouteGeneration != 2 || st.OwnedRange != childBRange {
		t.Fatalf("childB binding mismatch: %+v", st)
	}

	gotA1 := qualSnapshotMap(t, root.machine, 1)
	gotA2 := qualSnapshotMap(t, grandA2.machine, 1)
	gotB := qualSnapshotMap(t, childB.machine, 1)

	if len(gotA1) == 0 || len(gotA2) == 0 || len(gotB) == 0 {
		t.Fatalf("expected non-empty shards: a1=%d a2=%d b=%d", len(gotA1), len(gotA2), len(gotB))
	}
	combined := make(map[string][]byte, len(oracle))
	var ptWS distribution.DocumentPointWorkspace
	for name, tc := range map[string]struct {
		rows map[string][]byte
		rng  distribution.KeyRange
	}{
		"grandchildA1": {gotA1, grandA1Range},
		"grandchildA2": {gotA2, grandA2Range},
		"childB":       {gotB, childBRange},
	} {
		for k, v := range tc.rows {
			pt, err := prog.Point(v, &ptWS)
			if err != nil || !tc.rng.Contains(pt) {
				t.Fatalf("%s contains out-of-range key %q (err=%v)", name, k, err)
			}
			if _, dup := combined[k]; dup {
				t.Fatalf("duplicate key %q found in %s", k, name)
			}
			combined[k] = v
		}
	}
	if len(combined) != len(oracle) {
		t.Fatalf("total rows = %d, want %d", len(combined), len(oracle))
	}
	for k, want := range oracle {
		got, ok := combined[k]
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("key %q mismatch: ok=%v got=%q want=%q", k, ok, got, want)
		}
	}
}

func TestNonRetainedChildDescendantSplitEndToEnd(t *testing.T) {
	const bucketBits = distribution.DefaultVirtualBucketBits
	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}
	// root [0, Max) -> childA [0, 0x80) (retained), childB [0x80, Max) (non-retained)
	// Then split non-retained childB [0x80, Max) -> grandchildB1 [0x80, 0xc0) (retained), grandchildB2 [0xc0, Max)
	var mid1, mid2 distribution.KeyspacePoint
	mid1[0] = 0x80
	mid2[0] = 0xc0
	rootRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	childARange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid1}}
	childBRange := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Max: true}}
	grandB1Range := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Point: mid2}}
	grandB2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Max: true}}

	manifest1, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID: "shard-root", Range: rootRange, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	splitPlan1 := qualPlanBinarySplit(t, manifest1, "shard-root", 1, rootRange, 1, 1, mid1, "shard-b", 2, "node-b", 1)
	part1, err := NewPartitioner(splitPlan1, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}

	rootBinding := replicatedstate.Binding{
		ClusterID: sourceCaptureID(91), ClusterIncarnation: sourceCaptureID(92),
		TopologyRecoveryEpoch: 3, ShardIncarnation: sourceCaptureID(93), GroupID: sourceCaptureID(94),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 1,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	root := newQualSingleShard(t, rootBinding)
	root.openClientSessions(t, []byte("tenant"))

	oracle := make(map[string][]byte)
	nextIdx := 1
	for i := 0; i < 4; i++ {
		ka, da, n := qualDocInRange(t, prog, childARange, "a", nextIdx)
		nextIdx = n
		kb1, db1, n := qualDocInRange(t, prog, grandB1Range, "b1", nextIdx)
		nextIdx = n
		kb2, db2, n := qualDocInRange(t, prog, grandB2Range, "b2", nextIdx)
		nextIdx = n
		root.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationPut, Key: []byte(ka), Value: da},
				{Kind: replication.MutationPut, Key: []byte(kb1), Value: db1},
				{Kind: replication.MutationPut, Key: []byte(kb2), Value: db2},
			},
		})
		oracle[ka], oracle[kb1], oracle[kb2] = da, db1, db2
	}

	// Split #1: root -> (childA, childB)
	cap1, err := NewSourceCapture(part1, replicatedstate.TransitionCaptureTableName, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.machine.BeginTransitionCapture(cap1); err != nil {
		t.Fatal(err)
	}
	cut1, err := root.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var artBuf1 bytes.Buffer
	artOpts1 := ChildArtifactOptions{TargetChunkBytes: MinChildArtifactChunkBytes}
	artOpts1.Writers[1] = &artBuf1
	artOpts1.PayloadBuffers[1] = make([]byte, 0, MaxChildArtifactChunkBytes)
	var artWS1 ChildArtifactWorkspace
	set1, err := part1.WriteChildArtifacts(cut1, artOpts1, &artWS1)
	if closeErr := cut1.Close(); err != nil || closeErr != nil {
		t.Fatalf("split1 artifacts err=%v close=%v", err, closeErr)
	}
	tail1, err := part1.InitialTailCursor(set1)
	if err != nil {
		t.Fatal(err)
	}

	childBDir := t.TempDir()
	childBSys, childBSysF := openQualTable(t, childBDir, "system", durable.Options{OpaqueValues: true}, true)
	childBUser, childBUserF := openQualTable(t, childBDir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	childBCap, childBCapF := openQualTable(t, childBDir, replicatedstate.TransitionCaptureTableName, qualCaptureOptions(), true)
	childBTxn, err := durable.NewTxnLog(childBDir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stageB, err := NewChildStage(part1, set1.Children[1], childBUser, nil)
	if err != nil {
		t.Fatal(err)
	}
	var stageBCursorRaw []byte
	persistB := func(raw []byte) error {
		stageBCursorRaw = append(stageBCursorRaw[:0], raw...)
		return nil
	}
	if _, err := stageB.ReceiveArtifact(bytes.NewReader(artBuf1.Bytes()), persistB); err != nil {
		t.Fatal(err)
	}
	root.applyConfAndSeal(t, childARange)
	drainQualTail(t, part1, cap1, &tail1, stageB, persistB)
	stageBCursor, ok := stageB.Cursor()
	if !ok {
		t.Fatal("missing stageB cursor")
	}
	var cutWS1 CutoverWorkspace
	cert1, err := part1.CertifyCutover(cap1, tail1, []ChildStageCursor{stageBCursor}, &cutWS1)
	if err != nil {
		t.Fatalf("CertifyCutover #1: %v", err)
	}

	childBBinding := replicatedstate.Binding{
		ClusterID: rootBinding.ClusterID, ClusterIncarnation: rootBinding.ClusterIncarnation,
		TopologyRecoveryEpoch: rootBinding.TopologyRecoveryEpoch,
		ShardIncarnation:      sourceCaptureID(95), GroupID: sourceCaptureID(96),
		ActivePolicyGeneration: rootBinding.ActivePolicyGeneration, ProtectionEpoch: rootBinding.ProtectionEpoch,
		Distribution: "orders", Shard: "shard-b",
		AllocationGeneration: uint64(part1.children[1].AllocationGeneration),
		OwnershipEpoch:       uint64(part1.children[1].OwnershipEpoch),
		SchemaGeneration:     1,
		RoutingVersion:       uint64(part1.target),
		RouteGeneration:      cert1.SourceCoordinates().RouteGeneration,
		OwnedRange:           childBRange,
	}
	childBOpts := qualMachineOptions(t, childBCap, 1, childBUser.MaxBatchDocuments())
	childBMachine, _, _, err := stageB.InitializeReplicatedChild(cert1, ChildActivationTarget{
		Binding:         childBBinding,
		StaticBootstrap: qualBootstrapSnapshot(),
		System:          qualTableTarget(childBSys, true),
		User:            replicatedstate.UserTable{Name: "docs", Target: qualTableTarget(childBUser, false)},
		TxnLog:          childBTxn,
		MachineOptions:  childBOpts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChild childB: %v", err)
	}
	childB := &qualShard{
		dir: childBDir, binding: childBBinding, bootstrap: qualBootstrapSnapshot(),
		system: childBSys, relations: []*durable.Table{childBUser}, capture: childBCap,
		txnLog: childBTxn, machineOpts: childBOpts, machine: childBMachine,
		clientID: sourceCaptureID(97), pruneClientID: sourceCaptureID(98),
		files: []*os.File{childBSysF, childBUserF, childBCapF},
	}
	stB := childB.currentState(t)
	childB.applied, childB.term, childB.replicaSetVersion = stB.Applied, stB.LastTerm, stB.ReplicaSetVersion
	t.Cleanup(func() { childB.closeAll() })
	childB.openClientSessions(t, []byte("tenant"))

	// Split #2: Split the NON-RETAINED activated childB -> (grandchildB1 [retained], grandchildB2 [new])
	splitPlan2 := qualPlanBinarySplit(
		t, splitPlan1.Manifest(), "shard-b", uint64(part1.children[1].AllocationGeneration),
		childBRange, part1.target, part1.children[1].OwnershipEpoch,
		mid2, "shard-b2", 3, "node-c", 2,
	)
	part2, err := NewPartitioner(splitPlan2, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}
	cap2, err := NewSourceCapture(part2, replicatedstate.TransitionCaptureTableName, childB.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := childB.machine.BeginTransitionCapture(cap2); err != nil {
		t.Fatalf("BeginTransitionCapture on non-retained childB: %v", err)
	}
	cut2, err := childB.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var artBuf2 bytes.Buffer
	artOpts2 := ChildArtifactOptions{TargetChunkBytes: MinChildArtifactChunkBytes}
	artOpts2.Writers[1] = &artBuf2
	artOpts2.PayloadBuffers[1] = make([]byte, 0, MaxChildArtifactChunkBytes)
	var artWS2 ChildArtifactWorkspace
	set2, err := part2.WriteChildArtifacts(cut2, artOpts2, &artWS2)
	if closeErr := cut2.Close(); err != nil || closeErr != nil {
		t.Fatalf("split2 artifacts err=%v close=%v", err, closeErr)
	}
	tail2, err := part2.InitialTailCursor(set2)
	if err != nil {
		t.Fatal(err)
	}

	b2Dir := t.TempDir()
	b2Sys, b2SysF := openQualTable(t, b2Dir, "system", durable.Options{OpaqueValues: true}, true)
	b2User, b2UserF := openQualTable(t, b2Dir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	b2Cap, b2CapF := openQualTable(t, b2Dir, replicatedstate.TransitionCaptureTableName, qualCaptureOptions(), true)
	b2Txn, err := durable.NewTxnLog(b2Dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stageB2, err := NewChildStage(part2, set2.Children[1], b2User, nil)
	if err != nil {
		t.Fatal(err)
	}
	var stageB2CursorRaw []byte
	persistB2 := func(raw []byte) error {
		stageB2CursorRaw = append(stageB2CursorRaw[:0], raw...)
		return nil
	}
	if _, err := stageB2.ReceiveArtifact(bytes.NewReader(artBuf2.Bytes()), persistB2); err != nil {
		t.Fatal(err)
	}

	// Tail write on childB before seal
	newB2K, newB2D, _ := qualDocInRange(t, prog, grandB2Range, "b2-tail", nextIdx)
	childB.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
		Relation:  1,
		Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: []byte(newB2K), Value: newB2D}},
	})
	oracle[newB2K] = newB2D

	childB.applyConfAndSeal(t, grandB1Range)
	drainQualTail(t, part2, cap2, &tail2, stageB2, persistB2)
	stageB2Cursor, ok := stageB2.Cursor()
	if !ok {
		t.Fatal("missing stageB2 cursor")
	}
	var cutWS2 CutoverWorkspace
	cert2, err := part2.CertifyCutover(cap2, tail2, []ChildStageCursor{stageB2Cursor}, &cutWS2)
	if err != nil {
		t.Fatalf("CertifyCutover #2: %v", err)
	}
	b2Binding := replicatedstate.Binding{
		ClusterID: rootBinding.ClusterID, ClusterIncarnation: rootBinding.ClusterIncarnation,
		TopologyRecoveryEpoch: rootBinding.TopologyRecoveryEpoch,
		ShardIncarnation:      sourceCaptureID(99), GroupID: sourceCaptureID(100),
		ActivePolicyGeneration: rootBinding.ActivePolicyGeneration, ProtectionEpoch: rootBinding.ProtectionEpoch,
		Distribution: "orders", Shard: "shard-b2",
		AllocationGeneration: uint64(part2.children[1].AllocationGeneration),
		OwnershipEpoch:       uint64(part2.children[1].OwnershipEpoch),
		SchemaGeneration:     1,
		RoutingVersion:       uint64(part2.target),
		RouteGeneration:      cert2.SourceCoordinates().RouteGeneration,
		OwnedRange:           grandB2Range,
	}
	b2Opts := qualMachineOptions(t, b2Cap, 1, b2User.MaxBatchDocuments())
	b2Machine, _, _, err := stageB2.InitializeReplicatedChild(cert2, ChildActivationTarget{
		Binding:         b2Binding,
		StaticBootstrap: qualBootstrapSnapshot(),
		System:          qualTableTarget(b2Sys, true),
		User:            replicatedstate.UserTable{Name: "docs", Target: qualTableTarget(b2User, false)},
		TxnLog:          b2Txn,
		MachineOptions:  b2Opts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChild grandchildB2: %v", err)
	}
	t.Cleanup(func() {
		_ = b2Txn.Close()
		_ = b2Sys.Close()
		_ = b2User.Close()
		_ = b2Cap.Close()
		_ = b2SysF.Close()
		_ = b2UserF.Close()
		_ = b2CapF.Close()
	})

	// Prune childB (now grandchildB1)
	op2 := sha256.Sum256([]byte("non-retained-descendant-op-2"))
	proof2, err := NewRetainedPruneAuthorityProof(part2, cert2, splitPlan2.Manifest(), cert2.SourceCoordinates().RouteGeneration, op2)
	if err != nil {
		t.Fatal(err)
	}
	pruner2, err := NewCertifiedRetainedPruner(part2, cert2, proof2, nil)
	if err != nil {
		t.Fatal(err)
	}
	var pruneWS2 RetainedPruneWorkspace
	for steps := 0; steps < 100 && pruner2.Cursor().Phase() != RetainedPruneComplete; steps++ {
		snap, err := childB.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		batch, hasBatch, err := pruner2.Advance(snap, cap2, RetainedPruneLimits{MaxKeys: 2, MaxKeyBytes: 1024, MaxScanRows: 8}, func([]byte) error { return nil }, &pruneWS2)
		if closeErr := snap.Close(); err != nil || closeErr != nil {
			t.Fatalf("pruner2 step=%d err=%v close=%v", steps, err, closeErr)
		}
		if hasBatch {
			childB.applyPruneBatch(t, batch, cert2, op2)
		}
	}
	if err := part2.VerifyRetainedPruneCompletion(cert2, op2, pruner2.Cursor()); err != nil {
		t.Fatalf("VerifyRetainedPruneCompletion #2: %v", err)
	}

	// Verify exact disjoint partition across grandchildB1 and grandchildB2!
	gotB1 := qualSnapshotMap(t, childB.machine, 1)
	gotB2 := qualSnapshotMap(t, b2Machine, 1)
	wantB1, wantB2 := make(map[string][]byte), make(map[string][]byte)
	var docWS distribution.DocumentPointWorkspace
	for k, v := range oracle {
		pt, err := prog.Point(v, &docWS)
		if err != nil {
			t.Fatal(err)
		}
		if grandB1Range.Contains(pt) {
			wantB1[k] = v
		} else if grandB2Range.Contains(pt) {
			wantB2[k] = v
		}
	}
	if len(gotB1) != len(wantB1) || len(gotB2) != len(wantB2) {
		t.Fatalf("counts b1=%d/%d b2=%d/%d", len(gotB1), len(wantB1), len(gotB2), len(wantB2))
	}
	for k, want := range wantB1 {
		if !bytes.Equal(gotB1[k], want) {
			t.Fatalf("grandchildB1 key %q mismatch", k)
		}
	}
	for k, want := range wantB2 {
		if !bytes.Equal(gotB2[k], want) {
			t.Fatalf("grandchildB2 key %q mismatch", k)
		}
	}
}
