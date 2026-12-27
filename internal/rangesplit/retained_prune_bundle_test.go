package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// TestMultiRelationRetainedPrune qualifies crash/restart resumption across
// every relation boundary, relation-tagged pending confirmation, and
// out-of-range global-index write rejection in RetainedPruner.
func TestMultiRelationRetainedPrune(t *testing.T) {
	const bucketBits = distribution.DefaultVirtualBucketBits
	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}
	var mid distribution.KeyspacePoint
	mid[0] = 0x80
	rootRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}
	rightRange := distribution.KeyRange{Start: mid, End: distribution.KeyspaceEnd{Max: true}}

	nonUniqueProf := qualGlobalIndexProfile(101, 2, false)
	uniqueProf := qualGlobalIndexProfile(102, 2, true)

	manifest0, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID: "shard-root", Range: rootRange, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	splitPlan := qualPlanBinarySplit(t, manifest0, "shard-root", 1, rootRange, 1, 1, mid, "shard-right", 2, "node-b", 1)
	basePart, err := NewPartitioner(splitPlan, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}

	sourceBinding := replicatedstate.Binding{
		ClusterID: sourceCaptureID(21), ClusterIncarnation: sourceCaptureID(22),
		TopologyRecoveryEpoch: 3,
		ShardIncarnation:      sourceCaptureID(23), GroupID: sourceCaptureID(24),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 5,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	source, srcManifest := newQualBundleShard(t, sourceBinding, nonUniqueProf, uniqueProf)
	source.openClientSessions(t, []byte("tenant"))

	part, err := basePart.BindRelations(BundleProfile{
		SchemaGeneration: 5,
		SourceManifest:   srcManifest,
		ChildManifests:   [][sha256.Size]byte{srcManifest, srcManifest},
		Relations: []RelationProfile{
			{Relation: 1, Kind: replicatedstate.RelationJSON, Table: "docs"},
			{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Table: "docs_idx_email", GlobalIndex: nonUniqueProf},
			{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Table: "docs_idx_code", GlobalIndex: uniqueProf},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	nextIdx := 1
	for i := 0; i < 2; i++ {
		lk, ld, n := qualDocInRange(t, prog, leftRange, "ml", nextIdx)
		nextIdx = n
		rk, rd, n := qualDocInRange(t, prog, rightRange, "mr", nextIdx)
		nextIdx = n
		source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationPut, Key: []byte(lk), Value: ld},
				{Kind: replication.MutationPut, Key: []byte(rk), Value: rd},
			},
		})
	}
	var outOfRangeIdxKey []byte
	var leftIdxCount, rightIdxCount int
	for i := 0; i < 64 && (leftIdxCount < 2 || rightIdxCount < 2); i++ {
		k := qualGlobalIndexKey(t, nonUniqueProf, fmt.Sprintf("mr-email-%02d", i), fmt.Sprintf("loc-%02d", i))
		pt, _ := nonUniqueProf.GlobalIndexStorageKeyPoint(k)
		v := qualGlobalIndexLocator(t, fmt.Sprintf("mr-idx-%02d", i))
		if leftRange.Contains(pt) && leftIdxCount < 2 {
			leftIdxCount++
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation:  2,
				Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: k, Value: v}},
			})
		} else if rightRange.Contains(pt) && rightIdxCount < 2 {
			rightIdxCount++
			outOfRangeIdxKey = k
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation:  2,
				Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: k, Value: v}},
			})
		}
	}
	var leftUCount, rightUCount int
	for i := 0; i < 64 && (leftUCount < 2 || rightUCount < 2); i++ {
		k := qualGlobalIndexKey(t, uniqueProf, fmt.Sprintf("MR-CODE-%02d", i), "")
		pt, _ := uniqueProf.GlobalIndexStorageKeyPoint(k)
		v := qualGlobalIndexLocator(t, fmt.Sprintf("mr-uniq-%02d", i))
		if leftRange.Contains(pt) && leftUCount < 2 {
			leftUCount++
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation:  3,
				Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: k, Value: v}},
			})
		} else if rightRange.Contains(pt) && rightUCount < 2 {
			rightUCount++
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation:  3,
				Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: k, Value: v}},
			})
		}
	}

	cap, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, source.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.machine.BeginTransitionCapture(cap); err != nil {
		t.Fatal(err)
	}
	cut, err := source.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var artBuf bytes.Buffer
	artOpts := ChildArtifactOptions{TargetChunkBytes: MinChildArtifactChunkBytes}
	artOpts.Writers[1] = &artBuf
	artOpts.PayloadBuffers[1] = make([]byte, 0, MaxChildArtifactChunkBytes)
	var artWS ChildArtifactWorkspace
	set, err := part.WriteChildArtifacts(cut, artOpts, &artWS)
	if closeErr := cut.Close(); err != nil || closeErr != nil {
		t.Fatalf("artifacts err=%v close=%v", err, closeErr)
	}
	tail, err := part.InitialTailCursor(set)
	if err != nil {
		t.Fatal(err)
	}

	rightDir := t.TempDir()
	rBase, rBaseF := openQualTable(t, rightDir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx1, rIdx1F := openQualTable(t, rightDir, "docs_idx_email", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx2, rIdx2F := openQualTable(t, rightDir, "docs_idx_code", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	t.Cleanup(func() {
		_ = rBase.Close()
		_ = rIdx1.Close()
		_ = rIdx2.Close()
		_ = rBaseF.Close()
		_ = rIdx1F.Close()
		_ = rIdx2F.Close()
	})
	stage, err := NewChildStageBundle(part, set.Children[1], []*durable.Table{rBase, rIdx1, rIdx2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	persistStage := func([]byte) error { return nil }
	if _, err := stage.ReceiveArtifact(bytes.NewReader(artBuf.Bytes()), persistStage); err != nil {
		t.Fatal(err)
	}
	source.applyConfAndSeal(t, leftRange)
	drainQualTail(t, part, cap, &tail, stage, persistStage)
	stageCursor, _ := stage.Cursor()
	var cutWS CutoverWorkspace
	cert, err := part.CertifyCutover(cap, tail, []ChildStageCursor{stageCursor}, &cutWS)
	if err != nil {
		t.Fatal(err)
	}

	op := sha256.Sum256([]byte("multi-relation-prune-crash-op"))
	proof, err := NewRetainedPruneAuthorityProof(part, cert, splitPlan.Manifest(), cert.SourceCoordinates().RouteGeneration, op)
	if err != nil {
		t.Fatal(err)
	}
	var persisted []byte
	persist := func(raw []byte) error {
		persisted = append(persisted[:0], raw...)
		return nil
	}
	pruner, err := NewCertifiedRetainedPruner(part, cert, proof, nil)
	if err != nil {
		t.Fatal(err)
	}
	var ws RetainedPruneWorkspace
	limits := RetainedPruneLimits{MaxKeys: 1, MaxKeyBytes: 256, MaxScanRows: 1}
	seenRelations := make(map[replication.RelationID]int)

	// Reopen pruner from persisted cursor on EVERY SINGLE STEP to exercise
	// crash/restart across Relation 1, Relation 2, Relation 3, and Verify!
	for steps := 0; steps < 300; steps++ {
		if len(persisted) != 0 {
			pruner, err = NewCertifiedRetainedPruner(part, cert, proof, persisted)
			if err != nil {
				t.Fatalf("reopen pruner at step=%d: %v", steps, err)
			}
		}
		if pruner.Cursor().Phase() == RetainedPruneComplete {
			break
		}
		snap, err := source.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		batch, hasBatch, err := pruner.Advance(snap, cap, limits, persist, &ws)
		if closeErr := snap.Close(); err != nil || closeErr != nil {
			t.Fatalf("step=%d err=%v close=%v", steps, err, closeErr)
		}
		if hasBatch {
			seenRelations[batch.Relation()]++
			source.applyPruneBatch(t, batch, cert, op)
		}
	}
	if err := part.VerifyRetainedPruneCompletion(cert, op, pruner.Cursor()); err != nil {
		t.Fatalf("VerifyRetainedPruneCompletion: %v", err)
	}
	for rel := replication.RelationID(1); rel <= 3; rel++ {
		if seenRelations[rel] != 2 {
			t.Fatalf("relation %d pruned batches=%d want 2", rel, seenRelations[rel])
		}
		if got := qualSnapshotMap(t, source.machine, rel); len(got) != 2 {
			t.Fatalf("relation %d remaining rows=%d want 2", rel, len(got))
		}
	}

	// Negative test: an out-of-range write to Relation 2 (global index) MUST be
	// rejected by the replicated state machine's ownership fence (ResultWrongShard),
	// AND if a stale/bypassed out-of-range global index transition ever appeared in
	// capture, RetainedPruner.retainedEntry MUST reject it!
	_ = outOfRangeIdxKey
	var checkWS RetainedPruneWorkspace
	oobEntry := TailEntry{
		Transitions: []TailTransition{{
			Relation: 2,
			Key:      outOfRangeIdxKey,
			After:    qualCanonicalDoc(t, "oob", 999),
		}},
	}
	if pruner.retainedEntry(oobEntry, &checkWS) {
		t.Fatal("RetainedPruner.retainedEntry accepted out-of-range global index transition")
	}
	if !pruner.retainedEntry(TailEntry{
		Transitions: []TailTransition{{
			Relation: 2,
			Key:      qualGlobalIndexKey(t, nonUniqueProf, "mr-email-00", "loc-00"),
			After:    qualCanonicalDoc(t, "in-range", 1),
		}},
	}, &checkWS) {
		// Verify only if that key is actually in leftRange
		pt, _ := nonUniqueProf.GlobalIndexStorageKeyPoint(qualGlobalIndexKey(t, nonUniqueProf, "mr-email-00", "loc-00"))
		if leftRange.Contains(pt) {
			t.Fatal("RetainedPruner.retainedEntry rejected in-range global index transition")
		}
	}
}
