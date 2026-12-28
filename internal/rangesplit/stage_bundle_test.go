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

func (partitioner *Partitioner) newChildStageBundle(
	expected ChildArtifactManifest,
	collections []*durable.Table,
	persistedCursor []byte,
) (*ChildStage, error) {
	return NewChildStageBundleWithOptions(
		partitioner, expected, collections, persistedCursor, ChildStageOptions{},
	)
}

func TestChildStageBundleRejectsSwappedRelationKinds(t *testing.T) {
	const bucketBits = distribution.DefaultVirtualBucketBits
	var mid distribution.KeyspacePoint
	mid[0] = 0x80
	rootRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	nonUniqueProf := qualGlobalIndexProfile(95, 7, false)
	uniqueProf := qualGlobalIndexProfile(96, 7, true)

	manifest, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID: "shard-root", Range: rootRange, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	plan := qualPlanBinarySplit(t, manifest, "shard-root", 1, rootRange, 1, 1, mid, "shard-right", 2, "node-b", 1)
	basePart, err := NewPartitioner(plan, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}
	sourceBinding := replicatedstate.Binding{
		ClusterID: sourceCaptureID(71), ClusterIncarnation: sourceCaptureID(72),
		TopologyRecoveryEpoch: 3, ShardIncarnation: sourceCaptureID(73), GroupID: sourceCaptureID(74),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 3,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	source, srcManifest := newQualBundleShard(t, sourceBinding, nonUniqueProf, uniqueProf)
	part, err := basePart.BindRelations(BundleProfile{
		SchemaGeneration: 3,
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
		t.Fatalf("WriteChildArtifacts err=%v close=%v", err, closeErr)
	}

	dir := t.TempDir()
	jsonCol, jsonF := openQualTable(t, dir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	idx1Col, idx1F := openQualTable(t, dir, "idx1", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	idx2Col, idx2F := openQualTable(t, dir, "idx2", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	opaqueCol, opaqueF := openQualTable(t, dir, "opaque", durable.Options{OpaqueValues: true, MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	t.Cleanup(func() {
		_ = jsonCol.Close()
		_ = idx1Col.Close()
		_ = idx2Col.Close()
		_ = opaqueCol.Close()
		_ = jsonF.Close()
		_ = idx1F.Close()
		_ = idx2F.Close()
		_ = opaqueF.Close()
	})

	// Opaque table in JSON slot 0 must fail.
	if _, err := part.newChildStageBundle(set.Children[1], []*durable.Table{opaqueCol, idx1Col, idx2Col}, nil); err == nil {
		t.Fatal("child stage bundle accepted opaque collection for RelationJSON")
	}
	// Opaque table in GlobalIndex slot 1 must fail.
	if _, err := part.newChildStageBundle(set.Children[1], []*durable.Table{jsonCol, opaqueCol, idx2Col}, nil); err == nil {
		t.Fatal("child stage bundle accepted opaque collection for RelationGlobalIndex")
	}
	// Correct non-opaque tables succeed.
	if _, err := part.newChildStageBundle(set.Children[1], []*durable.Table{jsonCol, idx1Col, idx2Col}, nil); err != nil {
		t.Fatalf("child stage bundle rejected valid collection bundle: %v", err)
	}
}

func TestChildStageBundleCrashMidMultiRelationTailBatch(t *testing.T) {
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

	nonUniqueProf := qualGlobalIndexProfile(97, 7, false)
	uniqueProf := qualGlobalIndexProfile(98, 7, true)

	manifest, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID: "shard-root", Range: rootRange, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	plan := qualPlanBinarySplit(t, manifest, "shard-root", 1, rootRange, 1, 1, mid, "shard-right", 2, "node-b", 1)
	basePart, err := NewPartitioner(plan, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}
	sourceBinding := replicatedstate.Binding{
		ClusterID: sourceCaptureID(81), ClusterIncarnation: sourceCaptureID(82),
		TopologyRecoveryEpoch: 3, ShardIncarnation: sourceCaptureID(83), GroupID: sourceCaptureID(84),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 3,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	source, srcManifest := newQualBundleShard(t, sourceBinding, nonUniqueProf, uniqueProf)
	source.openClientSessions(t, []byte("tenant"))

	part, err := basePart.BindRelations(BundleProfile{
		SchemaGeneration: 3,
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
		t.Fatalf("WriteChildArtifacts err=%v close=%v", err, closeErr)
	}
	tail, err := part.InitialTailCursor(set)
	if err != nil {
		t.Fatal(err)
	}

	rightDir := t.TempDir()
	rDocs, rDocsF := openQualTable(t, rightDir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx1, rIdx1F := openQualTable(t, rightDir, "docs_idx_email", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx2, rIdx2F := openQualTable(t, rightDir, "docs_idx_code", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	t.Cleanup(func() {
		_ = rDocs.Close()
		_ = rIdx1.Close()
		_ = rIdx2.Close()
		_ = rDocsF.Close()
		_ = rIdx1F.Close()
		_ = rIdx2F.Close()
	})

	stage, err := part.newChildStageBundle(set.Children[1], []*durable.Table{rDocs, rIdx1, rIdx2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var persistedCursor []byte
	persist := func(raw []byte) error {
		persistedCursor = append(persistedCursor[:0], raw...)
		return nil
	}
	if _, err := stage.ReceiveArtifact(bytes.NewReader(artBuf.Bytes()), persist); err != nil {
		t.Fatal(err)
	}

	// Commit one atomic multi-relation batch touching Relation 1 AND Relation 2 in rightRange.
	rk, rd, _ := qualDocInRange(t, prog, rightRange, "crash-r", 1)
	var rIdxKey []byte
	for i := 0; i < 64; i++ {
		k := qualGlobalIndexKey(t, nonUniqueProf, fmt.Sprintf("crash-%02d@example.com", i), "loc-crash")
		if pt, ok := nonUniqueProf.GlobalIndexStorageKeyPoint(k); ok && rightRange.Contains(pt) {
			rIdxKey = k
			break
		}
	}
	if rIdxKey == nil {
		t.Fatal("failed to find rightRange global index key")
	}
	rIdxVal := qualGlobalIndexLocator(t, "loc-crash-val")
	source.applyUserBatch(t, []byte("tenant"),
		replication.RelationMutationBatch{
			Relation:  1,
			Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: []byte(rk), Value: rd}},
		},
		replication.RelationMutationBatch{
			Relation:  2,
			Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: rIdxKey, Value: rIdxVal}},
		},
	)

	// Translate the exact multi-relation tail entry for child 1 and simulate a
	// crash mid-applyTailOperations inside the sink:
	// 1. Persist the preimage receipt cursor (pendingBatchDigest = batch.Digest).
	// 2. Apply ONLY Relation 1's Put to rDocs, leaving Relation 2 unapplied.
	// 3. Reopen ChildStageBundle from persisted receipt cursor and replay exact batch.
	var capWS SourceCaptureWorkspace
	entry, ok, err := cap.NextTailEntry(tail, &capWS)
	if err != nil || !ok {
		t.Fatalf("NextTailEntry err=%v ok=%v", err, ok)
	}
	var tailWS TailWorkspace
	var reopened *ChildStage
	sinks := []TailSink{
		func(TailBatch) error { return nil },
		func(batch TailBatch) error {
			cur, ok := stage.Cursor()
			if !ok {
				return fmt.Errorf("missing cursor")
			}
			receipt := cur
			receipt.pendingBatchDigest = batch.Digest
			receiptRaw, err := AppendChildStageCursor(nil, &receipt)
			if err != nil {
				return err
			}
			if err := rDocs.Update(func(wb *durable.WriteBatch) error {
				return wb.Put([]byte(rk), rd)
			}); err != nil {
				return err
			}
			reopened, err = part.newChildStageBundle(set.Children[1], []*durable.Table{rDocs, rIdx1, rIdx2}, receiptRaw)
			if err != nil {
				return fmt.Errorf("reopen after partial multi-relation apply: %w", err)
			}
			return reopened.ApplyTailBatch(batch, persist)
		},
	}
	nextTail, _, err := part.TranslateTailEntry(tail, entry, sinks, &tailWS)
	if err != nil {
		t.Fatalf("TranslateTailEntry + crash replay: %v", err)
	}
	tail = nextTail

	// Seal and certify cutover, then verify reopened sealed image audit passes!
	source.applyConfAndSeal(t, leftRange)
	drainQualTail(t, part, cap, &tail, reopened, persist)
	if !tail.Sealed() {
		t.Fatal("tail not sealed")
	}
	// Reopen sealed ChildStageBundle to force full multi-relation verifySealedImage audit.
	sealedReopened, err := part.newChildStageBundle(set.Children[1], []*durable.Table{rDocs, rIdx1, rIdx2}, persistedCursor)
	if err != nil {
		t.Fatalf("verifySealedImage after mid-batch crash recovery failed: %v", err)
	}
	sealedCur, ok := sealedReopened.Cursor()
	if !ok || sealedCur.Phase() != ChildStageSealed {
		t.Fatalf("expected sealed cursor, got ok=%v phase=%v", ok, sealedCur.Phase())
	}
	var cutWS CutoverWorkspace
	if _, err := part.CertifyCutover(cap, tail, []ChildStageCursor{sealedCur}, &cutWS); err != nil {
		t.Fatalf("CertifyCutover: %v", err)
	}
}
