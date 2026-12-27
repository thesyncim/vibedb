package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func qualGlobalIndexProfile(indexID, incarnation uint64, unique bool) replicatedstate.GlobalIndexProfile {
	return replicatedstate.GlobalIndexProfile{
		IndexID: indexID, Incarnation: incarnation,
		LocatorCount: 1, Unique: unique,
		KeyEncoding:   replicatedstate.GlobalIndexKeyCanonicalTuple,
		KeyArity:      1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}
}

func qualGlobalIndexLocator(t testing.TB, rowID string) []byte {
	t.Helper()
	raw := []byte(fmt.Sprintf(`[%q]`, rowID))
	canon, err := vibejson.AppendCanonicalize(nil, raw)
	if err != nil {
		t.Fatal(err)
	}
	return canon
}

func qualGlobalIndexKey(t testing.TB, profile replicatedstate.GlobalIndexProfile, idxVal, locatorVal string) []byte {
	t.Helper()
	tuple, err := distribution.CurrentTupleCodec.AppendTuple(nil, []distribution.Scalar{distribution.NewString(idxVal)})
	if err != nil {
		t.Fatal(err)
	}
	if profile.Unique {
		return tuple
	}
	loc, err := distribution.CurrentTupleCodec.AppendTuple(nil, []distribution.Scalar{distribution.NewString(locatorVal)})
	if err != nil {
		t.Fatal(err)
	}
	return append(tuple, loc...)
}

func newQualBundleShard(
	t *testing.T,
	binding replicatedstate.Binding,
	nonUniqueProfile, uniqueProfile replicatedstate.GlobalIndexProfile,
) (*qualShard, [sha256.Size]byte) {
	t.Helper()
	dir := t.TempDir()
	s := &qualShard{
		dir:               dir,
		binding:           binding,
		bootstrap:         qualBootstrapSnapshot(),
		applied:           1,
		term:              1,
		replicaSetVersion: 1,
		clientID:          sourceCaptureID(71),
		pruneClientID:     sourceCaptureID(72),
	}
	sysCol, sysFile := openQualTable(t, dir, "system", durable.Options{OpaqueValues: true}, true)
	baseCol, baseFile := openQualTable(t, dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	idx1Col, idx1File := openQualTable(t, dir, "docs_idx_email", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	idx2Col, idx2File := openQualTable(t, dir, "docs_idx_code", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	capCol, capFile := openQualTable(t, dir, replicatedstate.TransitionCaptureTableName, qualCaptureOptions(), true)
	s.system = sysCol
	s.relations = []*durable.Table{baseCol, idx1Col, idx2Col}
	s.capture = capCol
	s.files = []*os.File{sysFile, baseFile, idx1File, idx2File, capFile}

	s.relSpecs = []replicatedstate.RelationTable{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: qualTableTarget(baseCol, false)},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", Target: qualTableTarget(idx1Col, false, qualMutationValidator{global: &nonUniqueProfile}), GlobalIndex: nonUniqueProfile},
		{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_code", Target: qualTableTarget(idx2Col, false, qualMutationValidator{global: &uniqueProfile}), GlobalIndex: uniqueProfile},
	}

	txnLog, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s.txnLog = txnLog
	s.machineOpts = qualMachineOptions(t, capCol, 3, baseCol.MaxBatchDocuments()*3)

	m, err := replicatedstate.OpenBundle(
		binding, s.bootstrap,
		qualTableTarget(sysCol, true),
		s.relSpecs, txnLog, s.machineOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	s.machine = m
	if _, err := s.machine.InstallSnapshot(s.bootstrap); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.closeAll() })
	snap, err := s.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	manifestDigest := snap.Fence().RelationManifestDigest
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	return s, manifestDigest
}

func (s *qualShard) reopenBundle(
	t *testing.T,
	nonUniqueProfile, uniqueProfile replicatedstate.GlobalIndexProfile,
) {
	t.Helper()
	s.closeAll()

	sysFile := openQualFile(t, s.dir, "system")
	baseFile := openQualFile(t, s.dir, "docs")
	idx1File := openQualFile(t, s.dir, "docs_idx_email")
	idx2File := openQualFile(t, s.dir, "docs_idx_code")
	capFile := openQualFile(t, s.dir, replicatedstate.TransitionCaptureTableName)
	relOpts := durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}
	cols, txnLog, err := durable.OpenTablesWithTransactions(s.dir, durable.TxnLogOptions{}, []durable.TransactionTableOpen{
		{File: sysFile, Options: durable.Options{OpaqueValues: true}},
		{File: baseFile, Options: relOpts},
		{File: idx1File, Options: relOpts},
		{File: idx2File, Options: relOpts},
		{File: capFile, Options: qualCaptureOptions()},
	})
	if err != nil {
		_ = sysFile.Close()
		_ = baseFile.Close()
		_ = idx1File.Close()
		_ = idx2File.Close()
		_ = capFile.Close()
		t.Fatalf("OpenTablesWithTransactions bundle: %v", err)
	}
	sysCol, baseCol, idx1Col, idx2Col, capCol := cols[0], cols[1], cols[2], cols[3], cols[4]
	s.system = sysCol
	s.relations = []*durable.Table{baseCol, idx1Col, idx2Col}
	s.capture = capCol
	s.txnLog = txnLog
	s.files = []*os.File{sysFile, baseFile, idx1File, idx2File, capFile}

	s.relSpecs = []replicatedstate.RelationTable{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: qualTableTarget(baseCol, false)},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", Target: qualTableTarget(idx1Col, false, qualMutationValidator{global: &nonUniqueProfile}), GlobalIndex: nonUniqueProfile},
		{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_code", Target: qualTableTarget(idx2Col, false, qualMutationValidator{global: &uniqueProfile}), GlobalIndex: uniqueProfile},
	}

	s.machineOpts = qualMachineOptions(t, capCol, 3, baseCol.MaxBatchDocuments()*3)

	m, err := replicatedstate.OpenBundle(
		s.binding, s.bootstrap,
		qualTableTarget(sysCol, true),
		s.relSpecs, txnLog, s.machineOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	s.machine = m
	st := s.currentState(t)
	s.binding = st.Binding
	s.applied = st.Applied
	s.term = st.LastTerm
	s.replicaSetVersion = st.ReplicaSetVersion
}

// TestGlobalIndexRangeSplitEndToEnd qualifies end-to-end online splitting of a
// multi-relation shard carrying both non-unique (locator-suffixed) and unique
// global secondary index relations, verifying artifact partitioning, tail
// catch-up, cutover certification, bundle activation, multi-relation retained
// prune, reopen durability, and exact entry-by-entry routing with zero lost or
// duplicated locator entries.
func TestGlobalIndexRangeSplitEndToEnd(t *testing.T) {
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

	nonUniqueProf := qualGlobalIndexProfile(91, 7, false)
	uniqueProf := qualGlobalIndexProfile(92, 7, true)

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
		ClusterID: sourceCaptureID(11), ClusterIncarnation: sourceCaptureID(12),
		TopologyRecoveryEpoch: 3,
		ShardIncarnation:      sourceCaptureID(13), GroupID: sourceCaptureID(14),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 3,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	source, srcManifest := newQualBundleShard(t, sourceBinding, nonUniqueProf, uniqueProf)
	source.openClientSessions(t, []byte("tenant"))

	profile := BundleProfile{
		SchemaGeneration: 3,
		SourceManifest:   srcManifest,
		ChildManifests:   [][sha256.Size]byte{srcManifest, srcManifest},
		Relations: []RelationProfile{
			{Relation: 1, Kind: replicatedstate.RelationJSON, Table: "docs"},
			{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Table: "docs_idx_email", GlobalIndex: nonUniqueProf},
			{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Table: "docs_idx_code", GlobalIndex: uniqueProf},
		},
	}
	part, err := basePart.BindRelations(profile)
	if err != nil {
		t.Fatalf("BindRelations: %v", err)
	}

	oracle := [4]map[string][]byte{
		nil,
		make(map[string][]byte),
		make(map[string][]byte),
		make(map[string][]byte),
	}

	nextIdx := 1
	for i := 0; i < 6; i++ {
		lk, ld, n := qualDocInRange(t, prog, leftRange, "base-l", nextIdx)
		nextIdx = n
		rk, rd, n := qualDocInRange(t, prog, rightRange, "base-r", nextIdx)
		nextIdx = n
		source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
			Relation: 1,
			Mutations: []replication.Mutation{
				{Kind: replication.MutationPut, Key: []byte(lk), Value: ld},
				{Kind: replication.MutationPut, Key: []byte(rk), Value: rd},
			},
		})
		oracle[1][lk] = ld
		oracle[1][rk] = rd
	}

	var leftEmailKeys, rightEmailKeys [][]byte
	var leftCodeKeys, rightCodeKeys [][]byte
	for i := 0; i < 64 && (len(leftEmailKeys) < 4 || len(rightEmailKeys) < 4); i++ {
		email := fmt.Sprintf("user-%02d@example.com", i)
		k1 := qualGlobalIndexKey(t, nonUniqueProf, email, fmt.Sprintf("row-a-%02d", i))
		k2 := qualGlobalIndexKey(t, nonUniqueProf, email, fmt.Sprintf("row-b-%02d", i))
		pt, ok := nonUniqueProf.GlobalIndexStorageKeyPoint(k1)
		if !ok {
			t.Fatalf("invalid non-unique key %x", k1)
		}
		v1 := qualGlobalIndexLocator(t, fmt.Sprintf("loc-a-%02d", i))
		v2 := qualGlobalIndexLocator(t, fmt.Sprintf("loc-b-%02d", i))
		if leftRange.Contains(pt) && len(leftEmailKeys) < 4 {
			leftEmailKeys = append(leftEmailKeys, k1, k2)
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation: 2,
				Mutations: []replication.Mutation{
					{Kind: replication.MutationPutAbsentOrEqual, Key: k1, Value: v1},
					{Kind: replication.MutationPutAbsentOrEqual, Key: k2, Value: v2},
				},
			})
			oracle[2][string(k1)] = v1
			oracle[2][string(k2)] = v2
		} else if rightRange.Contains(pt) && len(rightEmailKeys) < 4 {
			rightEmailKeys = append(rightEmailKeys, k1, k2)
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation: 2,
				Mutations: []replication.Mutation{
					{Kind: replication.MutationPutAbsentOrEqual, Key: k1, Value: v1},
					{Kind: replication.MutationPutAbsentOrEqual, Key: k2, Value: v2},
				},
			})
			oracle[2][string(k1)] = v1
			oracle[2][string(k2)] = v2
		}
	}
	for i := 0; i < 64 && (len(leftCodeKeys) < 4 || len(rightCodeKeys) < 4); i++ {
		k := qualGlobalIndexKey(t, uniqueProf, fmt.Sprintf("CODE-%03d", i), "")
		pt, ok := uniqueProf.GlobalIndexStorageKeyPoint(k)
		if !ok {
			t.Fatalf("invalid unique key %x", k)
		}
		v := qualGlobalIndexLocator(t, fmt.Sprintf("code-loc-%03d", i))
		if leftRange.Contains(pt) && len(leftCodeKeys) < 4 {
			leftCodeKeys = append(leftCodeKeys, k)
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation:  3,
				Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: k, Value: v}},
			})
			oracle[3][string(k)] = v
		} else if rightRange.Contains(pt) && len(rightCodeKeys) < 4 {
			rightCodeKeys = append(rightCodeKeys, k)
			source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
				Relation:  3,
				Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: k, Value: v}},
			})
			oracle[3][string(k)] = v
		}
	}

	cap, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, source.capture)
	if err != nil {
		t.Fatal(err)
	}
	if !cap.CaptureAllRelations() {
		t.Fatal("multi-relation SourceCapture did not opt into CaptureAllRelations")
	}
	if err := source.machine.BeginTransitionCapture(cap); err != nil {
		t.Fatalf("BeginTransitionCapture: %v", err)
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
	rightSys, rightSysF := openQualTable(t, rightDir, "system", durable.Options{OpaqueValues: true}, true)
	rightBase, rightBaseF := openQualTable(t, rightDir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	rightIdx1, rightIdx1F := openQualTable(t, rightDir, "docs_idx_email", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	rightIdx2, rightIdx2F := openQualTable(t, rightDir, "docs_idx_code", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	rightCap, rightCapF := openQualTable(t, rightDir, replicatedstate.TransitionCaptureTableName, qualCaptureOptions(), true)
	rightTxn, err := durable.NewTxnLog(rightDir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stageRight, err := NewChildStageBundle(part, set.Children[1], []*durable.Table{rightBase, rightIdx1, rightIdx2}, nil)
	if err != nil {
		t.Fatalf("NewChildStageBundle: %v", err)
	}
	var stageRightRaw []byte
	persistRight := func(raw []byte) error {
		stageRightRaw = append(stageRightRaw[:0], raw...)
		return nil
	}
	if _, err := stageRight.ReceiveArtifact(bytes.NewReader(artBuf.Bytes()), persistRight); err != nil {
		t.Fatalf("ReceiveArtifact bundle: %v", err)
	}

	// Multi-relation concurrent tail writes in ONE atomic command!
	tailRK, tailRD, _ := qualDocInRange(t, prog, rightRange, "base-r-tail", nextIdx)
	updRightEmailVal := qualGlobalIndexLocator(t, "loc-tail-upd")
	prevRightEmailVal := oracle[2][string(rightEmailKeys[0])]
	delRightCodeKey := rightCodeKeys[0]
	prevRightCodeVal := oracle[3][string(delRightCodeKey)]
	source.applyUserBatch(t, []byte("tenant"),
		replication.RelationMutationBatch{
			Relation:  1,
			Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: []byte(tailRK), Value: tailRD}},
		},
		replication.RelationMutationBatch{
			Relation: 2,
			Mutations: []replication.Mutation{{
				Kind:                replication.MutationPutDigestEqual,
				Key:                 rightEmailKeys[0],
				Value:               updRightEmailVal,
				ExpectedValueLength: uint64(len(prevRightEmailVal)),
				ExpectedValueDigest: sha256.Sum256(prevRightEmailVal),
			}},
		},
		replication.RelationMutationBatch{
			Relation: 3,
			Mutations: []replication.Mutation{{
				Kind:                replication.MutationDeleteDigestEqual,
				Key:                 delRightCodeKey,
				ExpectedValueLength: uint64(len(prevRightCodeVal)),
				ExpectedValueDigest: sha256.Sum256(prevRightCodeVal),
			}},
		},
	)
	oracle[1][tailRK] = tailRD
	oracle[2][string(rightEmailKeys[0])] = updRightEmailVal
	delete(oracle[3], string(delRightCodeKey))

	drainQualTail(t, part, cap, &tail, stageRight, persistRight)
	source.applyConfAndSeal(t, leftRange)
	drainQualTail(t, part, cap, &tail, stageRight, persistRight)
	if !tail.Sealed() {
		t.Fatal("global-index split tail not sealed")
	}

	stageRightReopened, err := NewChildStageBundle(part, set.Children[1], []*durable.Table{rightBase, rightIdx1, rightIdx2}, stageRightRaw)
	if err != nil {
		t.Fatalf("reopen sealed ChildStageBundle: %v", err)
	}
	stageCursor, ok := stageRightReopened.Cursor()
	if !ok {
		t.Fatal("missing reopened bundle stage cursor")
	}

	var cutWS CutoverWorkspace
	cert, err := part.CertifyCutover(cap, tail, []ChildStageCursor{stageCursor}, &cutWS)
	if err != nil {
		t.Fatalf("CertifyCutover bundle: %v", err)
	}

	rightBinding := replicatedstate.Binding{
		ClusterID: sourceBinding.ClusterID, ClusterIncarnation: sourceBinding.ClusterIncarnation,
		TopologyRecoveryEpoch: sourceBinding.TopologyRecoveryEpoch,
		ShardIncarnation:      sourceCaptureID(33), GroupID: sourceCaptureID(34),
		ActivePolicyGeneration: sourceBinding.ActivePolicyGeneration, ProtectionEpoch: sourceBinding.ProtectionEpoch,
		Distribution: "orders", Shard: "shard-right",
		AllocationGeneration: uint64(part.children[1].AllocationGeneration),
		OwnershipEpoch:       uint64(part.children[1].OwnershipEpoch),
		SchemaGeneration:     3,
		RoutingVersion:       uint64(part.target),
		RouteGeneration:      cert.SourceCoordinates().RouteGeneration,
		OwnedRange:           rightRange,
	}
	rightRelSpecs := []replicatedstate.RelationTable{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: qualTableTarget(rightBase, false)},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", Target: qualTableTarget(rightIdx1, false, qualMutationValidator{global: &nonUniqueProf}), GlobalIndex: nonUniqueProf},
		{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_code", Target: qualTableTarget(rightIdx2, false, qualMutationValidator{global: &uniqueProf}), GlobalIndex: uniqueProf},
	}
	rightOpts := qualMachineOptions(t, rightCap, 3, rightBase.MaxBatchDocuments()*3)
	rightMachine, rightBaseSnap, _, err := stageRightReopened.InitializeReplicatedChildBundle(cert, ChildBundleActivationTarget{
		Binding:         rightBinding,
		StaticBootstrap: qualBootstrapSnapshot(),
		System:          qualTableTarget(rightSys, true),
		Relations:       rightRelSpecs,
		TxnLog:          rightTxn,
		MachineOptions:  rightOpts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChildBundle: %v", err)
	}
	right := &qualShard{
		dir: rightDir, binding: rightBinding, bootstrap: qualBootstrapSnapshot(),
		system: rightSys, relations: []*durable.Table{rightBase, rightIdx1, rightIdx2},
		relSpecs: rightRelSpecs, capture: rightCap, txnLog: rightTxn,
		machineOpts: rightOpts, machine: rightMachine,
		clientID: sourceCaptureID(81), pruneClientID: sourceCaptureID(82),
		files: []*os.File{rightSysF, rightBaseF, rightIdx1F, rightIdx2F, rightCapF},
	}
	_ = rightBaseSnap
	rightSt := right.currentState(t)
	right.applied, right.term, right.replicaSetVersion = rightSt.Applied, rightSt.LastTerm, rightSt.ReplicaSetVersion
	t.Cleanup(func() { right.closeAll() })

	// Multi-relation retained prune on source (left child), interleaved with in-range global index write!
	op := sha256.Sum256([]byte("global-index-split-op"))
	proof, err := NewRetainedPruneAuthorityProof(part, cert, splitPlan.Manifest(), cert.SourceCoordinates().RouteGeneration, op)
	if err != nil {
		t.Fatal(err)
	}
	pruner, err := NewCertifiedRetainedPruner(part, cert, proof, nil)
	if err != nil {
		t.Fatalf("NewCertifiedRetainedPruner multi-relation: %v", err)
	}
	var prunePersisted []byte
	persistPrune := func(raw []byte) error {
		prunePersisted = append(prunePersisted[:0], raw...)
		return nil
	}
	var pruneWS RetainedPruneWorkspace
	wroteInRangeDuringPrune := false
	for steps := 0; steps < 300; steps++ {
		if pruner.Cursor().Phase() == RetainedPruneComplete {
			break
		}
		snap, err := source.machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		batch, hasBatch, err := pruner.Advance(snap, cap, RetainedPruneLimits{MaxKeys: 2, MaxKeyBytes: 1024, MaxScanRows: 8}, persistPrune, &pruneWS)
		if closeErr := snap.Close(); err != nil || closeErr != nil {
			t.Fatalf("multi-rel prune step=%d err=%v close=%v", steps, err, closeErr)
		}
		if hasBatch {
			source.applyPruneBatch(t, batch, cert, op)
			if !wroteInRangeDuringPrune && batch.Relation() == 2 {
				wroteInRangeDuringPrune = true
				inRangeVal := qualGlobalIndexLocator(t, "loc-in-range-prune")
				prevLeftVal := oracle[2][string(leftEmailKeys[0])]
				source.applyUserBatch(t, []byte("tenant"), replication.RelationMutationBatch{
					Relation: 2,
					Mutations: []replication.Mutation{{
						Kind:                replication.MutationPutDigestEqual,
						Key:                 leftEmailKeys[0],
						Value:               inRangeVal,
						ExpectedValueLength: uint64(len(prevLeftVal)),
						ExpectedValueDigest: sha256.Sum256(prevLeftVal),
					}},
				})
				oracle[2][string(leftEmailKeys[0])] = inRangeVal
			}
		}
	}
	if err := part.VerifyRetainedPruneCompletion(cert, op, pruner.Cursor()); err != nil {
		t.Fatalf("VerifyRetainedPruneCompletion bundle: %v", err)
	}
	if err := source.machine.FinishTransitionCapture(cap, source.currentState(t).Applied); err != nil {
		t.Fatalf("FinishTransitionCapture bundle: %v", err)
	}

	// Reopen BOTH multi-relation shards from disk and verify exact entry-by-entry equality!
	source.reopenBundle(t, nonUniqueProf, uniqueProf)
	right.reopenBundle(t, nonUniqueProf, uniqueProf)

	var ptWS distribution.DocumentPointWorkspace
	for rel := replication.RelationID(1); rel <= 3; rel++ {
		leftRows := qualSnapshotMap(t, source.machine, rel)
		rightRows := qualSnapshotMap(t, right.machine, rel)
		if len(leftRows) == 0 || len(rightRows) == 0 {
			t.Fatalf("relation %d expected non-empty both sides: left=%d right=%d", rel, len(leftRows), len(rightRows))
		}
		combined := make(map[string][]byte, len(oracle[rel]))
		for k, v := range leftRows {
			pt, err := part.RelationPoint(rel, []byte(k), v, &ptWS)
			if err != nil || !leftRange.Contains(pt) {
				t.Fatalf("rel=%d left out-of-range key=%x err=%v", rel, k, err)
			}
			combined[k] = v
		}
		for k, v := range rightRows {
			pt, err := part.RelationPoint(rel, []byte(k), v, &ptWS)
			if err != nil || !rightRange.Contains(pt) {
				t.Fatalf("rel=%d right out-of-range key=%x err=%v", rel, k, err)
			}
			if _, dup := combined[k]; dup {
				t.Fatalf("rel=%d duplicate entry/locator across children: key=%x", rel, k)
			}
			combined[k] = v
		}
		if len(combined) != len(oracle[rel]) {
			t.Fatalf("rel=%d total entries=%d want=%d", rel, len(combined), len(oracle[rel]))
		}
		for k, want := range oracle[rel] {
			got, ok := combined[k]
			if !ok || !bytes.Equal(got, want) {
				t.Fatalf("rel=%d key=%x mismatch: ok=%v got=%x want=%x", rel, k, ok, got, want)
			}
		}
	}
}
