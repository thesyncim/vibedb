package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

type qualShard struct {
	dir               string
	binding           replicatedstate.Binding
	bootstrap         *pb.Snapshot
	system            *durable.Collection
	relations         []*durable.Collection
	relSpecs          []replicatedstate.RelationCollection
	capture           *durable.Collection
	txnLog            *durable.TxnLog
	machineOpts       replicatedstate.Options
	machine           *replicatedstate.Machine
	applied           uint64
	term              uint64
	replicaSetVersion uint64
	clientID          replication.ID128
	clientEpoch       uint64
	clientSeq         uint64
	pruneClientID     replication.ID128
	pruneEpoch        uint64
	pruneSeq          uint64
	files             []*os.File
}

func (s *qualShard) closeAll() {
	s.machine = nil
	if s.txnLog != nil {
		_ = s.txnLog.Close()
		s.txnLog = nil
	}
	if s.system != nil {
		_ = s.system.Close()
		s.system = nil
	}
	for i := range s.relations {
		if s.relations[i] != nil {
			_ = s.relations[i].Close()
			s.relations[i] = nil
		}
	}
	if s.capture != nil {
		_ = s.capture.Close()
		s.capture = nil
	}
	for i := range s.files {
		if s.files[i] != nil {
			_ = s.files[i].Close()
			s.files[i] = nil
		}
	}
	s.files = nil
}

func (s *qualShard) currentState(t testing.TB) replicatedstate.State {
	t.Helper()
	snap, err := s.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	st := snap.State()
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	return st
}

func qualBootstrapSnapshot() *pb.Snapshot {
	index, term := uint64(1), uint64(1)
	return &pb.Snapshot{
		Data: []byte("qual-split-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1}},
		},
	}
}

type qualMutationValidator struct {
	prog   *distribution.DocumentPointProgram
	global *replicatedstate.GlobalIndexProfile
}

func (qualMutationValidator) ValidatePut(key, value []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func (qualMutationValidator) ValidateDelete(key, current []byte, found bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func (v qualMutationValidator) ValidatePutOwnership(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	if v.global != nil {
		pt, ok := v.global.GlobalIndexStorageKeyPoint(key)
		if !ok {
			return replicatedstate.MutationValidationInvalid
		}
		if !owned.Contains(pt) {
			return replicatedstate.MutationValidationWrongShard
		}
		return replicatedstate.MutationValidationAccept
	}
	if v.prog != nil {
		var ws distribution.DocumentPointWorkspace
		pt, err := v.prog.Point(value, &ws)
		if err != nil {
			return replicatedstate.MutationValidationInvalid
		}
		if !owned.Contains(pt) {
			return replicatedstate.MutationValidationWrongShard
		}
		return replicatedstate.MutationValidationAccept
	}
	return replicatedstate.MutationValidationAccept
}

func (v qualMutationValidator) ValidateDeleteOwnership(key, current []byte, found bool, owned distribution.KeyRange) replicatedstate.MutationValidation {
	if !found {
		return replicatedstate.MutationValidationAccept
	}
	return v.ValidatePutOwnership(key, current, owned)
}

func qualCollectionTarget(col *durable.Collection, system bool, validator ...replicatedstate.MutationValidator) replicatedstate.CollectionTarget {
	validation := replicatedstate.ValidationDeterministicMutation
	var digest [32]byte
	var val replicatedstate.MutationValidator
	if system {
		validation = replicatedstate.ValidationOpaqueBinary
	} else {
		digest = sha256.Sum256([]byte("qual-relation-target"))
		if len(validator) != 0 && validator[0] != nil {
			val = validator[0]
		} else {
			prog, _ := distribution.CompileDocumentPointProgram([]string{"/id"}, distribution.DefaultVirtualBucketBits)
			val = qualMutationValidator{prog: prog}
		}
	}
	return replicatedstate.CollectionTarget{
		Collection:       col,
		Validation:       validation,
		ValidationDigest: digest,
		Validator:        val,
		Limits: replicatedstate.CollectionLimits{
			MaxDistinctMutations: col.MaxBatchDocuments(),
			MaxKeyBytes:          col.MaxKeyBytes(),
			MaxDocumentBytes:     col.MaxDocumentBytes(),
			MaxBatchBytes:        col.MaxBatchBytes(),
		},
	}
}

func qualPlanBinarySplit(
	t testing.TB,
	current *distribution.Manifest,
	sourceShard distribution.ShardID,
	sourceAlloc uint64,
	sourceRange distribution.KeyRange,
	sourceRoutingVersion distribution.RoutingVersion,
	sourceOwnershipEpoch distribution.OwnershipEpoch,
	boundary distribution.KeyspacePoint,
	destShard distribution.ShardID,
	destAlloc uint64,
	destLeader distribution.EndpointID,
	allocHighWater uint64,
) *autosplit.SplitPlan {
	t.Helper()
	plan, err := autosplit.PlanSplit(current, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{
				Distribution:         current.Distribution(),
				Shard:                sourceShard,
				AllocationGeneration: distribution.ShardAllocationGeneration(sourceAlloc),
				Range:                sourceRange,
				BucketBits:           distribution.DefaultVirtualBucketBits,
				RoutingVersion:       sourceRoutingVersion,
				OwnershipEpoch:       sourceOwnershipEpoch,
			},
			Kind:          autosplit.RecommendationBinarySplit,
			Boundaries:    [2]distribution.KeyspacePoint{boundary},
			BoundaryCount: 1,
			CandidateBin:  32,
			BenefitPPM:    1,
		},
		RetainChild:         0,
		NextRoutingVersion:  sourceRoutingVersion + 1,
		AllocationHighWater: distribution.ShardAllocationGeneration(allocHighWater),
		Destinations: []autosplit.Destination{{
			Shard:                destShard,
			AllocationGeneration: distribution.ShardAllocationGeneration(destAlloc),
			Leaders:              []distribution.EndpointID{destLeader},
			OwnershipEpoch:       1,
		}},
	})
	if err != nil {
		t.Fatalf("PlanSplit(%s -> %s): %v", sourceShard, destShard, err)
	}
	return plan
}

func openQualCollection(t testing.TB, dir, name string, opts durable.Options, create bool) (*durable.Collection, *os.File) {
	t.Helper()
	path := filepath.Join(dir, name+".vdb")
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	var col *durable.Collection
	if create {
		col, err = durable.Create(f, opts)
	} else {
		col, err = durable.Open(f, opts)
	}
	if err != nil {
		_ = f.Close()
		t.Fatalf("durable %s (create=%v): %v", path, create, err)
	}
	return col, f
}

func qualCaptureOptions() durable.Options {
	maxDoc := max(replicatedstate.MaxTransitionCaptureRecordBytes, 1<<20)
	return durable.Options{
		OpaqueValues:      true,
		MaxKeyBytes:       8,
		MaxDocumentBytes:  maxDoc,
		MaxBatchDocuments: 1,
		MaxBatchBytes:     maxDoc + 8,
	}
}

func qualMachineOptions(t testing.TB, captureCol *durable.Collection, relationCount int, maxMutations int) replicatedstate.Options {
	t.Helper()
	txnMaxCols := relationCount + 2
	if txnMaxCols < 3 {
		txnMaxCols = 3
	}
	maxDocs, err := replicatedstate.RequiredBundleTransactionDocuments(maxMutations, 8, true)
	if err != nil {
		t.Fatal(err)
	}
	return replicatedstate.Options{
		MaxSessions: 32,
		RetryWindow: 8,
		TransitionCaptureTarget: replicatedstate.TransitionCaptureTarget{
			Name:       replicatedstate.TransitionCaptureCollectionName,
			Collection: captureCol,
		},
		TxnLimits: durable.TxnLimits{
			MaxCollections: txnMaxCols,
			MaxDocuments:   maxDocs,
			MaxBytes:       64 << 20,
		},
	}
}

func newQualSingleShard(t *testing.T, binding replicatedstate.Binding) *qualShard {
	t.Helper()
	dir := t.TempDir()
	s := &qualShard{
		dir:               dir,
		binding:           binding,
		bootstrap:         qualBootstrapSnapshot(),
		applied:           1,
		term:              1,
		replicaSetVersion: 1,
		clientID:          sourceCaptureID(41),
		pruneClientID:     sourceCaptureID(42),
	}
	sysCol, sysFile := openQualCollection(t, dir, "system", durable.Options{OpaqueValues: true}, true)
	userCol, userFile := openQualCollection(t, dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	capCol, capFile := openQualCollection(t, dir, replicatedstate.TransitionCaptureCollectionName, qualCaptureOptions(), true)
	s.system = sysCol
	s.relations = []*durable.Collection{userCol}
	s.capture = capCol
	s.files = []*os.File{sysFile, userFile, capFile}

	txnLog, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s.txnLog = txnLog
	s.machineOpts = qualMachineOptions(t, capCol, 1, userCol.MaxBatchDocuments())

	m, err := replicatedstate.Open(
		binding, s.bootstrap,
		qualCollectionTarget(sysCol, true),
		replicatedstate.UserCollection{Name: "docs", Target: qualCollectionTarget(userCol, false)},
		txnLog, s.machineOpts,
	)
	if err != nil {
		t.Fatal(err)
	}
	s.machine = m
	if _, err := s.machine.InstallSnapshot(s.bootstrap); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.closeAll() })
	return s
}

func openQualFile(t testing.TB, dir, name string) *os.File {
	t.Helper()
	path := filepath.Join(dir, name+".vdb")
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	return f
}

func (s *qualShard) reopenSingle(t *testing.T) {
	t.Helper()
	s.closeAll()

	sysFile := openQualFile(t, s.dir, "system")
	userFile := openQualFile(t, s.dir, "docs")
	capFile := openQualFile(t, s.dir, replicatedstate.TransitionCaptureCollectionName)
	cols, txnLog, err := durable.OpenCollectionsWithTransactions(s.dir, durable.TxnLogOptions{}, []durable.TransactionCollectionOpen{
		{File: sysFile, Options: durable.Options{OpaqueValues: true}},
		{File: userFile, Options: durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}},
		{File: capFile, Options: qualCaptureOptions()},
	})
	if err != nil {
		_ = sysFile.Close()
		_ = userFile.Close()
		_ = capFile.Close()
		t.Fatalf("OpenCollectionsWithTransactions single: %v", err)
	}
	sysCol, userCol, capCol := cols[0], cols[1], cols[2]
	s.system = sysCol
	s.relations = []*durable.Collection{userCol}
	s.capture = capCol
	s.txnLog = txnLog
	s.files = []*os.File{sysFile, userFile, capFile}
	s.machineOpts = qualMachineOptions(t, capCol, 1, userCol.MaxBatchDocuments())

	m, err := replicatedstate.Open(
		s.binding, s.bootstrap,
		qualCollectionTarget(sysCol, true),
		replicatedstate.UserCollection{Name: "docs", Target: qualCollectionTarget(userCol, false)},
		txnLog, s.machineOpts,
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

func (s *qualShard) nextMeta() raftmodel.ApplyMeta {
	s.applied++
	if s.term < 2 {
		s.term = 2
	}
	return raftmodel.ApplyMeta{Index: s.applied, Term: s.term, Type: pb.EntryNormal}
}

func (s *qualShard) openClientSessions(t *testing.T, tenant []byte) {
	t.Helper()
	open := func(cid replication.ID128, class replication.CommandAuthorityClass) uint64 {
		raw, err := replication.AppendCommand(nil, replication.Command{
			AuthorityClass:         class,
			Kind:                   replication.CommandSessionOpen,
			ClusterID:              s.binding.ClusterID,
			ClusterIncarnation:     s.binding.ClusterIncarnation,
			TopologyRecoveryEpoch:  s.binding.TopologyRecoveryEpoch,
			Distribution:           s.binding.Distribution,
			Shard:                  s.binding.Shard,
			AllocationGeneration:   s.binding.AllocationGeneration,
			ShardIncarnation:       s.binding.ShardIncarnation,
			GroupID:                s.binding.GroupID,
			ReplicaSetVersion:      s.replicaSetVersion,
			ActivePolicyGeneration: s.binding.ActivePolicyGeneration,
			ProtectionEpoch:        s.binding.ProtectionEpoch,
			OwnershipEpoch:         s.binding.OwnershipEpoch,
			SchemaGeneration:       s.binding.SchemaGeneration,
			RoutingVersion:         s.binding.RoutingVersion,
			RouteGeneration:        s.binding.RouteGeneration,
			Tenant:                 tenant,
			ClientID:               cid,
			ClientSequence:         1,
			NextDeadlineUnixNano:   2_000_000_000_000_000_000,
			Fingerprint:            sha256.Sum256(append([]byte("open:"), cid[:]...)),
		})
		if err != nil {
			t.Fatal(err)
		}
		meta := s.nextMeta()
		if _, err := s.machine.ApplyNormal(meta, raw); err != nil {
			t.Fatalf("open session apply: %v", err)
		}
		lookup, err := s.machine.LookupCompletion(raw)
		if err != nil {
			t.Fatalf("open session lookup: %v", err)
		}
		comp, err := replication.OpenCompletion(lookup.Bytes)
		if err != nil || comp.ResultCode != replicatedstate.ResultSessionOpened {
			t.Fatalf("open session completion: %+v err=%v", comp, err)
		}
		return comp.ClientEpoch
	}
	s.clientEpoch = open(s.clientID, 0)
	s.clientSeq = 1
	s.pruneEpoch = open(s.pruneClientID, replication.CommandAuthorityTopology)
	s.pruneSeq = 1
}

func (s *qualShard) applyUserBatch(t *testing.T, tenant []byte, batches ...replication.RelationMutationBatch) {
	t.Helper()
	s.clientSeq++
	cmd := replication.Command{
		ClusterID:              s.binding.ClusterID,
		ClusterIncarnation:     s.binding.ClusterIncarnation,
		TopologyRecoveryEpoch:  s.binding.TopologyRecoveryEpoch,
		Distribution:           s.binding.Distribution,
		Shard:                  s.binding.Shard,
		AllocationGeneration:   s.binding.AllocationGeneration,
		ShardIncarnation:       s.binding.ShardIncarnation,
		GroupID:                s.binding.GroupID,
		ReplicaSetVersion:      s.replicaSetVersion,
		ActivePolicyGeneration: s.binding.ActivePolicyGeneration,
		ProtectionEpoch:        s.binding.ProtectionEpoch,
		OwnershipEpoch:         s.binding.OwnershipEpoch,
		SchemaGeneration:       s.binding.SchemaGeneration,
		RoutingVersion:         s.binding.RoutingVersion,
		RouteGeneration:        s.binding.RouteGeneration,
		Tenant:                 tenant,
		ClientID:               s.clientID,
		ClientEpoch:            s.clientEpoch,
		ClientSequence:         s.clientSeq,
		AckThrough:             s.clientSeq - 1,
		Fingerprint:            sha256.Sum256([]byte(fmt.Sprintf("user-%d-%d", s.binding.OwnershipEpoch, s.clientSeq))),
		Batches:                batches,
	}
	raw, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.machine.ApplyNormal(s.nextMeta(), raw); err != nil {
		t.Fatalf("applyUserBatch apply: %v", err)
	}
	lookup, err := s.machine.LookupCompletion(raw)
	if err != nil {
		t.Fatalf("applyUserBatch lookup: %v", err)
	}
	comp, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || comp.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("applyUserBatch completion: %+v err=%v", comp, err)
	}
}

func (s *qualShard) applyPruneBatch(t *testing.T, batch RetainedPruneBatch, cert CutoverCertificate, op [sha256.Size]byte) {
	t.Helper()
	s.pruneSeq++
	muts := make([]replication.Mutation, 0, batch.Count)
	iter := batch.Iterator()
	for iter.Next() {
		doc := iter.Document()
		muts = append(muts, replication.Mutation{
			Kind:                replication.MutationDeleteDigestEqual,
			Key:                 bytes.Clone(iter.Key()),
			ExpectedValueLength: uint64(len(doc)),
			ExpectedValueDigest: sha256.Sum256(doc),
		})
	}
	cut := cert.SourceCut()
	cmd := replication.Command{
		AuthorityClass:         replication.CommandAuthorityTopology,
		Kind:                   replication.CommandRetainedPrune,
		ClusterID:              s.binding.ClusterID,
		ClusterIncarnation:     s.binding.ClusterIncarnation,
		TopologyRecoveryEpoch:  s.binding.TopologyRecoveryEpoch,
		Distribution:           s.binding.Distribution,
		Shard:                  s.binding.Shard,
		AllocationGeneration:   s.binding.AllocationGeneration,
		ShardIncarnation:       s.binding.ShardIncarnation,
		GroupID:                s.binding.GroupID,
		ReplicaSetVersion:      s.replicaSetVersion,
		ActivePolicyGeneration: s.binding.ActivePolicyGeneration,
		ProtectionEpoch:        s.binding.ProtectionEpoch,
		OwnershipEpoch:         s.binding.OwnershipEpoch,
		SchemaGeneration:       s.binding.SchemaGeneration,
		RoutingVersion:         s.binding.RoutingVersion,
		RouteGeneration:        s.binding.RouteGeneration,
		Tenant:                 []byte("tenant"),
		ClientID:               s.pruneClientID,
		ClientEpoch:            s.pruneEpoch,
		ClientSequence:         s.pruneSeq,
		AckThrough:             s.pruneSeq - 1,
		Fingerprint:            batch.Digest,
		RetainedPrune: replication.RetainedPruneProof{
			OperationDigest:   op,
			CertificateDigest: cert.Digest(),
			BatchDigest:       batch.Digest,
			DataChainDigest:   cut.DataChainDigest,
			EntryDigest:       cut.EntryDigest,
			BaseDigest:        cut.BaseDigest,
			CutApplied:        cut.Applied,
			CutTerm:           cut.Term,
			OwnershipEpoch:    s.binding.OwnershipEpoch,
			RoutingVersion:    s.binding.RoutingVersion,
			RouteGeneration:   s.binding.RouteGeneration,
			RetainedRange:     s.binding.OwnedRange,
		},
		Batches: []replication.RelationMutationBatch{{
			Relation:  batch.Relation(),
			Mutations: muts,
		}},
	}
	raw, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.machine.ApplyNormal(s.nextMeta(), raw); err != nil {
		t.Fatalf("applyPruneBatch rel=%d apply: %v", batch.Relation(), err)
	}
	lookup, err := s.machine.LookupCompletion(raw)
	if err != nil {
		t.Fatalf("applyPruneBatch rel=%d lookup: %v", batch.Relation(), err)
	}
	comp, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || comp.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("applyPruneBatch rel=%d completion: %+v err=%v", batch.Relation(), comp, err)
	}
}

func (s *qualShard) applyConfAndSeal(t *testing.T, retainedRange distribution.KeyRange) {
	t.Helper()
	s.applied++
	if s.term < 2 {
		s.term = 2
	}
	if _, err := s.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: s.applied, Term: s.term, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	s.replicaSetVersion = s.applied
	ownership, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From:                      s.binding,
		ExpectedReplicaSetVersion: s.replicaSetVersion,
		SourceMember:              1,
		TargetMember:              2,
		ToOwnershipEpoch:          s.binding.OwnershipEpoch + 1,
		ToRoutingVersion:          s.binding.RoutingVersion + 1,
		ToRouteGeneration:         s.binding.RouteGeneration + 1,
		ToOwnedRange:              retainedRange,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.machine.ApplyNormal(s.nextMeta(), ownership); err != nil {
		t.Fatalf("apply seal: %v", err)
	}
	st := s.currentState(t)
	s.binding = st.Binding
	s.replicaSetVersion = st.ReplicaSetVersion
}

func qualCanonicalDoc(t testing.TB, id string, seq int) []byte {
	t.Helper()
	raw := []byte(fmt.Sprintf(`{"id":%q,"seq":%d}`, id, seq))
	canon, err := vibejson.AppendCanonicalize(nil, raw)
	if err != nil {
		t.Fatal(err)
	}
	return canon
}

func qualDocInRange(t testing.TB, prog *distribution.DocumentPointProgram, target distribution.KeyRange, prefix string, start int) (string, []byte, int) {
	t.Helper()
	var ws distribution.DocumentPointWorkspace
	for i := start; i < start+10000; i++ {
		id := fmt.Sprintf("%s-%04d", prefix, i)
		doc := qualCanonicalDoc(t, id, i)
		pt, err := prog.Point(doc, &ws)
		if err != nil {
			t.Fatal(err)
		}
		if target.Contains(pt) {
			return id, doc, i + 1
		}
	}
	t.Fatalf("failed to find doc in range %+v", target)
	return "", nil, 0
}

func qualSnapshotMap(t testing.TB, m *replicatedstate.Machine, rel replication.RelationID) map[string][]byte {
	t.Helper()
	snap, err := m.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	col, ok := snap.Relation(rel)
	if !ok {
		t.Fatalf("missing relation %d", rel)
	}
	out := make(map[string][]byte)
	if err := col.RangeRaw(func(k, v []byte) error {
		out[string(k)] = bytes.Clone(v)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func drainQualTail(
	t *testing.T,
	partitioner *Partitioner,
	capture *SourceCapture,
	tail *TailCursor,
	stage *ChildStage,
	persist ChildStageCursorPersistence,
) {
	t.Helper()
	var capWS SourceCaptureWorkspace
	var tailWS TailWorkspace
	sinks := []TailSink{
		func(TailBatch) error { return nil },
		func(batch TailBatch) error { return stage.ApplyTailBatch(batch, persist) },
	}
	for {
		entry, ok, err := capture.NextTailEntry(*tail, &capWS)
		if err != nil {
			t.Fatalf("NextTailEntry: %v", err)
		}
		if !ok {
			return
		}
		next, _, err := partitioner.TranslateTailEntry(*tail, entry, sinks, &tailWS)
		if err != nil {
			t.Fatalf("TranslateTailEntry applied=%d: %v", entry.Applied, err)
		}
		*tail = next
	}
}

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
	var a1Keys, a2Keys, bKeys []string
	nextIdx := 1
	for i := 0; i < 6; i++ {
		k1, d1, n := qualDocInRange(t, prog, grandA1Range, "a1", nextIdx)
		nextIdx = n
		k2, d2, n := qualDocInRange(t, prog, grandA2Range, "a2", nextIdx)
		nextIdx = n
		k3, d3, n := qualDocInRange(t, prog, childBRange, "b", nextIdx)
		nextIdx = n
		a1Keys = append(a1Keys, k1)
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
	cap1, err := NewSourceCapture(part1, replicatedstate.TransitionCaptureCollectionName, root.capture)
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
	childBSys, childBSysF := openQualCollection(t, childBDir, "system", durable.Options{OpaqueValues: true}, true)
	childBUser, childBUserF := openQualCollection(t, childBDir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	childBCap, childBCapF := openQualCollection(t, childBDir, replicatedstate.TransitionCaptureCollectionName, qualCaptureOptions(), true)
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
		TopologyRecoveryEpoch:  rootBinding.TopologyRecoveryEpoch,
		ShardIncarnation:       sourceCaptureID(14), GroupID: sourceCaptureID(15),
		ActivePolicyGeneration: rootBinding.ActivePolicyGeneration, ProtectionEpoch: rootBinding.ProtectionEpoch,
		Distribution:         "orders", Shard: "shard-b",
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
		System:          qualCollectionTarget(childBSys, true),
		User:            replicatedstate.UserCollection{Name: "docs", Target: qualCollectionTarget(childBUser, false)},
		TxnLog:          childBTxn,
		MachineOptions:  childBOpts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChild childB: %v", err)
	}
	childB := &qualShard{
		dir: childBDir, binding: childBBinding, bootstrap: qualBootstrapSnapshot(),
		system: childBSys, relations: []*durable.Collection{childBUser}, capture: childBCap,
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
	recoveredCap1, err := NewSourceCapture(part1, replicatedstate.TransitionCaptureCollectionName, root.capture)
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

	cap2, err := NewSourceCapture(part2, replicatedstate.TransitionCaptureCollectionName, root.capture)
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
	grandA2Sys, grandA2SysF := openQualCollection(t, grandA2Dir, "system", durable.Options{OpaqueValues: true}, true)
	grandA2User, grandA2UserF := openQualCollection(t, grandA2Dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	grandA2Cap, grandA2CapF := openQualCollection(t, grandA2Dir, replicatedstate.TransitionCaptureCollectionName, qualCaptureOptions(), true)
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
	nextIdx = n
	newB2K, newB2D, n := qualDocInRange(t, prog, childBRange, "b-concurrent-split2", nextIdx)
	nextIdx = n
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
		TopologyRecoveryEpoch:  rootBinding.TopologyRecoveryEpoch,
		ShardIncarnation:       sourceCaptureID(24), GroupID: sourceCaptureID(25),
		ActivePolicyGeneration: rootBinding.ActivePolicyGeneration, ProtectionEpoch: rootBinding.ProtectionEpoch,
		Distribution:         "orders", Shard: "shard-a2",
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
		System:          qualCollectionTarget(grandA2Sys, true),
		User:            replicatedstate.UserCollection{Name: "docs", Target: qualCollectionTarget(grandA2User, false)},
		TxnLog:          grandA2Txn,
		MachineOptions:  grandA2Opts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChild grandA2: %v", err)
	}
	grandA2 := &qualShard{
		dir: grandA2Dir, binding: grandA2Binding, bootstrap: qualBootstrapSnapshot(),
		system: grandA2Sys, relations: []*durable.Collection{grandA2User}, capture: grandA2Cap,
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
	sysCol, sysFile := openQualCollection(t, dir, "system", durable.Options{OpaqueValues: true}, true)
	baseCol, baseFile := openQualCollection(t, dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	idx1Col, idx1File := openQualCollection(t, dir, "docs_idx_email", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	idx2Col, idx2File := openQualCollection(t, dir, "docs_idx_code", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	capCol, capFile := openQualCollection(t, dir, replicatedstate.TransitionCaptureCollectionName, qualCaptureOptions(), true)
	s.system = sysCol
	s.relations = []*durable.Collection{baseCol, idx1Col, idx2Col}
	s.capture = capCol
	s.files = []*os.File{sysFile, baseFile, idx1File, idx2File, capFile}

	s.relSpecs = []replicatedstate.RelationCollection{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: qualCollectionTarget(baseCol, false)},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", Target: qualCollectionTarget(idx1Col, false, qualMutationValidator{global: &nonUniqueProfile}), GlobalIndex: nonUniqueProfile},
		{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_code", Target: qualCollectionTarget(idx2Col, false, qualMutationValidator{global: &uniqueProfile}), GlobalIndex: uniqueProfile},
	}

	txnLog, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s.txnLog = txnLog
	s.machineOpts = qualMachineOptions(t, capCol, 3, baseCol.MaxBatchDocuments()*3)

	m, err := replicatedstate.OpenBundle(
		binding, s.bootstrap,
		qualCollectionTarget(sysCol, true),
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
	capFile := openQualFile(t, s.dir, replicatedstate.TransitionCaptureCollectionName)
	relOpts := durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}
	cols, txnLog, err := durable.OpenCollectionsWithTransactions(s.dir, durable.TxnLogOptions{}, []durable.TransactionCollectionOpen{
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
		t.Fatalf("OpenCollectionsWithTransactions bundle: %v", err)
	}
	sysCol, baseCol, idx1Col, idx2Col, capCol := cols[0], cols[1], cols[2], cols[3], cols[4]
	s.system = sysCol
	s.relations = []*durable.Collection{baseCol, idx1Col, idx2Col}
	s.capture = capCol
	s.txnLog = txnLog
	s.files = []*os.File{sysFile, baseFile, idx1File, idx2File, capFile}

	s.relSpecs = []replicatedstate.RelationCollection{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: qualCollectionTarget(baseCol, false)},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", Target: qualCollectionTarget(idx1Col, false, qualMutationValidator{global: &nonUniqueProfile}), GlobalIndex: nonUniqueProfile},
		{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_code", Target: qualCollectionTarget(idx2Col, false, qualMutationValidator{global: &uniqueProfile}), GlobalIndex: uniqueProfile},
	}

	s.machineOpts = qualMachineOptions(t, capCol, 3, baseCol.MaxBatchDocuments()*3)

	m, err := replicatedstate.OpenBundle(
		s.binding, s.bootstrap,
		qualCollectionTarget(sysCol, true),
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
			{Relation: 1, Kind: replicatedstate.RelationJSON, Collection: "docs"},
			{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_email", GlobalIndex: nonUniqueProf},
			{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_code", GlobalIndex: uniqueProf},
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

	cap, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, source.capture)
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
	rightSys, rightSysF := openQualCollection(t, rightDir, "system", durable.Options{OpaqueValues: true}, true)
	rightBase, rightBaseF := openQualCollection(t, rightDir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	rightIdx1, rightIdx1F := openQualCollection(t, rightDir, "docs_idx_email", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	rightIdx2, rightIdx2F := openQualCollection(t, rightDir, "docs_idx_code", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	rightCap, rightCapF := openQualCollection(t, rightDir, replicatedstate.TransitionCaptureCollectionName, qualCaptureOptions(), true)
	rightTxn, err := durable.NewTxnLog(rightDir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stageRight, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{rightBase, rightIdx1, rightIdx2}, nil)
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
	tailRK, tailRD, n := qualDocInRange(t, prog, rightRange, "base-r-tail", nextIdx)
	nextIdx = n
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

	stageRightReopened, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{rightBase, rightIdx1, rightIdx2}, stageRightRaw)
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
		TopologyRecoveryEpoch:  sourceBinding.TopologyRecoveryEpoch,
		ShardIncarnation:       sourceCaptureID(33), GroupID: sourceCaptureID(34),
		ActivePolicyGeneration: sourceBinding.ActivePolicyGeneration, ProtectionEpoch: sourceBinding.ProtectionEpoch,
		Distribution:         "orders", Shard: "shard-right",
		AllocationGeneration: uint64(part.children[1].AllocationGeneration),
		OwnershipEpoch:       uint64(part.children[1].OwnershipEpoch),
		SchemaGeneration:     3,
		RoutingVersion:       uint64(part.target),
		RouteGeneration:      cert.SourceCoordinates().RouteGeneration,
		OwnedRange:           rightRange,
	}
	rightRelSpecs := []replicatedstate.RelationCollection{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: qualCollectionTarget(rightBase, false)},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", Target: qualCollectionTarget(rightIdx1, false, qualMutationValidator{global: &nonUniqueProf}), GlobalIndex: nonUniqueProf},
		{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_code", Target: qualCollectionTarget(rightIdx2, false, qualMutationValidator{global: &uniqueProf}), GlobalIndex: uniqueProf},
	}
	rightOpts := qualMachineOptions(t, rightCap, 3, rightBase.MaxBatchDocuments()*3)
	rightMachine, rightBaseSnap, _, err := stageRightReopened.InitializeReplicatedChildBundle(cert, ChildBundleActivationTarget{
		Binding:         rightBinding,
		StaticBootstrap: qualBootstrapSnapshot(),
		System:          qualCollectionTarget(rightSys, true),
		Relations:       rightRelSpecs,
		TxnLog:          rightTxn,
		MachineOptions:  rightOpts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChildBundle: %v", err)
	}
	right := &qualShard{
		dir: rightDir, binding: rightBinding, bootstrap: qualBootstrapSnapshot(),
		system: rightSys, relations: []*durable.Collection{rightBase, rightIdx1, rightIdx2},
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
			{Relation: 1, Kind: replicatedstate.RelationJSON, Collection: "docs"},
			{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_email", GlobalIndex: nonUniqueProf},
			{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_code", GlobalIndex: uniqueProf},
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

	cap, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, source.capture)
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
	rBase, rBaseF := openQualCollection(t, rightDir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx1, rIdx1F := openQualCollection(t, rightDir, "docs_idx_email", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx2, rIdx2F := openQualCollection(t, rightDir, "docs_idx_code", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	t.Cleanup(func() {
		_ = rBase.Close()
		_ = rIdx1.Close()
		_ = rIdx2.Close()
		_ = rBaseF.Close()
		_ = rIdx1F.Close()
		_ = rIdx2F.Close()
	})
	stage, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{rBase, rIdx1, rIdx2}, nil)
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

func TestSourceCaptureFinishRecoveryFencing(t *testing.T) {
	const bucketBits = distribution.DefaultVirtualBucketBits
	var mid distribution.KeyspacePoint
	mid[0] = 0x80
	rootRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}

	manifest, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID: "shard-root", Range: rootRange, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	plan := qualPlanBinarySplit(t, manifest, "shard-root", 1, rootRange, 1, 1, mid, "shard-b", 2, "node-b", 1)
	part, err := NewPartitioner(plan, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}
	binding := replicatedstate.Binding{
		ClusterID: sourceCaptureID(61), ClusterIncarnation: sourceCaptureID(62),
		TopologyRecoveryEpoch: 3, ShardIncarnation: sourceCaptureID(63), GroupID: sourceCaptureID(64),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 1,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	shard := newQualSingleShard(t, binding)
	shard.openClientSessions(t, []byte("tenant"))

	cap1, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := shard.machine.BeginTransitionCapture(cap1); err != nil {
		t.Fatal(err)
	}
	shard.applyConfAndSeal(t, leftRange)
	sealedState := shard.currentState(t)

	// TargetGeneration mismatch must block Finish.
	wrongGenPart := *part
	wrongGenPart.targetGeneration = sealedState.Binding.RouteGeneration + 1
	capWrongGen, err := NewSourceCapture(&wrongGenPart, replicatedstate.TransitionCaptureCollectionName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capWrongGen.Begin(sealedState, nil); err != nil {
		t.Fatalf("recover before finish: %v", err)
	}
	if err := capWrongGen.Finish(sealedState, func(_, _ []byte) error { return nil }); err == nil {
		t.Fatal("Finish succeeded despite mismatched targetGeneration")
	}

	if err := shard.machine.FinishTransitionCapture(cap1, sealedState.Applied); err != nil {
		t.Fatalf("FinishTransitionCapture: %v", err)
	}

	// Recovering a finished capture at the exact same Applied index with a forged digest must fail.
	forgedSameApplied := sealedState
	forgedSameApplied.LastEntryDigest[0] ^= 0xff
	capCheck1, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck1.Begin(forgedSameApplied, nil); err == nil {
		t.Fatal("recovered finished capture with mismatched LastEntryDigest at same Applied")
	}

	// Recovering at higher Applied with regressed OwnershipEpoch must fail.
	regressedEpoch := sealedState
	regressedEpoch.Applied++
	regressedEpoch.Binding.OwnershipEpoch--
	capCheck2, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck2.Begin(regressedEpoch, nil); err == nil {
		t.Fatal("recovered finished capture with regressed OwnershipEpoch")
	}

	// Recovering at higher Applied with regressed RoutingVersion must fail.
	regressedRouting := sealedState
	regressedRouting.Applied++
	regressedRouting.Binding.RoutingVersion--
	capCheck3, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck3.Begin(regressedRouting, nil); err == nil {
		t.Fatal("recovered finished capture with regressed RoutingVersion")
	}

	// Recovering on a different shard identity must fail.
	wrongShard := sealedState
	wrongShard.Applied++
	wrongShard.Binding.Shard = "shard-other"
	capCheck4, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck4.Begin(wrongShard, nil); err == nil {
		t.Fatal("recovered finished capture on different shard")
	}

	// Legitimate post-finish recovery at higher Applied succeeds and remains stopped.
	validAdvanced := sealedState
	validAdvanced.Applied++
	capOK, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capOK.Begin(validAdvanced, nil); err != nil {
		t.Fatalf("legitimate finished recovery failed: %v", err)
	}
	if !capOK.CaptureStopped() {
		t.Fatal("recovered finished capture not stopped")
	}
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
			{Relation: 1, Kind: replicatedstate.RelationJSON, Collection: "docs"},
			{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_email", GlobalIndex: nonUniqueProf},
			{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_code", GlobalIndex: uniqueProf},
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
	jsonCol, jsonF := openQualCollection(t, dir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	idx1Col, idx1F := openQualCollection(t, dir, "idx1", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	idx2Col, idx2F := openQualCollection(t, dir, "idx2", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	opaqueCol, opaqueF := openQualCollection(t, dir, "opaque", durable.Options{OpaqueValues: true, MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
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

	// Opaque collection in JSON slot 0 must fail.
	if _, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{opaqueCol, idx1Col, idx2Col}, nil); err == nil {
		t.Fatal("NewChildStageBundle accepted opaque collection for RelationJSON")
	}
	// Opaque collection in GlobalIndex slot 1 must fail.
	if _, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{jsonCol, opaqueCol, idx2Col}, nil); err == nil {
		t.Fatal("NewChildStageBundle accepted opaque collection for RelationGlobalIndex")
	}
	// Correct non-opaque collections succeed.
	if _, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{jsonCol, idx1Col, idx2Col}, nil); err != nil {
		t.Fatalf("NewChildStageBundle rejected valid collection bundle: %v", err)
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
			{Relation: 1, Kind: replicatedstate.RelationJSON, Collection: "docs"},
			{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_email", GlobalIndex: nonUniqueProf},
			{Relation: 3, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_code", GlobalIndex: uniqueProf},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	cap, err := NewSourceCapture(part, replicatedstate.TransitionCaptureCollectionName, source.capture)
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
	rDocs, rDocsF := openQualCollection(t, rightDir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx1, rIdx1F := openQualCollection(t, rightDir, "docs_idx_email", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	rIdx2, rIdx2F := openQualCollection(t, rightDir, "docs_idx_code", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	t.Cleanup(func() {
		_ = rDocs.Close()
		_ = rIdx1.Close()
		_ = rIdx2.Close()
		_ = rDocsF.Close()
		_ = rIdx1F.Close()
		_ = rIdx2F.Close()
	})

	stage, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{rDocs, rIdx1, rIdx2}, nil)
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
			reopened, err = NewChildStageBundle(part, set.Children[1], []*durable.Collection{rDocs, rIdx1, rIdx2}, receiptRaw)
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
	sealedReopened, err := NewChildStageBundle(part, set.Children[1], []*durable.Collection{rDocs, rIdx1, rIdx2}, persistedCursor)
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
	cap1, err := NewSourceCapture(part1, replicatedstate.TransitionCaptureCollectionName, root.capture)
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
	childBSys, childBSysF := openQualCollection(t, childBDir, "system", durable.Options{OpaqueValues: true}, true)
	childBUser, childBUserF := openQualCollection(t, childBDir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	childBCap, childBCapF := openQualCollection(t, childBDir, replicatedstate.TransitionCaptureCollectionName, qualCaptureOptions(), true)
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
		Distribution:         "orders", Shard: "shard-b",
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
		System:          qualCollectionTarget(childBSys, true),
		User:            replicatedstate.UserCollection{Name: "docs", Target: qualCollectionTarget(childBUser, false)},
		TxnLog:          childBTxn,
		MachineOptions:  childBOpts,
	})
	if err != nil {
		t.Fatalf("InitializeReplicatedChild childB: %v", err)
	}
	childB := &qualShard{
		dir: childBDir, binding: childBBinding, bootstrap: qualBootstrapSnapshot(),
		system: childBSys, relations: []*durable.Collection{childBUser}, capture: childBCap,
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
	cap2, err := NewSourceCapture(part2, replicatedstate.TransitionCaptureCollectionName, childB.capture)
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
	b2Sys, b2SysF := openQualCollection(t, b2Dir, "system", durable.Options{OpaqueValues: true}, true)
	b2User, b2UserF := openQualCollection(t, b2Dir, "docs", durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}, true)
	b2Cap, b2CapF := openQualCollection(t, b2Dir, replicatedstate.TransitionCaptureCollectionName, qualCaptureOptions(), true)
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
		Distribution:         "orders", Shard: "shard-b2",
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
		System:          qualCollectionTarget(b2Sys, true),
		User:            replicatedstate.UserCollection{Name: "docs", Target: qualCollectionTarget(b2User, false)},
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
