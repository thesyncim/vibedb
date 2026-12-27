package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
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
	system            *durable.Table
	relations         []*durable.Table
	relSpecs          []replicatedstate.RelationTable
	capture           *durable.Table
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

func qualTableTarget(col *durable.Table, system bool, validator ...replicatedstate.MutationValidator) replicatedstate.TableTarget {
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
	return replicatedstate.TableTarget{
		Table:            col,
		Validation:       validation,
		ValidationDigest: digest,
		Validator:        val,
		Limits: replicatedstate.TableLimits{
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

func openQualTable(t testing.TB, dir, name string, opts durable.Options, create bool) (*durable.Table, *os.File) {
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
	var col *durable.Table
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

func qualMachineOptions(t testing.TB, captureCol *durable.Table, relationCount int, maxMutations int) replicatedstate.Options {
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
			Name:  replicatedstate.TransitionCaptureTableName,
			Table: captureCol,
		},
		TxnLimits: durable.TxnLimits{
			MaxTables:    txnMaxCols,
			MaxDocuments: maxDocs,
			MaxBytes:     64 << 20,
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
	sysCol, sysFile := openQualTable(t, dir, "system", durable.Options{OpaqueValues: true}, true)
	userCol, userFile := openQualTable(t, dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	capCol, capFile := openQualTable(t, dir, replicatedstate.TransitionCaptureTableName, qualCaptureOptions(), true)
	s.system = sysCol
	s.relations = []*durable.Table{userCol}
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
		qualTableTarget(sysCol, true),
		replicatedstate.UserTable{Name: "docs", Target: qualTableTarget(userCol, false)},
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
	capFile := openQualFile(t, s.dir, replicatedstate.TransitionCaptureTableName)
	cols, txnLog, err := durable.OpenTablesWithTransactions(s.dir, durable.TxnLogOptions{}, []durable.TransactionTableOpen{
		{File: sysFile, Options: durable.Options{OpaqueValues: true}},
		{File: userFile, Options: durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}},
		{File: capFile, Options: qualCaptureOptions()},
	})
	if err != nil {
		_ = sysFile.Close()
		_ = userFile.Close()
		_ = capFile.Close()
		t.Fatalf("OpenTablesWithTransactions single: %v", err)
	}
	sysCol, userCol, capCol := cols[0], cols[1], cols[2]
	s.system = sysCol
	s.relations = []*durable.Table{userCol}
	s.capture = capCol
	s.txnLog = txnLog
	s.files = []*os.File{sysFile, userFile, capFile}
	s.machineOpts = qualMachineOptions(t, capCol, 1, userCol.MaxBatchDocuments())

	m, err := replicatedstate.Open(
		s.binding, s.bootstrap,
		qualTableTarget(sysCol, true),
		replicatedstate.UserTable{Name: "docs", Target: qualTableTarget(userCol, false)},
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
