package splitcontroller

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

const e2eBucketBits = distribution.DefaultVirtualBucketBits

type e2eShard struct {
	dir           string
	binding       replicatedstate.Binding
	bootstrap     *pb.Snapshot
	system        *durable.Table
	relations     []*durable.Table
	relationNames []string
	indexProfile  *replicatedstate.GlobalIndexProfile
	placement     distribution.KeyRange
	capture       *durable.Table
	txnLog        *durable.TxnLog
	files         []*os.File
	machine       *replicatedstate.Machine
	machineOpts   replicatedstate.Options
	nextIndex     uint64
	term          uint64
	factoryCalls  int

	// Session state for user writes, capture activation, and retained prune.
	// The two topology identities are the canonical ones of the operation the
	// shard is the source of (bindOperation), so the release barrier reads
	// exactly the sessions the split opened.
	userClient    replication.ID128
	userEpoch     uint64
	userSeq       uint64
	topoTenant    []byte
	topoClient    replication.ID128
	topoEpoch     uint64
	topoSeq       uint64
	pruneTenant   []byte
	pruneClient   replication.ID128
	pruneEpoch    uint64
	pruneSeq      uint64
	pruneOpened   bool
	topoOpened    bool
	userOpened    bool
	openBaseRange distribution.KeyRange
	operation     OperationID

	// applyMu stands in for the serving apply lock: an apply holds it
	// exclusively, a coherent source read shares it.
	applyMu sync.RWMutex
}

type e2eBaseValidator struct {
	prog *distribution.DocumentPointProgram
}

func (v e2eBaseValidator) ValidatePut(_, value []byte) replicatedstate.MutationValidation {
	var ws distribution.DocumentPointWorkspace
	if _, err := v.prog.Point(value, &ws); err != nil {
		return replicatedstate.MutationValidationInvalid
	}
	return replicatedstate.MutationValidationAccept
}

func (v e2eBaseValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func (v e2eBaseValidator) ValidatePutOwnership(_, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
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

func (v e2eBaseValidator) ValidateDeleteOwnership(_, current []byte, found bool, owned distribution.KeyRange) replicatedstate.MutationValidation {
	if !found {
		return replicatedstate.MutationValidationAccept
	}
	var ws distribution.DocumentPointWorkspace
	pt, err := v.prog.Point(current, &ws)
	if err != nil {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(pt) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

type e2eGlobalIndexValidator struct {
	profile replicatedstate.GlobalIndexProfile
	owned   distribution.KeyRange
}

func (v e2eGlobalIndexValidator) ValidatePut(key, value []byte) replicatedstate.MutationValidation {
	if _, ok := v.GlobalIndexPlacementPoint(key); !ok || len(value) == 0 {
		return replicatedstate.MutationValidationInvalid
	}
	return replicatedstate.MutationValidationAccept
}

func (v e2eGlobalIndexValidator) ValidateDelete(key, _ []byte, _ bool) replicatedstate.MutationValidation {
	if _, ok := v.GlobalIndexPlacementPoint(key); !ok {
		return replicatedstate.MutationValidationInvalid
	}
	return replicatedstate.MutationValidationAccept
}

func (v e2eGlobalIndexValidator) ValidatePutOwnership(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	pt, ok := v.GlobalIndexPlacementPoint(key)
	if !ok || len(value) == 0 {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(pt) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v e2eGlobalIndexValidator) ValidateDeleteOwnership(key, _ []byte, _ bool, owned distribution.KeyRange) replicatedstate.MutationValidation {
	pt, ok := v.GlobalIndexPlacementPoint(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(pt) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v e2eGlobalIndexValidator) GlobalIndexPlacementPoint(key []byte) (distribution.KeyspacePoint, bool) {
	point, consumed, ok := distribution.NativePointForEncodedTuplePrefix(key, int(v.profile.KeyArity), v.profile.BucketBits)
	if !ok {
		return distribution.KeyspacePoint{}, false
	}
	if v.profile.Unique {
		return point, consumed == len(key)
	}
	locBytes, ok := distribution.CanonicalTuplePrefixLen(key[consumed:], int(v.profile.LocatorCount))
	return point, ok && consumed+locBytes == len(key)
}

func (v e2eGlobalIndexValidator) GlobalIndexPlacementRange() distribution.KeyRange {
	return v.owned
}

func e2eOpenTable(t testing.TB, dir, name string, opts durable.Options, create bool) (*durable.Table, *os.File) {
	t.Helper()
	path := filepath.Join(dir, name+".vdb")
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	file, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", name, err)
	}
	var col *durable.Table
	if create {
		col, err = durable.Create(file, opts)
	} else {
		col, err = durable.Open(file, opts)
	}
	if err != nil {
		_ = file.Close()
		t.Fatalf("durable %s (create=%v): %v", name, create, err)
	}
	return col, file
}

func e2eCaptureOptions() durable.Options {
	maxDoc := max(replicatedstate.MaxTransitionCaptureRecordBytes, 256<<10)
	return durable.Options{
		OpaqueValues:      true,
		MaxKeyBytes:       8,
		MaxDocumentBytes:  maxDoc,
		MaxBatchDocuments: 1,
		MaxBatchBytes:     maxDoc + 8,
	}
}

func e2eBootstrapSnapshot() *pb.Snapshot {
	idx, term := uint64(1), uint64(1)
	return &pb.Snapshot{
		Data: []byte("splitcontroller-e2e-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &idx, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1, 2}},
		},
	}
}

func e2eRelationTarget(col *durable.Table, opaque bool, idxVal *e2eGlobalIndexValidator) replicatedstate.TableTarget {
	validation := replicatedstate.ValidationDeterministicMutation
	var digest [32]byte
	var validator replicatedstate.MutationValidator
	if opaque {
		validation = replicatedstate.ValidationOpaqueBinary
	} else if idxVal != nil {
		digest = sha256.Sum256([]byte("splitcontroller-e2e-global-index"))
		validator = *idxVal
	} else {
		prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
		if err != nil {
			panic(err)
		}
		digest = sha256.Sum256([]byte("splitcontroller-e2e-base"))
		validator = e2eBaseValidator{prog: prog}
	}
	return replicatedstate.TableTarget{
		Table: col, Validation: validation, ValidationDigest: digest, Validator: validator,
		Limits: replicatedstate.TableLimits{
			MaxKeyBytes:          col.MaxKeyBytes(),
			MaxDocumentBytes:     col.MaxDocumentBytes(),
			MaxDistinctMutations: col.MaxBatchDocuments(),
			MaxBatchBytes:        col.MaxBatchBytes(),
		},
	}
}

func (s *e2eShard) makeCaptureFactory() func(replicatedstate.SplitCaptureActivation) (replicatedstate.TransitionCapture, error) {
	return func(a replicatedstate.SplitCaptureActivation) (replicatedstate.TransitionCapture, error) {
		s.factoryCalls++
		partitioner, err := rangesplit.OpenPortablePartitioner(a.Command.Spec)
		if err != nil {
			return nil, err
		}
		return rangesplit.NewSourceCapture(partitioner, replicatedstate.TransitionCaptureTableName, s.capture)
	}
}

func (s *e2eShard) closeAll() {
	if s.txnLog != nil {
		_ = s.txnLog.Close()
		s.txnLog = nil
	}
	if s.system != nil {
		_ = s.system.Close()
		s.system = nil
	}
	for i, c := range s.relations {
		if c != nil {
			_ = c.Close()
			s.relations[i] = nil
		}
	}
	if s.capture != nil {
		_ = s.capture.Close()
		s.capture = nil
	}
	for i, f := range s.files {
		if f != nil {
			_ = f.Close()
			s.files[i] = nil
		}
	}
	s.files = nil
}

func newE2EShard(
	t testing.TB,
	dist distribution.DistributionName,
	shard distribution.ShardID,
	alloc distribution.ShardAllocationGeneration,
	epoch distribution.OwnershipEpoch,
	routingVer distribution.RoutingVersion,
	routeGen uint64,
	owned distribution.KeyRange,
	groupNum byte,
	indexProfile *replicatedstate.GlobalIndexProfile,
) *e2eShard {
	t.Helper()
	dir := t.TempDir()
	s := &e2eShard{
		dir:           dir,
		bootstrap:     e2eBootstrapSnapshot(),
		indexProfile:  indexProfile,
		placement:     owned,
		openBaseRange: owned,
		nextIndex:     2,
		term:          2,
		userClient:    replication.ID128(testID(40 + groupNum)),
	}
	t.Cleanup(s.closeAll)

	sysCol, sysF := e2eOpenTable(t, dir, "system", durable.Options{OpaqueValues: true}, true)
	baseCol, baseF := e2eOpenTable(t, dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	capCol, capF := e2eOpenTable(t, dir, replicatedstate.TransitionCaptureTableName, e2eCaptureOptions(), true)
	s.system = sysCol
	s.capture = capCol
	s.relations = []*durable.Table{baseCol}
	s.relationNames = []string{"docs"}
	s.files = []*os.File{sysF, baseF, capF}

	if indexProfile != nil {
		idxCol, idxF := e2eOpenTable(t, dir, "docs_idx_email", durable.Options{
			MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
		}, true)
		s.relations = append(s.relations, idxCol)
		s.relationNames = append(s.relationNames, "docs_idx_email")
		s.files = append(s.files, idxF)
	}

	txnLog, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s.txnLog = txnLog

	s.binding = replicatedstate.Binding{
		ClusterID: replication.ID128(testID(1)), ClusterIncarnation: replication.ID128(testID(2)),
		TopologyRecoveryEpoch: 1,
		Distribution:          string(dist), Shard: string(shard),
		AllocationGeneration: uint64(alloc),
		ShardIncarnation:     replication.ID128(testID(10 + groupNum)), GroupID: replication.ID128(testID(20 + groupNum)),
		ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: uint64(epoch), SchemaGeneration: 1,
		RoutingVersion: uint64(routingVer), RouteGeneration: routeGen,
		OwnedRange: owned,
	}

	maxDocs, err := replicatedstate.RequiredBundleTransactionDocuments(64*len(s.relations), 8, true)
	if err != nil {
		t.Fatal(err)
	}
	s.machineOpts = replicatedstate.Options{
		MaxSessions: 128,
		RetryWindow: 8,
		TransitionCaptureTarget: replicatedstate.TransitionCaptureTarget{
			Name: replicatedstate.TransitionCaptureTableName, Table: capCol,
		},
		TransitionCaptureFactory: s.makeCaptureFactory(),
		TxnLimits: durable.TxnLimits{
			MaxTables:    2 + len(s.relations),
			MaxDocuments: maxDocs,
			MaxBytes:     64 << 20,
		},
	}

	s.machine = s.openMachine(t, true)
	if _, err := s.machine.InstallSnapshot(s.bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if _, err := s.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 2, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatalf("ApplyConfiguration: %v", err)
	}
	s.nextIndex = 3
	return s
}

func (s *e2eShard) openMachine(t testing.TB, isInitial bool) *replicatedstate.Machine {
	t.Helper()
	sysTarget := e2eRelationTarget(s.system, true, nil)
	if len(s.relations) == 1 {
		m, err := replicatedstate.Open(
			s.binding, s.bootstrap, sysTarget,
			replicatedstate.UserTable{Name: "docs", Target: e2eRelationTarget(s.relations[0], false, nil)},
			s.txnLog, s.machineOpts,
		)
		if err != nil {
			t.Fatalf("Open (initial=%v): %v", isInitial, err)
		}
		return m
	}
	idxVal := &e2eGlobalIndexValidator{profile: *s.indexProfile, owned: s.placement}
	bundle := []replicatedstate.RelationTable{
		{
			Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs",
			Target: e2eRelationTarget(s.relations[0], false, nil),
		},
		{
			Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email",
			GlobalIndex: *s.indexProfile,
			Target:      e2eRelationTarget(s.relations[1], false, idxVal),
		},
	}
	m, err := replicatedstate.OpenBundle(s.binding, s.bootstrap, sysTarget, bundle, s.txnLog, s.machineOpts)
	if err != nil {
		t.Fatalf("OpenBundle (initial=%v): %v", isInitial, err)
	}
	return m
}

func (s *e2eShard) crashAndReopen(t testing.TB) {
	t.Helper()
	state := s.currentState(t)
	s.binding = state.Binding
	s.closeAll()

	openFile := func(name string) *os.File {
		f, err := os.OpenFile(filepath.Join(s.dir, name+".vdb"), os.O_RDWR, 0o600)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		return f
	}
	sysF := openFile("system")
	baseF := openFile("docs")
	capF := openFile(replicatedstate.TransitionCaptureTableName)
	opens := []durable.TransactionTableOpen{
		{File: sysF, Options: durable.Options{OpaqueValues: true}},
		{File: baseF, Options: durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}},
		{File: capF, Options: e2eCaptureOptions()},
	}
	files := []*os.File{sysF, baseF, capF}
	if s.indexProfile != nil {
		idxF := openFile("docs_idx_email")
		opens = append(opens, durable.TransactionTableOpen{
			File: idxF, Options: durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10},
		})
		files = append(files, idxF)
	}
	cols, txnLog, err := durable.OpenTablesWithTransactions(s.dir, durable.TxnLogOptions{}, opens)
	if err != nil {
		for _, f := range files {
			_ = f.Close()
		}
		t.Fatalf("OpenTablesWithTransactions: %v", err)
	}
	s.system = cols[0]
	s.relations = []*durable.Table{cols[1]}
	s.capture = cols[2]
	if s.indexProfile != nil {
		s.relations = append(s.relations, cols[3])
	}
	s.files = files
	s.txnLog = txnLog
	s.machineOpts.TransitionCaptureTarget = replicatedstate.TransitionCaptureTarget{
		Name: replicatedstate.TransitionCaptureTableName, Table: s.capture,
	}
	s.machineOpts.TransitionCaptureFactory = s.makeCaptureFactory()
	s.machine = s.openMachine(t, false)
	s.nextIndex = s.currentState(t).Applied + 1
}

func (s *e2eShard) currentState(t testing.TB) replicatedstate.State {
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

// bindOperation gives the shard the canonical topology session identities of
// one split operation.
func (s *e2eShard) bindOperation(operation OperationID) {
	s.operation = operation
	s.topoTenant, s.topoClient = SourceCaptureTenant(operation), SourceCaptureClientID(operation)
	s.pruneTenant, s.pruneClient = RetainedPruneTenant(operation), RetainedPruneClientID(operation)
	s.topoOpened, s.pruneOpened = false, false
	s.topoSeq, s.pruneSeq = 0, 0
}

// release reads the operation's release rows from the shard's current cut.
func (s *e2eShard) release(t testing.TB, operation OperationID) SourceRelease {
	t.Helper()
	cut, err := s.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cut.Close() }()
	release, err := observeSourceRelease(cut, cut.State(), operation)
	if err != nil {
		t.Fatal(err)
	}
	return release
}

func (s *e2eShard) topologySession(t testing.TB, tenant []byte, client replication.ID128) (replicatedstate.SessionView, replicatedstate.SessionSlotView, bool) {
	t.Helper()
	cut, err := s.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cut.Close() }()
	header, slot, found, err := cut.TopologySession(tenant, client)
	if err != nil {
		t.Fatal(err)
	}
	return header, slot, found
}

func (s *e2eShard) topologyCommand(t testing.TB, kind replication.CommandKind, tenant []byte, client replication.ID128, epoch, sequence, ack uint64) replication.Command {
	t.Helper()
	st := s.currentState(t)
	return replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: replication.CommandAuthorityTopology, Kind: kind,
		Tenant: tenant, ClientID: client, ClientEpoch: epoch, ClientSequence: sequence, AckThrough: ack,
	}
}

// settleTopologySession retires and releases one topology session from its
// replicated header, as the RF3 cleanup does: an active session is retired
// first, a retired one is only released, an absent one is a no-op.
func (s *e2eShard) settleTopologySession(t testing.TB, tenant []byte, client replication.ID128, entry func() error) error {
	t.Helper()
	header, slot, found := s.topologySession(t, tenant, client)
	if !found {
		return nil
	}
	sequence, fingerprint := slot.ClientSequence, slot.Fingerprint
	if header.Status == replicatedstate.SessionActive {
		sequence = header.HighSequence + 1
		retire := s.topologyCommand(t, replication.CommandSessionRetire, tenant, client, header.ClientEpoch, sequence, sequence-1)
		retire.Fingerprint = sha256.Sum256(binary.LittleEndian.AppendUint64(append([]byte("close:"), client[:]...), sequence))
		s.applyEncodedCommand(t, retire)
		fingerprint = retire.Fingerprint
		if err := entry(); err != nil {
			return err
		}
	}
	release := s.topologyCommand(t, replication.CommandSessionRelease, tenant, client, header.ClientEpoch, sequence, sequence-1)
	release.Fingerprint = fingerprint
	s.applyEncodedCommand(t, release)
	return entry()
}

func (s *e2eShard) servingState(t testing.TB) raftservice.ServingState {
	t.Helper()
	st := s.currentState(t)
	manifest, err := s.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	return raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{
			Group: raftmember.GroupKey{
				ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
				TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch,
				ShardIncarnation:      st.Binding.ShardIncarnation, GroupID: st.Binding.GroupID,
			},
			Distribution: st.Binding.Distribution, Shard: st.Binding.Shard,
			AllocationGeneration: st.Binding.AllocationGeneration,
			MemberID:             1, StoreID: testID(31), NodeIncarnation: 1,
			RelationManifestDigest: manifest,
		},
		Command: raftservice.CommandFence{
			ReplicaSetVersion: st.ReplicaSetVersion, ActivePolicyGeneration: st.Binding.ActivePolicyGeneration,
			ProtectionEpoch: st.Binding.ProtectionEpoch, OwnershipEpoch: st.Binding.OwnershipEpoch,
			SchemaGeneration: st.Binding.SchemaGeneration, RelationManifestDigest: manifest,
			RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		},
		Status: testLeaderStatus(st),
	}
}

func (s *e2eShard) applyEncodedCommand(t testing.TB, cmd replication.Command) uint64 {
	t.Helper()
	raw, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatalf("encode command: %v", err)
	}
	s.applyMu.Lock()
	idx := s.nextIndex
	s.nextIndex++
	_, err = s.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: idx, Term: s.term, Type: pb.EntryNormal,
	}, raw)
	s.applyMu.Unlock()
	if err != nil {
		t.Fatalf("ApplyNormal idx=%d: %v", idx, err)
	}
	return idx
}

// applyUserPut applies one user write through the already open user session
// as a single entry under the apply lock. It reports failures instead of
// failing the test, so a concurrent writer can call it.
func (s *e2eShard) applyUserPut(key, value []byte) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	cut, err := s.machine.Snapshot()
	if err != nil {
		return err
	}
	st := cut.State()
	if err := cut.Close(); err != nil {
		return err
	}
	s.userSeq++
	raw, err := replication.AppendCommand(nil, replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: replication.CommandAuthorityData, Kind: replication.CommandMutationBatch,
		Tenant: []byte("tenant-a"), ClientID: s.userClient, ClientEpoch: s.userEpoch,
		ClientSequence: s.userSeq, AckThrough: s.userSeq - 1,
		Fingerprint: sha256.Sum256(append(binary.LittleEndian.AppendUint64(nil, s.userSeq), value...)),
		Batches: []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: key, Value: value,
		}}}},
	})
	if err != nil {
		return err
	}
	idx := s.nextIndex
	s.nextIndex++
	_, err = s.machine.ApplyNormal(raftmodel.ApplyMeta{Index: idx, Term: s.term, Type: pb.EntryNormal}, raw)
	return err
}

func (s *e2eShard) openSession(t testing.TB, auth replication.CommandAuthorityClass, tenant []byte, client replication.ID128) uint64 {
	t.Helper()
	st := s.currentState(t)
	cmd := replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: auth, Kind: replication.CommandSessionOpen,
		Tenant: tenant, ClientID: client, ClientEpoch: 0, ClientSequence: 1, NextDeadlineUnixNano: 1_000_000,
		Fingerprint: sha256.Sum256(append([]byte("open:"), client[:]...)),
	}
	s.applyEncodedCommand(t, cmd)
	return s.currentState(t).SessionEpochHighWater
}

// closeAllSessions stands in for the gateway draining client sessions and
// for the capture-session cleanup the RF3 executor runs at ActionBuildArtifacts.
// The retained-prune session is never closed here: only the retained-prune
// action's settlement step may release it.
func (s *e2eShard) closeAllSessions(t testing.TB) {
	s.closeSessions(t, false)
}

func (s *e2eShard) closeSessions(t testing.TB, prune bool) {
	t.Helper()
	closeOne := func(auth replication.CommandAuthorityClass, tenant []byte, client replication.ID128, epoch uint64, seq *uint64) {
		st := s.currentState(t)
		*seq++
		cmd := replication.Command{
			ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
			TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
			GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
			ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
			OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
			RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
			AuthorityClass: auth, Kind: replication.CommandSessionRetire,
			Tenant: tenant, ClientID: client, ClientEpoch: epoch, ClientSequence: *seq, AckThrough: *seq - 1,
			Fingerprint: sha256.Sum256(binary.LittleEndian.AppendUint64(append([]byte("close:"), client[:]...), *seq)),
		}
		s.applyEncodedCommand(t, cmd)
		cmd.Kind = replication.CommandSessionRelease
		s.applyEncodedCommand(t, cmd)
	}
	if s.userOpened {
		closeOne(replication.CommandAuthorityData, []byte("tenant-a"), s.userClient, s.userEpoch, &s.userSeq)
		s.userOpened = false
	}
	if s.topoOpened {
		closeOne(replication.CommandAuthorityTopology, s.topoTenant, s.topoClient, s.topoEpoch, &s.topoSeq)
		s.topoOpened = false
	}
	if prune && s.pruneOpened {
		closeOne(replication.CommandAuthorityTopology, s.pruneTenant, s.pruneClient, s.pruneEpoch, &s.pruneSeq)
		s.pruneOpened = false
	}
}

func (s *e2eShard) applyUserBatches(t testing.TB, batches ...replication.RelationMutationBatch) {
	t.Helper()
	if !s.userOpened {
		s.userEpoch = s.openSession(t, replication.CommandAuthorityData, []byte("tenant-a"), s.userClient)
		s.userSeq = 1
		s.userOpened = true
	}
	s.userSeq++
	st := s.currentState(t)
	h := sha256.New()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], s.userSeq)
	_, _ = h.Write(buf[:])
	for _, b := range batches {
		for _, m := range b.Mutations {
			_, _ = h.Write(m.Key)
			_, _ = h.Write(m.Value)
		}
	}
	var fp [32]byte
	_ = h.Sum(fp[:0])
	cmd := replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: replication.CommandAuthorityData, Kind: replication.CommandMutationBatch,
		Tenant: []byte("tenant-a"), ClientID: s.userClient, ClientEpoch: s.userEpoch,
		ClientSequence: s.userSeq, AckThrough: s.userSeq - 1,
		Fingerprint: fp, Batches: batches,
	}
	beforeChain := st.DataChainDigest
	s.applyEncodedCommand(t, cmd)
	if s.currentState(t).DataChainDigest == beforeChain {
		raw, _ := replication.AppendCommand(nil, cmd)
		comp, err := s.machine.LookupCompletion(raw)
		t.Fatalf("applyUserBatches did not mutate state: seq=%d epoch=%d err=%v comp=%+v", s.userSeq, s.userEpoch, err, comp)
	}
}

func (s *e2eShard) readAllRows(t testing.TB, relationIndex int) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	snap, err := s.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	relSnap, ok := snap.Relation(replication.RelationID(relationIndex + 1))
	if !ok {
		t.Fatalf("missing relation %d", relationIndex+1)
	}
	if err := relSnap.RangeRaw(func(k, v []byte) error {
		out[string(k)] = bytes.Clone(v)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func e2eDocInRange(t testing.TB, prog *distribution.DocumentPointProgram, r distribution.KeyRange, prefix string, start int) (string, []byte, int) {
	t.Helper()
	var ws distribution.DocumentPointWorkspace
	for i := start; i < start+20000; i++ {
		id := fmt.Sprintf("%s-%05d", prefix, i)
		doc := []byte(fmt.Sprintf(`{"id":"%s","val":%d}`, id, i))
		pt, err := prog.Point(doc, &ws)
		if err != nil {
			t.Fatal(err)
		}
		if r.Contains(pt) {
			return id, doc, i + 1
		}
	}
	t.Fatalf("could not find doc in range %+v", r)
	return "", nil, 0
}

func e2eGlobalIndexKeyInRange(t testing.TB, profile replicatedstate.GlobalIndexProfile, r distribution.KeyRange, prefix string, baseID string, start int) (string, []byte, []byte, int) {
	t.Helper()
	for i := start; i < start+20000; i++ {
		email := fmt.Sprintf("%s-%05d@example.com", prefix, i)
		idxTuple, err := distribution.CurrentTupleCodec.AppendTuple(nil, []distribution.Scalar{distribution.NewString(email)})
		if err != nil {
			t.Fatal(err)
		}
		pt, _, ok := distribution.NativePointForEncodedTuplePrefix(idxTuple, 1, profile.BucketBits)
		if !ok || !r.Contains(pt) {
			continue
		}
		key := idxTuple
		if !profile.Unique {
			loc, err := distribution.CurrentTupleCodec.AppendTuple(nil, []distribution.Scalar{
				distribution.NewString(baseID),
			})
			if err != nil {
				t.Fatal(err)
			}
			key = append(append([]byte(nil), idxTuple...), loc...)
		}
		val := []byte(fmt.Sprintf("[%q]", baseID))
		return email, key, val, i + 1
	}
	t.Fatalf("could not find global index key in range %+v", r)
	return "", nil, nil, 0
}
