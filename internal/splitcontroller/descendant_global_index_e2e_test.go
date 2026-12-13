package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

const e2eBucketBits = distribution.DefaultVirtualBucketBits

type e2eShard struct {
	dir           string
	binding       replicatedstate.Binding
	bootstrap     *pb.Snapshot
	system        *durable.Collection
	relations     []*durable.Collection
	relationNames []string
	indexProfile  *replicatedstate.GlobalIndexProfile
	placement     distribution.KeyRange
	capture       *durable.Collection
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

func e2eOpenCollection(t testing.TB, dir, name string, opts durable.Options, create bool) (*durable.Collection, *os.File) {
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
	var col *durable.Collection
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

func e2eRelationTarget(col *durable.Collection, opaque bool, idxVal *e2eGlobalIndexValidator) replicatedstate.CollectionTarget {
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
	return replicatedstate.CollectionTarget{
		Collection: col, Validation: validation, ValidationDigest: digest, Validator: validator,
		Limits: replicatedstate.CollectionLimits{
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
		return rangesplit.NewSourceCapture(partitioner, replicatedstate.TransitionCaptureCollectionName, s.capture)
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

	sysCol, sysF := e2eOpenCollection(t, dir, "system", durable.Options{OpaqueValues: true}, true)
	baseCol, baseF := e2eOpenCollection(t, dir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	capCol, capF := e2eOpenCollection(t, dir, replicatedstate.TransitionCaptureCollectionName, e2eCaptureOptions(), true)
	s.system = sysCol
	s.capture = capCol
	s.relations = []*durable.Collection{baseCol}
	s.relationNames = []string{"docs"}
	s.files = []*os.File{sysF, baseF, capF}

	if indexProfile != nil {
		idxCol, idxF := e2eOpenCollection(t, dir, "docs_idx_email", durable.Options{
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
			Name: replicatedstate.TransitionCaptureCollectionName, Collection: capCol,
		},
		TransitionCaptureFactory: s.makeCaptureFactory(),
		TxnLimits: durable.TxnLimits{
			MaxCollections: 2 + len(s.relations),
			MaxDocuments:   maxDocs,
			MaxBytes:       64 << 20,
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
			replicatedstate.UserCollection{Name: "docs", Target: e2eRelationTarget(s.relations[0], false, nil)},
			s.txnLog, s.machineOpts,
		)
		if err != nil {
			t.Fatalf("Open (initial=%v): %v", isInitial, err)
		}
		return m
	}
	idxVal := &e2eGlobalIndexValidator{profile: *s.indexProfile, owned: s.placement}
	bundle := []replicatedstate.RelationCollection{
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
	capF := openFile(replicatedstate.TransitionCaptureCollectionName)
	opens := []durable.TransactionCollectionOpen{
		{File: sysF, Options: durable.Options{OpaqueValues: true}},
		{File: baseF, Options: durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10}},
		{File: capF, Options: e2eCaptureOptions()},
	}
	files := []*os.File{sysF, baseF, capF}
	if s.indexProfile != nil {
		idxF := openFile("docs_idx_email")
		opens = append(opens, durable.TransactionCollectionOpen{
			File: idxF, Options: durable.Options{MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10},
		})
		files = append(files, idxF)
	}
	cols, txnLog, err := durable.OpenCollectionsWithTransactions(s.dir, durable.TxnLogOptions{}, opens)
	if err != nil {
		for _, f := range files {
			_ = f.Close()
		}
		t.Fatalf("OpenCollectionsWithTransactions: %v", err)
	}
	s.system = cols[0]
	s.relations = []*durable.Collection{cols[1]}
	s.capture = cols[2]
	if s.indexProfile != nil {
		s.relations = append(s.relations, cols[3])
	}
	s.files = files
	s.txnLog = txnLog
	s.machineOpts.TransitionCaptureTarget = replicatedstate.TransitionCaptureTarget{
		Name: replicatedstate.TransitionCaptureCollectionName, Collection: s.capture,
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

// Proposers backed directly by the real e2eShard's replicatedstate.Machine.
type e2eCaptureProposer struct {
	t     testing.TB
	shard *e2eShard
}

func (p *e2eCaptureProposer) ProposeSourceCaptureActivation(_ context.Context, _ OperationID, _ raftservice.ServingFence, body []byte) error {
	if !p.shard.topoOpened {
		p.shard.topoEpoch = p.shard.openSession(p.t, replication.CommandAuthorityTopology, p.shard.topoTenant, p.shard.topoClient)
		p.shard.topoSeq = 1
		p.shard.topoOpened = true
	}
	// Re-bind PriorApplied/PriorEntryDigest/PriorDataChainDigest if opening the
	// topology session advanced Applied by 1 (mirroring RF3SourceCaptureActivationProposer).
	st := p.shard.currentState(p.t)
	p.shard.topoSeq++
	cmd := replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: replication.CommandAuthorityTopology, Kind: replication.CommandSplitCaptureActivate,
		Tenant: p.shard.topoTenant, ClientID: p.shard.topoClient, ClientEpoch: p.shard.topoEpoch,
		ClientSequence: p.shard.topoSeq, AckThrough: p.shard.topoSeq - 1,
		Fingerprint: sha256.Sum256(body), SplitCaptureActivation: body,
	}
	p.shard.applyEncodedCommand(p.t, cmd)
	if _, ok := p.shard.machine.SplitCaptureActivation(); !ok {
		return ErrTopologyConflict
	}
	return nil
}

// errE2EReleaseFault is the injected loss of a release entry's reply.
var errE2EReleaseFault = errors.New("e2e: release reply lost")

// e2eReleaseFaults interrupts the release sub-steps of one split.
type e2eReleaseFaults struct {
	// after is the release entry (1 = capture retirement, then each session
	// Retire and Release in order) whose reply is lost once it has applied.
	after int
	// crash also reopens the source shard and rebuilds its local actions and
	// executors, as a process restart would.
	crash bool
	// rebuildAfterPrune rebuilds the source's local actions and executors once,
	// on the first observation whose retained step is the capture retirement.
	rebuildAfterPrune bool
	// observe sees every post-drain observation together with its action.
	observe func(*Plan, Observation, Action, error)

	fired, rebuilt, reopen bool
}

// e2eRetireProposer stands in for the RF3 factory: the retirement is proposed
// through the retained-prune session rebuilt from its replicated header, and
// settlement decides from the replicated headers of both operation sessions.
type e2eRetireProposer struct {
	t           testing.TB
	shard       *e2eShard
	faults      *e2eReleaseFaults
	proposals   int
	settlements int
	entries     int
}

func (p *e2eRetireProposer) OpenSourceCaptureRetireProposer(context.Context, *Plan, Observation) (SourceCaptureRetireProposer, func() error, error) {
	return p, func() error { return nil }, nil
}

// entry counts one applied release entry and loses its reply when the
// injected fault names it.
func (p *e2eRetireProposer) entry() error {
	p.entries++
	if p.faults == nil || p.faults.fired || p.faults.after != p.entries {
		return nil
	}
	p.faults.fired = true
	if p.faults.crash {
		p.shard.crashAndReopen(p.t)
		p.faults.reopen = true
	}
	return errE2EReleaseFault
}

func (p *e2eRetireProposer) SettleSourceTopologySessions(context.Context, *Plan, Observation) error {
	p.settlements++
	if err := p.shard.settleTopologySession(p.t, p.shard.pruneTenant, p.shard.pruneClient, p.entry); err != nil {
		return err
	}
	p.shard.pruneOpened = false
	if err := p.shard.settleTopologySession(p.t, p.shard.topoTenant, p.shard.topoClient, p.entry); err != nil {
		return err
	}
	p.shard.topoOpened = false
	return nil
}

func (p *e2eRetireProposer) ProposeSourceCaptureRetire(_ context.Context, _ OperationID, body []byte) error {
	p.proposals++
	header, _, found := p.shard.topologySession(p.t, p.shard.pruneTenant, p.shard.pruneClient)
	if !found || header.Status != replicatedstate.SessionActive {
		return ErrTopologyConflict
	}
	sequence := header.HighSequence + 1
	cmd := p.shard.topologyCommand(p.t, replication.CommandSplitCaptureRetire, p.shard.pruneTenant, p.shard.pruneClient,
		header.ClientEpoch, sequence, header.AckThrough)
	cmd.Fingerprint, cmd.SplitCaptureRetire = sha256.Sum256(body), body
	p.shard.applyEncodedCommand(p.t, cmd)
	p.shard.pruneSeq = sequence
	cut, err := p.shard.machine.Snapshot()
	if err != nil {
		return err
	}
	_, found, err = cut.SplitCaptureActivationRecord()
	if closeErr := cut.Close(); err != nil || closeErr != nil || found {
		return errors.Join(err, closeErr, ErrTopologyConflict)
	}
	return p.entry()
}

type e2eSealProposer struct {
	t     testing.TB
	shard *e2eShard
}

func (p *e2eSealProposer) ProposeOwnershipTransition(_ context.Context, _ raftservice.ServingFence, raw []byte) error {
	idx := p.shard.nextIndex
	p.shard.nextIndex++
	if _, err := p.shard.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: idx, Term: p.shard.term, Type: pb.EntryNormal,
	}, raw); err != nil {
		return err
	}
	p.shard.binding = p.shard.currentState(p.t).Binding
	return nil
}

type e2ePruneProposer struct {
	t     testing.TB
	shard *e2eShard
	store *DurableRuntimeStore
	plan  *Plan
}

func (p *e2ePruneProposer) ProposeRetainedPrune(_ context.Context, op OperationID, _ raftservice.ServingFence, batch rangesplit.RetainedPruneBatch) error {
	if !p.shard.pruneOpened {
		p.shard.pruneEpoch = p.shard.openSession(p.t, replication.CommandAuthorityTopology, p.shard.pruneTenant, p.shard.pruneClient)
		p.shard.pruneSeq = 1
		p.shard.pruneOpened = true
	}
	cert, _, ok, err := p.store.LoadCutoverCertificate(p.plan.partitioner)
	if err != nil || !ok {
		return errors.Join(ErrTopologyConflict, err)
	}
	cut := cert.SourceCut()
	p.shard.pruneSeq++
	var mutations []replication.Mutation
	it := batch.Iterator()
	for it.Next() {
		doc := it.Document()
		mutations = append(mutations, replication.Mutation{
			Kind:                replication.MutationDeleteDigestEqual,
			Key:                 bytes.Clone(it.Key()),
			ExpectedValueLength: uint64(len(doc)),
			ExpectedValueDigest: sha256.Sum256(doc),
		})
	}
	st := p.shard.currentState(p.t)
	cmd := replication.Command{
		ClusterID: st.Binding.ClusterID, ClusterIncarnation: st.Binding.ClusterIncarnation,
		TopologyRecoveryEpoch: st.Binding.TopologyRecoveryEpoch, ShardIncarnation: st.Binding.ShardIncarnation,
		GroupID: st.Binding.GroupID, Distribution: st.Binding.Distribution, Shard: st.Binding.Shard, AllocationGeneration: st.Binding.AllocationGeneration, ReplicaSetVersion: st.ReplicaSetVersion,
		ActivePolicyGeneration: st.Binding.ActivePolicyGeneration, ProtectionEpoch: st.Binding.ProtectionEpoch,
		OwnershipEpoch: st.Binding.OwnershipEpoch, SchemaGeneration: st.Binding.SchemaGeneration,
		RoutingVersion: st.Binding.RoutingVersion, RouteGeneration: st.Binding.RouteGeneration,
		AuthorityClass: replication.CommandAuthorityTopology, Kind: replication.CommandRetainedPrune,
		Tenant: p.shard.pruneTenant, ClientID: p.shard.pruneClient, ClientEpoch: p.shard.pruneEpoch,
		ClientSequence: p.shard.pruneSeq, AckThrough: p.shard.pruneSeq - 1,
		Fingerprint: batch.Digest,
		RetainedPrune: replication.RetainedPruneProof{
			OperationDigest:   [32]byte(op),
			CertificateDigest: cert.Digest(),
			BatchDigest:       batch.Digest,
			DataChainDigest:   cut.DataChainDigest,
			EntryDigest:       cut.EntryDigest,
			BaseDigest:        cut.BaseDigest,
			CutApplied:        cut.Applied,
			CutTerm:           cut.Term,
			OwnershipEpoch:    st.Binding.OwnershipEpoch,
			RoutingVersion:    st.Binding.RoutingVersion,
			RouteGeneration:   st.Binding.RouteGeneration,
			RetainedRange:     st.Binding.OwnedRange,
		},
		Batches: []replication.RelationMutationBatch{
			{Relation: batch.Relation(), Mutations: mutations},
		},
	}
	p.shard.applyEncodedCommand(p.t, cmd)
	return nil
}

type e2eTailResolver struct {
	retained uint8
	child    uint8
	actions  *LocalChildActions
}

func (r e2eTailResolver) ResolveSplitTailSinks(_ context.Context, plan *Plan, observed Observation) ([]rangesplit.TailSink, error) {
	sinks := make([]rangesplit.TailSink, plan.childCount)
	sinks[r.retained] = func(rangesplit.TailBatch) error { return nil }
	set := *observed.Artifacts
	sinks[r.child] = func(batch rangesplit.TailBatch) error {
		return r.actions.ApplyTailBatch(plan, set, r.child, batch)
	}
	return sinks, nil
}

type e2eStageExecutor struct {
	source *LocalSourceActions
	child  *LocalChildActions
}

func (e e2eStageExecutor) ExecuteRemoteChildStage(_ context.Context, plan *Plan, observed Observation, child uint8) error {
	f, err := e.source.OpenChildArtifact(plan, *observed.Artifacts, child)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = e.child.ExecuteStageChild(plan, *observed.Artifacts, child, f)
	return err
}

type e2eCatalogAuthority struct {
	current *gateway.Snapshot
}

func (a *e2eCatalogAuthority) Publish(_ context.Context, expected uint64, next *gateway.Snapshot) error {
	if a.current.Generation() != expected {
		return gateway.ErrCatalogGenerationMismatch
	}
	a.current = next
	return nil
}

func (a *e2eCatalogAuthority) RetryPending(context.Context) error { return nil }

func (a *e2eCatalogAuthority) Read(context.Context) (*gateway.Snapshot, error) { return a.current, nil }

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

// runFullControllerSplit executes one complete online split through splitcontroller
// (Reconcile + CompositeShardActionExecutor + LocalSourceActions + LocalChildActions
// + ExecutePublishCatalog + ExecuteCertifiedPruneRetained + TerminalSplitOperationRetirer).
func runFullControllerSplit(
	t testing.TB,
	catalogAuth *e2eCatalogAuthority,
	source *e2eShard,
	dist distribution.DistributionName,
	rightShard distribution.ShardID,
	rightAlloc distribution.ShardAllocationGeneration,
	rightEndpoint distribution.EndpointID,
	rightGroupNum byte,
	splitPoint distribution.KeyspacePoint,
	indexRelations []sqldriver.ReplicatedShardRelationIdentity,
	indexProfiles []rangesplit.RelationProfile,
	onMidBackfill func(),
	onMidPrune func(),
	crashMidSplit bool,
	crashPrePrune bool,
	crashMidReclaim bool,
	faults *e2eReleaseFaults,
) *e2eShard {
	t.Helper()
	ctx := t.Context()
	manifest, ok := catalogAuth.current.Manifest(dist)
	if !ok {
		t.Fatal("missing manifest")
	}
	srcState := source.currentState(t)
	srcManifestDigest, err := source.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}

	sourceIdent := autosplit.SourceIdentity{
		Distribution: dist, Shard: distribution.ShardID(srcState.Binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(srcState.Binding.AllocationGeneration),
		OwnershipEpoch:       distribution.OwnershipEpoch(srcState.Binding.OwnershipEpoch),
		RoutingVersion:       manifest.Version(),
		Range:                srcState.Binding.OwnedRange,
		BucketBits:           e2eBucketBits,
	}
	splitPlan, err := autosplit.PlanSplit(manifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: sourceIdent, WindowSequence: 1, Kind: autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{splitPoint}, BoundaryCount: 1,
			CandidateBin: 32, CurrentPressurePPM: 950_000,
			PredictedPressurePPM: 700_000, BenefitPPM: 250_000,
		},
		RetainChild: 0, NextRoutingVersion: manifest.Version() + 1,
		AllocationHighWater: rightAlloc - 1,
		Destinations: []autosplit.Destination{{
			Shard: rightShard, AllocationGeneration: rightAlloc,
			Leaders: []distribution.EndpointID{rightEndpoint}, OwnershipEpoch: sourceIdent.OwnershipEpoch + 1,
		}},
	})
	if err != nil {
		t.Fatalf("PlanRangeSplit: %v", err)
	}
	partitioner, err := rangesplit.NewPartitioner(splitPlan, "docs", []string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatalf("NewPartitioner: %v", err)
	}
	baseOnly := partitioner
	if len(indexProfiles) > 0 {
		partitioner, err = partitioner.BindRelations(rangesplit.BundleProfile{
			SchemaGeneration: srcState.Binding.SchemaGeneration,
			SourceManifest:   srcManifestDigest,
			ChildManifests:   [][32]byte{srcManifestDigest, srcManifestDigest},
			Relations:        indexProfiles,
		})
		if err != nil {
			t.Fatalf("BindRelations: %v", err)
		}
	}

	rightIdent, _ := splitPlan.ChildIdentity(1)
	walID := raftstore.Identity{
		ClusterID: testID(1), ClusterIncarnation: testID(2),
		Distribution: string(dist), Shard: string(rightShard),
		AllocationGeneration: uint64(rightAlloc),
		ShardIncarnation:     testID(10 + rightGroupNum),
		GroupID:              testID(20 + rightGroupNum),
		MemberID:             1, StoreID: testID(30 + rightGroupNum),
	}
	authority := sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: uint64(rightIdent.OwnershipEpoch), SchemaGeneration: 1,
		RoutingVersion: uint64(splitPlan.Manifest().Version()), RouteGeneration: catalogAuth.current.Generation() + 1,
	}
	childSQLBinding, err := raftmember.BindingForNewWAL(walID, 1, authority)
	if err != nil {
		t.Fatal(err)
	}
	replicaRoot := filepath.Join(t.TempDir(), "replica-1")
	childSQL := sqldriver.ReplicatedShardStoreIdentity{
		Binding: childSQLBinding, LogID: testID(50 + rightGroupNum),
		UserTable: "docs", Relations: indexRelations,
		RelationManifestDigest: srcManifestDigest,
	}
	target := ChildTarget{
		Child: 1, Endpoint: rightEndpoint, ReplicaSetVersion: 1,
		RelationManifestDigest: srcManifestDigest,
		WAL:                    walID, TopologyRecoveryEpoch: 1, Authority: authority,
		SQL: childSQL,
		Replicas: []ChildReplicaTarget{{
			Member: 1, Node: testID(20 + rightGroupNum), StoreID: walID.StoreID,
			NodeIncarnation: 1,
			Endpoint:        distribution.EndpointID(string(rightEndpoint) + "-peer"),
			NativeEndpoint:  rightEndpoint,
			ControlEndpoint: distribution.EndpointID(string(rightEndpoint) + "-control"),
			SnapshotAddress: fmt.Sprintf("127.0.0.1:%d", 9200+int(rightGroupNum)),
			WAL:             walID,
			RuntimeRoot:     replicaRoot,
			WALPath:         filepath.Join(replicaRoot, "child.wal"),
			SQLPath:         filepath.Join(replicaRoot, "child.vdb"),
			SQL:             childSQL,
			Apply: sqldriver.ReplicatedApplyIdentity{
				Storage:          "apply-1",
				CaptureStorage:   "capture-1",
				ValidationDigest: sha256.Sum256([]byte("e2e-apply-validation")),
				MaxSessions:      128, RetryWindow: 8,
				Placement: sqldriver.ReplicatedPlacementProfile{
					ShardKeys: []string{"/id"},
					Range:    rightIdent.Range,
				},
			},
			CertificateDigest: sha256.Sum256([]byte("e2e-cert")),
		}},
	}
	if len(indexRelations) > 1 {
		// A recipe that routes only the base relation would move base rows
		// without their index rows; admission must refuse it.
		if _, err := NewPlan(catalogAuth.current, splitPlan, baseOnly, []ChildTarget{target}); !errors.Is(err, ErrInvalidPlan) {
			t.Fatalf("base-only recipe for an index bundle: %v", err)
		}
	}
	plan, err := NewPlan(catalogAuth.current, splitPlan, partitioner, []ChildTarget{target})
	if err != nil {
		t.Fatalf("NewPlan: %v", err)
	}
	if plan.RecipeRelationCount() != max(1, len(indexRelations)) {
		t.Fatalf("plan recipe routes %d relations, child owns %d", plan.RecipeRelationCount(), len(indexRelations))
	}
	source.bindOperation(plan.OperationID())

	// Open durable runtime stores for source and non-retained child.
	srcStoreDir := t.TempDir()
	srcStore, err := OpenDurableRuntimeStore(srcStoreDir, plan.OperationID(), srcManifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srcStore.Close() })
	srcActions, err := NewLocalSourceActions(srcStore, source.machine, source.capture)
	if err != nil {
		t.Fatal(err)
	}

	childDir := t.TempDir()
	childSys, childSysF := e2eOpenCollection(t, childDir, "system", durable.Options{OpaqueValues: true}, true)
	childBase, childBaseF := e2eOpenCollection(t, childDir, "docs", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}, true)
	childCap, childCapF := e2eOpenCollection(t, childDir, replicatedstate.TransitionCaptureCollectionName, e2eCaptureOptions(), true)
	childFiles := []*os.File{childSysF, childBaseF, childCapF}
	childCols := []*durable.Collection{childBase}
	childRelNames := []string{"docs"}
	if source.indexProfile != nil {
		childIdx, childIdxF := e2eOpenCollection(t, childDir, "docs_idx_email", durable.Options{
			MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
		}, true)
		childCols = append(childCols, childIdx)
		childRelNames = append(childRelNames, "docs_idx_email")
		childFiles = append(childFiles, childIdxF)
	}

	childStore, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), srcManifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = childStore.Close() })
	var childActions *LocalChildActions
	if len(childCols) > 1 {
		childActions, err = NewLocalChildBundleActions(childStore, childCols, 0)
	} else {
		childActions, err = NewLocalChildActions(childStore, childBase, 0)
	}
	if err != nil {
		t.Fatal(err)
	}

	retireProposer := &e2eRetireProposer{t: t, shard: source, faults: faults}
	makeExec := func(sa *LocalSourceActions) (*CompositeShardActionExecutor, *CompositeShardActionExecutor) {
		srcExec, err := NewCompositeShardActionExecutor(CompositeShardActionExecutorOptions{
			Operation:     plan.OperationID(),
			Actions:       SourceSplitActionMask(),
			Source:        sa,
			Capture:       &e2eCaptureProposer{t: t, shard: source},
			TailSinks:     e2eTailResolver{retained: 0, child: 1, actions: childActions},
			Seal:          &e2eSealProposer{t: t, shard: source},
			Prune:         &e2ePruneProposer{t: t, shard: source, store: srcStore, plan: plan},
			RetireFactory: retireProposer,
			PruneLimits: rangesplit.RetainedPruneLimits{
				MaxKeys: 2, MaxKeyBytes: 1024, MaxScanRows: 16,
			},
			ArtifactChunkBytes: rangesplit.MinChildArtifactChunkBytes,
		})
		if err != nil {
			t.Fatal(err)
		}
		childExec, err := NewCompositeShardActionExecutor(CompositeShardActionExecutorOptions{
			Operation: plan.OperationID(),
			Actions:   actionBit(ActionStageChild),
			Child:     1,
			Stage:     e2eStageExecutor{source: sa, child: childActions},
		})
		if err != nil {
			t.Fatal(err)
		}
		return srcExec, childExec
	}
	srcExec, childExec := makeExec(srcActions)

	// Open the topology session BEFORE capture activation so cutState matches
	// the exact prior cut when ProposeSourceCaptureActivation applies.
	if !source.topoOpened {
		source.topoEpoch = source.openSession(t, replication.CommandAuthorityTopology, source.topoTenant, source.topoClient)
		source.topoSeq = 1
		source.topoOpened = true
	}

	var rightChild *e2eShard
	var cutClock hlc.Timestamp
	var childObs *ChildObservation
	olderDrained := false
	midBackfillRan := false
	midPruneRan := false
	crashedMidSplit := false
	crashedPrePrune := false

	buildObservation := func() Observation {
		st := source.currentState(t)
		obs := Observation{
			Catalog:             catalogAuth.current,
			SourceState:         st,
			SourceStatus:        testLeaderStatus(st),
			SourceServing:       source.servingState(t),
			OlderCatalogDrained: olderDrained,
		}
		if capAct, ok := source.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture); ok && capAct != nil {
			obs.Capture = capAct
			obs.CaptureHead = capAct.Head()
		}
		if art, _, ok, err := srcStore.LoadChildArtifacts(plan.partitioner); err != nil {
			t.Fatal(err)
		} else if ok {
			obs.Artifacts = &art
			if stage, ok, err := childActions.Observe(plan, art, 1); err != nil {
				t.Fatal(err)
			} else if ok {
				obs.Stages[1] = &stage
			}
		}
		if tail, _, ok, err := srcStore.LoadTailCursor(plan.partitioner); err != nil {
			t.Fatal(err)
		} else if ok {
			obs.Tail = &tail
		}
		if cert, _, ok, err := srcStore.LoadCutoverCertificate(plan.partitioner); err != nil {
			t.Fatal(err)
		} else if ok {
			obs.Certificate = &cert
			if prune, _, ok, err := srcStore.LoadRetainedPrune(plan.partitioner, cert); err != nil {
				t.Fatal(err)
			} else if ok {
				obs.Prune = &prune
			}
			if olderDrained {
				obs.RetainedPruneCertificate = testRetainedPruneCertificate(t, plan, catalogAuth.current, cert)
			}
		}
		obs.Children[1] = childObs
		obs.Release = source.release(t, plan.OperationID())
		return obs
	}

	var lastAction Action
	var lastErr error
	for step := 0; step < 2048; step++ {
		obs := buildObservation()
		action, err := Reconcile(plan, obs)
		lastAction, lastErr = action, err
		if faults != nil && faults.observe != nil && olderDrained {
			faults.observe(plan, obs, action, err)
			if source.currentState(t).Applied != obs.SourceState.Applied {
				// The hook applied entries to the source; act on a fresh cut.
				continue
			}
		}
		if errors.Is(err, ErrSessionTransferRequired) {
			source.closeAllSessions(t)
			continue
		}
		if err != nil {
			t.Fatalf("step=%d Reconcile: %v", step, err)
		}
		switch action.Kind {
		case ActionStartCapture:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionStartCapture: %v", err)
			}
			if crashMidSplit && !crashedMidSplit {
				crashedMidSplit = true
				beforeFactory := source.factoryCalls
				source.crashAndReopen(t)
				if source.factoryCalls != beforeFactory+1 {
					t.Fatalf("mid-split reopen did not invoke TransitionCaptureFactory: %d -> %d", beforeFactory, source.factoryCalls)
				}
				srcActions, err = NewLocalSourceActions(srcStore, source.machine, source.capture)
				if err != nil {
					t.Fatal(err)
				}
				srcExec, childExec = makeExec(srcActions)
			}
		case ActionBuildArtifacts:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionBuildArtifacts: %v", err)
			}
			if onMidBackfill != nil && !midBackfillRan {
				midBackfillRan = true
				onMidBackfill()
			}
		case ActionStageChild:
			if err := childExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionStageChild: %v", err)
			}
		case ActionCatchUpTail:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionCatchUpTail: %v", err)
			}
		case ActionSealSource:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionSealSource: %v", err)
			}
			// Verify epoch N activation is retired from SplitCaptureActivation()
			// while the finishable SourceCapture stays attached for post-seal prune!
			if _, found := source.machine.SplitCaptureActivation(); found {
				t.Fatal("SplitCaptureActivation still active after ActionSealSource")
			}
			if source.machine.ActiveTransitionCapture() == nil {
				t.Fatal("SourceCapture prematurely detached on ActionSealSource")
			}
		case ActionCertifyCutover:
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				t.Fatalf("ActionCertifyCutover: %v", err)
			}
		case ActionActivateChild:
			// Initialize the real durable replicatedstate.Machine for the non-retained child!
			cert := *obs.Certificate
			childTxn, err := durable.NewTxnLog(childDir, durable.TxnLogOptions{})
			if err != nil {
				t.Fatal(err)
			}
			childBinding := replicatedstate.Binding{
				ClusterID: walID.ClusterID, ClusterIncarnation: walID.ClusterIncarnation,
				TopologyRecoveryEpoch: 1,
				Distribution:          string(dist), Shard: string(rightShard),
				AllocationGeneration: uint64(rightAlloc),
				ShardIncarnation:     walID.ShardIncarnation, GroupID: walID.GroupID,
				ActivePolicyGeneration: 1, ProtectionEpoch: 1,
				OwnershipEpoch: uint64(rightIdent.OwnershipEpoch), SchemaGeneration: 1,
				RoutingVersion: uint64(splitPlan.Manifest().Version()), RouteGeneration: catalogAuth.current.Generation() + 1,
				OwnedRange: rightIdent.Range,
			}
			maxDocs, err := replicatedstate.RequiredBundleTransactionDocuments(64*len(childCols), 8, true)
			if err != nil {
				t.Fatal(err)
			}
			childShard := &e2eShard{
				dir:           childDir,
				binding:       childBinding,
				bootstrap:     e2eBootstrapSnapshot(),
				system:        childSys,
				relations:     childCols,
				relationNames: childRelNames,
				indexProfile:  source.indexProfile,
				placement:     rightIdent.Range,
				openBaseRange: rightIdent.Range,
				capture:       childCap,
				txnLog:        childTxn,
				files:         childFiles,
				term:          2,
				userClient:    replication.ID128(testID(40 + rightGroupNum)),
			}
			t.Cleanup(childShard.closeAll)
			childShard.machineOpts = replicatedstate.Options{
				MaxSessions: 128, RetryWindow: 8,
				TransitionCaptureTarget: replicatedstate.TransitionCaptureTarget{
					Name: replicatedstate.TransitionCaptureCollectionName, Collection: childCap,
				},
				TransitionCaptureFactory: childShard.makeCaptureFactory(),
				TxnLimits: durable.TxnLimits{
					MaxCollections: 2 + len(childCols), MaxDocuments: maxDocs, MaxBytes: 64 << 20,
				},
			}
			stageRaw, err := rangesplit.AppendChildStageCursor(nil, obs.Stages[1])
			if err != nil {
				t.Fatal(err)
			}
			stage, err := rangesplit.NewChildStageBundleWithOptions(
				plan.partitioner, obs.Artifacts.Children[1], childCols, stageRaw, rangesplit.ChildStageOptions{},
			)
			if err != nil {
				t.Fatal(err)
			}
			var childMachine *replicatedstate.Machine
			if len(childCols) == 1 {
				childMachine, _, _, err = stage.InitializeReplicatedChild(cert, rangesplit.ChildActivationTarget{
					Binding:         childBinding,
					StaticBootstrap: childShard.bootstrap,
					System:          e2eRelationTarget(childSys, true, nil),
					User:            replicatedstate.UserCollection{Name: "docs", Target: e2eRelationTarget(childBase, false, nil)},
					TxnLog:          childTxn,
					MachineOptions:  childShard.machineOpts,
				})
			} else {
				idxVal := &e2eGlobalIndexValidator{profile: *source.indexProfile, owned: rightIdent.Range}
				childMachine, _, _, err = stage.InitializeReplicatedChildBundle(cert, rangesplit.ChildBundleActivationTarget{
					Binding:         childBinding,
					StaticBootstrap: childShard.bootstrap,
					System:          e2eRelationTarget(childSys, true, nil),
					Relations: []replicatedstate.RelationCollection{
						{Relation: 1, Kind: replicatedstate.RelationJSON, Name: "docs", Target: e2eRelationTarget(childBase, false, nil)},
						{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Name: "docs_idx_email", GlobalIndex: *source.indexProfile, Target: e2eRelationTarget(childCols[1], false, idxVal)},
					},
					TxnLog:         childTxn,
					MachineOptions: childShard.machineOpts,
				})
			}
			if err != nil {
				t.Fatalf("InitializeReplicatedChild: %v", err)
			}
			// The child continues the parent's commit clock from the cut, so
			// no key's timestamp regresses across the split.
			cutClock = cert.CommitClock()
			if cutClock.IsEmpty() || childMachine.CommitClock() != cutClock ||
				source.machine.CommitClock().Less(cutClock) {
				t.Fatalf("child clock = %v, certificate = %v, parent = %v",
					childMachine.CommitClock(), cutClock, source.machine.CommitClock())
			}
			childShard.machine = childMachine
			childShard.nextIndex = childShard.currentState(t).Applied + 1
			rightChild = childShard

			applyProfile := sqldriver.ReplicatedApplyCapacityProfile{
				Binding: target.SQL.Binding, Initialized: true,
				RelationManifestDigest: target.RelationManifestDigest,
				Applied:                cert.SourceCut().Applied,
				SessionEpochHighWater:  cert.SourceCut().Applied,
				MaxSessions:            128, RetryWindow: 8,
			}
			childObs = &ChildObservation{
				Child:           1,
				Phase:           ChildPhaseRuntimeAdopted,
				ApplyIdentity:   target.Replicas[0].Apply,
				ApplyProfile:    applyProfile,
				WALBinding:      target.SQL.Binding,
				RuntimeIdentity: testRuntimeIdentity(target),
				ReadyReplicas:   testReadyServingStates(target, applyProfile, int(plan.leaderCounts[1]), cert.SourceCut().Applied),
			}
		case ActionPublishCatalog:
			if err := ExecutePublishCatalog(ctx, plan, obs, catalogAuth); err != nil {
				t.Fatalf("ExecutePublishCatalog: %v", err)
			}
		case ActionAwaitCatalogDrain:
			olderDrained = true
		case ActionPruneRetained:
			if crashPrePrune && !crashedPrePrune {
				crashedPrePrune = true
				beforeFactory := source.factoryCalls
				source.crashAndReopen(t)
				if source.factoryCalls != beforeFactory+1 {
					t.Fatalf("pre-prune reopen did not re-attach SourceCapture: %d -> %d", beforeFactory, source.factoryCalls)
				}
				srcActions, err = NewLocalSourceActions(srcStore, source.machine, source.capture)
				if err != nil {
					t.Fatal(err)
				}
				srcExec, childExec = makeExec(srcActions)
				obs = buildObservation()
			}
			if faults != nil && faults.rebuildAfterPrune && !faults.rebuilt {
				if step, stepErr := plan.retainedSourceStep(obs); stepErr == nil && step == retainedStepRetire {
					// A fresh process holds no memory of the prune it ran.
					faults.rebuilt = true
					srcActions, err = NewLocalSourceActions(srcStore, source.machine, source.capture)
					if err != nil {
						t.Fatal(err)
					}
					srcExec, childExec = makeExec(srcActions)
				}
			}
			if err := srcExec.ExecuteAuthorizedSplitAction(ctx, plan, obs, action); err != nil {
				if !errors.Is(err, errE2EReleaseFault) {
					t.Fatalf("ActionPruneRetained: %v", err)
				}
				if faults.reopen {
					faults.reopen = false
					srcActions, err = NewLocalSourceActions(srcStore, source.machine, source.capture)
					if err != nil {
						t.Fatal(err)
					}
					srcExec, childExec = makeExec(srcActions)
				}
				continue
			}
			if onMidPrune != nil && !midPruneRan {
				midPruneRan = true
				onMidPrune()
			}
		case ActionComplete:
			// Completion is admitted only once the source shows the capture
			// retired and both operation sessions released.
			if release := source.release(t, plan.OperationID()); release.CaptureActive || release.PruneSession || release.CaptureSession {
				t.Fatalf("split completed with source state outstanding: %+v", release)
			}
			if retireProposer.proposals != 1 {
				t.Fatalf("retirement proposed %d times, want once", retireProposer.proposals)
			}
			if retireProposer.settlements == 0 {
				t.Fatal("operation sessions were never settled before completion")
			}
			// Terminal retirement only reclaims the retired backlog.
			if crashMidReclaim {
				// Reclaim 1 batch at a time and crash/reopen mid-reclamation!
				for i := 0; i < 64; i++ {
					done, err := srcActions.ReclaimRetiredCapture(plan, 1)
					if err != nil {
						t.Fatalf("ReclaimRetiredCapture step=%d: %v", i, err)
					}
					if done {
						break
					}
					beforeFactory := source.factoryCalls
					source.crashAndReopen(t)
					if source.factoryCalls != beforeFactory || source.machine.ActiveTransitionCapture() != nil {
						t.Fatalf("mid-reclaim reopen resurrected capture: factory %d->%d active=%v",
							beforeFactory, source.factoryCalls, source.machine.ActiveTransitionCapture())
					}
					srcActions, err = NewLocalSourceActions(srcStore, source.machine, source.capture)
					if err != nil {
						t.Fatal(err)
					}
				}
			} else {
				// Drive automatic finish & reclaim through TerminalSplitOperationRetirer + DynamicSplitData!
				data, err := NewDynamicSplitData(4)
				if err != nil {
					t.Fatal(err)
				}
				leaseRegistry, err := OpenRuntimeStoreRegistry(t.TempDir(), srcManifestDigest, 4, &runtimeTerminalAuthorityStub{
					operation: plan.OperationID(), proof: sha256.Sum256([]byte("terminal-proof")), terminal: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = leaseRegistry.Close() })
				lease, err := leaseRegistry.Acquire(plan.OperationID())
				if err != nil {
					t.Fatal(err)
				}
				if err := data.InstallSource(plan, plan.partitioner.Digest(), lease, srcActions, []rafttransport.NodeID{{1}}); err != nil {
					t.Fatal(err)
				}
				retirer, err := NewTerminalSplitOperationRetirer(&splitOperationTerminalAuthorityStub{
					operation: plan.OperationID(), digest: plan.partitioner.Digest(),
					proof: sha256.Sum256([]byte("terminal-proof")), terminal: true,
				}, nil, nil, nil)
				if err != nil {
					// NewTerminalSplitOperationRetirer requires at least one live index; bind a DynamicShardActionGrants.
					grants, gErr := NewDynamicShardActionGrants(4)
					if gErr != nil {
						t.Fatal(gErr)
					}
					retirer, err = NewTerminalSplitOperationRetirer(&splitOperationTerminalAuthorityStub{
						operation: plan.OperationID(), digest: plan.partitioner.Digest(),
						proof: sha256.Sum256([]byte("terminal-proof")), terminal: true,
					}, nil, grants, nil)
					if err != nil {
						t.Fatal(err)
					}
				}
				if err := retirer.BindSplitData(data); err != nil {
					t.Fatal(err)
				}
				if err := retirer.RetireTerminalOperation(ctx, plan.OperationID(), plan.partitioner.Digest()); err != nil {
					t.Fatalf("RetireTerminalOperation: %v", err)
				}
			}
			if source.capture.Len() != 0 {
				t.Fatalf("retired capture not empty after terminal retirement: len=%d", source.capture.Len())
			}
			// The retained source carries no session of this operation, so
			// the next split of it can seal.
			userSessions := uint64(0)
			if source.userOpened {
				userSessions = 1
			}
			if st := source.currentState(t); st.SessionCount != userSessions {
				t.Fatalf("source sessions after terminal retirement = %d, want %d", st.SessionCount, userSessions)
			}
			if source.machine.ActiveTransitionCapture() != nil {
				t.Fatal("retired capture still attached after terminal retirement")
			}
			// Crash & reopen post-reclaim: factory MUST NOT be invoked for retired epoch!
			beforeFactory := source.factoryCalls
			source.crashAndReopen(t)
			if source.factoryCalls != beforeFactory || source.machine.ActiveTransitionCapture() != nil {
				t.Fatalf("post-reclaim reopen resurrected retired capture: factory %d->%d", beforeFactory, source.factoryCalls)
			}
			if rightChild == nil {
				t.Fatal("right child was never initialized")
			}
			beforeRestart := rightChild.machine.CommitClock()
			rightChild.crashAndReopen(t)
			if rightChild.machine.CommitClock() != beforeRestart || beforeRestart.Less(cutClock) {
				t.Fatalf("reopened child clock = %v, before restart %v, cut %v",
					rightChild.machine.CommitClock(), beforeRestart, cutClock)
			}
			return rightChild
		default:
			t.Fatalf("unexpected action %+v", action)
		}
	}
	t.Fatalf("controller split did not converge within 2048 steps: lastAction=%+v lastErr=%v state=%+v", lastAction, lastErr, source.currentState(t))
	return nil
}

func TestControllerRepeatedDescendantSplitsEndToEnd(t *testing.T) {
	dist := distribution.DistributionName("orders")
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	mid1 := distribution.KeyspacePoint{0x80}
	mid2 := distribution.KeyspacePoint{0x40}
	mid3 := distribution.KeyspacePoint{0xc0}

	grandL1Range := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid2}}
	grandL2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Point: mid1}}
	grandR1Range := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Point: mid3}}
	grandR2Range := distribution.KeyRange{Start: mid3, End: distribution.KeyspaceEnd{Max: true}}

	rootManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID: "shard-root", AllocationGeneration: 1, Epoch: 1,
		Range: fullRange, Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	initialCatalog, err := gateway.NewSnapshot(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{
				Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
			}},
			Placements: []distribution.TablePlacement{{
				Table: "docs", Distribution: dist, Columns: []string{"/id"},
			}},
			Manifests: []*distribution.Manifest{rootManifest},
		},
		map[distribution.EndpointID]string{
			"node-a": "127.0.0.1:9001", "node-b": "127.0.0.1:9002",
			"node-c": "127.0.0.1:9003", "node-d": "127.0.0.1:9004",
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	catalogAuth := &e2eCatalogAuthority{current: initialCatalog}

	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}

	root := newE2EShard(t, dist, "shard-root", 1, 1, 1, 1, fullRange, 1, nil)
	oracle := make(map[string][]byte)
	nextDoc := 1

	seedInto := func(s *e2eShard, r distribution.KeyRange, prefix string, count int) {
		var muts []replication.Mutation
		for i := 0; i < count; i++ {
			k, v, n := e2eDocInRange(t, prog, r, prefix, nextDoc)
			nextDoc = n
			muts = append(muts, replication.Mutation{Kind: replication.MutationPut, Key: []byte(k), Value: v})
			oracle[k] = v
		}
		s.applyUserBatches(t, replication.RelationMutationBatch{Relation: 1, Mutations: muts})
	}

	// Seed rows across all 4 eventual grandchildren.
	seedInto(root, grandL1Range, "gl1-init", 5)
	seedInto(root, grandL2Range, "gl2-init", 5)
	seedInto(root, grandR1Range, "gr1-init", 5)
	seedInto(root, grandR2Range, "gr2-init", 5)

	// ---- SPLIT 1: root [0, Max) -> left [0, mid1) [retained], right [mid1, Max) [non-retained] ----
	right := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-right", 2, "node-b", 2, mid1, nil, nil,
		func() {
			// Concurrent writes during backfill/catchup spanning both left and right!
			seedInto(root, grandL1Range, "gl1-tail1", 2)
			seedInto(root, grandL2Range, "gl2-tail1", 2)
			seedInto(root, grandR1Range, "gr1-tail1", 2)
			seedInto(root, grandR2Range, "gr2-tail1", 2)
		},
		func() {
			// Concurrent post-publication write in retained left range during prune!
			seedInto(root, grandL1Range, "gl1-prune1", 2)
		},
		true, true, false, nil,
	)

	// Capture post-Split-1 catalog for independent non-retained child split (epoch 2 -> 3).
	rightCatalogAuth := &e2eCatalogAuthority{current: catalogAuth.current}

	// Verify Split 1 ownership & exact oracle equality.
	verifyShardsAgainstOracle(t, prog, oracle, []*e2eShard{root, right}, []distribution.KeyRange{
		{End: distribution.KeyspaceEnd{Point: mid1}},
		{Start: mid1, End: distribution.KeyspaceEnd{Max: true}},
	})

	// ---- SPLIT 2 (RETAINED CHILD): left [0, mid1) -> grandL1 [0, mid2) + grandL2 [mid2, mid1) (epoch 2 -> 3) ----
	grandL2 := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-gl2", 3, "node-c", 3, mid2, nil, nil,
		func() {
			seedInto(root, grandL1Range, "gl1-tail2", 2)
			seedInto(root, grandL2Range, "gl2-tail2", 2)
		},
		func() {
			seedInto(root, grandL1Range, "gl1-prune2", 2)
		},
		true, true, true, nil, // Exercise mid-reclaim crash/reopen on Split 2!
	)

	// ---- SPLIT 3 (NON-RETAINED CHILD): right [mid1, Max) -> grandR1 [mid1, mid3) + grandR2 [mid3, Max) (epoch 2 -> 3) ----
	grandR2 := runFullControllerSplit(
		t, rightCatalogAuth, right, dist, "shard-gr2", 4, "node-d", 4, mid3, nil, nil,
		func() {
			seedInto(right, grandR1Range, "gr1-tail3", 2)
			seedInto(right, grandR2Range, "gr2-tail3", 2)
		},
		func() {
			seedInto(right, grandR1Range, "gr1-prune3", 2)
		},
		true, true, false, nil,
	)

	// Verify ALL FOUR grandchildren against oracle: zero data loss, zero duplicates, exact boundaries!
	verifyShardsAgainstOracle(t, prog, oracle,
		[]*e2eShard{root, grandL2, right, grandR2},
		[]distribution.KeyRange{grandL1Range, grandL2Range, grandR1Range, grandR2Range},
	)
}

func verifyShardsAgainstOracle(
	t testing.TB,
	prog *distribution.DocumentPointProgram,
	oracle map[string][]byte,
	shards []*e2eShard,
	expectedRanges []distribution.KeyRange,
) {
	t.Helper()
	var ws distribution.DocumentPointWorkspace
	seen := make(map[string]int, len(oracle))
	for i, s := range shards {
		st := s.currentState(t)
		if st.Binding.OwnedRange != expectedRanges[i] {
			t.Fatalf("shard %d OwnedRange=%+v, want %+v", i, st.Binding.OwnedRange, expectedRanges[i])
		}
		rows := s.readAllRows(t, 0)
		for k, v := range rows {
			pt, err := prog.Point(v, &ws)
			if err != nil {
				t.Fatalf("shard %d key %q point: %v", i, k, err)
			}
			if !expectedRanges[i].Contains(pt) {
				t.Fatalf("shard %d key %q point %x outside owned range %+v", i, k, pt, expectedRanges[i])
			}
			want, ok := oracle[k]
			if !ok || !bytes.Equal(v, want) {
				t.Fatalf("shard %d key %q value mismatch: got=%q want=%q", i, k, v, want)
			}
			if prev, dup := seen[k]; dup {
				t.Fatalf("duplicate key %q present on both shard %d and shard %d", k, prev, i)
			}
			seen[k] = i
		}
	}
	if len(seen) != len(oracle) {
		var missing []string
		for k := range oracle {
			if _, ok := seen[k]; !ok {
				missing = append(missing, k)
			}
		}
		t.Fatalf("total rows across shards = %d, oracle = %d (missing: %v)", len(seen), len(oracle), missing)
	}
}

func TestControllerGlobalIndexSplitEndToEnd(t *testing.T) {
	dist := distribution.DistributionName("users")
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	mid1 := distribution.KeyspacePoint{0x80}
	mid2 := distribution.KeyspacePoint{0x40}
	mid3 := distribution.KeyspacePoint{0xc0}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid1}}
	rightRange := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Max: true}}
	grandL1Range := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid2}}
	grandL2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Point: mid1}}
	grandR1Range := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Point: mid3}}
	grandR2Range := distribution.KeyRange{Start: mid3, End: distribution.KeyspaceEnd{Max: true}}

	rootManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID: "shard-users-root", AllocationGeneration: 1, Epoch: 1,
		Range: fullRange, Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	initialCatalog, err := gateway.NewSnapshot(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{
				Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
			}},
			Placements: []distribution.TablePlacement{{
				Table: "docs", Distribution: dist, Columns: []string{"/id"},
			}},
			Manifests: []*distribution.Manifest{rootManifest},
		},
		map[distribution.EndpointID]string{
			"node-a": "127.0.0.1:9101", "node-b": "127.0.0.1:9102",
			"node-c": "127.0.0.1:9103", "node-d": "127.0.0.1:9104",
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	catalogAuth := &e2eCatalogAuthority{current: initialCatalog}

	idxProfile := replicatedstate.GlobalIndexProfile{
		IndexID: 101, Incarnation: 1, LocatorCount: 1, Unique: false,
		KeyEncoding:   replicatedstate.GlobalIndexKeyCanonicalTuple,
		KeyArity:      1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    e2eBucketBits,
	}
	relLimits := sqldriver.ReplicatedShardStoreLimits{
		MaxKeyBytes: 256, MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}
	indexRelations := []sqldriver.ReplicatedShardRelationIdentity{
		{Relation: 1, Kind: sqldriver.ReplicatedShardRelationJSON, Table: "docs", Storage: "docs", Limits: relLimits},
		{
			Relation: 2, Kind: sqldriver.ReplicatedShardRelationGlobalIndex, Table: "docs", Storage: "docs_idx_email",
			Limits:  relLimits,
			IndexID: 101, Incarnation: 1, LocatorCount: 1, Unique: false,
			KeyEncoding:   sqldriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      1,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    e2eBucketBits,
		},
	}
	indexProfiles := []rangesplit.RelationProfile{
		{
			Relation: 1, Kind: replicatedstate.RelationJSON, Collection: "docs",
		},
		{
			Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_email",
			GlobalIndex: idxProfile,
		},
	}

	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	idxValidator := e2eGlobalIndexValidator{profile: idxProfile, owned: fullRange}

	root := newE2EShard(t, dist, "shard-users-root", 1, 1, 1, 1, fullRange, 1, &idxProfile)

	baseOracle := make(map[string][]byte)
	indexOracle := make(map[string][]byte)
	indexToBase := make(map[string]string)
	nextDoc := 1
	nextIdx := 1

	seedPair := func(s *e2eShard, baseRange, idxRange distribution.KeyRange, prefix string, count int) {
		var baseMuts, idxMuts []replication.Mutation
		for i := 0; i < count; i++ {
			id, doc, n := e2eDocInRange(t, prog, baseRange, prefix, nextDoc)
			nextDoc = n
			_, idxKey, idxVal, m := e2eGlobalIndexKeyInRange(t, idxProfile, idxRange, prefix, id, nextIdx)
			nextIdx = m
			baseMuts = append(baseMuts, replication.Mutation{Kind: replication.MutationPut, Key: []byte(id), Value: doc})
			idxMuts = append(idxMuts, replication.Mutation{Kind: replication.MutationPutAbsentOrEqual, Key: idxKey, Value: idxVal})
			baseOracle[id] = doc
			indexOracle[string(idxKey)] = idxVal
			indexToBase[string(idxKey)] = id
		}
		s.applyUserBatches(t,
			replication.RelationMutationBatch{Relation: 1, Mutations: baseMuts},
			replication.RelationMutationBatch{Relation: 2, Mutations: idxMuts},
		)
	}

	// Seed base + global-index rows across all ranges (including cross-range base/index pairs!).
	seedPair(root, grandL1Range, grandL1Range, "l1l1", 4)
	seedPair(root, grandL2Range, grandL2Range, "l2l2", 4)
	seedPair(root, rightRange, rightRange, "rr", 4)
	seedPair(root, grandL1Range, rightRange, "l1r", 3)
	seedPair(root, rightRange, grandL2Range, "rl2", 3)

	// ---- GLOBAL-INDEX SPLIT 1: root [0, Max) -> left [0, mid1) + right [mid1, Max) ----
	right := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-users-right", 2, "node-b", 2, mid1,
		indexRelations, indexProfiles,
		func() {
			// Concurrent base + global-index writes during backfill/catchup!
			seedPair(root, grandL1Range, grandL2Range, "tail-l1l2", 2)
			seedPair(root, rightRange, rightRange, "tail-rr", 2)
		},
		func() {
			// Concurrent post-publication base + global-index write in retained range during prune!
			seedPair(root, grandL1Range, grandL1Range, "prune-l1l1", 2)
		},
		true, true, false, nil,
	)

	// Capture post-Split-1 catalog for independent non-retained child split (epoch 2 -> 3).
	rightCatalogAuth := &e2eCatalogAuthority{current: catalogAuth.current}

	// Verify Split 1: base oracle, global-index oracle, AND exact index-to-base consistency!
	verifyGlobalIndexShards(t, prog, idxValidator, baseOracle, indexOracle, indexToBase,
		[]*e2eShard{root, right}, []distribution.KeyRange{leftRange, rightRange},
	)

	// ---- GLOBAL-INDEX SPLIT 2 (RETAINED CHILD): left [0, mid1) -> grandL1 [0, mid2) + grandL2 [mid2, mid1) ----
	grandL2 := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-users-gl2", 3, "node-c", 3, mid2,
		indexRelations, indexProfiles,
		func() {
			seedPair(root, grandL1Range, grandL2Range, "tail2-l1l2", 2)
			seedPair(root, grandL2Range, grandL1Range, "tail2-l2l1", 2)
		},
		func() {
			seedPair(root, grandL1Range, grandL1Range, "prune2-l1l1", 2)
		},
		true, true, true, nil,
	)

	// ---- GLOBAL-INDEX SPLIT 3 (NON-RETAINED CHILD): right [mid1, Max) -> grandR1 [mid1, mid3) + grandR2 [mid3, Max) ----
	grandR2 := runFullControllerSplit(
		t, rightCatalogAuth, right, dist, "shard-users-gr2", 4, "node-d", 4, mid3,
		indexRelations, indexProfiles,
		func() {
			seedPair(right, grandR1Range, grandR2Range, "tail3-r1r2", 2)
			seedPair(right, grandR2Range, grandR1Range, "tail3-r2r1", 2)
		},
		func() {
			seedPair(right, grandR1Range, grandR1Range, "prune3-r1r1", 2)
		},
		true, true, false, nil,
	)

	// Verify ALL FOUR global-index grandchildren against oracle + exact index-to-base consistency!
	verifyGlobalIndexShards(t, prog, idxValidator, baseOracle, indexOracle, indexToBase,
		[]*e2eShard{root, grandL2, right, grandR2},
		[]distribution.KeyRange{grandL1Range, grandL2Range, grandR1Range, grandR2Range},
	)
}

func verifyGlobalIndexShards(
	t testing.TB,
	prog *distribution.DocumentPointProgram,
	idxValidator e2eGlobalIndexValidator,
	baseOracle map[string][]byte,
	indexOracle map[string][]byte,
	indexToBase map[string]string,
	shards []*e2eShard,
	expectedRanges []distribution.KeyRange,
) {
	t.Helper()
	// 1. Verify Relation 1 (base table) ownership and exact oracle equality.
	verifyShardsAgainstOracle(t, prog, baseOracle, shards, expectedRanges)

	// 2. Verify Relation 2 (global index) ownership, exact oracle equality, and index-to-base consistency.
	allBase := make(map[string][]byte, len(baseOracle))
	for _, s := range shards {
		for k, v := range s.readAllRows(t, 0) {
			allBase[k] = v
		}
	}
	seenIdx := make(map[string]int, len(indexOracle))
	for i, s := range shards {
		idxRows := s.readAllRows(t, 1)
		for k, v := range idxRows {
			pt, ok := idxValidator.GlobalIndexPlacementPoint([]byte(k))
			if !ok {
				t.Fatalf("shard %d invalid global index key %x", i, k)
			}
			if !expectedRanges[i].Contains(pt) {
				t.Fatalf("shard %d global index key point %x outside owned range %+v", i, pt, expectedRanges[i])
			}
			want, ok := indexOracle[k]
			if !ok || !bytes.Equal(v, want) {
				t.Fatalf("shard %d global index key %x value mismatch", i, k)
			}
			if prev, dup := seenIdx[k]; dup {
				t.Fatalf("duplicate global index key %x on shards %d and %d", k, prev, i)
			}
			seenIdx[k] = i
			baseID := indexToBase[k]
			if _, exists := allBase[baseID]; !exists {
				t.Fatalf("global index key %x references missing base row %q", k, baseID)
			}
		}
	}
	if len(seenIdx) != len(indexOracle) {
		t.Fatalf("total global index rows = %d, oracle = %d (data loss!)", len(seenIdx), len(indexOracle))
	}
}

func TestControllerUniqueGlobalIndexSplitAndConcurrentRetire(t *testing.T) {
	dist := distribution.DistributionName("accounts")
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	mid1 := distribution.KeyspacePoint{0x80}
	mid2 := distribution.KeyspacePoint{0x40}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid1}}
	rightRange := distribution.KeyRange{Start: mid1, End: distribution.KeyspaceEnd{Max: true}}
	grandL1Range := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid2}}
	grandL2Range := distribution.KeyRange{Start: mid2, End: distribution.KeyspaceEnd{Point: mid1}}

	rootManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID: "shard-acct-root", AllocationGeneration: 1, Epoch: 1,
		Range: fullRange, Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	initialCatalog, err := gateway.NewSnapshot(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{
				Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
			}},
			Placements: []distribution.TablePlacement{{
				Table: "docs", Distribution: dist, Columns: []string{"/id"},
			}},
			Manifests: []*distribution.Manifest{rootManifest},
		},
		map[distribution.EndpointID]string{
			"node-a": "127.0.0.1:9201", "node-b": "127.0.0.1:9202", "node-c": "127.0.0.1:9203",
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	catalogAuth := &e2eCatalogAuthority{current: initialCatalog}

	// Unique global index (Unique: true, LocatorCount: 1).
	idxProfile := replicatedstate.GlobalIndexProfile{
		IndexID: 202, Incarnation: 1, LocatorCount: 1, Unique: true,
		KeyEncoding:   replicatedstate.GlobalIndexKeyCanonicalTuple,
		KeyArity:      1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    e2eBucketBits,
	}
	relLimits := sqldriver.ReplicatedShardStoreLimits{
		MaxKeyBytes: 256, MaxDocumentBytes: 4096, MaxBatchDocuments: 64, MaxBatchBytes: 256 << 10,
	}
	indexRelations := []sqldriver.ReplicatedShardRelationIdentity{
		{Relation: 1, Kind: sqldriver.ReplicatedShardRelationJSON, Table: "docs", Storage: "docs", Limits: relLimits},
		{
			Relation: 2, Kind: sqldriver.ReplicatedShardRelationGlobalIndex, Table: "docs", Storage: "docs_idx_email",
			Limits:  relLimits,
			IndexID: 202, Incarnation: 1, LocatorCount: 1, Unique: true,
			KeyEncoding:   sqldriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      1,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    e2eBucketBits,
		},
	}
	indexProfiles := []rangesplit.RelationProfile{
		{Relation: 1, Kind: replicatedstate.RelationJSON, Collection: "docs"},
		{Relation: 2, Kind: replicatedstate.RelationGlobalIndex, Collection: "docs_idx_email", GlobalIndex: idxProfile},
	}

	prog, err := distribution.CompileDocumentPointProgram([]string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	idxValidator := e2eGlobalIndexValidator{profile: idxProfile, owned: fullRange}
	root := newE2EShard(t, dist, "shard-acct-root", 1, 1, 1, 1, fullRange, 1, &idxProfile)

	baseOracle := make(map[string][]byte)
	indexOracle := make(map[string][]byte)
	indexToBase := make(map[string]string)
	nextDoc, nextIdx := 1, 1
	seedPair := func(s *e2eShard, baseRange, idxRange distribution.KeyRange, prefix string, count int) {
		var baseMuts, idxMuts []replication.Mutation
		for i := 0; i < count; i++ {
			id, doc, n := e2eDocInRange(t, prog, baseRange, prefix, nextDoc)
			nextDoc = n
			_, idxKey, idxVal, m := e2eGlobalIndexKeyInRange(t, idxProfile, idxRange, prefix, id, nextIdx)
			nextIdx = m
			baseMuts = append(baseMuts, replication.Mutation{Kind: replication.MutationPut, Key: []byte(id), Value: doc})
			idxMuts = append(idxMuts, replication.Mutation{Kind: replication.MutationPutAbsentOrEqual, Key: idxKey, Value: idxVal})
			baseOracle[id] = doc
			indexOracle[string(idxKey)] = idxVal
			indexToBase[string(idxKey)] = id
		}
		s.applyUserBatches(t,
			replication.RelationMutationBatch{Relation: 1, Mutations: baseMuts},
			replication.RelationMutationBatch{Relation: 2, Mutations: idxMuts},
		)
	}

	seedPair(root, grandL1Range, grandL1Range, "u-l1", 4)
	seedPair(root, grandL2Range, rightRange, "u-l2r", 4)
	seedPair(root, rightRange, grandL2Range, "u-rl2", 4)

	// Split 1 with unique global index.
	right := runFullControllerSplit(
		t, catalogAuth, root, dist, "shard-acct-right", 2, "node-b", 2, mid1,
		indexRelations, indexProfiles,
		func() { seedPair(root, grandL1Range, rightRange, "u-tail1", 2) },
		func() { seedPair(root, grandL1Range, grandL1Range, "u-prune1", 2) },
		true, true, false, nil,
	)
	verifyGlobalIndexShards(t, prog, idxValidator, baseOracle, indexOracle, indexToBase,
		[]*e2eShard{root, right}, []distribution.KeyRange{leftRange, rightRange},
	)

	// Now test TWO critical retirement edge cases directly on retained child (root)
	// before Split 2:
	// (1) Retained-child writes captured up to the replicated retirement.
	// (2) Crash specifically BETWEEN the retirement and the first
	//     ReclaimRetiredSplitCapture batch, followed by TerminalSplitOperationRetirer retry.
	ctx := t.Context()
	srcState := root.currentState(t)
	srcManifest, ok := catalogAuth.current.Manifest(dist)
	if !ok {
		t.Fatal("missing manifest")
	}
	srcManifestDigest, err := root.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	sourceIdent := autosplit.SourceIdentity{
		Distribution: dist, Shard: distribution.ShardID(srcState.Binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(srcState.Binding.AllocationGeneration),
		OwnershipEpoch:       distribution.OwnershipEpoch(srcState.Binding.OwnershipEpoch),
		RoutingVersion:       srcManifest.Version(),
		Range:                srcState.Binding.OwnedRange,
		BucketBits:           e2eBucketBits,
	}
	splitPlan, err := autosplit.PlanSplit(srcManifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: sourceIdent, WindowSequence: 1, Kind: autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{mid2}, BoundaryCount: 1,
			CandidateBin: 32, CurrentPressurePPM: 950_000,
			PredictedPressurePPM: 700_000, BenefitPPM: 250_000,
		},
		RetainChild: 0, NextRoutingVersion: srcManifest.Version() + 1,
		AllocationHighWater: 2,
		Destinations: []autosplit.Destination{{
			Shard: "shard-acct-gl2", AllocationGeneration: 3,
			Leaders: []distribution.EndpointID{"node-c"}, OwnershipEpoch: sourceIdent.OwnershipEpoch + 1,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(splitPlan, "docs", []string{"/id"}, e2eBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err = partitioner.BindRelations(rangesplit.BundleProfile{
		SchemaGeneration: srcState.Binding.SchemaGeneration,
		SourceManifest:   srcManifestDigest,
		ChildManifests:   [][32]byte{srcManifestDigest, srcManifestDigest},
		Relations:        indexProfiles,
	})
	if err != nil {
		t.Fatal(err)
	}
	rightIdent, _ := splitPlan.ChildIdentity(1)
	walID := raftstore.Identity{
		ClusterID: testID(1), ClusterIncarnation: testID(2),
		Distribution: string(dist), Shard: "shard-acct-gl2",
		AllocationGeneration: 3, ShardIncarnation: testID(13), GroupID: testID(23),
		MemberID: 1, StoreID: testID(33),
	}
	authority := sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: uint64(rightIdent.OwnershipEpoch), SchemaGeneration: 1,
		RoutingVersion: uint64(splitPlan.Manifest().Version()), RouteGeneration: catalogAuth.current.Generation() + 1,
	}
	childSQLBinding, err := raftmember.BindingForNewWAL(walID, 1, authority)
	if err != nil {
		t.Fatal(err)
	}
	replicaRoot := filepath.Join(t.TempDir(), "replica-1")
	childSQL := sqldriver.ReplicatedShardStoreIdentity{
		Binding: childSQLBinding, LogID: testID(53),
		UserTable: "docs", Relations: indexRelations,
		RelationManifestDigest: srcManifestDigest,
	}
	target := ChildTarget{
		Child: 1, Endpoint: "node-c", ReplicaSetVersion: 1,
		RelationManifestDigest: srcManifestDigest,
		WAL:                    walID, TopologyRecoveryEpoch: 1, Authority: authority,
		SQL: childSQL,
		Replicas: []ChildReplicaTarget{{
			Member: 1, Node: testID(23), StoreID: walID.StoreID, NodeIncarnation: 1,
			Endpoint: "node-c-peer", NativeEndpoint: "node-c", ControlEndpoint: "node-c-control",
			SnapshotAddress: "127.0.0.1:9203", WAL: walID, RuntimeRoot: replicaRoot,
			WALPath: filepath.Join(replicaRoot, "child.wal"), SQLPath: filepath.Join(replicaRoot, "child.vdb"),
			SQL: childSQL,
			Apply: sqldriver.ReplicatedApplyIdentity{
				Storage: "apply-1", CaptureStorage: "capture-1",
				ValidationDigest: sha256.Sum256([]byte("e2e-apply-validation")),
				MaxSessions:      128, RetryWindow: 8,
				Placement: sqldriver.ReplicatedPlacementProfile{ShardKeys: []string{"/id"}, Range: rightIdent.Range},
			},
			CertificateDigest: sha256.Sum256([]byte("e2e-cert")),
		}},
	}
	plan, err := NewPlan(catalogAuth.current, splitPlan, partitioner, []ChildTarget{target})
	if err != nil {
		t.Fatal(err)
	}
	srcStore, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), srcManifestDigest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srcStore.Close() })
	srcActions, err := NewLocalSourceActions(srcStore, root.machine, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	// Activate capture through the log and seal source ownership (epoch 2 -> 3)
	// so capture is post-seal live. The previous split settled its topology
	// session; this one opens its own before observing the capture cut.
	root.bindOperation(plan.OperationID())
	if !root.topoOpened {
		root.topoEpoch = root.openSession(t, replication.CommandAuthorityTopology, root.topoTenant, root.topoClient)
		root.topoSeq = 1
		root.topoOpened = true
	}
	if _, err := srcActions.ExecuteActivateCapture(
		ctx, plan, root.currentState(t), root.servingState(t), &e2eCaptureProposer{t: t, shard: root},
	); err != nil {
		t.Fatal(err)
	}
	preSeal := root.currentState(t)
	rawSeal, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From:                      preSeal.Binding,
		ExpectedReplicaSetVersion: preSeal.ReplicaSetVersion,
		SourceMember:              1,
		TargetMember:              2,
		ToOwnershipEpoch:          uint64(rightIdent.OwnershipEpoch),
		ToRoutingVersion:          uint64(splitPlan.Manifest().Version()),
		ToRouteGeneration:         catalogAuth.current.Generation() + 1,
		ToOwnedRange:              grandL1Range,
	})
	if err != nil {
		t.Fatal(err)
	}
	sealProposer := &e2eSealProposer{t: t, shard: root}
	if err := sealProposer.ProposeOwnershipTransition(ctx, root.servingState(t).Fence(), rawSeal); err != nil {
		t.Fatal(err)
	}
	if root.machine.ActiveTransitionCapture() == nil {
		t.Fatal("expected finishable capture to remain attached after seal")
	}

	// Retained-child writes, then the retirement entry.
	var wg sync.WaitGroup
	stopWrites := make(chan struct{})
	writeErr := make(chan error, 1)
	var concMu sync.Mutex
	var concDocs []struct {
		id  string
		doc []byte
	}
	for i := 0; i < 16; i++ {
		id, doc, n := e2eDocInRange(t, prog, grandL1Range, "u-conc", nextDoc)
		nextDoc = n
		concDocs = append(concDocs, struct {
			id  string
			doc []byte
		}{id: id, doc: doc})
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < len(concDocs); i++ {
			select {
			case <-stopWrites:
				return
			default:
			}
			d := concDocs[i]
			root.applyUserBatches(t, replication.RelationMutationBatch{
				Relation: 1,
				Mutations: []replication.Mutation{{
					Kind: replication.MutationPut, Key: []byte(d.id), Value: d.doc,
				}},
			})
			concMu.Lock()
			baseOracle[d.id] = d.doc
			concMu.Unlock()
		}
	}()

	// The retirement is an ordered log entry: the writes above and it share
	// one apply sequence, so the writer settles before the entry is proposed.
	wg.Wait()
	capObj, ok := root.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
	if !ok || capObj == nil {
		t.Fatal("expected active SourceCapture")
	}
	retireCut, err := root.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	record, found, err := retireCut.SplitCaptureActivationRecord()
	_ = retireCut.Close()
	if err != nil || !found {
		t.Fatalf("sealed activation record: found=%v err=%v", found, err)
	}
	retireBody, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: record.Command.Operation, PlanDigest: record.Command.PlanDigest,
		PartitionerDigest: record.Command.PartitionerDigest,
	})
	if err != nil {
		t.Fatal(err)
	}
	// The retirement rides the operation's retained-prune session.
	root.pruneEpoch = root.openSession(t, replication.CommandAuthorityTopology, root.pruneTenant, root.pruneClient)
	root.pruneSeq, root.pruneOpened = 1, true
	if err := (&e2eRetireProposer{t: t, shard: root}).ProposeSourceCaptureRetire(ctx, plan.OperationID(), retireBody); err != nil {
		t.Fatalf("retire after retained writes failed: %v", err)
	}
	if !capObj.CaptureStopped() || root.machine.ActiveTransitionCapture() != nil {
		t.Fatal("retirement did not stop and detach the capture")
	}
	close(stopWrites)
	wg.Wait()
	select {
	case err := <-writeErr:
		t.Fatal(err)
	default:
	}

	// Crash & reopen SPECIFICALLY between the retirement and the first
	// ReclaimRetiredSplitCapture batch!
	if root.capture.Len() < 2 {
		t.Fatalf("expected non-empty finished capture before crash, got len=%d", root.capture.Len())
	}
	beforeFactory := root.factoryCalls
	root.crashAndReopen(t)
	if root.factoryCalls != beforeFactory || root.machine.ActiveTransitionCapture() != nil {
		t.Fatalf("crash-after-finish resurrected capture: factory %d->%d active=%v",
			beforeFactory, root.factoryCalls, root.machine.ActiveTransitionCapture())
	}

	// Retry via TerminalSplitOperationRetirer + DynamicSplitData!
	srcActions, err = NewLocalSourceActions(srcStore, root.machine, root.capture)
	if err != nil {
		t.Fatal(err)
	}
	data, err := NewDynamicSplitData(4)
	if err != nil {
		t.Fatal(err)
	}
	leaseRegistry, err := OpenRuntimeStoreRegistry(t.TempDir(), srcManifestDigest, 4, &runtimeTerminalAuthorityStub{
		operation: plan.OperationID(), proof: sha256.Sum256([]byte("conc-proof")), terminal: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = leaseRegistry.Close() })
	lease, err := leaseRegistry.Acquire(plan.OperationID())
	if err != nil {
		t.Fatal(err)
	}
	if err := data.InstallSource(plan, plan.partitioner.Digest(), lease, srcActions, []rafttransport.NodeID{{1}}); err != nil {
		t.Fatal(err)
	}
	grants, err := NewDynamicShardActionGrants(4)
	if err != nil {
		t.Fatal(err)
	}
	retirer, err := NewTerminalSplitOperationRetirer(&splitOperationTerminalAuthorityStub{
		operation: plan.OperationID(), digest: plan.partitioner.Digest(),
		proof: sha256.Sum256([]byte("conc-proof")), terminal: true,
	}, nil, grants, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := retirer.BindSplitData(data); err != nil {
		t.Fatal(err)
	}
	if err := retirer.RetireTerminalOperation(ctx, plan.OperationID(), plan.partitioner.Digest()); err != nil {
		t.Fatalf("RetireTerminalOperation after crash-post-finish failed: %v", err)
	}
	if root.capture.Len() != 0 {
		t.Fatalf("capture not empty after RetireTerminalOperation retry: len=%d", root.capture.Len())
	}
}
