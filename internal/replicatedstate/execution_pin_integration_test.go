package replicatedstate

import (
	"crypto/sha256"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func executionPinTestBinding() executionpin.Binding {
	digest := func(seed byte) executionpin.Digest {
		var value executionpin.Digest
		value[0], value[len(value)-1] = seed, seed^0xff
		return value
	}
	id := func(seed byte) executionpin.ID {
		var value executionpin.ID
		value[0], value[len(value)-1] = seed, seed^0xff
		return value
	}
	return executionpin.Binding{
		RequestKey: testExecutionPinRequestKey(1), RequestDigest: digest(2),
		CatalogGeneration:    3,
		SchemaManifestDigest: digest(5), TransactionManifestDigest: digest(6),
		TargetAuthorityRoot: digest(7), TargetCount: 8,
		ExecutionContractDigest: digest(9), LedgerHomeGroup: id(10),
	}
}

// sealExecutionPinRequest applies, at index, the ledger Create of a Sealed
// inline request head for the request binding names, on a machine whose
// request ledger is enabled. It returns binding homed on the machine's group:
// the pin a session may then acquire.
func sealExecutionPinRequest(t testing.TB, machine *Machine, fixture Binding, index uint64, binding executionpin.Binding) executionpin.Binding {
	t.Helper()
	return sealExecutionPinRequestAt(t, machine, fixture, normalMeta(index), binding)
}

// sealExecutionPinRequestAt is sealExecutionPinRequest at an explicit entry.
func sealExecutionPinRequestAt(t testing.TB, machine *Machine, fixture Binding, meta raftmodel.ApplyMeta, binding executionpin.Binding) executionpin.Binding {
	t.Helper()
	binding.LedgerHomeGroup = executionpin.ID(fixture.GroupID)
	key, _, err := replication.ExecutionPinRequestKey(binding)
	if err != nil {
		t.Fatal(err)
	}
	applyLedgerCreate(t, machine, fixture, meta,
		inlineSealedPinHead(t, key, requestledger.Digest(binding.RequestDigest), binding, binding.RequestKey[0]))
	return binding
}

// applyLedgerCreate applies the ledger Create of head at meta and requires it
// to apply.
func applyLedgerCreate(t testing.TB, machine *Machine, fixture Binding, meta raftmodel.ApplyMeta, head requestledger.HeadRecord) {
	t.Helper()
	headRaw, err := requestledger.AppendHead(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	home, err := requestledger.Home(head.Key)
	if err != nil {
		t.Fatal(err)
	}
	inner, err := requestledger.AppendCommand(nil, requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: 1,
		SubjectDigest: head.TerminalContractDigest, Payload: headRaw,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		ExpectedRangeIdentity: machine.options.RequestLedgerRange.Identity, Home: home,
	})
	if err != nil {
		t.Fatal(err)
	}
	outer := commandValue(fixture, meta.Index)
	outer.ClientID = id128(0x5e)
	outer.Kind, outer.AuthorityClass, outer.Batches, outer.RequestLedger =
		replication.CommandRequestLedger, replication.CommandAuthorityRequestLedger, nil, inner
	outer.Fingerprint = sha256.Sum256(inner)
	raw := encodeCommand(t, outer)
	if _, err := machine.ApplyNormal(meta, raw); err != nil {
		t.Fatal(err)
	}
	if result := requestLedgerCompletionForCommand(t, machine, raw); result.ResultCode != ResultApplied {
		t.Fatalf("seal request head: %+v", result)
	}
}

func executionPinCommand(
	binding Binding,
	client replication.ID128,
	epoch, sequence uint64,
	nested executionpin.Command,
) []byte {
	raw, err := executionpin.AppendCommand(nil, nested)
	if err != nil {
		panic(err)
	}
	fingerprint := sha256.Sum256(append([]byte("execution-pin-test"), raw...))
	encoded, err := replication.AppendCommand(nil, replication.Command{
		Kind: replication.CommandExecutionPin, AuthorityClass: replication.CommandAuthorityExecutionSession,
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		Distribution:          binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
		SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
		RouteGeneration: binding.RouteGeneration,
		Tenant:          []byte("pin-controller"), ClientID: client,
		ClientEpoch: epoch, ClientSequence: sequence,
		Fingerprint: fingerprint, ExecutionPin: raw,
	})
	if err != nil {
		panic(err)
	}
	return encoded
}

func executionPinSessionPrototype(binding Binding, client replication.ID128) replication.Command {
	return replication.Command{
		AuthorityClass: replication.CommandAuthorityExecutionSession,
		ClusterID:      binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		Distribution:          binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
		SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
		RouteGeneration: binding.RouteGeneration,
		Tenant:          []byte("pin-controller"), ClientID: client,
	}
}

func openExecutionPinProof(t testing.TB, machine *Machine, command []byte) (
	replication.CompletionView,
	executionpin.Completion,
) {
	t.Helper()
	lookup, err := machine.LookupCompletion(command)
	if err != nil {
		t.Fatal(err)
	}
	outer, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || outer.ResultFormat != ResultFormatExecutionPin ||
		len(outer.InlineResult) != executionpin.CompletionBytes {
		t.Fatalf("outer execution-pin completion = %+v, %v", outer, err)
	}
	proof, err := executionpin.OpenCompletion(outer.InlineResult)
	if err != nil {
		t.Fatal(err)
	}
	return outer, proof
}

// A session acquires the pin of a Sealed request and indexes it as active; a
// session cannot release it (only the request's terminal ledger entry does),
// and a session's Release or Expire is refused and writes nothing. The
// record, its active row and the acquisition's proof survive reopen.
func TestExecutionPinAcquireIsSessionReleaseIsLedgerAndReopen(t *testing.T) {
	fixture := newRequestLedgerMachineFixture(t, 64<<20)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	client := id128(0xd0)
	applySessionOpen(t, fixture.machine, 2, executionPinSessionPrototype(fixture.binding, client))
	binding := sealExecutionPinRequest(t, fixture.machine, fixture.binding, 3, executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	controller := executionpin.ID(id128(0xe0))
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
		NextController: controller, NextControllerEpoch: 1, NextLeaseExpiry: 97,
	}
	acquireBytes := executionPinCommand(fixture.binding, client, 2, 2, acquire)
	if err := fixture.machine.AdmitCommand(acquireBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(4), acquireBytes); err != nil {
		t.Fatal(err)
	}
	outer, acquireProof := openExecutionPinProof(t, fixture.machine, acquireBytes)
	if outer.ResultCode != ResultApplied || acquireProof.Status != executionpin.StatusActive ||
		acquireProof.Acquire.PinID != pin || acquireProof.Lease.Revision != 1 {
		t.Fatalf("acquire proof = outer=%+v proof=%+v", outer, acquireProof)
	}
	activeKey := executionPinActiveStorageKey(executionpin.Record{
		PinID: pin, Binding: binding,
	})
	if _, found, readErr := fixture.system.Collection.AppendRaw(nil, activeKey[:]); readErr != nil || !found {
		t.Fatalf("active scope index = found %v err %v", found, readErr)
	}
	active, err := fixture.machine.ScanActiveExecutionPins(
		binding.LedgerHomeGroup, executionpin.PinID{}, 1, 1,
	)
	if err != nil || len(active.Records) != 1 || active.Records[0].PinID != pin || active.Next != (executionpin.PinID{}) {
		t.Fatalf("active recovery scan = %+v, %v", active, err)
	}
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquireProof.Acquire)
	if err != nil {
		t.Fatal(err)
	}
	release := executionpin.Command{
		Operation: executionpin.OperationRelease, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
		ExpectedController: controller, ExpectedControllerEpoch: 1,
		ExpectedLeaseExpiry: 97, ExpectedLeaseRevision: 1,
		PrepareTerminalDigest:    executionpin.Digest(sha256.Sum256([]byte("prepared-terminal"))),
		AcquireCertificateDigest: acquireDigest,
	}
	expire := release
	expire.Operation, expire.PrepareTerminalDigest, expire.AcquireCertificateDigest =
		executionpin.OperationExpire, executionpin.Digest{}, executionpin.Digest{}
	before := fixture.machine.state
	for sequence, refused := range []executionpin.Command{release, expire} {
		command := executionPinCommand(fixture.binding, client, 2, uint64(sequence)+3, refused)
		if _, err := fixture.machine.ApplyNormal(normalMeta(uint64(sequence)+5), command); err != nil {
			t.Fatal(err)
		}
		refusedOuter, proof := openExecutionPinProof(t, fixture.machine, command)
		if refusedOuter.ResultCode != ResultIndexConflict || proof.Found {
			t.Fatalf("session operation %d = outer=%+v proof=%+v", refused.Operation, refusedOuter, proof)
		}
	}
	if state := fixture.machine.state; state.ExecutionPinRecordCount != before.ExecutionPinRecordCount ||
		state.ActiveExecutionPinCount != 1 || state.ExecutionPinResidentBytes != before.ExecutionPinResidentBytes {
		t.Fatalf("refused session operations changed the pin counters: %+v", state)
	}
	reopened, err := Open(
		fixture.binding, fixture.bootstrap, fixture.system,
		UserCollection{Name: "docs", Target: fixture.user}, fixture.log, fixture.machine.options,
	)
	if err != nil {
		t.Fatal(err)
	}
	reopenOuter, reopenProof := openExecutionPinProof(t, reopened, acquireBytes)
	if reopenOuter.AppliedSequence != outer.AppliedSequence || reopenProof != acquireProof ||
		reopened.state.ExecutionPinRecordCount != 1 || reopened.state.ActiveExecutionPinCount != 1 {
		t.Fatalf("reopen = state=%+v outer=%+v proof=%+v", reopened.state, reopenOuter, reopenProof)
	}
}
