package gateway

import (
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// The development cluster's request-ledger budget (cmd/vibedb/cluster_dev.go).
const (
	devBudgetLedgerCapacityBytes = 64 << 20
	devBudgetCleanupReserveBytes = 8 << 20
)

func budgetBinding() replicatedstate.Binding {
	return replicatedstate.Binding{
		ClusterID: replication.ID128{1}, ClusterIncarnation: replication.ID128{2}, TopologyRecoveryEpoch: 3,
		Distribution: "request-ledger", Shard: "all", AllocationGeneration: 4,
		ShardIncarnation: replication.ID128{5}, GroupID: replication.ID128{6},
		ActivePolicyGeneration: 7, ProtectionEpoch: 8, OwnershipEpoch: 9,
		SchemaGeneration: 10, RoutingVersion: 11, RouteGeneration: 12,
		OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
}

func newBudgetLedgerMachine(t *testing.T, capacity, cleanupReserve uint64) *replicatedstate.Machine {
	t.Helper()
	dir := t.TempDir()
	open := func(name string, options durable.Options, opaque bool) replicatedstate.CollectionTarget {
		file, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		options.OpaqueValues = opaque
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		target := replicatedstate.CollectionTarget{Collection: collection,
			Validation:       replicatedstate.ValidationDeterministicMutation,
			ValidationDigest: sha256.Sum256([]byte("ledger-budget-test")), Validator: routeSessionValidator{},
			Limits: replicatedstate.CollectionLimits{MaxKeyBytes: collection.MaxKeyBytes(), MaxDocumentBytes: collection.MaxDocumentBytes(),
				MaxDistinctMutations: collection.MaxBatchDocuments(), MaxBatchBytes: collection.MaxBatchBytes()}}
		if opaque {
			target.Validation, target.ValidationDigest, target.Validator = replicatedstate.ValidationOpaqueBinary, [32]byte{}, nil
		}
		return target
	}
	system := open("system", durable.Options{
		MaxDocumentBytes: requestledger.MaxCommandBytes, MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8,
		MaxBatchBytes: 128 << 20, ResidentBytes: 192 << 20,
	}, true)
	user := open("docs", durable.Options{}, false)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	binding := budgetBinding()
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{Data: []byte("ledger-budget"), Metadata: &pb.SnapshotMetadata{
		Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1}}}}
	group, err := durable.NewCheckpointGroup(log, []durable.NamedCollection{
		{Name: replicatedstate.SystemCollectionName, Collection: system.Collection},
		{Name: "docs", Collection: user.Collection},
	}, durable.CheckpointGroupOptions{CheckpointEvery: 1 << 20, BufferedJournalWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	machine, err := replicatedstate.Open(binding, bootstrap, system, replicatedstate.UserCollection{Name: "docs", Target: user}, log,
		replicatedstate.Options{
			TxnLimits:   durable.TxnLimits{MaxCollections: 2, MaxDocuments: system.Limits.MaxDistinctMutations, MaxBytes: 128 << 20},
			MaxSessions: 128, RetryWindow: 8, CheckpointGroup: group,
			RequestLedgerCapacityBytes:       capacity,
			RequestLedgerCleanupReserveBytes: cleanupReserve,
			RequestLedgerRange:               replicatedstate.RequestLedgerRange{Identity: requestledger.Digest{0x91}},
		})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	return machine
}

// budgetCreate builds the production program for the fixture's two-target
// write under a distinct request ID and returns its ledger Create command.
func budgetCreate(t *testing.T, binding replicatedstate.Binding, request uint64) ([]byte, requestledger.HeadRecord) {
	t.Helper()
	build := durableRequestProgramBuildFixture(t)
	build.Targets = durableFaultTargetsN(t, 2)
	binary.LittleEndian.PutUint64(build.Key.RequestKey.Request[8:], request)
	// The fixture key is issuer-sequenced, as production keys are: each
	// request takes the next sequence of the one issuer lane.
	build.Key.RequestKey.IssuerSequence = request + 1
	point, err := requestledger.Home(build.Key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	build.Home.Point = point
	program, err := BuildDurableRequestLogicalProgram(build)
	if err != nil {
		t.Fatal(err)
	}
	measurement, err := measureDurableRequestPlan(build.Key, program)
	if err != nil {
		t.Fatal(err)
	}
	head, err := durableRequestHeadForMeasurement(build.Key, measurement)
	if err != nil {
		t.Fatal(err)
	}
	headRaw, err := requestledger.AppendHead(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	inner, err := requestledger.AppendCommand(nil, requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: head.Revision,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		SubjectDigest: head.TerminalContractDigest, ExpectedRangeIdentity: requestledger.Digest{0x91},
		Home: point, Payload: headRaw,
	})
	if err != nil {
		t.Fatal(err)
	}
	outer, err := replication.AppendCommand(nil, replication.Command{
		Kind: replication.CommandRequestLedger, AuthorityClass: replication.CommandAuthorityRequestLedger,
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		Distribution:          binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
		SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
		RouteGeneration: binding.RouteGeneration, Tenant: []byte("tenant"),
		ClientID: replication.ID128{77}, ClientEpoch: 2, ClientSequence: request + 1,
		Fingerprint: sha256.Sum256(inner), RequestLedger: inner,
	})
	if err != nil {
		t.Fatal(err)
	}
	return outer, head
}

// budgetAdmission is one Create's exact admission charge, computed the way
// replicatedstate planRequestLedgerCreate charges it: the materialized head row,
// its open-request index row, and the head's future reservation. A sealed inline head has no
// planning-expiry row, and sizes do not depend on the applied index.
func budgetAdmission(t *testing.T, head requestledger.HeadRecord) uint64 {
	t.Helper()
	materialized, err := requestledger.MaterializeCreate(head, 2)
	if err != nil {
		t.Fatal(err)
	}
	headRaw, err := requestledger.AppendHead(nil, materialized)
	if err != nil || materialized.Phase != requestledger.PhaseSealed {
		t.Fatalf("phase=%v err=%v", materialized.Phase, err)
	}
	home, err := requestledger.Home(materialized.Key)
	if err != nil {
		t.Fatal(err)
	}
	// The head row and the non-Terminal head's open-request index row.
	resident := uint64(len(requestledger.AppendHeadKey(nil, home, materialized.KeyDigest))+len(headRaw)) +
		requestledger.OpenRequestResidentBytes
	_, future, err := requestledger.Reservation(materialized)
	if err != nil {
		t.Fatal(err)
	}
	return resident + future
}

// TestDurableRequestLedgerBudgetAdmitsExactlyItsArithmetic applies production
// Creates for a small two-target write to a real ledger state machine whose
// ordinary budget holds a few dozen of them. The admitted count, the total
// consumption, and the refusal of the next Create (result 14, nothing written)
// all follow from one request's exact admission. The development budget's
// figure is the same arithmetic over its constants.
func TestDurableRequestLedgerBudgetAdmitsExactlyItsArithmetic(t *testing.T) {
	binding := budgetBinding()
	_, sample := budgetCreate(t, binding, 0)
	perRequest := budgetAdmission(t, sample)
	// The first Create on the issuer lane also writes its high-water row once.
	shared := uint64(requestledger.IssuerHighwaterResidentBytes)

	// Development budget (cmd/vibedb/cluster_dev.go): pure arithmetic, for this
	// request and for the same request under the former 16 + MaxCommandBytes
	// live-payload reservation.
	devOrdinary := uint64(devBudgetLedgerCapacityBytes - devBudgetCleanupReserveBytes)
	devWant := (devOrdinary - shared) / perRequest
	former := sample
	former.MaxActivePayloadBytes = uint64(durableRequestWaveTargetBytes) + replication.MaxCommandBytes
	former.MaxActivePayloadChunks = (former.MaxActivePayloadBytes + requestledger.MaxPlanPageBytes - 1) /
		requestledger.MaxPlanPageBytes
	formerPerRequest := budgetAdmission(t, former)
	formerWant := (devOrdinary - shared) / formerPerRequest
	// docs/operations/capacity-planning.md and docs/design/exactly-once-writes.md
	// quote these figures; a change to the ledger encoding or the dev budget
	// must update them.
	if perRequest != 11317 || sample.TotalPlanBytes != 1670 || sample.MaxActivePayloadBytes != 880 ||
		shared != 545 || devOrdinary != 58720256 || devWant != 5188 ||
		formerPerRequest != 16798869 || formerWant != 3 {
		t.Fatalf("documented figures changed: per_request=%d plan=%d live_payload=%d shared=%d dev_ordinary=%d dev_admitted=%d former_per_request=%d former_dev_admitted=%d",
			perRequest, sample.TotalPlanBytes, sample.MaxActivePayloadBytes, shared, devOrdinary, devWant,
			formerPerRequest, formerWant)
	}
	t.Logf("per_request=%d live_payload=%d dev_admitted=%d former_per_request=%d former_dev_admitted=%d",
		perRequest, sample.MaxActivePayloadBytes, devWant, formerPerRequest, formerWant)

	// A real machine whose ordinary budget holds exactly `want` requests with
	// half a request to spare.
	const want = 40
	const cleanupReserve = 1 << 20
	capacity := uint64(cleanupReserve) + shared + want*perRequest + perRequest/2
	if got := (capacity - cleanupReserve - shared) / perRequest; got != want {
		t.Fatalf("configured budget admits %d, want %d", got, want)
	}
	machine := newBudgetLedgerMachine(t, capacity, cleanupReserve)
	index := uint64(1)
	apply := func(request uint64) (uint32, requestledger.HeadRecord) {
		t.Helper()
		command, head := budgetCreate(t, binding, request)
		index++
		_, completionRaw, applyErr := machine.ApplyNormalWithCompletion(
			raftmodel.ApplyMeta{Index: index, Term: 2, Type: pb.EntryNormal}, command)
		if applyErr != nil {
			t.Fatal(applyErr)
		}
		completion, openErr := replication.OpenCompletion(completionRaw)
		if openErr != nil {
			t.Fatal(openErr)
		}
		return completion.ResultCode, head
	}
	for request := uint64(0); request < want; request++ {
		code, head := apply(request)
		if code != replicatedstate.ResultApplied {
			t.Fatalf("request %d of %d refused with code %d", request, want, code)
		}
		if budgetAdmission(t, head) != perRequest {
			t.Fatalf("request %d admission differs from the sample", request)
		}
	}
	before, err := machine.RequestLedgerUsage()
	if err != nil {
		t.Fatal(err)
	}
	if before.ResidentBytes+before.ReservedBytes != want*perRequest+shared {
		t.Fatalf("consumption=%d want %d x %d + %d", before.ResidentBytes+before.ReservedBytes, want, perRequest, shared)
	}
	code, _ := apply(want)
	if code != replicatedstate.ResultRequestLedgerCapacity {
		t.Fatalf("request beyond the budget returned code %d", code)
	}
	after, err := machine.RequestLedgerUsage()
	if err != nil {
		t.Fatal(err)
	}
	if after.Rows != before.Rows || after.ResidentBytes != before.ResidentBytes || after.ReservedBytes != before.ReservedBytes {
		t.Fatalf("refused create changed usage: before=%+v after=%+v", before, after)
	}
}
