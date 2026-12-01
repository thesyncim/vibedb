package gateway

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestBuildDurableRequestLogicalProgramReservesItsOwnLargestWave(t *testing.T) {
	for _, count := range []int{1, 2, 65, 512} {
		t.Run(fmt.Sprintf("participants_%d", count), func(t *testing.T) {
			build := durableRequestProgramBuildFixture(t)
			build.Targets = durableFaultTargetsN(t, count)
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
			resident, future, err := requestledger.Reservation(head)
			// Keep the ordinary transaction within the real RF3 fixture's 64 MiB
			// capacity, including its separately protected 8 MiB cleanup reserve.
			if err != nil || resident+future > 56<<20 {
				t.Fatalf("admission reservation resident=%d future=%d: %v", resident, future, err)
			}
			// The live-wave reservation is the program's own largest command,
			// re-derived independently of the builder, never the 16 MiB ceiling.
			liveBytes, liveChunks, err := durableRequestProgramActivePayload(
				program.Tenant, program.Identity.CoordinatorOrdinal, program.Targets,
			)
			if err != nil || head.MaxActivePayloadBytes != liveBytes || head.MaxActivePayloadChunks != liveChunks ||
				liveBytes >= uint64(durableRequestWaveTargetBytes)+replication.MaxCommandBytes ||
				head.MaxPendingWaveBytes != requestledger.SingleStepPendingWaveRecordBytes {
				t.Fatalf("head live=%d/%d program=%d/%d: %v", head.MaxActivePayloadBytes,
					head.MaxActivePayloadChunks, liveBytes, liveChunks, err)
			}
			t.Logf("participants=%d plan=%d reserved=%d live_payload=%d chunks=%d",
				count, head.TotalPlanBytes, resident+future, liveBytes, liveChunks)
			if count != 1 {
				return
			}
			if head.Phase != requestledger.PhaseSealed {
				t.Fatal("single-participant fixture must use the inline sealed plan")
			}
			// The contract admits the program's largest command plus its group-ID
			// target exactly, and not one byte more.
			payload, err := requestledger.NewPayloadBuild(head, requestledger.Digest{1}, liveBytes, liveChunks, 1)
			if err != nil || payload.TotalBytes != liveBytes {
				t.Fatalf("largest wave was under-reserved: %+v %v", payload, err)
			}
			over := liveBytes + 1
			if _, err = requestledger.NewPayloadBuild(head, requestledger.Digest{1}, over,
				(over+requestledger.MaxPlanPageBytes-1)/requestledger.MaxPlanPageBytes, 1); err == nil {
				t.Fatal("accepted payload above the authenticated program bound")
			}
		})
	}
}

func durableRequestProgramBuildFixture(t *testing.T) DurableRequestLogicalProgramBuild {
	t.Helper()
	targets := durableFaultTargets(t)
	request := durableFaultRequest(t, targets)
	topology := durableFaultTopology(t, targets)
	point, err := requestledger.Home(request.Key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	home, _, ok := topology.Lookup(point)
	if !ok {
		t.Fatal("request ledger home is missing")
	}
	return DurableRequestLogicalProgramBuild{
		Home: home, Key: request.Key, Tenant: slices.Clone(request.Program.Tenant),
		CatalogGeneration: request.Program.Identity.CatalogGeneration,
		RecoveryDeadline:  3, PlanningLeaseSpan: 100,
		PlanningLeaseGeneration: 1, PinEpoch: 1, Targets: targets,
	}
}

func TestBuildDurableRequestLogicalProgramDerivesCompleteAggregateContract(t *testing.T) {
	build := durableRequestProgramBuildFixture(t)
	program, err := BuildDurableRequestLogicalProgram(build)
	if err != nil || !validDurableRequestLogicalProgram(program) {
		t.Fatalf("program valid=%v err=%v", validDurableRequestLogicalProgram(program), err)
	}
	contract := program.Contract
	if contract.ApplyContractDigest == (replication.Digest{}) ||
		contract.RouteSchemaCertificateDigest == (replication.Digest{}) ||
		contract.InitialStateDigest == (replication.Digest{}) ||
		contract.CommitTerminalStateDigest != replication.Digest(requestledger.NextStateDigest(
			durableRequestCommitTransitionTag,
			appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedCommitted}),
		)) ||
		contract.AbortTerminalStateDigest != replication.Digest(requestledger.NextStateDigest(
			durableRequestAbortTransitionTag,
			appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted}),
		)) {
		t.Fatalf("incomplete derived contract: %+v", contract)
	}
	binding := executionpin.Binding{
		RequestKey:                mustExecutionPinRequestKey(t, build.Key.RequestKey),
		RequestDigest:             executionpin.Digest(program.RequestDigest),
		CatalogGeneration:         program.Identity.CatalogGeneration,
		SchemaManifestDigest:      executionpin.Digest(contract.SchemaManifestDigest),
		TransactionManifestDigest: executionpin.Digest(contract.TransactionManifestDigest),
		TargetAuthorityRoot:       executionpin.Digest(contract.LineageForwardingDigest),
		TargetCount:               contract.TargetCount,
		ExecutionContractDigest:   executionpin.Digest(contract.ProtocolProgramDigest),
		LedgerHomeGroup:           executionpin.ID(build.Home.borrowedRoute().Group.GroupID),
	}
	digest, err := executionpin.BindingDigest(binding)
	if err != nil || replication.Digest(digest) != contract.PinDigest {
		t.Fatalf("pin digest=%x want=%x err=%v", contract.PinDigest, digest, err)
	}
}

func TestBuildDurableRequestLogicalProgramIsOrderIndependentAndOwnsMutationBytes(t *testing.T) {
	build := durableRequestProgramBuildFixture(t)
	first, err := BuildDurableRequestLogicalProgram(build)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(build.Targets)
	second, err := BuildDurableRequestLogicalProgram(build)
	if err != nil {
		t.Fatal(err)
	}
	if first.Contract != second.Contract || first.Identity != second.Identity ||
		len(first.Targets) != len(second.Targets) {
		t.Fatal("caller participant order changed the sealed aggregate")
	}
	for index := range first.Targets {
		if compareDurableRequestLogicalTarget(first.Targets[index], second.Targets[index]) != 0 ||
			first.Targets[index].MutationDigest != second.Targets[index].MutationDigest {
			t.Fatalf("participant %d changed under input reorder", index)
		}
	}
	before := first.Targets[0].Batches[0].Mutations[0].Key[0]
	build.Targets[0].Batches[0].Mutations[0].Key[0]++
	if first.Targets[0].Batches[0].Mutations[0].Key[0] != before {
		t.Fatal("sealed recipe borrowed caller mutation storage")
	}
}

func TestBuildDurableRequestLogicalProgramBindsLedgerHomeGroup(t *testing.T) {
	build := durableRequestProgramBuildFixture(t)
	first, err := BuildDurableRequestLogicalProgram(build)
	if err != nil {
		t.Fatal(err)
	}
	build.Home.route.Group.GroupID[0]++
	second, err := BuildDurableRequestLogicalProgram(build)
	if err != nil {
		t.Fatal(err)
	}
	if first.Contract.PinDigest == second.Contract.PinDigest ||
		first.Contract.TransactionManifestDigest != second.Contract.TransactionManifestDigest {
		t.Fatal("ledger-home group was not isolated to aggregate execution-pin authority")
	}
}
