package gateway

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// payloadBoundWaves records every dynamic payload the real typed runner
// stages and delegates settlement to the scripted fake.
type payloadBoundWaves struct {
	*distributedRunnerWaves
	largest int
	staged  uint64
	over    int
	bound   uint64
	// byOperation is the largest staged payload per control operation.
	byOperation map[distributedtxn.ReplicatedOperation]int
}

func (waves *payloadBoundWaves) RunStagedWave(ctx context.Context, wave DurableRequestWave) (DurableRequestWaveResult, error) {
	size := len(wave.Target) + len(wave.Command)
	waves.largest = max(waves.largest, size)
	waves.staged++
	if command, err := replication.OpenCommand(wave.Command); err == nil {
		if control, controlErr := distributedtxn.OpenReplicatedCommand(command.TransactionBytes()); controlErr == nil {
			if waves.byOperation == nil {
				waves.byOperation = make(map[distributedtxn.ReplicatedOperation]int)
			}
			operation := control.Command().Operation
			waves.byOperation[operation] = max(waves.byOperation[operation], size)
		}
	}
	if uint64(size) > waves.bound {
		waves.over++
	}
	return waves.distributedRunnerWaves.RunStagedWave(ctx, wave)
}

type payloadBoundTargetShape struct {
	distribution, shard string
	scopes              int
	relations           int
	mutations           int
	valueBytes          int
}

func payloadBoundTarget(index int, shape payloadBoundTargetShape) DurableRequestLogicalTarget {
	target := DurableRequestLogicalTarget{
		Distribution: distribution.DistributionName(shape.distribution), Shard: distribution.ShardID(shape.shard),
		RangeIdentity: replication.Digest{0x51, byte(index), byte(index >> 8)},
		Group: raftmember.GroupKey{
			ClusterID: [16]byte{0x61}, ClusterIncarnation: [16]byte{0x62},
			TopologyRecoveryEpoch: 3, ShardIncarnation: [16]byte{0x63, byte(index), byte(index >> 8)},
			GroupID: [16]byte{0x64, byte(index), byte(index >> 8)},
		},
		SchemaGeneration:       7,
		RelationManifestDigest: replication.Digest{0x71, byte(index)},
		LineageDigest:          replication.Digest{0x72, byte(index)},
		ForwardingRuleDigest:   replication.Digest{0x73, byte(index)},
	}
	if shape.scopes != 0 {
		target.BucketBits = 16
		for scope := range shape.scopes {
			target.IntentScopes = append(target.IntentScopes,
				distributedtxn.IntentScope{Start: uint32(2 * scope), End: uint32(2*scope + 1)})
		}
	}
	value := bytes.Repeat([]byte{0x5a}, shape.valueBytes)
	for relation := range shape.relations {
		batch := replication.RelationMutationBatch{Relation: replication.RelationID(relation + 1)}
		for mutation := range shape.mutations {
			batch.Mutations = append(batch.Mutations, replication.Mutation{
				Kind: replication.MutationPut, Key: []byte{0x81, byte(relation), byte(mutation), byte(mutation >> 8)},
				Value: value,
			})
		}
		target.Batches = append(target.Batches, batch)
	}
	return target
}

// payloadBoundExecution seals targets into a streamed, replayed program:
// the contract the runner sees is the one openDurableRequestRecipeStream
// re-derived from plan pages, as after a gateway restart.
func payloadBoundExecution(
	t testing.TB, targets []DurableRequestLogicalTarget, coordinator uint32,
) (DurableRequestTypedExecutionContext, DurableRequestLogicalProgram) {
	t.Helper()
	key, program := durableLogicalStreamFixture(t, 1, 1)
	slices.SortFunc(targets, compareDurableRequestLogicalTarget)
	program.Targets = targets
	program.Identity.CoordinatorOrdinal = coordinator
	program.Contract.MaxActivePayloadBytes, program.Contract.MaxActivePayloadChunks = 0, 0
	var err error
	if program, err = SealDurableRequestLogicalProgram(program); err != nil {
		t.Fatal(err)
	}
	measurement, pages := durableLogicalStreamBuild(t, key, program)
	source := durableRequestPlanPageSource(pages)
	if len(measurement.Inline) != 0 {
		source = nil
	}
	reader, err := openDurableRequestRecipeStream(key, measurement.descriptor(), source)
	if err != nil {
		t.Fatal(err)
	}
	home, err := requestledger.Home(key.RequestKey)
	if err != nil {
		t.Fatal(err)
	}
	execution, err := NewDurableRequestTypedExecutionContext(
		DurableRequestLedgerHome{Identity: replication.Digest{1}, Point: home}, key,
		DurableRequestRecipe{
			CatalogGeneration: reader.CatalogGeneration, Identity: reader.Identity,
			Contract: reader.Contract, Tenant: bytes.Clone(reader.Tenant),
			KeyDigest: reader.KeyDigest, RequestID: reader.RequestID,
			RequestDigest: reader.RequestDigest, TargetCount: reader.TargetCount,
			TargetStream: reader,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if execution.Recipe.Contract.MaxActivePayloadBytes != program.Contract.MaxActivePayloadBytes {
		t.Fatalf("replayed reservation=%d sealed=%d", execution.Recipe.Contract.MaxActivePayloadBytes,
			program.Contract.MaxActivePayloadBytes)
	}
	return execution, program
}

func payloadBoundManifestCommands(t testing.TB, targets []DurableRequestLogicalTarget) uint64 {
	t.Helper()
	var layout distributedtxn.ManifestLayout
	for index := range targets {
		if _, err := layout.Append([]byte(targets[index].Distribution), []byte(targets[index].Shard)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := layout.Seal(); err != nil {
		t.Fatal(err)
	}
	segments := uint64(layout.SegmentCount())
	commands := uint64(1)
	if segments > distributedtxn.MaxManifestSegmentsPerCommand {
		commands += (segments - distributedtxn.MaxManifestSegmentsPerCommand + distributedtxn.MaxManifestSegmentsPerCommand - 1) /
			distributedtxn.MaxManifestSegmentsPerCommand
	}
	return commands
}

// TestDurableRequestPayloadBoundIsExactForEveryRunnerBranch drives the real
// typed runner over generated programs and compares every staged
// target||command against the sealed MaxActivePayloadBytes. The bound must
// cover every wave (slack >= 0) and equal the largest one (slack 0): it is an
// exact size, not an estimate.
func TestDurableRequestPayloadBoundIsExactForEveryRunnerBranch(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 5))
	name := func(prefix string, length int) string {
		out := []byte(prefix)
		for len(out) < length {
			out = append(out, 'a'+byte(random.IntN(26)))
		}
		return string(out[:length])
	}
	small := payloadBoundTargetShape{scopes: 1, relations: 1, mutations: 1, valueBytes: 64}
	type program struct {
		name        string
		targets     []payloadBoundTargetShape
		coordinator uint32
		minSegments uint64
	}
	var programs []program
	single := small
	single.distribution, single.shard = "docs", "s0"
	programs = append(programs, program{name: "single_target", targets: []payloadBoundTargetShape{single}})
	two := []payloadBoundTargetShape{small, small}
	two[0].distribution, two[0].shard = "docs", "s0"
	two[1].distribution, two[1].shard = "docs", "s1"
	programs = append(programs, program{name: "two_targets", targets: two})
	// Base rows plus global-index distributions; index targets carry several
	// relations and many scopes, and the coordinator sits mid-program.
	var indexed []payloadBoundTargetShape
	for index := range 9 {
		shape := payloadBoundTargetShape{scopes: 1 + random.IntN(distributedtxn.MaxIntentScopes),
			relations: 1 + random.IntN(4), mutations: 1 + random.IntN(40), valueBytes: random.IntN(2048)}
		shape.distribution = "docs"
		if index%3 != 0 {
			shape.distribution = fmt.Sprintf("docs.gix.by_%d", index%3)
		}
		shape.shard = fmt.Sprintf("s%02d", index)
		indexed = append(indexed, shape)
	}
	programs = append(programs, program{name: "global_index_targets", targets: indexed, coordinator: 4})
	// Maximum-size documents: a coordinator and a participant each carry
	// three 4 MiB values, so begin and prepare are both near 12 MiB.
	maxDoc := payloadBoundTargetShape{scopes: distributedtxn.MaxIntentScopes, relations: 1, mutations: 3,
		valueBytes: replication.MaxMutationValueBytes}
	bigCoordinator, bigParticipant, tiny := maxDoc, maxDoc, small
	bigCoordinator.distribution, bigCoordinator.shard = "docs", "big-0"
	bigParticipant.distribution, bigParticipant.shard = "docs", "big-1"
	bigParticipant.mutations = 2
	tiny.distribution, tiny.shard = "docs", "tiny"
	programs = append(programs, program{name: "max_size_documents",
		targets: []payloadBoundTargetShape{bigCoordinator, bigParticipant, tiny}})
	// More than 15 manifest pages: maximum-width, low-prefix identities force
	// a manifest-append command after the begin command.
	var wide []payloadBoundTargetShape
	for index := range 1900 {
		shape := small
		shape.scopes, shape.valueBytes = 0, 8
		shape.distribution = name(fmt.Sprintf("d%c", 'a'+index%26), replication.MaxIdentityBytes)
		shape.shard = name(fmt.Sprintf("%04d", index), replication.MaxIdentityBytes)
		wide = append(wide, shape)
	}
	programs = append(programs, program{name: "manifest_segments", targets: wide, minSegments: 2})

	for _, test := range programs {
		for _, conflict := range []bool{false, true} {
			if conflict && len(test.targets) == 1 {
				continue // a single target has no participant prepare to conflict
			}
			t.Run(fmt.Sprintf("%s/conflict_%t", test.name, conflict), func(t *testing.T) {
				targets := make([]DurableRequestLogicalTarget, len(test.targets))
				for index := range test.targets {
					targets[index] = payloadBoundTarget(index, test.targets[index])
				}
				execution, sealed := payloadBoundExecution(t, targets, test.coordinator)
				manifestCommands := payloadBoundManifestCommands(t, sealed.Targets)
				if manifestCommands < test.minSegments {
					t.Fatalf("manifest commands=%d, want >= %d", manifestCommands, test.minSegments)
				}
				count := execution.Recipe.TargetCount
				execution.Recipe.Contract.CommitFinalWaveCount = manifestCommands + 2*count + 1
				execution.Recipe.Contract.AbortFinalWaveCount = manifestCommands + 3*count + 1
				commitCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedCommitted})
				abortCursor := appendDurableDistributedState(nil, durableDistributedState{branch: durableDistributedAborted})
				execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
				execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
				_, head, route := lifecycleRunnerFixture(t)
				// Route fences are fixed width; extreme values must not move sizes.
				route.Command.RoutingVersion, route.Command.OwnershipEpoch = ^uint64(0)-1, ^uint64(0)-2
				route.Command.ReplicaSetVersion, route.Command.RouteGeneration = ^uint64(0)-3, ^uint64(0)-4
				execution, release := bindTypedExecutionPin(t, execution, route)
				head.NextStepOrdinal, head.Revision = 0, 1
				ledger := &distributedRunnerLedger{head: head}
				waves := &payloadBoundWaves{
					distributedRunnerWaves: &distributedRunnerWaves{ledger: ledger, prepareConflict: conflict},
					bound:                  execution.Recipe.Contract.MaxActivePayloadBytes,
				}
				terminal := &distributedRunnerTerminal{}
				authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor,
					AckToken: requestledger.AckToken{1}, Release: release}
				runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves,
					distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = runner.RunTyped(context.Background(), execution); err != nil {
					t.Fatal(err)
				}
				wantWaves := execution.Recipe.Contract.CommitFinalWaveCount
				wantOutcome := requestledger.OutcomeCommitted
				if conflict {
					wantWaves, wantOutcome = execution.Recipe.Contract.AbortFinalWaveCount, requestledger.OutcomeAborted
				}
				if waves.staged != wantWaves || terminal.plan.Outcome != wantOutcome {
					t.Fatalf("staged=%d want=%d outcome=%v", waves.staged, wantWaves, terminal.plan.Outcome)
				}
				bound := execution.Recipe.Contract.MaxActivePayloadBytes
				if waves.over != 0 || uint64(waves.largest) != bound {
					t.Fatalf("largest staged=%d bound=%d over=%d", waves.largest, bound, waves.over)
				}
				// Each term, not only the maximum, matches what the runner stages:
				// a too-small append term would otherwise hide behind begin.
				terms := newDurableRequestPayloadBound(sealed.Tenant, sealed.Identity.CoordinatorOrdinal)
				for index := range sealed.Targets {
					if err = terms.observe(uint64(index), &sealed.Targets[index]); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err = terms.finish(); err != nil {
					t.Fatal(err)
				}
				coordinatorTerm := func(control int, batches bool) int {
					size := durableRequestWaveTargetBytes + terms.coordinatorEmpty + control -
						distributedtxn.ReplicatedCommandBytes(0, 0)
					if batches {
						size += terms.coordinatorBatchBytes
					}
					return size
				}
				wantBegin := coordinatorTerm(distributedtxn.ReplicatedCommandBytes(terms.coordinatorScopes,
					distributedtxn.ReplicatedManifestCoordinatorRecordBytes+terms.startPageBytes), true)
				if got := waves.byOperation[distributedtxn.ReplicatedBeginPrepareManifestCoordinator]; got != wantBegin {
					t.Fatalf("manifest begin staged=%d term=%d", got, wantBegin)
				}
				gotAppend := waves.byOperation[distributedtxn.ReplicatedAppendManifestSegments]
				if manifestCommands > 1 {
					wantAppend := coordinatorTerm(distributedtxn.ReplicatedCommandBytes(0, terms.maxPackPageBytes), false)
					if gotAppend != wantAppend {
						t.Fatalf("manifest append staged=%d term=%d", gotAppend, wantAppend)
					}
				} else if gotAppend != 0 || terms.maxPackPageBytes != 0 {
					t.Fatalf("single-command manifest staged an append of %d (term pages %d)", gotAppend, terms.maxPackPageBytes)
				}
				if got := waves.byOperation[distributedtxn.ReplicatedRetireCoordinator]; got !=
					coordinatorTerm(distributedtxn.ReplicatedCommandBytes(0, distributedtxn.ReplicatedRetirementSummaryBytes), false) {
					t.Fatalf("retire staged=%d", got)
				}
				t.Logf("targets=%d manifest_commands=%d waves=%d bound=%d largest=%d begin=%d append=%d slack=0",
					count, manifestCommands, waves.staged, bound, waves.largest, wantBegin, gotAppend)
			})
		}
	}
}

// TestDurableRequestPayloadBoundIsDeterministic builds the same request on two
// independently constructed gateways' inputs and checks byte-identical
// contracts, then shows the replay validator rejects a tampered bound.
func TestDurableRequestPayloadBoundIsDeterministic(t *testing.T) {
	first, err := BuildDurableRequestLogicalProgram(durableRequestProgramBuildFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	second, err := BuildDurableRequestLogicalProgram(durableRequestProgramBuildFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	if first.Contract != second.Contract || first.Contract.MaxActivePayloadBytes == 0 {
		t.Fatalf("independent builds differ:\n%+v\n%+v", first.Contract, second.Contract)
	}
	// A third gateway sees the targets in another order and through routes
	// with different physical-only fences; the bound depends on neither.
	moved := durableRequestProgramBuildFixture(t)
	moved.Targets = durableFaultTargetsN(t, 9)
	slices.Reverse(moved.Targets)
	for index := range moved.Targets {
		route := &moved.Targets[index].Route
		route.Command.RoutingVersion += 1000
		route.Command.ReplicaSetVersion += 7
		route.AllocationGeneration += 3
	}
	reference := durableRequestProgramBuildFixture(t)
	reference.Targets = durableFaultTargetsN(t, 9)
	third, err := BuildDurableRequestLogicalProgram(moved)
	if err != nil {
		t.Fatal(err)
	}
	fourth, err := BuildDurableRequestLogicalProgram(reference)
	if err != nil {
		t.Fatal(err)
	}
	if third.Contract.MaxActivePayloadBytes != fourth.Contract.MaxActivePayloadBytes ||
		third.Contract.MaxActivePayloadChunks != fourth.Contract.MaxActivePayloadChunks {
		t.Fatalf("bound moved with input order or physical fences: %d/%d vs %d/%d",
			third.Contract.MaxActivePayloadBytes, third.Contract.MaxActivePayloadChunks,
			fourth.Contract.MaxActivePayloadBytes, fourth.Contract.MaxActivePayloadChunks)
	}
	tampered := first
	tampered.Contract.MaxActivePayloadBytes++
	tampered.Contract.ProtocolProgramDigest = durableRequestProtocolProgramDigest(tampered.Contract)
	if durableRequestMembershipStableProgram(first.Contract) {
		tampered.Contract.ProtocolProgramDigest = durableRequestMembershipStableProgramDigest(tampered.Contract)
	}
	tampered.Contract.TerminalContractDigest = durableRequestTerminalContractDigest(tampered.Contract)
	if validDurableRequestLogicalProgram(tampered) {
		t.Fatal("a self-consistently re-digested program with a foreign bound validated")
	}
	if !validDurableRequestLogicalProgram(first) {
		t.Fatal("built program does not validate")
	}
}

// TestDurableRequestPayloadOverReservationIsNamed stages a command one byte
// larger than the head reserves: the store refuses before any ledger write and
// the drive loop sees a named stall, not an identity conflict.
func TestDurableRequestPayloadOverReservationIsNamed(t *testing.T) {
	_, head, _ := lifecycleRunnerFixture(t)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	store, err := NewDurableRequestDynamicPayloadStore(payloadBoundBuildlessLedger{ledger})
	if err != nil {
		t.Fatal(err)
	}
	target := make([]byte, durableRequestWaveTargetBytes)
	command := bytes.Repeat([]byte{1}, int(head.MaxActivePayloadBytes)-len(target)+1)
	_, err = store.Stage(context.Background(), DurableRequestLedgerHome{}, lifecycleKey(), 0, target, command, 1)
	requireDurableRequestStall(t, err, DurableRequestStallPayloadOverReservation)
}

// payloadBoundBuildlessLedger reports no payload build so Stage takes the
// admission path; any CAS would be a write the refusal must prevent.
type payloadBoundBuildlessLedger struct{ *distributedRunnerLedger }

func (ledger payloadBoundBuildlessLedger) ReadRow(ctx context.Context, home DurableRequestLedgerHome, read DurableRequestLifecycleRead) (DurableRequestLifecycleRow, error) {
	if read.Kind == replicatedstate.RequestLedgerReadPayloadBuild {
		return DurableRequestLifecycleRow{Applied: 1, Kind: read.Kind}, nil
	}
	return ledger.distributedRunnerLedger.ReadRow(ctx, home, read)
}
