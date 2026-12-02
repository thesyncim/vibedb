package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// fusedLedgerScript is one dynamic-payload wave's ledger commands, built once
// so that two machines apply the same records: the unfused sequence and the
// fused commands that replace parts of it.
type fusedLedgerScript struct {
	key        requestledger.RequestKey
	root       requestledger.Digest
	create     []byte
	begin      []byte
	stage      []byte
	seal       []byte
	single     []byte
	singleBad  []byte
	acquire    []byte
	acquired   []byte
	advance    []byte
	release    []byte
	cleanup    []byte
	fused      []byte
	fusedStale []byte
}

func newFusedLedgerScript(t *testing.T, fixture machineFixture) fusedLedgerScript {
	t.Helper()
	key := requestledger.RequestKey{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestledger.Digest{0x17}, Principal: requestledger.PrincipalID{0x27},
		Request: requestledger.RequestID{0x37},
	}
	plan, err := requestledger.AppendPlan(nil, []byte("fused payload recipe"))
	if err != nil {
		t.Fatal(err)
	}
	defaults, err := requestledger.NewHeadWithContract(key, requestledger.Digest{0x31}, requestledger.Digest{0x41}, plan)
	if err != nil {
		t.Fatal(err)
	}
	contract := requestledger.ExecutionContract{
		CatalogGeneration: defaults.CatalogGeneration, PinID: defaults.PinID, PinDigest: defaults.PinDigest,
		RouteSchemaCertificateDigest: defaults.RouteSchemaCertificateDigest,
		MaxPendingWaveBytes:          defaults.MaxPendingWaveBytes,
		MaxContinuationBytes:         defaults.MaxContinuationBytes,
		MaxTerminalBytes:             defaults.MaxTerminalBytes,
		MaxActivePayloadBytes:        1 << 20, MaxActivePayloadChunks: 4,
		PlanBuildID: defaults.PlanBuildID, PlanBuildGeneration: defaults.PlanBuildGeneration,
		PlanningLeaseSpan: defaults.PlanningLeaseSpan, PlanningLeaseGeneration: defaults.PlanningLeaseGeneration,
		TerminalTransitionTag: defaults.TerminalTransitionTag, FinalWaveCount: defaults.FinalWaveCount,
		TerminalStateDigest: defaults.TerminalStateDigest, TerminalSummaryDigest: defaults.TerminalSummaryDigest,
		AbortTerminalTransitionTag: defaults.AbortTerminalTransitionTag,
		AbortFinalWaveCount:        defaults.AbortFinalWaveCount,
		AbortTerminalStateDigest:   defaults.AbortTerminalStateDigest,
	}
	head, err := requestledger.NewHeadWithExecutionContract(
		key, requestledger.Digest{0x31}, requestledger.Digest{0x41}, contract, plan,
	)
	if err != nil {
		t.Fatal(err)
	}
	home, err := requestledger.Home(key)
	if err != nil {
		t.Fatal(err)
	}
	inner := func(command requestledger.Command) []byte {
		t.Helper()
		command.KeyDigest, command.RequestDigest, command.PlanRoot = head.KeyDigest, head.RequestDigest, head.PlanRoot
		command.ExpectedRangeIdentity, command.Home = fixture.machine.options.RequestLedgerRange.Identity, home
		raw, appendErr := requestledger.AppendCommand(nil, command)
		if appendErr != nil {
			t.Fatalf("operation %d: %v", command.Operation, appendErr)
		}
		return raw
	}
	script := fusedLedgerScript{key: key}
	headRaw, _ := requestledger.AppendHead(nil, head)
	script.create = inner(requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: head.Revision,
		SubjectDigest: head.TerminalContractDigest, Payload: headRaw,
	})

	// One single-chunk payload: begin, stage and seal, or one fused command.
	payloadBuild := func(exact []byte) (requestledger.PayloadBuildRecord, requestledger.PayloadChunkRecord, requestledger.PayloadBuildRecord, requestledger.PayloadBuildRecord) {
		t.Helper()
		accumulator, accErr := requestledger.NewPayloadRootAccumulator(head.KeyDigest, uint64(len(exact)))
		if accErr != nil {
			t.Fatal(accErr)
		}
		if accErr = accumulator.Append(exact); accErr != nil {
			t.Fatal(accErr)
		}
		root, accErr := accumulator.Root()
		if accErr != nil {
			t.Fatal(accErr)
		}
		build, buildErr := requestledger.NewPayloadBuild(head, root, uint64(len(exact)), 1, 1)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		chunk, buildErr := requestledger.NewPayloadChunk(build, exact)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		staged, buildErr := requestledger.AdvancePayloadBuild(build, chunk, 2)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		sealed, buildErr := requestledger.SealPayloadBuild(staged, 3)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		return build, chunk, staged, sealed
	}
	exact := []byte("targetcommand bytes of the fused payload wave")
	build, chunk, _, sealed := payloadBuild(exact)
	script.root = build.ContentRoot
	beginRaw, _ := requestledger.AppendPayloadBuild(nil, build)
	chunkRaw, _ := requestledger.AppendPayloadChunk(nil, chunk)
	sealedRaw, _ := requestledger.AppendPayloadBuild(nil, sealed)
	script.begin = inner(requestledger.Command{Operation: requestledger.OperationBeginPayloadBuild,
		ExpectedRevision: 0, Revision: 1, SubjectDigest: build.BuildDigest, Payload: beginRaw})
	script.stage = inner(requestledger.Command{Operation: requestledger.OperationStagePayloadChunk,
		ExpectedRevision: 1, Revision: 2, SubjectDigest: build.BuildDigest, Payload: chunkRaw})
	script.seal = inner(requestledger.Command{Operation: requestledger.OperationSealPayload,
		ExpectedRevision: 2, Revision: 3, SubjectDigest: build.BuildDigest, Payload: sealedRaw})
	singleRaw, err := requestledger.AppendSinglePayload(nil, build, chunk)
	if err != nil {
		t.Fatal(err)
	}
	script.single = inner(requestledger.Command{Operation: requestledger.OperationStageSinglePayload,
		ExpectedRevision: 0, Revision: 3, SubjectDigest: build.BuildDigest, Payload: singleRaw})
	otherBuild, otherChunk, _, _ := payloadBuild([]byte("a different payload for the same wave"))
	otherRaw, err := requestledger.AppendSinglePayload(nil, otherBuild, otherChunk)
	if err != nil {
		t.Fatal(err)
	}
	script.singleBad = inner(requestledger.Command{Operation: requestledger.OperationStageSinglePayload,
		ExpectedRevision: 0, Revision: 3, SubjectDigest: otherBuild.BuildDigest, Payload: otherRaw})

	// Route acquisition, the pending wave over the sealed build, and the
	// fused settle-and-release intent, as a fault-free wave proposes them.
	acquiring, acquired := requestLedgerAcquireEvidence(t, fixture, head)
	intent, err := requestledger.AdvanceHeadRoutePin(head, requestledger.RoutePinRecord{}, acquiring, head.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	acquiringRaw, _ := requestledger.AppendRoutePin(nil, acquiring)
	script.acquire = inner(requestledger.Command{Operation: requestledger.OperationBeginRoutePinAcquire,
		ExpectedRevision: head.Revision, Revision: intent.Revision, SubjectDigest: acquiring.RecordDigest, Payload: acquiringRaw})
	acquiredHead, err := requestledger.AdvanceHeadRoutePin(intent, acquiring, acquired, intent.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	step := requestledger.StepRef{
		TargetSource: requestledger.PayloadSourceDynamic, CommandSource: requestledger.PayloadSourceDynamic,
		TargetOffset: 0, TargetLength: 6, CommandOffset: 6, CommandLength: uint64(len(exact) - 6),
		TargetDigest:  requestledger.Digest(sha256.Sum256(exact[:6])),
		CommandDigest: requestledger.Digest(sha256.Sum256(exact[6:])),
	}
	pending, err := requestledger.NewPendingWaveWithRoutePin(acquiredHead, sealed, acquiredHead.Revision+1, acquired, []requestledger.StepRef{step})
	if err != nil {
		t.Fatal(err)
	}
	installed, err := requestledger.InstallPendingWave(acquiredHead, pending, sealed, acquired)
	if err != nil {
		t.Fatal(err)
	}
	compound, err := requestledger.AppendAcquiredPending(nil, acquired, pending)
	if err != nil {
		t.Fatal(err)
	}
	subject, err := requestledger.AcquiredPendingDigest(acquired, pending)
	if err != nil {
		t.Fatal(err)
	}
	script.acquired = inner(requestledger.Command{Operation: requestledger.OperationRecordRoutePinAcquiredPutPending,
		ExpectedRevision: intent.Revision, Revision: pending.Revision, SubjectDigest: subject, Payload: compound})
	continuation, err := requestledger.NewContinuation(installed, pending, acquired, installed.Revision+1, 7,
		[]byte("fused payload cursor"), []byte("fused payload observation"))
	if err != nil {
		t.Fatal(err)
	}
	_, acquireCommand, ok := openRequestLedgerRouteGateCommand(acquired.Command)
	if !ok {
		t.Fatal("open acquired route-gate command")
	}
	releaseCommand := requestLedgerRouteGateOuter(t, fixture.binding, 32, routegate.Command{
		Operation: routegate.OperationReleaseShared, Epoch: acquireCommand.Epoch,
		Identity: acquireCommand.Identity, Binding: acquireCommand.Binding,
	})
	releasing, err := requestledger.BeginRoutePinRelease(acquired, acquired.Revision+1, releaseCommand)
	if err != nil {
		t.Fatal(err)
	}
	advanced, err := requestledger.AdvancePendingWithBuild(installed, pending, continuation, sealed)
	if err != nil {
		t.Fatal(err)
	}
	releaseIntent, err := requestledger.AdvanceHeadRoutePin(advanced, acquired, releasing, advanced.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	advanceRaw, err := requestledger.AppendAdvanceRelease(nil, continuation, releasing)
	if err != nil {
		t.Fatal(err)
	}
	advanceSubject, err := requestledger.AdvanceReleaseDigest(continuation, releasing)
	if err != nil {
		t.Fatal(err)
	}
	script.advance = inner(requestledger.Command{Operation: requestledger.OperationAdvanceBeginRoutePinRelease,
		ExpectedRevision: installed.Revision, Revision: releaseIntent.Revision, SubjectDigest: advanceSubject, Payload: advanceRaw})

	// The route release, then the first payload-cleanup chunk, or one fused
	// command.
	released, err := requestledger.RecordVerifiedRoutePinReleased(
		releasing, releasing.Revision+1, requestLedgerReleaseCompletion(t, releaseCommand),
	)
	if err != nil || !requestLedgerRouteCompletionEvidenceAvailable(releasing, released) {
		t.Fatalf("release evidence: %v", err)
	}
	releasedHead, err := requestledger.MarkRoutePinReleased(releaseIntent, released, releaseIntent.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	releasedRaw, _ := requestledger.AppendRoutePin(nil, released)
	script.release = inner(requestledger.Command{Operation: requestledger.OperationRecordRoutePinReleased,
		ExpectedRevision: releaseIntent.Revision, Revision: releasedHead.Revision,
		SubjectDigest: released.RecordDigest, Payload: releasedRaw})
	request, err := requestledger.NewPayloadCleanupRequest(releasedHead, requestledger.MaxAckGCDeleteRows, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	requestRaw, _ := requestledger.AppendPayloadCleanupRequest(nil, request)
	script.cleanup = inner(requestledger.Command{Operation: requestledger.OperationCleanupPayload,
		ExpectedRevision: releasedHead.Revision, Revision: releasedHead.Revision + 1,
		SubjectDigest: request.BuildDigest, Payload: requestRaw})
	fusedRaw, err := requestledger.AppendReleaseCleanup(nil, released, request)
	if err != nil {
		t.Fatal(err)
	}
	fusedSubject, err := requestledger.ReleaseCleanupDigest(released, request)
	if err != nil {
		t.Fatal(err)
	}
	script.fused = inner(requestledger.Command{Operation: requestledger.OperationReleaseRoutePinCleanupPayload,
		ExpectedRevision: releaseIntent.Revision, Revision: releaseIntent.Revision + 2,
		SubjectDigest: fusedSubject, Payload: fusedRaw})
	script.fusedStale = inner(requestledger.Command{Operation: requestledger.OperationReleaseRoutePinCleanupPayload,
		ExpectedRevision: releaseIntent.Revision + 1, Revision: releaseIntent.Revision + 3,
		SubjectDigest: fusedSubject, Payload: fusedRaw})
	return script
}

// requestLedgerReleaseCompletion is the authenticated route-gate completion
// that settles one shared release.
func requestLedgerReleaseCompletion(t *testing.T, commandRaw []byte) []byte {
	t.Helper()
	commandView, err := replication.OpenCommand(commandRaw)
	if err != nil {
		t.Fatal(err)
	}
	outcomeRaw, err := routegate.AppendOutcome(nil, routegate.Outcome{
		Reason: routegate.ReasonReleased, Mutated: true,
		Status: routegate.Status{Revision: 2, Epoch: 1, ReleasedPins: 1, RetainedRecords: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	completionRaw, err := replication.AppendCompletionBytes(nil, replication.CompletionBytes{
		ClusterID: commandView.ClusterID, ClusterIncarnation: commandView.ClusterIncarnation,
		TopologyRecoveryEpoch: commandView.TopologyRecoveryEpoch,
		Distribution:          commandView.Distribution, Shard: commandView.Shard,
		AllocationGeneration: commandView.AllocationGeneration,
		ShardIncarnation:     commandView.ShardIncarnation, GroupID: commandView.GroupID,
		ReplicaSetVersion:      commandView.ReplicaSetVersion,
		ActivePolicyGeneration: commandView.ActivePolicyGeneration,
		ProtectionEpoch:        commandView.ProtectionEpoch,
		RoutingVersion:         commandView.RoutingVersion, RouteGeneration: commandView.RouteGeneration,
		Tenant: commandView.Tenant, ClientID: commandView.ClientID, ClientEpoch: commandView.ClientEpoch,
		ClientSequence: commandView.ClientSequence, Fingerprint: commandView.Fingerprint,
		RetryHome: commandView.RetryHome, AppliedSequence: 12,
		ResultCode: ResultRouteGate, ResultFormat: ResultFormatRouteGate,
		Storage: replication.CompletionInline, ResultLength: uint64(len(outcomeRaw)),
		ResultDigest: replication.CompletionResultDigest(ResultRouteGate, ResultFormatRouteGate, outcomeRaw),
		InlineResult: outcomeRaw,
	})
	if err != nil {
		t.Fatal(err)
	}
	return completionRaw
}

// fusedLedgerMachine applies inner ledger commands to one machine, each under
// a fresh outer session sequence.
type fusedLedgerMachine struct {
	t        *testing.T
	fixture  machineFixture
	sequence uint64
	index    uint64
}

func newFusedLedgerMachine(t *testing.T) *fusedLedgerMachine {
	t.Helper()
	fixture := newRequestLedgerMachineFixture(t, 64<<20)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	return &fusedLedgerMachine{t: t, fixture: fixture, sequence: 1, index: 2}
}

func (m *fusedLedgerMachine) apply(inner []byte) RequestLedgerCompletionResult {
	m.t.Helper()
	outer := requestLedgerOuterCommand(m.t, m.fixture, m.sequence, inner)
	if _, err := m.fixture.machine.ApplyNormal(normalMeta(m.index), outer); err != nil {
		m.t.Fatal(err)
	}
	m.sequence++
	m.index++
	return requestLedgerCompletionForCommand(m.t, m.fixture.machine, outer)
}

func (m *fusedLedgerMachine) mustApply(inner []byte) RequestLedgerCompletionResult {
	m.t.Helper()
	result := m.apply(inner)
	if result.ResultCode != ResultApplied {
		m.t.Fatalf("ledger command refused: %+v", result)
	}
	return result
}

// records returns every ledger record of the wave, by kind, as stored, and
// the ledger's row and byte accounting.
func (m *fusedLedgerMachine) records(script fusedLedgerScript) (map[RequestLedgerReadKind][]byte, RequestLedgerUsage) {
	m.t.Helper()
	records := make(map[RequestLedgerReadKind][]byte)
	for _, kind := range []RequestLedgerReadKind{
		RequestLedgerReadHead, RequestLedgerReadPayloadBuild, RequestLedgerReadPayloadChunk,
		RequestLedgerReadRoutePin, RequestLedgerReadContinuation, RequestLedgerReadPending,
	} {
		read := RequestLedgerReadRequest{
			Key: script.key, ExpectedRangeIdentity: m.fixture.machine.options.RequestLedgerRange.Identity,
			Kind: kind, MinimumApplied: 1, MaxBytes: uint32(RequestLedgerReadMaxBytes(kind)),
		}
		if kind == RequestLedgerReadPayloadChunk {
			read.ContentRoot = script.root
		}
		result, err := m.fixture.machine.RequestLedgerReadInto(read, make([]byte, 0, read.MaxBytes))
		if err != nil {
			m.t.Fatalf("read %d: %v", kind, err)
		}
		if result.Found && result.AuthoritativeKind == kind {
			records[kind] = bytes.Clone(result.Value)
		}
	}
	usage, err := m.fixture.machine.RequestLedgerUsage()
	if err != nil {
		m.t.Fatal(err)
	}
	return records, usage
}

func requireSameLedgerRecords(t *testing.T, stage string, script fusedLedgerScript, unfused, fused *fusedLedgerMachine) {
	t.Helper()
	wantRecords, wantUsage := unfused.records(script)
	gotRecords, gotUsage := fused.records(script)
	if gotUsage != wantUsage {
		t.Fatalf("%s: usage %+v, sequence left %+v", stage, gotUsage, wantUsage)
	}
	if len(gotRecords) != len(wantRecords) {
		t.Fatalf("%s: %d records, sequence left %d", stage, len(gotRecords), len(wantRecords))
	}
	for kind, want := range wantRecords {
		if !bytes.Equal(gotRecords[kind], want) {
			t.Fatalf("%s: record kind %d differs from the sequence's", stage, kind)
		}
	}
}

// Each fused ledger operation leaves exactly the records, byte for byte, and
// the row and byte accounting of the sequence it replaces, reports the same
// completion as that sequence's last step, replays as an exact duplicate after
// a lost reply, and refuses a stale or different command without writing.
func TestRequestLedgerFusedPayloadOperationsMatchTheirSequences(t *testing.T) {
	unfused, fused := newFusedLedgerMachine(t), newFusedLedgerMachine(t)
	script := newFusedLedgerScript(t, unfused.fixture)
	unfused.mustApply(script.create)
	fused.mustApply(script.create)

	unfused.mustApply(script.begin)
	unfused.mustApply(script.stage)
	sealStep := unfused.mustApply(script.seal)
	single := fused.mustApply(script.single)
	if single.Revision != sealStep.Revision || single.StateDigest != sealStep.StateDigest ||
		single.Phase != sealStep.Phase || single.Operation != requestledger.OperationStageSinglePayload {
		t.Fatalf("single-payload completion %+v, sequence's last step %+v", single, sealStep)
	}
	requireSameLedgerRecords(t, "single-chunk payload", script, unfused, fused)
	_, beforeRetry := fused.records(script)
	if replay := fused.apply(script.single); replay.ResultCode != ResultApplied || !replay.ExactDuplicate ||
		replay.StateDigest != single.StateDigest {
		t.Fatalf("single-payload replay %+v", replay)
	}
	if refused := fused.apply(script.singleBad); refused.ResultCode != ResultRequestLedgerConflict || refused.ExactDuplicate {
		t.Fatalf("different single payload %+v", refused)
	}
	if _, after := fused.records(script); after != beforeRetry {
		t.Fatalf("retries changed accounting: %+v want %+v", after, beforeRetry)
	}
	requireSameLedgerRecords(t, "single-chunk payload after retries", script, unfused, fused)

	for _, machine := range []*fusedLedgerMachine{unfused, fused} {
		machine.mustApply(script.acquire)
		machine.mustApply(script.acquired)
		machine.mustApply(script.advance)
	}
	requireSameLedgerRecords(t, "release intent", script, unfused, fused)

	unfused.mustApply(script.release)
	// CleanupPayload has no replay witness: a completion looked up after it
	// applied re-plans it against the cleaned head. Its result is the head it
	// wrote, which the fused command's completion must name.
	unfused.apply(script.cleanup)
	unfusedRecords, _ := unfused.records(script)
	finalHead, err := requestledger.OpenHead(unfusedRecords[RequestLedgerReadHead])
	if err != nil {
		t.Fatal(err)
	}
	releaseCleanup := fused.mustApply(script.fused)
	if releaseCleanup.Revision != finalHead.Revision || releaseCleanup.Phase != finalHead.Phase ||
		releaseCleanup.StateDigest != RequestLedgerStateDigest(unfusedRecords[RequestLedgerReadHead]) {
		t.Fatalf("release-and-cleanup completion %+v does not name the sequence's final head", releaseCleanup)
	}
	requireSameLedgerRecords(t, "release and cleanup", script, unfused, fused)
	records, beforeRetry := fused.records(script)
	if _, found := records[RequestLedgerReadPayloadBuild]; found {
		t.Fatal("cleanup left the payload build row")
	}
	if replay := fused.apply(script.fused); replay.ResultCode != ResultApplied || !replay.ExactDuplicate ||
		replay.StateDigest != releaseCleanup.StateDigest {
		t.Fatalf("release-and-cleanup replay %+v", replay)
	}
	if stale := fused.apply(script.fusedStale); stale.ResultCode != ResultRequestLedgerConflict || stale.ExactDuplicate {
		t.Fatalf("stale release-and-cleanup %+v", stale)
	}
	if _, after := fused.records(script); after != beforeRetry {
		t.Fatalf("retries changed accounting: %+v want %+v", after, beforeRetry)
	}
	requireSameLedgerRecords(t, "release and cleanup after retries", script, unfused, fused)
}
