package gateway

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// Compose the real dynamic payload store with the existing deterministic
// lifecycle fixture. The ledger keeps every build/chunk/continuation across a
// reconstructed runner; it does not substitute a fake Stage implementation.
type advancedWaveLedger struct {
	*lifecycleRunnerLedger
	payload     dynamicPayloadLedger
	stageWrites int
}

func (l *advancedWaveLedger) ApplyCAS(ctx context.Context, home DurableRequestLedgerHome, key requestledger.RequestKey, cas DurableRequestLifecycleCAS) (DurableRequestLifecycleCASResult, error) {
	switch cas.Operation {
	case requestledger.OperationBeginPayloadBuild, requestledger.OperationStagePayloadChunk, requestledger.OperationSealPayload, requestledger.OperationCleanupPayload, requestledger.OperationStageSinglePayload:
		if cas.Operation != requestledger.OperationCleanupPayload {
			l.stageWrites++
		}
		l.payload.head = l.head
		result, err := l.payload.ApplyCAS(ctx, home, key, cas)
		l.head, l.build = l.payload.head, l.payload.build
		return result, err
	default:
		return l.lifecycleRunnerLedger.ApplyCAS(ctx, home, key, cas)
	}
}

func (l *advancedWaveLedger) ReadRow(ctx context.Context, home DurableRequestLedgerHome, read DurableRequestLifecycleRead) (DurableRequestLifecycleRow, error) {
	switch read.Kind {
	case replicatedstate.RequestLedgerReadPayloadBuild, replicatedstate.RequestLedgerReadPayloadChunk:
		l.payload.head = l.head
		return l.payload.ReadRow(ctx, home, read)
	default:
		return l.lifecycleRunnerLedger.ReadRow(ctx, home, read)
	}
}

// newAdvancedWaveRunner returns a runner over the real payload store whose
// ledger loses the reply of the first fault operation after applying it.
func newAdvancedWaveRunner(t *testing.T, fault requestledger.Operation) (
	*DurableRequestLifecycleRunner, *advancedWaveLedger, *lifecycleRunnerProposer, DurableRequestWave, ReplicatedRoute,
) {
	t.Helper()
	wave, head, route := lifecycleRunnerFixture(t)
	events := new(lifecycleRunnerEvents)
	ledger := &advancedWaveLedger{lifecycleRunnerLedger: &lifecycleRunnerLedger{head: head, events: events, fault: fault},
		payload: dynamicPayloadLedger{chunks: make(map[uint64]requestledger.PayloadChunkRecord)}}
	proposer := &lifecycleRunnerProposer{t: t, events: events, faultKind: -1, attempts: make(map[replication.CommandKind][][]byte)}
	runner, err := newDurableRequestLifecycleRunner(ledger, &lifecycleRunnerResolver{route: route, events: events}, proposer)
	if err != nil {
		t.Fatal(err)
	}
	wave.Step, wave.Build = requestledger.StepRef{}, requestledger.PayloadBuildRecord{}
	return runner, ledger, proposer, wave, route
}

// Observe the outer runner's dispatch, then resume the exact fixture wave
// through the real lifecycle and payload store. Stop after that wave: the
// fixture command is a mutation, not a complete distributed transaction.
type pendingDispatchWaves struct {
	runner *DurableRequestLifecycleRunner
	wave   DurableRequestWave
	calls  int
}

func (w *pendingDispatchWaves) RunStagedWave(ctx context.Context, _ DurableRequestWave) (DurableRequestWaveResult, error) {
	w.calls++
	result, err := w.runner.RunStagedWave(ctx, w.wave)
	if err != nil {
		return result, err
	}
	return result, errDynamicPayloadFault
}

// TestDurableRequestDistributedRunnerResumesPendingWave proves a drive that
// finds a staged wave's pending work resumes it through the ordinary staged
// path: the payload store reproduces the identical step for the existing
// pending row and the wave advances.
func TestDurableRequestDistributedRunnerResumesPendingWave(t *testing.T) {
	inner, ledger, _, wave, route := newAdvancedWaveRunner(t, requestledger.OperationPutPending)
	if _, err := inner.RunStagedWave(t.Context(), wave); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatal(err)
	}
	if ledger.pending.Revision == 0 || ledger.head.CleanupBuildDigest != (requestledger.Digest{}) || ledger.head.NextStepOrdinal != wave.Ordinal {
		t.Fatal("fixture did not retain the exact pending head state")
	}
	waves := &pendingDispatchWaves{runner: inner, wave: wave}
	outer, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves,
		distributedRunnerPayloads{}, &distributedRunnerTerminal{}, distributedRunnerAuthority{})
	if err != nil {
		t.Fatal(err)
	}
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	execution, _ = bindTypedExecutionPin(t, execution, route)
	if _, err = outer.RunTyped(t.Context(), execution); !errors.Is(err, errDynamicPayloadFault) || waves.calls != 1 {
		t.Fatalf("staged calls=%d err=%v", waves.calls, err)
	}
	if ledger.head.NextStepOrdinal != wave.Ordinal+1 || ledger.pending.Revision != 0 {
		t.Fatal("ordinary retry did not finish the pending wave")
	}
}

func TestDurableRequestStagedWaveRejectsByteBoundsBeforeAdmission(t *testing.T) {
	for _, kind := range []string{"empty-target", "empty-command", "oversized-command"} {
		t.Run(kind, func(t *testing.T) {
			wave, head, route := lifecycleRunnerFixture(t)
			events := new(lifecycleRunnerEvents)
			ledger := &advancedWaveLedger{lifecycleRunnerLedger: &lifecycleRunnerLedger{head: head, events: events}}
			proposer := &lifecycleRunnerProposer{t: t, events: events}
			resolver := &lifecycleRunnerResolver{route: route, events: events}
			runner, err := newDurableRequestLifecycleRunner(ledger, resolver, proposer)
			if err != nil {
				t.Fatal(err)
			}
			wave.Step, wave.Build = requestledger.StepRef{}, requestledger.PayloadBuildRecord{}
			switch kind {
			case "empty-target":
				wave.Target = nil
			case "empty-command":
				wave.Command = nil
			case "oversized-command":
				wave.Command = make([]byte, replication.MaxCommandBytes+1)
			}
			if _, err = runner.RunStagedWave(t.Context(), wave); !errors.Is(err, ErrDurableRequest) {
				t.Fatalf("bound accepted: %v", err)
			}
			if proposer.fenceCalls != 0 || resolver.calls != 0 || ledger.stageWrites != 0 {
				t.Fatal("invalid byte bounds reached admission")
			}
		})
	}
}

// TestDurableRequestStagedWaveResumesAdvancedWithoutRestaging loses the
// Advance reply of a staged wave and proves a restarted runner answers the
// retry from the continuation: it needs a fresh fence, never restages,
// reproposes or resettles, returns the settled observation, and leaves the
// payload for cleanup, after which the same retry still answers.
func TestDurableRequestStagedWaveResumesAdvancedWithoutRestaging(t *testing.T) {
	runner, ledger, proposer, wave, _ := newAdvancedWaveRunner(t, requestledger.OperationAdvance)
	settles := 0
	transition, cursor := wave.Transition, wave.Cursor
	wave.Transition, wave.Cursor = 0, nil
	wave.Settle = func([]byte) (uint32, []byte, error) { settles++; return transition, cursor, nil }
	if _, err := runner.RunStagedWave(t.Context(), wave); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatalf("first: %v", err)
	}
	if ledger.head.NextStepOrdinal != wave.Ordinal+1 || ledger.head.CleanupBuildDigest == (requestledger.Digest{}) || settles != 1 {
		t.Fatal("did not reach the advanced state with a retained payload")
	}
	writes, work := ledger.stageWrites, len(proposer.attempts[replication.CommandMutationBatch])
	observation := bytes.Clone(ledger.continuation.Observation)
	// A new runner has no process-local admission or staging state, and a
	// restarted call never inherits the old invocation's admission.
	runner, err := newDurableRequestLifecycleRunner(ledger, runner.resolver, proposer)
	if err != nil {
		t.Fatal(err)
	}
	proposer.fenceFaultAt = proposer.fenceCalls + 1
	if _, err = runner.RunStagedWave(t.Context(), wave); !errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("expired admission: %v", err)
	}
	proposer.fenceFaultAt = 0
	store, err := NewDurableRequestDynamicPayloadStore(ledger)
	if err != nil {
		t.Fatal(err)
	}
	for _, cleaned := range []bool{false, true} {
		if cleaned {
			if _, err = store.Cleanup(t.Context(), wave.Home, wave.Key); err != nil {
				t.Fatal(err)
			}
			if ledger.head.CleanupBuildDigest != (requestledger.Digest{}) || len(ledger.payload.chunks) != 0 ||
				ledger.payload.build != (requestledger.PayloadBuildRecord{}) {
				t.Fatal("payload not reclaimed")
			}
		}
		result, err := runner.RunStagedWave(t.Context(), wave)
		if err != nil {
			t.Fatalf("resume after cleanup=%t: %v", cleaned, err)
		}
		if ledger.stageWrites != writes || len(proposer.attempts[replication.CommandMutationBatch]) != work ||
			settles != 1 || !bytes.Equal(result.Observation, observation) ||
			result.Head.Head.NextStepOrdinal != wave.Ordinal+1 {
			t.Fatalf("resume after cleanup=%t restaged, reproposed, resettled, or changed its answer", cleaned)
		}
	}
}

// TestDurableRequestSettledWaveRejectsSubstitutedWitnesses proves a retry of
// an advanced wave answers only from a continuation whose settled ordinal,
// revision, route witness and completion all match the wave's own command.
func TestDurableRequestSettledWaveRejectsSubstitutedWitnesses(t *testing.T) {
	runner, ledger, _, wave, route := newAdvancedWaveRunner(t, requestledger.OperationAdvance)
	if _, err := runner.RunStagedWave(t.Context(), wave); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatal(err)
	}
	// The same mutation at another client sequence: a valid command whose
	// completion is not this wave's.
	other := replicatedTransactionCommandHeader(route, wave.Tenant, wave.Identity.RetryHome, replication.ID128{7}, 1, 2)
	other.Kind, other.Batches = replication.CommandMutationBatch, wave.LogicalTarget.Batches
	other.Fingerprint = nativeCommandFingerprint(other)
	otherCommand, err := replication.AppendCommand(nil, other)
	if err != nil {
		t.Fatal(err)
	}
	otherView, err := replication.OpenCommand(otherCommand)
	if err != nil {
		t.Fatal(err)
	}
	otherCompletion := lifecycleRunnerCompletion(t, otherView)
	settled := ledger.continuation
	for name, substitute := range map[string]func(*requestledger.ContinuationRecord, *DurableRequestWave){
		"ordinal":    func(c *requestledger.ContinuationRecord, _ *DurableRequestWave) { c.SettledOrdinal++ },
		"revision":   func(c *requestledger.ContinuationRecord, _ *DurableRequestWave) { c.WaveRevision++ },
		"route":      func(c *requestledger.ContinuationRecord, _ *DurableRequestWave) { c.RoutePinDigest[0] ^= 1 },
		"completion": func(c *requestledger.ContinuationRecord, _ *DurableRequestWave) { c.Observation = otherCompletion },
		"command":    func(_ *requestledger.ContinuationRecord, w *DurableRequestWave) { w.Command = otherCommand },
	} {
		ledger.continuation, ledger.continuation.Observation = settled, bytes.Clone(settled.Observation)
		retry := wave
		substitute(&ledger.continuation, &retry)
		if _, err = runner.RunStagedWave(t.Context(), retry); !errors.Is(err, ErrDurableRequestConflict) ||
			!strings.Contains(err.Error(), "settled observation") {
			t.Fatalf("%s: substituted witness accepted: %v", name, err)
		}
	}
	ledger.continuation = settled
	if _, err = runner.RunStagedWave(t.Context(), wave); err != nil {
		t.Fatal(err)
	}
}
