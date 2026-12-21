package gateway

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// TestDurableRequestRunnerAbortsBeginRefusedAtFloor is a coordinated request
// whose staged coordinator begin a reclaim floor passed before it applied.
// The coordinator group refuses the begin (code 22) and creates nothing, and
// it refuses those staged bytes forever. The request must still reach its
// aborted terminal: every later coordinator wave carries the refused begin,
// which the group settles below its floor without a coordinator. A drive
// interrupted after the refusal resumes from the progress cursor alone,
// since no coordinator record is left to recover the begin from.
func TestDurableRequestRunnerAbortsBeginRefusedAtFloor(t *testing.T) {
	execution := typedExecutionFixture(t)
	execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
	commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
	execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
	execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
	_, head, route := lifecycleRunnerFixture(t)
	execution, release := bindTypedExecutionPin(t, execution, route)
	head.NextStepOrdinal, head.Revision = 0, 1
	ledger := &distributedRunnerLedger{head: head}
	waves := &distributedRunnerWaves{ledger: ledger, beginFloor: time.Now().Add(time.Hour).UnixNano(), stopAt: 3}
	terminal := &distributedRunnerTerminal{}
	authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
	runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = runner.RunTyped(t.Context(), execution); !errors.Is(err, errLifecycleRunnerFault) {
		t.Fatalf("interrupted drive err=%v", err)
	}
	if ledger.head.NextStepOrdinal != 3 {
		t.Fatalf("interrupted at ordinal %d, want 3", ledger.head.NextStepOrdinal)
	}
	result, err := runner.RunTyped(t.Context(), execution)
	if err != nil {
		t.Fatalf("resumed drive: %v", err)
	}
	if terminal.plan.Outcome != requestledger.OutcomeAborted || terminal.plan.AffectedRowsValid ||
		result.AbortRefusal != replicatedstate.ResultTransactionReclaimed || ledger.head.NextStepOrdinal != 11 {
		t.Fatalf("terminal=%+v waves=%d refusal=%d", terminal.plan, ledger.head.NextStepOrdinal, result.AbortRefusal)
	}
	var begin int64
	var ops []distributedtxn.ReplicatedOperation
	for _, control := range waves.controls {
		if begin == 0 {
			begin = control.BeginWall
		}
		if control.BeginWall != begin || begin <= 0 || begin >= waves.beginFloor {
			t.Fatalf("operation %d carries begin %d, want the refused %d", control.Operation, control.BeginWall, begin)
		}
		ops = append(ops, control.Operation)
	}
	want := []distributedtxn.ReplicatedOperation{
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedAbortCoordinator, distributedtxn.ReplicatedRetireCoordinator,
	}
	if len(ops) != len(want) || ops[0] != want[0] || ops[1] != want[1] || ops[2] != want[2] {
		t.Fatalf("coordinator waves %v, want %v", ops, want)
	}
}

// The refused begin rides the progress cursor, and only on the abort branch.
func TestDurableDistributedStateCursorCarriesRefusedBegin(t *testing.T) {
	state := durableDistributedState{conflict: true, refusedBegin: 1 << 60}
	reopened, err := openDurableDistributedState(appendDurableDistributedState(nil, state))
	if err != nil || reopened != state {
		t.Fatalf("reopened=%+v err=%v", reopened, err)
	}
	for _, bad := range []durableDistributedState{
		{refusedBegin: 1},
		{conflict: true, branch: durableDistributedCommitted, refusedBegin: 1},
		{conflict: true, refusedBegin: -1},
	} {
		if _, err := openDurableDistributedState(appendDurableDistributedState(nil, bad)); err == nil {
			t.Fatalf("cursor %+v opened", bad)
		}
	}
}

// TestDurableRequestRunnerBeginRefusedAtFloorResumesFromEveryWave interrupts
// the floor-refused request before each of its waves in turn, including
// right after the first participant prepares, and resumes it from the
// progress cursor alone. Every resume reaches the same aborted terminal,
// which keeps the reclaimed refusal so the statement is re-planned.
func TestDurableRequestRunnerBeginRefusedAtFloorResumesFromEveryWave(t *testing.T) {
	for stopAt := uint64(1); stopAt < 11; stopAt++ {
		execution := typedExecutionFixture(t)
		execution.Recipe.Contract.CommitFinalWaveCount, execution.Recipe.Contract.AbortFinalWaveCount = 8, 11
		commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
		execution.Recipe.Contract.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.CommitTransitionTag, commitCursor))
		execution.Recipe.Contract.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(execution.Recipe.Contract.AbortTransitionTag, abortCursor))
		_, head, route := lifecycleRunnerFixture(t)
		execution, release := bindTypedExecutionPin(t, execution, route)
		head.NextStepOrdinal, head.Revision = 0, 1
		ledger := &distributedRunnerLedger{head: head}
		waves := &distributedRunnerWaves{ledger: ledger, beginFloor: time.Now().Add(time.Hour).UnixNano(), stopAt: stopAt}
		terminal := &distributedRunnerTerminal{}
		authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
		runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = runner.RunTyped(t.Context(), execution); !errors.Is(err, errLifecycleRunnerFault) {
			t.Fatalf("stop %d: interrupted drive err=%v", stopAt, err)
		}
		if ledger.head.NextStepOrdinal != stopAt {
			t.Fatalf("stop %d: interrupted at ordinal %d", stopAt, ledger.head.NextStepOrdinal)
		}
		result, err := runner.RunTyped(t.Context(), execution)
		if err != nil {
			t.Fatalf("stop %d: resumed drive: %v", stopAt, err)
		}
		if terminal.plan.Outcome != requestledger.OutcomeAborted || terminal.plan.AffectedRowsValid ||
			result.AbortRefusal != replicatedstate.ResultTransactionReclaimed || ledger.head.NextStepOrdinal != 11 {
			t.Fatalf("stop %d: terminal=%+v waves=%d refusal=%d", stopAt, terminal.plan, ledger.head.NextStepOrdinal, result.AbortRefusal)
		}
	}
}
