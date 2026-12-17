package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

type pairBarrier struct {
	*lifecycleRunnerProposer
	ledger *lifecycleRunnerLedger
	ready  chan struct{}
	calls  atomic.Int32
	width  int32
}

func (p *pairBarrier) Propose(ctx context.Context, _ ReplicatedRoute, cmd []byte) (ReplicatedResult, error) {
	if len(p.ledger.pending.Steps) != int(p.width) {
		return ReplicatedResult{}, ErrDurableRequestConflict
	}
	n := p.calls.Add(1)
	if n%p.width == 0 {
		close(p.ready)
	}
	select {
	case <-p.ready:
	case <-ctx.Done():
		return ReplicatedResult{}, ctx.Err()
	}
	if n == 1 {
		return ReplicatedResult{}, errLifecycleRunnerFault
	}
	v, err := replication.OpenCommand(cmd)
	if err != nil {
		return ReplicatedResult{}, err
	}
	return ReplicatedResult{Outcome: raftserve.Outcome{Code: raftserve.OutcomeCompletion, AppliedIndex: 11}, Completion: lifecycleRunnerCompletion(p.t, v)}, nil
}

type pairPayloads struct {
	store  *DurableRequestDynamicPayloadStore
	ledger *lifecycleRunnerLedger
}

func (p pairPayloads) Stage(ctx context.Context, h DurableRequestLedgerHome, k requestledger.RequestKey, ordinal uint64, target, cmd []byte, epoch uint64) (DurableRequestDynamicPayload, error) {
	payload, err := p.store.Stage(ctx, h, k, ordinal, target, cmd, epoch)
	p.ledger.build = payload.Build
	return payload, err
}

func TestDurableRequestPairAdmissionAndReplay(t *testing.T) {
	for width := int32(2); width <= 4; width++ {
		w, h, route := lifecycleRunnerFixture(t)
		events := &lifecycleRunnerEvents{}
		ledger := &lifecycleRunnerLedger{head: h, events: events}
		proposer := &pairBarrier{lifecycleRunnerProposer: &lifecycleRunnerProposer{t: t, events: events}, ledger: ledger, width: width, ready: make(chan struct{})}
		r, err := newDurableRequestLifecycleRunner(ledger, &lifecycleRunnerResolver{route: route, events: events}, proposer)
		if err != nil {
			t.Fatal(err)
		}
		store, err := NewDurableRequestDynamicPayloadStore(&dynamicPayloadLedger{head: h, chunks: make(map[uint64]requestledger.PayloadChunkRecord)})
		if err != nil {
			t.Fatal(err)
		}
		r.payloads = pairPayloads{store, ledger}
		w.Step = requestledger.StepRef{}
		w.Cursor = nil
		w.Transition = 0
		settled := 0
		w.Settle = func([]byte, []byte) (uint32, []byte, error) { settled++; return 9, []byte("next"), nil }
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		w.prior = make([]DurableRequestWave, width-1)
		for i := range w.prior {
			w.prior[i] = w
			w.prior[i].prior = nil
		}
		if _, err = r.RunStagedWave(ctx, w); !errors.Is(err, errLifecycleRunnerFault) || ledger.head.NextStepOrdinal != 0 || settled != 0 || proposer.calls.Load() != width {
			t.Fatalf("fault=%v calls=%d settled=%d", err, proposer.calls.Load(), settled)
		}
		proposer.ready = make(chan struct{})
		if _, err = r.RunStagedWave(ctx, w); err != nil || ledger.head.NextStepOrdinal != 1 || settled != int(width) || proposer.calls.Load() != 2*width {
			t.Fatalf("replay=%v calls=%d settled=%d", err, proposer.calls.Load(), settled)
		}
		// Another controller already advanced between our initial head read
		// and proposal admission. Do not treat the last receipt as all votes.
		if _, err := r.runPinlessWave(ctx, w, h.KeyDigest); !errors.Is(err, ErrDurableRequestConflict) || settled != int(width) || proposer.calls.Load() != 2*width {
			t.Fatalf("advanced pair=%v calls=%d settled=%d", err, proposer.calls.Load(), settled)
		}
	}

}

type delayedProposer struct{}

func (delayedProposer) Propose(context.Context, ReplicatedRoute, []byte) (ReplicatedResult, error) {
	time.Sleep(time.Millisecond)
	return ReplicatedResult{}, nil
}
func BenchmarkParticipantProposalPair(b *testing.B) {
	ctx := b.Context()
	var route ReplicatedRoute
	var p delayedProposer
	for _, width := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("width%d", width), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for i := 0; i < 4; i += width {
					if width == 1 {
						p.Propose(ctx, route, nil)
						continue
					}
					batch := proposalBatches.Get().(*proposalBatch)
					if err := batch.run(ctx, p, width); err != nil {
						b.Fatal(err)
					}
					batch.release()
				}
			}
		})
	}
}

type pairedRunnerWaves struct {
	*distributedRunnerWaves
	pairs int
}

func (p *pairedRunnerWaves) RunStagedWave(ctx context.Context, w DurableRequestWave) (DurableRequestWaveResult, error) {
	if len(w.prior) > 0 {
		p.pairs++
	}
	for _, first := range w.prior {
		first.Settle = w.Settle
		if first.LogicalTarget.Group == w.LogicalTarget.Group {
			return DurableRequestWaveResult{}, ErrDurableRequestConflict
		}
		if _, err := p.distributedRunnerWaves.RunStagedWave(ctx, first); err != nil {
			return DurableRequestWaveResult{}, err
		}
	}
	return p.distributedRunnerWaves.RunStagedWave(ctx, w)
}

func TestDurableRequestPairCommitAndAbort(t *testing.T) {
	for _, n := range []int{3, 4, 5, 6, 7, 8, 9} {
		for _, abort := range []bool{false, true} {
			execution := typedExecutionFixtureCount(t, n)
			c := &execution.Recipe.Contract
			c.MaxPendingWaveBytes = requestledger.TwoStepPendingWaveRecordBytes
			width := 2
			if n > 3 {
				width = 4
				c.MaxPendingWaveBytes = requestledger.FourStepPendingWaveRecordBytes
			}
			prep := (n + width - 2) / width
			releaseCount := (n + width - 1) / width
			c.CommitFinalWaveCount, c.AbortFinalWaveCount = uint64(3+prep+releaseCount), uint64(3+prep+2*n)
			multi := func(total int) int { return total/width + min(1, (total%width)/2) }
			commitCursor, abortCursor := []byte("terminal-commit"), []byte("terminal-abort")
			c.CommitTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(c.CommitTransitionTag, commitCursor))
			c.AbortTerminalStateDigest = replication.Digest(requestledger.NextStateDigest(c.AbortTransitionTag, abortCursor))
			_, head, route := lifecycleRunnerFixture(t)
			execution, release := bindTypedExecutionPin(t, execution, route)
			ledger := &distributedRunnerLedger{head: head}
			waves := &pairedRunnerWaves{distributedRunnerWaves: &distributedRunnerWaves{ledger: ledger, prepareConflict: abort}}
			terminal := &distributedRunnerTerminal{}
			authority := DurableRequestTerminalAuthority{CommitCursor: commitCursor, AbortCursor: abortCursor, AckToken: requestledger.AckToken{1}, Release: release}
			runner, err := newDurableRequestDistributedRunner(ledger, distributedRunnerResolver{base: route}, waves, distributedRunnerPayloads{}, terminal, distributedRunnerAuthority{value: authority})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = runner.RunTyped(t.Context(), execution); err != nil {
				t.Fatal(err)
			}
			if abort {
				if terminal.plan.Outcome != requestledger.OutcomeAborted || ledger.head.NextStepOrdinal != c.AbortFinalWaveCount || waves.pairs != multi(n-1) {
					t.Fatal("failed paired rejection")
				}
			} else if terminal.plan.AffectedRows != int64(n) || ledger.head.NextStepOrdinal != c.CommitFinalWaveCount || waves.pairs != multi(n-1)+multi(n) {
				t.Fatalf("rows=%d ordinal=%d pairs=%d", terminal.plan.AffectedRows, ledger.head.NextStepOrdinal, waves.pairs)
			}
		}
	}

}
func TestDurableRequestPairPendingCoversBothVotes(t *testing.T) {
	var recipe DurableRequestRecipe
	recipe.Identity.CoordinatorOrdinal = 1
	recipe.TargetCount = 4
	recipe.Contract.MaxPendingWaveBytes = requestledger.TwoStepPendingWaveRecordBytes
	commit, abort := participantWaveCounts(1, recipe.TargetCount, recipe.Contract)
	recipe.Contract.AbortFinalWaveCount = abort
	recipe.KeyDigest[0] = 1
	recipe.RequestDigest[0] = 2
	cut := durableRequestWaveReadCut{Applied: 3, Head: requestledger.HeadRecord{
		Phase: requestledger.PhaseSealed, KeyDigest: requestledger.Digest{1}, RequestDigest: requestledger.Digest{2},
		FinalWaveCount: commit, AbortFinalWaveCount: abort, NextStepOrdinal: 1}}
	cut.Pending.Revision = 1
	for ordinal := range uint32(4) {
		if prepareNeverAdmitted(recipe, cut, ordinal) != (ordinal == 3) {
			t.Fatalf("incorrect pending proof for target %d", ordinal)
		}
	}
}
