package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

const maxParticipantWidth = 4

var participantReservations = [...]uint64{0, requestledger.SingleStepPendingWaveRecordBytes, requestledger.TwoStepPendingWaveRecordBytes, requestledger.ThreeStepPendingWaveRecordBytes, requestledger.FourStepPendingWaveRecordBytes}

// The authenticated pending reservation selects a fixed packing for replay.
// Older plans retain their original one- or two-step layout.
func participantWidth(contract DurableRequestExecutionContract) uint64 {
	for width := uint64(2); width <= maxParticipantWidth; width++ {
		if contract.MaxPendingWaveBytes == participantReservations[width] {
			return width
		}
	}
	return 1
}
func validParticipantBound(single uint64, c DurableRequestExecutionContract) bool {
	width := participantWidth(c)
	return (width == 1 || single <= requestledger.MaxPlanPageBytes/width) && single*width == c.MaxActivePayloadBytes
}
func participantWaveCounts(manifest, n uint64, c DurableRequestExecutionContract) (uint64, uint64) {
	width := participantWidth(c)
	// Coordinator prepares during manifest begin. Decision and retirement
	// each take a wave. Abort fencing stays serial with each release.
	base := manifest + (n+width-2)/width + 2
	return base + (n+width-1)/width, base + 2*n
}

type heldParticipant struct {
	logical DurableRequestLogicalTarget
	control distributedtxn.ReplicatedCommand
}

func (p *durableDistributedProgress) holdForBatch(index, n uint64) bool {
	return index+1 < n && (index+1)%participantWidth(p.execution.Recipe.Contract) != 0
}
func (p *durableDistributedProgress) holdParticipant(logical DurableRequestLogicalTarget, control distributedtxn.ReplicatedCommand) {
	logical = cloneDurableLogicalTarget(logical)
	if control.Operation == distributedtxn.ReplicatedStagePrepareTarget {
		control.Target.IntentScopes = logical.IntentScopes
	}
	if p.held == nil {
		p.held = make([]heldParticipant, 0, participantWidth(p.execution.Recipe.Contract)-1)
	}
	p.held = append(p.held, heldParticipant{logical: logical, control: control})
}

// No proposal is sent until the ledger contains the authenticated references
// for every command in this wave in the same pending row.
func (r *DurableRequestLifecycleRunner) runParticipantBatch(ctx context.Context, w DurableRequestWave, key requestledger.Digest) (DurableRequestWaveResult, error) {
	if len(w.prior) >= maxParticipantWidth {
		return DurableRequestWaveResult{}, ErrDurableRequestBound
	}
	var items [maxParticipantWidth]*DurableRequestWave
	n := len(w.prior) + 1
	items[n-1] = &w
	targetBytes, commandBytes := len(w.Target), len(w.Command)
	for i := range w.prior {
		item := &w.prior[i]
		if _, err := r.resolveWave(ctx, *item); err != nil {
			return DurableRequestWaveResult{}, err
		}
		items[i] = item
		targetBytes += len(item.Target)
		commandBytes += len(item.Command)
	}
	if targetBytes+commandBytes > requestledger.MaxPlanPageBytes {
		return DurableRequestWaveResult{}, ErrDurableRequestBound
	}
	buf := make([]byte, targetBytes+commandBytes)
	targets, cmds := buf[:0:targetBytes], buf[targetBytes:targetBytes]
	for _, item := range items[:n] {
		targets = append(targets, item.Target...)
		cmds = append(cmds, item.Command...)
	}
	var payload DurableRequestDynamicPayload
	var err error
	if stager, ok := r.payloads.(durableRequestObservedWaveStager); ok && w.Observation != nil {
		payload, err = stager.StageObserved(ctx, w.Home, w.Key, w.Ordinal, targets, cmds, w.CommandEpoch, w.Observation)
	} else {
		payload, err = r.payloads.Stage(ctx, w.Home, w.Key, w.Ordinal, targets, cmds, w.CommandEpoch)
	}
	if err != nil {
		return DurableRequestWaveResult{}, err
	}
	if !bytes.Equal(payload.Target, targets) || len(payload.Command) != len(cmds) {
		return DurableRequestWaveResult{}, ErrDurableRequestPayloadMismatch
	}
	off, targetOff := 0, 0
	for _, item := range items[:n] {
		raw := payload.Command[off : off+len(item.Command)]
		if !bytes.Equal(raw, item.Command) && !sameDurableRequestWaveIdentity(raw, item.Command) {
			return DurableRequestWaveResult{}, ErrDurableRequestPayloadMismatch
		}
		item.Build, item.Command = payload.Build, raw
		item.Step = requestledger.StepRef{
			TargetSource: requestledger.PayloadSourceDynamic, CommandSource: requestledger.PayloadSourceDynamic,
			TargetLength: uint64(len(item.Target)), CommandOffset: uint64(len(targets) + off),
			CommandLength: uint64(len(raw)), TargetDigest: sha256.Sum256(item.Target),
			CommandDigest: sha256.Sum256(raw),
		}
		item.Step.TargetOffset = uint64(targetOff)
		targetOff += len(item.Target)
		item.Settle = w.Settle
		if _, err = validateDurableRequestWave(*item); err != nil {
			return DurableRequestWaveResult{}, err
		}
		off += len(raw)
	}
	return r.runPinlessWave(ctx, w, key)
}

func (w *DurableRequestWave) steps() []requestledger.StepRef {
	steps := make([]requestledger.StepRef, len(w.prior)+1)
	for i := range w.prior {
		steps[i] = w.prior[i].Step
	}
	steps[len(w.prior)] = w.Step
	return steps
}

// Use the same nonblocking helpers as interactive transactions. If all
// helpers are occupied, both calls run on the caller. Cache the bound
// callback and clear every borrowed slice and authority before reuse.
type proposalBatch struct {
	visit    func(int)
	ctx      context.Context
	proposer durableRequestWaveProposer
	routes   [maxParticipantWidth]ReplicatedRoute
	commands [maxParticipantWidth][]byte
	results  [maxParticipantWidth]ReplicatedResult
	errs     [maxParticipantWidth]error
}

func (p *proposalBatch) propose(i int) {
	p.results[i], p.errs[i] = p.proposer.Propose(p.ctx, p.routes[i], p.commands[i])
}

var proposalBatches = memlife.NewPool(func() *proposalBatch {
	p := new(proposalBatch)
	p.visit = p.propose
	return p
}, nil)

func (b *proposalBatch) release() {
	*b = proposalBatch{visit: b.visit}
	proposalBatches.Put(b)
}

// Join every proposal, even on transport errors. The caller settles results
// in recipe order and replays the pending batch if any proposal failed.
func (b *proposalBatch) run(ctx context.Context, p durableRequestWaveProposer, n int) error {
	b.ctx, b.proposer = ctx, p
	distributedtxn.VisitParticipants(ctx, n, b.visit)
	for _, err := range b.errs[:n] {
		if err != nil {
			return err
		}
	}
	return nil
}
