package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// The authenticated pending reservation selects a fixed packing for replay.
// Older plans and large commands keep their one-step layout.
func participantWidth(contract DurableRequestExecutionContract) uint64 {
	if contract.MaxPendingWaveBytes == requestledger.TwoStepPendingWaveRecordBytes {
		return 2
	}
	return 1
}
func validParticipantBound(single uint64, c DurableRequestExecutionContract) bool {
	width := participantWidth(c)
	return (width == 1 || single <= requestledger.MaxPlanPageBytes/2) && single*width == c.MaxActivePayloadBytes
}
func participantWaveCounts(manifest, n uint64, c DurableRequestExecutionContract) (uint64, uint64) {
	width := participantWidth(c)
	// Coordinator prepares during manifest begin. Decision and retirement
	// each take a wave. Abort fencing stays serial with each release.
	base := manifest + (n+width-2)/width + 2
	return base + (n+width-1)/width, base + 2*n
}

type firstParticipant struct {
	logical DurableRequestLogicalTarget
	control distributedtxn.ReplicatedCommand
}

func (p *durableDistributedProgress) pairFirst(index, n uint64) bool {
	return participantWidth(p.execution.Recipe.Contract) == 2 && index%2 == 0 && index+1 < n
}
func (p *durableDistributedProgress) holdFirst(logical DurableRequestLogicalTarget, control distributedtxn.ReplicatedCommand) {
	logical = cloneDurableLogicalTarget(logical)
	if control.Operation == distributedtxn.ReplicatedStagePrepareTarget {
		control.Target.IntentScopes = logical.IntentScopes
	}
	p.first = &firstParticipant{logical: logical, control: control}
}

// Both exact proposals are sealed together. No proposal is sent until the
// ledger contains both authenticated references in the same pending row.
func (r *DurableRequestLifecycleRunner) runParticipantPair(ctx context.Context, w DurableRequestWave, key requestledger.Digest) (DurableRequestWaveResult, error) {
	first := w.first
	if _, err := r.resolveWave(ctx, *first); err != nil {
		return DurableRequestWaveResult{}, err
	}
	targets := append(append(make([]byte, 0, len(first.Target)+len(w.Target)), first.Target...), w.Target...)
	cmds := append(append(make([]byte, 0, len(first.Command)+len(w.Command)), first.Command...), w.Command...)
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
	off := 0
	for _, item := range []*DurableRequestWave{first, &w} {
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
		if item != first {
			item.Step.TargetOffset = uint64(len(first.Target))
		}
		item.Settle = w.Settle
		if _, err = validateDurableRequestWave(*item); err != nil {
			return DurableRequestWaveResult{}, err
		}
		off += len(raw)
	}
	return r.runPinlessWave(ctx, w, key)
}

func (w *DurableRequestWave) steps() []requestledger.StepRef {
	if w.first == nil {
		return []requestledger.StepRef{w.Step}
	}
	return []requestledger.StepRef{w.first.Step, w.Step}
}

// Use the same nonblocking helpers as interactive transactions. If all
// helpers are occupied, both calls run on the caller. Cache the bound
// callback and clear every borrowed slice and authority before reuse.
type proposalPair struct {
	visit    func(int)
	ctx      context.Context
	proposer durableRequestWaveProposer
	routes   [2]ReplicatedRoute
	commands [2][]byte
	results  [2]ReplicatedResult
	errs     [2]error
}

func (p *proposalPair) propose(i int) {
	p.results[i], p.errs[i] = p.proposer.Propose(p.ctx, p.routes[i], p.commands[i])
}

var proposalPairs = sync.Pool{New: func() any {
	p := new(proposalPair)
	p.visit = p.propose
	return p
}}

// Join both calls even on transport errors. A retry replays the pending
// pair, and settlement always folds votes in recipe order.
func proposeParticipantPair(ctx context.Context, p durableRequestWaveProposer, a, b ReplicatedRoute, first, second []byte) (ReplicatedResult, ReplicatedResult, error) {
	leave := enterSharedContext(ctx)
	pair := proposalPairs.Get().(*proposalPair)
	pair.ctx, pair.proposer = ctx, p
	pair.routes = [2]ReplicatedRoute{a, b}
	pair.commands = [2][]byte{first, second}
	distributedtxn.VisitParticipants(2, pair.visit)
	leave()
	left, right, err := pair.results[0], pair.results[1], pair.errs[0]
	if err == nil {
		err = pair.errs[1]
	}
	*pair = proposalPair{visit: pair.visit}
	proposalPairs.Put(pair)
	return left, right, err
}
