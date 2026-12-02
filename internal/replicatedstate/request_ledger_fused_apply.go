package replicatedstate

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

// planRequestLedgerFused applies a fused lifecycle command as the exact
// sequence of commands it replaces, each through its own apply function and
// against the rows the previous step left. A step that does not apply leaves
// nothing: the command reports one CAS loss against the original rows. Rows a
// later step rewrites keep only their last write, so the durable result is
// the result of the sequence.
func planRequestLedgerFused(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
	snapshot pointSnapshot,
) (requestLedgerCommandPlan, error) {
	steps, ok := command.FusedSteps()
	if !ok || len(steps) == 0 {
		return plan, ErrStateCorrupt
	}
	if replay, done := requestLedgerFusedReplay(plan, command, rows); done {
		return replay, nil
	}
	start := plan
	current := rows
	for index, step := range steps {
		var err error
		switch step.Operation {
		case requestledger.OperationBeginPayloadBuild:
			plan, err = planRequestLedgerBeginPayload(plan, step, current)
		case requestledger.OperationStagePayloadChunk:
			plan, err = planRequestLedgerStagePayload(plan, step, current, snapshot)
		case requestledger.OperationSealPayload:
			plan, err = planRequestLedgerSealPayload(plan, step, current)
		case requestledger.OperationRecordRoutePinReleased:
			plan, err = planRequestLedgerRoutePin(plan, step, current)
		case requestledger.OperationCleanupPayload:
			plan, err = planRequestLedgerCleanupPayload(plan, step, current, snapshot)
		default:
			return start, ErrStateCorrupt
		}
		if err != nil {
			return start, err
		}
		if plan.completion.ResultCode != ResultApplied || plan.completion.ExactDuplicate {
			// A first step that refuses reports its own refusal. A step that
			// only replays an earlier write, or a later step that does not
			// apply, means the fused command does not match the durable state.
			if index == 0 && plan.completion.ResultCode != ResultApplied {
				refused := start
				refused.completion = plan.completion
				return refused, nil
			}
			return witnessedRequestLedgerConflict(start, rows.head.Revision, rows.head.Phase, rows.headRaw), nil
		}
		if current, err = requestLedgerRowsAfterStep(current, step); err != nil {
			return start, err
		}
	}
	plan.rows = requestLedgerLastWrites(plan.rows)
	return plan, nil
}

// requestLedgerFusedReplay recognizes an exact replay of a fused command
// whose effects are already durable, and returns the completion its last step
// reported.
func requestLedgerFusedReplay(
	plan requestLedgerCommandPlan,
	command requestledger.CommandView,
	rows requestLedgerRows,
) (requestLedgerCommandPlan, bool) {
	if single, ok := command.SinglePayload(); ok {
		sealedRaw, err := requestledger.AppendPayloadBuild(nil, single.Sealed)
		if err == nil && rows.payloadBuildFound && rows.payloadBuild.Revision == command.Revision &&
			bytes.Equal(rows.payloadBuildRaw, sealedRaw) {
			return witnessedRequestLedgerApplied(plan, rows.payloadBuild.Revision, rows.head.Phase, rows.payloadBuildRaw, true), true
		}
		return plan, false
	}
	if fused, ok := command.ReleaseCleanup(); ok {
		if rows.head.Revision == command.Revision && rows.routePinFound &&
			bytes.Equal(rows.routePinRaw, fused.RouteRaw) {
			return witnessedRequestLedgerApplied(plan, rows.head.Revision, rows.head.Phase, rows.headRaw, true), true
		}
	}
	return plan, false
}

// requestLedgerRowsAfterStep returns rows as the step's apply left them.
func requestLedgerRowsAfterStep(rows requestLedgerRows, step requestledger.CommandView) (requestLedgerRows, error) {
	switch step.Operation {
	case requestledger.OperationBeginPayloadBuild, requestledger.OperationSealPayload:
		build, _ := step.PayloadBuild()
		rows.payloadBuild, rows.payloadBuildRaw, rows.payloadBuildFound = build, step.Payload, true
	case requestledger.OperationStagePayloadChunk:
		chunk, _ := step.PayloadChunk()
		next, err := requestledger.AdvancePayloadBuild(rows.payloadBuild, chunk, step.Revision)
		if err != nil {
			return rows, ErrStateCorrupt
		}
		raw, err := requestledger.AppendPayloadBuild(nil, next)
		if err != nil {
			return rows, ErrStateCorrupt
		}
		rows.payloadBuild, rows.payloadBuildRaw = next, raw
	case requestledger.OperationRecordRoutePinReleased:
		route, _ := step.RoutePin()
		next, err := requestledger.MarkRoutePinReleased(rows.head, route, step.Revision)
		if err != nil {
			return rows, ErrStateCorrupt
		}
		raw, err := requestledger.AppendHead(nil, next)
		if err != nil {
			return rows, ErrStateCorrupt
		}
		rows.routePin, rows.routePinRaw, rows.routePinFound = route, step.Payload, true
		rows.head, rows.headRaw = next, raw
	case requestledger.OperationCleanupPayload:
		// The last step of its sequence: nothing reads these rows again.
	default:
		return rows, ErrStateCorrupt
	}
	return rows, nil
}

// requestLedgerLastWrites keeps, for every key a plan writes more than once,
// only its last write, in the order of those last writes.
func requestLedgerLastWrites(mutations []transactionRowMutation) []transactionRowMutation {
	last := make(map[string]int, len(mutations))
	for index := range mutations {
		last[string(mutations[index].key)] = index
	}
	if len(last) == len(mutations) {
		return mutations
	}
	kept := mutations[:0:0]
	for index := range mutations {
		if last[string(mutations[index].key)] == index {
			kept = append(kept, mutations[index])
		}
	}
	return kept
}
