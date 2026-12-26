package replicatedstate

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"math"
)

func (m *Machine) planCommand(
	command replication.CommandView,
	applied uint64,
	state State,
	systemSnapshot, userSnapshot pointSnapshot,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	var relations relationPointSnapshots
	relations.count = 1
	relations.values[0] = userSnapshot
	return m.planBundleCommand(
		command, applied, state.CommitClock.Next(), state, systemSnapshot, relations, scratch,
	)
}

// clock is the commit clock after the applying entry; only execution-pin
// commands consult it.
func (m *Machine) planBundleCommand(
	command replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	systemSnapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	plan, err := m.planBundleCommandUnaccounted(command, applied, clock, state, systemSnapshot, relationSnapshots, scratch)
	if err != nil {
		return plan, err
	}
	return accountSessionFencePlan(state, systemSnapshot, plan)
}

func (m *Machine) planBundleCommandUnaccounted(
	command replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	systemSnapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	scratch.begin()
	m.canonicalMutations.begin(command, nil)
	plan := commandPlan{command: command, dataChainDigest: state.DataChainDigest}
	plan.authorityDigest = sessionAuthorityIdentityKey(command.AuthorityClass, command.Tenant, command.ClientID)
	plan.authorityKey = AuthorityBindingStorageKey(plan.authorityDigest)
	bound, authorityFound, err := authorityBindingAt(
		systemSnapshot, plan.authorityKey, scratch,
	)
	if err != nil {
		return commandPlan{}, err
	}
	if authorityFound && (bound.Digest != plan.authorityDigest ||
		!bytes.Equal(bound.Tenant, command.Tenant) || bound.ClientID != command.ClientID ||
		bound.AuthorityClass != command.AuthorityClass) {
		plan.sessionDigest = plan.authorityDigest
		plan.conflict = true
		return plan, nil
	}
	if !authorityFound {
		if err := ensureNoAuthoritySessionRowsScratch(
			systemSnapshot, command.Tenant, command.ClientID, m.options.RetryWindow, scratch, command.AuthorityClass,
		); err != nil {
			return commandPlan{}, err
		}
	}
	plan.sessionDigest = SessionKey(command.AuthorityClass, command.Tenant, command.ClientID)
	plan.sessionKey = SessionStorageKey(plan.sessionDigest)
	session, found, err := sessionAt(systemSnapshot, plan.sessionKey, scratch)
	if err != nil {
		return commandPlan{}, err
	}
	if found && (session.Digest != plan.sessionDigest ||
		!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID) {
		return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
	}
	if found && session.AuthorityClass != command.AuthorityClass {
		plan.conflict = true
		return plan, nil
	}
	if command.Kind() == replication.CommandSessionOpen {
		plan, err = m.planSessionOpen(
			command, applied, clock, state, systemSnapshot, plan, session, found, scratch,
		)
		if err != nil || plan.resultCode != ResultSessionOpened || authorityFound {
			return plan, err
		}
		plan.authorityRecord, err = scratch.appendAuthorityBinding(
			command.Tenant, command.ClientID, command.AuthorityClass,
		)
		if err != nil {
			return commandPlan{}, err
		}
		plan.writeAuthority, plan.newAuthority = true, true
		return plan, nil
	}
	if command.Kind() == replication.CommandSessionRelease {
		return m.planSessionRelease(command, state, systemSnapshot, plan, session, found)
	}
	logicalDigest := LogicalCommandDigest(command)

	var next SessionRecord
	if !found {
		if err := ensureNoSessionSlots(
			systemSnapshot, plan.sessionDigest, m.options.RetryWindow,
		); err != nil {
			return commandPlan{}, err
		}
		if command.ClientEpoch <= state.SessionEpochHighWater {
			plan.refusal = ErrRetryRetired
		} else {
			plan.refusal = ErrSessionEpoch
		}
		return plan, nil
	} else {
		if session.Digest != plan.sessionDigest ||
			!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID {
			return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
		}
		if session.RetryWindow != m.options.RetryWindow {
			return commandPlan{}, fmt.Errorf("%w: retry-window mismatch", ErrSessionCorrupt)
		}
		switch {
		case command.ClientEpoch < session.ClientEpoch:
			plan.refusal = ErrRetryRetired
			return plan, nil
		case command.ClientEpoch > session.ClientEpoch:
			plan.refusal = ErrSessionEpoch
			return plan, nil
		default:
			if command.ClientSequence <= session.HighSequence {
				if command.ClientSequence <= sessionRetryFloor(session) {
					plan.refusal = ErrRetryRetired
					return plan, nil
				}
				slot := uint16((command.ClientSequence - 1) % uint64(session.RetryWindow))
				plan.slotKey, err = SessionSlotStorageKey(plan.sessionDigest, slot)
				if err != nil {
					return commandPlan{}, err
				}
				existing, slotFound, slotErr := sessionSlotAt(
					systemSnapshot, plan.slotKey, scratch,
				)
				if slotErr != nil {
					return commandPlan{}, slotErr
				}
				if !slotFound || existing.SessionDigest != plan.sessionDigest ||
					existing.Slot != slot || existing.ClientEpoch != command.ClientEpoch ||
					existing.ClientSequence != command.ClientSequence {
					return commandPlan{}, fmt.Errorf("%w: retained slot mismatch", ErrSessionCorrupt)
				}
				if err := validateStoredSessionSlot(state, existing, sessionFenceLookup{snapshot: systemSnapshot}); err != nil {
					return commandPlan{}, err
				}
				if err := validateSessionSlotAgainstHeader(session, existing); err != nil {
					return commandPlan{}, err
				}
				if session.RetryHome != command.RetryHome ||
					existing.Fingerprint != command.Fingerprint ||
					existing.LogicalCommandDigest != logicalDigest {
					plan.conflict = true
					return plan, nil
				}
				plan.exactDuplicate = true
				if command.AckThrough > session.AckThrough {
					next = sessionRecord(session)
					next.AckThrough = command.AckThrough
					plan.sessionRecord, err = scratch.appendSessionRecord(next)
					if err != nil {
						return commandPlan{}, err
					}
					plan.writeSession = true
				}
				return plan, nil
			}
			if session.Status == SessionRetired {
				plan.refusal = ErrSessionRetired
				return plan, nil
			}
			if session.HighSequence == math.MaxUint64 ||
				command.ClientSequence != session.HighSequence+1 {
				plan.refusal = ErrSessionSequence
				return plan, nil
			}
			if command.AckThrough < session.AckThrough {
				plan.refusal = ErrSessionAck
				return plan, nil
			}
			if session.RetryHome != command.RetryHome {
				plan.conflict = true
				return plan, nil
			}
			next = sessionRecord(session)
		}
	}

	// Reserve the terminal uint64 value for retirement or revocation. An
	// ordinary command at this sequence could leave an active epoch with no
	// possible successor.
	if command.Kind() != replication.CommandSessionRetire &&
		command.Kind() != replication.CommandSessionRevoke &&
		command.ClientSequence == math.MaxUint64 {
		plan.refusal = ErrSessionSequence
		return plan, nil
	}
	switch command.Kind() {
	case replication.CommandSessionRetire:
		if command.AckThrough != next.HighSequence {
			plan.refusal = ErrSessionAck
			return plan, nil
		}
		if !m.mutableBindingMatchesState(command, state) {
			// The terminal sequence cannot retain a stale completion because that
			// would strand an active epoch at MaxUint64. Leave the session
			// unchanged so the same sequence can be proposed with refreshed
			// mutable fences. The Raft apply position still advances.
			if command.ClientSequence == math.MaxUint64 {
				plan.refusal = ErrStaleCommand
				return plan, nil
			}
			plan.resultCode = ResultStaleFence
		} else {
			plan.resultCode = ResultSessionRetired
		}
	case replication.CommandSessionRenew:
		// An execution session's deadline is the replicated lapse rule's
		// alone; a proposer can neither extend nor clear it.
		if command.AuthorityClass == replication.CommandAuthorityExecutionSession ||
			command.ExpectedDeadlineUnixNano != next.LeaseDeadlineUnixNano ||
			command.NextDeadlineUnixNano <= command.ExpectedDeadlineUnixNano {
			plan.refusal = ErrSessionLeaseDeadline
			return plan, nil
		}
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
		} else {
			plan.resultCode = ResultSessionRenewed
			next.LeaseDeadlineUnixNano = command.NextDeadlineUnixNano
		}
	case replication.CommandSessionRevoke:
		if command.AckThrough != next.HighSequence {
			plan.refusal = ErrSessionAck
			return plan, nil
		}
		if command.AuthorityClass == replication.CommandAuthorityExecutionSession ||
			command.ExpectedDeadlineUnixNano != next.LeaseDeadlineUnixNano {
			plan.refusal = ErrSessionLeaseDeadline
			return plan, nil
		}
		if !m.mutableBindingMatchesState(command, state) {
			if command.ClientSequence == math.MaxUint64 {
				plan.refusal = ErrStaleCommand
				return plan, nil
			}
			plan.resultCode = ResultStaleFence
		} else {
			plan.resultCode = ResultSessionRevoked
			next.LeaseDeadlineUnixNano = 0
		}
	case replication.CommandRouteGate:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		gateCommand, openErr := command.OpenRouteGate()
		if openErr != nil || m.routeGate == nil {
			return commandPlan{}, errors.Join(openErr, ErrStateCorrupt)
		}
		busy, err := m.refuseLedgerFreeze(gateCommand, command.AuthorityClass, state, systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
		if busy {
			plan.resultCode = ResultRouteGate
			plan.routeGateCommand = gateCommand
			plan.routeGateOutcome = routegate.Outcome{Reason: routegate.ReasonDrainBusy, Status: m.routeGate.Status()}
			break
		}
		outcome := m.routeGate.Preview(gateCommand)
		if outcome.Reason == routegate.ReasonInvalid {
			return commandPlan{}, ErrStateCorrupt
		}
		plan.resultCode = ResultRouteGate
		plan.routeGateCommand = gateCommand
		plan.routeGateApply = true
		plan.routeGateOutcome = outcome
		if outcome.Mutated {
			plan.routeGateRows, err = planRouteGateRows(m.routeGate, gateCommand, outcome)
			if err != nil {
				return commandPlan{}, err
			}
		}
	case replication.CommandSplitCaptureActivate:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		plan, err = m.planSplitCaptureActivation(plan, command, applied, state, systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
	case replication.CommandSplitCaptureRetire:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		plan, err = m.planSplitCaptureRetire(plan, command, state, systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
	default:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		retainedPrune := false
		if command.Kind() == replication.CommandRetainedPrune {
			proof, ok := command.RetainedPruneProof()
			binding := state.Binding
			if !ok || proof.RetainedRange != binding.OwnedRange ||
				proof.OwnershipEpoch != binding.OwnershipEpoch ||
				proof.RoutingVersion != binding.RoutingVersion ||
				proof.RouteGeneration != binding.RouteGeneration {
				plan.resultCode = ResultStaleFence
				break
			}
			retainedPrune = true
		}
		if command.Kind() == replication.CommandExecutionPin {
			var executionErr error
			plan, executionErr = m.planExecutionPinCommand(
				plan, command, applied, clock, state, systemSnapshot,
				next.LeaseDeadlineUnixNano == executionSessionHeldDeadline,
			)
			if executionErr != nil {
				return commandPlan{}, executionErr
			}
			break
		}
		if relationSnapshots.count != uint16(len(m.relations)) {
			return commandPlan{}, ErrInconsistentSnapshot
		}
		clear(m.bundlePlan)
		m.bundlePlan = m.bundlePlan[:0]
		clear(m.bundleRelations)
		m.bundleRelations = m.bundleRelations[:0]
		if command.IsCompactBatches() {
			m.rmbKeyArena = m.rmbKeyArena[:0]
			m.rmbValArena = m.rmbValArena[:0]
			m.rmbTimesArena = m.rmbTimesArena[:0]
			if need := command.MutationCount(); cap(m.rmbTimesArena) < need {
				m.rmbTimesArena = make([]hlc.StatementTimes, 0, need)
			}
		}
		plan.stagesRows = retainedPrune || command.MutationCount() != 0
		plan.resultCode = ResultApplied
		relationBatches := command.RelationBatches()
		for relationBatches.Next() {
			batch := relationBatches.Batch()
			var (
				blocked  bool
				blockErr error
			)
			if m.checkpointGroup == nil || state.TransactionIntentRows != 0 {
				if batch.IsCompact() {
					blocked, blockErr = m.transactionBatchBlockedCompact(systemSnapshot, batch)
				} else {
					blocked, blockErr = transactionBatchBlocked(systemSnapshot, batch)
				}
				if blockErr != nil {
					return commandPlan{}, blockErr
				}
				if blocked {
					plan.resultCode = ResultIntentBusy
					break
				}
			}
			ordinal := int(batch.Relation) - 1
			if ordinal < 0 || ordinal >= len(m.relations) {
				plan.resultCode = ResultUnknownRelation
				break
			}
			relation := &m.relations[ordinal]
			changes, affectedRows, code, planErr := m.planMutations(
				relation, batch, relationSnapshots.values[ordinal], scratch, retainedPrune,
			)
			if planErr != nil {
				return commandPlan{}, planErr
			}
			if code != ResultApplied {
				plan.resultCode = code
				if scratch != nil && scratch.hasRefusal {
					plan.refusalDetail = scratch.refusal
					plan.hasRefusalDetail = true
				} else if scratch == nil && m.hasLastRefusal {
					plan.refusalDetail = m.lastRefusal
					plan.hasRefusalDetail = true
				}
				break
			}
			if relation.kind == RelationJSON {
				nextAffectedRows, affectedErr := addMutationAffectedRows(
					plan.affectedRows, affectedRows,
				)
				if affectedErr != nil {
					return commandPlan{}, affectedErr
				}
				plan.affectedRows = nextAffectedRows
			}
			if len(changes) == 0 {
				continue
			}
			start := len(m.bundlePlan)
			m.bundlePlan = append(m.bundlePlan, changes...)
			m.bundleRelations = append(m.bundleRelations, plannedRelationChanges{
				ordinal: uint16(ordinal), start: uint32(start), end: uint32(len(m.bundlePlan)),
			})
			var descriptors []mutationValueDescriptor
			if scratch != nil {
				descriptors = scratch.descriptors
			}
			plan.dataChainDigest, planErr = dataChainTransitionDigest(
				m.dataChainHash, plan.dataChainDigest, relation.contract,
				m.bundlePlan[start:], descriptors,
			)
			if planErr != nil {
				return commandPlan{}, planErr
			}
		}
		if plan.resultCode == ResultApplied {
			plan.changes = m.bundlePlan
			plan.relations = m.bundleRelations
		} else {
			clear(m.bundlePlan)
			m.bundlePlan = m.bundlePlan[:0]
			clear(m.bundleRelations)
			m.bundleRelations = m.bundleRelations[:0]
			plan.dataChainDigest = state.DataChainDigest
			plan.affectedRows = 0
		}
	}

	slot := uint16((command.ClientSequence - 1) % uint64(next.RetryWindow))
	plan.slotKey, err = SessionSlotStorageKey(plan.sessionDigest, slot)
	if err != nil {
		return commandPlan{}, err
	}
	if slot >= next.PhysicalSlotCount {
		if slot != next.PhysicalSlotCount {
			return commandPlan{}, fmt.Errorf("%w: noncontiguous physical slot", ErrSessionCorrupt)
		}
		next.PhysicalSlotCount++
		plan.newPhysicalSlot = true
	}
	// A stale route-gate command has a normal stale-fence completion, not a
	// gate outcome. Encoding its zero outcome would turn a deterministic
	// refusal into session corruption during admission and WAL replay.
	if plan.resultCode == ResultRouteGate {
		plan.routeGateResultKey, err = routeGateResultStorageKey(plan.sessionDigest, slot)
		if err != nil {
			return commandPlan{}, err
		}
		plan.routeGateResult, err = appendRouteGateResult(plan.routeGateResult[:0], routeGateResultRecord{
			SessionDigest: plan.sessionDigest, Slot: slot,
			ClientEpoch: command.ClientEpoch, ClientSequence: command.ClientSequence,
			Outcome: plan.routeGateOutcome,
		})
		if err != nil {
			return commandPlan{}, err
		}
	}
	next.HighSequence = command.ClientSequence
	next.AckThrough = command.AckThrough
	if plan.holdsExecutionPin && next.LeaseDeadlineUnixNano != executionSessionHeldDeadline {
		// The session now holds a pin: its lifetime is the pin's, and it no
		// longer lapses on the clock.
		lapse := executionSessionLapseKey(next.LeaseDeadlineUnixNano, plan.sessionDigest)
		plan.systemRows = append(plan.systemRows, newTransactionDelete(bytes.Clone(lapse[:])))
		plan.lapseRows = -1
		next.LeaseDeadlineUnixNano = executionSessionHeldDeadline
	}
	if isSessionTerminalResult(plan.resultCode) {
		next.Status = SessionRetired
	}
	plan.sessionRecord, err = scratch.appendSessionRecord(next)
	if err != nil {
		return commandPlan{}, err
	}
	plan.slotRecord, err = scratch.appendSessionSlot(SessionSlot{
		Slot:                   slot,
		AuthorityClass:         command.AuthorityClass,
		SessionDigest:          plan.sessionDigest,
		ClientEpoch:            command.ClientEpoch,
		ClientSequence:         command.ClientSequence,
		AppliedSequence:        applied,
		Fingerprint:            command.Fingerprint,
		LogicalCommandDigest:   logicalDigest,
		ResultCode:             plan.resultCode,
		AffectedRows:           plan.affectedRows,
		ReplicaSetVersion:      command.ReplicaSetVersion,
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch,
		RoutingVersion:         command.RoutingVersion,
		RouteGeneration:        command.RouteGeneration,
	})
	if err != nil {
		return commandPlan{}, err
	}
	plan.writeSession, plan.writeSlot = true, true
	return plan, nil
}

// planSessionOpen is the only path that creates or advances a client session.
// The command deliberately carries epoch zero: ordered apply assigns the Raft
// index as the globally unique shard-local epoch, so concurrent opens never
// race on a caller-guessed H+1 token. Opening contains no user mutations; an
// old open retried after reclamation can therefore create only an empty session.
func (m *Machine) planSessionOpen(
	command replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	systemSnapshot pointSnapshot,
	plan commandPlan,
	session SessionView,
	found bool,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	logicalDigest := LogicalCommandDigest(command)
	if found {
		if session.Digest != plan.sessionDigest ||
			!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID {
			return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
		}
		if session.RetryWindow != m.options.RetryWindow || session.PhysicalSlotCount == 0 {
			return commandPlan{}, fmt.Errorf("%w: open session header", ErrSessionCorrupt)
		}
		openKey, err := SessionSlotStorageKey(plan.sessionDigest, 0)
		if err != nil {
			return commandPlan{}, err
		}
		record, slotFound, err := sessionSlotAt(systemSnapshot, openKey, scratch)
		if err != nil {
			return commandPlan{}, err
		}
		if !slotFound || record.SessionDigest != plan.sessionDigest || record.Slot != 0 ||
			record.ClientEpoch != session.ClientEpoch {
			return commandPlan{}, fmt.Errorf("%w: opening slot mismatch", ErrSessionCorrupt)
		}
		if err := validateStoredSessionSlot(state, record, sessionFenceLookup{snapshot: systemSnapshot}); err != nil {
			return commandPlan{}, err
		}
		if err := validateSessionSlotAgainstHeader(session, record); err != nil {
			return commandPlan{}, err
		}
		if record.ClientSequence == 1 {
			if record.ResultCode != ResultSessionOpened {
				return commandPlan{}, fmt.Errorf("%w: opening result", ErrSessionCorrupt)
			}
			if session.RetryHome == command.RetryHome &&
				record.Fingerprint == command.Fingerprint &&
				record.LogicalCommandDigest == logicalDigest {
				if sessionRetryFloor(session) >= 1 {
					plan.refusal = ErrRetryRetired
					return plan, nil
				}
				plan.exactDuplicate = true
				return plan, nil
			}
			if session.Status == SessionActive {
				plan.conflict = true
				return plan, nil
			}
		}
		// When the bounded ring has replaced sequence one's physical slot, the
		// Open identity is no longer retained and every possible retry is
		// terminally old. Do not reinterpret the canonical replacement as a
		// live competing Open.
		if record.ClientSequence != 1 && sessionRetryFloor(session) >= 1 {
			plan.refusal = ErrRetryRetired
		} else if session.Status == SessionActive {
			plan.refusal = ErrSessionActive
		} else {
			plan.refusal = ErrSessionRetired
		}
		return plan, nil
	} else {
		if err := ensureNoSessionSlots(
			systemSnapshot, plan.sessionDigest, m.options.RetryWindow,
		); err != nil {
			return commandPlan{}, err
		}
	}
	if !m.mutableBindingMatchesState(command, state) {
		// An Open completion carries the mutable fences used to mint its token.
		// Never persist a token whose retained slot would fail the same binding
		// validation on lookup or reopen.
		plan.refusal = ErrStaleCommand
		return plan, nil
	}

	// Apply indices are strictly increasing and never MaxUint64. Using the index
	// as the epoch removes an allocator/reservation round trip while preserving a
	// durable anti-resurrection high-water after the session rows are released.
	if applied == 0 || applied == math.MaxUint64 || applied <= state.SessionEpochHighWater {
		return commandPlan{}, fmt.Errorf("%w: session epoch allocation", ErrApplySequence)
	}
	if found {
		// Every found-session branch above returns. Keep this fail-closed guard at
		// the allocation boundary so later lifecycle edits cannot accidentally
		// account an existing header as a newly created session.
		return commandPlan{}, fmt.Errorf("%w: existing session reached allocation", ErrSessionCorrupt)
	}
	next := SessionRecord{
		Tenant: command.Tenant, ClientID: command.ClientID,
		AuthorityClass: command.AuthorityClass,
		ClientEpoch:    applied, RetryHome: command.RetryHome,
		AckThrough: 0, HighSequence: 1, Status: SessionActive,
		LeaseDeadlineUnixNano: command.NextDeadlineUnixNano,
		RetryWindow:           m.options.RetryWindow, PhysicalSlotCount: 1,
	}
	if command.AuthorityClass == replication.CommandAuthorityExecutionSession {
		// An execution session lapses on the replicated clock until a pin
		// names it as holder; apply, not the proposer, sets the deadline.
		deadline, ok := executionSessionLapseDeadline(clock)
		if !ok {
			plan.refusal = ErrSessionLeaseDeadline
			return plan, nil
		}
		next.LeaseDeadlineUnixNano = deadline
	}
	// An accepted Open first reclaims execution sessions whose lapse deadline
	// this entry's clock has reached, so the bound counts live sessions. Every
	// refusal is decided before or by the bound itself, and a refused Open
	// reclaims nothing.
	reclaimed, err := m.planLapsedExecutionSessionReclaim(systemSnapshot, clock, plan.sessionDigest, plan)
	if err != nil {
		return commandPlan{}, err
	}
	if state.SessionCount-reclaimed.reclaimCounts.sessions >= m.options.MaxSessions {
		admit, err := m.admitOpenAtCapacity(systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
		if !admit {
			plan.refusal = ErrAdmissionBound
			return plan, nil
		}
	}
	plan = reclaimed
	if command.AuthorityClass == replication.CommandAuthorityExecutionSession {
		lapse := executionSessionLapseKey(next.LeaseDeadlineUnixNano, plan.sessionDigest)
		plan.systemRows = append(plan.systemRows,
			newTransactionPut(bytes.Clone(lapse[:]), appendExecutionSessionLapseValue(applied)))
		plan.lapseRows = 1
	}
	plan.newSession = true
	plan.slotKey, _ = SessionSlotStorageKey(plan.sessionDigest, 0)
	plan.newPhysicalSlot = true
	plan.sessionRecord, err = scratch.appendSessionRecord(next)
	if err != nil {
		return commandPlan{}, err
	}
	plan.slotRecord, err = scratch.appendSessionSlot(SessionSlot{
		Slot:                   0,
		AuthorityClass:         command.AuthorityClass,
		SessionDigest:          plan.sessionDigest,
		ClientEpoch:            applied,
		ClientSequence:         1,
		AppliedSequence:        applied,
		Fingerprint:            command.Fingerprint,
		LogicalCommandDigest:   logicalDigest,
		ResultCode:             ResultSessionOpened,
		ReplicaSetVersion:      command.ReplicaSetVersion,
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch,
		RoutingVersion:         command.RoutingVersion,
		RouteGeneration:        command.RouteGeneration,
	})
	if err != nil {
		return commandPlan{}, err
	}
	plan.writeSession, plan.writeSlot = true, true
	plan.advanceEpoch = applied
	plan.resultCode = ResultSessionOpened
	return plan, nil
}

// planSessionRelease verifies the exact retired postcondition before removing
// its bounded session image. Release is deliberately not another sequenced
// request: it acknowledges the retained retirement tuple and is idempotent by
// postcondition after the header has disappeared.
func (m *Machine) planSessionRelease(
	command replication.CommandView,
	state State,
	systemSnapshot pointSnapshot,
	plan commandPlan,
	session SessionView,
	found bool,
) (commandPlan, error) {
	plan.release = true
	if !found {
		if err := ensureNoSessionSlots(
			systemSnapshot, plan.sessionDigest, m.options.RetryWindow,
		); err != nil {
			return commandPlan{}, err
		}
		if command.ClientEpoch <= state.SessionEpochHighWater {
			return plan, nil
		}
		plan.release = false
		plan.refusal = ErrSessionEpoch
		return plan, nil
	}
	if session.Digest != plan.sessionDigest ||
		!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID {
		return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
	}
	if session.RetryWindow != m.options.RetryWindow {
		return commandPlan{}, fmt.Errorf("%w: retry-window mismatch", ErrSessionCorrupt)
	}
	switch {
	case command.ClientEpoch < session.ClientEpoch:
		// A newer epoch at the same stable identity proves the named older epoch
		// was already retired. Never let an old release delete the newer image.
		return plan, nil
	case command.ClientEpoch > session.ClientEpoch:
		plan.release = false
		plan.refusal = ErrSessionEpoch
		return plan, nil
	}
	if session.Status != SessionRetired {
		plan.release = false
		plan.refusal = ErrSessionActive
		return plan, nil
	}
	if command.ClientSequence != session.HighSequence {
		plan.release = false
		plan.refusal = ErrSessionSequence
		return plan, nil
	}
	if command.AckThrough != session.HighSequence-1 {
		plan.release = false
		plan.refusal = ErrSessionAck
		return plan, nil
	}
	retirementSlot := uint16((session.HighSequence - 1) % uint64(session.RetryWindow))
	retirementSeen := false
	retirementMatches := false
	var appliedOrder sessionAppliedOrder
	var seen uint16
	err := systemSnapshot.rangeSessionSlots(plan.sessionDigest, func(key, value []byte) error {
		// The prefix scan is both the validation pass and the extra-slot check:
		// an exact release must account for every physical row before deleting
		// any of them in the later atomic transaction.
		if seen >= session.PhysicalSlotCount {
			return fmt.Errorf("%w: extra release slot", ErrSessionCorrupt)
		}
		wantKey, keyErr := SessionSlotStorageKey(plan.sessionDigest, seen)
		if keyErr != nil {
			return keyErr
		}
		if !bytes.Equal(key, wantKey[:]) {
			return fmt.Errorf("%w: noncontiguous release slot", ErrSessionCorrupt)
		}
		record, openErr := OpenSessionSlot(value)
		if openErr != nil {
			return openErr
		}
		if record.SessionDigest != plan.sessionDigest || record.Slot != seen ||
			record.ClientEpoch != session.ClientEpoch {
			return fmt.Errorf("%w: release slot mismatch", ErrSessionCorrupt)
		}
		if err := validateStoredSessionSlot(state, record, sessionFenceLookup{snapshot: systemSnapshot}); err != nil {
			return err
		}
		if err := validateSessionSlotAgainstHeader(session, record); err != nil {
			return err
		}
		if err := appliedOrder.observe(
			session.HighSequence, session.RetryWindow, record,
		); err != nil {
			return err
		}
		if seen == retirementSlot {
			if record.ClientSequence != session.HighSequence ||
				!isSessionTerminalResult(record.ResultCode) {
				return fmt.Errorf("%w: missing retirement slot", ErrSessionCorrupt)
			}
			retirementMatches = session.RetryHome == command.RetryHome &&
				record.Fingerprint == command.Fingerprint
			retirementSeen = true
		}
		seen++
		return nil
	})
	if err != nil {
		return commandPlan{}, err
	}
	if seen != session.PhysicalSlotCount {
		return commandPlan{}, fmt.Errorf("%w: incomplete release ring", ErrSessionCorrupt)
	}
	if !retirementSeen {
		return commandPlan{}, fmt.Errorf("%w: missing retirement slot", ErrSessionCorrupt)
	}
	if err := appliedOrder.finish(session.HighSequence, session.RetryWindow); err != nil {
		return commandPlan{}, err
	}
	if !retirementMatches {
		plan.release = false
		plan.conflict = true
		return plan, nil
	}
	plan.deleteSession = true
	// A binding lives exactly as long as its session: the identity's next
	// Open binds it again, and the session-epoch high-water, not the
	// binding, refuses every command of the released epoch.
	plan.deleteAuthority = true
	plan.deleteSlots = session.PhysicalSlotCount
	if executionSessionLapses(session.AuthorityClass, session.LeaseDeadlineUnixNano) {
		lapse := executionSessionLapseKey(session.LeaseDeadlineUnixNano, plan.sessionDigest)
		plan.systemRows = append(plan.systemRows, newTransactionDelete(bytes.Clone(lapse[:])))
		plan.lapseRows = -1
	}
	// Route outcomes live beside the retry ring, for every class that
	// orders route gates. They are no longer reachable after exact
	// release and end with the session and its binding.
	if err := systemSnapshot.rangeRouteGateResults(
		plan.sessionDigest, session.RetryWindow,
		func(key, raw []byte) error {
			record, err := openRouteGateResult(raw)
			if err != nil || len(key) != routeGateResultKeyBytes ||
				record.SessionDigest != plan.sessionDigest || record.Slot >= session.RetryWindow ||
				record.ClientEpoch > session.ClientEpoch || record.ClientSequence > session.HighSequence {
				return errors.Join(err, ErrSessionCorrupt)
			}
			want, keyErr := routeGateResultStorageKey(plan.sessionDigest, record.Slot)
			if keyErr != nil || !bytes.Equal(key, want[:]) {
				return errors.Join(keyErr, ErrSessionCorrupt)
			}
			plan.routeGateRows = append(plan.routeGateRows, routeGateRowMutation{key: bytes.Clone(key), delete: true})
			return nil
		},
	); err != nil {
		return commandPlan{}, err
	}
	return plan, nil
}

func sessionRecord(view SessionView) SessionRecord {
	return SessionRecord{
		Tenant: view.Tenant, ClientID: view.ClientID, ClientEpoch: view.ClientEpoch,
		AuthorityClass: view.AuthorityClass,
		RetryHome:      view.RetryHome, AckThrough: view.AckThrough,
		HighSequence: view.HighSequence, LeaseDeadlineUnixNano: view.LeaseDeadlineUnixNano,
		Status:      view.Status,
		RetryWindow: view.RetryWindow, PhysicalSlotCount: view.PhysicalSlotCount,
	}
}

func sessionRetryFloor(session SessionView) uint64 {
	floor := session.AckThrough
	window := uint64(session.RetryWindow)
	if session.HighSequence > window && session.HighSequence-window > floor {
		floor = session.HighSequence - window
	}
	return floor
}
