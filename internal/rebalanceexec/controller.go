package rebalanceexec

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rebalance"
)

const defaultMaxConcurrentMoves = 8

var ErrControllerConfig = errors.New("rebalanceexec: invalid replica move controller configuration")

// MoveDirectory is the bounded replicated catalog work directory. It contains
// multiple operation kinds; Controller ignores records it does not own.
type MoveDirectory interface {
	ReadOperationIDs(context.Context) ([][32]byte, error)
	ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
}

type moveOpBackoff struct {
	id       [32]byte
	nextPass uint64
	failures uint8
}

type moveFailureEntry struct {
	id     [32]byte
	detail string
}

type moveFailureSnapshot struct {
	entries []moveFailureEntry
}

func (s *moveFailureSnapshot) lookup(id [32]byte) string {
	if s == nil {
		return ""
	}
	for i := range s.entries {
		if s.entries[i].id == id {
			return s.entries[i].detail
		}
	}
	return ""
}

func setMoveFailure(entries []moveFailureEntry, id [32]byte, detail string) []moveFailureEntry {
	for i := range entries {
		if entries[i].id == id {
			entries[i].detail = detail
			return entries
		}
	}
	return append(entries, moveFailureEntry{id: id, detail: detail})
}

func findMoveOpBackoff(entries []moveOpBackoff, id [32]byte) int {
	for i := range entries {
		if entries[i].id == id {
			return i
		}
	}
	return -1
}

func deleteMoveOpBackoff(entries []moveOpBackoff, id [32]byte) []moveOpBackoff {
	idx := findMoveOpBackoff(entries, id)
	if idx < 0 {
		return entries
	}
	last := len(entries) - 1
	entries[idx] = entries[last]
	entries[last] = moveOpBackoff{}
	return entries[:last]
}

// Controller composes durable move discovery with the exact one-step
// reconciler. It intentionally has no process-local queue or progress cursor:
// every restart rediscovers work and resumes from the replicated record.
type Controller struct {
	passMu            sync.Mutex
	directory         MoveDirectory
	journal           rebalance.ReplicatedOperationJournal
	observer          rebalance.ReplicatedMoveObserver
	executor          rebalance.ReplicatedMoveActionExecutor
	abandonment       *AbandonmentScheduler
	abandonmentCursor AbandonmentSchedulerCursor

	// Optional storm-suppression & concurrency controls (configured via
	// SetMaxConcurrentMoves, SetFailureBackoff, SetConcurrencyBudget).
	maxConcurrent     int
	backoffBasePasses uint32
	backoffMaxPasses  uint32
	passCounter       uint64
	opBackoff         []moveOpBackoff
	budget            *migrationbudget.ConcurrencyBudget

	// Diagnostic only: replaced after each complete directory pass and never
	// consulted by the reconciler or any authorization/completion decision.
	failures    atomic.Pointer[moveFailureSnapshot]
	lastPass    atomic.Pointer[MoveControllerPassDiagnostic]
	lastAttempt atomic.Pointer[MoveControllerAttemptDiagnostic]
}

// SetMaxConcurrentMoves overrides the maximum number of shard-disjoint move
// lanes advanced concurrently in RunPass.
func (controller *Controller) SetMaxConcurrentMoves(limit int) {
	if controller == nil {
		return
	}
	controller.passMu.Lock()
	if limit <= 0 {
		controller.maxConcurrent = 0
	} else if limit > migrationbudget.AbsoluteMaxActive {
		controller.maxConcurrent = migrationbudget.AbsoluteMaxActive
	} else {
		controller.maxConcurrent = limit
	}
	controller.passMu.Unlock()
}

// SetFailureBackoff enables capped exponential pass-based backoff on failing
// move operations in RunPass so a persistently failing move does not hammer
// unreachable targets while healthy moves keep progressing.
func (controller *Controller) SetFailureBackoff(basePasses, maxPasses uint32) {
	if controller == nil {
		return
	}
	controller.passMu.Lock()
	controller.backoffBasePasses = basePasses
	if basePasses > 0 && maxPasses < basePasses {
		maxPasses = max(basePasses*16, 32)
	}
	controller.backoffMaxPasses = maxPasses
	if basePasses == 0 {
		clear(controller.opBackoff)
		controller.opBackoff = controller.opBackoff[:0]
	}
	controller.passMu.Unlock()
}

// SetConcurrencyBudget attaches a cluster/node concurrency budget enforced
// during RunPass so concurrent moves respect per-node I/O caps and foreground
// pressure pauses.
func (controller *Controller) SetConcurrencyBudget(budget *migrationbudget.ConcurrencyBudget) {
	if controller == nil {
		return
	}
	controller.passMu.Lock()
	controller.budget = budget
	controller.passMu.Unlock()
}

func (controller *Controller) LastFailure(operation [32]byte) string {
	if controller == nil {
		return ""
	}
	return controller.failures.Load().lookup(operation)
}

func (controller *Controller) InstallAbandonmentScheduler(scheduler *AbandonmentScheduler) bool {
	if controller == nil || scheduler == nil || controller.abandonment != nil {
		return false
	}
	controller.abandonment = scheduler
	return true
}

func NewController(
	directory MoveDirectory,
	journal rebalance.ReplicatedOperationJournal,
	observer rebalance.ReplicatedMoveObserver,
	executor rebalance.ReplicatedMoveActionExecutor,
) (*Controller, error) {
	if directory == nil || journal == nil || observer == nil || executor == nil {
		return nil, ErrControllerConfig
	}
	return &Controller{
		directory: directory, journal: journal, observer: observer, executor: executor,
	}, nil
}

// Submit executes the first journaled step for a newly planned move. The plan
// is used only if its operation record is absent; subsequent calls recover the
// immutable intent from the replicated journal.
func (controller *Controller) Submit(
	ctx context.Context, plan *rebalance.Plan,
) (rebalance.Action, error) {
	if controller == nil || ctx == nil || plan == nil ||
		plan.OperationID() == (rebalance.OperationID{}) {
		return rebalance.Action{}, ErrControllerConfig
	}
	return rebalance.ExecuteReplicatedMoveStep(
		ctx, plan.OperationID(), plan, controller.journal, controller.observer,
		controller.executor,
	)
}

// SubmitSet atomically admits every move record through the catalog RF3 group,
// then advances each group once. Snapshot/catch-up work may overlap across
// later passes, while each topology publication retains its exact generation
// CAS. A crash before admission exposes none of the set; after admission the
// ordinary directory scan resumes every child without process-local state.
func (controller *Controller) SubmitSet(
	ctx context.Context, plans []*rebalance.Plan,
) ([]rebalance.Action, error) {
	if controller == nil || ctx == nil || len(plans) == 0 {
		return nil, ErrControllerConfig
	}
	journal, ok := controller.journal.(rebalance.ReplicatedOperationSetJournal)
	if !ok {
		return nil, ErrControllerConfig
	}
	records, ids, err := controller.prepareSet(ctx, plans)
	if err != nil {
		return nil, err
	}
	if err := journal.SubmitOperationsIfDirectory(ctx, records, ids); err != nil {
		if !errors.Is(err, gateway.ErrReplicatedCatalogPending) {
			return nil, err
		}
		if err = controller.journal.RetryPending(ctx); err != nil {
			return nil, err
		}
		for _, record := range records {
			settled, readErr := controller.journal.ReadOperation(ctx, record.ID)
			if readErr != nil || !settled.Equal(record) {
				return nil, errors.Join(readErr, rebalance.ErrReplicatedMove)
			}
		}
	}
	actions := make([]rebalance.Action, len(plans))
	var failures error
	for index, plan := range plans {
		action, err := controller.Resume(ctx, plan.OperationID())
		actions[index] = action
		failures = errors.Join(failures, err)
	}
	return actions, failures
}

// Prepare observes and freezes an immutable move without publishing or
// executing it. The returned directory is the overlap fence for an atomic
// enrollment handoff; callers must admit both records before Resume.
func (controller *Controller) Prepare(ctx context.Context, plan *rebalance.Plan) (gateway.ReplicatedOperationRecord, [][32]byte, error) {
	if controller == nil || ctx == nil || plan == nil {
		return gateway.ReplicatedOperationRecord{}, nil, ErrControllerConfig
	}
	records, ids, err := controller.prepareSet(ctx, []*rebalance.Plan{plan})
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, nil, err
	}
	return records[0], ids, nil
}

func (controller *Controller) prepareSet(ctx context.Context, plans []*rebalance.Plan) ([]gateway.ReplicatedOperationRecord, [][32]byte, error) {
	ids, err := controller.directory.ReadOperationIDs(ctx)
	if err != nil {
		return nil, nil, err
	}
	type planGroupEntry struct {
		group raftmember.GroupKey
		plan  *rebalance.Plan
	}
	var planGroupsStack [16]planGroupEntry
	var planByGroup []planGroupEntry
	if len(plans) <= len(planGroupsStack) {
		planByGroup = planGroupsStack[:0]
	} else {
		planByGroup = make([]planGroupEntry, 0, len(plans))
	}
	for _, plan := range plans {
		if plan == nil {
			return nil, nil, ErrControllerConfig
		}
		g := plan.Group()
		for i := range planByGroup {
			if planByGroup[i].group == g {
				return nil, nil, ErrControllerConfig
			}
		}
		planByGroup = append(planByGroup, planGroupEntry{group: g, plan: plan})
	}
	for _, id := range ids {
		record, readErr := controller.directory.ReadOperation(ctx, id)
		if readErr != nil {
			return nil, nil, readErr
		}
		if record.Kind != gateway.ReplicatedOperationMove || record.State == gateway.ReplicatedOperationCancelled {
			continue
		}
		identity, inspectErr := rebalance.InspectReplicaMoveIntent(record.Intent)
		if inspectErr != nil {
			return nil, nil, inspectErr
		}
		var matched *rebalance.Plan
		for i := range planByGroup {
			if planByGroup[i].group == identity.Request.Group {
				matched = planByGroup[i].plan
				break
			}
		}
		if matched != nil &&
			(record.State != gateway.ReplicatedOperationComplete || identity.SourceGeneration == matched.CatalogGeneration()) {
			// A newer failure certificate can assign a different operation ID
			// to the same physical replacement. RunPass must resume the original
			// immutable intent; never admit a competing saga for that group.
			return nil, nil, ErrAwaitMoveSet
		}
	}
	records := make([]gateway.ReplicatedOperationRecord, len(plans))
	for index, plan := range plans {
		record, err := rebalance.PrepareReplicatedMoveRecord(ctx, plan, controller.observer)
		if err != nil {
			return nil, nil, err
		}
		records[index] = record
	}
	return records, ids, nil
}

// Resume executes one turn of an already submitted move: one journaled step,
// or, after its ownership step, every step up to its catalog publication
// (rebalance.ExecuteReplicatedMoveTurn).
func (controller *Controller) Resume(
	ctx context.Context, operation rebalance.OperationID,
) (rebalance.Action, error) {
	if controller == nil || ctx == nil || operation == (rebalance.OperationID{}) {
		return rebalance.Action{}, ErrControllerConfig
	}
	return rebalance.ExecuteReplicatedMoveTurn(
		ctx, operation, controller.journal, controller.observer,
		controller.executor,
	)
}

type ControllerPass struct {
	Discovered           uint32
	Moves                uint32
	Advanced             uint32
	Completed            uint32
	BackoffSkipped       uint32
	BudgetDeferred       uint32
	AbandonmentScanned   uint32
	AbandonmentWitnessed uint32
	AbandonmentDeleted   uint32
	AbandonmentBytes     uint64
	// Barriers counts, by reason, the moves this pass left waiting instead
	// of acting; Waiting names each one.
	Barriers [rebalance.BarrierReasonCount]uint32
	Waiting  []MoveBarrier
}

// MoveBarrier is one move a pass left waiting: the action it would have
// taken and why it did not.
type MoveBarrier struct {
	Operation [32]byte
	Action    rebalance.ActionKind
	Reason    rebalance.BarrierReason
	Cause     error
}

// MoveControllerAttemptDiagnostic is the most recent durable move action
// attempted by RunPass. It is detached from controller state and exists only
// for on-demand diagnostics; callers must not use it as execution authority.
type MoveControllerAttemptDiagnostic struct {
	StartedAt   time.Time                        `json:"started_at"`
	FinishedAt  time.Time                        `json:"finished_at"`
	OperationID string                           `json:"operation_id"`
	Revision    uint64                           `json:"revision"`
	State       gateway.ReplicatedOperationState `json:"state"`
	Cursor      [8]uint64                        `json:"cursor"`
	Action      string                           `json:"action"`
	Error       string                           `json:"error,omitempty"`
}

// MoveControllerRecordDiagnostic is the highest-revision active move seen in
// the most recent directory pass, refreshed from the durable journal only
// when a diagnostic snapshot is requested.
type MoveControllerRecordDiagnostic struct {
	OperationID string                           `json:"operation_id"`
	GroupID     string                           `json:"group_id"`
	Revision    uint64                           `json:"revision"`
	State       gateway.ReplicatedOperationState `json:"state"`
	Cursor      [8]uint64                        `json:"cursor"`
	LastFailure string                           `json:"last_failure,omitempty"`
}

// MoveControllerPassDiagnostic records one bounded controller pass and the
// active record with the highest revision that the pass observed.
type MoveControllerPassDiagnostic struct {
	StartedAt       time.Time                      `json:"started_at"`
	FinishedAt      time.Time                      `json:"finished_at"`
	Pass            ControllerPass                 `json:"pass"`
	Error           string                         `json:"error,omitempty"`
	HighestRevision MoveControllerRecordDiagnostic `json:"highest_revision_move"`
	MoveRecordFound bool                           `json:"move_record_found"`
}

// MoveControllerDiagnosticSnapshot is collected on demand. The current
// durable record is reread only for the highest-revision move from the last
// pass, avoiding extra catalog reads on the controller or data paths.
type MoveControllerDiagnosticSnapshot struct {
	CapturedAt           time.Time                       `json:"captured_at"`
	LastPass             MoveControllerPassDiagnostic    `json:"last_pass"`
	LastPassAvailable    bool                            `json:"last_pass_available"`
	LastAttempt          MoveControllerAttemptDiagnostic `json:"last_attempt"`
	LastAttemptAvailable bool                            `json:"last_attempt_available"`
	CurrentMove          MoveControllerRecordDiagnostic  `json:"current_move"`
	CurrentMoveAvailable bool                            `json:"current_move_available"`
	JournalError         string                          `json:"journal_error,omitempty"`
}

// DiagnosticSnapshot returns a bounded detached view of the latest move
// controller pass. It is intended for explicit diagnostic signals only.
func (controller *Controller) DiagnosticSnapshot(ctx context.Context) MoveControllerDiagnosticSnapshot {
	snapshot := MoveControllerDiagnosticSnapshot{CapturedAt: time.Now().UTC()}
	if controller == nil || ctx == nil || controller.directory == nil {
		snapshot.JournalError = ErrControllerConfig.Error()
		return snapshot
	}
	if pass := controller.lastPass.Load(); pass != nil {
		snapshot.LastPass = *pass
		snapshot.LastPassAvailable = true
	}
	if attempt := controller.lastAttempt.Load(); attempt != nil {
		snapshot.LastAttempt = *attempt
		snapshot.LastAttemptAvailable = true
	}
	if !snapshot.LastPassAvailable || !snapshot.LastPass.MoveRecordFound {
		return snapshot
	}
	rawID, err := hex.DecodeString(snapshot.LastPass.HighestRevision.OperationID)
	if err != nil || len(rawID) != len([32]byte{}) {
		snapshot.JournalError = "invalid operation identity in move diagnostics"
		return snapshot
	}
	var operation [32]byte
	copy(operation[:], rawID)
	record, err := controller.directory.ReadOperation(ctx, operation)
	if err != nil {
		snapshot.JournalError = err.Error()
		return snapshot
	}
	if record.Kind != gateway.ReplicatedOperationMove {
		snapshot.JournalError = "highest-revision operation is no longer a move"
		return snapshot
	}
	detail := snapshot.LastPass.HighestRevision
	detail.Revision = record.Revision
	detail.State = record.State
	detail.Cursor = record.Cursor
	detail.LastFailure = controller.LastFailure(record.ID)
	snapshot.CurrentMove = detail
	snapshot.CurrentMoveAvailable = true
	return snapshot
}

// RunPass discovers the complete catalog-bounded work directory and advances
// every move by at most one durable step. A failed move does not starve an
// unrelated shard: errors are joined after all discoverable records have had
// their turn. Catalog CAS fences still serialize conflicting topology changes.
func (controller *Controller) RunPass(ctx context.Context) (result ControllerPass, resultErr error) {
	if controller == nil || ctx == nil {
		return ControllerPass{}, ErrControllerConfig
	}
	// Scaling and ordinary move scheduling share this controller. Serialize
	// scans so they cannot race the local abandonment cursor or dispatch the
	// same pending step concurrently from this process.
	controller.passMu.Lock()
	defer controller.passMu.Unlock()
	passStartedAt := time.Now().UTC()
	var highestRevision MoveControllerRecordDiagnostic
	var moveRecordFound bool
	defer func() {
		diagnostic := &MoveControllerPassDiagnostic{
			StartedAt: passStartedAt, FinishedAt: time.Now().UTC(), Pass: result,
			Error: errorString(resultErr), HighestRevision: highestRevision,
			MoveRecordFound: moveRecordFound,
		}
		controller.lastPass.Store(diagnostic)
	}()
	ids, err := controller.directory.ReadOperationIDs(ctx)
	if err != nil {
		return ControllerPass{}, err
	}
	pass := ControllerPass{Discovered: uint32(len(ids))}
	var reported []moveFailureEntry
	defer func() {
		if len(reported) == 0 {
			controller.failures.Store(nil)
		} else {
			controller.failures.Store(&moveFailureSnapshot{entries: reported})
		}
	}()
	var failures error
	if controller.abandonment != nil {
		abandoned, abandonErr := controller.abandonment.RunPass(ctx, controller.abandonmentCursor)
		controller.abandonmentCursor = abandoned.Cursor
		if abandoned.Done {
			controller.abandonmentCursor = AbandonmentSchedulerCursor{}
		}
		pass.AbandonmentScanned, pass.AbandonmentWitnessed, pass.AbandonmentDeleted =
			abandoned.Scanned, abandoned.Witnessed, abandoned.Deleted
		pass.AbandonmentBytes = abandoned.ScheduledBytes
		failures = errors.Join(failures, abandonErr)
	}
	backoffEnabled := controller.backoffBasePasses > 0
	var passNum uint64
	if backoffEnabled {
		controller.passCounter++
		passNum = controller.passCounter
		if len(controller.opBackoff) > 0 {
			kept := controller.opBackoff[:0]
			for i := range controller.opBackoff {
				if slices.Contains(ids, controller.opBackoff[i].id) {
					kept = append(kept, controller.opBackoff[i])
				}
			}
			clear(controller.opBackoff[len(kept):])
			controller.opBackoff = kept
		}
	}
	budget := controller.budget
	type moveWorkItem struct {
		record   gateway.ReplicatedOperationRecord
		group    raftmember.GroupKey
		source   string
		target   string
		hasGroup bool
	}
	var work []moveWorkItem
	for index := range ids {
		if err = ctx.Err(); err != nil {
			return pass, errors.Join(failures, err)
		}
		record, readErr := controller.directory.ReadOperation(ctx, ids[index])
		if errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
			continue
		}
		if readErr != nil {
			failures = errors.Join(failures, readErr)
			continue
		}
		if record.Kind != gateway.ReplicatedOperationMove {
			continue
		}
		if record.State == gateway.ReplicatedOperationCancelled {
			continue
		}
		pass.Moves++
		if backoffEnabled {
			if idx := findMoveOpBackoff(controller.opBackoff, record.ID); idx >= 0 && passNum < controller.opBackoff[idx].nextPass {
				pass.BackoffSkipped++
				continue
			}
		}
		identity, inspectErr := rebalance.InspectReplicaMoveIntent(record.Intent)
		if inspectErr == nil && record.State != gateway.ReplicatedOperationComplete &&
			(!moveRecordFound || record.Revision > highestRevision.Revision) {
			highestRevision = MoveControllerRecordDiagnostic{
				OperationID: hex.EncodeToString(record.ID[:]),
				GroupID:     hex.EncodeToString(identity.Request.Group.GroupID[:]),
				Revision:    record.Revision, State: record.State, Cursor: record.Cursor,
			}
			moveRecordFound = true
		}
		item := moveWorkItem{record: record}
		if inspectErr == nil {
			item.group = identity.Request.Group
			item.source = string(identity.Request.Source)
			item.target = string(identity.Request.Target)
			item.hasGroup = true
		}
		work = append(work, item)
	}
	if len(work) == 0 {
		return pass, failures
	}

	type moveWorkOutcome struct {
		executed       bool
		budgetDeferred bool
		action         rebalance.Action
		stepErr        error
		attempt        *MoveControllerAttemptDiagnostic
	}
	outcomes := make([]moveWorkOutcome, len(work))
	executeItem := func(idx int) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			outcomes[idx] = moveWorkOutcome{stepErr: ctxErr}
			return
		}
		item := work[idx]
		var lease *migrationbudget.ScopeLease
		if budget != nil {
			src, dst := item.source, item.target
			if src == "" || dst == "" || src == dst {
				src, dst = "move-src", "move-dst"
			}
			var budgetErr error
			lease, budgetErr = budget.TryAcquireMove(src, dst)
			if budgetErr != nil {
				outcomes[idx] = moveWorkOutcome{budgetDeferred: true}
				return
			}
		}
		if lease != nil {
			defer lease.Release()
		}
		record := item.record
		attempt := &MoveControllerAttemptDiagnostic{
			StartedAt: time.Now().UTC(), OperationID: hex.EncodeToString(record.ID[:]),
			Revision: record.Revision, State: record.State, Cursor: record.Cursor,
		}
		action, stepErr := controller.Resume(ctx, rebalance.OperationID(record.ID))
		attempt.FinishedAt = time.Now().UTC()
		attempt.Action = action.Kind.String()
		if stepErr != nil {
			attempt.Error = stepErr.Error()
		}
		outcomes[idx] = moveWorkOutcome{
			executed: true,
			action:   action,
			stepErr:  stepErr,
			attempt:  attempt,
		}
	}

	if len(work) == 1 {
		executeItem(0)
	} else {
		// Partition active moves into shard-disjoint lanes by GroupKey so
		// independent shards advance concurrently while any records sharing a
		// group (or with uninspectable intent) remain strictly serialized.
		type groupLane struct {
			group raftmember.GroupKey
			lane  int
		}
		var laneGroupStack [16]groupLane
		var laneGroups []groupLane
		if len(work) <= len(laneGroupStack) {
			laneGroups = laneGroupStack[:0]
		} else {
			laneGroups = make([]groupLane, 0, len(work))
		}
		lanes := make([][]int, 0, len(work))
		unknownLane := -1
		for idx, item := range work {
			if item.hasGroup {
				laneIdx := -1
				for i := range laneGroups {
					if laneGroups[i].group == item.group {
						laneIdx = laneGroups[i].lane
						break
					}
				}
				if laneIdx < 0 {
					laneIdx = len(lanes)
					laneGroups = append(laneGroups, groupLane{group: item.group, lane: laneIdx})
					lanes = append(lanes, nil)
				}
				lanes[laneIdx] = append(lanes[laneIdx], idx)
			} else {
				if unknownLane < 0 {
					unknownLane = len(lanes)
					lanes = append(lanes, nil)
				}
				lanes[unknownLane] = append(lanes[unknownLane], idx)
			}
		}

		maxConc := defaultMaxConcurrentMoves
		if controller.maxConcurrent > 0 {
			maxConc = controller.maxConcurrent
		}
		concurrency := min(len(lanes), maxConc)
		if concurrency <= 1 {
			for _, lane := range lanes {
				for _, idx := range lane {
					executeItem(idx)
				}
			}
		} else {
			sem := make(chan struct{}, concurrency)
			var wg sync.WaitGroup
			for _, lane := range lanes {
				lane := lane
				sem <- struct{}{}
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer func() { <-sem }()
					for _, idx := range lane {
						executeItem(idx)
					}
				}()
			}
			wg.Wait()
		}
	}

	// Aggregate outcomes in deterministic directory order.
	var ctxCancelReported bool
	for idx, out := range outcomes {
		if out.budgetDeferred {
			pass.BudgetDeferred++
			continue
		}
		if !out.executed {
			if out.stepErr != nil && !ctxCancelReported {
				failures = errors.Join(failures, out.stepErr)
				ctxCancelReported = true
			}
			continue
		}
		record := work[idx].record
		if barrier, waiting := rebalance.MoveBarrier(out.stepErr); waiting {
			// A barrier is a decision to wait, not a fault: it is counted
			// by reason and named in the diagnostics, never joined into
			// the pass error.
			if backoffEnabled {
				controller.opBackoff = deleteMoveOpBackoff(controller.opBackoff, record.ID)
			}
			if barrier.Reason < rebalance.BarrierReasonCount {
				pass.Barriers[barrier.Reason]++
			}
			pass.Waiting = append(pass.Waiting, MoveBarrier{
				Operation: record.ID, Action: out.action.Kind, Reason: barrier.Reason, Cause: barrier.Cause,
			})
			reported = setMoveFailure(reported, record.ID, formatMoveWaitDetail(record.ID, record.Revision, out.action.Kind, out.stepErr))
		} else if out.stepErr != nil {
			failures = errors.Join(failures, out.stepErr)
			if backoffEnabled && !errors.Is(out.stepErr, context.Canceled) && !errors.Is(out.stepErr, context.DeadlineExceeded) {
				idx := findMoveOpBackoff(controller.opBackoff, record.ID)
				var st moveOpBackoff
				if idx >= 0 {
					st = controller.opBackoff[idx]
				} else {
					st.id = record.ID
				}
				if st.failures < 16 {
					st.failures++
				}
				delay := uint64(controller.backoffBasePasses)
				ceiling := uint64(controller.backoffMaxPasses)
				for step := uint8(1); step < st.failures && delay < ceiling; step++ {
					if delay > ceiling-delay {
						delay = ceiling
						break
					}
					delay <<= 1
				}
				if delay > ceiling {
					delay = ceiling
				}
				st.nextPass = passNum + delay
				if idx >= 0 {
					controller.opBackoff[idx] = st
				} else {
					controller.opBackoff = append(controller.opBackoff, st)
				}
			}
			detail := formatMoveFailureDetail(record.ID, record.Revision, record.State, record.Cursor, out.attempt.FinishedAt, out.stepErr)
			if len(detail) > 2048 {
				detail = detail[:2048]
			}
			reported = setMoveFailure(reported, record.ID, detail)
		} else {
			if backoffEnabled {
				controller.opBackoff = deleteMoveOpBackoff(controller.opBackoff, record.ID)
			}
			pass.Advanced++
			if out.action.Kind == rebalance.ActionComplete {
				pass.Completed++
			}
		}
		controller.lastAttempt.Store(out.attempt)
	}
	return pass, failures
}

func formatMoveWaitDetail(id [32]byte, revision uint64, action rebalance.ActionKind, err error) string {
	var buf [256]byte
	b := buf[:0]
	b = append(b, "move operation="...)
	b = hex.AppendEncode(b, id[:])
	b = append(b, " revision="...)
	b = strconv.AppendUint(b, revision, 10)
	b = append(b, " waits at "...)
	b = append(b, action.String()...)
	b = append(b, ": "...)
	b = append(b, errorString(err)...)
	return string(b)
}

func formatMoveFailureDetail(id [32]byte, revision uint64, state gateway.ReplicatedOperationState, cursor [8]uint64, finishedAt time.Time, err error) string {
	var buf [512]byte
	b := buf[:0]
	b = append(b, "move operation="...)
	b = hex.AppendEncode(b, id[:])
	b = append(b, " revision="...)
	b = strconv.AppendUint(b, revision, 10)
	b = append(b, " state="...)
	b = strconv.AppendUint(b, uint64(state), 10)
	b = append(b, " cursor=["...)
	for i, v := range cursor {
		if i > 0 {
			b = append(b, ' ')
		}
		b = strconv.AppendUint(b, v, 16)
	}
	b = append(b, "] failure_at="...)
	b = finishedAt.AppendFormat(b, time.RFC3339Nano)
	b = append(b, ": "...)
	b = append(b, errorString(err)...)
	return string(b)
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
