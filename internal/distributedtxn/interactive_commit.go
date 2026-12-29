package distributedtxn

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
)

// AddCommitCheck registers a check that runs at every isolation level.
// Rolling back to an earlier savepoint drops the check.
func (t *InteractiveTxn) AddCommitCheck(ctx context.Context, check CommitCheck) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkActiveLocked(ctx); err != nil {
		return err
	}
	ws := t.ensureWorkspaceLocked()
	ws.checks = append(ws.checks, check)
	return nil
}

func (t *InteractiveTxn) runCommitChecksLocked(ctx context.Context) error {
	ws := t.ws
	if len(ws.checks) == 0 {
		return nil
	}
	staged := func(group uint64, key []byte) bool {
		g := ws.group(group)
		return g != nil && groupWriteSet{ws: ws, g: g}.Has(key)
	}
	maxRetries := max(t.coord.cfg.IntentConflictRetries, 8)
	for _, check := range ws.checks {
		for attempt := 0; ; attempt++ {
			err := check(ctx, t.id, staged)
			if err == nil {
				break
			}
			var conflict *SerializationFailureError
			if attempt >= maxRetries || !errors.As(err, &conflict) || conflict.ConflictTxnID == 0 {
				return err
			}
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, conflict.GroupID, conflict.ConflictTxnID, conflict.ConflictTS, t.id, true)
			if rerr != nil {
				return rerr
			}
			if !resolved {
				return err
			}
		}
	}
	return nil
}

func (t *InteractiveTxn) abortLocalLocked(ctx context.Context, lockedGroups []uint64, unregister bool) {
	t.clearLocalStateLocked()
	t.state.Store(uint32(txnAborted))
	if unregister {
		t.coord.unregisterActive(t.id)
	}
	if len(lockedGroups) > 0 {
		t.coord.releaseAllRowLocks(ctx, lockedGroups, t.id)
	}
	t.coord.cleanupParticipantTxn(t.id)
}

func (t *InteractiveTxn) collectDirtyGroupsLocked(dst []uint64) []uint64 {
	dst = dst[:0]
	for i := range t.ws.groups {
		if t.ws.groups[i].activeWrites > 0 {
			dst = append(dst, t.ws.groups[i].groupID)
		}
	}
	if len(dst) > 1 {
		slices.Sort(dst)
	}
	return dst
}

type phaseFanoutCtx struct {
	ctx    context.Context
	cancel context.CancelFunc
	pooled *pooledFanoutCtx
}

func acquirePhaseFanoutCtx(parent context.Context) phaseFanoutCtx {
	if parent.Done() == nil {
		pooled := acquirePooledFanoutCtx(parent)
		return phaseFanoutCtx{ctx: pooled, cancel: pooled.cancel, pooled: pooled}
	}
	ctx, cancel := context.WithCancel(sharedFanoutContext{Context: parent})
	return phaseFanoutCtx{ctx: ctx, cancel: cancel}
}

func (p phaseFanoutCtx) release() {
	if p.pooled != nil {
		p.pooled.release()
	} else if p.cancel != nil {
		p.cancel()
	}
}

// Commit atomically commits the transaction across all dirty shard groups
// using the single-shard fast path or the two-phase write-intent protocol.
func (t *InteractiveTxn) Commit(ctx context.Context) (hlc.Timestamp, error) {
	if err := ctx.Err(); err != nil {
		return hlc.Timestamp{}, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if spillErr := t.ws.spillErr(); spillErr != nil && txnLifecycleState(t.state.Load()) == txnActive {
		// The workspace lost data to a scratch-file failure: abort.
		t.abortLocalLocked(ctx, t.collectLockedGroupsLocked(nil), true)
		return hlc.Timestamp{}, spillErr
	}
	if err := t.checkActiveLocked(ctx); err != nil {
		return hlc.Timestamp{}, err
	}
	t.state.Store(uint32(txnCommitting))
	t.touchActivityLocked()
	defer t.coord.unregisterActive(t.id)
	lockedGroups := t.collectLockedGroupsLocked(nil)

	// Read-only fast path: MVCC snapshot consistency was already enforced on every Read.
	if t.writeKeys == 0 || t.ws == nil {
		t.clearLocalStateLocked()
		t.state.Store(uint32(txnCommitted))
		if len(lockedGroups) > 0 {
			t.coord.releaseAllRowLocks(ctx, lockedGroups, t.id)
		}
		t.coord.cleanupParticipantTxn(t.id)
		return t.readCut.ReadTS, nil
	}

	minFloor := t.readCut.ReadTS
	if minFloor.Less(t.maxConflictTS) {
		minFloor = t.maxConflictTS
	}
	commitTS := t.coord.cfg.Clock.Now()
	if !minFloor.Less(commitTS) {
		// Ensure the coordinator clock advances past any explicit future
		// ReadCut or conflict timestamp so subsequent Begin() calls causally
		// observe this commit.
		commitTS = t.coord.cfg.Clock.Absorb(minFloor)
	}

	// Collect sorted dirty groups using workspace buffer.
	ws := t.ws
	dirtyGroups := t.collectDirtyGroupsLocked(ws.participantsBuf)
	ws.participantsBuf = dirtyGroups

	// Single-shard 1PC fast path when all writes and (if serializable) all reads
	// target the same single shard group and the participant supports atomic 1PC.
	if len(ws.fences) == 0 && len(ws.checks) == 0 && len(dirtyGroups) == 1 && t.canUseSingleGroupFastPathLocked(dirtyGroups[0]) && t.fitsSingleGroupLocked(dirtyGroups[0]) {
		if committer, ok := t.coord.cfg.Participants.(SingleGroupCommitter); ok {
			gid := dirtyGroups[0]
			intents := t.collectGroupIntentsLocked(gid, ws.intentsBuf[:0])
			ws.intentsBuf = intents

			var readKeys [][]byte
			if t.isolation == IsolationSerializable {
				readKeys = t.collectGroupReadKeysLocked(gid, ws.readKeysBuf[:0])
				ws.readKeysBuf = readKeys
			}

			var spans ReadSpanSet
			spanCommitter, _ := t.coord.cfg.Participants.(SingleGroupSpanCommitter)
			if t.isolation == IsolationSerializable && ws.groupSpanCount(gid) > 0 {
				spans = groupSpanSet{ws: ws, g: ws.group(gid)}
			}

			intentRetries := 0
			tsBumps := 0
			maxIntentRetries := max(t.coord.cfg.IntentConflictRetries, 8)
			for {
				var err error
				if spans != nil {
					err = spanCommitter.CommitSingleGroupSpans(ctx, gid, t.id, t.readCut.ReadTS, commitTS, readKeys, spans, intents)
				} else {
					err = committer.CommitSingleGroup(ctx, gid, t.id, t.readCut.ReadTS, commitTS, readKeys, intents)
				}
				if errors.Is(err, ErrSingleGroupNeedsTwoPhase) {
					// Nothing was proposed; continue with two-phase commit.
					break
				}
				if err == nil {
					t.clearLocalStateLocked()
					t.state.Store(uint32(txnCommitted))
					t.coord.releaseRowLocksNotIn(ctx, lockedGroups, dirtyGroups, t.id)
					return commitTS, nil
				}
				if nextTS, retry, resolveErr := t.handleSingleGroupConflictLocked(ctx, gid, err, commitTS, &intentRetries, maxIntentRetries, &tsBumps); resolveErr != nil {
					err = resolveErr
				} else if retry {
					commitTS = nextTS
					continue
				}
				t.observeConflictError(err)
				t.clearLocalStateLocked()
				t.state.Store(uint32(txnAborted))
				t.coord.releaseAllRowLocks(ctx, lockedGroups, t.id)
				return hlc.Timestamp{}, err
			}
		}
	}

	// Register this 2PC transaction in the local in-flight commit waiter table
	// so higher-priority transactions and readers can wait cleanly instead of
	// spinning or livelocking. finishInFlightCommit runs via defer AFTER all
	// participant intent resolution completes.
	t.coord.startInFlightCommit(t.id)
	defer t.coord.finishInFlightCommit(t.id)

	// Multi-shard Atomic 2-Phase Parallel-Commit / Write-Intent Protocol.
	// Phase 0: Durably record PENDING decision with exact sorted participant list.
	// dirtyGroups stays owned by t.ws until clearLocalStateLocked runs after
	// PutDecision and resolveDecision return, and DecisionStore implementations
	// encode rec.Participants synchronously.
	pendingRec := DecisionRecord{
		TxnID:        t.id,
		Status:       TxnDecisionPending,
		CommitTS:     commitTS,
		Participants: dirtyGroups,
	}
	if err := t.coord.cfg.Decisions.PutDecision(ctx, pendingRec); err != nil {
		t.abortLocalLocked(ctx, lockedGroups, false)
		return hlc.Timestamp{}, err
	}

	// Phase 1: Stage intents on all dirty groups + validate read set in parallel.
	// Pure timestamp-cache pushes (ReadTimestampOnly, no write-write conflict)
	// safely bump commitTS and re-stage up to DefaultMaxCommitTSBumps times.
	var phase1Err error
	for tsBumps := 0; ; tsBumps++ {
		phase1Err = t.executePhase1Locked(ctx, dirtyGroups, &commitTS)
		if phase1Err == nil {
			break
		}
		var wce *WriteConflictError
		if tsBumps < DefaultMaxCommitTSBumps &&
			errors.As(phase1Err, &wce) &&
			wce.ConflictTxnID == 0 &&
			wce.ReadTimestampOnly &&
			!wce.ConflictTS.IsEmpty() {
			commitTS = t.coord.cfg.Clock.Absorb(wce.ConflictTS)
			continue
		}
		break
	}
	// Phase 2: resolve only from a confirmed terminal decision. Either
	// write can lose its acknowledgment, including abort after a failed vote.
	decision := pendingRec
	decision.CommitTS = commitTS
	decisionErr := phase1Err
	if phase1Err == nil {
		decision.Status = TxnDecisionCommitted
		_, decision.SharedClock = t.coord.cfg.Participants.(preparedClock)
		decisionErr = t.coord.cfg.Decisions.PutDecision(ctx, decision)
	} else {
		t.observeConflictError(phase1Err)
	}
	if decisionErr != nil {
		cleanupCtx := ctx
		if ctx.Done() != nil {
			cleanupCtx = context.WithoutCancel(ctx)
		}
		confirmedAbort := false
		if phase1Err != nil || !errors.Is(decisionErr, ErrDecisionConflict) {
			decision.Status = TxnDecisionAborted
			decision.SharedClock = false
			if abortErr := t.coord.cfg.Decisions.PutDecision(cleanupCtx, decision); abortErr == nil {
				confirmedAbort = true
			} else {
				decisionErr = errors.Join(decisionErr, abortErr)
			}
		}
		if !confirmedAbort {
			existing, found, readErr := t.coord.cfg.Decisions.GetDecision(cleanupCtx, t.id)
			if readErr != nil || !found || (existing.Status != TxnDecisionCommitted && existing.Status != TxnDecisionAborted) {
				// Leave intents intact for RecoverTransaction.
				t.clearLocalStateLocked()
				t.state.Store(uint32(txnAborted))
				t.coord.releaseAllRowLocks(cleanupCtx, lockedGroups, t.id)
				return hlc.Timestamp{}, errors.Join(ErrCommitOutcomeUnknown, decisionErr, readErr)
			}
			confirmedAbort = existing.Status == TxnDecisionAborted
			decision = existing
			commitTS = existing.CommitTS
		}
		if confirmedAbort {
			_ = t.coord.resolveDecision(cleanupCtx, decision, nil)
			t.clearLocalStateLocked()
			t.state.Store(uint32(txnAborted))
			t.coord.releaseAllRowLocks(cleanupCtx, lockedGroups, t.id)
			return hlc.Timestamp{}, decisionErr
		}
	}

	// Phase 3: Transaction is durably COMMITTED; resolve intents forward across all participants.
	// Use WithoutCancel so a late caller timeout cannot leave intents unresolved after commit.
	resolveCtx := ctx
	if ctx.Done() != nil {
		resolveCtx = context.WithoutCancel(ctx)
	}
	_ = t.coord.resolveDecision(resolveCtx, decision, nil)
	t.clearLocalStateLocked()
	t.state.Store(uint32(txnCommitted))
	t.coord.releaseRowLocksNotIn(resolveCtx, lockedGroups, dirtyGroups, t.id)
	return commitTS, nil
}

func (c *InteractiveCoordinator) markDecisionResolvedBestEffort(ctx context.Context, txnID uint64) {
	if resStore, ok := c.cfg.Decisions.(DecisionResolutionStore); ok {
		_ = resStore.MarkDecisionResolved(ctx, txnID)
	}
}

// fitsSingleGroupLocked reports whether the group is small enough for the
// participant's one-phase commit, so a larger one is never materialized
// for it.
func (t *InteractiveTxn) fitsSingleGroupLocked(groupID uint64) bool {
	limit, ok := t.coord.cfg.Participants.(SingleGroupCapacity)
	if !ok || t.ws == nil {
		return true
	}
	g := t.ws.group(groupID)
	if g == nil {
		return true
	}
	n := g.activeWrites
	if t.isolation == IsolationSerializable {
		n += g.reads.Len() + g.spans.Len()
	}
	return n <= limit.SingleGroupCapacity()
}

func (t *InteractiveTxn) canUseSingleGroupFastPathLocked(dirtyGroup uint64) bool {
	if t.isolation != IsolationSerializable || t.readKeys == 0 || t.ws == nil {
		return true
	}
	for i := range t.ws.groups {
		g := &t.ws.groups[i]
		if g.groupID == dirtyGroup {
			if _, ok := t.coord.cfg.Participants.(SingleGroupSpanCommitter); !ok && g.spans.Len() > 0 {
				return false
			}
			continue
		}
		if g.reads.Len() > 0 || g.spans.Len() > 0 {
			return false
		}
	}
	return true
}

func (t *InteractiveTxn) handleSingleGroupConflictLocked(
	ctx context.Context,
	gid uint64,
	err error,
	commitTS hlc.Timestamp,
	intentRetries *int,
	maxIntentRetries int,
	tsBumps *int,
) (hlc.Timestamp, bool, error) {
	var wce *WriteConflictError
	if errors.As(err, &wce) {
		if wce.ConflictTxnID != 0 && *intentRetries < maxIntentRetries {
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, gid, wce.ConflictTxnID, wce.ConflictTS, 0, true)
			if rerr != nil {
				return commitTS, false, rerr
			}
			if resolved {
				*intentRetries++
				return commitTS, true, nil
			}
			return commitTS, false, nil
		}
		if wce.ConflictTxnID == 0 && wce.ReadTimestampOnly && !wce.ConflictTS.IsEmpty() && *tsBumps < DefaultMaxCommitTSBumps {
			*tsBumps++
			return t.coord.cfg.Clock.Absorb(wce.ConflictTS), true, nil
		}
		return commitTS, false, nil
	}
	var sfe *SerializationFailureError
	if errors.As(err, &sfe) && sfe.ConflictTxnID != 0 && *intentRetries < maxIntentRetries {
		resolved, rerr := t.coord.resolveConflictingIntent(ctx, gid, sfe.ConflictTxnID, sfe.ConflictTS, 0, true)
		if rerr != nil {
			return commitTS, false, rerr
		}
		if resolved {
			*intentRetries++
			return commitTS, true, nil
		}
	}
	return commitTS, false, nil
}

func (t *InteractiveTxn) stageGroupWithRetry(
	ctx context.Context,
	groupID uint64,
	intents []WriteIntent,
	writes WriteSet,
	commitTS hlc.Timestamp,
) error {
	maxRetries := max(t.coord.cfg.IntentConflictRetries, 8)
	for attempt := 0; ; attempt++ {
		var err error
		if writes != nil {
			err = t.coord.cfg.Participants.(WriteSetStager).StageWriteSet(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, writes)
		} else {
			err = t.coord.cfg.Participants.StageIntents(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, intents)
		}
		if err == nil {
			return nil
		}
		var wce *WriteConflictError
		if attempt < maxRetries && errors.As(err, &wce) && wce.ConflictTxnID != 0 {
			// Wait-Die: older txn (t.id < wce.ConflictTxnID) waits boundedly for
			// younger in-flight commits; younger txn dies immediately to break
			// multi-shard deadlocks and symmetric livelock.
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, groupID, wce.ConflictTxnID, wce.ConflictTS, t.id, true)
			if rerr != nil {
				return rerr
			}
			if resolved {
				continue
			}
		}
		return err
	}
}

func (t *InteractiveTxn) validateReadsGroupWithRetry(
	ctx context.Context,
	groupID uint64,
	readKeys [][]byte,
	reads KeySet,
	spans ReadSpanSet,
	commitTS hlc.Timestamp,
) error {
	// Run the barrier on this group's existing validation worker, before
	// point checks advance its log. Every participant has already staged.
	if len(t.ws.fences) != 0 {
		if i := t.ws.group(groupID).fenceIndex; i != 0 {
			if err := t.coord.scanValidator.ValidateScanFence(ctx, groupID, t.id, t.readCut.ReadTS, t.ws.fences[i-1]); err != nil {
				return err
			}
		}
	}
	maxRetries := max(t.coord.cfg.IntentConflictRetries, 8)
	for attempt := 0; ; attempt++ {
		var err error
		if spans != nil {
			// Spans validate with the keys, after staging, so a range read
			// conflicts with every concurrent insert. They go first: a
			// participant may build span checks from the same read state
			// that key validation consumes.
			err = t.coord.cfg.Participants.(ReadSpanValidator).ValidateReadSpans(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, spans)
		}
		if err == nil {
			if reads != nil {
				if reads.Len() > 0 {
					err = t.coord.cfg.Participants.(WriteSetStager).ValidateReadSet(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, reads)
				}
			} else if len(readKeys) > 0 {
				err = t.coord.cfg.Participants.ValidateReads(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, readKeys)
			}
		}
		if err == nil {
			return nil
		}
		var sfe *SerializationFailureError
		if attempt < maxRetries && errors.As(err, &sfe) && sfe.ConflictTxnID != 0 {
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, groupID, sfe.ConflictTxnID, sfe.ConflictTS, t.id, true)
			if rerr != nil {
				return rerr
			}
			if resolved {
				continue
			}
		}
		return err
	}
}

// preparedClock is implemented by stores whose durable prepare votes carry
// independent clock floors. Local participants use the proposed timestamp.
type preparedClock interface {
	PreparedTimestamp(groupID, txnID uint64) (hlc.Timestamp, error)
}

func (t *InteractiveTxn) executePhase1Locked(ctx context.Context, dirtyGroups []uint64, decisionTS *hlc.Timestamp) error {
	commitTS := *decisionTS
	ws := t.ws
	// Phase 1a: Stage write intents across all dirty groups in parallel.
	// Staging MUST complete before read-set validation so concurrent write-skew
	// transactions are guaranteed to observe each other's intents or commits.
	_, streams := t.coord.cfg.Participants.(WriteSetStager)
	if len(dirtyGroups) == 1 {
		var (
			intents []WriteIntent
			writes  WriteSet
		)
		if streams {
			writes = groupWriteSet{ws: ws, g: ws.group(dirtyGroups[0])}
		} else {
			intents = t.collectGroupIntentsLocked(dirtyGroups[0], ws.intentsBuf[:0])
			ws.intentsBuf = intents
		}
		if err := t.stageGroupWithRetry(ctx, dirtyGroups[0], intents, writes, commitTS); err != nil {
			return err
		}
	} else {
		fan := acquirePhaseFanoutCtx(ctx)
		defer fan.release()
		phaseCtx, cancel := fan.ctx, fan.cancel
		var w participantWindow
		if !streams {
			ws.intentsBuf = slices.Grow(ws.intentsBuf[:0], t.writeKeys)
		}
		for i, gid := range dirtyGroups {
			task := participantTask{ctx: phaseCtx, txn: t, ts: commitTS, group: gid, cancel: cancel}
			if streams {
				task.writes = groupWriteSet{ws: ws, g: ws.group(gid)}
			} else {
				start := len(ws.intentsBuf)
				ws.intentsBuf = t.collectGroupIntentsLocked(gid, ws.intentsBuf)
				end := len(ws.intentsBuf)
				task.intents = ws.intentsBuf[start:end:end]
			}
			if err := w.enqueue(task, i+1 == len(dirtyGroups)); err != nil {
				return err
			}
		}
	}

	// Raft may have advanced past the provisional timestamp while staging.
	// Join all votes before validating reads, including on a restage.
	if votes, ok := t.coord.cfg.Participants.(preparedClock); ok {
		floor := commitTS
		for _, gid := range dirtyGroups {
			ts, err := votes.PreparedTimestamp(gid, t.id)
			if err != nil {
				return err
			}
			if floor.Less(ts) {
				floor = ts
			}
		}
		if commitTS.Less(floor) {
			commitTS = t.coord.cfg.Clock.Absorb(floor)
			*decisionTS = commitTS
		}
	}

	if err := t.runCommitChecksLocked(ctx); err != nil {
		return err
	}

	// Phase 1b: For Serializable isolation, validate all read keys across all
	// read groups in parallel after all write intents are durably staged.
	if t.isolation != IsolationSerializable || t.readKeys == 0 {
		return nil
	}
	count := 0
	var inlineUncovered [16]bool
	var uncovered []bool
	if len(ws.groups) <= len(inlineUncovered) {
		uncovered = inlineUncovered[:len(ws.groups)]
	} else {
		uncovered = make([]bool, len(ws.groups))
	}
	for i := range ws.groups {
		g := &ws.groups[i]
		hasReads := ws.hasUncoveredReads(g)
		uncovered[i] = hasReads
		if hasReads || g.spans.Len() != 0 || g.fenceIndex != 0 {
			count++
		}
	}
	if count == 0 {
		return nil
	}
	var w participantWindow
	var cancel context.CancelFunc
	if count > 1 {
		fan := acquirePhaseFanoutCtx(ctx)
		defer fan.release()
		ctx, cancel = fan.ctx, fan.cancel
	}
	_, streams = t.coord.cfg.Participants.(WriteSetStager)
	if !streams {
		ws.readKeysBuf = slices.Grow(ws.readKeysBuf[:0], t.readKeys)
	}
	for i := range ws.groups {
		g := &ws.groups[i]
		hasReads := uncovered[i]
		if !hasReads && g.spans.Len() == 0 && g.fenceIndex == 0 {
			continue
		}
		var (
			keys  [][]byte
			reads KeySet
			spans ReadSpanSet
		)
		if g.spans.Len() != 0 {
			spans = groupSpanSet{ws: ws, g: g}
		}
		if hasReads {
			if streams {
				reads = groupKeySet{ws: ws, g: g}
			} else {
				start := len(ws.readKeysBuf)
				for j := 0; j < g.reads.Len(); j++ {
					key := ws.slice(g.reads.At(j))
					if idx := ws.findWrite(g, key); idx >= 0 && g.writes.At(idx).active {
						continue
					}
					ws.readKeysBuf = append(ws.readKeysBuf, key)
				}
				end := len(ws.readKeysBuf)
				if end > start {
					keys = ws.readKeysBuf[start:end:end]
				}
			}
		}
		if cancel == nil {
			return t.validateReadsGroupWithRetry(ctx, g.groupID, keys, reads, spans, commitTS)
		}
		count--
		task := participantTask{ctx: ctx, txn: t, ts: commitTS, group: g.groupID, reads: keys, readSet: reads, spans: spans, validate: true, cancel: cancel}
		if err := w.enqueue(task, count == 0); err != nil {
			return err
		}
	}
	return nil
}

// sharedFanoutContext hides caller-owned single-goroutine reusable context
// types (such as gateway.statementContext) when fanning out work across
// concurrent goroutines.
type sharedFanoutContext struct {
	context.Context
}

// pooledFanoutCtx eliminates the sharedFanoutContext + context.WithCancel
// allocations on multi-shard phase-1 fan-outs when the caller context cannot
// be cancelled. It intentionally does not implement SharedContext.
type pooledFanoutCtx struct {
	parent   context.Context
	canceled atomic.Bool
	mu       sync.Mutex
	closed   bool
	done     chan struct{}
	cancel   context.CancelFunc
}

var pooledFanoutCtxPool = memlife.NewPool(func() *pooledFanoutCtx {
	p := &pooledFanoutCtx{}
	p.cancel = p.triggerCancel
	return p
}, nil)

func acquirePooledFanoutCtx(parent context.Context) *pooledFanoutCtx {
	p := pooledFanoutCtxPool.Get()
	p.parent = parent
	p.canceled.Store(false)
	p.closed = false
	p.done = nil
	return p
}

// release recycles p when nobody asked for its Done channel.
// A context derived from p watches that channel in a goroutine of its own,
// which may still read p after the fan-out has returned, so such a p is
// cancelled and left to the garbage collector.
func (p *pooledFanoutCtx) release() {
	p.mu.Lock()
	watched := p.done != nil
	p.mu.Unlock()
	if watched {
		p.triggerCancel()
		return
	}
	p.parent = nil
	pooledFanoutCtxPool.Put(p)
}

func (p *pooledFanoutCtx) triggerCancel() {
	p.canceled.Store(true)
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		if p.done != nil {
			close(p.done)
		}
	}
	p.mu.Unlock()
}

func (p *pooledFanoutCtx) Deadline() (time.Time, bool) {
	return p.parent.Deadline()
}

func (p *pooledFanoutCtx) Done() <-chan struct{} {
	p.mu.Lock()
	if p.done == nil {
		p.done = make(chan struct{})
		if p.closed {
			close(p.done)
		}
	}
	ch := p.done
	p.mu.Unlock()
	return ch
}

func (p *pooledFanoutCtx) Err() error {
	if p.canceled.Load() {
		return context.Canceled
	}
	return p.parent.Err()
}

func (p *pooledFanoutCtx) Value(key any) any {
	return p.parent.Value(key)
}

func (t *InteractiveTxn) observeConflictError(err error) {
	var wce *WriteConflictError
	if errors.As(err, &wce) && !wce.ConflictTS.IsEmpty() {
		_, _ = t.coord.cfg.Clock.Update(wce.ConflictTS)
		return
	}
	var sfe *SerializationFailureError
	if errors.As(err, &sfe) && !sfe.ConflictTS.IsEmpty() {
		_, _ = t.coord.cfg.Clock.Update(sfe.ConflictTS)
	}
}
