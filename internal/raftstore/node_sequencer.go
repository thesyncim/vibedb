package raftstore

import (
	"context"
	"errors"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/cpuwait"
)

var (
	ErrSubmissionBackpressure = errors.New("raftstore: node submission ring is full")
	ErrSubmissionPending      = errors.New("raftstore: submission is already pending")
	ErrSubmissionPanic        = errors.New("raftstore: node submission worker panicked")
	ErrSequencerActive        = errors.New("raftstore: direct persistence disabled while node sequencer is active")
	ErrMaintenanceActive      = errors.New("raftstore: node maintenance lane already has an owner")
)

// Separate cache lines keep producer reservation and consumer retirement from
// invalidating each other under sustained MPSC traffic.
type submissionRingIndex struct {
	value atomic.Uint64
	_     [56]byte
}

// Each slot occupies its own cache line. sequence publishes the pointer after
// initialization and releases the slot only after the consumer has copied it.
type submissionRingSlot struct {
	sequence atomic.Uint64
	value    *Submission
	_        [48]byte
}

type NodeSubmissionSequencer struct {
	store *NodeStore
	ring  []submissionRingSlot
	mask  uint64

	head submissionRingIndex
	tail submissionRingIndex

	wake             chan struct{}
	maintenanceWake  chan struct{}
	drained          chan struct{}
	done             chan struct{}
	_                [128]byte
	sleeping         atomic.Bool
	_                [128]byte
	submitters       atomic.Int64
	_                [128]byte
	closed           atomic.Bool
	capacityWaiters  atomic.Bool
	fatal            atomic.Pointer[sequencerFailure]
	_                [128]byte
	stopOnce         sync.Once
	drainOnce        sync.Once
	wakeMu           sync.Mutex
	ownerWakes       atomic.Pointer[nodeSequencerWakeSet]
	maintenanceOwner atomic.Bool
	maintenanceRetry atomic.Bool
	monoEpoch        time.Time
	stats            nodeSequencerCounters

	persist func([]NodeReady) error

	submitHookTest   func()
	claimedHookTest  func()
	completeHookTest func(*Submission, uint32)
}

type sequencerFailure struct{ err error }
type nodeSequencerWake struct {
	owner *Submission
	fn    func()
}
type nodeSequencerWakeSet struct{ entries []nodeSequencerWake }

// nodeWaveAdmission is a conservative, allocation-free upper bound for the
// fixed arenas touched by one Ready after it joins a node durability wave.
// frameBytes deliberately charges the wave header once per Ready. That small
// overcharge makes costs additive, so the consumer can stop before the next
// ticket without encoding, locking the store, or later rejecting an already
// accepted Ready merely because unrelated groups happened to arrive together.
type nodeWaveAdmission struct {
	frameBytes int
	events     int
}

func addAdmissionInt(value *int, delta int) bool {
	if delta < 0 || *value > int(^uint(0)>>1)-delta {
		return false
	}
	*value += delta
	return true
}

func (s *NodeStore) readyWaveAdmission(ready NodeReady) (nodeWaveAdmission, error) {
	// A zero-value store is used by scheduler-only tests and injected transports.
	// Real node stores always authenticate nonzero bounds in NODEMETA.
	if s == nil || s.bounds.maxWaveBytes == 0 {
		return nodeWaveAdmission{}, nil
	}
	count := ready.batchCount()
	if ready.GroupID == 0 || count < 1 || count > MaxReadySeries {
		return nodeWaveAdmission{}, ErrBounds
	}
	if ready.seriesCount != 0 {
		if err := validateReadySeriesDescriptors(ready.GroupID, ready.series[:count]); err != nil {
			return nodeWaveAdmission{}, err
		}
	}
	plainBytes, nonemptyEntries, totalEntries, readyBytes := 0, 0, 0, 0
	for index := 0; index < count; index++ {
		batch := ready.batchAt(index)
		if batch.NodeIncarnation == 0 || batch.ReadyID == 0 {
			return nodeWaveAdmission{}, ErrInvalid
		}
		if uint64(len(batch.Entries)) > s.bounds.maxEntriesPerGroup ||
			totalEntries > int(s.bounds.maxEntriesPerGroup)-len(batch.Entries) {
			return nodeWaveAdmission{}, ErrBounds
		}
		totalEntries += len(batch.Entries)
		for _, entry := range batch.Entries {
			if entry == nil || !addAdmissionInt(&plainBytes, len(entry.GetData())) {
				return nodeWaveAdmission{}, ErrBounds
			}
			if len(entry.GetData()) != 0 {
				nonemptyEntries++
			}
		}
		payloadBytes, err := readyPayloadSize(*batch)
		if err != nil {
			return nodeWaveAdmission{}, err
		}
		if !addAdmissionInt(&readyBytes, payloadBytes) {
			return nodeWaveAdmission{}, ErrBounds
		}
		if !canonicalEmptySnapshot(batch.Snapshot) {
			snapshotBytes, snapshotErr := snapshotPayloadSize(batch.Snapshot)
			if snapshotErr != nil {
				return nodeWaveAdmission{}, snapshotErr
			}
			if !addAdmissionInt(&readyBytes, snapshotBytes) {
				return nodeWaveAdmission{}, ErrBounds
			}
		}
	}
	if uint64(readyBytes) > s.bounds.maxWaveBytes {
		return nodeWaveAdmission{}, ErrBounds
	}

	// 92 covers the fixed wave header and both count varints. 169 covers the
	// worst batch descriptor (identity, replacement, checkpoint, HardState and
	// counts). A series identity adds a versioned span and one ReadyID/digest
	// pair per constituent; charge a fixed 32 bytes per constituent so the
	// admission remains conservative without encoding or allocating. Each entry
	// then has at most eight uint64 varints in blob form. AEAD contributes one
	// 16-byte tag per nonempty entry in the worst packing.
	frameBytes := 92 + 169
	if count > (int(^uint(0)>>1)-frameBytes)/32 ||
		!addAdmissionInt(&frameBytes, count*32) ||
		totalEntries > (int(^uint(0)>>1)-frameBytes)/80 ||
		!addAdmissionInt(&frameBytes, totalEntries*80) ||
		!addAdmissionInt(&frameBytes, plainBytes) ||
		nonemptyEntries > (int(^uint(0)>>1)-frameBytes)/16 ||
		!addAdmissionInt(&frameBytes, nonemptyEntries*16) {
		return nodeWaveAdmission{}, ErrBounds
	}
	events := 6
	if !addAdmissionInt(&events, totalEntries) ||
		uint64(frameBytes) > s.bounds.maxWaveBytes ||
		uint64(events) > s.bounds.maxSegmentEvents {
		return nodeWaveAdmission{}, ErrBounds
	}
	return nodeWaveAdmission{frameBytes: frameBytes, events: events}, nil
}

func (s *NodeStore) waveAdmissionsFit(current, next nodeWaveAdmission) bool {
	if s == nil || s.bounds.maxWaveBytes == 0 {
		return true
	}
	return next.frameBytes <= int(s.bounds.maxWaveBytes)-current.frameBytes &&
		next.events <= int(s.bounds.maxSegmentEvents)-current.events
}

func NewNodeSubmissionSequencer(store *NodeStore, capacity int) (*NodeSubmissionSequencer, error) {
	if store == nil || capacity < 2 || capacity&(capacity-1) != 0 || capacity > 1<<20 {
		return nil, ErrBounds
	}
	q := &NodeSubmissionSequencer{
		store: store, ring: make([]submissionRingSlot, capacity), mask: uint64(capacity - 1),
		wake: make(chan struct{}, 1), maintenanceWake: make(chan struct{}, 1), drained: make(chan struct{}), done: make(chan struct{}),
		monoEpoch: time.Now(),
	}
	q.persist = store.persistSequencedWave
	for i := range q.ring {
		q.ring[i].sequence.Store(uint64(i))
	}
	store.mu.Lock()
	if store.closingFlag.Load() || store.closed || store.closing {
		store.mu.Unlock()
		return nil, ErrClosed
	}
	if store.sequencer != nil {
		store.mu.Unlock()
		return nil, ErrInvalid
	}
	store.sequencer = q
	store.mu.Unlock()
	go q.run()
	return q, nil
}

func (q *NodeSubmissionSequencer) NodeMaintenanceWake() <-chan struct{} {
	if q == nil {
		return nil
	}
	return q.maintenanceWake
}

func (q *NodeSubmissionSequencer) SignalNodeMaintenance() {
	if q == nil || q.closed.Load() {
		return
	}
	select {
	case q.maintenanceWake <- struct{}{}:
	default:
	}
}

// Owns reports whether this sequencer is the sole submission owner installed
// on store. Adapters must prove this exact pointer binding before translating a
// portable group identity into its dense local log key.
func (q *NodeSubmissionSequencer) Owns(store *NodeStore) bool {
	return q != nil && store != nil && q.store == store
}

// ClaimMaintenanceLane reserves the single bounded background producer which
// may prepare checkpoint work for this device sequencer.
func (q *NodeSubmissionSequencer) ClaimMaintenanceLane() error {
	if q == nil || q.closed.Load() {
		return ErrClosed
	}
	if !q.maintenanceOwner.CompareAndSwap(false, true) {
		return ErrMaintenanceActive
	}
	return nil
}

// ReleaseMaintenanceLane releases a previously claimed producer after all of
// its accepted work has completed.
func (q *NodeSubmissionSequencer) ReleaseMaintenanceLane() {
	if q != nil {
		q.maintenanceOwner.Store(false)
	}
}

// SetWakeFor registers the execution owner of one caller-reserved submission
// cell. Registration is cold-path and publishes one immutable callback vector;
// ordinary completion loads only that cell's callback. The vector is retained
// for capacity-pressure and fatal-failure broadcasts.
// Passing nil removes owner without disturbing any other execution lane.
func (q *NodeSubmissionSequencer) SetWakeFor(owner *Submission, wake func()) {
	if q == nil || owner == nil {
		return
	}
	q.wakeMu.Lock()
	defer q.wakeMu.Unlock()
	if wake == nil {
		owner.wake.Store(nil)
	} else {
		owner.wake.Store(&nodeSequencerWake{owner: owner, fn: wake})
	}
	current := q.ownerWakes.Load()
	count := 0
	if current != nil {
		count = len(current.entries)
	}
	position := count
	if current != nil {
		for index := range current.entries {
			if current.entries[index].owner == owner {
				position = index
				break
			}
		}
	}
	if wake == nil && position == count {
		return
	}
	nextCount := count
	if wake == nil {
		nextCount--
	} else if position == count {
		nextCount++
	}
	if nextCount == 0 {
		q.ownerWakes.Store(nil)
		return
	}
	next := &nodeSequencerWakeSet{entries: make([]nodeSequencerWake, nextCount)}
	if wake == nil {
		copy(next.entries, current.entries[:position])
		copy(next.entries[position:], current.entries[position+1:])
	} else {
		if current != nil {
			copy(next.entries, current.entries)
		}
		next.entries[position] = nodeSequencerWake{owner: owner, fn: wake}
	}
	q.ownerWakes.Store(next)
}

func (q *NodeSubmissionSequencer) notifyOwner() {
	if wakes := q.ownerWakes.Load(); wakes != nil {
		for index := range wakes.entries {
			if wakes.entries[index].fn != nil {
				wakes.entries[index].fn()
			}
		}
	}
}

func (q *NodeSubmissionSequencer) signal() {
	if q.sleeping.Load() && q.sleeping.Swap(false) {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

func (q *NodeSubmissionSequencer) rejectSubmission(err error) (uint64, error) {
	q.stats.rejectedSubmissions.Add(1)
	if errors.Is(err, ErrSubmissionBackpressure) {
		q.stats.backpressureSubmissions.Add(1)
		// A refused cell has no completion of its own. Preserve the capacity
		// retry edge for every registered owner, including a rejection racing
		// with the worker's last completion or an idle ring.
		q.capacityWaiters.Store(true)
		q.signal()
	}
	return 0, err
}

func (q *NodeSubmissionSequencer) TrySubmit(submission *Submission) (uint64, error) {
	if q == nil {
		return 0, ErrInvalid
	}
	var pshard *sequencerProducerCounters
	if submission != nil {
		pshard = &q.stats.producers[producerShardIdx(submission.nodeReadyGroup())]
	} else {
		pshard = &q.stats.producers[0]
	}
	pshard.submissionAttempts.Add(1)
	if submission == nil || submission.done == nil {
		return q.rejectSubmission(ErrInvalid)
	}
	q.submitters.Add(1)
	defer func() {
		if q.submitters.Add(-1) == 0 && q.closed.Load() {
			q.drainOnce.Do(func() { close(q.drained) })
		}
	}()
	if fatal := q.fatal.Load(); fatal != nil {
		return q.rejectSubmission(errors.Join(ErrPersistenceUnknown, fatal.err))
	}
	if q.closed.Load() {
		return q.rejectSubmission(ErrClosed)
	}
	state := submission.state.Load()
	if state != submissionIdle {
		if state == submissionQueued || state == submissionWaiting {
			return q.rejectSubmission(ErrSubmissionPending)
		}
		return q.rejectSubmission(ErrInvalid)
	}
	if submission.kind == submissionReady {
		if _, err := q.store.readyWaveAdmission(submission.nodeReady()); err != nil {
			return q.rejectSubmission(err)
		}
	}
	if !submission.state.CompareAndSwap(submissionIdle, submissionQueued) {
		return q.rejectSubmission(ErrSubmissionPending)
	}
	if q.submitHookTest != nil {
		q.submitHookTest()
	}
	for attempt := 0; attempt < 32; attempt++ {
		position := q.tail.value.Load()
		// Unsigned subtraction is intentional: with capacity <= 2^20 and at
		// most capacity outstanding tickets, it remains correct across wrap.
		if position-q.head.value.Load() >= uint64(len(q.ring)) {
			submission.state.Store(submissionIdle)
			return q.rejectSubmission(ErrSubmissionBackpressure)
		}
		if q.tail.value.CompareAndSwap(position, position+1) {
			ticket := position + 1
			slot := &q.ring[position&q.mask]
			if q.claimedHookTest != nil {
				q.claimedHookTest()
			}
			slot.value = submission
			submission.queuedAt = q.monoNow() + 1
			submission.ticket.Store(ticket)
			pshard.acceptedSubmissions.Add(1)
			if submission.kind == submissionReady {
				pshard.readySubmissions.Add(1)
				seriesLength := submission.ReadySeriesLen()
				pshard.readySeriesSubmissions.Add(1)
				pshard.readyLogicalBatches.Add(uint64(seriesLength))
				if seriesLength == 1 {
					pshard.readySingletonSeriesSubmissions.Add(1)
				} else if seriesLength > 1 {
					pshard.readyMultiSeriesSubmissions.Add(1)
				}
				if seriesLength >= 1 && seriesLength <= MaxReadySeries {
					pshard.readySeriesHistogram[seriesLength].Add(1)
				}
			} else {
				pshard.controlSubmissions.Add(1)
			}
			// Publication lets the consumer complete this cell and its caller
			// immediately prepare it again. Never read the cell after this edge.
			slot.sequence.Store(ticket)
			q.signal()
			return ticket, nil
		}
	}
	submission.state.Store(submissionIdle)
	return q.rejectSubmission(ErrSubmissionBackpressure)
}

func (q *NodeSubmissionSequencer) peek() (*Submission, bool) {
	position := q.head.value.Load()
	if position == q.tail.value.Load() {
		return nil, false
	}
	slot := &q.ring[position&q.mask]
	if slot.sequence.Load() != position+1 {
		return nil, false
	}
	return slot.value, slot.value != nil
}

func (q *NodeSubmissionSequencer) pop() *Submission {
	position := q.head.value.Load()
	slot := &q.ring[position&q.mask]
	value := slot.value
	slot.value = nil
	slot.sequence.Store(position + uint64(len(q.ring)))
	q.head.value.Store(position + 1)
	return value
}

func submissionGroupSeen(items *[MaxPersistGroupBatches]*Submission, count int, group uint64) bool {
	for i := 0; i < count; i++ {
		if items[i].nodeReadyGroup() == group {
			return true
		}
	}
	return false
}

// hintCandidate identifies the syntactic shape of the volatile
// commit-only path. NodeStore still performs the authoritative term/vote,
// cursor, span, namespace, and poisoned-engine checks under its mutex. The
// sequencer uses this conservative shape only to keep an unrelated durable
// Ready from holding a completion that can otherwise be published in memory.
// Keeping the classification at a FIFO boundary preserves ticket order and
// lets all required Readies after the boundary retain their normal batching.
func (s *Submission) hintCandidate() bool {
	if s == nil || s.kind != submissionReady {
		return false
	}
	ready := s.nodeReady()
	seriesCount := ready.batchCount()
	if seriesCount < 1 || seriesCount > MaxReadySeries {
		// TrySubmit normally rejects this shape. Keep the scheduler classifier
		// defensive if caller-owned memory is mutated after acceptance so a
		// malformed value cannot make the ring worker index past the fixed array.
		return false
	}
	for index := 0; index < seriesCount; index++ {
		batch := ready.batchAt(index)
		if batch.MustSync || len(batch.Entries) != 0 || !canonicalEmptySnapshot(batch.Snapshot) {
			return false
		}
	}
	return true
}

func (q *NodeSubmissionSequencer) complete(s *Submission, err error) {
	wake := s.wake.Load()
	s.err = err
	previous := s.state.Swap(submissionComplete)
	if q.completeHookTest != nil {
		q.completeHookTest(s, previous)
	}
	if previous == submissionWaiting {
		// Wait registered before completion won. There is exactly one waiter
		// and no prior token, so this send cannot block or become stale across
		// Submission reuse. If completion displaced Queued, Wait observes
		// Complete directly and no notification is needed.
		s.done <- struct{}{}
	}
	// Capture the callback before publishing completion: the owner can reuse
	// or unregister this cell as soon as Complete becomes visible.
	if wake != nil && wake.fn != nil {
		wake.fn()
	}
}

func (q *NodeSubmissionSequencer) runWave(items *[MaxPersistGroupBatches]*Submission, ready *[MaxPersistGroupBatches]NodeReady, count int) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrSubmissionPanic
		}
	}()
	if count == 1 && items[0].kind != submissionReady {
		return q.observeControlPersist(items[0])
	}
	for i := 0; i < count; i++ {
		value := items[i].nodeReady()
		at := i
		for at > 0 && ready[at-1].GroupID > value.GroupID {
			ready[at] = ready[at-1]
			at--
		}
		ready[at] = value
	}
	if trace.IsEnabled() {
		// Trace-only classification preserves the normal durability policy. A
		// metadata wave still goes through the same synchronous persistence.
		name := "raft.persist.metadata"
		logical, entries := 0, 0
		for i := 0; i < count; i++ {
			for j := 0; j < ready[i].batchCount(); j++ {
				batch := ready[i].batchAt(j)
				logical++
				entries += len(batch.Entries)
				if batch.MustSync || len(batch.Entries) != 0 || !canonicalEmptySnapshot(batch.Snapshot) {
					name = "raft.persist.required"
				}
			}
		}
		ctx := context.Background()
		region := trace.StartRegion(ctx, name)
		defer region.End()
		trace.Logf(ctx, "raft.persist.wave", "groups=%d logical=%d entries=%d", count, logical, entries)
	}
	for {
		err = q.observeReadyPersist(ready[:count])
		if !errors.Is(err, ErrDurabilityBackpressure) {
			break
		}
		if waitErr := q.store.engine.WaitSeal(); waitErr != nil {
			err = errors.Join(ErrPersistenceUnknown, err, waitErr)
			break
		}
		// Backpressure without a pending seal means the background metadata
		// lane is replenishing reserves or checkpointing the catalog. Yield the
		// device sequencer so that maintenance can publish its fixed-size slot.
		time.Sleep(50 * time.Microsecond)
	}
	clear(ready[:count])
	return err
}

func (q *NodeSubmissionSequencer) failAccepted(err error) {
	for {
		s, ok := q.peek()
		if !ok {
			return
		}
		q.pop()
		q.complete(s, err)
	}
}

const (
	sequencerCoalesceWindow     = 40 * time.Microsecond
	sequencerConcurrentHold     = 20 * time.Millisecond
	sequencerCoalesceTargetWave = 8
)

func (q *NodeSubmissionSequencer) run() {
	defer close(q.done)
	var items [MaxPersistGroupBatches]*Submission
	var ready [MaxPersistGroupBatches]NodeReady
	var concurrentUntil time.Duration
	var coalesceTimer *time.Timer
	defer func() {
		if coalesceTimer != nil {
			coalesceTimer.Stop()
		}
	}()
	for {
		count := 0
		yielded := false
		var coalesceDeadline time.Duration
		var admission nodeWaveAdmission
		for count < len(items) {
			s, ok := q.peek()
			if !ok && count > 0 && items[0].kind == submissionReady && !items[0].hintCandidate() {
				if count == 1 && !yielded && concurrentUntil > 0 {
					// A just-completed wave wakes multiple independent owners. Give their
					// already-runnable work one scheduler turn before freezing a singleton
					// wave; never wait on a timer, missing group, or new arrival.
					yielded = true
					var backoff cpuwait.Backoff
					for range 7 {
						backoff.Spin()
					}
					continue
				}
				// Under active concurrent write load on a real disk-backed NodeStore,
				// give peer groups a short bounded window to join the same fdatasync
				// wave. Single-client sequential traffic never sets concurrentUntil
				// and pays zero wait.
				if count < sequencerCoalesceTargetWave && concurrentUntil > 0 &&
					q.store != nil && q.store.engine != nil && !q.closed.Load() {
					now := q.monoNow()
					if now < concurrentUntil {
						if coalesceDeadline == 0 {
							coalesceDeadline = now + sequencerCoalesceWindow
						}
						if remaining := coalesceDeadline - now; remaining > 0 {
							if coalesceTimer == nil {
								coalesceTimer = time.NewTimer(remaining)
							} else {
								coalesceTimer.Reset(remaining)
							}
							q.sleeping.Store(true)
							if _, readyNow := q.peek(); readyNow {
								q.sleeping.Store(false)
								if !coalesceTimer.Stop() {
									select {
									case <-coalesceTimer.C:
									default:
									}
								}
								continue
							}
							select {
							case <-q.wake:
								q.sleeping.Store(false)
								if !coalesceTimer.Stop() {
									select {
									case <-coalesceTimer.C:
									default:
									}
								}
								continue
							case <-coalesceTimer.C:
								q.sleeping.Store(false)
							}
						}
					} else {
						concurrentUntil = 0
					}
				}
			}
			if !ok || count > 0 && (items[0].kind != submissionReady || s.kind != submissionReady) ||
				count > 0 && items[0].kind == submissionReady &&
					items[0].hintCandidate() && !s.hintCandidate() ||
				s.kind == submissionReady && submissionGroupSeen(&items, count, s.nodeReadyGroup()) {
				break
			}
			if s.kind == submissionReady {
				next, admissionErr := q.store.readyWaveAdmission(s.nodeReady())
				if admissionErr != nil {
					// TrySubmit performs the same immutable geometry check before
					// publishing a ticket. Reaching this branch means caller-owned
					// Ready memory changed after acceptance: fail this wave rather
					// than letting it contaminate a later durability decision.
					items[count] = q.pop()
					count++
					break
				}
				if count > 0 && !q.store.waveAdmissionsFit(admission, next) {
					break
				}
				admission.frameBytes += next.frameBytes
				admission.events += next.events
			}
			items[count] = q.pop()
			count++
		}
		if count == 0 {
			if q.capacityWaiters.Swap(false) {
				q.notifyOwner()
			}
			if q.closed.Load() && q.head.value.Load() == q.tail.value.Load() {
				return
			}
			q.sleeping.Store(true)
			if q.capacityWaiters.Load() {
				q.sleeping.Store(false)
				continue
			}
			if q.closed.Load() && q.head.value.Load() == q.tail.value.Load() {
				q.sleeping.Store(false)
				return
			}
			if _, readyNow := q.peek(); readyNow {
				q.sleeping.Store(false)
				continue
			}
			<-q.wake
			q.sleeping.Store(false)
			continue
		}
		started := q.monoNow()
		q.observeSubmissionQueueWait(&items, count, started)
		readyWave := items[0].kind == submissionReady
		if readyWave {
			q.stats.readyWavesAttempted.Add(1)
		} else {
			q.stats.controlWavesAttempted.Add(1)
		}
		engineBefore, _ := q.engineAppendWitness()
		err := q.runWave(&items, &ready, count)
		engineAfter, appendedGroups := q.engineAppendWitness()
		engineDelta := q.observeEngineSequence(engineBefore, engineAfter, readyWave)
		finished := q.monoNow()
		waveDuration := sequencerDurationNanos(finished - started)
		if readyWave {
			q.stats.readyWaveDurationNanos.Add(waveDuration)
		} else {
			q.stats.controlWaveDurationNanos.Add(waveDuration)
		}
		q.observeWaveResult(&items, count, err, engineDelta, appendedGroups)
		if readyWave && engineDelta > 0 && count >= 2 {
			concurrentUntil = finished + sequencerConcurrentHold
		}
		fatal := errors.Is(err, ErrPersistenceUnknown) || errors.Is(err, ErrSubmissionPanic)
		completionErr := err
		if fatal {
			completionErr = errors.Join(ErrPersistenceUnknown, err)
		}
		for i := 0; i < count; i++ {
			q.complete(items[i], completionErr)
			items[i] = nil
		}
		if q.capacityWaiters.Swap(false) {
			q.notifyOwner()
		}
		if fatal {
			failure := &sequencerFailure{err: completionErr}
			q.fatal.CompareAndSwap(nil, failure)
			q.closed.Store(true)
			if q.submitters.Load() == 0 {
				q.drainOnce.Do(func() { close(q.drained) })
			}
			<-q.drained
			q.failAccepted(completionErr)
			q.notifyOwner()
			return
		}
	}
}

// Close rejects new submissions, waits for producers already inside TrySubmit,
// drains every accepted ticket exactly once, and then stops the worker. It does
// not close the underlying NodeStore.
func (q *NodeSubmissionSequencer) Close() error {
	if q == nil {
		return nil
	}
	q.stopOnce.Do(func() {
		q.closed.Store(true)
		if q.submitters.Load() == 0 {
			q.drainOnce.Do(func() { close(q.drained) })
		}
		<-q.drained
		q.signal()
	})
	<-q.done
	if failure := q.fatal.Load(); failure != nil {
		return errors.Join(ErrPersistenceUnknown, failure.err)
	}
	return nil
}
