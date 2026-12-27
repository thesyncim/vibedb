package raftstore

import (
	"sync/atomic"
	"time"
)

// NodeSubmissionSequencerStats is a detached, fixed-size diagnostics snapshot
// for one node submission lane. Counters are read from atomics, while queue,
// ownership and closed fields are current atomic or immutable gauges, so
// callers may collect the snapshot while producers and the worker are active.
// The ReadyWaveGroupHistogram index is the number of groups actually appended
// in an observed Ready frame, excluding idempotent retries; index zero is
// unused. Snapshot fields are sampled independently, so counter relationships
// need only hold after the relevant work has completed. QueueDepth is a bounded
// estimate of reserved tickets that have not been dequeued, excluding service.
//
// ReadyWavesSucceeded counts accepted Ready waves whose persistence call
// returned nil, including an exact idempotent retry which did not append.
// ReadyPersistAttempts/Successes/Failures count individual persistence calls,
// including backpressure retries and panics. Wave counters count the complete
// operation across those attempts. Wave duration includes retry waits; persist
// duration excludes waits between calls. Queue wait excludes wave service.
// ReadyDurableWaves and ReadyWaveGroupHistogram count only waves for which the
// underlying engine sequence advanced. ObservedAppendBarriers therefore
// reports successful append barriers rather than treating coalesced
// submissions as syncs. It excludes rotation and sealer metadata syncs, which
// do not advance the append sequence. A failed call may still contribute to
// these append counters if the engine advanced before the caller observed the
// error. Conversely, a poisoned engine suppresses its witness, so some
// post-sync failures contribute no append count. These are lower-bound
// observations, not total device sync counts or unknown-outcome resolution.
type NodeSubmissionSequencerStats struct {
	SubmissionAttempts      uint64
	AcceptedSubmissions     uint64
	RejectedSubmissions     uint64
	BackpressureSubmissions uint64
	ReadySubmissions        uint64
	ControlSubmissions      uint64
	ReadyQueueWaitNanos     uint64
	ControlQueueWaitNanos   uint64
	ReadyWavesAttempted     uint64
	ReadyPersistAttempts    uint64
	ReadyWavesSucceeded     uint64
	ReadyWavesFailed        uint64
	ReadyPersistSuccesses   uint64
	ReadyPersistFailures    uint64
	ReadyDurableWaves       uint64
	// ReadyLogicalBatches counts constituent logical Readies accepted by the
	// lane, while ReadySeriesSubmissions counts their physical submission
	// envelopes. A singleton ordinary Ready is one series of length one.
	ReadyLogicalBatches             uint64
	ReadySeriesSubmissions          uint64
	ReadySingletonSeriesSubmissions uint64
	ReadyMultiSeriesSubmissions     uint64
	ReadySeriesHistogram            [MaxReadySeries + 1]uint64
	// ReadyDurableLogicalBatches advances only when the engine append witness
	// proves that the corresponding physical wave reached the log.
	ReadyDurableLogicalBatches    uint64
	ReadyDurableSeriesSubmissions uint64
	ReadyDurableSeriesHistogram   [MaxReadySeries + 1]uint64
	FailedWaves                   uint64
	ControlWavesAttempted         uint64
	ControlPersistAttempts        uint64
	ControlWavesSucceeded         uint64
	ControlWavesFailed            uint64
	ControlPersistSuccesses       uint64
	ControlPersistFailures        uint64
	ObservedAppendBarriers        uint64
	ReadyObservedAppendBarriers   uint64
	ControlObservedAppendBarriers uint64
	ReadyPersistDurationNanos     uint64
	ControlPersistDurationNanos   uint64
	ReadyWaveDurationNanos        uint64
	ControlWaveDurationNanos      uint64
	ReadyWaveGroupHistogram       [MaxPersistGroupBatches + 1]uint64
	MultiGroupWaves               uint64
	QueueDepth                    uint64
	QueueCapacity                 uint64
	ActiveSubmitters              int64
	MaintenanceLaneClaimed        bool
	Closed                        bool
	CheckpointQueueSubmissions    uint64
	CheckpointQueueRejected       uint64
	CheckpointQueueWaitNanos      uint64
	CheckpointServiceNanos        uint64
}

// sequencerProducerCounters isolates producer-side atomic counters per shard
// so concurrent Raft groups never bounce a shared cache line on TrySubmit.
type sequencerProducerCounters struct {
	submissionAttempts              atomic.Uint64
	acceptedSubmissions             atomic.Uint64
	readySubmissions                atomic.Uint64
	readySeriesSubmissions          atomic.Uint64
	readyLogicalBatches             atomic.Uint64
	readySingletonSeriesSubmissions atomic.Uint64
	readyMultiSeriesSubmissions     atomic.Uint64
	controlSubmissions              atomic.Uint64
	readySeriesHistogram            [MaxReadySeries + 1]atomic.Uint64
	_                               [56]byte
}

const sequencerProducerShards = 16

func producerShardIdx(groupID uint64) uint64 {
	return (groupID * 0x9e3779b97f4a7c15) >> 60
}

// nodeSequencerCounters is kept separate from the public snapshot so no
// atomic values are copied. It also keeps the hot producer and worker paths
// allocation-free while Stats loads a detached value.
type nodeSequencerCounters struct {
	producers                     [sequencerProducerShards]sequencerProducerCounters
	rejectedSubmissions           atomic.Uint64
	backpressureSubmissions       atomic.Uint64
	readyQueueWaitNanos           atomic.Uint64
	controlQueueWaitNanos         atomic.Uint64
	readyWavesAttempted           atomic.Uint64
	readyPersistAttempts          atomic.Uint64
	readyWavesSucceeded           atomic.Uint64
	readyWavesFailed              atomic.Uint64
	readyPersistSuccesses         atomic.Uint64
	readyPersistFailures          atomic.Uint64
	readyDurableWaves             atomic.Uint64
	readyDurableLogicalBatches    atomic.Uint64
	readyDurableSeriesSubmissions atomic.Uint64
	readyDurableSeriesHistogram   [MaxReadySeries + 1]atomic.Uint64
	failedWaves                   atomic.Uint64
	controlWavesAttempted         atomic.Uint64
	controlPersistAttempts        atomic.Uint64
	controlWavesSucceeded         atomic.Uint64
	controlWavesFailed            atomic.Uint64
	controlPersistSuccesses       atomic.Uint64
	controlPersistFailures        atomic.Uint64
	observedAppendBarriers        atomic.Uint64
	readyObservedAppendBarriers   atomic.Uint64
	controlObservedAppendBarriers atomic.Uint64
	readyPersistDurationNanos     atomic.Uint64
	controlPersistDurationNanos   atomic.Uint64
	readyWaveDurationNanos        atomic.Uint64
	controlWaveDurationNanos      atomic.Uint64
	readyWaveGroupHistogram       [MaxPersistGroupBatches + 1]atomic.Uint64
	multiGroupWaves               atomic.Uint64
	checkpointQueueSubmissions    atomic.Uint64
	checkpointQueueRejected       atomic.Uint64
	checkpointQueueWaitNanos      atomic.Uint64
	checkpointServiceNanos        atomic.Uint64
}

// Stats returns a detached diagnostics snapshot without acquiring the node
// store or sequencer locks. It is safe to call concurrently with submission,
// persistence, checkpoint observation, and Close.
func (q *NodeSubmissionSequencer) Stats() NodeSubmissionSequencerStats {
	if q == nil {
		return NodeSubmissionSequencerStats{}
	}
	c := &q.stats
	var result NodeSubmissionSequencerStats
	for s := range c.producers {
		ps := &c.producers[s]
		result.SubmissionAttempts += ps.submissionAttempts.Load()
		result.AcceptedSubmissions += ps.acceptedSubmissions.Load()
		result.ReadySubmissions += ps.readySubmissions.Load()
		result.ReadySeriesSubmissions += ps.readySeriesSubmissions.Load()
		result.ReadyLogicalBatches += ps.readyLogicalBatches.Load()
		result.ReadySingletonSeriesSubmissions += ps.readySingletonSeriesSubmissions.Load()
		result.ReadyMultiSeriesSubmissions += ps.readyMultiSeriesSubmissions.Load()
		result.ControlSubmissions += ps.controlSubmissions.Load()
		for i := range result.ReadySeriesHistogram {
			result.ReadySeriesHistogram[i] += ps.readySeriesHistogram[i].Load()
		}
	}
	result.RejectedSubmissions = c.rejectedSubmissions.Load()
	result.BackpressureSubmissions = c.backpressureSubmissions.Load()
	result.ReadyQueueWaitNanos = c.readyQueueWaitNanos.Load()
	result.ControlQueueWaitNanos = c.controlQueueWaitNanos.Load()
	result.ReadyWavesAttempted = c.readyWavesAttempted.Load()
	result.ReadyPersistAttempts = c.readyPersistAttempts.Load()
	result.ReadyWavesSucceeded = c.readyWavesSucceeded.Load()
	result.ReadyWavesFailed = c.readyWavesFailed.Load()
	result.ReadyPersistSuccesses = c.readyPersistSuccesses.Load()
	result.ReadyPersistFailures = c.readyPersistFailures.Load()
	result.ReadyDurableWaves = c.readyDurableWaves.Load()
	for i := range result.ReadyDurableSeriesHistogram {
		result.ReadyDurableSeriesHistogram[i] = c.readyDurableSeriesHistogram[i].Load()
	}
	result.ReadyDurableLogicalBatches = c.readyDurableLogicalBatches.Load()
	result.ReadyDurableSeriesSubmissions = c.readyDurableSeriesSubmissions.Load()
	result.FailedWaves = c.failedWaves.Load()
	result.ControlWavesAttempted = c.controlWavesAttempted.Load()
	result.ControlPersistAttempts = c.controlPersistAttempts.Load()
	result.ControlWavesSucceeded = c.controlWavesSucceeded.Load()
	result.ControlWavesFailed = c.controlWavesFailed.Load()
	result.ControlPersistSuccesses = c.controlPersistSuccesses.Load()
	result.ControlPersistFailures = c.controlPersistFailures.Load()
	result.ObservedAppendBarriers = c.observedAppendBarriers.Load()
	result.ReadyObservedAppendBarriers = c.readyObservedAppendBarriers.Load()
	result.ControlObservedAppendBarriers = c.controlObservedAppendBarriers.Load()
	result.ReadyPersistDurationNanos = c.readyPersistDurationNanos.Load()
	result.ControlPersistDurationNanos = c.controlPersistDurationNanos.Load()
	result.ReadyWaveDurationNanos = c.readyWaveDurationNanos.Load()
	result.ControlWaveDurationNanos = c.controlWaveDurationNanos.Load()
	for i := range result.ReadyWaveGroupHistogram {
		result.ReadyWaveGroupHistogram[i] = c.readyWaveGroupHistogram[i].Load()
	}
	result.MultiGroupWaves = c.multiGroupWaves.Load()
	result.QueueCapacity = uint64(len(q.ring))
	// Read head first: tail-first sampling can subtract a newer head from an
	// older tail and underflow. Concurrent progress can still overestimate
	// depth, so bound the estimate by the fixed ring capacity.
	head := q.head.value.Load()
	result.QueueDepth = min(q.tail.value.Load()-head, result.QueueCapacity)
	result.ActiveSubmitters = q.submitters.Load()
	result.MaintenanceLaneClaimed = q.maintenanceOwner.Load()
	result.Closed = q.closed.Load()
	result.CheckpointQueueSubmissions = c.checkpointQueueSubmissions.Load()
	result.CheckpointQueueRejected = c.checkpointQueueRejected.Load()
	result.CheckpointQueueWaitNanos = c.checkpointQueueWaitNanos.Load()
	result.CheckpointServiceNanos = c.checkpointServiceNanos.Load()
	return result
}

// ObserveCheckpointQueueSubmission records one accepted checkpoint capture
// task. It is called by the node-wide checkpoint coordinator after its bounded
// channel accepts the task.
func (q *NodeSubmissionSequencer) ObserveCheckpointQueueSubmission() {
	if q != nil {
		q.stats.checkpointQueueSubmissions.Add(1)
	}
}

// ObserveCheckpointQueueRejected records a checkpoint capture task rejected
// by the bounded coordinator queue.
func (q *NodeSubmissionSequencer) ObserveCheckpointQueueRejected() {
	if q != nil {
		q.stats.checkpointQueueRejected.Add(1)
	}
}

// ObserveCheckpointQueueWait records time spent waiting in the checkpoint
// coordinator queue. Nonpositive durations are ignored so a wall-clock step
// cannot turn diagnostics into a huge unsigned value.
func (q *NodeSubmissionSequencer) ObserveCheckpointQueueWait(wait time.Duration) {
	if q != nil && wait > 0 {
		q.stats.checkpointQueueWaitNanos.Add(uint64(wait))
	}
}

// ObserveCheckpointService records time spent capturing one application
// checkpoint after it leaves the bounded queue.
func (q *NodeSubmissionSequencer) ObserveCheckpointService(duration time.Duration) {
	if q != nil && duration > 0 {
		q.stats.checkpointServiceNanos.Add(uint64(duration))
	}
}

func sequencerDurationNanos(duration time.Duration) uint64 {
	if duration <= 0 {
		return 0
	}
	return uint64(duration)
}

// engineAppendWitness is intentionally sampled only by the single sequencer
// worker. The engine samples sequence and actual appended group count under
// its write mutex, including synchronization with background sealer failures.
// Injected persistence functions which do not call the engine provide no
// append witness.
func (q *NodeSubmissionSequencer) engineAppendWitness() (sequence uint64, groups int) {
	if q == nil || q.store == nil || q.store.engine == nil {
		return 0, 0
	}
	return q.store.engine.AppendWitness()
}

func (q *NodeSubmissionSequencer) observeEngineSequence(before, after uint64, ready bool) uint64 {
	if after < before {
		return 0
	}
	delta := after - before
	if delta == 0 {
		return 0
	}
	q.stats.observedAppendBarriers.Add(delta)
	if ready {
		q.stats.readyObservedAppendBarriers.Add(delta)
	} else {
		q.stats.controlObservedAppendBarriers.Add(delta)
	}
	return delta
}

func (q *NodeSubmissionSequencer) monoNow() time.Duration {
	if q.monoEpoch.IsZero() {
		return 0
	}
	return time.Since(q.monoEpoch)
}

func (q *NodeSubmissionSequencer) observeReadyPersist(ready []NodeReady) (err error) {
	q.stats.readyPersistAttempts.Add(1)
	started := q.monoNow()
	// A panic bypasses the named return assignment. Count that attempt as a
	// failure while leaving the existing runWave recovery policy unchanged.
	err = ErrSubmissionPanic
	defer func() {
		q.stats.readyPersistDurationNanos.Add(sequencerDurationNanos(q.monoNow() - started))
		if err == nil {
			q.stats.readyPersistSuccesses.Add(1)
		} else {
			q.stats.readyPersistFailures.Add(1)
		}
	}()
	return q.persist(ready)
}

func (q *NodeSubmissionSequencer) observeControlPersist(s *Submission) (err error) {
	q.stats.controlPersistAttempts.Add(1)
	started := q.monoNow()
	err = ErrSubmissionPanic
	defer func() {
		q.stats.controlPersistDurationNanos.Add(sequencerDurationNanos(q.monoNow() - started))
		if err == nil {
			q.stats.controlPersistSuccesses.Add(1)
		} else {
			q.stats.controlPersistFailures.Add(1)
		}
	}()
	switch s.kind {
	case submissionBeginIncarnations:
		return q.store.beginIncarnationsSequenced(s.groups[:s.count], s.incarnations[:s.count])
	case submissionPersistIncarnations:
		return q.store.persistIncarnationsSequenced(s.incarnations[:s.count])
	case submissionRegisterGroup:
		incarnation, registerErr := q.store.registerGroupSequencedAt(s.descriptor, s.snapshot, s.registerIncarnation, s.replaces)
		if registerErr == nil {
			s.incarnations[0] = incarnation
			d, ok := q.store.descriptorForLogKey(incarnation.GroupID)
			if !ok {
				return ErrCorrupt
			}
			s.descriptor = d
			q.SignalNodeMaintenance()
		}
		return registerErr
	case submissionRetireGroup:
		retireErr := q.store.retireGroupSequenced(s.descriptor.GroupID)
		if retireErr == nil {
			q.SignalNodeMaintenance()
		}
		return retireErr
	case submissionDescriptorCatalog:
		return q.store.publishDescriptorCatalogReferenceLocked(s.catalog, true)
	case submissionTruncateDeadGroup:
		return q.store.truncateDeadLogKeySequenced(s.groups[0])
	case submissionCheckpoint:
		err = q.store.publishGroupCheckpointSequenced(s.groups[0], s.snapshot)
		if err == nil {
			q.SignalNodeMaintenance()
		}
		return err
	default:
		return ErrInvalid
	}
}

func (q *NodeSubmissionSequencer) observeSubmissionQueueWait(items *[MaxPersistGroupBatches]*Submission, count int, now time.Duration) {
	for i := 0; i < count; i++ {
		queuedAt := items[i].queuedAt
		if queuedAt <= 0 {
			continue
		}
		wait := now - (queuedAt - 1)
		if wait <= 0 {
			continue
		}
		if items[i].kind == submissionReady {
			q.stats.readyQueueWaitNanos.Add(uint64(wait))
		} else {
			q.stats.controlQueueWaitNanos.Add(uint64(wait))
		}
	}
}

func (q *NodeSubmissionSequencer) observeWaveResult(items *[MaxPersistGroupBatches]*Submission, count int, err error, engineDelta uint64, appendedGroups int) {
	if count == 0 {
		return
	}
	ready := items[0].kind == submissionReady
	if ready {
		if err == nil {
			q.stats.readyWavesSucceeded.Add(1)
		} else {
			q.stats.readyWavesFailed.Add(1)
			q.stats.failedWaves.Add(1)
		}
		if engineDelta != 0 {
			q.stats.readyDurableWaves.Add(engineDelta)
			// One runWave call submits one physical frame. Attribute every logical
			// Ready only when its appended group count proves that no outer item was
			// an earlier exact retry. Mixed retry/new waves remain a lower bound
			// because the scalar witness does not identify the appended items.
			if engineDelta == 1 && appendedGroups == count {
				logical := uint64(0)
				for index := 0; index < count; index++ {
					seriesLength := items[index].ReadySeriesLen()
					if seriesLength < 1 || seriesLength > MaxReadySeries {
						continue
					}
					logical += uint64(seriesLength)
					q.stats.readyDurableSeriesSubmissions.Add(1)
					q.stats.readyDurableSeriesHistogram[seriesLength].Add(1)
				}
				q.stats.readyDurableLogicalBatches.Add(logical)
			}
			// A production Ready wave appends at most one frame. If a test
			// persistence adapter appends more, the final witness cannot tell
			// us the earlier frames' group counts, so do not invent them.
			if engineDelta == 1 && appendedGroups > 0 && appendedGroups <= MaxPersistGroupBatches {
				q.stats.readyWaveGroupHistogram[appendedGroups].Add(1)
				if appendedGroups > 1 {
					q.stats.multiGroupWaves.Add(1)
				}
			}
		}
		return
	}
	if err == nil {
		q.stats.controlWavesSucceeded.Add(1)
	} else {
		q.stats.controlWavesFailed.Add(1)
		q.stats.failedWaves.Add(1)
	}
}
