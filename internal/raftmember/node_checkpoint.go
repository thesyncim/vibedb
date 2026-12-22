package raftmember

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	ErrNodeCheckpointCoordinator = errors.New("raftmember: node checkpoint coordinator unavailable")
	ErrNodeCheckpointPanic       = errors.New("raftmember: node checkpoint capture panicked")
	ErrNodeCheckpointDeclined    = errors.New("raftmember: node checkpoint declined")
)

// NodeCheckpointOptions enables asynchronous application checkpoints for one
// node-log Runtime. Logical ticks only schedule work; one shared coordinator
// performs bounded snapshot capture for every group attached to the device.
type NodeCheckpointOptions struct {
	IntervalTicks uint64
	OnError       func(error)
}

// NodeCheckpointCoordinator owns exactly one bounded state-checkpoint and
// metadata-maintenance worker for a node durability sequencer. It deliberately
// does not own the sequencer or any Runtime. Close drains accepted capture
// tasks before stopping and releases the maintenance lane last.
type NodeCheckpointCoordinator struct {
	sequencer      *raftstore.NodeSubmissionSequencer
	queue          chan *nodeCheckpointTask
	done           chan struct{}
	workspace      []byte
	mu             sync.Mutex
	closing        bool
	release        sync.Once
	maintenanceErr error
	hold           atomic.Pointer[NodeCheckpointHold]
	// stragglerMu guards urgentStragglers: log keys pinning an old sealed
	// segment while newer dead segments are trapped behind it.
	stragglerMu      sync.RWMutex
	urgentStragglers map[uint64]struct{}
}

// NodeCheckpointHold reports whether a captured application checkpoint of
// node-log group logKey at checkpointIndex must wait before it is published.
// Publishing a checkpoint truncates the group's log through checkpointIndex,
// so a hold keeps those entries readable. It runs on the Raft tick and Ready
// lanes for every attempt while held: it must not block, allocate, or take
// locks shared with persistence. The holder owns the bound that releases it.
type NodeCheckpointHold func(logKey, checkpointIndex uint64) bool

// SetCheckpointHold installs or (with nil) removes the node-wide checkpoint
// hold. A captured checkpoint stays pending while the hold returns true.
func (c *NodeCheckpointCoordinator) SetCheckpointHold(hold NodeCheckpointHold) {
	if c == nil {
		return
	}
	if hold == nil {
		c.hold.Store(nil)
		return
	}
	c.hold.Store(&hold)
}

func (c *NodeCheckpointCoordinator) checkpointHeld(logKey, checkpointIndex uint64) bool {
	if c == nil {
		return false
	}
	hold := c.hold.Load()
	return hold != nil && (*hold)(logKey, checkpointIndex)
}

type nodeCheckpointTask struct {
	apply    *sqldriver.ReplicatedApply
	result   chan nodeCheckpointBuildResult
	queuedAt time.Time
}

type nodeCheckpointBuildResult struct {
	preparation *sqldriver.WALBasePreparation
	snapshot    *pb.Snapshot
	err         error
}

// NewNodeCheckpointCoordinator creates the single cold maintenance worker for
// one node. pendingGroups bounds memory and admission; the workspace is reused
// serially across all captures and never retained by a result.
func NewNodeCheckpointCoordinator(sequencer *raftstore.NodeSubmissionSequencer, pendingGroups int) (*NodeCheckpointCoordinator, error) {
	if sequencer == nil || pendingGroups < 1 || pendingGroups > 1<<20 {
		return nil, ErrNodeCheckpointCoordinator
	}
	if err := sequencer.ClaimMaintenanceLane(); err != nil {
		return nil, errors.Join(ErrNodeCheckpointCoordinator, err)
	}
	c := &NodeCheckpointCoordinator{
		sequencer: sequencer,
		queue:     make(chan *nodeCheckpointTask, pendingGroups),
		done:      make(chan struct{}),
		workspace: make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes),
	}
	go c.run()
	// Existing descriptors may have been loaded before this coordinator was
	// attached. The same coalesced edge handles that initial cold check and all
	// later durable registrations/checkpoints.
	sequencer.SignalNodeMaintenance()
	return c, nil
}

func (c *NodeCheckpointCoordinator) run() {
	var retryTimer *time.Timer
	var retry <-chan time.Time
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
		close(c.done)
	}()
	wake := c.sequencer.NodeMaintenanceWake()
	for {
		// Snapshot capture is the coordinator's latency-sensitive responsibility.
		// Drain an already queued capture before selecting another coalesced
		// maintenance edge or retry.
		select {
		case task, ok := <-c.queue:
			if !ok {
				for task := range c.queue {
					c.process(task)
				}
				return
			}
			c.process(task)
			continue
		default:
		}
		select {
		case task, ok := <-c.queue:
			if !ok {
				// submit serializes with Close, so this drains every accepted
				// task without allowing a producer to race a closed channel.
				for task := range c.queue {
					c.process(task)
				}
				return
			}
			c.process(task)
		case <-wake:
			if c.isClosing() {
				continue
			}
			c.maintain(&retryTimer, &retry)
		case <-retry:
			retryTimer = nil
			retry = nil
			if c.isClosing() {
				continue
			}
			c.maintain(&retryTimer, &retry)
		}
	}
}

func (c *NodeCheckpointCoordinator) process(task *nodeCheckpointTask) {
	dequeuedAt := time.Now()
	if !task.queuedAt.IsZero() {
		c.sequencer.ObserveCheckpointQueueWait(dequeuedAt.Sub(task.queuedAt))
	}
	serviceStarted := time.Now()
	result := c.capture(task.apply)
	c.sequencer.ObserveCheckpointService(time.Since(serviceStarted))
	task.result <- result
}

func (c *NodeCheckpointCoordinator) isClosing() bool {
	c.mu.Lock()
	closing := c.closing
	c.mu.Unlock()
	return closing
}

func nodeMaintenanceDeferred(err error) bool {
	if err == nil || errors.Is(err, raftstore.ErrPersistenceUnknown) ||
		errors.Is(err, raftstore.ErrCorrupt) || errors.Is(err, seglog.ErrCorrupt) {
		return false
	}
	return errors.Is(err, raftstore.ErrSubmissionBackpressure) ||
		errors.Is(err, raftstore.ErrDurabilityBackpressure) ||
		errors.Is(err, seglog.ErrBackpressure) ||
		errors.Is(err, seglog.ErrBounds)
}

func (c *NodeCheckpointCoordinator) maintain(retryTimer **time.Timer, retry *<-chan time.Time) {
	err := c.sequencer.MaintainNodeLog()
	deferred := nodeMaintenanceDeferred(err)
	if err == nil {
		c.clearUrgentStragglers()
		if *retryTimer != nil {
			(*retryTimer).Stop()
			*retryTimer = nil
			*retry = nil
		}
		return
	}
	if deferred {
		if errors.Is(err, seglog.ErrBounds) {
			c.refreshUrgentStragglers()
		}
		if c.sequencer.NodeMaintenanceRetryNeeded() && *retryTimer == nil {
			*retryTimer = time.NewTimer(time.Second)
			*retry = (*retryTimer).C
		}
		return
	}
	if *retryTimer != nil {
		(*retryTimer).Stop()
		*retryTimer = nil
		*retry = nil
	}
	c.mu.Lock()
	if c.maintenanceErr == nil {
		c.maintenanceErr = err
	}
	c.mu.Unlock()
}

func (c *NodeCheckpointCoordinator) refreshUrgentStragglers() {
	if c == nil || c.sequencer == nil {
		return
	}
	pins, blockedDead := c.sequencer.OldestSealedStragglers(2)
	c.stragglerMu.Lock()
	defer c.stragglerMu.Unlock()
	if blockedDead == 0 || len(pins) == 0 {
		clear(c.urgentStragglers)
		return
	}
	if c.urgentStragglers == nil {
		c.urgentStragglers = make(map[uint64]struct{}, len(pins))
	} else {
		clear(c.urgentStragglers)
	}
	for _, pin := range pins {
		c.urgentStragglers[pin.GroupID] = struct{}{}
	}
}

func (c *NodeCheckpointCoordinator) clearUrgentStragglers() {
	if c == nil {
		return
	}
	c.stragglerMu.Lock()
	clear(c.urgentStragglers)
	c.stragglerMu.Unlock()
}

func (c *NodeCheckpointCoordinator) consumeStragglerUrgent(logKey uint64) bool {
	if c == nil || logKey == 0 {
		return false
	}
	c.stragglerMu.RLock()
	_, urgent := c.urgentStragglers[logKey]
	c.stragglerMu.RUnlock()
	if !urgent {
		return false
	}
	c.stragglerMu.Lock()
	_, urgent = c.urgentStragglers[logKey]
	if urgent {
		delete(c.urgentStragglers, logKey)
	}
	c.stragglerMu.Unlock()
	return urgent
}

// MaintenanceError returns the first non-deferred error observed by the
// coordinator's metadata worker. Descriptor and reclaim backpressure are
// expected bounded deferrals and are not retained. The returned error keeps
// its original wrapping and sentinel identity for callers that need to report
// corruption or an unknown persistence outcome.
func (c *NodeCheckpointCoordinator) MaintenanceError() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	err := c.maintenanceErr
	c.mu.Unlock()
	return err
}

func (c *NodeCheckpointCoordinator) capture(apply *sqldriver.ReplicatedApply) (result nodeCheckpointBuildResult) {
	defer func() {
		if recovered := recover(); recovered != nil {
			result = nodeCheckpointBuildResult{err: fmt.Errorf("%w: %v", ErrNodeCheckpointPanic, recovered)}
		}
	}()
	preparation, err := apply.CaptureWALBase(sqldriver.WALBaseCaptureOptions{Workspace: c.workspace})
	if err != nil {
		return nodeCheckpointBuildResult{err: err}
	}
	snapshot, err := preparation.SnapshotBase()
	if err != nil {
		return nodeCheckpointBuildResult{err: err}
	}
	return nodeCheckpointBuildResult{preparation: preparation, snapshot: snapshot}
}

func (c *NodeCheckpointCoordinator) submit(task *nodeCheckpointTask) error {
	if c == nil || task == nil || task.apply == nil || task.result == nil {
		return ErrNodeCheckpointCoordinator
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return ErrNodeCheckpointCoordinator
	}
	task.queuedAt = time.Now()
	select {
	case c.queue <- task:
		c.sequencer.ObserveCheckpointQueueSubmission()
		return nil
	default:
		c.sequencer.ObserveCheckpointQueueRejected()
		return raftstore.ErrSubmissionBackpressure
	}
}

func (c *NodeCheckpointCoordinator) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if !c.closing {
		c.closing = true
		close(c.queue)
	}
	c.mu.Unlock()
	<-c.done
	c.release.Do(c.sequencer.ReleaseMaintenanceLane)
	return c.MaintenanceError()
}

type nodeCheckpointPhase uint8

const (
	nodeCheckpointIdle nodeCheckpointPhase = iota
	nodeCheckpointBuilding
	nodeCheckpointPending
	nodeCheckpointSubmitted
)

type nodeCheckpointDriver struct {
	coordinator *NodeCheckpointCoordinator
	interval    uint64
	ticks       uint64
	onError     func(error)
	task        nodeCheckpointTask
	result      nodeCheckpointBuildResult
	phase       nodeCheckpointPhase
	// deferred marks a pending capture whose log reference met capacity
	// backpressure. It is resubmitted one checkpoint interval later, not on
	// every Ready, so a node log under maintenance is not hammered.
	deferred bool
}

// ConfigureNodeCheckpointing attaches one Runtime to the node-wide checkpoint
// worker. It must be configured by the exclusive owner before Host adoption.
func (runtime *Runtime) ConfigureNodeCheckpointing(coordinator *NodeCheckpointCoordinator, options NodeCheckpointOptions) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if runtime.nodePersistence == nil || coordinator == nil ||
		coordinator.sequencer != runtime.nodePersistence.sequencer ||
		options.IntervalTicks == 0 || runtime.nodeCheckpoint != nil {
		return ErrRuntimeOwnership
	}
	runtime.nodeCheckpoint = &nodeCheckpointDriver{
		coordinator: coordinator,
		interval:    options.IntervalTicks,
		onError:     options.OnError,
		task:        nodeCheckpointTask{result: make(chan nodeCheckpointBuildResult, 1)},
	}
	return nil
}

func (runtime *Runtime) driveNodeCheckpoint(advanceClock bool) error {
	driver := runtime.nodeCheckpoint
	if driver == nil {
		return nil
	}
	switch driver.phase {
	case nodeCheckpointSubmitted:
		_, done, err := runtime.nodePersistence.pollCheckpoint()
		if !done {
			return nil
		}
		switch nodeCheckpointOutcome(err) {
		case nodeCheckpointPublished:
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			return nil
		case nodeCheckpointDeferred:
			// The log references nothing new; the same capture is
			// revalidated and resubmitted after one interval, and the retry
			// adopts the checkpoint object an earlier attempt already wrote.
			runtime.reportNodeCheckpointError(err)
			driver.phase = nodeCheckpointPending
			driver.deferred = true
			driver.ticks = 0
			// Capacity is returned by node maintenance; wake it now rather
			// than at the next idle interval, which a deferred capture skips.
			driver.coordinator.sequencer.SignalNodeMaintenance()
			return nil
		case nodeCheckpointSuperseded:
			runtime.reportNodeCheckpointError(errors.Join(ErrNodeCheckpointDeclined, err))
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			return nil
		default:
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			runtime.reportNodeCheckpointError(err)
			return err
		}
	case nodeCheckpointBuilding:
		select {
		case driver.result = <-driver.task.result:
			driver.phase = nodeCheckpointPending
		default:
			return nil
		}
	}
	if driver.phase == nodeCheckpointPending && driver.deferred {
		if !advanceClock {
			return nil
		}
		if driver.ticks++; driver.ticks < driver.interval {
			return nil
		}
		driver.ticks = 0
		driver.deferred = false
		driver.coordinator.sequencer.SignalNodeMaintenance()
	}
	if driver.phase == nodeCheckpointPending {
		result := &driver.result
		if result.err != nil {
			runtime.reportNodeCheckpointError(result.err)
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			return nil
		}
		if result.preparation == nil || result.snapshot == nil {
			runtime.reportNodeCheckpointError(sqldriver.ErrWALBasePreparation)
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			return nil
		}
		// A held capture stays pending at its fixed index; it is revalidated
		// below once released, so a stale preparation is never published.
		if driver.coordinator.checkpointHeld(runtime.nodePersistence.group, result.snapshot.GetMetadata().GetIndex()) {
			return nil
		}
		if err := runtime.apply.ValidateWALBasePreparation(result.preparation); err != nil {
			runtime.reportNodeCheckpointError(err)
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			return nil
		}
		if !confStateHasMember(result.snapshot.GetMetadata().GetConfState(), runtime.identity.MemberID) {
			// The capture applied this replica's own removal. The node base
			// must name the local member, so a retiring replica keeps its
			// current base until its owner retires the group.
			runtime.reportNodeCheckpointError(fmt.Errorf(
				"%w: checkpoint %d ConfState %v excludes local member %d",
				ErrNodeCheckpointDeclined, result.snapshot.GetMetadata().GetIndex(),
				result.snapshot.GetMetadata().GetConfState(), runtime.identity.MemberID))
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			return nil
		}
		baseIndex, err := runtime.nodePersistence.stable.CheckpointIndex()
		if err != nil {
			return err
		}
		if baseIndex == 0 || result.snapshot.GetMetadata() == nil {
			return sqldriver.ErrWALBasePreparation
		}
		if result.snapshot.GetMetadata().GetIndex() <= baseIndex {
			driver.phase = nodeCheckpointIdle
			driver.result = nodeCheckpointBuildResult{}
			return nil
		}
		// Apply does not wait for a commit-only append, so the capture can
		// hold an entry whose commit the store has not heard of yet and would
		// refuse. That append is already queued; publish after it lands.
		if _, commit, err := runtime.nodePersistence.stable.LogBounds(); err != nil {
			return err
		} else if commit < result.snapshot.GetMetadata().GetIndex() {
			return nil
		}
		if _, err = runtime.nodePersistence.submitCheckpoint(result.snapshot); err != nil {
			if errors.Is(err, raftstore.ErrSubmissionBackpressure) {
				return nil
			}
			return err
		}
		driver.phase = nodeCheckpointSubmitted
		return nil
	}
	if !advanceClock {
		return nil
	}
	driver.ticks++
	if driver.ticks < driver.interval && !driver.coordinator.consumeStragglerUrgent(runtime.nodePersistence.group) {
		return nil
	}
	driver.ticks = 0
	// The shared node log may become reclaimable only after additional seals.
	// Reuse the configured checkpoint cadence as a coalesced maintenance edge,
	// even when this group's application state needs no new snapshot.
	driver.coordinator.sequencer.SignalNodeMaintenance()
	if !runtime.walGenerationQuiescent() {
		return nil
	}
	baseIndex, err := runtime.nodePersistence.stable.CheckpointIndex()
	if err != nil {
		return err
	}
	if baseIndex == 0 || runtime.apply.Applied() <= baseIndex {
		return nil
	}
	if !confStateHasMember(runtime.node.Published().ConfState, runtime.identity.MemberID) {
		// A removed replica has no publishable base; skip the capture scan.
		return nil
	}
	driver.task.apply = runtime.apply
	if err = driver.coordinator.submit(&driver.task); err != nil {
		if errors.Is(err, raftstore.ErrSubmissionBackpressure) {
			driver.ticks = driver.interval
			return nil
		}
		runtime.reportNodeCheckpointError(err)
		return nil
	}
	driver.phase = nodeCheckpointBuilding
	return nil
}

type nodeCheckpointResult uint8

const (
	nodeCheckpointPublished nodeCheckpointResult = iota
	nodeCheckpointDeferred
	nodeCheckpointSuperseded
	nodeCheckpointFatal
)

// nodeCheckpointOutcome classifies a completed checkpoint submission. Capacity
// backpressure and a checkpoint object that could not be written defer the same
// capture; a store refusal because the group moved
// past the capture (retired or replaced log key, newer base, removed local
// member) declines it. Everything else, including an invalid transition,
// corruption, and an unknown persistence outcome, fails the Runtime. A
// checkpoint wave the log rejected for a bound arrives as ErrInvalid, as for
// every group wave, and stays fatal; only the reclaim pass treats a bound as a
// retry (nodeMaintenanceDeferred).
func nodeCheckpointOutcome(err error) nodeCheckpointResult {
	switch {
	case err == nil:
		return nodeCheckpointPublished
	case errors.Is(err, raftstore.ErrPersistenceUnknown), errors.Is(err, raftstore.ErrCorrupt),
		errors.Is(err, seglog.ErrCorrupt), errors.Is(err, raftstore.ErrInvalid):
		return nodeCheckpointFatal
	case errors.Is(err, raftstore.ErrGroupSuperseded):
		return nodeCheckpointSuperseded
	case errors.Is(err, raftstore.ErrDurabilityBackpressure), errors.Is(err, raftstore.ErrSubmissionBackpressure),
		errors.Is(err, raftstore.ErrCheckpointUnwritten):
		return nodeCheckpointDeferred
	default:
		return nodeCheckpointFatal
	}
}

func confStateHasMember(conf *pb.ConfState, member uint64) bool {
	return member != 0 && (slices.Contains(conf.GetVoters(), member) || slices.Contains(conf.GetLearners(), member))
}

func (runtime *Runtime) reportNodeCheckpointError(err error) {
	if err != nil && runtime.nodeCheckpoint != nil && runtime.nodeCheckpoint.onError != nil {
		runtime.nodeCheckpoint.onError(err)
	}
}

func (driver *nodeCheckpointDriver) stopAndWait(persistence *NodeRuntimePersistence) error {
	if driver == nil {
		return nil
	}
	var err error
	switch driver.phase {
	case nodeCheckpointBuilding:
		driver.result = <-driver.task.result
	case nodeCheckpointSubmitted:
		_, err = persistence.waitCheckpoint()
	}
	driver.phase = nodeCheckpointIdle
	driver.result = nodeCheckpointBuildResult{}
	driver.deferred = false
	driver.task.apply = nil
	return err
}
