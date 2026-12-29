package raftmember

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

var (
	// ErrWALMaintenanceInProgress reports a Runtime call that would enter the
	// SQL apply owner or the WAL store while a WAL maintenance worker holds it.
	// It is retryable: the worker's completion reopens the lane and wakes it.
	ErrWALMaintenanceInProgress = errors.New("raftmember: WAL maintenance step in progress")
	// ErrWALMaintenancePanic is the sticky Runtime failure for a maintenance
	// worker that panicked.
	ErrWALMaintenancePanic = errors.New("raftmember: WAL maintenance worker panicked")
	// ErrWALGenerationStale reports a worker-built candidate discarded at the
	// owner-lane convergence barrier because Raft authority or the applied cut
	// moved after capture. The next cadence captures a fresh cut.
	ErrWALGenerationStale = errors.New("raftmember: WAL generation candidate is stale")
)

// WALGenerationDriverOptions enables automatic WAL generation replacement for
// a Runtime. The logical-tick lane only schedules work and performs state
// transitions; capture (seal and artifact scan), candidate build, and the
// publish/adopt/settle sequence all run on a maintenance worker. OnError is
// observational only.
type WALGenerationDriverOptions struct {
	IntervalTicks uint64
	Key           raftstore.Key
	OnError       func(error)
}

type walGenerationDriverState uint8

const (
	walGenIdle walGenerationDriverState = iota
	// walGenBuilding: a worker captures, prepares and builds one candidate.
	// The apply gate is closed from dispatch until the capture's seal releases
	// the SQL lock.
	walGenBuilding
	// walGenSettling: a worker publishes, adopts and settles the selection.
	// The lane's apply gate is closed, Raft storage reads are served from a
	// frozen view, and the append lane holds new persistence.
	walGenSettling
	// walGenActivationPending: the selection is durable but its settlement
	// failed. The settlement window stays closed and the next cadence tick
	// retries settlement on a worker.
	walGenActivationPending
	walGenStopped
)

type walGenerationDriver struct {
	interval  uint64
	ticks     uint64
	key       raftstore.Key
	workspace []byte
	onError   func(error)
	state     walGenerationDriverState
	// authority is the lane's Raft view when the in-flight capture was
	// dispatched. A completion is accepted only if it still holds.
	authority walGenerationAuthority
	// discarded counts candidates rejected by the convergence barrier.
	discarded uint64
	building  atomic.Pointer[raftstore.GenerationBuilder]
	stop      chan struct{}
	result    chan walGenerationBuildResult
	settled   chan walGenerationSettleResult
	worker    sync.WaitGroup
	stopOnce  sync.Once
}

type walGenerationAuthority struct {
	term    uint64
	lead    uint64
	applied uint64
}

type walGenerationBuildResult struct {
	preparation *clusterdriver.WALBasePreparation
	builder     *raftstore.GenerationBuilder
	checkpoint  uint64
	err         error
	panicked    bool
}

type walGenerationSettleResult struct {
	err error
	// pending reports that the selection is durable but not yet settled.
	pending  bool
	panicked bool
}

var walGenerationBuild = func(builder *raftstore.GenerationBuilder) error {
	_, err := builder.Build()
	return err
}

// ConfigureWALGeneration enables the production generation driver. It must be
// called by the exclusive Runtime owner before the Runtime is handed to Host.
func (runtime *Runtime) ConfigureWALGeneration(options WALGenerationDriverOptions) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if options.IntervalTicks == 0 || options.Key.ID == "" ||
		options.Key.Material == ([32]byte{}) || runtime.walGeneration != nil {
		return ErrRuntimeOwnership
	}
	runtime.walGeneration = newWALGenerationDriver(options)
	return nil
}

func clearWALKey(key *raftstore.Key) {
	clear(key.Material[:])
	clear(key.Wrapped)
}

func newWALGenerationDriver(options WALGenerationDriverOptions) *walGenerationDriver {
	key := options.Key
	key.Wrapped = append([]byte(nil), options.Key.Wrapped...)
	return &walGenerationDriver{
		interval:  options.IntervalTicks,
		key:       key,
		workspace: make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes),
		onError:   options.OnError,
		stop:      make(chan struct{}),
		result:    make(chan walGenerationBuildResult, 1),
		settled:   make(chan walGenerationSettleResult, 1),
	}
}

// walMaintenanceAsync reports whether this Runtime can keep its lane running
// while a maintenance worker holds the SQL owner or the WAL store. That needs
// the pipelined append lane (whose persistence can be held) and its owner
// wake. A synchronous Runtime persists and applies inline inside DriveReady,
// so it waits for each maintenance critical section instead.
func (runtime *Runtime) walMaintenanceAsync() bool {
	return runtime.pipelined != nil && runtime.nodePersistence == nil
}

// walMaintenanceWake returns the owner wake a worker calls after publishing a
// completion. It is captured at dispatch so a worker never reads Runtime
// fields that the lane may be clearing.
func (runtime *Runtime) walMaintenanceWake() func() {
	if p := runtime.pipelined; p != nil {
		return p.notifyOwner
	}
	return func() {}
}

// closeApplyGate excludes the lane from the SQL apply owner. Only the lane
// closes it, and only while no apply or settlement is in flight, so the lane
// can never already be inside apply when a worker takes the SQL lock. It also
// caches the published values that Status and PublishedLogicalEpochs report
// while the gate is closed: apply is excluded, so they cannot move.
func (runtime *Runtime) closeApplyGate() {
	runtime.gated.checkpointApplied = runtime.apply.CheckpointAppliedIndex()
	p, pr, o, s, r, g, ok := runtime.apply.PublishedLogicalEpochs()
	runtime.gated.epochs = [6]uint64{p, pr, o, s, r, g}
	runtime.gated.epochsOK = ok
	runtime.applyGate.Store(true)
}

// ApplyGated reports whether the lane is currently excluded from the SQL apply
// owner by an in-flight WAL maintenance step. Host holds queued proposals
// while it is true; the step's completion wakes the group.
func (runtime *Runtime) ApplyGated() bool {
	return runtime != nil && runtime.applyGate.Load()
}

// reserveReadyWithWALMaintenance keeps the ordinary admission path to the same
// single WAL headroom check. A fixed maintenance cadence alone cannot prevent
// exhaustion: a busy group can fill its WAL before the first scheduled tick,
// and a full reopened WAL cannot even tick to start periodic maintenance.
//
// Only at hard pressure, and only in an already empty input window, wait for
// the maintenance worker and select a freshly certified generation before
// accepting more Raft input. A full WAL cannot accept a Ready (and so cannot
// send heartbeats) until maintenance frees headroom, so this is backpressure,
// not a relaxed retention fence or a larger WAL; normal periodic maintenance
// never waits on the lane.
func (runtime *Runtime) reserveReadyWithWALMaintenance() error {
	err := runtime.wal.ReserveReady()
	if err == nil {
		return nil
	}
	return runtime.maintainWALAdmission(err)
}

// Keep the generation builder and error traversal off the ordinary Raft
// input stack. Healthy admission must retain ReserveReady's nil fast path.
func (runtime *Runtime) maintainWALAdmission(err error) error {
	if !errors.Is(err, raftstore.ErrFull) || runtime.walGeneration == nil {
		return err
	}
	driver := runtime.walGeneration
	switch driver.state {
	case walGenStopped:
		return err
	case walGenSettling, walGenActivationPending:
		if runtime.walMaintenanceAsync() {
			// The settlement window is already closed and its worker (or the
			// next cadence retry) frees headroom; its completion wakes the lane.
			if driver.state == walGenActivationPending {
				if dispatchErr := runtime.dispatchWALGenerationSettle(driver, nil, nil, true); dispatchErr != nil {
					return errors.Join(err, dispatchErr)
				}
			}
			return err
		}
		if driver.state == walGenSettling {
			runtime.consumeWALGenerationSettle(driver, <-driver.settled)
		}
		if driver.state == walGenActivationPending {
			runtime.consumeWALGenerationSettle(driver, runtime.settleWALGeneration(nil, nil, true))
		}
		if driver.state != walGenIdle {
			return err
		}
		return runtime.wal.ReserveReady()
	case walGenBuilding:
		// No selection was published by this worker. Retire its potentially
		// stale candidate before capturing the now-quiescent current cut.
		result := <-driver.result
		driver.state = walGenIdle
		if result.panicked {
			return runtime.fail(result.err)
		}
		if result.builder != nil {
			result.err = errors.Join(result.err, result.builder.Close())
		}
		if result.err != nil {
			return errors.Join(err, result.err)
		}
	}
	pressure := runtime.pipelined != nil
	if !runtime.walGenerationBuildWindow(pressure) {
		return err
	}
	result, ok := runtime.captureWALGenerationInline(driver)
	if !ok {
		// No newer certified base: do not hide a genuine capacity limit.
		return err
	}
	driver.ticks = 0
	if result.panicked {
		return runtime.fail(result.err)
	}
	if result.err != nil {
		return errors.Join(err, result.err)
	}
	if publishErr := runtime.publishBuiltWALGeneration(driver, result, pressure); publishErr != nil {
		return errors.Join(err, publishErr)
	}
	if driver.state != walGenIdle {
		return err
	}
	return runtime.wal.ReserveReady()
}

func (runtime *Runtime) tickWALGeneration() {
	driver := runtime.walGeneration
	if driver == nil {
		return
	}
	switch driver.state {
	case walGenStopped:
		return
	case walGenSettling:
		runtime.pollWALGenerationSettle(driver)
		return
	case walGenActivationPending:
		// Retry the durable selection's settlement on the worker. The
		// settlement window stays closed across the retry.
		if runtime.walMaintenanceAsync() {
			runtime.reportWALGenerationError(driver,
				runtime.dispatchWALGenerationSettle(driver, nil, nil, true))
			return
		}
		runtime.consumeWALGenerationSettle(driver, runtime.settleWALGeneration(nil, nil, true))
		return
	case walGenBuilding:
		select {
		case result := <-driver.result:
			driver.state = walGenIdle
			driver.ticks = 0
			runtime.reportWALGenerationError(driver,
				runtime.publishBuiltWALGeneration(driver, result, false))
		default:
		}
		return
	case walGenIdle:
	}
	driver.ticks++
	if driver.ticks < driver.interval {
		return
	}
	driver.ticks = 0
	runtime.reportWALGenerationError(driver, runtime.prepareWALGenerationBuild(driver))
}

func (runtime *Runtime) reportWALGenerationError(driver *walGenerationDriver, err error) {
	if err != nil && driver.onError != nil && runtime.failure == nil {
		driver.onError(err)
	}
}

// pollWALGenerationCompletion consumes a finished settlement while the apply
// gate is closed. DriveReady calls it behind the gate's single atomic load so
// the lane reopens on the worker's wake instead of the next cadence tick.
func (runtime *Runtime) pollWALGenerationCompletion() {
	if driver := runtime.walGeneration; driver != nil && driver.state == walGenSettling {
		runtime.pollWALGenerationSettle(driver)
	}
}

func (runtime *Runtime) pollWALGenerationSettle(driver *walGenerationDriver) {
	select {
	case result := <-driver.settled:
		runtime.consumeWALGenerationSettle(driver, result)
	default:
	}
}

// walGenerationCaptureEligible reports whether a capture can advance the
// retained base: the window is settled and the visible apply cut is beyond
// the current generation's base. It runs on the lane while the store is idle.
func (runtime *Runtime) walGenerationCaptureEligible(pressure bool) (bool, error) {
	if !runtime.walGenerationBuildWindow(pressure) {
		return false, nil
	}
	if _, err := runtime.WALRetentionInput(); err != nil {
		return false, err
	}
	baseIndex, err := runtime.wal.SnapshotIndex()
	if err != nil {
		return false, err
	}
	// A generation which cannot advance the retained base has no deletion
	// benefit. This also prevents idle runtimes from manufacturing generations.
	// A journal-durable apply can advance beyond the last folded certificate.
	// CaptureWALBase seals that exact settled apply before creating a candidate;
	// requiring the old certificate to advance first would strand compaction.
	return baseIndex != 0 && runtime.apply.Applied() > baseIndex, nil
}

func (runtime *Runtime) prepareWALGenerationBuild(driver *walGenerationDriver) error {
	eligible, err := runtime.walGenerationCaptureEligible(false)
	if err != nil || !eligible {
		return err
	}
	sealed := runtime.dispatchWALGenerationBuild(driver)
	if !runtime.walMaintenanceAsync() {
		// A synchronous Runtime applies inline in DriveReady and cannot skip a
		// gated apply, so it waits for the seal (not the scan or the build).
		<-sealed
	}
	return nil
}

// captureWALGenerationInline runs one capture and build to completion for the
// hard-pressure path, which holds the lane by design (see
// reserveReadyWithWALMaintenance).
func (runtime *Runtime) captureWALGenerationInline(driver *walGenerationDriver) (walGenerationBuildResult, bool) {
	baseIndex, err := runtime.wal.SnapshotIndex()
	if err != nil {
		return walGenerationBuildResult{err: err}, true
	}
	if baseIndex == 0 || runtime.apply.Applied() <= baseIndex {
		return walGenerationBuildResult{}, false
	}
	runtime.dispatchWALGenerationBuild(driver)
	result := <-driver.result
	driver.state = walGenIdle
	if result.err == nil && result.builder == nil {
		return result, false
	}
	return result, true
}

// dispatchWALGenerationBuild records the lane's authority, closes the apply
// gate, and starts one worker that captures, prepares and builds. The gate
// reopens when the capture's seal releases the SQL lock (or the worker exits
// earlier); the returned channel closes at that point.
func (runtime *Runtime) dispatchWALGenerationBuild(driver *walGenerationDriver) <-chan struct{} {
	status := runtime.node.Status()
	driver.authority = walGenerationAuthority{
		term: status.GetTerm(), lead: status.Lead, applied: runtime.apply.Applied(),
	}
	runtime.closeApplyGate()
	driver.state = walGenBuilding
	wal, apply, key, workspace := runtime.wal, runtime.apply, driver.key, driver.workspace
	gate, wake := &runtime.applyGate, runtime.walMaintenanceWake()
	sealed := make(chan struct{})
	var sealOnce sync.Once
	openGate := func() {
		sealOnce.Do(func() {
			gate.Store(false)
			close(sealed)
			wake()
		})
	}
	driver.worker.Add(1)
	go func() {
		defer driver.worker.Done()
		result := runWALGenerationBuild(driver, wal, apply, key, workspace, openGate)
		openGate()
		select {
		case driver.result <- result:
		case <-driver.stop:
			if result.builder != nil {
				_ = result.builder.Close()
			}
			return
		}
		wake()
	}()
	return sealed
}

// walGenerationCapture is the worker's capture step; tests wrap it.
var walGenerationCapture = func(
	apply *clusterdriver.ReplicatedApply, options clusterdriver.WALBaseCaptureOptions,
) (*clusterdriver.WALBasePreparation, error) {
	return apply.CaptureWALBase(options)
}

func walMaintenancePanic(recovered any) error {
	return fmt.Errorf("%w: %v", ErrWALMaintenancePanic, recovered)
}

func runWALGenerationBuild(
	driver *walGenerationDriver,
	wal *raftstore.Store,
	apply *clusterdriver.ReplicatedApply,
	key raftstore.Key,
	workspace []byte,
	sealed func(),
) (result walGenerationBuildResult) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if result.builder != nil {
				_ = result.builder.Close()
			}
			result = walGenerationBuildResult{err: walMaintenancePanic(recovered), panicked: true}
		}
	}()
	baseIndex, err := wal.SnapshotIndex()
	if err != nil {
		return walGenerationBuildResult{err: err}
	}
	preparation, err := walGenerationCapture(apply, clusterdriver.WALBaseCaptureOptions{
		Workspace: workspace, Sealed: sealed,
	})
	if err != nil {
		return walGenerationBuildResult{err: err}
	}
	input, err := preparation.GenerationInput()
	if err != nil {
		return walGenerationBuildResult{err: err}
	}
	if input.Snapshot.GetMetadata() == nil || baseIndex == 0 ||
		input.Snapshot.GetMetadata().GetIndex() <= baseIndex {
		return walGenerationBuildResult{}
	}
	checkpoint := input.Snapshot.GetMetadata().GetIndex()
	builder, err := PrepareWALGeneration(wal, apply, preparation, key)
	if err != nil {
		return walGenerationBuildResult{err: err}
	}
	result = walGenerationBuildResult{preparation: preparation, builder: builder, checkpoint: checkpoint}
	driver.building.Store(builder)
	defer driver.building.Store(nil)
	select {
	case <-driver.stop:
		builder.Cancel()
	default:
	}
	if err := walGenerationBuild(builder); err != nil {
		return walGenerationBuildResult{err: errors.Join(err, builder.Close())}
	}
	return result
}

// walGenerationAuthorityHolds is the explicit convergence barrier for a
// worker result: the candidate binds the cut captured at dispatch, so it is
// accepted only while the lane's Raft term, leader and applied cut still
// equal that capture. Anything else discards it; the next cadence retries.
func (runtime *Runtime) walGenerationAuthorityHolds(
	authority walGenerationAuthority, checkpoint uint64,
) bool {
	status := runtime.node.Status()
	return status.GetTerm() == authority.term && status.Lead == authority.lead &&
		authority.applied == checkpoint && runtime.apply.Applied() == checkpoint
}

func (runtime *Runtime) publishBuiltWALGeneration(
	driver *walGenerationDriver,
	result walGenerationBuildResult,
	pressure bool,
) error {
	if result.panicked {
		return runtime.fail(result.err)
	}
	if result.err != nil {
		return result.err
	}
	if result.builder == nil && result.preparation == nil {
		// The capture could not advance the retained base.
		return nil
	}
	if result.builder == nil || result.preparation == nil {
		return ErrWALUnavailable
	}
	closeBuilder := func() error { return result.builder.Close() }
	if !runtime.walGenerationAuthorityHolds(driver.authority, result.checkpoint) {
		driver.discarded++
		return errors.Join(ErrWALGenerationStale, closeBuilder())
	}
	if !runtime.walGenerationBuildWindow(pressure) {
		return errors.Join(raftstore.ErrGenerationSource, closeBuilder())
	}
	checkpoint, err := runtime.WALRetentionInput()
	if err != nil || checkpoint != result.checkpoint {
		return errors.Join(err, closeBuilder())
	}
	if err := runtime.apply.ValidateWALBasePreparation(result.preparation); err != nil {
		return errors.Join(err, closeBuilder())
	}
	if !runtime.walMaintenanceAsync() {
		runtime.consumeWALGenerationSettle(driver,
			runtime.settleWALGeneration(result.preparation, result.builder, false))
		return nil
	}
	if err := runtime.openWALSettlementWindow(); err != nil {
		return errors.Join(err, closeBuilder())
	}
	if pressure {
		// Hard pressure holds the lane by design; the window still covers a
		// selection that ends durable but unsettled.
		runtime.consumeWALGenerationSettle(driver,
			runtime.settleWALGeneration(result.preparation, result.builder, false))
		return nil
	}
	return runtime.dispatchWALGenerationSettle(driver, result.preparation, result.builder, false)
}

// openWALSettlementWindow freezes the lane's Raft storage reads at the store's
// exact stable log, holds the append lane, and closes the apply gate. The
// store is idle here: the window opens only in a settled (quiescent) cut with
// no worker running.
func (runtime *Runtime) openWALSettlementWindow() error {
	if runtime.walFrozen {
		return nil
	}
	view, err := runtime.wal.FrozenLogView()
	if err != nil {
		return err
	}
	if err := runtime.node.FreezeStorage(view); err != nil {
		return err
	}
	runtime.walFrozen = true
	runtime.pipelined.persistHold.Store(true)
	runtime.closeApplyGate()
	return nil
}

// dispatchWALGenerationSettle closes the settlement window and starts one
// worker that publishes, adopts and settles the selection. Inside the window
// the lane never enters the SQL apply owner (apply gate), never touches the
// WAL store (Raft reads a frozen view of the exact stable log), and the append
// lane holds new persistence so that log stays exact. Ticks, message steps,
// heartbeats and Ready capture continue. commitOnly retries the settlement of
// an already durable selection.
func (runtime *Runtime) dispatchWALGenerationSettle(
	driver *walGenerationDriver,
	preparation *clusterdriver.WALBasePreparation,
	builder *raftstore.GenerationBuilder,
	commitOnly bool,
) error {
	if err := runtime.openWALSettlementWindow(); err != nil {
		if builder != nil {
			err = errors.Join(err, builder.Close())
		}
		return err
	}
	driver.state = walGenSettling
	wake := runtime.walMaintenanceWake()
	settle := runtime.walGenerationSettleStep()
	driver.worker.Add(1)
	go func() {
		defer driver.worker.Done()
		result := settle(preparation, builder, commitOnly)
		select {
		case driver.settled <- result:
		case <-driver.stop:
			return
		}
		wake()
	}()
	return nil
}

func (runtime *Runtime) settleWALGeneration(
	preparation *clusterdriver.WALBasePreparation,
	builder *raftstore.GenerationBuilder,
	commitOnly bool,
) walGenerationSettleResult {
	return runtime.walGenerationSettleStep()(preparation, builder, commitOnly)
}

// walGenerationSettleHook runs inside the WAL store's activation fence,
// immediately before the SQL settlement; tests use it to hold or fail the
// settlement there. It is nil in production.
var walGenerationSettleHook func() error

// walGenerationSettler is the SQL settler handed to the WAL store.

type walGenerationSettler struct {
	apply *clusterdriver.ReplicatedApply
}

func (s walGenerationSettler) SettleGenerationActivation(activation raftstore.GenerationActivation) error {
	if hook := walGenerationSettleHook; hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	return s.apply.SettleGenerationActivation(activation)
}

func (s walGenerationSettler) CompleteGenerationActivation(completion raftstore.GenerationActivationCompletion) {
	s.apply.CompleteGenerationActivation(completion)
}

// walGenerationSettleStep binds the publish/adopt/settle sequence to the
// handles captured now, so a worker never reads Runtime fields.
func (runtime *Runtime) walGenerationSettleStep() func(
	*clusterdriver.WALBasePreparation, *raftstore.GenerationBuilder, bool,
) walGenerationSettleResult {
	wal, apply := runtime.wal, runtime.apply
	return func(
		preparation *clusterdriver.WALBasePreparation,
		builder *raftstore.GenerationBuilder,
		commitOnly bool,
	) (result walGenerationSettleResult) {
		defer func() {
			if recovered := recover(); recovered != nil {
				result = walGenerationSettleResult{err: walMaintenancePanic(recovered), panicked: true}
			}
		}()
		var closeErr error
		if !commitOnly {
			publishErr := PublishWALGeneration(wal, apply, preparation, builder)
			closeErr = builder.Close()
			adoptErr := wal.AdoptSelectedGeneration()
			if publishErr != nil {
				_, _, servingErr := wal.InitialState()
				return walGenerationSettleResult{
					err:     errors.Join(publishErr, closeErr, adoptErr),
					pending: adoptErr == nil || errors.Is(servingErr, raftstore.ErrGenerationActivationPending),
				}
			}
			if adoptErr != nil {
				return walGenerationSettleResult{err: errors.Join(adoptErr, closeErr), pending: true}
			}
		} else if err := wal.AdoptSelectedGeneration(); err != nil {
			return walGenerationSettleResult{err: err, pending: true}
		}
		if err := wal.CommitGenerationSelection(walGenerationSettler{apply: apply}); err != nil {
			return walGenerationSettleResult{err: errors.Join(err, closeErr), pending: true}
		}
		return walGenerationSettleResult{err: closeErr}
	}
}

// consumeWALGenerationSettle is the lane's state transition for a finished
// settlement. Only a settled (or never-selected) generation reopens the
// window; a durable but unsettled selection keeps the store fenced, so the
// lane keeps reading the frozen view and retries on the next cadence tick.
func (runtime *Runtime) consumeWALGenerationSettle(
	driver *walGenerationDriver,
	result walGenerationSettleResult,
) {
	if result.pending && !result.panicked {
		driver.state = walGenActivationPending
		runtime.reportWALGenerationError(driver, result.err)
		return
	}
	runtime.releaseWALSettlementWindow()
	driver.state = walGenIdle
	if result.panicked {
		_ = runtime.fail(result.err)
		return
	}
	runtime.reportWALGenerationError(driver, result.err)
}

// releaseWALSettlementWindow returns Raft reads to the store, releases held
// persistence, reopens apply, and wakes the lane so queued proposals and
// applies resume without waiting for a tick.
func (runtime *Runtime) releaseWALSettlementWindow() {
	if !runtime.walFrozen {
		return
	}
	runtime.walFrozen = false
	if runtime.node != nil {
		runtime.node.ThawStorage()
	}
	runtime.applyGate.Store(false)
	if p := runtime.pipelined; p != nil {
		p.persistHold.Store(false)
		signalPipelinedEdge(p.workerWake)
		p.notifyOwner()
	}
}

func (runtime *Runtime) walGenerationQuiescent() bool {
	if runtime == nil || runtime.node == nil ||
		runtime.node.Phase() != raftmodel.PhaseIdle ||
		(runtime.pipelined != nil && !runtime.pipelined.quiescent()) {
		return false
	}
	ready, err := runtime.node.HasReady()
	return err == nil && !ready
}

// settling reports a selection whose settlement window is open; schema
// quiescence must wait for it.
func (driver *walGenerationDriver) settling() bool {
	return driver != nil && (driver.state == walGenSettling || driver.state == walGenActivationPending)
}

// stopWALGeneration cancels a build, waits for every worker (a worker blocked in
// I/O is awaited, never abandoned while it holds a handle), and closes any
// unconsumed candidate. A settlement that finished unobserved is consumed so
// the lane's window is released; an unsettled selection stays durable and is
// settled by the next open (OpenBoundSQLWithApplyRecoveringGeneration).
func (runtime *Runtime) stopWALGeneration() {
	driver := runtime.walGeneration
	if driver == nil {
		return
	}
	driver.stopOnce.Do(func() { close(driver.stop) })
	if builder := driver.building.Load(); builder != nil {
		builder.Cancel()
	}
	driver.worker.Wait()
	select {
	case result := <-driver.result:
		if result.builder != nil {
			_ = result.builder.Close()
		}
	default:
	}
	select {
	case <-driver.settled:
	default:
	}
	runtime.releaseWALSettlementWindow()
	runtime.applyGate.Store(false)
	if driver.workspace != nil {
		clear(driver.workspace[:cap(driver.workspace)])
		driver.workspace = nil
	}
	driver.state = walGenStopped
}

// OpenBoundSQLWithApplyRecoveringGeneration is the production restart path.
// It settles an authenticated selecting generation before returning the same
// ordinary bound handles used by a clean startup.
func OpenBoundSQLWithApplyRecoveringGeneration(
	path string,
	wal *raftstore.Store,
	authority clusterdriver.ReplicatedAuthorityProfile,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
	opening ...clusterdriver.ReplicatedOpenOptions,
) (*sqldriver.Database, *clusterdriver.ReplicatedApply, error) {
	if wal == nil {
		return nil, nil, ErrWALUnavailable
	}
	if _, err := wal.PendingGenerationActivation(); err != nil {
		if errors.Is(err, raftstore.ErrGenerationActivationPending) {
			return OpenBoundSQLWithApply(path, wal, authority, expectedSQL, expectedApply, opening...)
		}
		return nil, nil, err
	}
	database, apply, err := OpenBoundSQLWithApplyForGenerationActivation(
		path, wal, authority, expectedSQL, expectedApply, opening...,
	)
	if err != nil {
		return nil, nil, err
	}
	if err := wal.CommitGenerationSelection(apply); err != nil {
		return nil, nil, errors.Join(err, apply.Close(), database.Close())
	}
	return database, apply, nil
}

// Hard-pressure maintenance holds the exclusive owner lane throughout build and
// publication. An uncaptured Ready has not consumed WAL credit or changed the
// durable cut; all captured append and apply work must still be settled.
func (runtime *Runtime) walGenerationBuildWindow(pressure bool) bool {
	if !pressure {
		return runtime.walGenerationQuiescent()
	}
	return runtime != nil && runtime.node != nil && runtime.node.Phase() == raftmodel.PhaseIdle &&
		runtime.pipelined != nil && runtime.pipelined.quiescent()
}
