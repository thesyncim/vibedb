package replicatedstate

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/replication"
)

// retiredCaptureBatchLimit bounds the records one applied entry reclaims from
// a retired split capture's backlog.
const retiredCaptureBatchLimit = 64

// partitionedTransitionCapture is implemented by split source captures. Its
// digest names the immutable split recipe the capture records for.
type partitionedTransitionCapture interface {
	PartitionerDigest() [sha256.Size]byte
}

// planSplitCaptureRetire decides the replicated outcome from the committed
// activation row alone, so every replica reaches the same result:
//   - no row: applied, nothing changes (the retirement is idempotent);
//   - a row naming another operation, plan or partitioner: index conflict;
//   - a row whose binding is still current (ownership not yet sealed): stale
//     fence, because an unsealed capture is never retired;
//   - otherwise the row is deleted in this entry's transaction.
func (m *Machine) planSplitCaptureRetire(plan commandPlan, command replication.CommandView, state State, snapshot pointSnapshot) (commandPlan, error) {
	retire, err := command.OpenSplitCaptureRetire()
	if err != nil {
		return commandPlan{}, err
	}
	raw, found, err := snapshot.appendRaw(nil, splitCaptureActivationKey[:])
	if err != nil {
		return commandPlan{}, err
	}
	if !found {
		plan.resultCode = ResultApplied
		return plan, nil
	}
	existing, err := openSplitCaptureActivation(raw)
	if err != nil {
		return commandPlan{}, err
	}
	if !retire.Names(existing.Command) {
		plan.resultCode = ResultIndexConflict
		return plan, nil
	}
	if existing.Command.BindingDigest == SplitCaptureBindingDigest(state.Binding) {
		plan.resultCode = ResultStaleFence
		return plan, nil
	}
	plan.systemRows = append(plan.systemRows, transactionRowMutation{key: splitCaptureActivationKey[:], delete: true})
	plan.splitCaptureRetired = true
	plan.resultCode = ResultApplied
	return plan, nil
}

// retireAppliedSplitCaptureLocked runs after the retirement entry is durable.
// The capture the deleted row attached records its terminal record (when it
// can still finish) and detaches; whatever it left in the reserved collection
// becomes this replica's retired backlog. A replica with nothing attached
// still reaches the same detached state.
func (m *Machine) retireAppliedSplitCaptureLocked() error {
	if m.capture != nil && m.capture == m.splitCapture {
		if err := m.detachRetiredSplitCaptureLocked(); err != nil {
			return err
		}
	}
	m.splitCaptureActivation, m.splitCapture = nil, nil
	m.markRetiredCaptureBacklogLocked()
	return nil
}

// detachRetiredSplitCaptureLocked finishes and detaches the attached split
// capture. A capture that cannot produce its terminal record (it is already
// stopped, or its own fence refuses the current publication) is detached
// without one: its activation is retired, so nothing reads the stream again.
func (m *Machine) detachRetiredSplitCaptureLocked() error {
	if finishing, ok := m.capture.(FinishingTransitionCapture); ok && !finishing.CaptureStopped() {
		published, err := m.publishCaptureFinishLocked(finishing)
		if err != nil && published {
			return errors.Join(ErrTransitionCapture, err)
		}
	}
	m.capture, m.captureBuffer, m.captureChanges, m.splitCapture = nil, nil, nil, nil
	return nil
}

// markRetiredCaptureBacklogLocked records a non-empty, unattached reserved
// collection as a retired split backlog.
func (m *Machine) markRetiredCaptureBacklogLocked() {
	if m.capture == nil && m.reservedCaptureTarget.Collection != nil && m.reservedCaptureTarget.Collection.Len() != 0 {
		m.retiredCaptureBacklog = true
	}
}

// prepareSplitCaptureActivationLocked runs before an accepted activation is
// persisted. It returns a local capture to adopt when one is already recording
// the activated partitioner. Any other split capture attached at this point
// has no current activation (its row was sealed or never committed); it is
// retired and its records drained so the new capture begins on an empty
// collection. A capture with a current activation or a non-split capture
// (such as a schema build) cannot be superseded by a split activation.
func (m *Machine) prepareSplitCaptureActivationLocked(command replication.CommandView) (TransitionCapture, error) {
	view, err := command.OpenSplitCaptureActivation()
	if err != nil {
		return nil, err
	}
	if m.capture != nil {
		partitioned, isPartitioned := m.capture.(partitionedTransitionCapture)
		owned := m.capture == m.splitCapture
		if m.splitCaptureActivation != nil || (!owned && !isPartitioned) {
			return nil, ErrSplitCaptureActivation
		}
		if !owned && partitioned.PartitionerDigest() == view.Command.PartitionerDigest &&
			!captureStopped(m.capture) {
			return m.capture, nil
		}
		if err := m.detachRetiredSplitCaptureLocked(); err != nil {
			return nil, err
		}
		m.markRetiredCaptureBacklogLocked()
	}
	collection := m.reservedCaptureTarget.Collection
	if !m.retiredCaptureBacklog && collection != nil && collection.Len() != 0 && m.recognizesSplitCaptureLocked() {
		m.retiredCaptureBacklog = true
	}
	return nil, m.drainRetiredCaptureLocked()
}

// recognizesSplitCaptureLocked reports whether the reserved collection's header
// record belongs to a split source capture.
func (m *Machine) recognizesSplitCaptureLocked() bool {
	collection := m.reservedCaptureTarget.Collection
	if m.options.SplitCaptureHeader == nil || collection == nil {
		return false
	}
	var zero [8]byte
	raw, found, err := collection.AppendRaw(nil, zero[:])
	return err == nil && found && m.options.SplitCaptureHeader(raw)
}

// drainRetiredCaptureStepLocked reclaims one bounded batch of the retired
// backlog after an applied entry. Without a backlog it performs no I/O.
func (m *Machine) drainRetiredCaptureStepLocked() error {
	if !m.retiredCaptureBacklog || m.schemaTransitioned {
		return nil
	}
	_, err := m.reclaimRetiredBacklogBatchLocked(retiredCaptureBatchLimit)
	return err
}

// drainRetiredCaptureLocked reclaims the whole retired backlog before a path
// that needs the reserved collection empty.
func (m *Machine) drainRetiredCaptureLocked() error {
	for m.retiredCaptureBacklog {
		if _, err := m.reclaimRetiredBacklogBatchLocked(retiredCaptureBatchLimit); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) reclaimRetiredBacklogBatchLocked(limit int) (bool, error) {
	collection := m.reservedCaptureTarget.Collection
	if m.capture != nil || collection == nil {
		return false, m.fail(ErrTransitionCapture)
	}
	if collection.Len() == 0 {
		m.retiredCaptureBacklog = false
		return true, nil
	}
	var zero [8]byte
	raw, found, err := collection.AppendRaw(nil, zero[:])
	if err != nil || !found {
		return false, m.fail(errors.Join(err, ErrTransitionCapture))
	}
	done, err := m.reclaimRetiredCaptureLocked(sha256.Sum256(raw), limit)
	if err != nil {
		return false, m.fail(err)
	}
	if done {
		m.retiredCaptureBacklog = false
	}
	return done, nil
}

// DrainRetiredCaptureBacklog reclaims every record a retired split capture
// left in the reserved collection. It is a cold control path for callers that
// need the collection empty before beginning their own capture.
func (m *Machine) DrainRetiredCaptureBacklog() error {
	if m == nil {
		return ErrTransitionCapture
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return err
	}
	return m.drainRetiredCaptureLocked()
}

// RetiredCaptureBacklog reports whether a retired split capture's records are
// still being reclaimed.
func (m *Machine) RetiredCaptureBacklog() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.retiredCaptureBacklog
}
