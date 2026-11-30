package splitcontroller

import (
	"crypto/sha256"
	"fmt"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// SourceRelease is what the source group's replicated rows say about the
// operation's source-side state at the observed applied index. It is the only
// input that decides whether a split may complete: the capture is retired
// exactly when the activation row no longer names the operation, and the
// operation's sessions are released exactly when their topology headers are
// absent. Observed is false when no replica read these rows; such an
// observation never completes a split.
type SourceRelease struct {
	Observed       bool
	CaptureActive  bool
	PruneSession   bool
	CaptureSession bool
}

const (
	sourceReleaseObserved uint8 = 1 << iota
	sourceReleaseCaptureActive
	sourceReleasePruneSession
	sourceReleaseCaptureSession
	sourceReleaseMask = sourceReleaseObserved | sourceReleaseCaptureActive |
		sourceReleasePruneSession | sourceReleaseCaptureSession
)

func (release SourceRelease) wire() uint8 {
	if !release.Observed {
		return 0
	}
	bits := sourceReleaseObserved
	if release.CaptureActive {
		bits |= sourceReleaseCaptureActive
	}
	if release.PruneSession {
		bits |= sourceReleasePruneSession
	}
	if release.CaptureSession {
		bits |= sourceReleaseCaptureSession
	}
	return bits
}

func openSourceRelease(bits uint8) (SourceRelease, error) {
	if bits&^sourceReleaseMask != 0 || bits != 0 && bits&sourceReleaseObserved == 0 {
		return SourceRelease{}, fmt.Errorf("%w: release bits", ErrPlanObservation)
	}
	return SourceRelease{
		Observed:       bits&sourceReleaseObserved != 0,
		CaptureActive:  bits&sourceReleaseCaptureActive != 0,
		PruneSession:   bits&sourceReleasePruneSession != 0,
		CaptureSession: bits&sourceReleaseCaptureSession != 0,
	}, nil
}

// observeSourceRelease reads the release rows from cut, which must be the
// same applied index as state so the release facts and every other field of
// the observation describe one source cut.
func observeSourceRelease(
	cut *replicatedstate.ReadSnapshot, state replicatedstate.State, operation OperationID,
) (SourceRelease, error) {
	if cut == nil || operation == (OperationID{}) || cut.State().Applied != state.Applied {
		return SourceRelease{}, fmt.Errorf("%w: release cut differs from source state", ErrPlanObservation)
	}
	activation, found, err := cut.SplitCaptureActivationRecord()
	if err != nil {
		return SourceRelease{}, fmt.Errorf("%w: activation row: %w", ErrPlanObservation, err)
	}
	release := SourceRelease{
		Observed:      true,
		CaptureActive: found && activation.Command.Operation == [sha256.Size]byte(operation),
	}
	if _, _, release.PruneSession, err = cut.TopologySession(
		RetainedPruneTenant(operation), RetainedPruneClientID(operation),
	); err != nil {
		return SourceRelease{}, fmt.Errorf("%w: prune session header: %w", ErrPlanObservation, err)
	}
	if _, _, release.CaptureSession, err = cut.TopologySession(
		SourceCaptureTenant(operation), SourceCaptureClientID(operation),
	); err != nil {
		return SourceRelease{}, fmt.Errorf("%w: capture session header: %w", ErrPlanObservation, err)
	}
	return release, nil
}

// retainedStep is the post-publication source sub-step of a split. It is a
// pure function of the replicated release rows and the owner's prune cursor;
// nothing in memory records which sub-step ran last.
type retainedStep uint8

const (
	// retainedStepPrune deletes moved rows from the retained source.
	retainedStepPrune retainedStep = iota + 1
	// retainedStepRetire proposes CommandSplitCaptureRetire for the
	// operation's activation row at the prune cursor's exact cut.
	retainedStepRetire
	// retainedStepSettle retires and releases the operation's source
	// topology sessions after the capture retirement has committed.
	retainedStepSettle
	// retainedStepDone leaves no source state of the operation behind.
	retainedStepDone
)

// retainedSourceStep selects the post-publication source sub-step. Its only
// inputs are the plan and the observation's certificate, prune cursor, source
// state and release rows, so the gateway's source-topology authority can
// evaluate it on an action witness that carries no catalog or child cuts.
func (p *Plan) retainedSourceStep(observed Observation) (retainedStep, error) {
	release := observed.Release
	if p == nil || observed.Certificate == nil || !release.Observed {
		return 0, ErrTopologyConflict
	}
	if observed.Prune != nil && observed.Prune.OperationID() != [sha256.Size]byte(p.operation) {
		return 0, ErrTopologyConflict
	}
	certificate := *observed.Certificate
	complete := observed.Prune != nil && p.partitioner.VerifyRetainedPruneCompletion(
		certificate, [sha256.Size]byte(p.operation), *observed.Prune,
	) == nil
	if release.CaptureActive {
		if complete && p.sourceStateAtPruneCut(observed.SourceState, certificate, *observed.Prune) {
			return retainedStepRetire, nil
		}
		return retainedStepPrune, nil
	}
	// The retirement and session entries advance the source past the cursor
	// cut, and no capture remains to audit them.
	if !complete || !p.sourceStateAheadOfPrune(observed.SourceState, certificate, *observed.Prune) {
		return 0, ErrTopologyConflict
	}
	if release.PruneSession || release.CaptureSession {
		return retainedStepSettle, nil
	}
	return retainedStepDone, nil
}

// sourceStateAtPruneCut reports whether the source still stands at the prune
// cursor's cut: the retained binding of this cutover, and only non-data
// entries (a leader's empty entry, a membership change) after the cut. A data
// entry after the cut is left to the pruner, which audits it first.
func (p *Plan) sourceStateAtPruneCut(
	state replicatedstate.State,
	certificate rangesplit.CutoverCertificate,
	prune rangesplit.RetainedPruneCursor,
) bool {
	return prune.SourceCoordinates() == certificate.SourceCoordinates() &&
		state.Binding.OwnedRange == p.children[p.retained].Range &&
		cutHolds(state, prune.SourceCut(), prune.SourceCoordinates())
}

// sourceStateAheadOfCutover reports that the published retained source applied
// entries after the cutover cut before any prune cursor exists. Like a source
// ahead of its prune cursor, it is pruned from the capture suffix: the pruner
// audits each entry after the cut before it deletes anything.
func (p *Plan) sourceStateAheadOfCutover(
	state replicatedstate.State,
	certificate rangesplit.CutoverCertificate,
) bool {
	cut, coordinates := certificate.SourceCut(), certificate.SourceCoordinates()
	return state.Applied > cut.Applied &&
		state.Binding.OwnershipEpoch == coordinates.OwnershipEpoch &&
		state.Binding.RoutingVersion == coordinates.RoutingVersion &&
		state.Binding.RouteGeneration == coordinates.RouteGeneration &&
		state.Binding.OwnedRange == p.children[p.retained].Range &&
		state.SnapshotBaseDigest == cut.BaseDigest
}
