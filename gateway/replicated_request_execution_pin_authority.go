package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// One successor position is a progress lease, not a duration. Each unfinished
// wave refreshes its exact certificate. A replacement's session Open and
// compare-exact Recover can therefore advance past an abandoned pin without
// unrelated traffic or a million synthetic log entries. The replicated kernel
// still requires Recover to apply strictly beyond the previous lease fence.
const DefaultDurableRequestExecutionPinSpan = uint64(1)

// DurableRequestExecutionPinSessionFactory opens the journal-backed,
// serialized session for one ledger-home group. Reopening after an
// outcome-unknown proposal must restore that session's exact pending bytes.
type DurableRequestExecutionPinSessionFactory interface {
	OpenExecutionPinSession(
		context.Context,
		DurableRequestTypedExecutionContext,
		ReplicatedRoute,
	) (*NativeSession, serviceauthz.Authority, func(), error)
	RetireTerminalExecutionPinSession(
		context.Context,
		DurableRequestTypedExecutionContext,
		ReplicatedRoute,
	) error
	RetireAcknowledgedExecutionPinSession(
		context.Context,
		executionpin.PinID,
		ReplicatedRoute,
		replication.Digest,
	) error
}

// RetireTerminal is idempotent and only removes session files after the
// caller has proved the ledger terminal and execution-pin release witnesses.
func (authority *NativeDurableRequestExecutionPinAuthority) RetireTerminal(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
) error {
	if authority == nil || authority.sessions == nil || ctx == nil ||
		!validReplicatedRoute(execution.Home.borrowedRoute()) {
		return ErrDurableRequest
	}
	return authority.sessions.RetireTerminalExecutionPinSession(
		ctx, execution, execution.Home.borrowedRoute(),
	)
}

// RetireAcknowledged is the cross-gateway cleanup path. The replicated ACK
// permanently binds the pin and release certificate even after plan and
// terminal rows have been reclaimed, so another gateway can safely delete its
// stale local exact-retry journal without reconstructing collected recipe
// bytes.
func (authority *NativeDurableRequestExecutionPinAuthority) RetireAcknowledged(
	ctx context.Context,
	home DurableRequestLedgerHome,
	ack requestledger.AckRecord,
) error {
	if authority == nil || authority.sessions == nil || ctx == nil ||
		!validReplicatedRoute(home.borrowedRoute()) || ack.PinID == (requestledger.PinID{}) ||
		ack.PinDigest == (requestledger.Digest{}) ||
		ack.ReleaseCertificateDigest == (requestledger.Digest{}) {
		return ErrDurableRequest
	}
	pin, err := executionpin.DerivePinIDFromBindingDigest(executionpin.Digest(ack.PinDigest))
	if err != nil {
		return errors.Join(err, ErrDurableRequestConflict)
	}
	return authority.sessions.RetireAcknowledgedExecutionPinSession(
		ctx, pin, home.borrowedRoute(), replication.Digest(ack.ReleaseCertificateDigest),
	)
}

// NativeDurableRequestExecutionPinAuthority turns the clockless execution-pin
// kernel into the shipped acquire/recover boundary. A ReadIndex observation
// chooses the transition; replicated apply is the only authority that wins it.
type NativeDurableRequestExecutionPinAuthority struct {
	executor *ReplicatedExecutor
	sessions DurableRequestExecutionPinSessionFactory
	span     uint64
}

var _ DurableRequestExecutionPinRetirer = (*NativeDurableRequestExecutionPinAuthority)(nil)
var _ DurableRequestExecutionPinAckRetirer = (*NativeDurableRequestExecutionPinAuthority)(nil)

func NewNativeDurableRequestExecutionPinAuthority(
	executor *ReplicatedExecutor,
	sessions DurableRequestExecutionPinSessionFactory,
	span uint64,
) (*NativeDurableRequestExecutionPinAuthority, error) {
	if span == 0 {
		span = DefaultDurableRequestExecutionPinSpan
	}
	if executor == nil || sessions == nil || span == 0 || span > math.MaxInt64 {
		return nil, ErrDurableRequest
	}
	return &NativeDurableRequestExecutionPinAuthority{
		executor: executor, sessions: sessions, span: span,
	}, nil
}

func (authority *NativeDurableRequestExecutionPinAuthority) AcquireOrRecover(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	if authority == nil || authority.executor == nil || authority.sessions == nil || ctx == nil {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequest
	}
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, err
	}
	bindingDigest, err := executionpin.BindingDigest(binding)
	pin, pinErr := executionpin.DerivePinID(binding)
	route := execution.Home.borrowedRoute()
	if err != nil || pinErr != nil || replication.Digest(bindingDigest) != execution.Recipe.Contract.PinDigest ||
		!validReplicatedRoute(route) {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
			errors.Join(err, pinErr, ErrDurableRequestConflict)
	}
	if execution.terminalCut != nil {
		if err = validateDurableRequestPreparedCut(execution, *execution.terminalCut); err != nil {
			return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, err
		}
		if execution.terminalCut.SchemaPin.Revision != 0 {
			if _, err := durableRequestTerminalReleaseCommand(execution, *execution.terminalCut); err != nil {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, err
			}
			proof, err := executionpin.OpenCompletion(execution.terminalCut.SchemaPin.Completion)
			if err != nil {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, err
			}
			// The same ledger commit owns the released pin and this proof.
			// Recovery needs no gateway session or fresh side-effect authority.
			return route, proof.Acquire, proof.Lease, nil
		}
	}
	session, principal, releaseSession, openErr := authority.sessions.OpenExecutionPinSession(ctx, execution, route)
	if releaseSession != nil {
		defer releaseSession()
	}
	if openErr != nil || session == nil || !principal.Valid() || session.executor != authority.executor ||
		session.proposalCapability != serviceauthz.CapabilityExecutionPin ||
		!sameReplicatedCatalogRoute(session.route, route) ||
		session.retryHome != execution.Recipe.Identity.RetryHome {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
			errors.Join(openErr, ErrDurableRequestPinSession)
	}
	authorizedCtx, authErr := serviceauthz.WithAuthority(ctx, principal)
	if authErr != nil {
		return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, authErr
	}

	// A Recover CAS lost to another controller's transition is retried from a
	// fresh read until the request's deadline: with a one-position lease the
	// pin is recoverable again at the next apply, so contention converges
	// without a fixed attempt count deciding the outcome.
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := durableRequestPinRetryWait(authorizedCtx, attempt); err != nil {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
					errors.Join(err, ErrDurableRequestUnresolved)
			}
		}
		// A live ReadIndex observation proves the pin, not completion of this
		// session's exact pending command. Settle the journal before deriving
		// authority for more work.
		if session.pending {
			outer, openCommandErr := replication.OpenCommand(session.command)
			nested, nestedErr := outer.OpenExecutionPin()
			if openCommandErr != nil || nestedErr != nil || nested.PinID != pin || nested.Binding != binding ||
				(nested.Operation != executionpin.OperationAcquire && nested.Operation != executionpin.OperationRecover) {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
					errors.Join(openCommandErr, nestedErr, ErrDurableRequestConflict)
			}
			if _, retryErr := session.RetryPending(authorizedCtx); retryErr != nil {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, retryErr
			}
		}
		read, readErr := authority.executor.ReadExecutionPin(authorizedCtx, route, ReplicatedExecutionPinRead{
			Pin: pin, MinimumApplied: 1,
		})
		if readErr != nil {
			return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, readErr
		}
		if read.Found {
			acquire, acquireOK := read.Record.AcquireCertificate()
			lease, leaseOK := read.Record.LeaseCertificate()
			if read.Record.Binding != binding || !acquireOK || !leaseOK {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestConflict
			}
			if executionpin.ValidateSideEffectFence(lease, read.Record, read.Applied) == nil {
				if durableRequestPinControllerMatches(lease, principal) {
					return route, acquire, lease, nil
				}
				if !durableRequestPinRecoverableAtNextApply(read.Record, read.Applied) {
					return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
						fmt.Errorf("%w: live execution pin belongs to another controller (applied=%d through=%d epoch=%d)",
							ErrDurableRequestPinHeld, read.Applied, lease.LeaseAppliedThrough, lease.ControllerEpoch)
				}
			}
			if !durableRequestPinRecoverableAtNextApply(read.Record, read.Applied) {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestConflict
			}
		}

		transition := executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
			AuthorityNode: executionpin.ID(principal.Node), AuthorityGeneration: principal.Generation,
			NextController: executionpin.ID(principal.Node), NextControllerEpoch: 1,
			NextLeaseSpan: authority.span,
		}
		if read.Found {
			if read.Record.ControllerEpoch == math.MaxUint64 {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestBound
			}
			acquire, ok := read.Record.AcquireCertificate()
			if !ok {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestConflict
			}
			acquireDigest, digestErr := executionpin.AcquireCertificateDigest(acquire)
			if digestErr != nil {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, digestErr
			}
			transition.Operation = executionpin.OperationRecover
			transition.ExpectedController = read.Record.Controller
			transition.ExpectedControllerEpoch = read.Record.ControllerEpoch
			transition.ExpectedLeaseAppliedThrough = read.Record.LeaseAppliedThrough
			transition.ExpectedLeaseRevision = read.Record.LeaseRevision
			transition.NextControllerEpoch = read.Record.ControllerEpoch + 1
			transition.AcquireCertificateDigest = acquireDigest
		}
		if _, proposeErr := session.ExecutionPin(authorizedCtx, transition); proposeErr != nil {
			return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, proposeErr
		}
	}
}

// durableRequestPinRetryWaitCap bounds the pause between Recover rounds.
const durableRequestPinRetryWaitCap = 64 * time.Millisecond

// durableRequestPinRetryWait pauses before Recover round attempt: none after
// the first lost round, then doubling from 1ms to the cap, with the request's
// context as the only bound.
func durableRequestPinRetryWait(ctx context.Context, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if attempt < 2 {
		return nil
	}
	wait := durableRequestPinRetryWaitCap
	if shift := attempt - 2; shift < 6 {
		wait = time.Millisecond << shift
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func durableRequestPinControllerMatches(lease executionpin.LeaseCertificate, principal serviceauthz.Authority) bool {
	return lease.Valid() && principal.Valid() && lease.Controller == executionpin.ID(principal.Node)
}

func durableRequestPinRecoverableAtNextApply(record executionpin.Record, applied uint64) bool {
	// At equality the old certificate remains valid for its owner; it is never
	// returned to a different controller. The subsequent Recover must win the
	// exact lease CAS at a strictly later index before any new authority exists.
	return record.Valid() && record.Status == executionpin.StatusActive &&
		record.PrepareTerminalDigest == (executionpin.Digest{}) &&
		applied >= record.LeaseAppliedThrough && applied < math.MaxUint64
}

var _ DurableRequestExecutionPinAuthority = (*NativeDurableRequestExecutionPinAuthority)(nil)
