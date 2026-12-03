package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// DurableRequestExecutionPinTerm is the lease term a holder requests when it
// renews or takes a pin over, on the ledger-home group's replicated commit
// clock. Unrelated writes never end a lease. A renewed or recovered lease is
// renewed once half this term or less remains; a replacement controller can
// take an abandoned pin over once the replicated clock reaches the expiry.
// The terms decide only how soon an abandoned request is recovered: safety
// rests on the replicated expiry check and the controller epoch, never on
// these values or a local clock.
//
// Twenty seconds leaves a renewal ten seconds to land, which a single
// proposal on a loaded group needs: with a five-second term, renewals under
// 32 concurrent two-group writes lapsed and fell back to Recover.
const DurableRequestExecutionPinTerm = 20 * time.Second

// DurableRequestExecutionPinInitialTerm is the lease term of the pin a
// request acquires at Begin, inside its Create or through its pin session. A
// request abandoned right after Begin is taken over once this term passes on
// the replicated clock, not a full term later. The holder renews an initial
// lease, which is the only lease at revision 1, once half of this term or less
// remains, and that renewal asks for the full DurableRequestExecutionPinTerm,
// so a request that outlives its initial lease reaches the long term without
// a takeover.
const DurableRequestExecutionPinInitialTerm = 5 * time.Second

// durableRequestPinRenewWithin is the remaining lease at or below which the
// holder renews a renewed or recovered lease before its next side effect.
const durableRequestPinRenewWithin = uint64(DurableRequestExecutionPinTerm / 2)

// durableRequestPinInitialRenewWithin is the remaining lease at or below which
// the holder renews its initial lease.
const durableRequestPinInitialRenewWithin = uint64(DurableRequestExecutionPinInitialTerm / 2)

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

// NativeDurableRequestExecutionPinAuthority turns the execution-pin kernel
// into the shipped acquire/renew/recover boundary. A ReadIndex observation
// chooses the transition; replicated apply is the only authority that wins it.
type NativeDurableRequestExecutionPinAuthority struct {
	executor *ReplicatedExecutor
	sessions DurableRequestExecutionPinSessionFactory
	// now is the local wall clock in nanoseconds. It is a liveness hint only:
	// it picks a requested expiry that is not already past on an idle group
	// and decides when proposing a takeover is worth a round trip. Apply
	// judges both on the replicated commit clock.
	now func() int64
	// renewer renews the leases of the requests this gateway drives,
	// independent of the wave each has in flight.
	renewer *durableRequestPinRenewer
}

var _ DurableRequestExecutionPinRetirer = (*NativeDurableRequestExecutionPinAuthority)(nil)
var _ DurableRequestExecutionPinAckRetirer = (*NativeDurableRequestExecutionPinAuthority)(nil)

func NewNativeDurableRequestExecutionPinAuthority(
	executor *ReplicatedExecutor,
	sessions DurableRequestExecutionPinSessionFactory,
) (*NativeDurableRequestExecutionPinAuthority, error) {
	if executor == nil || sessions == nil {
		return nil, ErrDurableRequest
	}
	authority := &NativeDurableRequestExecutionPinAuthority{
		executor: executor, sessions: sessions, now: durableRequestPinWallNow,
	}
	authority.renewer = newDurableRequestPinRenewer(authority.RenewIfDue, func() int64 { return authority.now() })
	return authority, nil
}

func durableRequestPinWallNow() int64 { return time.Now().UnixNano() }

func (authority *NativeDurableRequestExecutionPinAuthority) AcquireOrRecover(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	return authority.drive(ctx, execution, false)
}

// errDurableRequestPinNotHeld reports, to the renewal driver only, that the
// pin is not a live lease of this controller: it was released, taken over,
// bound to a prepared terminal, or has lapsed. The driver stops renewing it;
// the request's own next acquisition decides what follows, a lapsed lease
// falling back to Recover.
var errDurableRequestPinNotHeld = errors.New("gateway: execution pin is not a live lease of this controller")

// RenewIfDue renews this controller's live lease once half its term or less
// remains, and otherwise proposes nothing. It never acquires or recovers.
func (authority *NativeDurableRequestExecutionPinAuthority) RenewIfDue(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
) (executionpin.LeaseCertificate, error) {
	_, _, lease, err := authority.drive(ctx, execution, true)
	return lease, err
}

// drive runs the acquire/renew/recover loop. renewOnly limits it to renewing
// a live lease this controller already holds.
func (authority *NativeDurableRequestExecutionPinAuthority) drive(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	renewOnly bool,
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
	// prior is the pin read the sessionless check already made, if any; the
	// first transition reuses it instead of reading the pin again.
	var prior *ReplicatedExecutionPinReadResult
	if !renewOnly {
		// A request this gateway acquired through its ledger Create has no
		// pin session: its live lease is used as read, with no session to
		// open, and any later transition opens one.
		acquire, lease, held, read := authority.heldWithoutSession(ctx, execution, route, binding, pin)
		if held {
			return route, acquire, lease, nil
		}
		prior = read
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
	// reopen replaces a session the ledger-home group reclaimed: it lapsed,
	// or another controller's transition or the pin's release ended it. The
	// shard refuses every command of a reclaimed epoch with ErrRetryRetired,
	// so nothing of it can apply again; a fresh epoch continues the loop. A
	// fresh session cannot be reclaimed again before it lapses or holds the
	// pin, so two replacements bound the loop.
	reopens := 0
	reopen := func(err error) bool {
		reclaimer, ok := authority.sessions.(durableRequestPinSessionReclaimer)
		if !ok || reopens == 2 || session.pending || !errors.Is(err, replicatedstate.ErrRetryRetired) {
			return false
		}
		reopened, reopenErr := reclaimer.ReopenReclaimedExecutionPinSession(ctx, execution, route, session)
		if reopenErr != nil || reopened == nil {
			return false
		}
		reopens++
		session = reopened
		return true
	}

	// A transition lost to another controller's, or refused because the
	// replicated clock had not yet reached the expiry it needs, is retried
	// from a fresh read until the request's deadline; no fixed attempt count
	// decides the outcome.
	// refused records a transition (Acquire, Renew or Recover) the pin's
	// replicated state refused, at admission or as an applied conflict. A
	// pin record exists only while its request is open (Sealed), and the
	// request's terminal entry deletes it, so a pin absent on the read after
	// a refusal belongs to a request that ended or never sealed this
	// binding: the caller re-reads the request head, which holds the
	// request's retained outcome, instead of transitioning again. A pin
	// still present means the refusal lost a compare-and-set; the loop
	// continues from that read. An admission bound is not a refusal: it is
	// backpressure, retried without reading the pin as ended.
	refused := false
	// bound is the admission bound the last proposal met, kept so a drive
	// its deadline ends while retrying reports the backpressure it saw.
	var bound error
	// refusedBeforeRaft judges a definite refusal of a first proposal that
	// never entered Raft. One
	// the pin's state refused is re-read, and an absent pin ends the drive. A
	// full proposal queue or apply profile says nothing about the pin: it is
	// retried within the caller's deadline, and a call that cannot wait it
	// out reports it.
	refusedBeforeRaft := func(err error) bool {
		switch {
		case session.pending:
			return false
		case errors.Is(err, replicatedstate.ErrExecutionPinRefused):
			refused = true
			return true
		case errors.Is(err, raftmodel.ErrAdmissionBound) && durableRequestPinCanWaitOut(ctx):
			bound = err
			return true
		default:
			return false
		}
	}
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := durableRequestPinRetryWait(authorizedCtx, attempt); err != nil {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
					errors.Join(bound, err, ErrDurableRequestUnresolved)
			}
		}
		bound = nil
		// A live ReadIndex observation proves the pin, not completion of this
		// session's exact pending command. Settle the journal before deriving
		// authority for more work.
		if session.pending {
			outer, openCommandErr := replication.OpenCommand(session.command)
			nested, nestedErr := outer.OpenExecutionPin()
			if openCommandErr != nil || nestedErr != nil || nested.PinID != pin || nested.Binding != binding ||
				(nested.Operation != executionpin.OperationAcquire && nested.Operation != executionpin.OperationRenew &&
					nested.Operation != executionpin.OperationRecover) {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
					errors.Join(openCommandErr, nestedErr, ErrDurableRequestConflict)
			}
			// A retry follows an unknown outcome, so a refusal before Raft
			// cannot settle it (the first attempt may still apply): it stays
			// unknown, and the caller re-reads the request head, which shows
			// the outcome of a request that ended meanwhile.
			if _, retryErr := session.RetryPending(authorizedCtx); retryErr != nil {
				if reopen(retryErr) {
					continue
				}
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, retryErr
			}
		}
		var read ReplicatedExecutionPinReadResult
		if attempt == 0 && prior != nil && !session.pending {
			// A fresh session holds no pending command, so the leader read the
			// sessionless check made moments ago is as good as a new one: the
			// transition built from it is a compare-and-set apply checks.
			read = *prior
		} else {
			var readErr error
			read, readErr = authority.executor.ReadExecutionPin(authorizedCtx, route, ReplicatedExecutionPinRead{
				Pin: pin, MinimumApplied: 1,
			})
			if readErr != nil {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, readErr
			}
		}
		prior = nil
		now := authority.now()
		// The first Acquire asks for the initial term; a renewal or a takeover
		// asks for the full term.
		term := DurableRequestExecutionPinInitialTerm
		if read.Found {
			term = DurableRequestExecutionPinTerm
		}
		nextExpiry, expiryOK := durableRequestPinNextExpiry(read.CommitClock, now, term)
		if !expiryOK {
			return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestBound
		}
		// Renewal is judged on the later of the replicated clock and the
		// local clock hint: renewing early is always safe, and on a quiet
		// group the replicated clock jumps forward at the next entry.
		renewClock := read.CommitClock
		if now > renewClock.WallTime {
			renewClock = hlc.Timestamp{WallTime: now}
		}
		if refused && !read.Found {
			if renewOnly {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errDurableRequestPinNotHeld
			}
			return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
				fmt.Errorf("%w: execution pin absent after its transition was refused: the request ended", ErrDurableRequestConflict)
		}
		refused = false
		if renewOnly && !read.Found {
			return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errDurableRequestPinNotHeld
		}
		renew := false
		if read.Found {
			acquire, acquireOK := read.Record.AcquireCertificate()
			lease, leaseOK := read.Record.LeaseCertificate()
			if read.Record.Binding != binding || !acquireOK || !leaseOK {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestConflict
			}
			if executionpin.ValidateSideEffectFence(lease, read.Record, read.Applied, read.CommitClock) == nil {
				if durableRequestPinControllerMatches(lease, principal) {
					if !durableRequestPinNeedsRenewal(lease, renewClock) {
						return route, acquire, lease, nil
					}
					renew = true
				} else if renewOnly {
					return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errDurableRequestPinNotHeld
				} else if !durableRequestPinRecoverable(read.Record, read.CommitClock, now) {
					return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{},
						fmt.Errorf("%w: live execution pin belongs to another controller (clock=%s expiry=%d epoch=%d)",
							ErrDurableRequestPinHeld, read.CommitClock, lease.LeaseExpiry, lease.ControllerEpoch)
				}
			}
			if renewOnly && !renew {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errDurableRequestPinNotHeld
			}
			if !renew && !durableRequestPinRecoverable(read.Record, read.CommitClock, now) {
				return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, ErrDurableRequestConflict
			}
		}

		transition := executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
			AuthorityNode: executionpin.ID(principal.Node), AuthorityGeneration: principal.Generation,
			NextController: executionpin.ID(principal.Node), NextControllerEpoch: 1,
			NextLeaseExpiry: nextExpiry,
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
			transition.ExpectedLeaseExpiry = read.Record.LeaseExpiry
			transition.ExpectedLeaseRevision = read.Record.LeaseRevision
			transition.NextControllerEpoch = read.Record.ControllerEpoch + 1
			transition.AcquireCertificateDigest = acquireDigest
			if renew {
				// The holder keeps its epoch: a renewal is not a takeover.
				transition.Operation = executionpin.OperationRenew
				transition.NextControllerEpoch = read.Record.ControllerEpoch
			}
		}
		result, proposeErr := session.ExecutionPin(authorizedCtx, transition)
		if proposeErr != nil {
			// The shard plans each command at admission: a transition it
			// refuses there was never proposed.
			if reopen(proposeErr) || refusedBeforeRaft(proposeErr) {
				continue
			}
			return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, proposeErr
		}
		// An applied transition's own proof is the lease it installed: no
		// read is needed to learn it. A refused one is re-read.
		if acquire, lease, ok := durableRequestPinProofLease(result, transition); ok {
			return route, acquire, lease, nil
		}
		refused = result.Completion.ResultCode == replicatedstate.ResultIndexConflict
	}
}

// durableRequestPinSessionReclaimer is the part of a session factory that
// replaces a session the ledger-home group reclaimed.
type durableRequestPinSessionReclaimer interface {
	ReopenReclaimedExecutionPinSession(
		context.Context, DurableRequestTypedExecutionContext, ReplicatedRoute, *NativeSession,
	) (*NativeSession, error)
}

// durableRequestPinSessionlessFactory is the part of a session factory that
// lets a gateway use a lease it holds without opening a pin session.
type durableRequestPinSessionlessFactory interface {
	ExecutionPinPrincipal() serviceauthz.Authority
	ExecutionPinSessionPresent(DurableRequestTypedExecutionContext) (bool, error)
}

// heldWithoutSession returns this controller's live, not yet due lease when
// the gateway has no pin session for the request, so there is no pending pin
// command whose later apply could change the lease. Every other case opens
// the session and decides there; a found pin read is returned for that
// decision to reuse.
func (authority *NativeDurableRequestExecutionPinAuthority) heldWithoutSession(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
	binding executionpin.Binding,
	pin executionpin.PinID,
) (executionpin.AcquireCertificate, executionpin.LeaseCertificate, bool, *ReplicatedExecutionPinReadResult) {
	factory, ok := authority.sessions.(durableRequestPinSessionlessFactory)
	if !ok {
		return executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, false, nil
	}
	principal := factory.ExecutionPinPrincipal()
	present, err := factory.ExecutionPinSessionPresent(execution)
	if err != nil || present || !principal.Valid() {
		return executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, false, nil
	}
	authorizedCtx, err := serviceauthz.WithAuthority(ctx, principal)
	if err != nil {
		return executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, false, nil
	}
	read, err := authority.executor.ReadExecutionPin(authorizedCtx, route, ReplicatedExecutionPinRead{
		Pin: pin, MinimumApplied: 1,
	})
	if err != nil || !read.Found || read.Record.Binding != binding {
		return executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, false, nil
	}
	acquire, acquireOK := read.Record.AcquireCertificate()
	lease, leaseOK := read.Record.LeaseCertificate()
	renewClock := read.CommitClock
	if now := authority.now(); now > renewClock.WallTime {
		renewClock = hlc.Timestamp{WallTime: now}
	}
	if !acquireOK || !leaseOK ||
		executionpin.ValidateSideEffectFence(lease, read.Record, read.Applied, read.CommitClock) != nil ||
		!durableRequestPinControllerMatches(lease, principal) || durableRequestPinNeedsRenewal(lease, renewClock) {
		return executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, false, &read
	}
	return acquire, lease, true, nil
}

// ledgerAcquireCommand is the exact pin Acquire a fused Create-and-Acquire
// carries for execution: this gateway as controller at epoch 1, with an
// expiry one initial term past the local clock hint. Apply admits the expiry on the
// ledger-home group's commit clock; one it refuses leaves Create unapplied
// too, and the gateway then proposes the two steps separately.
func (authority *NativeDurableRequestExecutionPinAuthority) ledgerAcquireCommand(
	execution DurableRequestTypedExecutionContext,
) ([]byte, error) {
	if authority == nil {
		return nil, ErrDurableRequest
	}
	factory, ok := authority.sessions.(durableRequestPinSessionlessFactory)
	if !ok {
		return nil, ErrDurableRequest
	}
	principal := factory.ExecutionPinPrincipal()
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		return nil, err
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil || !principal.Valid() {
		return nil, errors.Join(err, ErrDurableRequest)
	}
	expiry, ok := durableRequestPinNextExpiry(hlc.Timestamp{}, authority.now(), DurableRequestExecutionPinInitialTerm)
	if !ok {
		return nil, ErrDurableRequestBound
	}
	return executionpin.AppendCommand(nil, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(principal.Node), AuthorityGeneration: principal.Generation,
		NextController: executionpin.ID(principal.Node), NextControllerEpoch: 1,
		NextLeaseExpiry: expiry,
	})
}

// durableRequestPinProofLease returns the acquisition and lease certificates
// an applied Acquire, Renew or Recover installed, read from its completion
// proof. The session already bound the completion to the exact command; the
// proof must also name exactly the controller, epoch and expiry the command
// requested. Every later side effect still passes the fence's fresh read.
func durableRequestPinProofLease(
	result NativeResult,
	transition executionpin.Command,
) (executionpin.AcquireCertificate, executionpin.LeaseCertificate, bool) {
	completion := result.Completion
	if completion.ResultCode != replicatedstate.ResultApplied ||
		completion.ResultFormat != replicatedstate.ResultFormatExecutionPin {
		return executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, false
	}
	proof, err := executionpin.OpenCompletion(completion.InlineResult)
	if err != nil || proof.Operation != transition.Operation || !proof.Found ||
		proof.Status != executionpin.StatusActive || proof.Acquire.PinID != transition.PinID ||
		proof.Acquire.Binding != transition.Binding || proof.Lease.PinID != transition.PinID ||
		proof.Lease.Controller != transition.NextController ||
		proof.Lease.ControllerEpoch != transition.NextControllerEpoch ||
		proof.Lease.LeaseExpiry != transition.NextLeaseExpiry {
		return executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, false
	}
	return proof.Acquire, proof.Lease, true
}

// durableRequestPinCanWaitOut reports whether a pin drive may retry an
// admission bound: a call with a deadline that is not a recovery attempt. A
// context that can never end cannot bound the retries, and a recovery attempt
// reports what it saw and moves on.
func durableRequestPinCanWaitOut(ctx context.Context) bool {
	_, bounded := ctx.Deadline()
	return bounded && !durableRequestRecoveryAttempt(ctx)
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

// durableRequestPinRecoverable reports whether proposing a Recover is worth a
// round trip: the pin is active, not bound to a prepared terminal, and its
// expiry has been reached by the observed replicated clock or by the local
// clock hint. The local clock covers an idle group, whose replicated clock
// advances only when an entry applies; the Recover's own entry carries the
// leader's stamp, and apply refuses it until that clock reaches the expiry.
func durableRequestPinRecoverable(record executionpin.Record, clock hlc.Timestamp, now int64) bool {
	if !record.Valid() || record.Status != executionpin.StatusActive ||
		record.PrepareTerminalDigest != (executionpin.Digest{}) {
		return false
	}
	return !executionpin.LeaseLive(clock, record.LeaseExpiry) ||
		now >= 0 && uint64(now) >= record.LeaseExpiry
}

// durableRequestPinNeedsRenewal reports whether a live lease has at most its
// renewal threshold left on the observed replicated clock.
func durableRequestPinNeedsRenewal(lease executionpin.LeaseCertificate, clock hlc.Timestamp) bool {
	if clock.WallTime < 0 || uint64(clock.WallTime) >= lease.LeaseExpiry {
		return true
	}
	return lease.LeaseExpiry-uint64(clock.WallTime) <= durableRequestPinRenewThreshold(lease)
}

// durableRequestPinRenewThreshold is the remaining lease at or below which the
// holder renews: half the initial term for the initial lease, which Acquire
// installs at revision 1, and half the full term for a renewed or recovered
// lease.
func durableRequestPinRenewThreshold(lease executionpin.LeaseCertificate) uint64 {
	if lease.Revision == 1 {
		return durableRequestPinInitialRenewWithin
	}
	return durableRequestPinRenewWithin
}

// durableRequestPinNextExpiry is the expiry a holder requests: term past the
// later of the observed replicated clock and the local clock hint, so a
// request on an idle group, whose replicated clock may be far behind, is not
// already expired when it applies.
func durableRequestPinNextExpiry(clock hlc.Timestamp, now int64, term time.Duration) (uint64, bool) {
	base := clock.WallTime
	if now > base {
		base = now
	}
	if term <= 0 || base <= 0 || base > math.MaxInt64-int64(term) {
		return 0, false
	}
	return uint64(base + int64(term)), true
}

var _ DurableRequestExecutionPinAuthority = (*NativeDurableRequestExecutionPinAuthority)(nil)
