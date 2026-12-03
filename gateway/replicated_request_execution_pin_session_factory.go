package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const durableExecutionPinSessionStripes = 4096

func scopedNativeSessionJournalBinding(binding replication.Digest) replication.Digest {
	var raw [33]byte
	raw[0] = 1
	copy(raw[1:], binding[:])
	return sha256.Sum256(raw[:])
}

func executionPinJournalPath(base string) (path string, scoped, present bool, err error) {
	legacy, err := NativeSessionJournalPresent(base)
	if err != nil {
		return "", false, false, err
	}
	modern, err := NativeSessionJournalPresent(base + ".scoped")
	if err != nil || legacy && modern {
		return "", false, false, errors.Join(err, ErrNativeSessionJournal)
	}
	if legacy {
		return base, false, true, nil
	}
	return base + ".scoped", true, modern, nil
}

// JournaledDurableRequestExecutionPinSessionFactory opens one compact exact-
// retry journal per request/controller principal. A fixed striped latch keeps
// memory constant while preventing two goroutines in one gateway from driving
// the same native session sequence concurrently.
type JournaledDurableRequestExecutionPinSessionFactory struct {
	executor  *ReplicatedExecutor
	directory string
	principal serviceauthz.Authority
	stripes   [durableExecutionPinSessionStripes]executionPinSessionLatch
}

// executionPinSessionLatch is a zero-value, lazily initialized semaphore.
// Its token keeps stripe storage bounded and lets queued callers select on
// their own cancellation without allocating waiter goroutines.
type executionPinSessionLatch struct {
	initialize sync.Once
	token      chan struct{}
}

func (latch *executionPinSessionLatch) acquire(ctx context.Context) error {
	if ctx == nil {
		return ErrDurableRequest
	}
	if cause := executionPinSessionContextCause(ctx); cause != nil {
		return cause
	}
	latch.initialize.Do(func() {
		latch.token = make(chan struct{}, 1)
		latch.token <- struct{}{}
	})
	select {
	case <-ctx.Done():
		if cause := executionPinSessionContextCause(ctx); cause != nil {
			return cause
		}
		return context.Canceled
	case <-latch.token:
		if cause := executionPinSessionContextCause(ctx); cause != nil {
			latch.token <- struct{}{}
			return cause
		}
		return nil
	}
}

func (latch *executionPinSessionLatch) release() {
	latch.token <- struct{}{}
}

func executionPinSessionContextCause(ctx context.Context) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return ctx.Err()
}

func NewJournaledDurableRequestExecutionPinSessionFactory(
	executor *ReplicatedExecutor,
	directory string,
	principal serviceauthz.Authority,
) (*JournaledDurableRequestExecutionPinSessionFactory, error) {
	if executor == nil || directory == "" || !principal.Valid() {
		return nil, ErrDurableRequest
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, err
	}
	return &JournaledDurableRequestExecutionPinSessionFactory{
		executor: executor, directory: filepath.Clean(directory), principal: principal,
	}, nil
}

func (factory *JournaledDurableRequestExecutionPinSessionFactory) OpenExecutionPinSession(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
) (*NativeSession, serviceauthz.Authority, func(), error) {
	return factory.openExecutionPinSession(ctx, execution, route, false)
}

func (factory *JournaledDurableRequestExecutionPinSessionFactory) openExecutionPinSession(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
	terminal bool,
) (*NativeSession, serviceauthz.Authority, func(), error) {
	if factory == nil || factory.executor == nil || ctx == nil || !validReplicatedRoute(route) ||
		!factory.principal.Valid() || !sameReplicatedCatalogRoute(route, execution.Home.borrowedRoute()) {
		return nil, serviceauthz.Authority{}, nil, ErrDurableRequest
	}
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	pin, pinErr := executionpin.DerivePinID(binding)
	if err != nil || pinErr != nil {
		return nil, serviceauthz.Authority{}, nil, errors.Join(err, pinErr, ErrDurableRequestConflict)
	}
	identity := durableExecutionPinSessionIdentity(pin, factory.principal)
	stripe := &factory.stripes[durableExecutionPinSessionStripe(identity)]
	if err = stripe.acquire(ctx); err != nil {
		return nil, serviceauthz.Authority{}, nil, err
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(stripe.release)
	}
	session, err := factory.openLocked(ctx, execution, route, identity, terminal)
	if err != nil || session == nil {
		release()
		if err != nil {
			return nil, serviceauthz.Authority{}, nil, err
		}
		return nil, factory.principal, nil, nil
	}
	return session, factory.principal, release, nil
}

// ReopenReclaimedExecutionPinSession replaces a session the ledger-home group
// reclaimed, which the shard reports by refusing its next command with
// ErrRetryRetired: the session lapsed, or another controller's transition or
// the pin's release ended it. Its journal is destroyed and a fresh session is
// opened at a new epoch. The caller holds the identity latch the
// OpenExecutionPinSession that returned session took.
func (factory *JournaledDurableRequestExecutionPinSessionFactory) ReopenReclaimedExecutionPinSession(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
	session *NativeSession,
) (*NativeSession, error) {
	if factory == nil || ctx == nil || session == nil || session.journal == nil || session.pending {
		return nil, ErrDurableRequest
	}
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	pin, pinErr := executionpin.DerivePinID(binding)
	if err != nil || pinErr != nil {
		return nil, errors.Join(err, pinErr, ErrDurableRequestConflict)
	}
	identity := durableExecutionPinSessionIdentity(pin, factory.principal)
	if session.clientID != identity {
		return nil, ErrDurableRequestConflict
	}
	if err := session.journal.destroyReclaimed(); err != nil {
		return nil, err
	}
	reopened, err := factory.openLocked(ctx, execution, route, identity, false)
	if err != nil {
		return nil, err
	}
	if reopened == nil {
		return nil, ErrDurableRequestConflict
	}
	return reopened, nil
}

// openLocked opens the identity's session under its latch. A terminal open
// of an absent journal returns a nil session and no error.
func (factory *JournaledDurableRequestExecutionPinSessionFactory) openLocked(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
	identity replication.ID128,
	terminal bool,
) (*NativeSession, error) {
	resolver := BaseRelationResolver{Relation: 1}
	journalBinding, err := NativeSessionJournalBinding(
		route, string(route.Distribution), string(route.Shard), execution.Recipe.Tenant,
		resolver.Relation, serviceauthz.CapabilityExecutionPin,
	)
	if err != nil {
		return nil, err
	}
	journalPath, scoped, present, err := executionPinJournalPath(filepath.Join(factory.directory, hex.EncodeToString(identity[:])))
	if err != nil {
		return nil, err
	}
	if terminal && !present {
		// Check under the same identity latch as deletion. Concurrent terminal
		// replay must not recreate a session that another cleanup just removed.
		return nil, nil
	}
	if scoped {
		journalBinding = scopedNativeSessionJournalBinding(journalBinding)
	}
	journal, err := OpenNativeSessionJournal(NativeSessionJournalOptions{
		Path:     journalPath,
		ClientID: identity, RetryHome: execution.Recipe.Identity.RetryHome,
		MaxCommandBytes: replication.MaxCommandBytes, Binding: journalBinding,
	})
	if err != nil {
		return nil, err
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: factory.executor, Route: route,
		Distribution: string(route.Distribution), Shard: string(route.Shard),
		Tenant: execution.Recipe.Tenant, ClientID: identity,
		RetryHome: execution.Recipe.Identity.RetryHome, Resolver: resolver,
		Journal: journal, ProposalCapability: serviceauthz.CapabilityExecutionPin,
		ScopedCoordination: scoped,
		MaxRelationBatches: 1, MaxMutations: 1,
		InitialCommandBytes: replication.MaxExecutionPinCommandBytes,
		MaxCommandBytes:     replication.MaxCommandBytes,
	})
	if err != nil {
		return nil, err
	}
	if session.phase == nativeSessionNew && !session.pending {
		authorized, authErr := serviceauthz.WithAuthority(ctx, factory.principal)
		if authErr != nil {
			return nil, authErr
		}
		if _, openErr := session.Open(authorized, math.MaxInt64); openErr != nil && !session.pending {
			return nil, openErr
		}
	}
	if session.pending {
		pending, pendingErr := replication.OpenCommand(session.command)
		if pendingErr != nil {
			return nil, pendingErr
		}
		if pending.Kind() == replication.CommandSessionOpen {
			authorized, authErr := serviceauthz.WithAuthority(ctx, factory.principal)
			if authErr != nil {
				return nil, authErr
			}
			if _, retryErr := session.RetryPending(authorized); retryErr != nil {
				return nil, retryErr
			}
		}
	}
	terminalPhase := terminal && (session.phase == nativeSessionRetired || session.phase == nativeSessionReleased)
	if session.phase != nativeSessionActive && !session.pending && !terminalPhase {
		return nil, ErrDurableRequestConflict
	}
	return session, nil
}

// ExecutionPinPrincipal is the controller every session of this factory
// proposes as, and the gateway a ledger-borne Acquire names.
func (factory *JournaledDurableRequestExecutionPinSessionFactory) ExecutionPinPrincipal() serviceauthz.Authority {
	if factory == nil {
		return serviceauthz.Authority{}
	}
	return factory.principal
}

// ExecutionPinSessionPresent reports whether this gateway holds an exact-retry
// journal for the request's pin. Without one there is no pending pin command
// to settle, so a live lease of this controller is used without opening a
// session.
func (factory *JournaledDurableRequestExecutionPinSessionFactory) ExecutionPinSessionPresent(
	execution DurableRequestTypedExecutionContext,
) (bool, error) {
	if factory == nil || !factory.principal.Valid() {
		return false, ErrDurableRequest
	}
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	pin, pinErr := executionpin.DerivePinID(binding)
	if err != nil || pinErr != nil {
		return false, errors.Join(err, pinErr, ErrDurableRequestConflict)
	}
	identity := durableExecutionPinSessionIdentity(pin, factory.principal)
	_, _, present, err := executionPinJournalPath(filepath.Join(factory.directory, hex.EncodeToString(identity[:])))
	return present, err
}

func (factory *JournaledDurableRequestExecutionPinSessionFactory) RetireTerminalExecutionPinSession(
	ctx context.Context,
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
) error {
	if factory == nil || ctx == nil {
		return ErrDurableRequest
	}
	session, principal, release, err := factory.openExecutionPinSession(ctx, execution, route, true)
	if release != nil {
		defer release()
	}
	if err != nil {
		return err
	}
	if session == nil {
		return nil
	}
	authorized, err := serviceauthz.WithAuthority(ctx, principal)
	if err != nil {
		return err
	}
	// The release that ended the request reclaims the session its lease was
	// installed through, and a session that held no pin lapses on its own:
	// a retired-retry refusal proves the replicated session is gone, and only
	// the local journal remains to remove.
	if session.pending {
		if _, err = session.RetryPending(authorized); err != nil {
			if errors.Is(err, replicatedstate.ErrRetryRetired) && !session.pending {
				return session.journal.destroyReclaimed()
			}
			return err
		}
	}
	if session.phase == nativeSessionActive {
		if _, err = session.Retire(authorized); err != nil {
			if errors.Is(err, replicatedstate.ErrRetryRetired) && !session.pending {
				return session.journal.destroyReclaimed()
			}
			return err
		}
	}
	if session.phase == nativeSessionRetired {
		if _, err = session.Release(authorized); err != nil {
			return err
		}
	}
	if session.phase != nativeSessionReleased || session.pending || session.journal == nil {
		return ErrDurableRequestUnresolved
	}
	return session.journal.destroyReleased()
}

// RetireAcknowledgedExecutionPinSession durably removes a stale local session
// after replicated ACK state proves the corresponding global pin release. It
// is intentionally path-only: ACK collection may already have reclaimed the
// recipe bytes needed to reopen the native session.
func (factory *JournaledDurableRequestExecutionPinSessionFactory) RetireAcknowledgedExecutionPinSession(
	ctx context.Context,
	pin executionpin.PinID,
	route ReplicatedRoute,
	releaseCertificate replication.Digest,
) error {
	if factory == nil || ctx == nil {
		return ErrDurableRequest
	}
	if cause := executionPinSessionContextCause(ctx); cause != nil {
		return cause
	}
	if pin == (executionpin.PinID{}) || releaseCertificate == (replication.Digest{}) ||
		!validReplicatedRoute(route) || !factory.principal.Valid() {
		return ErrDurableRequest
	}
	identity := durableExecutionPinSessionIdentity(pin, factory.principal)
	stripe := &factory.stripes[durableExecutionPinSessionStripe(identity)]
	if err := stripe.acquire(ctx); err != nil {
		return err
	}
	defer stripe.release()
	base, _, _, err := executionPinJournalPath(filepath.Join(factory.directory, hex.EncodeToString(identity[:])))
	if err != nil {
		return err
	}
	var joined error
	for slot := 0; slot < 2; slot++ {
		if err := os.Remove(base + "." + string(rune('0'+slot))); err != nil &&
			!errors.Is(err, os.ErrNotExist) {
			joined = errors.Join(joined, err)
		}
	}
	directory, err := os.Open(factory.directory)
	if err == nil {
		joined = errors.Join(joined, directory.Sync(), directory.Close())
	} else {
		joined = errors.Join(joined, err)
	}
	return joined
}

func durableExecutionPinSessionStripe(identity replication.ID128) uint16 {
	return binary.LittleEndian.Uint16(identity[:2]) & (durableExecutionPinSessionStripes - 1)
}

func durableExecutionPinSessionIdentity(
	pin executionpin.PinID,
	principal serviceauthz.Authority,
) replication.ID128 {
	const domain = "vibedb/durable-request/execution-pin-session/1\x00"
	var material [len(domain) + len(pin) + len(principal.Node) + 8]byte
	cursor := copy(material[:], domain)
	cursor += copy(material[cursor:], pin[:])
	cursor += copy(material[cursor:], principal.Node[:])
	binary.LittleEndian.PutUint64(material[cursor:], principal.Generation)
	digest := sha256.Sum256(material[:])
	var identity replication.ID128
	copy(identity[:], digest[:])
	return identity
}

var _ DurableRequestExecutionPinSessionFactory = (*JournaledDurableRequestExecutionPinSessionFactory)(nil)
