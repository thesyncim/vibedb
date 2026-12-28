package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const (
	replicatedCatalogRouteSeedCandidateFormat   = 1
	replicatedCatalogRouteSeedCandidateSuffix   = ".pending"
	maxReplicatedCatalogRouteSeedCandidateBytes = maxReplicatedCatalogBytes + (64 << 10)
)

var ErrReplicatedCatalogRouteRestartRequired = errors.New(
	"gateway: certified catalog route rollover required",
)

type replicatedCatalogRouteSeedTracker struct {
	mu           sync.Mutex
	terminal     atomic.Bool
	immutable    *Snapshot
	path         string
	active       *Snapshot
	activeExists bool
	shutdown     chan struct{}
	terminalErr  error
}

// ReplicatedCatalogRouteSeedControl couples continuous certified catalog reads
// to one local route seed. Route changes are durable live rollovers. The
// shutdown channel is reserved for local seed corruption or durability
// uncertainty; callers must quiesce and call CompleteQuiescedHandoff only for
// that terminal case.
type ReplicatedCatalogRouteSeedControl struct {
	authority *ReplicatedCatalogAuthority
	tracker   *replicatedCatalogRouteSeedTracker
}

// InstallReplicatedCatalogRouteSeed continuously persists certified catalog
// heads. Byte-identical current heads do no disk I/O. A reachability-only
// change is promoted directly; a command-fence change is staged until the
// authority's durable predecessor/new-session handoff completes.
func (authority *ReplicatedCatalogAuthority) InstallReplicatedCatalogRouteSeed(
	ctx context.Context,
	path string,
	immutableGenesis *Snapshot,
) (*ReplicatedCatalogRouteSeedControl, error) {
	if authority == nil || ctx == nil || path == "" || immutableGenesis == nil ||
		immutableGenesis.Generation() != 1 || authority.routeSeed.Load() != nil {
		return nil, ErrReplicatedCatalog
	}
	state, err := LoadReplicatedCatalogRouteSeed(path)
	if err != nil {
		return nil, err
	}
	if _, pending := state.Pending(); pending {
		return nil, ErrReplicatedCatalogConflict
	}
	active, activeExists := state.Active()
	if !activeExists {
		active = immutableGenesis
	}
	var scratch [ServingReplicaCount]ReplicatedEndpoint
	route, ok := active.ResolveReplicatedRoute(
		ReplicatedCatalogDistribution, ReplicatedCatalogShard, scratch[:0],
	)
	if !ok || !sameReplicatedCatalogRoute(route, authority.route) {
		return nil, ErrReplicatedCatalogConflict
	}
	tracker := &replicatedCatalogRouteSeedTracker{
		immutable: immutableGenesis, path: path, active: active,
		activeExists: activeExists, shutdown: make(chan struct{}),
	}
	if !authority.routeSeed.CompareAndSwap(nil, tracker) {
		return nil, ErrReplicatedCatalog
	}
	_, err = authority.readAttested(ctx, immutableGenesis)
	control := &ReplicatedCatalogRouteSeedControl{authority: authority, tracker: tracker}
	if err != nil {
		if tracker.terminal.Load() {
			return control, nil
		}
		authority.routeSeed.CompareAndSwap(tracker, nil)
		return nil, err
	}
	return control, nil
}

// ShutdownRequired closes exactly once when local certified-seed durability is
// uncertain. A normal catalog membership/route rollover never closes it;
// foreground traffic remains admitted while the session follows the new
// certified route.
func (control *ReplicatedCatalogRouteSeedControl) ShutdownRequired() <-chan struct{} {
	if control == nil || control.tracker == nil {
		return nil
	}
	return control.tracker.shutdown
}

// ReplicatedCatalogRouteSeedControl returns the installed continuous seed
// controller. It is nil until InstallReplicatedCatalogRouteSeed succeeds.
func (authority *ReplicatedCatalogAuthority) ReplicatedCatalogRouteSeedControl() *ReplicatedCatalogRouteSeedControl {
	if authority == nil {
		return nil
	}
	tracker := authority.routeSeed.Load()
	if tracker == nil {
		return nil
	}
	return &ReplicatedCatalogRouteSeedControl{authority: authority, tracker: tracker}
}

// TerminalError reports why ShutdownRequired closed.
func (control *ReplicatedCatalogRouteSeedControl) TerminalError() error {
	if control == nil || control.tracker == nil {
		return ErrReplicatedCatalog
	}
	control.tracker.mu.Lock()
	defer control.tracker.mu.Unlock()
	return control.tracker.terminalErr
}

// CompleteQuiescedHandoff settles and destroys the old durable session before
// promoting a binding-changing candidate. It is safe to retry after every
// outcome-unknown Retire, Release, journal removal, candidate rename, or
// directory fsync; the active seed is never lost or advanced before release.
func (control *ReplicatedCatalogRouteSeedControl) CompleteQuiescedHandoff(
	ctx context.Context,
) error {
	if control == nil || control.authority == nil || control.tracker == nil || ctx == nil ||
		!control.tracker.terminal.Load() {
		return ErrReplicatedCatalog
	}
	authority, tracker := control.authority, control.tracker
	authority.mu.Lock()
	defer authority.mu.Unlock()
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	state, err := LoadReplicatedCatalogRouteSeed(tracker.path)
	if err != nil {
		return err
	}
	pending, pendingExists := state.Pending()
	active, activeExists := state.Active()
	candidate := pending
	if !pendingExists {
		candidate = active
	}
	if candidate == nil || !activeExists && !pendingExists {
		return errors.Join(tracker.terminalErr, ErrReplicatedCatalogConflict)
	}
	var scratch [ServingReplicaCount]ReplicatedEndpoint
	nextRoute, ok := candidate.ResolveReplicatedRoute(
		ReplicatedCatalogDistribution, ReplicatedCatalogShard, scratch[:0],
	)
	if !ok {
		return errors.Join(tracker.terminalErr, ErrReplicatedCatalogMissing)
	}
	changed := !sameReplicatedCatalogRoute(authority.route, nextRoute)
	if changed {
		if authority.session == nil || authority.session.journal == nil {
			return errors.Join(tracker.terminalErr, ErrNativeSession)
		}
		present, presentErr := NativeSessionJournalPresent(authority.session.journal.base)
		if presentErr != nil {
			return errors.Join(tracker.terminalErr, presentErr)
		}
		if present {
			authorized, authorizeErr := serviceauthz.WithAuthority(ctx, authority.authority)
			if authorizeErr != nil {
				return errors.Join(tracker.terminalErr, authorizeErr)
			}
			if err = authority.session.RetireReleaseAndDestroy(authorized); err != nil {
				return errors.Join(tracker.terminalErr, err)
			}
		}
	}
	if pendingExists {
		if err = state.PromotePending(); err != nil {
			return errors.Join(tracker.terminalErr, err)
		}
		tracker.active, tracker.activeExists = pending, true
	}
	return tracker.terminalErr
}

func (tracker *replicatedCatalogRouteSeedTracker) isCurrent(snapshot *Snapshot) bool {
	if tracker == nil || snapshot == nil {
		return false
	}
	tracker.mu.Lock()
	current := !tracker.terminal.Load() && tracker.activeExists && tracker.active == snapshot
	tracker.mu.Unlock()
	return current
}

func (tracker *replicatedCatalogRouteSeedTracker) observe(
	receipt ReplicatedCatalogSeedReceipt,
) error {
	if tracker == nil || receipt.authority == nil || receipt.snapshot == nil {
		return ErrReplicatedCatalog
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.terminal.Load() {
		return tracker.terminalErr
	}
	if receipt.authority.routeSeed.Load() != tracker {
		return ErrReplicatedCatalog
	}
	if tracker.activeExists && receipt.snapshot.Generation() == tracker.active.Generation() {
		if tracker.active == receipt.snapshot {
			return nil
		}
		equal, err := tracker.active.equalCatalog(receipt.snapshot)
		if err != nil || !equal {
			return tracker.terminateLocked(errors.Join(err, ErrReplicatedCatalogConflict))
		}
		return nil
	}
	if tracker.activeExists && receipt.snapshot.Generation() < tracker.active.Generation() {
		// Attestation runs outside the publication lock. A read of the prior
		// authenticated head can arrive after a newer receipt was installed.
		// Reject the stale observation without treating that ordering as a
		// durability failure or shutting down the already newer authority.
		return ErrStaleGeneration
	}
	expected := uint64(0)
	if tracker.activeExists {
		expected = tracker.active.Generation()
	}
	if err := receipt.authority.StageReplicatedCatalogRouteSeedAfter(
		tracker.path, expected, receipt,
	); err != nil {
		return tracker.terminateLocked(err)
	}
	state, err := LoadReplicatedCatalogRouteSeed(tracker.path)
	if err != nil {
		return tracker.terminateLocked(err)
	}
	pending, found := state.Pending()
	if !found {
		return tracker.terminateLocked(ErrReplicatedCatalogConflict)
	}
	equal, compareErr := pending.equalCatalog(receipt.snapshot)
	if compareErr != nil || !equal {
		return tracker.terminateLocked(errors.Join(compareErr, ErrReplicatedCatalogConflict))
	}
	var scratch [ServingReplicaCount]ReplicatedEndpoint
	nextRoute, ok := pending.ResolveReplicatedRoute(
		ReplicatedCatalogDistribution, ReplicatedCatalogShard, scratch[:0],
	)
	if !ok {
		return tracker.terminateLocked(ErrReplicatedCatalogMissing)
	}
	previousRoute := receipt.authority.route
	if tracker.activeExists {
		var previousReplicas [ServingReplicaCount]ReplicatedEndpoint
		if activeRoute, activeOK := tracker.active.ResolveReplicatedRoute(
			ReplicatedCatalogDistribution, ReplicatedCatalogShard, previousReplicas[:0],
		); !activeOK {
			return tracker.terminateLocked(ErrReplicatedCatalogConflict)
		} else {
			previousRoute = activeRoute
		}
	}
	if !catalogRouteRolloverCompatible(previousRoute, nextRoute) ||
		!catalogCommandProgression(previousRoute.Command, nextRoute.Command) {
		return tracker.terminateLocked(ErrReplicatedCatalogConflict)
	}
	if sameReplicatedCatalogRoute(previousRoute, nextRoute) {
		if err = state.PromotePending(); err != nil {
			return tracker.terminateLocked(err)
		}
		if err = tracker.updateSessionReachabilityLocked(receipt.authority, nextRoute); err != nil {
			return tracker.terminateLocked(err)
		}
		tracker.active, tracker.activeExists = pending, true
		return nil
	}
	// A physical endpoint reorder with an identical apply-visible command does
	// not change the NativeSessionJournalBinding. It is safe to advance the
	// reachability seed directly; only command-fence changes require the
	// predecessor/new-journal handoff below.
	if previousRoute.Command == nextRoute.Command {
		if err = state.PromotePending(); err != nil {
			return tracker.terminateLocked(err)
		}
		if err = tracker.updateSessionReachabilityLocked(receipt.authority, nextRoute); err != nil {
			return tracker.terminateLocked(err)
		}
		tracker.active, tracker.activeExists = pending, true
		return nil
	}
	// A changed route is staged but not promoted until the owning catalog
	// session has completed its durable old-binding handoff. This keeps the
	// active seed, session journal, and authority route coherent across a crash;
	// the authority callback settles the old exact journal and then calls the
	// proof-bearing promotion below.
	return ErrReplicatedCatalogRouteRestartRequired
}

func (tracker *replicatedCatalogRouteSeedTracker) promotePending(
	receipt ReplicatedCatalogSeedReceipt,
) error {
	if tracker == nil || receipt.snapshot == nil {
		return ErrReplicatedCatalog
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.terminal.Load() || receipt.authority == nil ||
		receipt.authority.routeSeed.Load() != tracker {
		return ErrReplicatedCatalogRouteRestartRequired
	}
	state, err := LoadReplicatedCatalogRouteSeed(tracker.path)
	if err != nil {
		return tracker.terminateLocked(err)
	}
	pending, found := state.Pending()
	if !found || pending == nil {
		return tracker.terminateLocked(ErrReplicatedCatalogConflict)
	}
	equal, err := pending.equalCatalog(receipt.snapshot)
	if err != nil || !equal {
		return tracker.terminateLocked(errors.Join(err, ErrReplicatedCatalogConflict))
	}
	if err = state.PromotePending(); err != nil {
		return tracker.terminateLocked(err)
	}
	tracker.active, tracker.activeExists = pending, true
	return nil
}

// catalogRouteRolloverCompatible keeps the durable session bound to the same
// catalog authority while allowing its placement fence and physical voter
// addresses to advance. The group/range identity is authority; command
// placement fields and replicas are the values that rollover is meant to
// change.
func catalogRouteRolloverCompatible(left, right ReplicatedRoute) bool {
	return catalogBootstrapRoute(left) && catalogBootstrapRoute(right) &&
		left.Group == right.Group && left.AllocationGeneration == right.AllocationGeneration &&
		left.RangeIdentity == right.RangeIdentity &&
		left.LineageDigest == right.LineageDigest &&
		left.ForwardingRuleDigest == right.ForwardingRuleDigest &&
		len(right.Replicas) == ServingReplicaCount
}

// updateSessionReachabilityLocked follows a route whose apply-visible command
// is unchanged. NativeSessionJournalBinding intentionally excludes physical
// addresses, so changing only this immutable reachability coordinate does not
// require a new journal. The caller is observeCatalogReceiptLocked, which owns
// authority.mu; keeping this mutation there prevents a rollover callback from
// observing a holder cut that still carries predecessor addresses.
func (tracker *replicatedCatalogRouteSeedTracker) updateSessionReachabilityLocked(
	authority *ReplicatedCatalogAuthority, nextRoute ReplicatedRoute,
) error {
	if tracker == nil || authority == nil || authority.session == nil ||
		!catalogBootstrapRoute(nextRoute) || authority.session.route.Command != nextRoute.Command ||
		authority.session.route.Group != nextRoute.Group ||
		authority.session.route.AllocationGeneration != nextRoute.AllocationGeneration {
		return ErrReplicatedCatalogConflict
	}
	authority.session.route = nextRoute
	authority.session.route.Replicas = append([]ReplicatedEndpoint(nil), nextRoute.Replicas...)
	return nil
}

func (tracker *replicatedCatalogRouteSeedTracker) terminateLocked(err error) error {
	if err == nil {
		err = ErrReplicatedCatalog
	}
	if !tracker.terminal.Load() {
		tracker.terminalErr = err
		tracker.terminal.Store(true)
		close(tracker.shutdown)
	}
	return tracker.terminalErr
}

func (tracker *replicatedCatalogRouteSeedTracker) fail(err error) error {
	if tracker == nil {
		return errors.Join(err, ErrReplicatedCatalog)
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	return tracker.terminateLocked(err)
}

func (authority *ReplicatedCatalogAuthority) observePublishedCatalog(
	ctx context.Context, snapshot *Snapshot,
) error {
	if ctx == nil {
		return ErrReplicatedCatalog
	}
	tracker := authority.routeSeed.Load()
	if tracker == nil {
		return nil
	}
	head, err := appendReplicatedCatalogDocument(nil, snapshot, maxReplicatedCatalogBytes)
	if err != nil {
		return tracker.fail(err)
	}
	canonical, err := openTypedControlPlaneDocument(
		head, replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes,
	)
	if err != nil {
		return tracker.fail(err)
	}
	// Reopen the exact bytes committed to RF3. In-memory proposal snapshots may
	// omit derived catalog-lineage scalars that canonical decoding reconstructs;
	// the sealed route receipt must carry the byte-exact durable head image, not
	// a caller-owned pre-publication representation.
	certified, err := OpenSnapshotDocument(canonical)
	if err != nil {
		return tracker.fail(err)
	}
	return authority.observeCatalogReceiptLocked(ctx, ReplicatedCatalogSeedReceipt{
		authority: authority, snapshot: certified, canonical: canonical,
		headBytes: uint64(len(head)), headDigest: sha256.Sum256(head),
	})
}

func (authority *ReplicatedCatalogAuthority) observeCatalogReceiptLocked(
	ctx context.Context, receipt ReplicatedCatalogSeedReceipt,
) error {
	if authority == nil || ctx == nil || receipt.snapshot == nil {
		return ErrReplicatedCatalog
	}
	tracker := authority.routeSeed.Load()
	if tracker == nil {
		return nil
	}
	err := tracker.observe(receipt)
	if !errors.Is(err, ErrReplicatedCatalogRouteRestartRequired) {
		return err
	}
	if authority.rollover == nil {
		return err
	}
	// Serialize callbacks independently of catalog publication. The tracker
	// retains the pending candidate while the old journal is being settled.
	authority.rolloverMu.Lock()
	defer authority.rolloverMu.Unlock()
	var oldRoute ReplicatedRoute
	if authority.session != nil {
		oldRoute = authority.session.route
	} else {
		oldRoute = authority.route
	}
	var scratch [ServingReplicaCount]ReplicatedEndpoint
	nextRoute, ok := receipt.snapshot.ResolveReplicatedRoute(
		ReplicatedCatalogDistribution, ReplicatedCatalogShard, scratch[:0],
	)
	if !ok || !catalogRouteRolloverCompatible(oldRoute, nextRoute) ||
		!catalogCommandProgression(oldRoute.Command, nextRoute.Command) {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	authorizedCtx, authorizeErr := authority.authorizedContext(ctx)
	if authorizeErr != nil {
		return authorizeErr
	}
	rollover, rolloverErr := authority.rollover(authorizedCtx, oldRoute, nextRoute, receipt.snapshot)
	if rolloverErr != nil {
		return rolloverErr
	}
	nextSession := rollover.Session
	if authority.session == nil || nextSession == nil || nextSession.executor != authority.executor ||
		nextSession.phase != nativeSessionActive || nextSession.pending ||
		!nextSession.catalogControl ||
		nextSession.proposalCapability != serviceauthz.CapabilityTopology ||
		nextSession.baseRelation() != authority.session.baseRelation() ||
		!bytes.Equal(nextSession.tenant, authority.session.tenant) ||
		!sameReplicatedCatalogRoute(nextSession.route, nextRoute) {
		return errors.Join(err, ErrNativeSession)
	}
	if nextSession.catalogBootstrap == nil || authority.session == nil ||
		nextSession.clientID != authority.session.clientID ||
		nextSession.retryHome != authority.session.retryHome {
		return errors.Join(err, ErrNativeSession)
	}
	bootstrapEqual, bootstrapErr := nextSession.catalogBootstrap.equalCatalog(receipt.snapshot)
	if bootstrapErr != nil || !bootstrapEqual {
		return errors.Join(bootstrapErr, ErrNativeSession)
	}
	binding, bindingErr := NativeSessionJournalBinding(
		nextRoute, nextSession.distribution, nextSession.shard, nextSession.tenant,
		nextSession.baseRelation(), nextSession.proposalCapability,
	)
	if bindingErr != nil || nextSession.journal == nil || nextSession.journal.binding != binding {
		return errors.Join(bindingErr, ErrNativeSession)
	}
	nextSession.catalogControl = true
	nextSession.catalogHolder = authority.holder
	authority.session = nextSession
	if promoteErr := tracker.promotePending(receipt); promoteErr != nil {
		return promoteErr
	}
	if rollover.Complete != nil {
		if completeErr := rollover.Complete(); completeErr != nil {
			return tracker.fail(completeErr)
		}
	}
	return nil
}
