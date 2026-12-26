package gatewayruntime

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func completeReplicatedCatalogRouteSeedHandoff(
	control *gateway.ReplicatedCatalogRouteSeedControl,
	attempts int,
	attemptTimeout time.Duration,
) (bool, error) {
	if control == nil {
		return false, nil
	}
	select {
	case <-control.ShutdownRequired():
	default:
		return false, nil
	}
	ctx, cancel := context.WithTimeout(
		context.Background(), replicatedCatalogRouteHandoffTimeout(attempts, attemptTimeout),
	)
	defer cancel()
	return true, control.CompleteQuiescedHandoff(ctx)
}

func loadReplicatedCatalogSeeds(
	genesisPath, routeSeedPath string,
) (*gateway.Snapshot, *gateway.Snapshot, gateway.ReplicatedCatalogRouteSeedState, error) {
	if err := gateway.ValidateReplicatedCatalogRouteSeedSeparation(
		genesisPath, routeSeedPath,
	); err != nil {
		return nil, nil, gateway.ReplicatedCatalogRouteSeedState{}, err
	}
	genesis, err := gateway.LoadSnapshot(genesisPath)
	if err != nil || genesis.Generation() != 1 {
		return nil, nil, gateway.ReplicatedCatalogRouteSeedState{},
			errors.Join(err, gateway.ErrReplicatedCatalog)
	}
	state, err := gateway.LoadReplicatedCatalogRouteSeed(routeSeedPath)
	if err != nil {
		return nil, nil, gateway.ReplicatedCatalogRouteSeedState{}, err
	}
	routeSeed, found := state.Active()
	if !found {
		routeSeed = genesis
	}
	return genesis, routeSeed, state, nil
}

func sameReplicatedCatalogRoute(left, right gateway.ReplicatedRoute) bool {
	if left.Distribution != right.Distribution || left.Shard != right.Shard ||
		left.Group != right.Group ||
		left.AllocationGeneration != right.AllocationGeneration ||
		left.Command != right.Command || left.RangeIdentity != right.RangeIdentity ||
		left.LineageDigest != right.LineageDigest ||
		left.ForwardingRuleDigest != right.ForwardingRuleDigest ||
		len(left.Replicas) != len(right.Replicas) {
		return false
	}
	for index := range left.Replicas {
		if left.Replicas[index] != right.Replicas[index] {
			return false
		}
	}
	return true
}

func settleReplicatedCatalogSessionStartup(
	ctx context.Context, session *gateway.NativeSession, attempts int, lease time.Duration,
) error {
	if ctx == nil || session == nil || attempts <= 0 || lease <= 0 {
		return gateway.ErrNativeSession
	}
	renew := session.Status().Active && !session.Status().Pending
	for attempt := 0; attempt < attempts; attempt++ {
		var err error
		status := session.Status()
		switch {
		case status.Pending:
			_, err = session.RetryPending(ctx)
		case !status.Active:
			deadline := time.Now().Add(lease).UnixNano()
			if deadline <= 0 {
				return gateway.ErrNativeSession
			}
			_, err = session.Open(ctx, deadline)
		case renew:
			next := time.Now().Add(lease).UnixNano()
			if next <= status.LeaseDeadline {
				if status.LeaseDeadline == math.MaxInt64 {
					return gateway.ErrNativeSession
				}
				next = status.LeaseDeadline + 1
			}
			_, err = session.Renew(ctx, status.LeaseDeadline, next)
		default:
			return nil
		}
		if err == nil {
			return nil
		}
		if !errors.Is(err, gateway.ErrReplicatedLeader) &&
			!errors.Is(err, raftservice.ErrOutcomeUnknown) {
			return err
		}
		if attempt+1 == attempts {
			return err
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, context.Cause(ctx))
		case <-timer.C:
		}
	}
	return gateway.ErrNativeSession
}

func replicatedCatalogRouteHandoffTimeout(attempts int, attemptTimeout time.Duration) time.Duration {
	const minimum = 5 * time.Second
	const maximum = 2 * time.Minute
	if attempts <= 0 || attemptTimeout <= 0 {
		return minimum
	}
	// A retained outcome-unknown command, Retire, and Release can each execute
	// one independently bounded proposal. Cap the aggregate shutdown budget: an
	// interrupted handoff is durable and resumes from the pending seed plus
	// native-session journal on the next process start.
	factor := int64(attempts)
	if factor > math.MaxInt64/3 {
		return maximum
	}
	factor *= 3
	if attemptTimeout > maximum/time.Duration(factor) {
		return maximum
	}
	timeout := attemptTimeout * time.Duration(factor)
	if timeout < minimum {
		return minimum
	}
	return timeout
}

const replicatedCatalogControllerTenant = byte(1)

func decodeFixedHex(encoded string, destination []byte) error {
	if len(encoded) != hex.EncodedLen(len(destination)) {
		return gateway.ErrReplicatedCatalog
	}
	written, err := hex.Decode(destination, []byte(encoded))
	if err != nil || written != len(destination) {
		return gateway.ErrReplicatedCatalog
	}
	return nil
}

type replicatedCatalogHandoff struct {
	journalPath        string
	currentJournalPath string
	handoffPath        string
	handoff            catalogSessionHandoff
	handoffFound       bool
	routeSeedState     gateway.ReplicatedCatalogRouteSeedState
	routeSeed          *gateway.Snapshot
	route              gateway.ReplicatedRoute
	relation           replication.RelationID
	holder             *gateway.CatalogHolder
	authorizedContext  context.Context
	attempts           int
	lease              time.Duration
	newSession         func(gateway.ReplicatedRoute, string, *gateway.Snapshot) (*gateway.NativeSession, error)
	openAndSettle      func(gateway.ReplicatedRoute, string, *gateway.Snapshot) (*gateway.NativeSession, error)
	resumedSession     *gateway.NativeSession
	currentSession     *gateway.NativeSession
}

func (h *replicatedCatalogHandoff) resume() error {
	var err error
	// A crash can occur after the route-seed rename and before the handoff
	// record reaches Complete. Reconcile that durable active cut first; the
	// absence of a pending file is not permission to fall back to the base
	// journal path.
	if h.handoffFound && h.handoff.Phase == catalogSessionHandoffComplete {
		// Complete is also the durable pointer to the exact journal binding.
		// Catalog generations may advance afterwards for metadata or an
		// address-only reachability publication while retaining that binding.
		// Requiring the old generation number here would reopen the base
		// journal after a cleanly completed handoff and strand recovery.
		active, activeExists := h.routeSeedState.Active()
		if activeExists && active != nil && active.Generation() >= h.handoff.NextGeneration {
			var activeReplicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
			activeRoute, activeOK := active.ResolveReplicatedRoute(
				gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard,
				activeReplicas[:0],
			)
			binding, bindingErr := gateway.NativeSessionJournalBinding(
				activeRoute, string(gateway.ReplicatedCatalogDistribution),
				string(gateway.ReplicatedCatalogShard), []byte{replicatedCatalogControllerTenant},
				h.relation, serviceauthz.CapabilityTopology,
			)
			expectedPath := catalogSessionJournalPath(h.journalPath, h.handoff.NextGeneration)
			if activeOK && bindingErr == nil && binding == h.handoff.NextBinding &&
				h.handoff.CurrentJournalPath == expectedPath && h.handoff.NextJournalPath == expectedPath &&
				catalogSessionHandoffPathsValid(h.handoff, h.journalPath) {
				nextSession, openErr := h.openAndSettle(activeRoute, expectedPath, active)
				if openErr != nil {
					return openErr
				}
				h.resumedSession = nextSession
				h.currentJournalPath = expectedPath
				h.routeSeed, h.route = active, activeRoute
				return nil
			}
		}
	}
	if h.handoffFound && h.handoff.Phase >= catalogSessionHandoffNewReady {
		active, activeExists := h.routeSeedState.Active()
		if activeExists && active != nil && active.Generation() == h.handoff.NextGeneration {
			var activeReplicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
			activeRoute, activeOK := active.ResolveReplicatedRoute(
				gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard,
				activeReplicas[:0],
			)
			if !activeOK {
				return gateway.ErrReplicatedCatalogMissing
			}
			digest, digestErr := gateway.CatalogSnapshotDigest(active)
			binding, bindingErr := gateway.NativeSessionJournalBinding(
				activeRoute, string(gateway.ReplicatedCatalogDistribution),
				string(gateway.ReplicatedCatalogShard), []byte{replicatedCatalogControllerTenant},
				h.relation, serviceauthz.CapabilityTopology,
			)
			expectedPath := catalogSessionJournalPath(h.journalPath, h.handoff.NextGeneration)
			if digestErr != nil || bindingErr != nil || digest != h.handoff.NextSnapshotDigest ||
				binding != h.handoff.NextBinding || h.handoff.NextJournalPath != expectedPath ||
				h.handoff.CurrentJournalPath != expectedPath ||
				!catalogSessionHandoffPathsValid(h.handoff, h.journalPath) {
				return errors.Join(digestErr, bindingErr, gateway.ErrReplicatedCatalogConflict)
			}
			nextSession, openErr := h.openAndSettle(activeRoute, expectedPath, active)
			if openErr != nil {
				return openErr
			}
			h.resumedSession = nextSession
			h.currentJournalPath = expectedPath
			h.routeSeed, h.route = active, activeRoute
			pendingAfterRecovery, pendingAfterRecoveryExists := h.routeSeedState.Pending()
			if pendingAfterRecoveryExists {
				// The pending file may already describe a subsequent catalog
				// move observed after this handoff. Promote only the candidate
				// named by this durable transition. A newer candidate is
				// handled below as a fresh serialized rollover.
				if pendingAfterRecovery == nil || pendingAfterRecovery.Generation() < h.handoff.NextGeneration {
					return gateway.ErrReplicatedCatalogConflict
				}
				if pendingAfterRecovery.Generation() == h.handoff.NextGeneration {
					refreshed, promoteErr := h.routeSeedState.PromotePendingAndReload()
					if promoteErr != nil {
						return promoteErr
					}
					h.routeSeedState = refreshed
				}
			}
			if h.handoff.Phase != catalogSessionHandoffComplete {
				h.handoff, openErr = catalogSessionHandoffPhaseAdvance(
					h.handoff, catalogSessionHandoffComplete, expectedPath,
				)
				if openErr != nil {
					return openErr
				}
				if openErr = storeCatalogSessionHandoff(h.handoffPath, h.handoff); openErr != nil {
					return openErr
				}
			}
			if pendingAfterRecoveryExists && pendingAfterRecovery.Generation() > h.handoff.NextGeneration {
				// The active session and seed now agree on the completed
				// predecessor. Keep that exact next journal as the old
				// binding while the following candidate goes through its own
				// durable handoff record.
				h.handoffFound = false
			} else {
				return nil
			}
		}
	}
	pending, pendingExists := h.routeSeedState.Pending()
	if !pendingExists {
		if h.handoffFound {
			// Every nonterminal record names a candidate that must still be
			// present, and a complete record must agree with the active seed.
			// Missing evidence is never permission to reopen a predecessor.
			return gateway.ErrReplicatedCatalogConflict
		}
		return nil
	}
	var pendingReplicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	pendingRoute, pendingOK := pending.ResolveReplicatedRoute(
		gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard,
		pendingReplicas[:0],
	)
	if !pendingOK {
		return gateway.ErrReplicatedCatalogMissing
	}
	changed := !sameReplicatedCatalogRoute(h.route, pendingRoute)
	if !changed {
		if h.handoffFound && h.handoff.Phase != catalogSessionHandoffComplete {
			return gateway.ErrReplicatedCatalogConflict
		}
		refreshed, promoteErr := h.routeSeedState.PromotePendingAndReload()
		if promoteErr != nil {
			return promoteErr
		}
		h.routeSeedState, h.routeSeed = refreshed, pending
		return nil
	}
	active, activeExists := h.routeSeedState.Active()
	if !activeExists || active == nil {
		return gateway.ErrReplicatedCatalogConflict
	}
	if h.handoffFound && h.handoff.Phase == catalogSessionHandoffComplete {
		// The complete record is the durable current-journal pointer. A
		// subsequent catalog move starts a fresh transition record.
		h.handoffFound = false
	}
	if !h.handoffFound {
		nextPath := catalogSessionJournalPath(h.journalPath, pending.Generation())
		h.handoff, err = catalogSessionHandoffFromRoutes(
			h.route, pendingRoute, active, pending, h.currentJournalPath, nextPath, h.relation,
			catalogSessionJournalGeneration(h.journalPath, h.currentJournalPath),
		)
		if err != nil {
			return err
		}
		if !catalogSessionHandoffPathsValid(h.handoff, h.journalPath) {
			return gateway.ErrReplicatedCatalogConflict
		}
		if err = storeCatalogSessionHandoff(h.handoffPath, h.handoff); err != nil {
			return err
		}
		h.handoffFound = true
	} else {
		if h.handoff.OldGeneration != active.Generation() ||
			h.handoff.NextGeneration != pending.Generation() {
			return gateway.ErrReplicatedCatalogConflict
		}
		if evidenceErr := validateCatalogSessionHandoffEvidence(
			h.handoff, h.route, pendingRoute, active, pending, h.relation,
		); evidenceErr != nil {
			return evidenceErr
		}
		expectedNextPath := catalogSessionJournalPath(h.journalPath, pending.Generation())
		expectedCurrentPath := h.handoff.OldJournalPath
		if h.handoff.Phase >= catalogSessionHandoffNewReady {
			expectedCurrentPath = h.handoff.NextJournalPath
		}
		if !catalogSessionHandoffPathsValid(h.handoff, h.journalPath) ||
			h.handoff.NextJournalPath != expectedNextPath || h.currentJournalPath != expectedCurrentPath {
			return gateway.ErrReplicatedCatalogConflict
		}
	}
	var nextSession *gateway.NativeSession
	if h.handoff.Phase <= catalogSessionHandoffPrepared {
		present, presentErr := gateway.NativeSessionJournalPresent(h.handoff.OldJournalPath)
		if presentErr != nil {
			return presentErr
		}
		if present {
			oldSession, openErr := h.newSession(h.route, h.handoff.OldJournalPath, active)
			if openErr != nil {
				return openErr
			}
			status := oldSession.Status()
			if status.Pending {
				if settleErr := oldSession.SettleCatalogRouteHandoff(
					h.authorizedContext, pendingRoute, pending,
				); settleErr != nil {
					return settleErr
				}
				// Settling the retained command leaves the predecessor
				// journal active. Re-read the phase before deciding whether
				// its retire/release proof can continue.
				status = oldSession.Status()
			}
			if status.Active || status.Retired || status.Released {
				var settleErr error
				if status.Released {
					settleErr = oldSession.RetireReleaseAndDestroy(h.authorizedContext)
				} else {
					settleErr = oldSession.RetireReleaseAndDestroyViaCatalogRoute(
						h.authorizedContext, pendingRoute, pending,
					)
				}
				if settleErr != nil {
					return settleErr
				}
			} else {
				return gateway.ErrReplicatedCatalogConflict
			}
		}
		h.handoff, err = catalogSessionHandoffPhaseAdvance(
			h.handoff, catalogSessionHandoffOldSettled, h.handoff.OldJournalPath,
		)
		if err != nil {
			return err
		}
		if err = storeCatalogSessionHandoff(h.handoffPath, h.handoff); err != nil {
			return err
		}
	}
	if h.handoff.Phase <= catalogSessionHandoffOldSettled {
		nextSession, err = h.openAndSettle(pendingRoute, h.handoff.NextJournalPath, pending)
		if err != nil {
			return err
		}
		h.handoff, err = catalogSessionHandoffPhaseAdvance(
			h.handoff, catalogSessionHandoffNewReady, h.handoff.NextJournalPath,
		)
		if err != nil {
			return err
		}
		if err = storeCatalogSessionHandoff(h.handoffPath, h.handoff); err != nil {
			return err
		}
	}
	if nextSession == nil {
		nextSession, err = h.openAndSettle(pendingRoute, h.handoff.NextJournalPath, pending)
		if err != nil {
			return err
		}
	}
	refreshed, promoteErr := h.routeSeedState.PromotePendingAndReload()
	if promoteErr != nil {
		return promoteErr
	}
	h.routeSeedState, h.routeSeed, h.route = refreshed, pending, pendingRoute
	h.resumedSession = nextSession
	h.handoff, err = catalogSessionHandoffPhaseAdvance(
		h.handoff, catalogSessionHandoffComplete, h.handoff.NextJournalPath,
	)
	if err != nil {
		return err
	}
	return storeCatalogSessionHandoff(h.handoffPath, h.handoff)
}

func (h *replicatedCatalogHandoff) rollover(
	rolloverCtx context.Context, oldRoute, nextRoute gateway.ReplicatedRoute,
	nextSnapshot *gateway.Snapshot,
) (gateway.ReplicatedCatalogSessionRolloverResult, error) {
	oldSnapshot := h.holder.Current()
	if oldSnapshot == nil {
		oldSnapshot = h.routeSeed
	}
	nextPath := catalogSessionJournalPath(h.journalPath, nextSnapshot.Generation())
	handoff, handoffErr := catalogSessionHandoffFromRoutes(
		oldRoute, nextRoute, oldSnapshot, nextSnapshot,
		h.currentJournalPath, nextPath, h.relation,
		catalogSessionJournalGeneration(h.journalPath, h.currentJournalPath),
	)
	if handoffErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
	}
	if !catalogSessionHandoffPathsValid(handoff, h.journalPath) {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, gateway.ErrReplicatedCatalogConflict
	}
	if handoffErr = storeCatalogSessionHandoff(h.handoffPath, handoff); handoffErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
	}
	if h.currentSession == nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, gateway.ErrNativeSession
	}
	currentRoute, currentRouteOK := h.currentSession.CatalogRoute()
	if !currentRouteOK || !sameReplicatedCatalogRoute(currentRoute, oldRoute) {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, gateway.ErrNativeSession
	}
	status := h.currentSession.Status()
	if status.Pending {
		if handoffErr = h.currentSession.SettleCatalogRouteHandoff(
			rolloverCtx, nextRoute, nextSnapshot,
		); handoffErr != nil {
			return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
		}
		// RetryPending settles the exact old bytes but leaves this
		// predecessor active until the explicit Retire and Release
		// commands below. Refresh the phase after that settlement.
		status = h.currentSession.Status()
	}
	if status.Active || status.Retired || status.Released {
		if status.Released {
			handoffErr = h.currentSession.RetireReleaseAndDestroy(rolloverCtx)
		} else {
			handoffErr = h.currentSession.RetireReleaseAndDestroyViaCatalogRoute(
				rolloverCtx, nextRoute, nextSnapshot,
			)
		}
		if handoffErr != nil {
			return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
		}
	} else {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, gateway.ErrNativeSession
	}
	handoff, handoffErr = catalogSessionHandoffPhaseAdvance(
		handoff, catalogSessionHandoffOldSettled, h.currentJournalPath,
	)
	if handoffErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
	}
	if handoffErr = storeCatalogSessionHandoff(h.handoffPath, handoff); handoffErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
	}
	nextSession, openErr := h.newSession(nextRoute, nextPath, nextSnapshot)
	if openErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, openErr
	}
	if openErr = settleReplicatedCatalogSessionStartup(
		rolloverCtx, nextSession, h.attempts, h.lease,
	); openErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, openErr
	}
	handoff, handoffErr = catalogSessionHandoffPhaseAdvance(
		handoff, catalogSessionHandoffNewReady, nextPath,
	)
	if handoffErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
	}
	if handoffErr = storeCatalogSessionHandoff(h.handoffPath, handoff); handoffErr != nil {
		return gateway.ReplicatedCatalogSessionRolloverResult{}, handoffErr
	}
	h.currentSession = nextSession
	h.currentJournalPath = nextPath
	return gateway.ReplicatedCatalogSessionRolloverResult{
		Session: nextSession,
		Complete: func() error {
			complete, found, loadErr := loadCatalogSessionHandoff(h.handoffPath)
			if loadErr != nil || !found || complete.Transition != handoff.Transition {
				return errors.Join(loadErr, gateway.ErrReplicatedCatalog)
			}
			complete, loadErr = catalogSessionHandoffPhaseAdvance(
				complete, catalogSessionHandoffComplete, nextPath,
			)
			if loadErr != nil {
				return loadErr
			}
			return storeCatalogSessionHandoff(h.handoffPath, complete)
		},
	}, nil
}
