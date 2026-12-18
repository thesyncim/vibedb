package gateway

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/store/durable"
)

// RequestLedgerSplitController drives one split on an enrolled set of stores.
// Workspace provisions and reopens the private tables and restores Plan.
// Without Workspace, the caller provides these inputs. Each successor is indexed
// by side and catalog voter ordinal. Run has a single owner per transfer.
type RequestLedgerSplitController struct {
	// Voters manages private member roots and Raft startup. Use with
	// Workspace and leave Successors and StartSuccessors unset.
	Voters     *RequestLedgerSplitVoters
	Workspace  *RequestLedgerSplitWorkspace
	Authority  *ReplicatedCatalogAuthority
	Plan       RequestLedgerSplit
	Session    *NativeSession
	Source     *replicatedstate.Machine
	Journal    *replicatedstate.RequestLedgerSplitJournal
	Stages     [2]*durable.Table
	Successors [2][ServingReplicaCount]*replicatedstate.Machine
	// StartSuccessors must be idempotent and start exactly the supplied stores.
	// Publication independently verifies both live quorums against their roots.
	StartSuccessors func(context.Context, *RequestLedgerSplitRoots) error
	scratch         replicatedstate.RequestLedgerSplitScratch
	guard           splitLeaseGuard
}

// Run can be repeated after any lost reply. The frozen parent, authenticated
// checkpoint, successor roots and catalog are the durable phase markers.
// A cancellation after freeze leaves the parent fenced until Run resumes.
func (c *RequestLedgerSplitController) Run(ctx context.Context) error {
	if c == nil || ctx == nil || c.Authority == nil {
		return ErrReplicatedCatalog
	}
	if err := c.guard.check(ctx); err != nil {
		return err
	}
	a := c.Authority
	ctx, err := a.authorizedContext(ctx)
	if err != nil {
		return err
	}
	base, err := a.Read(ctx)
	if err != nil {
		return err
	}
	if c.Voters != nil && (c.Workspace == nil || c.StartSuccessors != nil || c.Successors != ([2][ServingReplicaCount]*replicatedstate.Machine{})) {
		return ErrReplicatedCatalog
	}
	if c.Workspace == nil {
		return c.run(ctx, base)
	}
	if c.Journal != nil || c.Stages != ([2]*durable.Table{}) {
		return ErrReplicatedCatalog
	}
	var w ledgerWorkspace
	plan, err := w.open(ctx, c.Workspace, base, c.Plan)
	if err == nil {
		// Voter provisioning mutates the worker's successor bindings.
		// Give each attempt its own scratch without copying snapshot locks.
		worker := RequestLedgerSplitController{
			Voters: c.Voters, Workspace: c.Workspace, Authority: c.Authority,
			Plan: plan, Session: c.Session, Source: c.Source,
			Journal: &w.journal, Stages: [2]*durable.Table{w.tables[1], w.tables[2]},
			Successors: c.Successors, StartSuccessors: c.StartSuccessors,
			guard: c.guard,
		}
		err = worker.run(ctx, base)
	}
	return errors.Join(err, w.close())
}

func (c *RequestLedgerSplitController) run(ctx context.Context, base *Snapshot) error {
	if err := c.guard.check(ctx); err != nil {
		return err
	}
	a := c.Authority
	if c.Plan.published(base) {
		return c.settlePublishedSplit(ctx)
	}
	t, err := c.Plan.prepare(base)
	if err != nil {
		return err
	}
	obs, err := a.executor.ReadRouteGate(ctx, t.parent.Route, 1)
	if err != nil {
		return err
	}
	frozen, err := t.frozenSource(obs.Status)
	if err != nil {
		return err
	}
	if c.Voters != nil {
		return c.Voters.run(ctx, c, t, obs, frozen)
	}
	return c.transfer(ctx, t, obs, frozen)
}

func (c *RequestLedgerSplitController) transfer(ctx context.Context, t ledgerTransfer, obs ReplicatedRouteGateReadResult, frozen bool) error {
	a := c.Authority
	var err error
	if err = c.validateTransferAt(&t, frozen); err != nil {
		return err
	}
	if frozen && c.Session != nil && c.Session.pending {
		// validateTransfer matched every byte of this freeze. Complete
		// its original session sequence before bootstrapping successors.
		if err = c.guard.check(ctx); err != nil {
			return err
		}
		if _, err = c.Session.RetryPending(ctx); err != nil {
			return err
		}
	}
	if !frozen {
		a.mu.Lock()
		pending := a.session == nil || a.session.pending
		a.mu.Unlock()
		if pending {
			return ErrReplicatedCatalogPending
		}
		// Check stage aliases and store lineages before writing a single row.
		shape := replicatedstate.RequestLedgerSplitPair{
			Left:  replicatedstate.RequestLedgerSplitImage{Parent: ledgerStateRange(t.parent), Child: ledgerStateRange(c.Plan.Left)},
			Right: replicatedstate.RequestLedgerSplitImage{Parent: ledgerStateRange(t.parent), Child: ledgerStateRange(c.Plan.Right)},
		}
		if err = c.preflight(&t, &shape); err != nil {
			return err
		}
		if err = c.checkpoint(ctx, &t, obs.Applied, true); err != nil {
			return err
		}
		// Copy into all six non-serving roots while the parent remains writable.
		// Share a scratch owner so successive copies reuse the verified cut.
		for _, group := range c.Successors {
			for _, m := range group {
				if err = m.PreStageRequestLedgerSplit(ctx, c.Source, c.Journal, c.Stages[0], c.Stages[1], &c.scratch); err != nil {
					return err
				}
			}
		}
		if err = c.guard.check(ctx); err != nil {
			return err
		}
		if c.Session.pending {
			if _, err = c.Session.RetryPending(ctx); err != nil {
				return err
			}
		} else if err = a.freezeRequestLedgerSplit(ctx, c.Session, c.Plan, c.guard); err != nil {
			return err
		}
		obs, err = a.executor.ReadRouteGate(ctx, t.parent.Route, obs.Applied)
		if err != nil {
			return err
		}
	}
	if frozen, err = t.frozenSource(obs.Status); err != nil || !frozen {
		return ErrReplicatedCatalogConflict
	}
	if _, _, err = c.Source.FrozenRequestLedgerSplit(ctx, c.Journal, c.Stages[0], c.Stages[1], &c.scratch); err != nil {
		if err = c.checkpoint(ctx, &t, obs.Applied, false); err != nil {
			return err
		}
	}
	receipts, err := c.Source.BootstrapRequestLedgerSplitReplicas(ctx, c.Successors, c.Journal, c.Stages[0], c.Stages[1], &c.scratch)
	if err != nil {
		return err
	}
	roots := RequestLedgerSplitRoots(receipts)
	if err = t.verifyRoots(c.Plan, &roots); err != nil {
		return err
	}
	if err = c.guard.check(ctx); err != nil {
		return err
	}
	if err = c.StartSuccessors(ctx, &roots); err != nil {
		return err
	}
	return c.publishSplitRoots(ctx, &roots)
}

func (c *RequestLedgerSplitController) publishSplitRoots(ctx context.Context, roots *RequestLedgerSplitRoots) error {
	a := c.Authority
	err := a.publishRequestLedgerSplit(ctx, c.Plan, roots, c.guard)
	if errors.Is(err, ErrReplicatedCatalogPending) {
		if check := c.guard.check(ctx); check != nil {
			return check
		}
		if retry := a.retryCatalogPending(ctx, &c.Plan); retry != nil {
			return errors.Join(err, retry)
		}
	}
	if err != nil {
		// Resolve a lost catalog reply by checking both exact routes, including
		// their group incarnations. Never infer success from generation alone.
		if next, readErr := a.Read(ctx); readErr == nil && c.Plan.published(next) {
			return c.settlePublishedSplit(ctx)
		}
	}
	return err
}

// ReadIndex after a lost reply proves ownership but does not resolve a
// pending sequence in the sender's durable catalog session. Finish it
// before removing this split from the scheduling queue.
func (c *RequestLedgerSplitController) settlePublishedSplit(ctx context.Context) error {
	a := c.Authority
	a.mu.Lock()
	settle := a.session != nil && a.session.pending && a.pendingSplitMatches(&c.Plan)
	a.mu.Unlock()
	if !settle {
		return nil
	}
	if err := c.guard.check(ctx); err != nil {
		return err
	}
	return a.retryCatalogPending(ctx, &c.Plan)
}

// Only the matching irrevocable freeze permits resumption past retirement.
// Never infer source ownership from an applied index or epoch alone.
func (t *ledgerTransfer) frozenSource(status routegate.Status) (bool, error) {
	if status.Epoch != t.freeze.Epoch {
		return false, ErrReplicatedCatalogConflict
	}
	switch status.Drain.State {
	case routegate.DrainNone, routegate.DrainReleased:
		return false, nil
	case routegate.DrainActive:
		if status.Drain == t.drain() && status.ActivePins == 0 && status.HeldTransactions == 0 {
			return true, nil
		}
	}
	return false, ErrReplicatedCatalogConflict
}

func (c *RequestLedgerSplitController) checkpoint(ctx context.Context, t *ledgerTransfer, floor uint64, preflight bool) error {
	pair, err := c.Source.CheckpointRequestLedgerSplit(ctx, ledgerStateRange(t.parent), ledgerStateRange(c.Plan.Left), ledgerStateRange(c.Plan.Right), floor, c.Journal, c.Stages[0], c.Stages[1], &c.scratch)
	if err != nil {
		return err
	}
	f := pair.Left.Fence
	if f.Binding != t.bindings[0] || f.ReplicaSetVersion != t.parent.Route.Command.ReplicaSetVersion || f.RelationManifestDigest != t.parent.Route.Command.RelationManifestDigest {
		return ErrReplicatedCatalogConflict
	}
	if preflight {
		return c.preflight(t, &pair)
	}
	return nil
}

func (c *RequestLedgerSplitController) validateTransfer(t *ledgerTransfer) error {
	return c.validateTransferAt(t, false)
}

func (c *RequestLedgerSplitController) validateTransferAt(t *ledgerTransfer, frozen bool) error {
	j, s := c.Journal, c.Session
	if c.Source == nil || c.StartSuccessors == nil || j == nil || j.Table == nil || j.Left != t.bindings[1] || j.Right != t.bindings[2] ||
		c.Stages[0] == nil || c.Stages[1] == nil || c.Stages[0] == c.Stages[1] || j.Table == c.Stages[0] || j.Table == c.Stages[1] ||
		(!frozen && s == nil) {
		return ErrReplicatedCatalog
	}
	if s != nil && (s.journal == nil || s.phase != nativeSessionActive || s.nextSequence == 0 || s.nextSequence == ^uint64(0) || s.proposalCapability != serviceauthz.CapabilityTopology || !sameReplicatedCatalogRoute(s.route, t.parent.Route)) {
		return ErrReplicatedCatalog
	}
	if s != nil && s.pending {
		// Compare the entire retained command including route, issuer and
		// sequence. RetryPending always submits the original journal bytes.
		var buf [routegate.CommandBytes]byte
		raw, err := routegate.AppendCommand(buf[:0], t.freeze)
		if err != nil {
			return err
		}
		expected := s.commandHeader(replication.CommandRouteGate, s.epoch, s.nextSequence, s.ackThrough)
		expected.RouteGate = raw
		expected.Fingerprint = nativeCommandFingerprint(expected)
		encoded, err := replication.AppendCommand(nil, expected)
		if err != nil || !bytes.Equal(encoded, s.command) {
			return ErrNativeSession
		}
	}
	for side, group := range c.Successors {
		for i, m := range group {
			if m == nil || m == c.Source {
				return ErrReplicatedCatalog
			}
			for k := 0; k < side*ServingReplicaCount+i; k++ {
				if m == c.Successors[k/ServingReplicaCount][k%ServingReplicaCount] {
					return ErrReplicatedCatalog
				}
			}
		}
	}
	return nil
}

func (c *RequestLedgerSplitController) preflight(t *ledgerTransfer, pair *replicatedstate.RequestLedgerSplitPair) error {
	var stores [2 * ServingReplicaCount]durable.StoreLineage
	n := 0
	for side, image := range [...]*replicatedstate.RequestLedgerSplitImage{&pair.Left, &pair.Right} {
		for _, m := range c.Successors[side] {
			store, err := m.ValidateLedgerSplitTarget(t.bindings[1+side], *image, c.Journal, c.Stages[0], c.Stages[1])
			if err != nil {
				return err
			}
			for _, seen := range stores[:n] {
				if seen == store {
					return ErrReplicatedCatalogConflict
				}
			}
			stores[n] = store
			n++
		}
	}
	return nil
}

func (p RequestLedgerSplit) published(s *Snapshot) bool {
	if s == nil || s.durableRequestLedgerTopology == nil || p.Epoch == 0 || p.Parent == (replication.Digest{}) {
		return false
	}
	ranges := s.durableRequestLedgerTopology.Ranges
	found := false
	for i, r := range ranges {
		if r.Identity == p.Parent {
			return false
		}
		if r.Identity == p.Left.Identity && i+1 < len(ranges) {
			next := ranges[i+1]
			found = ledgerStateRange(r) == ledgerStateRange(p.Left) && ledgerStateRange(next) == ledgerStateRange(p.Right) &&
				sameReplicatedCatalogRoute(r.Route, p.Left.Route) && sameReplicatedCatalogRoute(next.Route, p.Right.Route)
		}
	}
	return found
}

// The caller holds a.mu. A later, unrelated catalog edit can also contain
// both child routes, so those routes alone cannot identify the pending CAS.
func (a *ReplicatedCatalogAuthority) pendingSplitMatches(p *RequestLedgerSplit) bool {
	return a.pendingOwned && a.pendingSplitParent == p.Parent && a.pendingSplitEpoch == p.Epoch && p.published(a.pendingCatalog)
}
