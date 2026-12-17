package gateway

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// RequestLedgerSplitLease is the serving topology controller's lease.
// The workspace lock, permanent replicated freeze and catalog CAS still
// fence competing workers if the lease turns over during a proposal.
type RequestLedgerSplitLease interface {
	Lease() (uint64, bool)
	VerifyEpoch(uint64) error
	BindEpoch(context.Context, uint64) (context.Context, context.CancelFunc, error)
}

type splitLeaseGuard struct {
	holder RequestLedgerSplitLease
	epoch  uint64
}

func (g splitLeaseGuard) check(ctx context.Context) error {
	if ctx == nil {
		return ErrReplicatedCatalog
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.holder != nil {
		return g.holder.VerifyEpoch(g.epoch)
	}
	return nil
}

// RequestLedgerSplitScheduler gives the control loop a bounded, round-robin
// pass over explicitly enrolled successor pairs. It never schedules a split
// from arbitrary unused data groups. Each controller has one lifetime owner.
type RequestLedgerSplitScheduler struct {
	lease  RequestLedgerSplitLease
	busy   atomic.Bool
	slots  []ledgerSplitSlot
	cursor int
}

type ledgerSplitSlot struct {
	controller *RequestLedgerSplitController
	pending    bool
	epoch      uint64
}

func savedLedgerPlan(dir string) (string, error) {
	for _, name := range [...]string{"plan", "plan.pending"} {
		_, err := os.Lstat(filepath.Join(dir, name))
		if !errors.Is(err, os.ErrNotExist) {
			return name, err
		}
	}
	return "", nil
}

// NewRequestLedgerSplitScheduler enrolls one private successor pair per
// source. A controller can recover an empty Plan from its saved workspace.
func NewRequestLedgerSplitScheduler(a *ReplicatedCatalogAuthority, lease RequestLedgerSplitLease, controllers []*RequestLedgerSplitController) (*RequestLedgerSplitScheduler, error) {
	if a == nil || len(controllers) == 0 || !catalogDurabilitySupported() {
		return nil, ErrReplicatedCatalog
	}
	s := &RequestLedgerSplitScheduler{lease: lease, slots: make([]ledgerSplitSlot, len(controllers))}
	for i, c := range controllers {
		if c == nil || (c.Authority != nil && c.Authority != a) || c.Workspace == nil || c.Workspace.Directory == "" || c.Workspace.Key == ([32]byte{}) || c.Source == nil {
			return nil, ErrReplicatedCatalog
		}
		slot := &s.slots[i]
		slot.controller = c
		// Read only the authenticated descriptor during enrollment. Run
		// rechecks it under the exclusive lock before touching any tables.
		name, err := savedLedgerPlan(c.Workspace.Directory)
		if err != nil {
			return nil, err
		}
		if name != "" {
			if c.Plan.Parent == (replication.Digest{}) {
				if a.holder == nil {
					return nil, ErrReplicatedCatalog
				}
				root, err := os.OpenRoot(c.Workspace.Directory)
				if err != nil {
					return nil, err
				}
				plan, err := loadLedgerSplitPlan(root, name, a.holder.Current(), c.Workspace.Key)
				if err = errors.Join(err, root.Close()); err != nil {
					return nil, err
				}
				c.Plan = plan
			}
			slot.pending = true
		}
		if c.Plan.Parent == (replication.Digest{}) || c.Plan.Epoch == 0 {
			return nil, ErrReplicatedCatalog
		}
		for _, prev := range controllers[:i] {
			if prev.Source == c.Source || prev.Plan.Parent == c.Plan.Parent || filepath.Clean(prev.Workspace.Directory) == filepath.Clean(c.Workspace.Directory) {
				return nil, ErrReplicatedCatalogConflict
			}
			for _, side := range [...]*DurableRequestLedgerRange{&c.Plan.Left, &c.Plan.Right} {
				if side.Route.Group.GroupID == prev.Plan.Left.Route.Group.GroupID || side.Route.Group.GroupID == prev.Plan.Right.Route.Group.GroupID {
					return nil, ErrReplicatedCatalogConflict
				}
			}
		}
	}
	for _, c := range controllers {
		c.Authority = a
	}
	return s, nil
}

// Include promises for future rows and leave the cleanup reserve untouched.
// used >= ceil(4*ordinary/5), without overflowing even at MaxUint64.
func ledgerSplitDue(u replicatedstate.RequestLedgerUsage) bool {
	if !u.Enabled || u.CapacityBytes <= u.CleanupReserveBytes {
		return false
	}
	ordinary := u.CapacityBytes - u.CleanupReserveBytes
	threshold := ordinary - ordinary/5
	return u.Frozen || u.ResidentBytes >= threshold || u.ReservedBytes >= threshold-u.ResidentBytes
}

// Pass attempts at most one transfer. An attempt that lost a reply remains
// eligible independently of later usage. A failed transfer yields the next
// turn to an unrelated range, including when a source cannot be inspected.
func (s *RequestLedgerSplitScheduler) Pass(ctx context.Context) (bool, error) {
	return s.pass(ctx, (*replicatedstate.Machine).RequestLedgerUsage, (*RequestLedgerSplitController).Run)
}

func (s *RequestLedgerSplitScheduler) pass(ctx context.Context, usage func(*replicatedstate.Machine) (replicatedstate.RequestLedgerUsage, error), run func(*RequestLedgerSplitController, context.Context) error) (bool, error) {
	if s == nil || ctx == nil {
		return false, ErrReplicatedCatalog
	}
	if !s.busy.CompareAndSwap(false, true) {
		return false, nil
	}
	defer s.busy.Store(false)
	guard := splitLeaseGuard{holder: s.lease}
	if s.lease != nil {
		epoch, ok := s.lease.Lease()
		if !ok {
			return false, nil
		}
		guard.epoch = epoch
	}
	var first error
	for n := 0; n < len(s.slots); n++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		i := s.cursor
		s.cursor = (i + 1) % len(s.slots)
		slot := &s.slots[i]
		c := slot.controller
		if c == nil {
			continue
		}
		// A standby can have started before the old owner saved the plan.
		// Check once per lease change, including when usage has fallen.
		if !slot.pending && slot.epoch != guard.epoch {
			name, err := savedLedgerPlan(c.Workspace.Directory)
			if err != nil {
				if first == nil {
					first = err
				}
				continue
			}
			slot.epoch = guard.epoch
			slot.pending = name != ""
		}
		if !slot.pending {
			u, err := usage(c.Source)
			if err == nil && (!u.Enabled || replication.Digest(u.Range.Identity) != c.Plan.Parent) {
				err = ErrReplicatedCatalogConflict
			}
			if err != nil {
				if first == nil {
					first = err
				}
				continue
			}
			if !ledgerSplitDue(u) {
				continue
			}
		}
		if err := guard.check(ctx); err != nil {
			return false, err
		}
		if guard.holder != nil {
			bound, cancel, err := guard.holder.BindEpoch(ctx, guard.epoch)
			if err != nil {
				return false, err
			}
			defer cancel()
			ctx = bound
		}
		slot.pending = true
		c.guard = guard
		err := run(c, ctx)
		c.guard = splitLeaseGuard{}
		if err == nil {
			slot.controller = nil
		}
		if first != nil {
			return true, errors.Join(first, err)
		}
		return true, err
	}
	return false, first
}
