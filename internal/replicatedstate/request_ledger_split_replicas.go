package replicatedstate

import (
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

// BootstrapRequestLedgerSplitReplicas seals the source once and commits the
// two RF3 successor roots concurrently. Each member is independently durable.
// On failure the caller receives no proofs and may retry the same transfer,
// including after a partial release or a process restart. Starting and
// publishing the successor groups still requires the catalog authority.
func (source *Machine) BootstrapRequestLedgerSplitReplicas(ctx context.Context, replicas [2][3]*Machine, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) ([2][3]RequestLedgerBootstrapProof, error) {
	var zero [2][3]RequestLedgerBootstrapProof
	if source == nil || ctx == nil || j == nil {
		return zero, ErrWrongBinding
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	// Check identities before releasing even one root. A reopened copy
	// with a different Machine pointer still has the same store lineage.
	released := true
	var seen [6]durable.StoreLineage
	for side, group := range replicas {
		binding := j.Left
		if side == 1 {
			binding = j.Right
		}
		for i, m := range group {
			if m == nil || m == source {
				return zero, ErrWrongBinding
			}
			m.mu.RLock()
			if !m.initialized || m.state.Binding != binding || m.system.Table == nil {
				m.mu.RUnlock()
				return zero, ErrWrongBinding
			}
			released = released && m.routeGate.Status().Drain.State == routegate.DrainReleased
			store := m.system.Table.StoreLineage()
			m.mu.RUnlock()
			if store == (durable.StoreLineage{}) {
				return zero, ErrWrongBinding
			}
			index := side*len(group) + i
			for _, prior := range seen[:index] {
				if store == prior {
					return zero, ErrWrongBinding
				}
			}
			seen[index] = store
		}
	}
	pair, drain, err := source.FrozenRequestLedgerSplit(ctx, j, lhs, rhs, scratch)
	if err != nil {
		return zero, err
	}
	// A repeated catalog attempt usually has all six receipts already.
	// Recheck the exact images and gates without allocating worker state.
	if released {
		work := ledgerReleaseWorkspace{scratch: scratch}
		var proofs [2][3]RequestLedgerBootstrapProof
		for side, group := range replicas {
			for i, m := range group {
				proofs[side][i], err = m.importLedgerSplit(ctx, pair, drain, j, lhs, rhs, &work, false)
				if err != nil {
					return zero, err
				}
			}
		}
		return proofs, nil
	}
	return commitLedgerReplicaRoots(ctx, replicas, pair, drain, j, lhs, rhs, scratch)
}

func commitLedgerReplicaRoots(ctx context.Context, replicas [2][3]*Machine, pair RequestLedgerSplitPair, drain routegate.DrainRecord, j *RequestLedgerSplitJournal, lhs, rhs *durable.Table, scratch *RequestLedgerSplitScratch) ([2][3]RequestLedgerBootstrapProof, error) {
	var zero [2][3]RequestLedgerBootstrapProof
	work := ledgerReleaseWorkspace{mu: new(sync.Mutex), scratch: scratch}
	var proofs [2][3]RequestLedgerBootstrapProof
	var failures [2][3]error
	var workers sync.WaitGroup
	for side, group := range replicas {
		for i, m := range group {
			workers.Go(func() {
				proofs[side][i], failures[side][i] = m.importLedgerSplit(ctx, pair, drain, j, lhs, rhs, &work, false)
			})
		}
	}
	workers.Wait()
	// Report errors in stable membership order, never by I/O arrival.
	for _, group := range failures {
		for _, failure := range group {
			if failure != nil {
				return zero, failure
			}
		}
	}
	return proofs, nil
}
