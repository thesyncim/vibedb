package query

import (
	"github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/store"
)

// storeCandidateMasks and storeCandidateMasksMode are the heap-Snapshot
// entry points into the shared generic planner (candidates_mask.go).
// Keep the snapshot parameter concrete (store.Snapshot, not store.IndexSource)
// here rather than accepting an interface: boxing a Snapshot at this call
// boundary would make execute.go's heap-snapshot callers pay an interface
// conversion on every call, on top of what the generic dispatch inside
// candidates_mask.go already costs. The instantiation `candidatePlanner[store.Snapshot]`
// is resolved once at compile time regardless of how this wrapper is spelled.
func (p *plan) storeCandidateMasks(snapshot store.Snapshot, w *Workspace) ([]store.Mask, error) {
	masks, _, err := p.storeCandidateMasksMode(snapshot, w, false)
	return masks, err
}

func (p *plan) storeCandidateMasksMode(snapshot store.Snapshot, w *Workspace, requireExact bool) ([]store.Mask, bool, error) {
	return p.storeCandidateMasksModeWithStats(snapshot, w, requireExact, planner.TableStatistic{})
}

func (p *plan) storeCandidateMasksModeWithStats(snapshot store.Snapshot, w *Workspace, requireExact bool, stats planner.TableStatistic) ([]store.Mask, bool, error) {
	// A heap Snapshot can materialize its live-row universe, so it is its own
	// live-mask source. The capability is stated here, where the type is concrete
	// and the compiler checks it, rather than discovered by assertion inside the
	// generic planner; see sourceCaps. The Snapshot travels by value: it is
	// two words, and copying it into the concrete caps field allocates
	// nothing, unlike boxing it into an interface.
	cp := candidatePlanner[store.Snapshot]{
		snapshot: snapshot, plan: p, work: w,
		caps: sourceCaps{live: snapshot, hasLive: true, stats: stats},
	}
	return cp.masks(requireExact)
}
