package query

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

// nodeAccount mirrors one per-statement budget's logical high-water into the
// statement's node reservation ([ExecOptions.Memory]). The budget keeps its
// own limit and error; the account adds the node query share on top. The hot
// path is one nil check and one comparison against the charged mark, which
// moves only in whole [nodemem.Quantum]s.
//
// The mark survives the budget's own begin/reset so a child execution run
// many times inside one statement charges its peak once, not once per run. It
// resets when the reservation starts a new statement.
type nodeAccount struct {
	res   *nodemem.Reservation
	epoch uint64
	mark  atomic.Int64
}

// bind attaches the account to r for the current statement. It runs on the
// execution's calling goroutine before any worker exists.
func (a *nodeAccount) bind(r *nodemem.Reservation) {
	if !r.Active() {
		a.res = nil
		return
	}
	if a.res != r || a.epoch != r.Epoch() {
		a.res = r
		a.epoch = r.Epoch()
		a.mark.Store(0)
	}
}

// charge ensures the reservation covers used bytes of this budget.
func (a *nodeAccount) charge(used int64) error {
	if a.res == nil || used <= a.mark.Load() {
		return nil
	}
	return a.res.Raise(&a.mark, used)
}

// ownedNodeAccount is nodeAccount for a budget only its execution's calling
// goroutine admits (Result). It keeps the owning struct copyable.
type ownedNodeAccount struct {
	res   *nodemem.Reservation
	epoch uint64
	mark  int64
}

func (a *ownedNodeAccount) bind(r *nodemem.Reservation) {
	if !r.Active() {
		a.res = nil
		return
	}
	if a.res != r || a.epoch != r.Epoch() {
		a.res = r
		a.epoch = r.Epoch()
		a.mark = 0
	}
}

func (a *ownedNodeAccount) charge(used int64) error {
	if a.res == nil || used <= a.mark {
		return nil
	}
	return a.res.RaiseOwned(&a.mark, used)
}

// bindNodeMemory attaches every budget an execution into e owns to the
// statement reservation in e.Options.Memory.
func (e *Exec) bindNodeMemory() {
	r := e.Options.Memory
	e.Result.node.bind(r)
	e.Workspace.heapWorkBudget.node.bind(r)
	e.Workspace.aggregateBudget.node.bind(r)
	e.Workspace.joinPairBudget.node.bind(r)
}
