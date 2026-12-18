package query

import (
	"errors"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// OuterPage records which rows of one preserved input page matched an
// ON condition across all opposite pages. It never retains document data.
type OuterPage struct {
	Right           bool // hold the right input fixed instead of the left
	Anti            bool // second pass of a full join emits only unmatched rows
	EmitProbeMisses bool // FULL join with the entire fixed input present
	matched         uint64
	probed          uint64
	final           bool
}

// RunInto emits matches while probing. Set final on the last opposite
// page (possibly empty) to emit null-extended rows in that same pass.
// Matching occurs before WHERE, even when WHERE discards a joined pair.
// Use the generalized FULL plan for both directions and at most 64 rows
// on the fixed side. Reset the receiver for each new fixed page.
func (o *OuterPage) RunInto(s *Statement, e *Exec, src Source, args []any, final bool) (Cursor, error) {
	j := s.relationJoin()
	if j == nil || len(j.stages) != 1 || j.stages[0].ref.Join != sqlast.JoinFull {
		return Cursor{}, errors.New("query: expected two-way FULL page plan")
	}
	o.probed = 0
	o.final = final
	j.outerPage = o
	defer func() { j.outerPage = nil }()
	return s.RunInto(e, src, args)
}

func (o *OuterPage) accept(l, r int) bool {
	if o.Right {
		l, r = r, l
	}
	if l < 0 {
		return o.EmitProbeMisses
	}
	bit := uint64(1) << uint(l)
	if r < 0 {
		return o.final && o.matched&bit == 0
	}
	o.probed |= uint64(1) << uint(r)
	o.matched |= bit
	return !o.Anti
}

// ProbeMatches reports which of the first 64 rows of the latest opposite
// page matched ON before WHERE. The mask expires on the next RunInto.
func (o *OuterPage) ProbeMatches() uint64 { return o.probed }
