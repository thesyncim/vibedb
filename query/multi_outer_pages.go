package query

import "errors"

// MultiOuterPage tracks pre-WHERE matches for one left-deep join stage.
// The caller fixes the prefix page and walks the right relation. Final
// releases unmatched prefix rows. Anti emits unmatched right rows from
// a filtered replay with an empty prefix after all prefix pages finish.
type MultiOuterPage struct {
	Final, Anti  bool
	RightMatches uint64
	matched      [16]uint64
}

func (p *MultiOuterPage) accept(l, r int) bool {
	if l < 0 {
		return p.Anti
	}
	bit := uint64(1) << uint(l&63)
	if r < 0 {
		return p.Final && p.matched[l>>6]&bit == 0
	}
	p.matched[l>>6] |= bit
	p.RightMatches |= uint64(1) << uint(r)
	return true
}

// RunMultiOuterInto uses one page state per FROM item (slot zero unused).
// Reset a stage only when advancing its left prefix, never between probes.
func (s *Statement) RunMultiOuterInto(e *Exec, src Source, args []any, pages []MultiOuterPage) (Cursor, error) {
	j := s.relationJoin()
	if j == nil || len(pages) != len(j.operands) {
		return Cursor{}, errors.New("query: expected matching multiway join page plan")
	}
	j.multiPages = pages
	defer func() { j.multiPages = nil }()
	return s.RunInto(e, src, args)
}
