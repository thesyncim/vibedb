package query

import "errors"

// MultiOuterPage tracks pre-WHERE matches for one left-deep join stage.
// The caller fixes the prefix page and walks the right relation. Final
// releases unmatched prefix rows. Anti emits unmatched right rows when
// the prefix is complete, either directly or via filtered replay.
type MultiOuterPage struct {
	Final, Anti  bool
	RightMatches uint64
	SkipRight    uint64 // already matched right rows on the final anti pass
	matched      [16]uint64
	rows         *joinRowMatches // replaces the page bitmaps for larger batches
	swapped      bool            // the right input is the fixed prefix
}

func (p *MultiOuterPage) accept(l, r int) bool {
	if p.rows != nil {
		return p.rows.accept(l, r)
	}
	if p.swapped {
		l, r = r, l
	}
	if l < 0 {
		return p.Anti && p.SkipRight&(uint64(1)<<uint(r)) == 0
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

var errSplitJoinPage = errors.New("query: join stage needs smaller input pages")

// TryCompleteJoinPage evaluates complete input pages in one pass if each
// join stage fits the pair budget. A selective prefix can avoid splitting
// later inputs even when the Cartesian product of all inputs is large.
// A false result with no error means the caller must subdivide the pages.
func (s *Statement) TryCompleteJoinPage(e *Exec, src Source, args []any, pairs int) (Cursor, bool, error) {
	j := s.relationJoin()
	if j == nil || pairs < 1 {
		return Cursor{}, false, errors.New("query: invalid join page")
	}
	j.pagePairs = pairs
	defer func() { j.pagePairs = 0 }()
	cur, err := s.RunInto(e, src, args)
	if errors.Is(err, errSplitJoinPage) || errors.Is(err, ErrIntermediateBudget) || errors.Is(err, ErrJoinPairBudget) {
		return Cursor{}, false, nil
	}
	return cur, err == nil, err
}
