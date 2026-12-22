package query

import "unsafe"

// joinedPairs lets a relation name the rows of a join instead of holding a copy
// of them: column c of row r is a value of one input, at the row that the pair
// r names. A column is copied out when it is first read, so a join costs its
// pairs and the columns that the statement reads.
type joinedPairs struct {
	kept  bool           // false for a relation that holds its rows
	from  []pairedColumn // by output column
	bytes int64          // the pairs and the columns copied so far
	limit int64          // JoinPairBytes; negative for none
}

type pairedColumn struct {
	values  []scalar
	rows    []int32 // the row of values for every pair, negative for NULL
	pending bool
}

// column returns output column c, copying it out of the join's input first if
// the relation holds only its rows.
func (s *relationSpool) column(c int, w *Workspace) ([]scalar, error) {
	if c >= len(s.pairs.from) || !s.pairs.from[c].pending {
		return s.columns[c], nil
	}
	from := &s.pairs.from[c]
	if err := s.admitPairs(int64(unsafe.Sizeof(scalar{})), w); err != nil {
		return nil, err
	}
	out := resize(s.columns[c], s.rows)
	for row, at := range from.rows {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return nil, err
		}
		if at < 0 {
			out[row] = scalar{kind: kindNull, raw: nullBytes}
		} else {
			out[row] = from.values[at]
		}
	}
	s.columns[c], from.pending = out, false
	return out, nil
}

// input returns the values that column c takes and which of them each row has;
// nil rows mean that row r has value r.
func (s *relationSpool) input(c int) (values []scalar, rows []int32) {
	if c >= len(s.pairs.from) || !s.pairs.from[c].pending {
		return s.columns[c], nil
	}
	return s.pairs.from[c].values, s.pairs.from[c].rows
}

// admitPairs charges perRow bytes for every row of a relation of pairs.
func (s *relationSpool) admitPairs(perRow int64, w *Workspace) error {
	if !s.pairs.kept {
		return nil
	}
	add := saturatedProduct(int64(s.rows), perRow)
	bytes := saturatedBytes(s.pairs.bytes, add)
	if s.pairs.limit >= 0 && bytes > s.pairs.limit {
		return &JoinPairBudgetError{Pairs: s.rows, Bytes: bytes, Limit: s.pairs.limit}
	}
	if err := w.joinPairBudget.admitBuild(add); err != nil {
		return err
	}
	s.pairs.bytes = bytes
	return nil
}

// beginPairs makes s the join of left and right by j's pairs. Only the merged
// USING columns, whose values are in neither input, are left for the caller to
// write; payload is the size of their text.
func (s *relationSpool) beginPairs(
	j *statementRelationJoin, stage *relationJoinStage, left, right *relationSpool, pairs int, payload, used, limit int64,
) error {
	if err := s.begin(pairs, 0, payload); err != nil {
		return err
	}
	if cap(s.columns) < stage.outputColumns {
		s.columns = make([][]scalar, stage.outputColumns)
	}
	s.columns = s.columns[:stage.outputColumns]
	s.pairs.from = resize(s.pairs.from, stage.outputColumns)
	clear(s.pairs.from)
	s.pairs.kept, s.pairs.bytes, s.pairs.limit = true, used, limit
	for c := range stage.leftColumns {
		at := c
		if len(stage.leftOutOffsets) != 0 {
			at = stage.leftOutOffsets[c]
		}
		s.pairs.from[at] = pairedColumn{values: left.columns[c], rows: j.pairLeft, pending: true}
	}
	for c := range right.columns {
		at := stage.rightOffset + c
		if len(stage.leftOutOffsets) != 0 {
			at = stage.rightOutOffsets[c]
		}
		s.pairs.from[at] = pairedColumn{values: right.columns[c], rows: j.pairRight, pending: true}
	}
	if len(stage.leftOutOffsets) == 0 {
		for i := range stage.using {
			at := stage.using[i].ordinal
			s.columns[at] = resize(s.columns[at], pairs)
			s.pairs.from[at] = pairedColumn{}
		}
	}
	return nil
}

// copiedColumns is the number of columns that a stage writes for every pair.
func (j *statementRelationJoin) copiedColumns(stage *relationJoinStage) int {
	if !j.keepPairs {
		return stage.outputColumns
	}
	if len(stage.leftOutOffsets) != 0 {
		return 0
	}
	return len(stage.using)
}
