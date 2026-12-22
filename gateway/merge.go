package gateway

import (
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	queryengine "github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// The shard-result merge: a single-shard route streams through unchanged; a
// multi-shard route without an ORDER BY concatenates the shard row sets under
// the aggregate cap; a multi-shard route with an ORDER BY runs a k-way merge
// over the shards' already-ordered rows. Skip OFFSET while advancing the
// cursors and retain only the global result window.
//
// Shard rows arrive as typed columns. The cross-shard comparator orders their
// cells as the local executor does: null < bool < number < string < container,
// numbers by exact decimal value, strings by content, containers by spelling.

// OrderKey names one sort-key column of the shard result and its direction. The
// merge decodes only these columns. Null placement matches the local executor,
// including an explicitly authored NULLS FIRST/LAST override.
type OrderKey struct {
	// Column is the zero-based index of the sort column in the result rows.
	Column int
	// Desc reverses the comparison for this column.
	Desc bool
	// Nulls overrides the default placement and must match each shard's order.
	Nulls sqlast.WindowNullOrder
}

// ErrUnmergeableResult reports a multi-shard response that is not a row set (for
// example a completion frame), which the read merge cannot combine. Cross-shard
// writes are out of scope, so this fails closed.
var ErrUnmergeableResult = errors.New("gateway: multi-shard result is not a row set and cannot be merged")

// ErrMergeColumn reports a sort key that names a column outside a shard's row
// width, so a malformed merge specification fails closed rather than panicking.
var ErrMergeColumn = errors.New("gateway: order key column is out of range for the shard result")

// ErrMergeSchema reports a shard response whose columns or row widths do not
// match the other responses. Merging such data would silently shift values
// into the wrong output columns.
var ErrMergeSchema = errors.New("gateway: shard result schemas do not match")

// ErrMergeAggregate reports a malformed or non-algebraic shard aggregate
// state. The gateway fails closed rather than treating partial states as rows.
var ErrMergeAggregate = errors.New("gateway: shard aggregate states cannot be merged")

// compareOrderedCells returns the sign of a - b under one sort key.
func compareOrderedCells(a, b *queryengine.Cell, order OrderKey) int {
	if order.Nulls != sqlast.WindowNullsDefault && (a.IsNull() || b.IsNull()) {
		if a.IsNull() == b.IsNull() {
			return 0
		}
		if a.IsNull() == (order.Nulls == sqlast.WindowNullsFirst) {
			return -1
		}
		return 1
	}
	cmp := queryengine.CompareCells(a, b)
	if order.Desc {
		return -cmp
	}
	return cmp
}

// A shardRun is the position of the merge in one shard's rows. idx breaks ties
// by shard.
type shardRun struct {
	rows colwire.Rows
	pos  int
	idx  int
}

func mergeRunLess(a, b *shardRun, order []OrderKey) bool {
	c := compareHeads(a, b, order)
	if c != 0 {
		return c < 0
	}
	return a.idx < b.idx
}

func mergeHeapSiftDown(runs []*shardRun, order []OrderKey, i int) {
	n := len(runs)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		best := left
		if right := left + 1; right < n && mergeRunLess(runs[right], runs[left], order) {
			best = right
		}
		if !mergeRunLess(runs[best], runs[i], order) {
			break
		}
		runs[i], runs[best] = runs[best], runs[i]
		i = best
	}
}

// compareHeads compares the current head rows of two runs across the sort keys,
// negating each descending key, and returns the first non-zero sign.
func compareHeads(a, b *shardRun, order []OrderKey) int {
	for _, key := range order {
		c := compareOrderedCells(&a.rows.Column(key.Column)[a.pos], &b.rows.Column(key.Column)[b.pos], key)
		if c != 0 {
			return c
		}
	}
	return 0
}

// rowSorter orders the positions of one result. Equal rows keep their order.
type rowSorter struct {
	keys  [][]queryengine.Cell // the column of each sort key
	order []OrderKey
}

func newRowSorter(rows *colwire.Rows, order []OrderKey) rowSorter {
	sorter := rowSorter{keys: make([][]queryengine.Cell, len(order)), order: order}
	for i, key := range order {
		sorter.keys[i] = rows.Column(key.Column)
	}
	return sorter
}

func (s *rowSorter) compare(a, b int) int {
	for i, cells := range s.keys {
		if c := compareOrderedCells(&cells[a], &cells[b], s.order[i]); c != 0 {
			return c
		}
	}
	return a - b
}

// siftDown restores a max-heap, whose root is the worst position it retains.
func (s *rowSorter) siftDown(heap []int, i int) {
	moving := heap[i]
	for {
		worst := 2*i + 1
		if worst >= len(heap) {
			break
		}
		if right := worst + 1; right < len(heap) && s.compare(heap[right], heap[worst]) > 0 {
			worst = right
		}
		if s.compare(heap[worst], moving) <= 0 {
			break
		}
		heap[i] = heap[worst]
		i = worst
	}
	heap[i] = moving
}

// positions returns the first count of rows positions in order. It keeps no
// more than count while it reads the rows.
func (s *rowSorter) positions(rows, count int) []int {
	out := make([]int, count)
	for i := range out {
		out[i] = i
	}
	if count < rows {
		for i := count/2 - 1; i >= 0; i-- {
			s.siftDown(out, i)
		}
		for row := count; row < rows; row++ {
			if s.compare(row, out[0]) < 0 {
				out[0] = row
				s.siftDown(out, 0)
			}
		}
	}
	slices.SortFunc(out, s.compare)
	return out
}

// finalizeGroupedRows applies the coordinator-only stage after exact grouped
// aggregation: ORDER BY, then LIMIT. A strict LIMIT retains only the positions
// it returns.
func finalizeGroupedRows(rows colwire.Rows, order []OrderKey, limit int, maxBytes uint64) (colwire.Rows, error) {
	return finalizeGroupedRowsWindow(rows, order, 0, limit, limit > 0, maxBytes)
}

func finalizeGroupedRowsWindow(
	rows colwire.Rows,
	order []OrderKey,
	offset int,
	limit int,
	hasLimit bool,
	maxBytes uint64,
) (colwire.Rows, error) {
	if limit < 0 || offset < 0 {
		return colwire.Rows{}, fmt.Errorf("%w: grouped LIMIT is negative", ErrMergeAggregate)
	}
	for _, key := range order {
		if key.Column < 0 || (rows.Len() != 0 && key.Column >= rows.Columns()) {
			return colwire.Rows{}, ErrMergeColumn
		}
	}
	if len(order) == 0 || rows.Len() < 2 {
		from, to := rowWindow(rows.Len(), offset, limit, hasLimit)
		return rows.Slice(from, to), nil
	}
	from, to := rowWindow(rows.Len(), offset, limit, hasLimit)
	if from == to {
		return rows.Slice(0, 0), nil
	}
	if state := uint64(to) * 8; maxBytes != 0 && state > maxBytes {
		return colwire.Rows{}, fmt.Errorf("%w: grouped sort state %d bytes exceeds %d-byte cap",
			ErrMergeAggregate, state, maxBytes)
	}
	sorter := newRowSorter(&rows, order)
	return rows.Select(sorter.positions(rows.Len(), to)[from:]), nil
}

// rowWindow returns the bounds of OFFSET and LIMIT within rows rows.
func rowWindow(rows, offset, limit int, hasLimit bool) (from, to int) {
	from = min(offset, rows)
	if hasLimit && limit < rows-from {
		return from, from + limit
	}
	return from, rows
}

// mergeRows combines the shard responses into one ordered result. With no order
// keys it concatenates in target order; with order keys it k-way merges the
// already-ordered shards. A positive limit trims the merged rows. Columns come
// from the first shard's row frame, and every response must be a row set.
func mergeRows(results []*shardservice.ShardResponse, order []OrderKey, limit int) ([]shardservice.Column, colwire.Rows, error) {
	return mergeRowsWindow(results, order, 0, limit, limit > 0)
}

func mergeRowsWindow(results []*shardservice.ShardResponse, order []OrderKey, offset, limit int, hasLimit bool) ([]shardservice.Column, colwire.Rows, error) {
	if len(results) == 0 {
		return nil, colwire.Rows{}, nil
	}
	columns, err := validateRowResults(results)
	if err != nil {
		return nil, colwire.Rows{}, err
	}
	if offset < 0 || limit < 0 {
		return nil, colwire.Rows{}, ErrMergeAggregate
	}
	for _, key := range order {
		if key.Column < 0 || key.Column >= len(columns) {
			return nil, colwire.Rows{}, ErrMergeColumn
		}
	}
	total := 0
	for _, resp := range results {
		if resp.Rows.Len() > int(^uint(0)>>1)-total {
			return nil, colwire.Rows{}, ErrMergeSchema
		}
		total += resp.Rows.Len()
	}
	from, to := rowWindow(total, offset, limit, hasLimit)
	if from == to {
		return columns, colwire.Rows{}, nil
	}
	if len(order) == 0 {
		return columns, concatRows(results, from, to), nil
	}
	return columns, kwayMerge(results, order, from, to), nil
}

func validateRowResults(results []*shardservice.ShardResponse) ([]shardservice.Column, error) {
	if len(results) == 0 || results[0] == nil {
		return nil, ErrUnmergeableResult
	}
	columns := results[0].Columns
	for _, resp := range results {
		if resp == nil || resp.Kind != shardservice.ResponseRows {
			return nil, ErrUnmergeableResult
		}
		if len(resp.Columns) != len(columns) {
			return nil, ErrMergeSchema
		}
		for i := range columns {
			if resp.Columns[i] != columns[i] {
				return nil, ErrMergeSchema
			}
		}
		if resp.Rows.Len() != 0 && resp.Rows.Columns() != len(columns) {
			return nil, ErrMergeSchema
		}
	}
	return columns, nil
}

// rowSpeller spells one row at a time as JSON for distributedagg. The row it
// returns is valid until the next call.
type rowSpeller struct {
	cells []shardservice.Cell
	text  []byte
}

func (s *rowSpeller) row(rows *colwire.Rows, row int) []shardservice.Cell {
	s.cells, s.text = s.cells[:0], s.text[:0]
	for c := range rows.Columns() {
		var cell shardservice.Cell
		cell, s.text = shardservice.JSONCell(s.text, &rows.Column(c)[row])
		s.cells = append(s.cells, cell)
	}
	return s.cells
}

// appendSpelledRow adds a row of JSON texts to rows, borrowing them.
func appendSpelledRow(rows *colwire.Rows, cells []shardservice.Cell) error {
	var stack [16]queryengine.Cell
	row := stack[:0]
	for i := range cells {
		cell := queryengine.NullCell()
		if !cells[i].Null {
			var err error
			if cell, err = queryengine.ParseJSONCell(cells[i].Bytes); err != nil {
				return err
			}
		}
		row = append(row, cell)
	}
	rows.AppendRow(row...)
	return nil
}

// spelledRows returns a result of rows of columns JSON texts, borrowing them.
func spelledRows(cells [][]shardservice.Cell, columns int) (colwire.Rows, error) {
	rows := colwire.NewRows(columns, len(cells))
	for _, row := range cells {
		if len(row) != columns {
			return colwire.Rows{}, ErrMergeSchema
		}
		if err := appendSpelledRow(&rows, row); err != nil {
			return colwire.Rows{}, err
		}
	}
	return rows, nil
}

// mergeAggregateRows combines one shard-local row per target. COUNT and SUM
// use exact arithmetic; MIN/MAX preserve an exact contributing shard spelling.
func mergeAggregateRows(
	results []*shardservice.ShardResponse,
	kinds []sqlast.AggKind,
	orders []aggregateArg,
	maxBytes uint64,
) ([]shardservice.Column, colwire.Rows, error) {
	columns, err := validateRowResults(results)
	if err != nil {
		return nil, colwire.Rows{}, err
	}
	if len(columns) != len(kinds) {
		return nil, colwire.Rows{}, ErrMergeSchema
	}
	for _, response := range results {
		if response.Rows.Len() != 1 {
			return nil, colwire.Rows{}, fmt.Errorf("%w: shard returned %d aggregate rows, want one", ErrMergeAggregate, response.Rows.Len())
		}
	}
	row := make([]shardservice.Cell, len(kinds))
	cells := make([]shardservice.Cell, len(results))
	var text []byte
	for column, kind := range kinds {
		for shard := range results {
			cells[shard], text = shardservice.JSONCell(text, &results[shard].Rows.Column(column)[0])
		}
		program, programErr := distributedAggregateKind(kind, extremeOrderAt(orders, column))
		if programErr != nil || program == distributedagg.None {
			err = fmt.Errorf("%w: aggregate %s has no combiner", ErrMergeAggregate, kind)
		} else {
			row[column], err = distributedagg.MergeCells(program, cells, maxBytes)
		}
		if err != nil {
			return nil, colwire.Rows{}, errors.Join(ErrMergeAggregate, err)
		}
	}
	rows, err := spelledRows([][]shardservice.Cell{row}, len(kinds))
	if err != nil {
		return nil, colwire.Rows{}, errors.Join(ErrMergeAggregate, err)
	}
	return columns, rows, nil
}

type groupedAggregateMerger struct {
	shared  *distributedagg.Merger
	speller rowSpeller
	columns int
}

func newGroupedAggregateMerger(
	kinds []sqlast.AggKind,
	orders []aggregateArg,
	groupKeys []int,
	maxBytes uint64,
) (*groupedAggregateMerger, error) {
	program, keys, err := distributedAggregateProgram(kinds, orders, groupKeys)
	if err != nil {
		return nil, err
	}
	shared, err := distributedagg.NewMerger(program, keys, maxBytes)
	if err != nil {
		return nil, errors.Join(ErrMergeAggregate, err)
	}
	return &groupedAggregateMerger{shared: shared, columns: len(kinds)}, nil
}

// mergeGroupedAggregateRows combines shard-local GROUP BY rows by the query
// engine's exact composite group identity, then finalizes COUNT/SUM/MIN/MAX.
func mergeGroupedAggregateRows(
	results []*shardservice.ShardResponse,
	kinds []sqlast.AggKind,
	orders []aggregateArg,
	groupKeys []int,
	maxBytes uint64,
) ([]shardservice.Column, colwire.Rows, error) {
	columns, err := validateRowResults(results)
	if err != nil {
		return nil, colwire.Rows{}, err
	}
	if len(columns) != len(kinds) {
		return nil, colwire.Rows{}, ErrMergeSchema
	}
	merger, err := newGroupedAggregateMerger(kinds, orders, groupKeys, maxBytes)
	if err != nil {
		return nil, colwire.Rows{}, err
	}
	hint := 0
	for shard := range results {
		hint = max(hint, results[shard].Rows.Len())
	}
	merger.reserve(hint)
	for shard := range results {
		if row, err := merger.add(&results[shard].Rows); err != nil {
			return nil, colwire.Rows{}, fmt.Errorf("%w: shard %d row %d: %v", ErrMergeAggregate, shard, row, err)
		}
	}
	rows, err := merger.finish()
	if err != nil {
		return nil, colwire.Rows{}, err
	}
	return columns, rows, nil
}

func (m *groupedAggregateMerger) reserve(groupsHint int) {
	if m == nil || m.shared == nil {
		return
	}
	m.shared.Reserve(groupsHint)
}

// add folds in every row, and names the row that failed.
func (m *groupedAggregateMerger) add(rows *colwire.Rows) (int, error) {
	if m == nil || m.shared == nil {
		return 0, ErrMergeAggregate
	}
	for row := range rows.Len() {
		if err := m.shared.Add(m.speller.row(rows, row)); err != nil {
			return row, errors.Join(ErrMergeAggregate, err)
		}
	}
	return 0, nil
}

func (m *groupedAggregateMerger) finish() (colwire.Rows, error) {
	if m == nil || m.shared == nil {
		return colwire.Rows{}, ErrMergeAggregate
	}
	cells, err := m.shared.Finish()
	if err != nil {
		return colwire.Rows{}, errors.Join(ErrMergeAggregate, err)
	}
	rows, err := spelledRows(cells, m.columns)
	if err != nil {
		return colwire.Rows{}, errors.Join(ErrMergeAggregate, err)
	}
	return rows, nil
}

// concatRows returns rows [from, to) of the results in target order. Rows of
// one shard are shared, not copied.
func concatRows(results []*shardservice.ShardResponse, from, to int) colwire.Rows {
	var out colwire.Rows
	want := to - from
	for _, resp := range results {
		n := resp.Rows.Len()
		if from >= n {
			from -= n
			continue
		}
		take := min(n-from, want)
		if out.Len() == 0 && take == want {
			return resp.Rows.Slice(from, from+take)
		}
		if out.Columns() == 0 {
			out = colwire.NewRows(resp.Rows.Columns(), want)
		}
		out.AppendRange(&resp.Rows, from, from+take)
		from, want = 0, want-take
		if want == 0 {
			break
		}
	}
	return out
}

// kwayMerge returns rows [from, to) of the merge of already-ordered shards.
func kwayMerge(results []*shardservice.ShardResponse, order []OrderKey, from, to int) colwire.Rows {
	state := make([]shardRun, len(results))
	runs := make([]*shardRun, 0, len(results))
	for i, resp := range results {
		if resp.Rows.Len() != 0 {
			state[i] = shardRun{rows: resp.Rows, idx: i}
			runs = append(runs, &state[i])
		}
	}
	columns := runs[0].rows.Columns()
	for i := len(runs)/2 - 1; i >= 0; i-- {
		mergeHeapSiftDown(runs, order, i)
	}
	type pick struct{ run, row int }
	picks := make([]pick, 0, to-from)
	for at := 0; at < to; at++ {
		top := runs[0]
		if at >= from {
			picks = append(picks, pick{top.idx, top.pos})
		}
		if top.pos++; top.pos == top.rows.Len() {
			last := len(runs) - 1
			runs[0] = runs[last]
			runs = runs[:last]
		}
		if len(runs) > 1 {
			mergeHeapSiftDown(runs, order, 0)
		}
	}
	var out colwire.Rows
	sources := make([][]queryengine.Cell, len(results))
	for c := range columns {
		for i := range state {
			sources[i] = state[i].rows.Column(c)
		}
		cells := make([]queryengine.Cell, len(picks))
		for i, p := range picks {
			cells[i] = sources[p.run][p.row]
		}
		out.SetColumn(c, cells)
	}
	return out
}
