package gateway

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/memlife"
	queryengine "github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type mergeScratch struct {
	merger queryengine.ExchangeMerger
	cols   [][][]queryengine.Cell
}

func resetMergeColumns(cols [][][]queryengine.Cell) [][][]queryengine.Cell {
	cols = memlife.ReuseCap(cols, maxPooledMergeShards)
	all := cols[:cap(cols)]
	for i := range all {
		all[i] = memlife.ResetSlice(all[i][:cap(all[i])], maxPooledMergeColumns)
	}
	return cols
}

var mergeScratchPool = memlife.NewPool(nil, func(sc *mergeScratch) bool {
	// ExchangeMerger.Reset keeps its private key slices, which borrow rows.
	sc.merger = queryengine.ExchangeMerger{}
	sc.cols = resetMergeColumns(sc.cols)
	return true
})

type sortScratch struct {
	sort queryengine.ExchangeSortScratch
	cols [][]queryengine.Cell
}

var sortScratchPool = memlife.NewPool(nil, func(sc *sortScratch) bool {
	sc.sort = queryengine.ExchangeSortScratch{}
	sc.cols = memlife.ResetSlice(sc.cols, maxPooledMergeColumns)
	return true
})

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
type OrderKey = queryengine.ExchangeOrderKey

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

func compareOrderedCells(a, b *queryengine.Cell, order OrderKey) int {
	return queryengine.CompareOrderedCells(a, b, order)
}

func rowWindow(rows, offset, limit int, hasLimit bool) (from, to int) {
	return queryengine.ExchangeWindow(rows, offset, limit, hasLimit)
}

func rowCols(rows *colwire.Rows, width int, dst [][]queryengine.Cell) [][]queryengine.Cell {
	if cap(dst) < width {
		dst = make([][]queryengine.Cell, width)
	} else {
		dst = dst[:width]
	}
	for c := range width {
		dst[c] = rows.Column(c)
	}
	return dst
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
	sc := sortScratchPool.Get()
	sc.cols = rowCols(&rows, rows.Columns(), sc.cols)
	pos := queryengine.ExchangeTopKPositions(sc.cols, rows.Len(), to, order, &sc.sort)
	selected := rows.Select(pos[from:])
	sortScratchPool.Put(sc)
	return selected, nil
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
	row := make([]queryengine.Cell, len(kinds))
	var cellsStack [16]queryengine.Cell
	var cells []queryengine.Cell
	if len(results) <= len(cellsStack) {
		cells = cellsStack[:len(results)]
	} else {
		cells = make([]queryengine.Cell, len(results))
	}
	for column, kind := range kinds {
		for shard := range results {
			cells[shard] = results[shard].Rows.Cell(0, column)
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
	return columns, colwire.RowsOf(row), nil
}

type groupedAggregateMerger struct {
	shared *distributedagg.Merger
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
	return &groupedAggregateMerger{shared: shared}, nil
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
	row, err := m.shared.Add(rows)
	if err != nil {
		return row, errors.Join(ErrMergeAggregate, err)
	}
	return 0, nil
}

func (m *groupedAggregateMerger) finish() (colwire.Rows, error) {
	if m == nil || m.shared == nil {
		return colwire.Rows{}, ErrMergeAggregate
	}
	rows, err := m.shared.Finish()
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
	nonEmpty := 0
	onlyRun := -1
	for i, resp := range results {
		if resp.Rows.Len() > 0 {
			nonEmpty++
			onlyRun = i
			if nonEmpty > 1 {
				break
			}
		}
	}
	if nonEmpty == 0 {
		return colwire.Rows{}
	}
	if nonEmpty == 1 {
		return results[onlyRun].Rows.Slice(from, to)
	}
	sc := mergeScratchPool.Get()
	defer mergeScratchPool.Put(sc)
	sc.merger.Reset(order, len(results))
	if cap(sc.cols) < len(results) {
		sc.cols = make([][][]queryengine.Cell, len(results))
	} else {
		sc.cols = sc.cols[:len(results)]
	}
	var columns int
	for i, resp := range results {
		n := resp.Rows.Len()
		if n == 0 {
			continue
		}
		if columns == 0 {
			columns = resp.Rows.Columns()
		}
		sc.cols[i] = rowCols(&resp.Rows, columns, sc.cols[i])
		sc.merger.AddRun(i, sc.cols[i], n)
	}
	picks := sc.merger.MergePicks(from, to)
	var out colwire.Rows
	for c := range columns {
		out.SetColumn(c, sc.merger.MaterializeColumn(nil, c, picks))
	}
	return out
}
