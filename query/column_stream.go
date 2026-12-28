package query

import (
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// A ColumnSink receives a query's rows as typed columns straight from stored
// leaves. Everything passed to it is borrowed until the call returns.
type ColumnSink interface {
	// AppendBlocks adds rows rows; output column c is blocks[outputs[c]].
	AppendBlocks(rows int, blocks []storeio.ColumnBlock, outputs []int) error
	// AppendSpellings adds one row as exact JSON spellings, nil for a missing
	// value; output column c is values[outputs[c]].
	AppendSpellings(values [][]byte, outputs []int) error
	// SplitShapes reports whether the blocks that follow may hold objects and
	// arrays as [storeio.ColumnBlockShape].
	SplitShapes() bool
}

// RawColumnSink is an optional extension of [ColumnSink] that receives clean
// zero-transcode raw leaf streams straight from stored snapshots before falling
// back to [durable.Snapshot.VisitColumnBlocks]. Returning handled=false leaves
// the sink empty so the caller falls back seamlessly.
type RawColumnSink interface {
	TryStreamRaw(
		snap *durable.Snapshot,
		filter *durable.ProjectionFilter,
		lower, upper []byte,
		lowerExclusive bool,
		sqlLimit int,
		rowLimit int,
		cancel *CancelFlag,
	) (rows int, handled bool, err error)
}

// RawFilteredColumnSink is an optional extension of [RawColumnSink] that
// evaluates a compiled compressed-domain [storeio.LeafQuery] directly on stored
// leaves and streams only matching rows as row-masked CWPT frames. Returning
// handled=false leaves the sink empty so the caller falls back to RunInto.
type RawFilteredColumnSink interface {
	TryStreamRawFiltered(
		snap *durable.Snapshot,
		filter *durable.ProjectionFilter,
		lower, upper []byte,
		lowerExclusive bool,
		leafQuery *storeio.LeafQuery,
		sqlLimit int,
		rowLimit int,
		cancel *CancelFlag,
	) (rows int, handled bool, err error)
}

// columnStream is the retained state of one Exec's StreamColumns runs.
type columnStream struct {
	filter   *durable.ProjectionFilter
	paths    []string
	wanted   []string
	values   []int // valuePaths ordinal of each distinct path
	outputs  []int
	spelled  [][]byte
	scratch  durable.ColumnBlockScratch
	sink     ColumnSink
	exec     *Exec
	plan     *plan
	rows     int
	blockFn  func(int, []storeio.ColumnBlock) error
	rowFn    func([]byte) error
	rowLimit int
	// byteLimit bounds the cells a reader builds from the rows, as it bounds
	// those of a result.
	byteLimit int64
	// Reusable buffers for zero-alloc compiled WHERE -> storeio.LeafQuery lowering.
	leafPreds    [32]storeio.LeafPredicate
	leafOrPreds  [32]storeio.LeafPredicate
	leafInStrs   [64][]byte
	leafKeyBytes [1024]byte
}

// StreamColumns binds args and runs s into sink without materializing a
// result, and reports false, having delivered nothing, when s is not a plain
// projection of stored rows; the caller then uses [Statement.RunInto]. It
// serves unfiltered scans and primary ranges that cover their predicate, in
// primary-key order. Rows are charged to ExecOptions.ResultRows, and the cells
// they decode to to ResultBytes, as they are delivered; the sink bounds the
// values themselves. After an error the sink may hold a
// prefix of the rows. e.Stats describes the scan, and e.Result is left empty.
func (s *Statement) onlyScalarWhere() bool {
	if s == nil || s.nested == nil || s.nested.scalar == nil {
		return false
	}
	n := s.nested
	if n.scalar.ordered != nil || n.derived != nil || n.relationJoin != nil ||
		n.tableBatch != nil || n.window != nil || n.set != nil || n.ctes != nil ||
		n.cte != nil || len(n.subqueries) != 0 || len(n.decorrelated) != 0 {
		return false
	}
	t := s.tree
	if t == nil || t.Where == nil || t.Distinct || len(t.DistinctOnExprs()) != 0 ||
		len(t.GroupBy) != 0 || t.Having != nil || len(t.Columns) == 0 {
		return false
	}
	for i := range t.Columns {
		if t.Columns[i].Scalar != nil {
			return false
		}
	}
	return true
}

func (s *Statement) StreamColumns(e *Exec, src Source, args []any, sink ColumnSink) (bool, error) {
	scalarWhere := s != nil && s.onlyScalarWhere()
	if e == nil || (s.nested != nil && !scalarWhere) || s.distinctOn != nil || s.extAgg != nil ||
		s.having.active || s.offset != 0 || (s.driverLimit && !scalarWhere) ||
		s.sourceIndependent() || len(args) != s.params || src.file == nil {
		return false, nil
	}
	var span *FileRangeSource
	switch src.kind {
	case sourceFileSnapshot:
	case sourceFileRange:
		span = (*FileRangeSource)(src.payload)
		if span == nil || span.keep.filter != nil {
			return false, nil
		}
	default:
		return false, nil
	}
	if src.file.Live() {
		return false, nil // it has rows outside its leaves
	}
	if err := s.bind(args); err != nil {
		return false, err
	}
	p, err := s.q.compiled()
	if err != nil {
		return false, err
	}
	if len(p.columns) != s.outputs || !p.columnStreamEligible(span, sink, scalarWhere) {
		return false, nil
	}
	resultRows, resultBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return false, err
	}
	c := &e.columns
	if !c.prepare(p) {
		return false, nil
	}
	e.clearBorrowedViews()
	e.Result.RowCount = 0
	e.Stats = ExecStats{Workers: 1, RowsTotal: src.file.Len(), PrimaryRangeBounded: span != nil}
	c.sink, c.exec, c.plan, c.rows, c.rowLimit, c.byteLimit = sink, e, p, 0, resultRows, resultBytes
	defer func() {
		clear(c.spelled[:cap(c.spelled)])
		c.sink, c.exec, c.plan = nil, nil, nil
	}()
	if c.blockFn == nil {
		c.blockFn, c.rowFn = c.visitBlocks, c.visitRow
	}
	limit := -1
	if p.hasLimit {
		limit = p.limit
	} else if scalarWhere && s.hasLimit {
		limit = s.limit
	}
	var lower, upper []byte
	exclusive := false
	if span != nil {
		lower, upper, exclusive = span.lower, span.upper, span.lowerExclusive
	}
	if err := e.Options.Cancel.err(); err != nil {
		return true, err
	}
	needLeafFilter := scalarWhere || (p.where != nil && (span == nil || span.predicatePath == "" || span.predicatePath != span.orderedPath))
	if needLeafFilter {
		rawFilt, ok := sink.(RawFilteredColumnSink)
		if !ok {
			return false, nil
		}
		var lq storeio.LeafQuery
		if !c.compileLeafQueryForStmt(s, p, args, &lq) {
			return false, nil
		}
		identity := true
		for i, out := range c.outputs {
			if out != i {
				identity = false
				break
			}
		}
		maxRows := resultRows
		if resultBytes >= 0 && len(c.outputs) > 0 {
			if capByBytes := resultBytes / (int64(len(c.outputs)) * resultCellBytes); maxRows < 0 || capByBytes < int64(maxRows) {
				maxRows = int(min(capByBytes, math.MaxInt))
			}
		}
		if !identity || (limit != 0 && resultBytes >= 0 && maxRows <= 0) || (limit >= 0 && maxRows >= 0 && limit > maxRows) {
			return false, nil
		}
		rows, handled, rawErr := rawFilt.TryStreamRawFiltered(src.file, c.filter, lower, upper, exclusive, &lq, limit, maxRows, e.Options.Cancel)
		if rawErr != nil {
			return true, rawErr
		}
		if !handled {
			return false, nil
		}
		e.Options.EngineStats.SetEngine(ExplainEngineCWPT)
		e.Options.EngineStats.SetWire(ExplainWireCWPT, 0)
		e.Stats.RowsScanned = uint64(rows)
		e.Stats.CandidateRows = uint64(rows)
		e.Stats.ProjectedRows = uint64(rows)
		return true, nil
	}
	if raw, ok := sink.(RawColumnSink); ok {
		identity := true
		for i, out := range c.outputs {
			if out != i {
				identity = false
				break
			}
		}
		maxRows := resultRows
		if resultBytes >= 0 && len(c.outputs) > 0 {
			if capByBytes := resultBytes / (int64(len(c.outputs)) * resultCellBytes); maxRows < 0 || capByBytes < int64(maxRows) {
				maxRows = int(min(capByBytes, math.MaxInt))
			}
		}
		if identity && (limit == 0 || resultBytes < 0 || maxRows > 0) && (limit < 0 || maxRows < 0 || limit <= maxRows) {
			rows, handled, rawErr := raw.TryStreamRaw(src.file, c.filter, lower, upper, exclusive, limit, maxRows, e.Options.Cancel)
			if rawErr != nil {
				return true, rawErr
			}
			if handled {
				e.Options.EngineStats.SetEngine(ExplainEngineCWPT)
				e.Options.EngineStats.SetWire(ExplainWireCWPT, 0)
				e.Stats.RowsScanned = uint64(rows)
				e.Stats.CandidateRows = uint64(rows)
				e.Stats.ProjectedRows = uint64(rows)
				return true, nil
			}
		}
	}
	c.scratch.SplitShapes(sink.SplitShapes())
	read, err := src.file.VisitColumnBlocks(
		c.filter, lower, upper, exclusive, limit, 0, nil, &c.scratch, c.blockFn, c.rowFn,
	)
	e.Stats.RowsScanned = uint64(read.Rows)
	e.Stats.CandidateRows = uint64(read.Rows)
	e.Stats.ProjectedRows = uint64(read.Native)
	e.Stats.BufferedBytes = c.scratch.Bytes()
	return true, err
}

// columnStreamEligible proves that p returns stored paths unchanged, in
// primary order, from every row of span or of the whole table.
func (p *plan) columnStreamEligible(span *FileRangeSource, sink ColumnSink, scalarWhere bool) bool {
	if p.grouped || p.hasAggregate || len(p.joins) != 0 || len(p.marks) != 0 ||
		p.matchCount != 0 || p.requiresSQLDomainScan() || len(p.columns) == 0 {
		return false
	}
	if scalarWhere || (p.where != nil && (span == nil || span.predicatePath == "" || span.predicatePath != span.orderedPath)) {
		if _, ok := sink.(RawFilteredColumnSink); !ok {
			return false
		}
	}
	if len(p.order) != 0 {
		if len(p.order) != 1 || span == nil || p.order[0].dir != Asc ||
			p.order[0].value < 0 || p.order[0].value >= len(p.valuePaths) ||
			p.valuePaths[p.order[0].value].indexPath() != span.orderedPath {
			return false
		}
	}
	for _, column := range p.columns {
		if column.agg != aggNone || column.value < 0 || column.value >= len(p.valuePaths) ||
			p.valuePaths[column.value].join != joinPathOuter {
			return false
		}
		if path := p.valuePaths[column.value].indexPath(); path == "" || path == "/" {
			return false
		}
	}
	return true
}

// prepare maps p's output columns to distinct stored paths and reuses the
// path filter of the previous run when the paths are the same.
func (c *columnStream) prepare(p *plan) bool {
	c.wanted, c.values, c.outputs = c.wanted[:0], c.values[:0], c.outputs[:0]
	for _, column := range p.columns {
		field := -1
		for i, value := range c.values {
			if value == column.value {
				field = i
				break
			}
		}
		if field < 0 {
			field = len(c.values)
			c.values = append(c.values, column.value)
			c.wanted = append(c.wanted, p.valuePaths[column.value].indexPath())
		}
		c.outputs = append(c.outputs, field)
	}
	same := c.filter != nil && len(c.paths) == len(c.wanted)
	for i := 0; same && i < len(c.paths); i++ {
		same = c.paths[i] == c.wanted[i]
	}
	if same {
		return true
	}
	c.filter = nil
	filter, err := durable.NewProjectionFilter(c.wanted)
	if err != nil {
		return false
	}
	c.filter, c.paths = filter, append(c.paths[:0], c.wanted...)
	return true
}

func (c *columnStream) admit(rows int) error {
	if err := c.exec.Options.Cancel.err(); err != nil {
		return err
	}
	if rows > math.MaxInt-c.rows || c.rowLimit >= 0 && c.rows+rows > c.rowLimit {
		return &ResultBudgetError{Rows: c.rowLimit + 1, RowLimit: c.rowLimit}
	}
	if c.byteLimit >= 0 {
		size := int64(math.MaxInt64)
		if cells, ok := resultProduct(len(c.outputs), c.rows+rows); ok {
			if bytes, ok := resultSize(cells, resultCellBytes); ok {
				size = bytes
			}
		}
		if size > c.byteLimit {
			return &ResultBudgetError{Rows: c.rows + rows, RowLimit: c.rowLimit, Bytes: size, ByteLimit: c.byteLimit}
		}
	}
	c.rows += rows
	return nil
}

func (c *columnStream) visitBlocks(rows int, blocks []storeio.ColumnBlock) error {
	if err := c.admit(rows); err != nil {
		return err
	}
	err := c.sink.AppendBlocks(rows, blocks, c.outputs)
	c.scratch.SplitShapes(c.sink.SplitShapes())
	return err
}

func (c *columnStream) visitRow(raw []byte) error {
	if err := c.admit(1); err != nil {
		return err
	}
	document, err := c.exec.Workspace.eval.containsTapeFrom(raw, 16)
	if err != nil {
		return err
	}
	c.spelled = c.spelled[:0]
	for _, value := range c.values {
		node, found, err := document.PointerCompiled(c.plan.valuePaths[value].pointer)
		if err != nil {
			return err
		}
		var spelling []byte
		if found {
			var rawValue vibejson.RawValue = node.Raw()
			spelling = rawValue.Bytes()
		}
		c.spelled = append(c.spelled, spelling)
	}
	err = c.sink.AppendSpellings(c.spelled, c.outputs)
	c.scratch.SplitShapes(c.sink.SplitShapes())
	return err
}

// resetForReuse drops what the last run borrowed and scrubs stored values from
// the buffers it keeps, or drops those too when they exceed maxBytes. The path
// filter stays: it belongs to the statement that is kept with it.
func (c *columnStream) resetForReuse(maxBytes int64) {
	if c.filter == nil || c.bytes() > maxBytes {
		*c = columnStream{}
		return
	}
	clear(c.spelled[:cap(c.spelled)])
	c.sink, c.exec, c.plan = nil, nil, nil
	c.scratch.Scrub()
}

func (c *columnStream) bytes() int64 {
	if c.filter == nil {
		return 0
	}
	n := c.scratch.Bytes() + 8*int64(cap(c.values)+cap(c.outputs)) + 16*int64(cap(c.paths)+cap(c.wanted)) + 24*int64(cap(c.spelled))
	for _, path := range c.paths {
		n += 4 * int64(len(path)) // in the names and twice in the filter
	}
	return n + 256 // the filter and the two callbacks
}
