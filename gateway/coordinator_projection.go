package gateway

import (
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// coordinatorMaxProjectedColumns is how many top-level columns of one table a
// shard sends as columns. A statement that names more reads whole documents.
const coordinatorMaxProjectedColumns = 256

func isSafeProjectedColumnName(col string) bool {
	if col == "" || col == "$doc" || col == "$key" {
		return false
	}
	return !strings.ContainsRune(col, 0) && utf8.ValidString(col)
}

// coordinatorSources is how a coordinator statement's shards send its tables:
// each table's live columns side by side, or its whole document in the first
// column where the live columns are not known. The rows of all tables share one
// result, as wide as the widest of them, so that a shard reads its tables at
// one snapshot.
type coordinatorSources struct {
	tables   []string
	columns  [][]string // by table; nil sends the document
	width    int
	ordinals bool // the last column holds the table's ordinal
}

type coordinatorLiveTable struct {
	table string
	cols  []string
}

type coordinatorLiveTables []coordinatorLiveTable

func (live coordinatorLiveTables) lookup(table string) ([]string, bool) {
	for i := range live {
		if live[i].table == table {
			return live[i].cols, true
		}
	}
	return nil, false
}

func newCoordinatorSources(tables []string, live coordinatorLiveTables) coordinatorSources {
	s := coordinatorSources{tables: tables, columns: make([][]string, len(tables))}
	for i, table := range tables {
		width := 1
		if columns, ok := live.lookup(table); ok && len(columns) <= coordinatorMaxProjectedColumns {
			s.columns[i] = columns
			width = len(columns)
		}
		s.width = max(s.width, width)
	}
	// Without an ordinal, a shard answers from its stored columns.
	s.ordinals = len(tables) > 1 || s.width == 0
	return s
}

// prepareJoin converts the projected fields only at the query API boundary.
// A missing projection means that at least one source needs whole documents.
func (live coordinatorLiveTables) prepareJoin(text string, tree *sqlast.SelectStmt, types []query.ParameterType) (*query.Statement, error) {
	if len(live) == 0 {
		return query.PrepareTableBatchJoin(text, tree, types, nil)
	}
	columns := make(map[string][]string, len(live))
	for _, source := range live {
		columns[source.table] = source.cols
	}
	return query.PrepareTableBatchJoin(text, tree, types, columns)
}

// resultColumns is the number of columns a shard returns.
func (s *coordinatorSources) resultColumns() int {
	if s.ordinals {
		return s.width + 1
	}
	return s.width
}

// fragment builds the shard SELECT for one table. All tables share the same
// width and positional aliases, with NULL padding after the live columns.
func (s *coordinatorSources) fragment(table string, index int) string {
	var stack [256]byte
	buf := append(stack[:0], "SELECT "...)
	cols := s.columns[index]
	for i := range s.width {
		if i > 0 {
			buf = append(buf, ',')
		}
		switch {
		case cols == nil && i == 0:
			buf = append(buf, `"$doc"`...)
		case i < len(cols):
			buf = appendQuotedSQLIdentifier(buf, cols[i])
		default:
			buf = append(buf, "NULL"...)
		}
		if len(s.tables) > 1 {
			buf = append(buf, " AS c"...)
			buf = strconv.AppendInt(buf, int64(i), 10)
		}
	}
	if s.ordinals {
		if s.width > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendInt(buf, int64(index), 10)
		buf = append(buf, " AS __source"...)
	}
	buf = append(buf, " FROM "...)
	buf = appendQuotedSQLIdentifier(buf, table)
	return string(buf)
}

// coordinatorLiveColumns computes the sorted list of top-level column names
// actually referenced per physical source table across the entire statement
// graph (SELECT, scalar/func/CASE/aggregate FILTER/window expressions, WHERE,
// JOIN ON/USING, GROUP BY paths & scalars, HAVING, ORDER BY, DISTINCT ON,
// CTEs, derived tables, LATERAL, correlated/uncorrelated subqueries, and set
// operations).
//
// A table in the result can safely be projected to
// exactly those top-level columns (including []string{} when zero columns are
// needed, e.g. SELECT COUNT(*)). Any table missing from the result
// must fall back to the full document.
func coordinatorLiveColumns(root *sqlast.SelectStmt) coordinatorLiveTables {
	if root == nil {
		return nil
	}

	type liveTableEntry struct {
		table    string
		wildcard bool
		cols     []string
		colSet   bytemap.Set
	}
	type corrBindingEntry struct {
		path    *sqlast.PathExpr
		binding sqlast.CorrelationBinding
	}
	var (
		tableIdx       bytemap.Table[uint32]
		entries        []liveTableEntry
		visitedCTEFast [8]*sqlast.SelectStmt
		visitedCTEN    int
		visitedCTEOver []*sqlast.SelectStmt
		visitedFast    [8]*sqlast.SelectStmt
		visitedN       int
		visitedOver    []*sqlast.SelectStmt
		failClosed     bool
	)

	markVisited := func(s *sqlast.SelectStmt, fast *[8]*sqlast.SelectStmt, n *int, overflow *[]*sqlast.SelectStmt) bool {
		for i := range *n {
			if fast[i] == s {
				return false
			}
		}
		if *n < len(fast) {
			fast[*n] = s
			*n++
			return true
		}
		if slices.Contains(*overflow, s) {
			return false
		}
		*overflow = append(*overflow, s)
		return true
	}

	ensureTable := func(name string) *liveTableEntry {
		if idx, ok := tableIdx.GetString(name); ok {
			return &entries[idx]
		}
		idx := uint32(len(entries))
		entries = append(entries, liveTableEntry{table: name})
		tableIdx.PutString(name, idx)
		return &entries[idx]
	}

	addEntryCol := func(e *liveTableEntry, key string) {
		if e.colSet.Len() > 0 {
			if e.colSet.AddString(key) {
				e.cols = append(e.cols, key)
			}
			return
		}
		if slices.Contains(e.cols, key) {
			return
		}
		e.cols = append(e.cols, key)
		if len(e.cols) >= 16 {
			e.colSet.Reserve(len(e.cols) * 2)
			for _, c := range e.cols {
				e.colSet.AddString(c)
			}
		}
	}

	markSourceTargetWildcard := func(stmt *sqlast.SelectStmt, source int) {
		if stmt == nil || source < 0 || source >= len(stmt.From) {
			failClosed = true
			return
		}
		ref := stmt.From[source]
		if ref.Kind == sqlast.RelationTable {
			ensureTable(ref.Name).wildcard = true
			return
		}
		// Missingness / containment semantics on a derived/CTE column can
		// depend on underlying missing keys; conservatively keep all rows full.
		failClosed = true
	}

	recordColumn := func(stmt *sqlast.SelectStmt, source int, segments []sqlast.Segment) {
		if stmt == nil || source < 0 || source >= len(stmt.From) {
			failClosed = true
			return
		}
		ref := stmt.From[source]
		if ref.Kind != sqlast.RelationTable {
			// Derived tables and CTEs are walked independently; any column they
			// expose is already recorded against the base tables they read.
			return
		}
		e := ensureTable(ref.Name)
		if len(segments) == 0 || segments[0].IsIndex {
			e.wildcard = true
			return
		}
		key := segments[0].Key
		if !isSafeProjectedColumnName(key) {
			e.wildcard = true
			return
		}
		addEntryCol(e, key)
	}

	type projAncestor struct {
		stmt *sqlast.SelectStmt
		prev int
	}
	var ancBuf [8]projAncestor
	ancNodes := ancBuf[:0]
	lookupAncestor := func(head, depth int) (*sqlast.SelectStmt, bool) {
		if depth <= 0 {
			return nil, false
		}
		cur := head
		for range depth - 1 {
			if cur < 0 {
				return nil, false
			}
			cur = ancNodes[cur].prev
		}
		if cur < 0 {
			return nil, false
		}
		return ancNodes[cur].stmt, true
	}

	var walkSelect func(s *sqlast.SelectStmt, ancestors int, extraCorr *sqlast.CorrelationSpec, inExists bool)
	var walkCTE func(cteQuery *sqlast.SelectStmt)
	var walkSet func(e *sqlast.SetExpr, ancestors int, extraCorr *sqlast.CorrelationSpec)

	walkCTE = func(cteQuery *sqlast.SelectStmt) {
		if cteQuery == nil || failClosed || !markVisited(cteQuery, &visitedCTEFast, &visitedCTEN, &visitedCTEOver) {
			return
		}
		walkSelect(cteQuery, -1, nil, false)
	}

	walkSet = func(e *sqlast.SetExpr, ancestors int, extraCorr *sqlast.CorrelationSpec) {
		if e == nil || failClosed {
			return
		}
		switch e.Kind {
		case sqlast.SetSelectExpr:
			walkSelect(e.Select, ancestors, extraCorr, false)
		case sqlast.SetValuesExpr:
			// Literal VALUES rows read no base tables.
		case sqlast.SetTableExpr:
			if e.Table == nil {
				failClosed = true
				return
			}
			ref := e.Table.Ref
			switch ref.Kind {
			case sqlast.RelationTable:
				ensureTable(ref.Name).wildcard = true
			case sqlast.RelationCTE:
				walkCTE(ref.Query)
			case sqlast.RelationDerived:
				walkSelect(ref.Query, ancestors, ref.Lateral, false)
			default:
				failClosed = true
			}
		case sqlast.SetBinaryExpr:
			walkSet(e.Left, ancestors, extraCorr)
			walkSet(e.Right, ancestors, extraCorr)
		case sqlast.SetGroupExpr:
			walkSet(e.Child, ancestors, extraCorr)
		default:
			failClosed = true
		}
	}

	walkSelect = func(s *sqlast.SelectStmt, ancestors int, extraCorr *sqlast.CorrelationSpec, inExists bool) {
		if s == nil || failClosed {
			return
		}
		if !markVisited(s, &visitedFast, &visitedN, &visitedOver) {
			return
		}

		if s.With != nil {
			for _, cte := range s.With.CTEs {
				if cte.MutationSQL != "" {
					failClosed = true
					return
				}
			}
		}

		// Record all correlated ancestor bindings and index correlated PathExpr
		// pointers so local scope walking does not misinterpret outer Source indices.
		var (
			corrInline [8]corrBindingEntry
			corrN      int
			corrOver   []corrBindingEntry
		)
		findCorr := func(p *sqlast.PathExpr) (sqlast.CorrelationBinding, bool) {
			for i := range corrN {
				if corrInline[i].path == p {
					return corrInline[i].binding, true
				}
			}
			for i := range corrOver {
				if corrOver[i].path == p {
					return corrOver[i].binding, true
				}
			}
			return sqlast.CorrelationBinding{}, false
		}
		setCorr := func(p *sqlast.PathExpr, b sqlast.CorrelationBinding) {
			for i := range corrN {
				if corrInline[i].path == p {
					corrInline[i].binding = b
					return
				}
			}
			for i := range corrOver {
				if corrOver[i].path == p {
					corrOver[i].binding = b
					return
				}
			}
			if corrN < len(corrInline) {
				corrInline[corrN] = corrBindingEntry{path: p, binding: b}
				corrN++
				return
			}
			corrOver = append(corrOver, corrBindingEntry{path: p, binding: b})
		}
		registerCorr := func(spec *sqlast.CorrelationSpec) {
			if spec == nil || failClosed {
				return
			}
			for _, b := range spec.Bindings {
				anc, ok := lookupAncestor(ancestors, b.Depth)
				if !ok {
					failClosed = true
					return
				}
				recordColumn(anc, b.Source, b.Segments)
			}
			for _, r := range spec.References {
				if r.Binding < 0 || r.Binding >= len(spec.Bindings) {
					failClosed = true
					return
				}
				setCorr(r.Path, spec.Bindings[r.Binding])
			}
		}
		registerCorr(s.Correlation)
		registerCorr(extraCorr)
		if failClosed {
			return
		}

		if s.Set != nil {
			walkSet(s.Set.Root, ancestors, extraCorr)
			return
		}

		addPath := func(p *sqlast.PathExpr) {
			if p == nil || failClosed {
				return
			}
			if corrN > 0 {
				if _, ok := findCorr(p); ok {
					// Already recorded against its ancestor scope via registerCorr.
					return
				}
			}
			if p.MergedUsing != 0 {
				if len(p.Segments) == 0 {
					limit := min(int(p.MergedUsing), len(s.From))
					for prev := 0; prev < limit; prev++ {
						markSourceTargetWildcard(s, prev)
					}
					return
				}
				// Merged USING columns are also recorded for both join sides via
				// From[i].On.Keys; record p.Source defensively as well.
				recordColumn(s, p.Source, p.Segments)
				return
			}
			recordColumn(s, p.Source, p.Segments)
		}

		markPathWildcard := func(p *sqlast.PathExpr) {
			if p == nil || failClosed {
				failClosed = true
				return
			}
			if corrN > 0 {
				if b, ok := findCorr(p); ok {
					anc, ok := lookupAncestor(ancestors, b.Depth)
					if !ok {
						failClosed = true
						return
					}
					markSourceTargetWildcard(anc, b.Source)
					return
				}
			}
			if p.MergedUsing != 0 {
				failClosed = true
				return
			}
			markSourceTargetWildcard(s, p.Source)
		}

		childAncestors := len(ancNodes)
		ancNodes = append(ancNodes, projAncestor{stmt: s, prev: ancestors})
		defer func() { ancNodes = ancNodes[:childAncestors] }()
		var walkExpr func(*sqlast.Expr)
		var walkScalar func(*sqlast.ScalarExpr)
		var walkWindowSpec func(sqlast.WindowSpec)

		walkScalar = func(sc *sqlast.ScalarExpr) {
			if sc == nil || failClosed {
				return
			}
			switch sc.Kind {
			case sqlast.ScalarPath:
				addPath(sc.Path)
			case sqlast.ScalarLiteral, sqlast.ScalarNull:
				// Source-independent constant.
			case sqlast.ScalarUnary, sqlast.ScalarBinary, sqlast.ScalarCast:
				addPath(sc.Path)
				walkScalar(sc.Left)
				walkScalar(sc.Right)
			case sqlast.ScalarAggregate:
				// Argument (Path or Left), FILTER (Right) and ordered
				// input (Whens) all read input rows.
				addPath(sc.Path)
				walkScalar(sc.Left)
				walkScalar(sc.Right)
				for _, arm := range sc.Whens {
					walkScalar(arm.Match)
				}
			case sqlast.ScalarCase:
				walkScalar(sc.Left)
				walkScalar(sc.Else)
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
					walkScalar(arm.Match)
					walkScalar(arm.Result)
				}
			case sqlast.ScalarPredicate:
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
				}
			case sqlast.ScalarFunc:
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
					walkScalar(arm.Match)
					walkScalar(arm.Result)
				}
			case sqlast.ScalarScore:
				failClosed = true
			default:
				failClosed = true
			}
		}

		walkWindowSpec = func(spec sqlast.WindowSpec) {
			for _, p := range spec.PartitionBy {
				addPath(p)
			}
			for _, sc := range spec.PartitionScalars {
				walkScalar(sc)
			}
			for _, o := range spec.OrderBy {
				addPath(o.Path)
				walkScalar(o.Scalar)
			}
		}

		walkExpr = func(e *sqlast.Expr) {
			if e == nil || failClosed {
				return
			}
			switch e.Kind {
			case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
				for _, kid := range e.Kids {
					walkExpr(kid)
				}
			case sqlast.ExprConstant:
				// Source-independent boolean literal.
			case sqlast.ExprExists:
				walkSelect(e.Subquery, childAncestors, nil, true)
			case sqlast.ExprCompare, sqlast.ExprIn, sqlast.ExprBetween, sqlast.ExprIsNull,
				sqlast.ExprLike, sqlast.ExprRegex, sqlast.ExprJSONExists, sqlast.ExprArrayQuant,
				sqlast.ExprScalarCompare, sqlast.ExprScalarIsNull, sqlast.ExprScalarTruth:
				addPath(e.Path)
				addPath(e.RightPath)
				walkScalar(e.ScalarLeft)
				walkScalar(e.ScalarRight)
				if e.Subquery != nil {
					walkSelect(e.Subquery, childAncestors, nil, false)
				}
			case sqlast.ExprIsMissing:
				// An absent field and a JSON null are both NULL in a column,
				// which alters IS [NOT] MISSING semantics.
				markPathWildcard(e.Path)
			case sqlast.ExprContains:
				addPath(e.Path)
				// Top-level containment against JSON null (or an opaque bound
				// parameter that may be JSON null) distinguishes absent vs null.
				if e.Path == nil || len(e.Path.Segments) <= 1 {
					if e.Value.Kind != sqlast.OperandJSON || strings.TrimSpace(e.Value.Text) == "null" {
						markPathWildcard(e.Path)
					}
				}
			case sqlast.ExprMatch:
				markPathWildcard(e.Path)
			default:
				failClosed = true
			}
		}

		for i, ref := range s.From {
			switch ref.Kind {
			case sqlast.RelationTable:
				ensureTable(ref.Name)
			case sqlast.RelationCTE:
				walkCTE(ref.Query)
			case sqlast.RelationDerived:
				walkSelect(ref.Query, childAncestors, ref.Lateral, false)
			default:
				failClosed = true
			}
			if ref.On != nil {
				walkExpr(ref.On.Expr)
				for _, k := range ref.On.Keys {
					addPath(k.Left)
					addPath(k.Right)
				}
				if ref.On.Using && len(ref.On.Keys) < len(ref.On.UsingColumns) {
					for prev := 0; prev <= i; prev++ {
						markSourceTargetWildcard(s, prev)
					}
				}
			}
		}

		// EXISTS never observes its SELECT-list values when there is no
		// DISTINCT/OFFSET deduplication; the SQL parser even lowers EXISTS
		// (SELECT 1 FROM ...) to a dummy empty-segment path. Skipping bare
		// whole-doc projections here keeps EXISTS subqueries prunable while
		// still walking any expressions/aggregates/filters that can affect rows.
		discardExistsWholeDoc := inExists && !s.Distinct && len(s.DistinctOnExprs()) == 0 && s.Offset == nil
		for _, c := range s.Columns {
			if !(discardExistsWholeDoc && c.Agg == sqlast.AggNone && c.Path != nil && len(c.Path.Segments) == 0 && c.Scalar == nil && c.Window == nil) {
				addPath(c.Path)
			}
			walkScalar(c.Scalar)
			walkExpr(c.AggFilter)
			for _, o := range c.AggOrder {
				addPath(o.Path)
				walkScalar(o.Scalar)
			}
			if c.Window != nil {
				addPath(c.Window.Argument)
				walkScalar(c.Window.ArgumentScalar)
				walkWindowSpec(c.Window.Spec)
			}
		}
		for _, w := range s.Windows {
			walkWindowSpec(w.Spec)
		}
		walkExpr(s.Where)
		walkExpr(s.Having)
		for _, d := range s.DistinctOnExprs() {
			walkScalar(d)
		}
		for _, g := range s.GroupBy {
			addPath(g)
		}
		for _, gs := range s.GroupByScalarExprs() {
			walkScalar(gs)
		}
		for _, o := range s.OrderBy {
			addPath(o.Path)
			walkScalar(o.Scalar)
		}
	}

	walkSelect(root, -1, nil, false)
	if failClosed || len(entries) == 0 {
		return nil
	}
	out := make([]coordinatorLiveTable, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.wildcard || len(e.cols) > coordinatorMaxProjectedColumns {
			continue
		}
		slices.Sort(e.cols)
		if e.cols == nil {
			e.cols = []string{}
		}
		out = append(out, coordinatorLiveTable{table: e.table, cols: e.cols})
	}
	return out
}
