package pgwire

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type colOrigin struct {
	name           string
	tableOID       uint32
	attrNum        int16
	colInfo        sqldriver.ColumnInfo
	hasColInfo     bool
	virtualType    columnType
	hasVirtualType bool
}

type sourceRelKind uint8

const (
	sourceRelNone sourceRelKind = iota
	sourceRelTable
	sourceRelView
	sourceRelDerived
	sourceRelVirtualCatalog
)

type sourceRelation struct {
	kind         sourceRelKind
	oid          uint32
	tableIdx     int
	derived      []colOrigin
	virtualTable string
}

func directFieldPath(field *sqlast.ResultColumn) (*sqlast.PathExpr, bool) {
	if field.Agg != sqlast.AggNone || field.Window != nil {
		return nil, false
	}
	if field.Scalar != nil {
		if field.Scalar.Kind == sqlast.ScalarPath && field.Scalar.Path != nil {
			return field.Scalar.Path, true
		}
		return nil, false
	}
	if field.Path != nil {
		return field.Path, true
	}
	return nil, false
}

// outputName is the name PostgreSQL gives a result column, or "" for a
// wildcard, whose columns keep their own names.
func outputName(field *sqlast.ResultColumn) string {
	switch {
	case field.Alias != "":
		return field.Alias
	case field.Window != nil:
		return field.Window.Kind.OutputName()
	case field.Agg != sqlast.AggNone:
		return field.Agg.OutputName()
	case field.Scalar != nil:
		if name := scalarOutputName(field.Scalar); name != "" {
			return name
		}
		return "?column?"
	}
	return pathOutputName(field.Path)
}

func pathOutputName(path *sqlast.PathExpr) string {
	if path == nil {
		return ""
	}
	for i := len(path.Segments) - 1; i >= 0; i-- {
		if !path.Segments[i].IsIndex {
			return path.Segments[i].Key
		}
	}
	return ""
}

func scalarOutputName(expr *sqlast.ScalarExpr) string {
	switch expr.Kind {
	case sqlast.ScalarPath:
		return pathOutputName(expr.Path)
	case sqlast.ScalarAggregate:
		return expr.Agg.OutputName()
	case sqlast.ScalarFunc:
		return expr.Value.Text
	case sqlast.ScalarCase:
		return "case"
	case sqlast.ScalarSubquery:
		if sub := expr.Subquery(); sub != nil && len(sub.Columns) == 1 {
			return outputName(&sub.Columns[0])
		}
	case sqlast.ScalarCast:
		if expr.FunctionalCast {
			return expr.CastTypeName()
		}
		if name := scalarNonCastOutputName(expr.Left); name != "" {
			return name
		}
		return expr.CastTypeName()
	}
	return ""
}

func scalarNonCastOutputName(expr *sqlast.ScalarExpr) string {
	for expr != nil && expr.Kind == sqlast.ScalarCast {
		expr = expr.Left
	}
	if expr == nil {
		return ""
	}
	return scalarOutputName(expr)
}

func hasCandidateColumn(sel *sqlast.SelectStmt) bool {
	for i := range sel.Columns {
		if _, ok := directFieldPath(&sel.Columns[i]); ok || sel.Columns[i].Agg == sqlast.AggArrayAgg {
			return true
		}
	}
	return false
}

func hasPhysicalSource(sel *sqlast.SelectStmt, dmlTable string, depth int) bool {
	return hasEnrichableSource(sel, dmlTable, false, depth)
}

type selectMemoEntry[V any] struct {
	key *sqlast.SelectStmt
	val V
}

type selectMemo[V any] struct {
	inline [8]selectMemoEntry[V]
	n      int
	extra  []selectMemoEntry[V]
}

func (m *selectMemo[V]) get(key *sqlast.SelectStmt) (V, bool) {
	if m == nil {
		var zero V
		return zero, false
	}
	for i := 0; i < m.n; i++ {
		if m.inline[i].key == key {
			return m.inline[i].val, true
		}
	}
	for i := range m.extra {
		if m.extra[i].key == key {
			return m.extra[i].val, true
		}
	}
	var zero V
	return zero, false
}

func (m *selectMemo[V]) set(key *sqlast.SelectStmt, val V) {
	for i := 0; i < m.n; i++ {
		if m.inline[i].key == key {
			m.inline[i].val = val
			return
		}
	}
	if m.n < len(m.inline) {
		m.inline[m.n] = selectMemoEntry[V]{key: key, val: val}
		m.n++
		return
	}
	for i := range m.extra {
		if m.extra[i].key == key {
			m.extra[i].val = val
			return
		}
	}
	m.extra = append(m.extra, selectMemoEntry[V]{key: key, val: val})
}

func hasEnrichableSource(sel *sqlast.SelectStmt, dmlTable string, includeVirtual bool, depth int) bool {
	return hasEnrichableSourceMemo(sel, dmlTable, includeVirtual, depth, nil)
}

func hasMutationCTE(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.With == nil {
		return false
	}
	for i := range sel.With.CTEs {
		if sel.With.CTEs[i].MutationSQL != "" {
			return true
		}
	}
	return false
}

func hasEnrichableSourceMemo(
	sel *sqlast.SelectStmt,
	dmlTable string,
	includeVirtual bool,
	depth int,
	memo *selectMemo[bool],
) bool {
	if dmlTable != "" {
		return !hasVirtualCatalogPrefix(dmlTable)
	}
	if sel == nil || depth > maxRowDescSubqueryDepth {
		return false
	}
	if memo != nil {
		if cached, ok := memo.get(sel); ok {
			return cached
		}
		memo.set(sel, false)
	}
	if hasMutationCTE(sel) {
		if memo != nil {
			memo.set(sel, true)
		}
		return true
	}
	for i := range sel.From {
		ref := &sel.From[i]
		switch ref.Kind {
		case sqlast.RelationTable:
			if ref.Name != "" {
				if !hasVirtualCatalogPrefix(ref.Name) {
					if memo != nil {
						memo.set(sel, true)
					}
					return true
				}
				if includeVirtual {
					if _, ok := canonicalVirtualCatalogName(ref.Name); ok {
						if memo != nil {
							memo.set(sel, true)
						}
						return true
					}
				}
			}
		case sqlast.RelationDerived, sqlast.RelationCTE:
			if ref.Query != nil {
				sub := unwrapSingleSelect(ref.Query)
				if sub != nil {
					if memo == nil {
						var local selectMemo[bool]
						memo = &local
						memo.set(sel, false)
					}
					if hasEnrichableSourceMemo(sub, "", includeVirtual, depth+1, memo) {
						memo.set(sel, true)
						return true
					}
				}
			}
		}
	}
	return false
}

// unwrapSingleSelect strips parenthesized SetGroupExpr wrappers and returns the
// underlying SelectStmt when the query expression is a single SELECT or TABLE
// leaf (not a binary set operation or VALUES).
func unwrapSingleSelect(sel *sqlast.SelectStmt) *sqlast.SelectStmt {
	if sel == nil {
		return nil
	}
	if sel.Set == nil {
		return sel
	}
	node := sel.Set.Root
	for node != nil && node.Kind == sqlast.SetGroupExpr {
		node = node.Child
	}
	if node != nil && (node.Kind == sqlast.SetSelectExpr || node.Kind == sqlast.SetTableExpr) && node.Select != nil {
		return node.Select
	}
	return nil
}

func collectCTEDefs(cteDefs *selectMemo[*sqlast.CommonTableExpr], sel *sqlast.SelectStmt) *selectMemo[*sqlast.CommonTableExpr] {
	if sel == nil || sel.With == nil || len(sel.With.CTEs) == 0 {
		return cteDefs
	}
	if cteDefs == nil {
		cteDefs = new(selectMemo[*sqlast.CommonTableExpr])
	}
	for i := range sel.With.CTEs {
		cte := &sel.With.CTEs[i]
		if cte.Query != nil {
			cteDefs.set(cte.Query, cte)
		}
	}
	return cteDefs
}

type cteOutputMemoEntry struct {
	cols []colOrigin
	ok   bool
}

func (c *rowDescCatalog) buildSources(dst []sourceRelation, sel *sqlast.SelectStmt, dmlTable string, depth int) ([]sourceRelation, bool) {
	return c.buildSourcesWithCTEs(dst, sel, dmlTable, nil, nil, depth)
}

func (c *rowDescCatalog) buildSourcesWithCTEs(
	dst []sourceRelation,
	sel *sqlast.SelectStmt,
	dmlTable string,
	cteDefs *selectMemo[*sqlast.CommonTableExpr],
	cteMemo *selectMemo[cteOutputMemoEntry],
	depth int,
) ([]sourceRelation, bool) {
	if dmlTable != "" {
		idx, ok := c.findTable(dmlTable)
		if !ok {
			return nil, false
		}
		dst = append(dst[:0], sourceRelation{
			kind:     sourceRelTable,
			oid:      c.tableOID(idx),
			tableIdx: idx,
		})
		return dst, true
	}
	if sel == nil || len(sel.From) == 0 {
		return nil, false
	}
	cteDefs = collectCTEDefs(cteDefs, sel)
	var sources []sourceRelation
	if len(sel.From) <= cap(dst) {
		sources = dst[:len(sel.From)]
		clear(sources)
	} else {
		sources = make([]sourceRelation, len(sel.From))
	}
	any := false
	for i := range sel.From {
		ref := &sel.From[i]
		switch ref.Kind {
		case sqlast.RelationTable:
			if idx, ok := c.findTable(ref.Name); ok {
				sources[i] = sourceRelation{
					kind:     sourceRelTable,
					oid:      c.tableOID(idx),
					tableIdx: idx,
				}
				any = true
			} else if vIdx, ok := c.findView(ref.Name); ok {
				sources[i] = sourceRelation{
					kind:    sourceRelView,
					oid:     c.viewOID(vIdx),
					derived: c.viewColumns(vIdx, depth),
				}
				any = true
			} else if vt, ok := canonicalVirtualCatalogName(ref.Name); ok {
				sources[i] = sourceRelation{
					kind:         sourceRelVirtualCatalog,
					virtualTable: vt,
				}
				any = true
			}
		case sqlast.RelationDerived:
			if ref.Query != nil && depth < maxRowDescSubqueryDepth {
				if derived, ok := c.resolveDerivedOutputsWithCTEs(ref.Query, "", cteDefs, cteMemo, depth+1); ok {
					sources[i] = sourceRelation{
						kind:    sourceRelDerived,
						derived: derived,
					}
					any = true
				}
			}
		case sqlast.RelationCTE:
			if ref.Query != nil && depth < maxRowDescSubqueryDepth {
				if cteMemo == nil {
					var localMemo selectMemo[cteOutputMemoEntry]
					cteMemo = &localMemo
				}
				if derived, ok := c.resolveCTEOutputs(ref.Query, cteDefs, cteMemo, depth+1); ok {
					sources[i] = sourceRelation{
						kind:    sourceRelDerived,
						derived: derived,
					}
					any = true
				}
			}
		}
	}
	return sources, any
}

func (c *rowDescCatalog) resolveCTEOutputs(
	q *sqlast.SelectStmt,
	cteDefs *selectMemo[*sqlast.CommonTableExpr],
	cteMemo *selectMemo[cteOutputMemoEntry],
	depth int,
) ([]colOrigin, bool) {
	if q == nil || depth > maxRowDescSubqueryDepth {
		return nil, false
	}
	if cteMemo != nil {
		if cached, ok := cteMemo.get(q); ok {
			return cached.cols, cached.ok
		}
		// Mark in-progress to guard against recursive CTE cycles.
		cteMemo.set(q, cteOutputMemoEntry{})
	}
	def, _ := cteDefs.get(q)
	var out []colOrigin
	var ok bool
	if def != nil && def.MutationSQL != "" {
		var p sqlast.Parser
		var sub sqlast.Statement
		if err := p.ParseStatement(&sub, def.MutationSQL); err != nil {
			return nil, false
		}
		var retSel *sqlast.SelectStmt
		var tbl string
		switch sub.Kind {
		case sqlast.KindInsert:
			if sub.Insert != nil {
				retSel, tbl = sub.Insert.Returning, sub.Insert.Table
			}
		case sqlast.KindUpdate:
			if sub.Update != nil {
				retSel, tbl = sub.Update.Returning, sub.Update.Table
			}
		case sqlast.KindDelete:
			if sub.Delete != nil {
				retSel, tbl = sub.Delete.Returning, sub.Delete.Table
			}
		}
		if retSel == nil {
			return nil, false
		}
		out, ok = c.resolveDerivedOutputsWithCTEs(retSel, tbl, cteDefs, cteMemo, depth)
	} else {
		out, ok = c.resolveDerivedOutputsWithCTEs(q, "", cteDefs, cteMemo, depth)
	}
	if !ok {
		return nil, false
	}
	// CTE outputs report TableOID=0 and AttrNum=0 per PostgreSQL wire spec,
	// while retaining column type info (colInfo / virtualType) for typed results.
	for i := range out {
		out[i].tableOID = 0
		out[i].attrNum = 0
		if def != nil && i < len(def.Columns) && def.Columns[i] != "" {
			out[i].name = def.Columns[i]
		}
	}
	if cteMemo != nil {
		cteMemo.set(q, cteOutputMemoEntry{cols: out, ok: true})
	}
	return out, true
}

func (c *rowDescCatalog) resolveDerivedOutputs(q *sqlast.SelectStmt, depth int) ([]colOrigin, bool) {
	return c.resolveDerivedOutputsWithCTEs(q, "", nil, nil, depth)
}

func (c *rowDescCatalog) resolveDerivedOutputsWithCTEs(
	q *sqlast.SelectStmt,
	dmlTable string,
	cteDefs *selectMemo[*sqlast.CommonTableExpr],
	cteMemo *selectMemo[cteOutputMemoEntry],
	depth int,
) ([]colOrigin, bool) {
	if q == nil || depth > maxRowDescSubqueryDepth {
		return nil, false
	}
	cteDefs = collectCTEDefs(cteDefs, q)
	single := unwrapSingleSelect(q)
	if single == nil {
		// Binary set operation or VALUES inside a derived table: no single
		// originating table, but preserve column count/names when statically
		// known so sibling columns in an outer SELECT remain aligned.
		if q.Set != nil && !q.Set.ArityDeferred && len(q.Set.Outputs) > 0 {
			out := make([]colOrigin, len(q.Set.Outputs))
			for i, col := range q.Set.Outputs {
				if col.Deferred {
					return nil, false
				}
				out[i] = colOrigin{name: col.Name}
			}
			return out, true
		}
		return nil, false
	}
	var sourcesInline [4]sourceRelation
	sources, _ := c.buildSourcesWithCTEs(sourcesInline[:0], single, dmlTable, cteDefs, cteMemo, depth)
	out := make([]colOrigin, 0, len(single.Columns))
	for i := range single.Columns {
		field := &single.Columns[i]
		path, ok := directFieldPath(field)
		if !ok {
			origin := c.arrayAggOrigin(single, sources, field)
			origin.name = derivedFieldName(field, nil)
			out = append(out, origin)
			continue
		}
		if len(path.Segments) == 0 {
			src := sourceForPath(single, sources, path)
			if src == nil {
				return nil, false
			}
			switch src.kind {
			case sourceRelDerived, sourceRelView:
				out = append(out, src.derived...)
			case sourceRelTable:
				// Unexpanded whole-document wildcard from a physical table.
				name := field.Alias
				if name == "" {
					name = "*"
				}
				out = append(out, colOrigin{
					name:     name,
					tableOID: src.oid,
					attrNum:  0,
				})
			default:
				return nil, false
			}
			continue
		}
		origin := c.resolvePathOrigin(single, sources, path)
		origin.name = derivedFieldName(field, path)
		out = append(out, origin)
	}
	return out, true
}

func derivedFieldName(field *sqlast.ResultColumn, path *sqlast.PathExpr) string {
	if field.Alias != "" {
		return field.Alias
	}
	if path != nil && len(path.Segments) > 0 {
		last := path.Segments[len(path.Segments)-1]
		if !last.IsIndex {
			return last.Key
		}
	}
	return ""
}

func sourceForPath(sel *sqlast.SelectStmt, sources []sourceRelation, p *sqlast.PathExpr) *sourceRelation {
	if p == nil || len(sources) == 0 {
		return nil
	}
	srcIdx := p.Source
	if merged := int(p.MergedUsing); merged > 0 && merged < len(sel.From) {
		joinKind := sel.From[merged].Join
		if joinKind == sqlast.JoinFull {
			// FULL JOIN ... USING (col) produces COALESCE(left.col, right.col).
			return nil
		}
		if joinKind == sqlast.JoinRight {
			srcIdx = merged
		}
	}
	if srcIdx < 0 || srcIdx >= len(sources) {
		if len(sources) == 1 {
			srcIdx = 0
		} else {
			return nil
		}
	}
	if sources[srcIdx].kind == sourceRelNone {
		return nil
	}
	return &sources[srcIdx]
}

func (c *rowDescCatalog) resolvePathOrigin(sel *sqlast.SelectStmt, sources []sourceRelation, p *sqlast.PathExpr) colOrigin {
	src := sourceForPath(sel, sources, p)
	if src == nil || len(p.Segments) == 0 {
		return colOrigin{}
	}
	switch src.kind {
	case sourceRelTable:
		var ptrBuf [128]byte
		ptr := p.AppendPointer(ptrBuf[:0])
		if entry, ok := c.lookupTableColumnBytes(src.tableIdx, ptr); ok {
			return colOrigin{
				tableOID:   src.oid,
				attrNum:    entry.attrNum,
				colInfo:    entry.colInfo,
				hasColInfo: entry.hasColInfo,
			}
		}
		if len(p.Segments) == 1 && !p.Segments[0].IsIndex && p.Segments[0].Key == sqlast.DocumentColumn {
			return colOrigin{tableOID: src.oid, attrNum: 0}
		}
	case sourceRelDerived, sourceRelView:
		if len(p.Segments) == 1 && !p.Segments[0].IsIndex {
			key := p.Segments[0].Key
			for i := range src.derived {
				if src.derived[i].name == key {
					return src.derived[i]
				}
			}
			for i := range src.derived {
				if strings.EqualFold(src.derived[i].name, key) {
					return src.derived[i]
				}
			}
		}
	case sourceRelVirtualCatalog:
		if len(p.Segments) == 1 && !p.Segments[0].IsIndex {
			if ct, ok := virtualCatalogColumnType(src.virtualTable, p.Segments[0].Key); ok {
				return colOrigin{
					virtualType:    ct,
					hasVirtualType: true,
				}
			}
		}
	}
	return colOrigin{}
}

// arrayAggOrigin is the array type of an array_agg over a typed column.
func (c *rowDescCatalog) arrayAggOrigin(sel *sqlast.SelectStmt, sources []sourceRelation, field *sqlast.ResultColumn) colOrigin {
	if field.Agg != sqlast.AggArrayAgg || field.Path == nil || len(field.Path.Segments) == 0 {
		return colOrigin{}
	}
	element := column{typ: typeJSON}
	element.applyOrigin(c.resolvePathOrigin(sel, sources, field.Path), false, true)
	array, ok := arrayOf(element.typ)
	return colOrigin{virtualType: array, hasVirtualType: ok}
}
