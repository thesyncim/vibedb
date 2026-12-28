package pgwire

import (
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/memlife"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// The byte budget covers all retained arenas and scratch, including growth
// caused by a short statement with many expressions.
var rowDescParserPool = memlife.NewPool(nil, func(p *sqlast.Parser) bool {
	return p.ResetForReuse(4 * retainedBuffer)
})

// enrichResultColumns populates RowDescription TableOID (pg_class.oid) and
// AttrNum (1-based pg_attribute.attnum, or 0 for whole-row document "*") for
// direct table/view column projections, and — when applyTyped is true — also
// upgrades plain typeJSON projections to native PostgreSQL wire type OIDs.
//
// Computed expressions (arithmetic, aggregates, window functions, literals,
// CASE, scalar functions, CAST, set operations) always keep TableOID = 0 and
// AttrNum = 0 per the PostgreSQL wire specification.
func (s *session) enrichResultColumns(cols []column, sqlText string, applyTyped bool) {
	if s == nil || s.sql == nil || len(cols) == 0 || sqlText == "" {
		return
	}
	parser := rowDescParserPool.Get()
	defer rowDescParserPool.Put(parser)
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, sqlText); err != nil {
		return
	}
	if stmt.Explain {
		return
	}

	var sel *sqlast.SelectStmt
	var dmlTable string
	var mergeStmt *sqlast.MergeStmt
	switch stmt.Kind {
	case sqlast.KindSelect:
		sel = stmt.Select
	case sqlast.KindInsert:
		if stmt.Insert != nil {
			sel = stmt.Insert.Returning
			dmlTable = stmt.Insert.Table
		}
	case sqlast.KindUpdate:
		if stmt.Update != nil {
			sel = stmt.Update.Returning
			dmlTable = stmt.Update.Table
		}
	case sqlast.KindDelete:
		if stmt.Delete != nil {
			sel = stmt.Delete.Returning
			dmlTable = stmt.Delete.Table
		}
	case sqlast.KindMerge:
		if stmt.Merge != nil {
			sel = stmt.Merge.Returning
			dmlTable = stmt.Merge.TargetTable
			mergeStmt = stmt.Merge
		}
	default:
		return
	}
	if sel == nil {
		return
	}

	allowOID := true
	if sel.Set != nil {
		if single := unwrapSingleSelect(sel); single != nil {
			sel = single
		} else if applyTyped && sel.Set.First != nil {
			// Binary set operations (UNION/INTERSECT/EXCEPT) have no single
			// originating table: TableOID and AttrNum MUST stay 0, while
			// vibedb.typed_results may still infer native wire types from the
			// first branch.
			sel = sel.Set.First
			allowOID = false
		} else {
			return
		}
	}
	if sel == nil || len(sel.Columns) == 0 {
		return
	}
	if len(cols) == len(sel.Columns) {
		for i := range sel.Columns {
			// The parser goes back to its pool, and the columns outlive it.
			if name := outputName(&sel.Columns[i]); name != "" && name != cols[i].name {
				cols[i].name = strings.Clone(name)
			}
		}
	}
	// These built-ins return PostgreSQL int4, including calls with no FROM
	// clause. A UNION may widen the output beyond the first branch's type.
	if applyTyped && allowOID && len(cols) == len(sel.Columns) {
		for i := range sel.Columns {
			if sel.Columns[i].Agg == sqlast.AggCount {
				cols[i].typ = typeInt8
				continue
			}
			expr := sel.Columns[i].Scalar
			if expr == nil {
				continue
			}
			if expr.Kind == sqlast.ScalarAggregate && expr.Agg == sqlast.AggCount {
				cols[i].typ = typeInt8
				continue
			}
			if expr.Kind != sqlast.ScalarFunc || len(expr.Whens) != 1 {
				continue
			}
			switch expr.Value.Text {
			case "length", "char_length", "character_length", "octet_length":
				cols[i].typ = typeInt4
			}
		}
	}
	hasPhys := hasPhysicalSource(sel, dmlTable, 0)
	if !hasCandidateColumn(sel) || (!hasPhys && (!applyTyped || !hasEnrichableSource(sel, dmlTable, true, 0))) {
		return
	}

	var cat *rowDescCatalog
	if hasPhys {
		var ok bool
		cat, ok = s.acquireRowDescCatalog()
		if !ok {
			if !applyTyped {
				return
			}
			cat = &rowDescCatalog{session: s}
		}
	} else {
		cat = &rowDescCatalog{session: s}
	}

	if mergeStmt != nil {
		cat.enrichMergeReturning(cols, sel, mergeStmt, allowOID, applyTyped)
		return
	}
	cat.enrichSelect(cols, sel, dmlTable, allowOID, applyTyped)
}

func (col *column) applyOrigin(origin colOrigin, allowOID, applyTyped bool) {
	if allowOID && origin.tableOID != 0 {
		col.tableOID = origin.tableOID
		col.attrNum = origin.attrNum
	}
	if applyTyped && (col.typ == typeJSON || col.typ == typeText) {
		if origin.hasColInfo {
			if ct, ok := nativeColumnTypeForColumn(origin.colInfo); ok {
				if col.typ == typeJSON || ct == typeTimestamp || ct == typeTimestamptz {
					col.typ = ct
				}
			}
		} else if col.typ == typeJSON && origin.hasVirtualType {
			col.typ = origin.virtualType
		}
	}
	if applyTyped && col.typ.oid == oidBPChar && col.bpcharWidth == 0 && origin.hasColInfo {
		if w := parseBPCharWidth(origin.colInfo.SQLType); w > 0 {
			col.bpcharWidth = w
		}
	}
}

func parseBPCharWidth(sqlType string) int32 {
	if len(sqlType) < 9 || !eqFoldASCIIUpper(sqlType[:7], "BPCHAR(") || sqlType[len(sqlType)-1] != ')' {
		return 0
	}
	n, err := strconv.Atoi(sqlType[7 : len(sqlType)-1])
	if err != nil || n <= 0 {
		return 0
	}
	return int32(n)
}

func (c *rowDescCatalog) enrichSelect(cols []column, sel *sqlast.SelectStmt, dmlTable string, allowOID, applyTyped bool) {
	var sourcesInline [4]sourceRelation
	sources, ok := c.buildSources(sourcesInline[:0], sel, dmlTable, 0)
	if !ok {
		return
	}

	hasWildcard := false
	for i := range sel.Columns {
		if p, ok := directFieldPath(&sel.Columns[i]); ok && len(p.Segments) == 0 {
			hasWildcard = true
			break
		}
	}

	// Fast path: no wildcards -> 1:1 correspondence between sel.Columns and cols.
	if !hasWildcard {
		if len(sel.Columns) != len(cols) {
			return
		}
		for i := range sel.Columns {
			p, ok := directFieldPath(&sel.Columns[i])
			if !ok {
				cols[i].applyOrigin(c.arrayAggOrigin(sel, sources, &sel.Columns[i]), false, applyTyped)
				continue
			}
			cols[i].applyOrigin(c.resolvePathOrigin(sel, sources, p), allowOID, applyTyped)
		}
		return
	}

	// Check whether every wildcard stayed an unexpanded whole-document column
	// (explicit "$doc", a nested declaration or a schemaless table).
	if len(sel.Columns) == len(cols) {
		allUnexpanded := true
		for i := range sel.Columns {
			p, ok := directFieldPath(&sel.Columns[i])
			if !ok || len(p.Segments) != 0 {
				continue
			}
			name := cols[i].name
			if name != "*" && !strings.HasSuffix(name, ".*") && sel.Columns[i].Alias == "" {
				allUnexpanded = false
				break
			}
		}
		if allUnexpanded {
			for i := range sel.Columns {
				p, ok := directFieldPath(&sel.Columns[i])
				if !ok {
					continue
				}
				if len(p.Segments) == 0 {
					if src := sourceForPath(sel, sources, p); src != nil &&
						(src.kind == sourceRelTable || src.kind == sourceRelView) {
						cols[i].applyOrigin(colOrigin{tableOID: src.oid, attrNum: 0}, allowOID, false)
					}
					continue
				}
				cols[i].applyOrigin(c.resolvePathOrigin(sel, sources, p), allowOID, applyTyped)
			}
			return
		}
	}

	// Expanded wildcard path: align views, derived subqueries, and expanded
	// table wildcards against cols.
	expanded := make([]colOrigin, 0, len(cols))
	aligned := true
	for i := range sel.Columns {
		p, ok := directFieldPath(&sel.Columns[i])
		if !ok {
			expanded = append(expanded, colOrigin{})
			continue
		}
		if len(p.Segments) != 0 {
			expanded = append(expanded, c.resolvePathOrigin(sel, sources, p))
			continue
		}
		src := sourceForPath(sel, sources, p)
		if src == nil {
			aligned = false
			break
		}
		switch src.kind {
		case sourceRelDerived, sourceRelView:
			expanded = append(expanded, src.derived...)
		case sourceRelTable:
			if len(sel.Columns) == 1 {
				// Single expanded table wildcard: match each output column name
				// directly against src.table.
				var ptrBuf [128]byte
				for k := range cols {
					if cols[k].name == "" || cols[k].name == "*" || strings.HasSuffix(cols[k].name, ".*") {
						expanded = append(expanded, colOrigin{tableOID: src.oid, attrNum: 0})
						continue
					}
					ptr := appendColumnPointer(ptrBuf[:0], cols[k].name)
					if entry, ok := c.lookupTableColumnBytes(src.tableIdx, ptr); ok {
						expanded = append(expanded, colOrigin{
							tableOID:   src.oid,
							attrNum:    entry.attrNum,
							colInfo:    entry.colInfo,
							hasColInfo: entry.hasColInfo,
						})
					} else {
						expanded = append(expanded, colOrigin{})
					}
				}
			} else if src.tableIdx >= 0 && src.tableIdx < len(c.tables) && len(c.tables[src.tableIdx].Columns) > 0 {
				var ptrBuf [128]byte
				for _, tcol := range c.tables[src.tableIdx].Columns {
					name := strings.TrimPrefix(tcol.Path, "/")
					ptr := appendColumnPointer(ptrBuf[:0], name)
					if entry, ok := c.lookupTableColumnBytes(src.tableIdx, ptr); ok {
						expanded = append(expanded, colOrigin{
							tableOID:   src.oid,
							attrNum:    entry.attrNum,
							colInfo:    entry.colInfo,
							hasColInfo: entry.hasColInfo,
						})
					} else {
						expanded = append(expanded, colOrigin{})
					}
				}
			} else {
				// Mixed wildcard (e.g. physical table * alongside a derived/view *):
				// the physical table wildcard emits one whole-document column.
				expanded = append(expanded, colOrigin{tableOID: src.oid, attrNum: 0})
			}
		case sourceRelVirtualCatalog:
			if len(sel.Columns) == 1 {
				for k := range cols {
					if ct, ok := virtualCatalogColumnType(src.virtualTable, cols[k].name); ok {
						expanded = append(expanded, colOrigin{virtualType: ct, hasVirtualType: true})
					} else {
						expanded = append(expanded, colOrigin{})
					}
				}
			} else {
				expanded = append(expanded, colOrigin{})
			}
		default:
			aligned = false
		}
		if !aligned {
			break
		}
	}
	if aligned && len(expanded) == len(cols) {
		for i := range cols {
			cols[i].applyOrigin(expanded[i], allowOID, applyTyped)
		}
		return
	}

	// Fallback for an expanded single wildcard whose exact width could not be
	// predicted statically: resolve each column name uniquely across table sources.
	if len(sel.Columns) != 1 {
		return
	}
	var ptrBuf [128]byte
	for i := range cols {
		name := cols[i].name
		if name == "" || name == "*" || strings.HasSuffix(name, ".*") {
			continue
		}
		ptr := appendColumnPointer(ptrBuf[:0], name)
		var matched colOrigin
		found := 0
		for si := range sources {
			if sources[si].kind != sourceRelTable {
				continue
			}
			if entry, ok := c.lookupTableColumnBytes(sources[si].tableIdx, ptr); ok {
				if found == 0 {
					matched = colOrigin{
						tableOID:   sources[si].oid,
						attrNum:    entry.attrNum,
						colInfo:    entry.colInfo,
						hasColInfo: entry.hasColInfo,
					}
					found = 1
				} else {
					found = 2 // ambiguous across joined tables
					break
				}
			}
		}
		if found == 1 {
			cols[i].applyOrigin(matched, allowOID, applyTyped)
		}
	}
}

func (c *rowDescCatalog) enrichMergeReturning(cols []column, sel *sqlast.SelectStmt, merge *sqlast.MergeStmt, allowOID, applyTyped bool) {
	if len(sel.Columns) != len(cols) {
		return
	}
	targetIdx, hasTarget := c.findTable(merge.TargetTable)
	var targetOID uint32
	if hasTarget {
		targetOID = c.tableOID(targetIdx)
	}
	sourceIdx, hasSource := -1, false
	var sourceOID uint32
	if merge.SourceTable != "" {
		sourceIdx, hasSource = c.findTable(merge.SourceTable)
		if hasSource {
			sourceOID = c.tableOID(sourceIdx)
		}
	}
	if !hasTarget && !hasSource {
		return
	}
	targetQual := merge.TargetTable
	if merge.TargetAlias != "" {
		targetQual = merge.TargetAlias
	}
	sourceQual := merge.SourceTable
	if merge.SourceAlias != "" {
		sourceQual = merge.SourceAlias
	}

	var ptrBuf [128]byte
	for i := range sel.Columns {
		p, ok := directFieldPath(&sel.Columns[i])
		if !ok {
			continue
		}
		if len(p.Segments) == 0 {
			if hasTarget {
				cols[i].applyOrigin(colOrigin{tableOID: targetOID, attrNum: 0}, allowOID, false)
			}
			continue
		}
		var tblIdx int
		var tblOID uint32
		var colName string
		switch len(p.Segments) {
		case 1:
			if p.Segments[0].IsIndex || !hasTarget {
				continue
			}
			tblIdx, tblOID, colName = targetIdx, targetOID, p.Segments[0].Key
		case 2:
			if p.Segments[0].IsIndex || p.Segments[1].IsIndex {
				continue
			}
			qual := p.Segments[0].Key
			switch {
			case hasTarget && strings.EqualFold(qual, targetQual):
				tblIdx, tblOID, colName = targetIdx, targetOID, p.Segments[1].Key
			case hasSource && sourceQual != "" && strings.EqualFold(qual, sourceQual):
				tblIdx, tblOID, colName = sourceIdx, sourceOID, p.Segments[1].Key
			default:
				continue
			}
		default:
			continue
		}
		ptr := appendColumnPointer(ptrBuf[:0], colName)
		if entry, ok := c.lookupTableColumnBytes(tblIdx, ptr); ok {
			cols[i].applyOrigin(colOrigin{
				tableOID:   tblOID,
				attrNum:    entry.attrNum,
				colInfo:    entry.colInfo,
				hasColInfo: entry.hasColInfo,
			}, allowOID, applyTyped)
		}
	}
}
