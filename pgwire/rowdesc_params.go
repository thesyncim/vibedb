package pgwire

import sqlast "github.com/thesyncim/vibedb-ext/sql"

// inferColumnParamOIDs inspects a lowered prepared statement and populates
// p.colParamOIDs (for specialized typed columns and BOOL columns so Describe
// advertises JSONB/UUID/BYTEA/DATE/TIME/TIMESTAMP/TIMESTAMPTZ/NUMERIC/BOOL)
// and p.dmlValueParams (so INSERT/UPDATE/ON CONFLICT column assignments accept
// JSON object/array parameters in both text and binary wire formats).
func (s *session) inferColumnParamOIDs(p *prepared, sqlText string) {
	if s == nil || s.sql == nil || p == nil || p.wireParams == 0 || sqlText == "" {
		return
	}
	parser := rowDescParserPool.Get()
	defer rowDescParserPool.Put(parser)
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, sqlText); err != nil {
		return
	}
	needsPhysicalCatalog := true
	if stmt.Kind == sqlast.KindSelect && stmt.Select != nil {
		if single := unwrapSingleSelect(stmt.Select); single != nil && !hasPhysicalSource(single, "", 0) {
			needsPhysicalCatalog = false
		}
	}
	var cat *rowDescCatalog
	if needsPhysicalCatalog {
		cat, _ = s.acquireRowDescCatalog()
	}
	if cat == nil {
		cat = &rowDescCatalog{session: s}
	}

	var (
		colOIDs []int32
		dmlVals []bool
	)
	record := func(occurrence int, oid int32, dmlValue bool) {
		wire := occurrence
		if p.paramOrder != nil {
			if occurrence < 0 || occurrence >= len(p.paramOrder) {
				return
			}
			wire = p.paramOrder[occurrence] - 1
		}
		if wire < 0 || wire >= p.wireParams {
			return
		}
		if dmlValue {
			if dmlVals == nil {
				dmlVals = make([]bool, p.wireParams)
			}
			dmlVals[wire] = true
		}
		if oid != 0 {
			if colOIDs == nil {
				colOIDs = make([]int32, p.wireParams)
			}
			if colOIDs[wire] == 0 {
				colOIDs[wire] = oid
			} else if colOIDs[wire] != oid {
				colOIDs[wire] = -1
			}
		}
	}

	cat.walkStatementForParamOIDs(&stmt, record)

	if colOIDs != nil {
		any := false
		for i := range colOIDs {
			if colOIDs[i] < 0 {
				colOIDs[i] = 0
			} else if colOIDs[i] > 0 {
				any = true
			}
		}
		if any {
			p.colParamOIDs = colOIDs
		}
	}
	if dmlVals != nil {
		p.dmlValueParams = dmlVals
	}
}

func (c *rowDescCatalog) assignedColumnOID(table int, name string) int32 {
	if table < 0 || name == "" {
		return 0
	}
	var buf [128]byte
	entry, found := c.lookupTableColumnBytes(table, appendColumnPointer(buf[:0], name))
	if !found || !entry.hasColInfo {
		return 0
	}
	return inferredColumnParamOID(entry.colInfo, true)
}

func (c *rowDescCatalog) walkAssignmentsForParamOIDs(table int, assignments []sqlast.UpdateAssignment, record func(int, int32, bool)) {
	for i := range assignments {
		a := &assignments[i]
		oid := c.assignedColumnOID(table, a.Column)
		if a.Value.Kind == sqlast.OperandParam {
			record(a.Value.Ordinal, oid, true)
		}
		if a.Expr != nil {
			walkDMLAssignedScalar(a.Expr, oid, record)
		}
	}
}

func (c *rowDescCatalog) walkStatementForParamOIDs(stmt *sqlast.Statement, record func(int, int32, bool)) {
	switch stmt.Kind {
	case sqlast.KindInsert:
		ins := stmt.Insert
		if ins == nil {
			return
		}
		table, found := c.findTable(ins.Table)
		if len(ins.Columns) > 0 {
			for ri := range ins.Rows {
				row := &ins.Rows[ri]
				for ci, op := range row.Values {
					if ci >= len(ins.Columns) || ins.Columns[ci] == nil || len(ins.Columns[ci].Segments) != 1 || ins.Columns[ci].Segments[0].IsIndex {
						continue
					}
					oid := c.assignedColumnOID(table, ins.Columns[ci].Segments[0].Key)
					if op.Kind == sqlast.OperandParam {
						record(op.Ordinal, oid, true)
					} else if ci < len(row.Exprs) && row.Exprs[ci] != nil {
						walkDMLAssignedScalar(row.Exprs[ci], oid, record)
					}
				}
			}
		}
		if upd := ins.OnConflictUpdate; upd != nil {
			c.walkAssignmentsForParamOIDs(table, upd.Assignments, record)
			if upd.Where != nil && found {
				src := []sourceRelation{{kind: sourceRelTable, oid: c.tableOID(table), tableIdx: table}}
				c.walkExprForParamOIDs(nil, src, upd.Where, record, 0)
			}
		}
		if src := ins.Source; src != nil {
			c.walkSelectForParamOIDs(src, shiftParamOIDRecord(src.ParamBase, record), 0)
		}
	case sqlast.KindUpdate:
		upd := stmt.Update
		if upd == nil {
			return
		}
		table, _ := c.findTable(upd.Table)
		c.walkAssignmentsForParamOIDs(table, upd.Assignments, record)
		if filter := upd.Filter; filter != nil {
			c.walkSelectForParamOIDs(filter, shiftParamOIDRecord(filter.ParamBase, record), 0)
		}
	case sqlast.KindDelete:
		if del := stmt.Delete; del != nil && del.Filter != nil {
			c.walkSelectForParamOIDs(del.Filter, shiftParamOIDRecord(del.Filter.ParamBase, record), 0)
		}
	case sqlast.KindSelect:
		if hasMutationCTE(stmt.Select) {
			c.walkMutationCTEParamOIDs(stmt.Select, record)
		} else {
			c.walkSelectForParamOIDs(stmt.Select, record, 0)
		}
	}
}

// Mutation CTEs are parsed separately. Their ordinals start at zero, while
// SELECT ordinals already account for earlier non-mutating CTEs.
func (c *rowDescCatalog) walkMutationCTEParamOIDs(sel *sqlast.SelectStmt, record func(int, int32, bool)) {
	var mutationParams, queryParams int
	for i := range sel.With.CTEs {
		cte := &sel.With.CTEs[i]
		if cte.MutationSQL != "" {
			var parser sqlast.Parser
			var stmt sqlast.Statement
			if err := parser.ParseStatement(&stmt, cte.MutationSQL); err != nil {
				return
			}
			c.walkStatementForParamOIDs(&stmt, shiftParamOIDRecord(mutationParams+queryParams, record))
			mutationParams += stmt.Params()
		} else if q := cte.Query; q != nil {
			c.walkSelectForParamOIDs(q, shiftParamOIDRecord(mutationParams+q.ParamBase, record), 1)
			queryParams += q.Params
		}
	}
	c.walkSelectBodyForParamOIDs(sel, shiftParamOIDRecord(mutationParams, record), 0)
}

func walkDMLAssignedScalar(expr *sqlast.ScalarExpr, colOID int32, record func(int, int32, bool)) {
	if expr == nil {
		return
	}
	switch expr.Kind {
	case sqlast.ScalarLiteral:
		if expr.Value.Kind == sqlast.OperandParam {
			record(expr.Value.Ordinal, colOID, true)
		}
	case sqlast.ScalarCast:
		if expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral && expr.Left.Value.Kind == sqlast.OperandParam {
			record(expr.Left.Value.Ordinal, colOID, true)
		}
	}
}

func shiftParamOIDRecord(base int, record func(int, int32, bool)) func(int, int32, bool) {
	if base == 0 {
		return record
	}
	return func(occurrence int, oid int32, dmlValue bool) {
		record(base+occurrence, oid, dmlValue)
	}
}

func (c *rowDescCatalog) walkSelectForParamOIDs(sel *sqlast.SelectStmt, record func(int, int32, bool), depth int) {
	if sel == nil || depth > maxRowDescSubqueryDepth {
		return
	}
	if sel.With != nil {
		for i := range sel.With.CTEs {
			if q := sel.With.CTEs[i].Query; q != nil {
				c.walkSelectForParamOIDs(q, shiftParamOIDRecord(q.ParamBase, record), depth+1)
			}
		}
	}
	c.walkSelectBodyForParamOIDs(sel, record, depth)
}

func (c *rowDescCatalog) walkSelectBodyForParamOIDs(sel *sqlast.SelectStmt, record func(int, int32, bool), depth int) {
	if sel == nil || depth > maxRowDescSubqueryDepth {
		return
	}
	if sel.Set != nil && sel.Set.Root != nil {
		c.walkSetExprForParamOIDs(sel.Set.Root, record, depth+1)
		return
	}
	var sourcesInline [4]sourceRelation
	sources, _ := c.buildSources(sourcesInline[:0], sel, "", depth)
	for i := range sel.From {
		ref := &sel.From[i]
		if ref.Kind == sqlast.RelationDerived && ref.Query != nil {
			c.walkSelectForParamOIDs(ref.Query, shiftParamOIDRecord(ref.Query.ParamBase, record), depth+1)
		}
		if ref.On != nil && ref.On.Expr != nil {
			c.walkExprForParamOIDs(sel, sources, ref.On.Expr, record, depth+1)
		}
	}
	if sel.Where != nil {
		c.walkExprForParamOIDs(sel, sources, sel.Where, record, depth+1)
	}
	if sel.Having != nil {
		c.walkExprForParamOIDs(sel, sources, sel.Having, record, depth+1)
	}
	for i := range sel.Columns {
		c.walkScalarForParamOIDs(sel, sources, sel.Columns[i].Scalar, record, depth+1)
	}
	for i := range sel.OrderBy {
		c.walkScalarForParamOIDs(sel, sources, sel.OrderBy[i].Scalar, record, depth+1)
	}
}

// isBareParam reports whether expr is exactly one parameter placeholder.
func isBareParam(expr *sqlast.ScalarExpr) bool {
	return expr != nil && expr.Kind == sqlast.ScalarLiteral &&
		expr.Value.Kind == sqlast.OperandParam
}

// builtinTextArgument reports whether argument arg of a call to the named
// built-in with argc arguments has PostgreSQL type text. A bare parameter in
// such a position is text: PostgreSQL resolves it from the function's
// signature, and no overload of these functions accepts a number there.
func builtinTextArgument(name string, arg, argc int) bool {
	switch name {
	case "upper", "lower", "initcap", "length", "char_length", "character_length",
		"octet_length", "md5", "ascii", "reverse", "ltrim", "rtrim", "trim", "btrim",
		"pg_input_is_valid", "starts_with", "strpos", "translate", "replace", "string_to_array",
		"regexp_like", "regexp_match", "regexp_matches", "regexp_split_to_array",
		"unaccent", "immutable_unaccent", "similar_to_escape", "pg_get_serial_sequence",
		"similarity", "word_similarity", "strict_word_similarity",
		"soundex", "metaphone", "dmetaphone", "dmetaphone_alt", "difference",
		"quote_literal", "quote_ident", "quote_nullable", "bit_length":
		return true
	case "regexp_count":
		return arg < 2 || arg == 3
	case "regexp_substr":
		return arg < 2 || arg == 4
	case "regexp_replace":
		return arg < 3 || (argc == 4 && arg == 3) || arg == 5
	case "left", "right", "repeat", "substring", "substr", "date_trunc",
		"current_setting", "parse_ident", "nextval", "currval", "setval":
		return arg == 0
	case "split_part", "set_config", "levenshtein", "levenshtein_less_equal":
		return arg < 2
	case "lpad", "rpad":
		return arg != 1
	case "array_to_string", "json_extract_path", "jsonb_extract_path",
		"json_extract_path_text", "jsonb_extract_path_text":
		return arg >= 1
	case "to_tsvector", "to_tsquery", "plainto_tsquery", "phraseto_tsquery",
		"websearch_to_tsquery":
		// The one-argument form takes the document or query text; the
		// two-argument form takes the configuration first.
		return arg == argc-1
	}
	return false
}

// builtinReturnsText reports whether the named built-in returns text, so a
// bare parameter compared with its result is text as well.
func builtinReturnsText(name string) bool {
	switch name {
	case "upper", "lower", "initcap", "md5", "reverse", "ltrim", "rtrim", "trim",
		"btrim", "translate", "replace", "left", "right", "repeat", "substring",
		"substr", "split_part", "lpad", "rpad", "array_to_string", "unaccent",
		"immutable_unaccent", "similar_to_escape", "chr", "jsonb_pretty", "ts_headline",
		"json_extract_path_text", "jsonb_extract_path_text",
		"current_setting", "set_config", "version", "current_database", "getdatabaseencoding",
		"current_schema", "current_user", "session_user", "current_role", "current_catalog",
		"soundex", "metaphone", "dmetaphone", "dmetaphone_alt", "concat",
		"concat_ws", "regexp_replace", "regexp_substr", "quote_literal",
		"quote_ident", "quote_nullable", "to_char", "format":
		return true
	}
	return false
}

// walkScalarForParamOIDs records text for bare parameters that a computed
// scalar passes to a text argument of a built-in function, and descends into
// nested scalars, predicates, and subqueries.
func (c *rowDescCatalog) walkScalarForParamOIDs(
	sel *sqlast.SelectStmt,
	sources []sourceRelation,
	expr *sqlast.ScalarExpr,
	record func(int, int32, bool),
	depth int,
) {
	if expr == nil || depth > maxRowDescSubqueryDepth*4 {
		return
	}
	switch expr.Kind {
	case sqlast.ScalarFunc:
		for i := range expr.Whens {
			arg := expr.Whens[i].Result
			if isBareParam(arg) {
				if builtinTextArgument(expr.Value.Text, i, len(expr.Whens)) {
					record(arg.Value.Ordinal, oidText, false)
				}
				continue
			}
			c.walkScalarForParamOIDs(sel, sources, arg, record, depth+1)
		}
		return
	case sqlast.ScalarPredicate:
		c.walkExprForParamOIDs(sel, sources, expr.Predicate(), record, depth+1)
		return
	case sqlast.ScalarSubquery:
		if sub := expr.Subquery(); sub != nil {
			c.walkSelectForParamOIDs(sub, shiftParamOIDRecord(sub.ParamBase, record), depth+1)
		}
		return
	case sqlast.ScalarCase:
		for i := range expr.Whens {
			c.walkExprForParamOIDs(sel, sources, expr.Whens[i].Predicate, record, depth+1)
			c.walkScalarForParamOIDs(sel, sources, expr.Whens[i].Match, record, depth+1)
			c.walkScalarForParamOIDs(sel, sources, expr.Whens[i].Result, record, depth+1)
		}
	}
	c.walkScalarForParamOIDs(sel, sources, expr.Left, record, depth+1)
	c.walkScalarForParamOIDs(sel, sources, expr.Right, record, depth+1)
	c.walkScalarForParamOIDs(sel, sources, expr.Else, record, depth+1)
}

// scalarIsText reports whether a computed comparison operand is known to be
// text without consulting a bound value.
func (c *rowDescCatalog) scalarIsText(sel *sqlast.SelectStmt, sources []sourceRelation, expr *sqlast.ScalarExpr) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.ScalarCast:
		// JSON ->> lowers to a text cast. Resolve the other
		// operand before Bind can interpret "true" or "42" as JSON.
		return expr.Cast == sqlast.ScalarCastText
	case sqlast.ScalarFunc:
		return builtinReturnsText(expr.Value.Text)
	case sqlast.ScalarPath:
		return c.resolvePredicatePathOID(sel, sources, expr.Path) == oidText
	}
	return false
}

func (c *rowDescCatalog) walkSetExprForParamOIDs(node *sqlast.SetExpr, record func(int, int32, bool), depth int) {
	if node == nil || depth > maxRowDescSubqueryDepth {
		return
	}
	switch node.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		if node.Select != nil {
			c.walkSelectForParamOIDs(node.Select, shiftParamOIDRecord(node.Select.ParamBase, record), depth+1)
		}
	case sqlast.SetGroupExpr:
		c.walkSetExprForParamOIDs(node.Child, record, depth+1)
	case sqlast.SetBinaryExpr:
		c.walkSetExprForParamOIDs(node.Left, record, depth+1)
		c.walkSetExprForParamOIDs(node.Right, record, depth+1)
	}
}

func (c *rowDescCatalog) resolvePredicatePathOID(sel *sqlast.SelectStmt, sources []sourceRelation, p *sqlast.PathExpr) int32 {
	if p == nil || len(sources) == 0 {
		return 0
	}
	var origin colOrigin
	if sel != nil {
		origin = c.resolvePathOrigin(sel, sources, p)
	} else if len(sources) == 1 && sources[0].kind == sourceRelTable && len(p.Segments) > 0 {
		var ptrBuf [128]byte
		ptr := p.AppendPointer(ptrBuf[:0])
		if entry, ok := c.lookupTableColumnBytes(sources[0].tableIdx, ptr); ok && entry.hasColInfo {
			origin = colOrigin{colInfo: entry.colInfo, hasColInfo: true}
		}
	}
	if origin.hasColInfo {
		return inferredColumnParamOID(origin.colInfo, false)
	}
	if origin.hasVirtualType && origin.virtualType.oid == oidBool {
		return oidBool
	}
	return 0
}

func (c *rowDescCatalog) walkExprForParamOIDs(
	sel *sqlast.SelectStmt,
	sources []sourceRelation,
	expr *sqlast.Expr,
	record func(int, int32, bool),
	depth int,
) {
	if expr == nil || depth > maxRowDescSubqueryDepth*4 {
		return
	}
	if expr.Subquery != nil {
		c.walkSelectForParamOIDs(expr.Subquery, shiftParamOIDRecord(expr.Subquery.ParamBase, record), depth+1)
	}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range expr.Kids {
			c.walkExprForParamOIDs(sel, sources, kid, record, depth+1)
		}
	case sqlast.ExprCompare, sqlast.ExprScalarCompare:
		if expr.Path != nil && expr.Value.Kind == sqlast.OperandParam {
			if oid := c.resolvePredicatePathOID(sel, sources, expr.Path); oid != 0 {
				record(expr.Value.Ordinal, oid, false)
			}
		} else if expr.ScalarLeft != nil && expr.ScalarRight != nil {
			for _, pair := range [2][2]*sqlast.ScalarExpr{{expr.ScalarLeft, expr.ScalarRight}, {expr.ScalarRight, expr.ScalarLeft}} {
				if !isBareParam(pair[1]) {
					continue
				}
				if pair[0].Kind == sqlast.ScalarPath {
					if oid := c.resolvePredicatePathOID(sel, sources, pair[0].Path); oid != 0 {
						record(pair[1].Value.Ordinal, oid, false)
					}
				} else if c.scalarIsText(sel, sources, pair[0]) {
					record(pair[1].Value.Ordinal, oidText, false)
				}
				break
			}
		}
		c.walkScalarForParamOIDs(sel, sources, expr.ScalarLeft, record, depth+1)
		c.walkScalarForParamOIDs(sel, sources, expr.ScalarRight, record, depth+1)
	case sqlast.ExprLike, sqlast.ExprRegex:
		// A pattern is text whatever it spells.
		if expr.Value.Kind == sqlast.OperandParam {
			record(expr.Value.Ordinal, oidText, false)
		}
		c.walkScalarForParamOIDs(sel, sources, expr.ScalarLeft, record, depth+1)
	case sqlast.ExprIn, sqlast.ExprBetween:
		var oid int32
		if expr.Path != nil {
			oid = c.resolvePredicatePathOID(sel, sources, expr.Path)
		} else if expr.ScalarLeft != nil {
			if expr.ScalarLeft.Kind == sqlast.ScalarPath {
				oid = c.resolvePredicatePathOID(sel, sources, expr.ScalarLeft.Path)
			} else if c.scalarIsText(sel, sources, expr.ScalarLeft) {
				oid = oidText
			}
		}
		if oid != 0 {
			for _, op := range expr.List {
				if op.Kind == sqlast.OperandParam {
					record(op.Ordinal, oid, false)
				}
			}
		}
	}
}
