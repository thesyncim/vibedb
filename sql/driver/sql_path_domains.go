package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// proveSQLPathComparisonDomains authenticates the one optimization that may
// prune a runtime-typed decorrelated equality: both physical columns must have
// the same single declared live scalar domain. The query retains only that
// tiny proof, never catalog/schema pointers or this resolver closure.
func (c *conn) proveSQLPathComparisonDomains(
	ctx context.Context,
	source string,
	tree *sqlast.SelectStmt,
	statement *query.Statement,
) error {
	if c == nil || (c.db == nil && c.temps == nil) || statement == nil {
		return nil
	}
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}
	resolve := func(
		collection, pointer string,
	) query.SQLPathDomain {
		return c.resolveDeclaredSQLPathDomain(collection, pointer)
	}
	if err := validateDeclaredSQLPathComparisonDomains(source, tree, resolve); err != nil {
		return err
	}
	statement.ProveSQLPathComparisonDomains(resolve)
	return nil
}

func (c *conn) validateSQLPathComparisonDomains(
	ctx context.Context,
	source string,
	tree *sqlast.SelectStmt,
) error {
	if c == nil || (c.db == nil && c.temps == nil) || tree == nil {
		return nil
	}
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}
	return validateDeclaredSQLPathComparisonDomains(
		source, tree, c.resolveDeclaredSQLPathDomain,
	)
}

// resolveDeclaredSQLPathDomain requires the database read lock. Keeping the
// transaction-incarnation rule in one resolver makes SELECT and DML analysis
// use the exact same catalog snapshot as their later execution.
func (c *conn) resolveDeclaredSQLPathDomain(
	collection, pointer string,
) query.SQLPathDomain {
	if tbl := c.lookupTempTable(collection); tbl != nil {
		return declaredSQLPathDomain(tbl.meta, pointer)
	}
	if _, explicit := stripPGTempPrefix(collection); explicit || c.db == nil {
		return query.SQLPathDomainUnknown
	}
	var relation *table
	if c.tx != nil {
		if layout, exists := c.tx.tableLayoutAtBegin(collection); exists {
			relation = layout.incarnation
		}
	}
	if relation == nil {
		relation = c.db.tables[collection]
	}
	if relation == nil {
		return query.SQLPathDomainUnknown
	}
	return declaredSQLPathDomain(relation.meta, pointer)
}

// validateDeclaredSQLPathComparisonDomains is PostgreSQL's analysis-time lane:
// when both authored operands name physical columns with single declared live
// domains, the catalog can resolve the operator without reading a row. This is
// what makes an incompatible query fail on an empty table and before LIMIT 0.
// ANY, unions, derived outputs, and correlations deliberately remain on the
// complete runtime scan rather than accepting a guess as a type proof.
func validateDeclaredSQLPathComparisonDomains(
	source string,
	statement *sqlast.SelectStmt,
	resolve func(collection, pointer string) query.SQLPathDomain,
) error {
	if statement == nil || resolve == nil {
		return nil
	}
	validate := func(expr *sqlast.Expr) error {
		return walkDeclaredSQLPathComparisons(expr, func(comparison *sqlast.Expr) error {
			left := declaredPathDomain(statement, comparison.Path, resolve)
			right := declaredPathDomain(statement, comparison.RightPath, resolve)
			if left == query.SQLPathDomainUnknown || right == query.SQLPathDomainUnknown ||
				left == right {
				return nil
			}
			position := comparison.Value.Pos
			if position == 0 {
				position = comparison.Pos
			}
			return sqlast.NewUndefinedComparisonOperatorError(
				source, position, sqlPathDomainName(left),
				comparison.Op.String(), sqlPathDomainName(right),
			)
		})
	}
	// transformSelectStmt resolves FROM/JOIN expressions first, then target
	// entries, WHERE/HAVING, and finally sort expressions. Preserve that order
	// so two independent 42883 candidates choose the same authored operator as
	// PostgreSQL rather than whichever walk was most convenient here.
	for i := range statement.From {
		if statement.From[i].On != nil {
			if err := validate(statement.From[i].On.Expr); err != nil {
				return err
			}
		}
	}
	for i := range statement.Columns {
		if err := walkDeclaredSQLScalarPathComparisons(
			statement.Columns[i].Scalar,
			func(comparison *sqlast.Expr) error { return validate(comparison) },
		); err != nil {
			return err
		}
	}
	if err := validate(statement.Where); err != nil {
		return err
	}
	if err := validate(statement.Having); err != nil {
		return err
	}
	for i := range statement.OrderBy {
		if err := walkDeclaredSQLScalarPathComparisons(
			statement.OrderBy[i].Scalar,
			func(comparison *sqlast.Expr) error { return validate(comparison) },
		); err != nil {
			return err
		}
	}
	return nil
}

func walkDeclaredSQLScalarPathComparisons(
	expr *sqlast.ScalarExpr,
	visit func(*sqlast.Expr) error,
) error {
	if expr == nil {
		return nil
	}
	if comparison := sqlast.NullSafePathComparison(expr); comparison != nil {
		if err := visit(comparison); err != nil {
			return err
		}
	}
	if err := walkDeclaredSQLScalarPathComparisons(expr.Left, visit); err != nil {
		return err
	}
	if err := walkDeclaredSQLScalarPathComparisons(expr.Right, visit); err != nil {
		return err
	}
	for i := range expr.Whens {
		arm := &expr.Whens[i]
		if err := walkDeclaredSQLPathComparisons(arm.Predicate, visit); err != nil {
			return err
		}
		if err := walkDeclaredSQLScalarPathComparisons(arm.Match, visit); err != nil {
			return err
		}
		if err := walkDeclaredSQLScalarPathComparisons(arm.Result, visit); err != nil {
			return err
		}
	}
	return walkDeclaredSQLScalarPathComparisons(expr.Else, visit)
}

func walkDeclaredSQLPathComparisons(
	expr *sqlast.Expr,
	visit func(*sqlast.Expr) error,
) error {
	if expr == nil {
		return nil
	}
	if expr.Kind == sqlast.ExprCompare && expr.RightPath != nil {
		if err := visit(expr); err != nil {
			return err
		}
	}
	for _, child := range expr.Kids {
		if err := walkDeclaredSQLPathComparisons(child, visit); err != nil {
			return err
		}
	}
	if err := walkDeclaredSQLScalarPathComparisons(expr.ScalarLeft, visit); err != nil {
		return err
	}
	if err := walkDeclaredSQLScalarPathComparisons(expr.ScalarRight, visit); err != nil {
		return err
	}
	return nil
}

func declaredPathDomain(
	statement *sqlast.SelectStmt,
	path *sqlast.PathExpr,
	resolve func(collection, pointer string) query.SQLPathDomain,
) query.SQLPathDomain {
	if statement == nil || path == nil || path.Source < 0 ||
		path.Source >= len(statement.From) {
		return query.SQLPathDomainUnknown
	}
	relation := &statement.From[path.Source]
	if relation.Kind != sqlast.RelationTable || relation.Name == "" {
		return query.SQLPathDomainUnknown
	}
	return resolve(relation.Name, string(path.AppendPointer(nil)))
}

func sqlPathDomainName(domain query.SQLPathDomain) string {
	switch domain {
	case query.SQLPathDomainBoolean:
		return "boolean"
	case query.SQLPathDomainNumeric:
		return "numeric"
	case query.SQLPathDomainText:
		return "text"
	default:
		return "unknown"
	}
}

func declaredSQLPathDomain(meta *tableMeta, pointer string) query.SQLPathDomain {
	if meta == nil || meta.Schema == nil {
		return query.SQLPathDomainUnknown
	}
	for i := range meta.Schema.Fields {
		field := &meta.Schema.Fields[i]
		if field.Path != pointer {
			continue
		}
		types := store.SchemaType(field.Types) &^ store.SchemaNull
		switch {
		case types == store.SchemaBool:
			return query.SQLPathDomainBoolean
		case types != 0 && types&^(store.SchemaNumber|store.SchemaInteger) == 0:
			return query.SQLPathDomainNumeric
		case types == store.SchemaString:
			return query.SQLPathDomainText
		default:
			return query.SQLPathDomainUnknown
		}
	}
	return query.SQLPathDomainUnknown
}

// ValidateSQLPathComparisonDomains applies the driver's analysis-time operator
// resolution to a complete parsed SELECT graph. Adapters provide domains from
// their pinned, authenticated schema catalog; unknown domains remain runtime
// checks. The resolver and catalog are never retained by this function.
func ValidateSQLPathComparisonDomains(source string, statement *sqlast.SelectStmt, resolve func(collection, pointer string) query.SQLPathDomain) error {
	return sqlast.WalkSelectStatements(statement, func(s *sqlast.SelectStmt) error {
		if s.Set != nil {
			return nil
		}
		return validateDeclaredSQLPathComparisonDomains(source, s, resolve)
	})
}

func (c *conn) declaredTimestampColumnKind(collection, pointer string) sqlast.TimestampTypeKind {
	field := c.declaredSchemaField(collection, pointer)
	if field == nil {
		return sqlast.TimestampTypeNone
	}
	return sqlast.ClassifyTimestampSQLType(field.SQLType)
}

// declaredColumnSQLType is the static SQL type of a declared column, for
// catalog-aware type binding. SMALLINT, INTEGER and BIGINT (and their
// SERIAL forms) are int2, int4 and int8, recorded in the column's SQLType;
// an integer column declared without a SQL width (a table-schema file) is
// int8. FLOAT, REAL, DOUBLE PRECISION, and NUMBER columns are float8;
// NUMERIC and DECIMAL are numeric.
func (c *conn) declaredColumnSQLType(collection, pointer string) sqlast.SQLType {
	field := c.declaredSchemaField(collection, pointer)
	if field == nil {
		return sqlast.SQLTypeUnknown
	}
	return columnSQLType(field.SQLType, field.ExactNumeric, jsonTypeFromStore(store.SchemaType(field.Types)))
}

// ColumnSQLType is the static SQL type of a declared column as the
// catalog describes it, the same type catalog-aware binding gives a path
// to the column. A cluster gateway binds its statements with it.
func ColumnSQLType(col ColumnInfo) sqlast.SQLType {
	return columnSQLType(col.SQLType, false, col.Types)
}

func columnSQLType(sqlType string, exactNumeric bool, types sqlast.JSONType) sqlast.SQLType {
	if exactNumeric || sqlType == "NUMERIC" {
		return sqlast.SQLTypeNumeric
	}
	if sqlType != "" {
		return declaredSpecialSQLType(sqlType)
	}
	switch types &^ sqlast.TypeNull {
	case sqlast.TypeInteger:
		return sqlast.SQLTypeInt8
	case sqlast.TypeNumber:
		return sqlast.SQLTypeFloat8
	case sqlast.TypeBool:
		return sqlast.SQLTypeBool
	case sqlast.TypeString:
		return sqlast.SQLTypeText
	default:
		return sqlast.SQLTypeUnknown
	}
}

// ResolveColumnType borrows the encoded pointer for a synchronous lookup.
// No part of the path is retained by declaredColumnSQLType.
func (c *conn) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	var buf [128]byte
	path := sqlast.PathExpr{Segments: segments}
	return c.declaredColumnSQLType(table, byteview.String(path.AppendPointer(buf[:0])))
}

// declaredSpecialSQLType is the static type of a column declared with one
// of the specialized type names the catalog records verbatim.
func declaredSpecialSQLType(sqlType string) sqlast.SQLType {
	switch kind, _ := classifyTypedSQLType(sqlType); kind {
	case typedInt2:
		return sqlast.SQLTypeInt2
	case typedInt4:
		return sqlast.SQLTypeInt4
	case typedInt8:
		return sqlast.SQLTypeInt8
	case typedTimestamp:
		return sqlast.SQLTypeTimestamp
	case typedTimestampTZ:
		return sqlast.SQLTypeTimestampTZ
	case typedDate:
		return sqlast.SQLTypeDate
	case typedTime:
		return sqlast.SQLTypeTime
	case typedTimeTZ:
		return sqlast.SQLTypeTimeTZ
	case typedInterval:
		return sqlast.SQLTypeInterval
	case typedUUID:
		return sqlast.SQLTypeUUID
	case typedBytea:
		return sqlast.SQLTypeBytea
	}
	return sqlast.SQLTypeUnknown
}

// bindStatementColumnTypes annotates the statement's paths with declared
// column types so the query compiler resolves operators statically.
func (c *conn) bindStatementColumnTypes(ctx context.Context, tree *sqlast.Statement) error {
	if c == nil || (c.db == nil && c.temps == nil) || tree == nil {
		return nil
	}
	if tree.Kind == sqlast.KindInsert && tree.Insert != nil && tree.Insert.Source == nil && tree.Insert.Returning == nil {
		return nil
	}
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}
	if tree.Kind == sqlast.KindSelect {
		return sqlast.BindColumnTypesWithResolver(tree.Select, c)
	}
	column := c.declaredColumnSQLType
	switch tree.Kind {
	case sqlast.KindInsert:
		if tree.Insert != nil {
			if err := sqlast.BindColumnTypes(tree.Insert.Source, column); err != nil {
				return err
			}
			return sqlast.BindColumnTypes(tree.Insert.Returning, column)
		}
	case sqlast.KindUpdate:
		if tree.Update != nil {
			sqlast.BindAssignmentTypes(tree.Update.Table, tree.Update.Assignments, column)
			if err := sqlast.BindColumnTypes(tree.Update.Filter, column); err != nil {
				return err
			}
			return sqlast.BindColumnTypes(tree.Update.Returning, column)
		}
	case sqlast.KindDelete:
		if tree.Delete != nil {
			if err := sqlast.BindColumnTypes(tree.Delete.Filter, column); err != nil {
				return err
			}
			return sqlast.BindColumnTypes(tree.Delete.Returning, column)
		}
	}
	return nil
}

// declaredSchemaField is the catalog field declaring pointer in collection,
// or nil. The caller holds c.db.mu for reading.
func (c *conn) declaredSchemaField(collection, pointer string) *schemaFieldMeta {
	var meta *tableMeta
	if tbl := c.lookupTempTable(collection); tbl != nil {
		meta = tbl.meta
	} else if _, explicit := stripPGTempPrefix(collection); !explicit && c.db != nil {
		var relation *table
		if c.tx != nil {
			if c.tx.ddl != nil {
				if t, ok := c.tx.shadowTableLocked(collection); ok {
					relation = t
				}
			}
			if relation == nil {
				if layout, exists := c.tx.tableLayoutAtBegin(collection); exists {
					relation = layout.incarnation
				}
			}
		}
		if relation == nil {
			relation = c.db.tables[collection]
		}
		if relation != nil {
			meta = relation.meta
		}
	}
	if meta == nil || meta.Schema == nil {
		return nil
	}
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].Path == pointer {
			return &meta.Schema.Fields[i]
		}
	}
	return nil
}

var errTimestampResolveTooComplex = errors.New("vibedb: timestamp predicate analysis exceeded complexity limit")

func timestampReturningFuncKind(name string) sqlast.TimestampTypeKind {
	switch name {
	case "now", "current_timestamp", "transaction_timestamp",
		"statement_timestamp", "clock_timestamp",
		"to_timestamp", "make_timestamptz":
		return sqlast.TimestampTypeWithTZ
	case "make_timestamp", "localtimestamp":
		return sqlast.TimestampTypeNoTZ
	default:
		return sqlast.TimestampTypeNone
	}
}

func mergeDriverTimestampKind(a, b sqlast.TimestampTypeKind) sqlast.TimestampTypeKind {
	if a == sqlast.TimestampTypeWithTZ || b == sqlast.TimestampTypeWithTZ {
		return sqlast.TimestampTypeWithTZ
	}
	if a != sqlast.TimestampTypeNone {
		return a
	}
	return b
}

func canonicalizeTimestampOperand(op *sqlast.Operand, kind sqlast.TimestampTypeKind, paramBase int, s *stmt) {
	if op == nil || kind == sqlast.TimestampTypeNone {
		return
	}
	switch op.Kind {
	case sqlast.OperandString:
		if canon, ok := sqlast.CanonicalizeTimestampForKind(op.Text, kind); ok {
			op.Text = canon
		}
	case sqlast.OperandParam:
		slot := paramBase + op.Ordinal
		if slot < 0 || s == nil || slot >= s.params {
			return
		}
		if s.paramTimestampSlots == nil {
			s.paramTimestampSlots = make([]sqlast.TimestampTypeKind, s.params)
		}
		s.paramTimestampSlots[slot] = kind
	}
}

// canonicalizeStatementTimestampPredicates aligns literal and parameterized
// timestamp comparison operands against declared TIMESTAMPTZ and TIMESTAMP
// WITHOUT TIME ZONE columns (including through derived tables, CTEs,
// subqueries, and timestamp expressions) before query lowering, preserving
// ExprCompare / ExprBetween / ExprIn index pushdown and symmetric
// insert-then-select parity.
func (c *conn) canonicalizeStatementTimestampPredicates(
	ctx context.Context,
	tree *sqlast.Statement,
	s *stmt,
) error {
	if c == nil || (c.db == nil && c.temps == nil) || tree == nil || s == nil {
		return nil
	}
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}

	const (
		maxTimestampResolveDepth = 1024
		maxTimestampResolveSteps = 2048
	)
	var resolveErr error
	resolveSteps := 0
	walkSteps := 0
	checkCtx := func() bool {
		if resolveErr != nil {
			return false
		}
		walkSteps++
		if walkSteps&255 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				resolveErr = err
				return false
			}
		}
		return true
	}
	// chargeDerivedStep bounds derived-table / CTE recursion (after memo hits)
	// so O(1) base-table lookups and large flat predicate lists are never capped.
	chargeDerivedStep := func() bool {
		if resolveErr != nil {
			return false
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				resolveErr = err
				return false
			}
		}
		resolveSteps++
		if resolveSteps > maxTimestampResolveSteps {
			resolveErr = errTimestampResolveTooComplex
			return false
		}
		return true
	}
	checkDepth := func(depth int) bool {
		if resolveErr != nil {
			return false
		}
		if depth > maxTimestampResolveDepth {
			resolveErr = errTimestampResolveTooComplex
			return false
		}
		return true
	}

	type selectColMemoKey struct {
		q   *sqlast.SelectStmt
		col string
	}
	type selectColMemoEntry struct {
		done bool
		kind sqlast.TimestampTypeKind
	}
	var selectColMemo map[selectColMemoKey]selectColMemoEntry

	var ptrStorage [128]byte
	ptrBuf := ptrStorage[:0]
	var cteColumns map[*sqlast.SelectStmt][]string
	var outerStorage [2]*sqlast.SelectStmt
	outerStack := outerStorage[:0]

	var isPathTimestamp func(sel *sqlast.SelectStmt, fallbackTable string, path *sqlast.PathExpr, depth int) sqlast.TimestampTypeKind
	var isSelectOutputTimestamp func(q *sqlast.SelectStmt, colName string, depth int) sqlast.TimestampTypeKind
	var isScalarTimestamp func(sel *sqlast.SelectStmt, fallbackTable string, expr *sqlast.ScalarExpr, depth int) sqlast.TimestampTypeKind

	isResultColumnTimestamp := func(q *sqlast.SelectStmt, col *sqlast.ResultColumn, depth int) sqlast.TimestampTypeKind {
		if col == nil || !checkDepth(depth) {
			return sqlast.TimestampTypeNone
		}
		if col.Scalar != nil {
			return isScalarTimestamp(q, "", col.Scalar, depth+1)
		}
		if col.Path == nil || len(col.Path.Segments) == 0 {
			return sqlast.TimestampTypeNone
		}
		if col.Agg != sqlast.AggNone && col.Agg != sqlast.AggMin && col.Agg != sqlast.AggMax {
			return sqlast.TimestampTypeNone
		}
		return isPathTimestamp(q, "", col.Path, depth+1)
	}

	isSingleColumnSelectTimestamp := func(q *sqlast.SelectStmt, depth int) sqlast.TimestampTypeKind {
		if q == nil || !checkDepth(depth) {
			return sqlast.TimestampTypeNone
		}
		target := q
		if target.Set != nil {
			if target.Set.First == nil {
				return sqlast.TimestampTypeNone
			}
			target = target.Set.First
		}
		if len(target.Columns) != 1 {
			return sqlast.TimestampTypeNone
		}
		return isResultColumnTimestamp(target, &target.Columns[0], depth+1)
	}

	isSelectOutputTimestamp = func(q *sqlast.SelectStmt, colName string, depth int) (res sqlast.TimestampTypeKind) {
		if q == nil || colName == "" || resolveErr != nil {
			return sqlast.TimestampTypeNone
		}
		memoKey := selectColMemoKey{q: q, col: colName}
		if entry, ok := selectColMemo[memoKey]; ok {
			return entry.kind
		}
		if !checkDepth(depth) || !chargeDerivedStep() {
			return sqlast.TimestampTypeNone
		}
		if selectColMemo == nil {
			selectColMemo = make(map[selectColMemoKey]selectColMemoEntry)
		}
		selectColMemo[memoKey] = selectColMemoEntry{done: false}
		defer func() {
			if resolveErr != nil {
				delete(selectColMemo, memoKey)
				return
			}
			selectColMemo[memoKey] = selectColMemoEntry{done: true, kind: res}
		}()

		aliasCols := cteColumns[q]
		target := q
		if target.Set != nil {
			if target.Set.First == nil {
				return sqlast.TimestampTypeNone
			}
			if len(aliasCols) == 0 {
				return isSelectOutputTimestamp(target.Set.First, colName, depth+1)
			}
			target = target.Set.First
		}
		if len(aliasCols) > 0 {
			for idx, alias := range aliasCols {
				if alias == colName {
					if idx < len(target.Columns) {
						return isResultColumnTimestamp(target, &target.Columns[idx], depth+1)
					}
					return sqlast.TimestampTypeNone
				}
			}
		}
		colPtr := string(appendUpdateColumnPointer(nil, colName))
		for i := range target.Columns {
			if i < len(aliasCols) {
				continue
			}
			col := &target.Columns[i]
			if col.Scalar != nil {
				name := col.Alias
				if name == "" && col.Scalar.Kind == sqlast.ScalarPath && col.Scalar.Path != nil &&
					len(col.Scalar.Path.Segments) > 0 && !col.Scalar.Path.Segments[len(col.Scalar.Path.Segments)-1].IsIndex {
					name = col.Scalar.Path.Segments[len(col.Scalar.Path.Segments)-1].Key
				}
				if name == colName {
					return isScalarTimestamp(target, "", col.Scalar, depth+1)
				}
				continue
			}
			if col.Path == nil {
				continue
			}
			if len(col.Path.Segments) == 0 {
				if col.Path.Source >= 0 && col.Path.Source < len(target.From) {
					ref := &target.From[col.Path.Source]
					switch ref.Kind {
					case sqlast.RelationTable:
						if ref.Name != "" {
							if k := c.declaredTimestampColumnKind(ref.Name, colPtr); k != sqlast.TimestampTypeNone {
								return k
							}
						}
					case sqlast.RelationDerived, sqlast.RelationCTE:
						if k := isSelectOutputTimestamp(ref.Query, colName, depth+1); k != sqlast.TimestampTypeNone {
							return k
						}
					}
				} else {
					for fi := range target.From {
						ref := &target.From[fi]
						switch ref.Kind {
						case sqlast.RelationTable:
							if ref.Name != "" {
								if k := c.declaredTimestampColumnKind(ref.Name, colPtr); k != sqlast.TimestampTypeNone {
									return k
								}
							}
						case sqlast.RelationDerived, sqlast.RelationCTE:
							if k := isSelectOutputTimestamp(ref.Query, colName, depth+1); k != sqlast.TimestampTypeNone {
								return k
							}
						}
					}
				}
				continue
			}
			name := col.Alias
			if name == "" {
				last := col.Path.Segments[len(col.Path.Segments)-1]
				if !last.IsIndex {
					name = last.Key
				}
			}
			if name == colName {
				return isResultColumnTimestamp(target, col, depth+1)
			}
		}
		return sqlast.TimestampTypeNone
	}

	isPathTimestamp = func(sel *sqlast.SelectStmt, fallbackTable string, path *sqlast.PathExpr, depth int) sqlast.TimestampTypeKind {
		if path == nil || len(path.Segments) == 0 || !checkDepth(depth) {
			return sqlast.TimestampTypeNone
		}
		if sel == nil {
			if fallbackTable == "" {
				return sqlast.TimestampTypeNone
			}
			if len(path.Segments) == 1 && !path.Segments[0].IsIndex {
				return c.declaredTimestampColumnKind(fallbackTable, string(appendUpdateColumnPointer(nil, path.Segments[0].Key)))
			}
			if len(path.Segments) == 2 && !path.Segments[1].IsIndex && (path.Source == 0 || path.Source == 1) {
				return c.declaredTimestampColumnKind(fallbackTable, string(appendUpdateColumnPointer(nil, path.Segments[1].Key)))
			}
			return sqlast.TimestampTypeNone
		}
		// Resolve correlated outer references before local From bounds.
		if sel.Correlation != nil {
			for i := range sel.Correlation.References {
				if sel.Correlation.References[i].Path == path {
					bIdx := sel.Correlation.References[i].Binding
					if bIdx >= 0 && bIdx < len(sel.Correlation.Bindings) {
						b := sel.Correlation.Bindings[bIdx]
						outerIdx := len(outerStack) - 1 - b.Depth
						if outerIdx >= 0 && outerIdx < len(outerStack) {
							outerPath := sqlast.PathExpr{Source: b.Source, Segments: b.Segments}
							return isPathTimestamp(outerStack[outerIdx], "", &outerPath, depth+1)
						}
					}
					return sqlast.TimestampTypeNone
				}
			}
		}
		if path.Source < 0 || path.Source >= len(sel.From) {
			return sqlast.TimestampTypeNone
		}
		rel := &sel.From[path.Source]
		switch rel.Kind {
		case sqlast.RelationTable:
			if rel.Name == "" {
				return sqlast.TimestampTypeNone
			}
			ptrBuf = path.AppendPointer(ptrBuf[:0])
			return c.declaredTimestampColumnKind(rel.Name, string(ptrBuf))
		case sqlast.RelationDerived, sqlast.RelationCTE:
			if rel.Query == nil || len(path.Segments) != 1 || path.Segments[0].IsIndex {
				return sqlast.TimestampTypeNone
			}
			return isSelectOutputTimestamp(rel.Query, path.Segments[0].Key, depth+1)
		default:
			return sqlast.TimestampTypeNone
		}
	}

	isScalarTimestamp = func(sel *sqlast.SelectStmt, fallbackTable string, expr *sqlast.ScalarExpr, depth int) sqlast.TimestampTypeKind {
		if expr == nil || !checkDepth(depth) {
			return sqlast.TimestampTypeNone
		}
		switch expr.Kind {
		case sqlast.ScalarPath:
			return isPathTimestamp(sel, fallbackTable, expr.Path, depth+1)
		case sqlast.ScalarAggregate:
			if expr.Agg == sqlast.AggMin || expr.Agg == sqlast.AggMax {
				return isPathTimestamp(sel, fallbackTable, expr.Path, depth+1)
			}
			return sqlast.TimestampTypeNone
		case sqlast.ScalarCast:
			return expr.CastHint.TimestampTypeKind()
		case sqlast.ScalarFunc:
			if expr.Value.Text == "date_trunc" {
				if len(expr.Whens) >= 2 {
					if k := isScalarTimestamp(sel, fallbackTable, expr.Whens[1].Result, depth+1); k != sqlast.TimestampTypeNone {
						return k
					}
				}
				return sqlast.TimestampTypeWithTZ
			}
			return timestampReturningFuncKind(expr.Value.Text)
		case sqlast.ScalarSubquery:
			if sub := expr.Subquery(); sub != nil {
				return isSingleColumnSelectTimestamp(sub, depth+1)
			}
			return sqlast.TimestampTypeNone
		case sqlast.ScalarBinary:
			switch expr.Op {
			case sqlast.ScalarAdd:
				return mergeDriverTimestampKind(
					isScalarTimestamp(sel, fallbackTable, expr.Left, depth+1),
					isScalarTimestamp(sel, fallbackTable, expr.Right, depth+1),
				)
			case sqlast.ScalarSubtract:
				leftKind := isScalarTimestamp(sel, fallbackTable, expr.Left, depth+1)
				if leftKind != sqlast.TimestampTypeNone && isScalarTimestamp(sel, fallbackTable, expr.Right, depth+1) == sqlast.TimestampTypeNone {
					return leftKind
				}
				return sqlast.TimestampTypeNone
			case sqlast.ScalarCoalesce, sqlast.ScalarGreatest, sqlast.ScalarLeast, sqlast.ScalarNullIf:
				return mergeDriverTimestampKind(
					isScalarTimestamp(sel, fallbackTable, expr.Left, depth+1),
					isScalarTimestamp(sel, fallbackTable, expr.Right, depth+1),
				)
			}
		case sqlast.ScalarCase:
			res := sqlast.TimestampTypeNone
			for i := range expr.Whens {
				res = mergeDriverTimestampKind(res, isScalarTimestamp(sel, fallbackTable, expr.Whens[i].Result, depth+1))
			}
			return mergeDriverTimestampKind(res, isScalarTimestamp(sel, fallbackTable, expr.Else, depth+1))
		}
		return sqlast.TimestampTypeNone
	}

	seen := make(map[*sqlast.SelectStmt]bool)
	var walkSelect func(sel *sqlast.SelectStmt, paramBase int)
	var walkSet func(set *sqlast.SetExpr, paramBase int)
	var walkExpr func(sel *sqlast.SelectStmt, fallbackTable string, expr *sqlast.Expr, paramBase int)
	var walkScalar func(sel *sqlast.SelectStmt, fallbackTable string, expr *sqlast.ScalarExpr, paramBase int)

	canonicalizeScalarRHS := func(rhs *sqlast.ScalarExpr, kind sqlast.TimestampTypeKind, paramBase int) {
		if rhs == nil || kind == sqlast.TimestampTypeNone {
			return
		}
		cur := rhs
		effKind := kind
		for cur != nil && cur.Kind == sqlast.ScalarCast && cur.Cast == sqlast.ScalarCastText {
			if hintKind := cur.CastHint.TimestampTypeKind(); hintKind != sqlast.TimestampTypeNone {
				effKind = hintKind
			}
			cur = cur.Left
		}
		if cur != nil && cur.Kind == sqlast.ScalarLiteral {
			canonicalizeTimestampOperand(&cur.Value, effKind, paramBase, s)
		}
	}

	walkScalar = func(sel *sqlast.SelectStmt, fallbackTable string, expr *sqlast.ScalarExpr, paramBase int) {
		if expr == nil || !checkCtx() {
			return
		}
		if expr.Kind == sqlast.ScalarSubquery {
			if sub := expr.Subquery(); sub != nil {
				walkSelect(sub, paramBase+sub.ParamBase)
			}
			return
		}
		if expr.Kind == sqlast.ScalarBinary &&
			(expr.Op.NullSafeComparison() || expr.Op == sqlast.ScalarNullIf ||
				expr.Op == sqlast.ScalarGreatest || expr.Op == sqlast.ScalarLeast) {
			if leftKind := isScalarTimestamp(sel, fallbackTable, expr.Left, 0); leftKind != sqlast.TimestampTypeNone {
				canonicalizeScalarRHS(expr.Right, leftKind, paramBase)
			}
			if rightKind := isScalarTimestamp(sel, fallbackTable, expr.Right, 0); rightKind != sqlast.TimestampTypeNone {
				canonicalizeScalarRHS(expr.Left, rightKind, paramBase)
			}
		}
		if expr.Kind == sqlast.ScalarCase && expr.Left != nil {
			if leftKind := isScalarTimestamp(sel, fallbackTable, expr.Left, 0); leftKind != sqlast.TimestampTypeNone {
				for i := range expr.Whens {
					canonicalizeScalarRHS(expr.Whens[i].Match, leftKind, paramBase)
				}
			}
		}
		walkScalar(sel, fallbackTable, expr.Left, paramBase)
		walkScalar(sel, fallbackTable, expr.Right, paramBase)
		walkScalar(sel, fallbackTable, expr.Else, paramBase)
		// ScalarCase arms, ScalarPredicate wrappers, and ScalarFunc call arguments
		// (stored in Whens[i].Result) are all visited here.
		for i := range expr.Whens {
			walkExpr(sel, fallbackTable, expr.Whens[i].Predicate, paramBase)
			walkScalar(sel, fallbackTable, expr.Whens[i].Match, paramBase)
			walkScalar(sel, fallbackTable, expr.Whens[i].Result, paramBase)
		}
	}

	walkExpr = func(sel *sqlast.SelectStmt, fallbackTable string, expr *sqlast.Expr, paramBase int) {
		if expr == nil || !checkCtx() {
			return
		}
		switch expr.Kind {
		case sqlast.ExprCompare:
			if expr.RightPath == nil && expr.Op >= sqlast.OpEq && expr.Op <= sqlast.OpGe {
				if kind := isPathTimestamp(sel, fallbackTable, expr.Path, 0); kind != sqlast.TimestampTypeNone {
					canonicalizeTimestampOperand(&expr.Value, kind, paramBase, s)
				}
			}
		case sqlast.ExprIn, sqlast.ExprBetween:
			kind := isPathTimestamp(sel, fallbackTable, expr.Path, 0)
			if kind == sqlast.TimestampTypeNone && expr.ScalarLeft != nil {
				kind = isScalarTimestamp(sel, fallbackTable, expr.ScalarLeft, 0)
			}
			if kind != sqlast.TimestampTypeNone {
				for i := range expr.List {
					canonicalizeTimestampOperand(&expr.List[i], kind, paramBase, s)
				}
			}
		case sqlast.ExprScalarCompare:
			if expr.Op >= sqlast.OpEq && expr.Op <= sqlast.OpGe {
				if leftKind := isScalarTimestamp(sel, fallbackTable, expr.ScalarLeft, 0); leftKind != sqlast.TimestampTypeNone {
					canonicalizeScalarRHS(expr.ScalarRight, leftKind, paramBase)
				}
				if rightKind := isScalarTimestamp(sel, fallbackTable, expr.ScalarRight, 0); rightKind != sqlast.TimestampTypeNone {
					canonicalizeScalarRHS(expr.ScalarLeft, rightKind, paramBase)
				}
			}
		}
		if expr.Subquery != nil {
			walkSelect(expr.Subquery, paramBase+expr.Subquery.ParamBase)
		}
		walkScalar(sel, fallbackTable, expr.ScalarLeft, paramBase)
		walkScalar(sel, fallbackTable, expr.ScalarRight, paramBase)
		for _, kid := range expr.Kids {
			walkExpr(sel, fallbackTable, kid, paramBase)
		}
	}

	walkSet = func(set *sqlast.SetExpr, paramBase int) {
		if set == nil || !checkCtx() {
			return
		}
		if set.Kind == sqlast.SetSelectExpr && set.Select != nil {
			walkSelect(set.Select, paramBase+set.Select.ParamBase)
		}
		walkSet(set.Left, paramBase)
		walkSet(set.Right, paramBase)
		walkSet(set.Child, paramBase)
	}

	walkSelect = func(sel *sqlast.SelectStmt, paramBase int) {
		if sel == nil || seen[sel] || !checkCtx() {
			return
		}
		seen[sel] = true
		outerStack = append(outerStack, sel)
		defer func() { outerStack = outerStack[:len(outerStack)-1] }()
		if sel.With != nil {
			for i := range sel.With.CTEs {
				cte := &sel.With.CTEs[i]
				if q := cte.Query; q != nil {
					if len(cte.Columns) > 0 {
						if cteColumns == nil {
							cteColumns = make(map[*sqlast.SelectStmt][]string)
						}
						cteColumns[q] = cte.Columns
					}
					walkSelect(q, paramBase+q.ParamBase)
				}
			}
		}
		if sel.Set != nil {
			walkSet(sel.Set.Root, paramBase)
			return
		}
		for i := range sel.From {
			if sel.From[i].Kind == sqlast.RelationDerived && sel.From[i].Query != nil {
				walkSelect(sel.From[i].Query, paramBase+sel.From[i].Query.ParamBase)
			}
			if sel.From[i].Kind == sqlast.RelationFunction && sel.From[i].Function != nil {
				for _, arg := range sel.From[i].Function.Args {
					walkScalar(sel, "", arg, paramBase)
				}
			}
			if sel.From[i].On != nil {
				walkExpr(sel, "", sel.From[i].On.Expr, paramBase)
			}
		}
		walkExpr(sel, "", sel.Where, paramBase)
		walkExpr(sel, "", sel.Having, paramBase)
		for _, expr := range sel.DistinctOnExprs() {
			walkScalar(sel, "", expr, paramBase)
		}
		for _, expr := range sel.GroupByScalarExprs() {
			walkScalar(sel, "", expr, paramBase)
		}
		for i := range sel.Columns {
			walkExpr(sel, "", sel.Columns[i].AggFilter, paramBase)
			walkScalar(sel, "", sel.Columns[i].Scalar, paramBase)
			if w := sel.Columns[i].Window; w != nil {
				walkScalar(sel, "", w.ArgumentScalar, paramBase)
				for _, ps := range w.Spec.PartitionScalars {
					walkScalar(sel, "", ps, paramBase)
				}
				for oi := range w.Spec.OrderBy {
					walkScalar(sel, "", w.Spec.OrderBy[oi].Scalar, paramBase)
				}
			}
		}
		for i := range sel.OrderBy {
			walkScalar(sel, "", sel.OrderBy[i].Scalar, paramBase)
		}
	}

	switch tree.Kind {
	case sqlast.KindSelect:
		if tree.Select != nil {
			walkSelect(tree.Select, tree.Select.ParamBase)
		}
	case sqlast.KindInsert:
		if tree.Insert != nil {
			for ri := range tree.Insert.Rows {
				for ei := range tree.Insert.Rows[ri].Exprs {
					walkScalar(nil, tree.Insert.Table, tree.Insert.Rows[ri].Exprs[ei], 0)
				}
			}
			if tree.Insert.Source != nil {
				walkSelect(tree.Insert.Source, tree.Insert.Source.ParamBase)
			}
			if tree.Insert.OnConflictUpdate != nil {
				for i := range tree.Insert.OnConflictUpdate.Assignments {
					walkScalar(nil, tree.Insert.Table, tree.Insert.OnConflictUpdate.Assignments[i].Expr, 0)
				}
				if tree.Insert.OnConflictUpdate.Where != nil {
					walkExpr(nil, tree.Insert.Table, tree.Insert.OnConflictUpdate.Where, 0)
				}
			}
			if tree.Insert.Returning != nil {
				walkSelect(tree.Insert.Returning, tree.Insert.Returning.ParamBase)
			}
		}
	case sqlast.KindUpdate:
		if tree.Update != nil {
			for i := range tree.Update.Assignments {
				walkScalar(tree.Update.Filter, tree.Update.Table, tree.Update.Assignments[i].Expr, 0)
			}
			if tree.Update.Filter != nil {
				walkSelect(tree.Update.Filter, tree.Update.Filter.ParamBase)
			}
			if tree.Update.Returning != nil {
				walkSelect(tree.Update.Returning, tree.Update.Returning.ParamBase)
			}
		}
	case sqlast.KindDelete:
		if tree.Delete != nil {
			if tree.Delete.Filter != nil {
				walkSelect(tree.Delete.Filter, tree.Delete.Filter.ParamBase)
			}
			if tree.Delete.Returning != nil {
				walkSelect(tree.Delete.Returning, tree.Delete.Returning.ParamBase)
			}
		}
	}
	return resolveErr
}

func (s *stmt) canonicalizeTimestampArgs(args []any) {
	if s == nil || len(s.paramTimestampSlots) == 0 {
		return
	}
	for slot, kind := range s.paramTimestampSlots {
		if kind == sqlast.TimestampTypeNone || slot >= len(args) || args[slot] == nil {
			continue
		}
		var raw string
		switch v := args[slot].(type) {
		case string:
			raw = v
		case *string:
			if v == nil {
				continue
			}
			raw = *v
		case []byte:
			if v == nil {
				continue
			}
			raw = string(v)
		case *[]byte:
			if v == nil || *v == nil {
				continue
			}
			raw = string(*v)
		default:
			continue
		}
		if canon, ok := sqlast.CanonicalizeTimestampForKind(raw, kind); ok {
			if _, isStr := args[slot].(string); !isStr || canon != raw {
				args[slot] = canon
			}
		}
	}
}
