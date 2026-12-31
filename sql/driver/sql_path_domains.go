package driver

import (
	"context"
	"strings"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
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
		return tbl.meta.declaredSQLPathDomain(pointer)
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
		relation = c.db.tables.get(collection)
	}
	if relation == nil {
		return query.SQLPathDomainUnknown
	}
	return relation.meta.declaredSQLPathDomain(pointer)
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

func (meta *tableMeta) declaredSQLPathDomain(pointer string) query.SQLPathDomain {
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
	case sqlast.TypeArray:
		return sqlast.SQLTypeArray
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
	case typedInt8, typedOID:
		return sqlast.SQLTypeInt8
	case typedFloat4:
		return sqlast.SQLTypeFloat4
	case typedFloat8:
		return sqlast.SQLTypeFloat8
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
	case typedVarchar:
		return sqlast.SQLTypeText
	case typedBPChar:
		return sqlast.SQLTypeBPChar
	case typedName:
		return sqlast.SQLTypeName
	case typedNumeric:
		return sqlast.SQLTypeNumeric
	}
	switch {
	case strings.EqualFold(sqlType, "JSONB"):
		return sqlast.SQLTypeJSONB
	case strings.EqualFold(sqlType, "JSON"):
		return sqlast.SQLTypeJSON
	case strings.HasSuffix(sqlType, "[]"):
		return sqlast.SQLTypeArray
	}
	return sqlast.SQLTypeUnknown
}

// bindStatementColumnTypes annotates the statement's paths with declared
// column types so the query compiler resolves operators statically, and gives
// quoted literals and untyped parameters the types those operators need.
func (c *conn) bindStatementColumnTypes(ctx context.Context, tree *sqlast.Statement, s *stmt, declared []query.ParameterType) error {
	if c == nil || (c.db == nil && c.temps == nil) || tree == nil {
		return nil
	}
	if tree.Kind == sqlast.KindInsert && tree.Insert != nil && tree.Insert.Source == nil &&
		tree.Insert.Returning == nil && tree.Insert.OnConflictUpdate == nil && !insertHasExpressions(tree.Insert) {
		return nil
	}
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}
	if len(s.paramColumnTypes) != s.params {
		if cap(s.paramColumnTypes) < s.params {
			s.paramColumnTypes = make([]sqlast.SQLType, s.params)
		}
		s.paramColumnTypes = s.paramColumnTypes[:s.params]
		clear(s.paramColumnTypes)
		for i, t := range declared {
			if i < s.params {
				s.paramColumnTypes[i] = DeclaredParameterSQLType(t)
			}
		}
	}
	if err := sqlast.BindStatementTypes(tree, c, s.paramColumnTypes, c.transactionNow()); err != nil {
		return err
	}
	switch tree.Kind {
	case sqlast.KindUpdate:
		tree.Update.Key = c.joinKeyColumns(tree, tree.Update.Table)
	case sqlast.KindDelete:
		tree.Delete.Key = c.joinKeyColumns(tree, tree.Delete.Table)
	}
	return nil
}

func insertHasExpressions(insert *sqlast.InsertStmt) bool {
	for i := range insert.Rows {
		if len(insert.Rows[i].Exprs) != 0 {
			return true
		}
	}
	return false
}

// DeclaredParameterSQLType is the static type of a parameter the client
// declared. Only the character and integer types matter to operator resolution
// here; the protocol already decoded every other declared type.
func DeclaredParameterSQLType(t query.ParameterType) sqlast.SQLType {
	return t.SQLType()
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
			relation = c.db.tables.get(collection)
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

// CoerceParameters reads every string bound to a parameter whose type the
// statement's operators inferred as that type's input function does
// ([sqlast.CoerceUnknown]). Text protocols and database/sql callers both pass
// numbers, dates and uuids as strings.
func CoerceParameters(args []any, types []sqlast.SQLType, now time.Time) error {
	for i, t := range types {
		if i >= len(args) {
			return nil
		}
		if t == sqlast.SQLTypeUnknown || t == sqlast.SQLTypeText || args[i] == nil {
			continue
		}
		var text string
		switch v := args[i].(type) {
		case string:
			text = v
		case *string:
			if v == nil {
				continue
			}
			text = *v
		case []byte:
			if v == nil || t == sqlast.SQLTypeBytea {
				continue
			}
			if (t == sqlast.SQLTypeTimestamp || t == sqlast.SQLTypeTimestampTZ) && sqlast.IsCanonicalTimestamptzASCII(v) {
				continue
			}
			text = string(v)
		case *[]byte:
			if v == nil || *v == nil || t == sqlast.SQLTypeBytea {
				continue
			}
			text = string(*v)
		default:
			continue
		}
		value, err := sqlast.CoerceUnknown(t, text, now)
		if err != nil {
			return err
		}
		switch value.Kind {
		case sqlast.OperandNumber:
			args[i] = query.Number(value.Text)
		case sqlast.OperandBool:
			args[i] = value.Bool
		default:
			if same, ok := args[i].(string); !ok || same != value.Text {
				args[i] = value.Text
			}
		}
	}
	return nil
}
