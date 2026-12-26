package gateway

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Bind against the same immutable declarations as the routing plan. Borrow
// their columns in DDL order without cloning discovery metadata on each parse.
//
// With a session, names bind against what that session sees: a temporary
// table shadows a cluster table and is bound by the session's own engine, and
// a transaction that ran DDL binds against its staged catalog.
type gatewayColumnResolver struct {
	snapshot *Snapshot
	session  *postgresSession
}

func (r gatewayColumnResolver) columns(name string) []driver.ColumnInfo {
	if r.session != nil {
		if r.session.isTempTableRef(name) {
			return nil
		}
		if ddl := r.session.txDDL; ddl != nil {
			info, _ := ddl.shadowTable(name)
			return info.Columns
		}
	}
	if r.snapshot == nil {
		return nil
	}
	tables := r.snapshot.replicatedTableDeclarations
	i, ok := slices.BinarySearchFunc(tables, name, func(t replicatedTableDeclaration, key string) int {
		return strings.Compare(t.declaration.Table, key)
	})
	if !ok {
		return nil
	}
	return tables[i].info.Columns
}

// sessionLocal reports that star expansion is left to the session's own
// execution path (temporary tables or staged DDL).
func (r gatewayColumnResolver) sessionLocal() bool {
	return r.session != nil && (r.session.txDDL != nil || r.session.hasActiveTempTables())
}

func (r gatewayColumnResolver) AppendTableColumns(_ context.Context, dst []string, name string) ([]string, error) {
	if r.sessionLocal() {
		return dst, nil
	}
	base := len(dst)
	for _, col := range r.columns(name) {
		if len(col.Path) <= 1 || col.Path[0] != '/' || strings.Contains(col.Path[1:], "/") {
			return dst[:base], nil
		}
		dst = append(dst, unescapePointerColumn(col.Path))
	}
	return dst, nil
}

// LookupColumn is ColumnDeclared when the table declares the top-level
// column, ColumnUndeclared when its declaration is flat and lacks it, and
// ColumnUnchecked for an unknown table or a nested (document) declaration.
func (r gatewayColumnResolver) LookupColumn(_ context.Context, table, column string) (sqlast.ColumnDeclaration, error) {
	cols := r.columns(table)
	if len(cols) == 0 {
		return sqlast.ColumnUnchecked, nil
	}
	var buf [128]byte
	ptr := appendJSONColumnPointer(buf[:0], column)
	flat := true
	for _, col := range cols {
		if col.Path == string(ptr) {
			return sqlast.ColumnDeclared, nil
		}
		if len(col.Path) <= 1 || col.Path[0] != '/' || strings.IndexByte(col.Path[1:], '/') >= 0 {
			flat = false
		}
	}
	if !flat {
		return sqlast.ColumnUnchecked, nil
	}
	return sqlast.ColumnUndeclared, nil
}

// ResolveColumnType answers a declared column's static SQL type for
// catalog-aware type binding, as a shard's own binder resolves it.
func (r gatewayColumnResolver) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	if r.session != nil && r.session.isTempTableRef(table) {
		return r.session.tempSession.ResolveColumnType(table, segments)
	}
	var buf [128]byte
	path := sqlast.PathExpr{Segments: segments}
	ptr := path.AppendPointer(buf[:0])
	return declaredColumnType(r.columns(table), ptr)
}

func declaredColumnType(cols []driver.ColumnInfo, pointer []byte) sqlast.SQLType {
	for i := range cols {
		if cols[i].Path == string(pointer) {
			return driver.ColumnSQLType(cols[i])
		}
	}
	return sqlast.SQLTypeUnknown
}

// tableInfoColumns types the row of one described table under any name.
type tableInfoColumns struct{ columns []driver.ColumnInfo }

func (t tableInfoColumns) ResolveColumnType(_ string, segments []sqlast.Segment) sqlast.SQLType {
	var buf [128]byte
	path := sqlast.PathExpr{Segments: segments}
	return declaredColumnType(t.columns, path.AppendPointer(buf[:0]))
}

func (s *Snapshot) parseSQL(ctx context.Context, parser *sqlast.Parser, parsed *sqlast.Statement, text string) error {
	if s == nil || len(s.replicatedTableDeclarations) == 0 {
		return parser.ParseStatement(parsed, text)
	}
	return parser.ParseStatementWithCatalog(ctx, parsed, text, gatewayColumnResolver{snapshot: s})
}

// bindTypes gives a parsed statement's columns, literals and parameters their
// static types, exactly as a shard's own prepare does, so routing and key
// bounds read the values the shards compare. params is as in
// [sqlast.CoerceUnknownLiterals].
func (r gatewayColumnResolver) bindTypes(ctx context.Context, parsed *sqlast.Statement, params []sqlast.SQLType) error {
	var columns sqlast.ColumnTypeResolver
	if r.session == nil {
		columns = (*snapshotColumns)(r.snapshot)
	} else {
		columns = r
	}
	return sqlast.BindStatementTypes(parsed, columns, params, transactionTime(ctx))
}

// snapshotColumns resolves columns without a session. Being a pointer, it
// costs no allocation per statement.
type snapshotColumns Snapshot

func (s *snapshotColumns) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	return gatewayColumnResolver{snapshot: (*Snapshot)(s)}.ResolveColumnType(table, segments)
}

// transactionTime is the instant 'now' and 'today' name in a statement.
func transactionTime(ctx context.Context) time.Time {
	if at := sqlClockFrom(ctx).Transaction; at != 0 {
		return time.UnixMicro(at)
	}
	return time.Now()
}

// parameterColumnTypes starts a statement's parameter types from what the
// client declared.
func parameterColumnTypes(params int, declared []query.ParameterType) []sqlast.SQLType {
	if params == 0 {
		return nil
	}
	types := make([]sqlast.SQLType, params)
	for i := range min(params, len(declared)) {
		types[i] = driver.DeclaredParameterSQLType(declared[i])
	}
	return types
}

// inferredParameterTypes drops a vector that reads no parameter's text as
// another type.
func inferredParameterTypes(types []sqlast.SQLType) []sqlast.SQLType {
	for _, t := range types {
		if t != sqlast.SQLTypeUnknown && t != sqlast.SQLTypeText {
			return types
		}
	}
	return nil
}

// coerceStatementArgs returns args with every string bound to a typed
// parameter read as that type. The caller's slice is not changed.
func coerceStatementArgs(ctx context.Context, args []any, types []sqlast.SQLType) ([]any, error) {
	for i := range min(len(args), len(types)) {
		if types[i] == sqlast.SQLTypeUnknown || types[i] == sqlast.SQLTypeText {
			continue
		}
		switch args[i].(type) {
		case string, *string, []byte, *[]byte:
			args = slices.Clone(args)
			return args, driver.CoerceParameters(args, types, transactionTime(ctx))
		}
	}
	return args, nil
}

// parseStatement binds a client statement against the declarations this
// session sees. snapshot is the catalog the caller plans with; it is nil when
// temporary tables or staged DDL make the session's view differ from it.
//
// A column added through another gateway may not have reached this one yet.
// As for a missing table, an undefined column pays for one authenticated
// catalog refresh and a complete rebind before it is reported. The returned
// snapshot replaces the caller's when that refresh published a newer one.
func (s *postgresSession) parseStatement(ctx context.Context, parser *sqlast.Parser, parsed *sqlast.Statement, text string, snapshot *Snapshot) (*Snapshot, error) {
	err := s.bindStatement(ctx, parser, parsed, text, snapshot)
	var undefined *sqlast.UndefinedColumnError
	if err == nil || !errors.As(err, &undefined) || s.txDDL != nil ||
		s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return snapshot, err
	}
	executor := s.backend.Executor
	current := executor.catalog.Current()
	if current == nil {
		return snapshot, err
	}
	opctx, cancel := context.WithTimeout(ctx, executor.profileFor(ClassInteractive).GlobalDeadline)
	defer cancel()
	if refreshErr := executor.refreshAfterCatalogMiss(opctx, current.Generation()); refreshErr != nil {
		return snapshot, err
	}
	if snapshot != nil {
		snapshot = executor.catalog.Current()
	}
	return snapshot, s.bindStatement(ctx, parser, parsed, text, snapshot)
}

func (s *postgresSession) bindStatement(ctx context.Context, parser *sqlast.Parser, parsed *sqlast.Statement, text string, snapshot *Snapshot) error {
	if snapshot != nil {
		return snapshot.parseSQL(ctx, parser, parsed, text)
	}
	var current *Snapshot
	if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		current = s.backend.Executor.catalog.Current()
	}
	if current == nil && s.txDDL == nil {
		return parser.ParseStatement(parsed, text)
	}
	return parser.ParseStatementWithCatalog(ctx, parsed, text, gatewayColumnResolver{snapshot: current, session: s})
}

// An unexpanded star has one document slot at the gateway. A shard can
// have additional local schema information. Ask it for the document
// explicitly so a physical read returns the same row as a CTE or view.
func (s *Snapshot) documentProjection(text string, parsed *sqlast.Statement) (string, bool) {
	sel := parsed.Select
	if s == nil || sel == nil || sel.Set != nil || len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable ||
		len(sel.Columns) != 1 || !isStarColumn(&sel.Columns[0]) {
		return text, false
	}
	if _, ok := s.plannerTableOrdinal(sel.From[0].Name); !ok {
		return text, false
	}
	if star := sel.Columns[0].Pos; text[star] == '*' {
		return text[:star] + `"$doc" AS "*"` + text[star+1:], true
	}
	// The path of alias.* is already the document.
	sel.Columns[0].Alias = "*"
	document, err := sqlast.AppendSelect([]byte(explainPrefix(parsed)), sel)
	return string(document), err == nil
}
