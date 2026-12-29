package sql

// The data-manipulation half of the abstract syntax tree.

// A Kind names a statement's sort. It exists because a driver has to route
// before it can execute: database/sql sends a SELECT to Query and everything
// else to Exec, and the routing decision has to be available without running
// the statement.
type Kind uint8

const (
	// KindSelect is a SELECT statement, carried in [Statement.Select].
	KindSelect Kind = iota
	// KindInsert is an INSERT, carried in [Statement.Insert].
	KindInsert
	// KindUpdate is an UPDATE, carried in [Statement.Update].
	KindUpdate
	// KindDelete is a DELETE, carried in [Statement.Delete].
	KindDelete
	// KindCreateTable is a CREATE TABLE, carried in [Statement.CreateTable].
	KindCreateTable
	// KindCreateIndex is a CREATE INDEX, carried in [Statement.CreateIndex].
	KindCreateIndex
	// KindAlterTable is an ALTER TABLE, carried in [Statement.AlterTable].
	KindAlterTable
	// KindDropTable is a DROP TABLE, carried in [Statement.DropTable].
	KindDropTable
	// KindTruncate is a TRUNCATE, carried in [Statement.Truncate].
	KindTruncate
	// KindDropIndex is a DROP INDEX, carried in [Statement.DropIndex].
	KindDropIndex
	// KindCreateView is a CREATE VIEW, carried in [Statement.CreateView].
	KindCreateView
	// KindDropView is a DROP VIEW, carried in [Statement.DropView].
	KindDropView
	// KindSavepoint is SAVEPOINT name, carried in [Statement.Savepoint].
	KindSavepoint
	// KindReleaseSavepoint is RELEASE [SAVEPOINT] name, carried in
	// [Statement.ReleaseSavepoint].
	KindReleaseSavepoint
	// KindRollbackToSavepoint is ROLLBACK TO [SAVEPOINT] name, carried in
	// [Statement.RollbackToSavepoint].
	KindRollbackToSavepoint
	// KindCreateSequence is CREATE SEQUENCE, carried in [Statement.CreateSequence].
	KindCreateSequence
	// KindAlterSequence is ALTER SEQUENCE, carried in [Statement.AlterSequence].
	KindAlterSequence
	// KindDropSequence is DROP SEQUENCE, carried in [Statement.DropSequence].
	KindDropSequence
	// KindMerge is a MERGE INTO statement, carried in [Statement.Merge].
	KindMerge
	// KindRefreshMaterializedView is a REFRESH MATERIALIZED VIEW statement,
	// carried in [Statement.RefreshMaterializedView].
	KindRefreshMaterializedView
	// KindAnalyze is an ANALYZE [table] statement, carried in
	// [Statement.AnalyzeStmt].
	KindAnalyze
	// KindCreateRole is CREATE ROLE / CREATE USER, carried in [Statement.CreateRole].
	KindCreateRole
	// KindAlterRole is ALTER ROLE / ALTER USER, carried in [Statement.AlterRole].
	KindAlterRole
	// KindDropRole is DROP ROLE / DROP USER, carried in [Statement.DropRole].
	KindDropRole
	// KindGrant is GRANT, carried in [Statement.Grant].
	KindGrant
	// KindRevoke is REVOKE, carried in [Statement.Revoke].
	KindRevoke
	// KindSetRole is SET ROLE, carried in [Statement.SetRole].
	KindSetRole
	// KindResetRole is RESET ROLE, carried in [Statement.ResetRole].
	KindResetRole
	// KindCreateExtension is CREATE EXTENSION, carried in [Statement.CreateExtension].
	KindCreateExtension
	// KindDropExtension is DROP EXTENSION, carried in [Statement.DropExtension].
	KindDropExtension
	// KindCreateFunction is CREATE [OR REPLACE] FUNCTION ... LANGUAGE wasm.
	KindCreateFunction
	// KindDropFunction is DROP FUNCTION [IF EXISTS] name.
	KindDropFunction
	// KindSetConfig is SET [LOCAL] <guc> = val / RESET <guc>.
	KindSetConfig
	// KindComment is COMMENT ON <object> IS <text|NULL>.
	KindComment
	// KindAlterOwner is ALTER FUNCTION|VIEW|MATERIALIZED VIEW ... OWNER TO <role>.
	KindAlterOwner
	// KindCreatePropertyGraph is CREATE PROPERTY GRAPH, carried in
	// [Statement.CreatePropertyGraph].
	KindCreatePropertyGraph
	// KindDropPropertyGraph is DROP PROPERTY GRAPH, carried in
	// [Statement.DropPropertyGraph].
	KindDropPropertyGraph
	KindCreateProcedure
	KindDropProcedure
	KindCall
	// KindDo runs an anonymous PL/pgSQL block.
	KindDo
	KindCreateTrigger
	KindDropTrigger
	// KindFetch reads a session-local exported cursor.
	KindFetch
	// KindCloseCursor releases an exported cursor.
	KindCloseCursor
	// KindDeclareCursor declares a session-local SQL cursor.
	KindDeclareCursor
	// KindMove repositions a session-local SQL cursor without returning rows.
	KindMove
	// KindPrepare registers a session-scoped SQL-level prepared statement.
	KindPrepare
	// KindExecute runs a session-scoped SQL-level prepared statement.
	KindExecute
	// KindDeallocate removes one or all session-scoped SQL-level prepared statements.
	KindDeallocate
	// KindAlterSetting is ALTER SYSTEM / DATABASE / ROLE ... SET | RESET,
	// carried in [Statement.AlterSetting].
	KindAlterSetting
)

// String answers the statement's leading keyword.
func (k Kind) String() string {
	switch k {
	case KindFetch:
		return "FETCH"
	case KindCloseCursor:
		return "CLOSE CURSOR"
	case KindDeclareCursor:
		return "DECLARE CURSOR"
	case KindMove:
		return "MOVE"
	case KindPrepare:
		return "PREPARE"
	case KindExecute:
		return "EXECUTE"
	case KindDeallocate:
		return "DEALLOCATE"
	case KindAlterSetting:
		return "ALTER SETTING"
	case KindInsert:
		return "INSERT"
	case KindUpdate:
		return "UPDATE"
	case KindDelete:
		return "DELETE"
	case KindCreateTable:
		return "CREATE TABLE"
	case KindCreateIndex:
		return "CREATE INDEX"
	case KindAlterTable:
		return "ALTER TABLE"
	case KindDropTable:
		return "DROP TABLE"
	case KindTruncate:
		return "TRUNCATE"
	case KindDropIndex:
		return "DROP INDEX"
	case KindCreateView:
		return "CREATE VIEW"
	case KindDropView:
		return "DROP VIEW"
	case KindSavepoint:
		return "SAVEPOINT"
	case KindReleaseSavepoint:
		return "RELEASE"
	case KindRollbackToSavepoint:
		return "ROLLBACK TO"
	case KindCreateSequence:
		return "CREATE SEQUENCE"
	case KindAlterSequence:
		return "ALTER SEQUENCE"
	case KindDropSequence:
		return "DROP SEQUENCE"
	case KindMerge:
		return "MERGE"
	case KindRefreshMaterializedView:
		return "REFRESH MATERIALIZED VIEW"
	case KindAnalyze:
		return "ANALYZE"
	case KindCreateRole:
		return "CREATE ROLE"
	case KindAlterRole:
		return "ALTER ROLE"
	case KindDropRole:
		return "DROP ROLE"
	case KindGrant:
		return "GRANT"
	case KindRevoke:
		return "REVOKE"
	case KindSetRole:
		return "SET ROLE"
	case KindResetRole:
		return "RESET ROLE"
	case KindCreateExtension:
		return "CREATE EXTENSION"
	case KindDropExtension:
		return "DROP EXTENSION"
	case KindCreateProcedure:
		return "CREATE PROCEDURE"
	case KindDropProcedure:
		return "DROP PROCEDURE"
	case KindCall:
		return "CALL"
	case KindDo:
		return "DO"
	case KindCreateTrigger:
		return "CREATE TRIGGER"
	case KindDropTrigger:
		return "DROP TRIGGER"
	case KindCreateFunction:
		return "CREATE FUNCTION"
	case KindDropFunction:
		return "DROP FUNCTION"
	case KindSetConfig:
		return "SET"
	case KindComment:
		return "COMMENT"
	case KindAlterOwner:
		return "ALTER"
	case KindCreatePropertyGraph:
		return "CREATE PROPERTY GRAPH"
	case KindDropPropertyGraph:
		return "DROP PROPERTY GRAPH"
	}
	return "SELECT"
}

// IsQuery reports whether this is the SELECT statement kind. A complete
// [Statement] can also return rows when an INSERT carries RETURNING; use
// [Statement.ReturnsRows] when the parsed statement is available.
func (k Kind) IsQuery() bool { return k == KindSelect }

// DocumentColumn is how a statement names the whole stored document.
const DocumentColumn = "$doc"

// A Statement is one parsed statement of any kind.
type Statement struct {
	Kind Kind
	// Explain marks a SELECT whose caller requested plan output instead of the
	// target rows. Analyze additionally asks the driver to execute that target
	// and attach measured runtime work to the plan.
	Explain bool
	Analyze bool
	// ClockBound marks a tree in which [BindStatementTypes] resolved a date or
	// time literal such as 'today' against its clock. As in PostgreSQL the
	// value is fixed for the prepared statement, so no plan cache may share
	// the tree with a later statement.
	ClockBound              bool
	Select                  *SelectStmt
	Insert                  *InsertStmt
	Update                  *UpdateStmt
	Delete                  *DeleteStmt
	CreateTable             *CreateTableStmt
	CreateIndex             *CreateIndexStmt
	AlterTable              *AlterTableStmt
	DropTable               *DropTableStmt
	Truncate                *TruncateStmt
	DropIndex               *DropIndexStmt
	CreateView              *CreateViewStmt
	DropView                *DropViewStmt
	Savepoint               *SavepointStmt
	ReleaseSavepoint        *SavepointStmt
	RollbackToSavepoint     *SavepointStmt
	CreateSequence          *CreateSequenceStmt
	AlterSequence           *AlterSequenceStmt
	DropSequence            *DropSequenceStmt
	Merge                   *MergeStmt
	RefreshMaterializedView *RefreshMaterializedViewStmt
	AnalyzeStmt             *AnalyzeStmt
	CreateRole              *CreateRoleStmt
	AlterRole               *AlterRoleStmt
	DropRole                *DropRoleStmt
	Grant                   *GrantStmt
	Revoke                  *RevokeStmt
	SetRole                 *SetRoleStmt
	ResetRole               *ResetRoleStmt
	CreateExtension         *CreateExtensionStmt
	DropExtension           *DropExtensionStmt
	Call                    *CallStmt
	CreateFunction          *CreateFunctionStmt
	DropFunction            *DropFunctionStmt
	Do                      *DoStmt
	CreateTrigger           *CreateTriggerStmt
	DropTrigger             *DropTriggerStmt
	SetConfig               *SetConfigStmt
	AlterSetting            *AlterSettingStmt
	Comment                 *CommentStmt
	AlterOwner              *AlterOwnerStmt
	CreatePropertyGraph     *CreatePropertyGraphStmt
	DropPropertyGraph       *DropPropertyGraphStmt
}

// ReturnsRows reports whether this parsed statement must execute through a
// query path.
func (s *Statement) ReturnsRows() bool {
	return s != nil && (s.Kind == KindSelect || s.Explain ||
		s.Kind == KindInsert && s.Insert != nil && s.Insert.Returning != nil ||
		s.Kind == KindUpdate && s.Update != nil && s.Update.Returning != nil ||
		s.Kind == KindDelete && s.Delete != nil && s.Delete.Returning != nil ||
		s.Kind == KindMerge && s.Merge != nil && s.Merge.Returning != nil)
}

// Table answers the table the statement reads or writes.
func (s *Statement) Table() string {
	switch s.Kind {
	case KindInsert:
		return s.Insert.Table
	case KindUpdate:
		return s.Update.Table
	case KindDelete:
		return s.Delete.Table
	case KindMerge:
		return s.Merge.TargetTable
	case KindCreateTable:
		return s.CreateTable.Table
	case KindCreateIndex:
		return s.CreateIndex.Table
	case KindAlterTable:
		return s.AlterTable.Table
	case KindDropTable:
		return s.DropTable.Table
	case KindTruncate:
		return s.Truncate.Table
	case KindDropIndex:
		return s.DropIndex.Table
	case KindCreateView:
		return s.CreateView.Name
	case KindDropView:
		return s.DropView.Name
	case KindRefreshMaterializedView:
		return s.RefreshMaterializedView.Name
	case KindAnalyze:
		return s.AnalyzeStmt.Table
	case KindCreatePropertyGraph:
		return s.CreatePropertyGraph.Name
	case KindDropPropertyGraph:
		return s.DropPropertyGraph.Name
	case KindCreateTrigger:
		return s.CreateTrigger.Table
	case KindDropTrigger:
		return s.DropTrigger.Table
	}
	if s.Select == nil || len(s.Select.From) == 0 {
		return ""
	}
	return s.Select.From[0].Name
}

// Params answers the number of '?' placeholders in the statement.
func (s *Statement) Params() int {
	switch s.Kind {
	case KindInsert:
		return s.Insert.Params
	case KindUpdate:
		return s.Update.Params
	case KindDelete:
		return s.Delete.Params
	case KindMerge:
		return s.Merge.Params
	case KindCall:
		return s.Call.Params
	case KindCreateTable, KindCreateIndex, KindAlterTable, KindDropTable, KindTruncate, KindDropIndex,
		KindCreateView, KindDropView, KindRefreshMaterializedView, KindAnalyze,
		KindCreateSequence, KindAlterSequence, KindDropSequence,
		KindSavepoint, KindReleaseSavepoint, KindRollbackToSavepoint,
		KindCreateRole, KindAlterRole, KindDropRole, KindGrant, KindRevoke,
		KindSetRole, KindResetRole,
		KindCreateExtension, KindDropExtension,
		KindCreateFunction, KindDropFunction, KindSetConfig, KindAlterSetting,
		KindComment, KindAlterOwner, KindDo, KindCreateTrigger, KindDropTrigger,
		KindCreatePropertyGraph, KindDropPropertyGraph:
		// A DDL statement has no placeholders. A schema is not data: a type, a
		// path, and a table name are all compiled into the definition when the
		// statement is prepared, so there is nothing left for a bind to supply.
		return 0
	}
	if s.Select == nil {
		return 0
	}
	return s.Select.Params
}

// An InsertStmt is one parsed INSERT.
type InsertOverriding uint8

const (
	InsertOverridingNone InsertOverriding = iota
	InsertOverridingSystemValue
	InsertOverridingUserValue
)

type InsertStmt struct {
	// Table is the table written to.
	Table string
	// Alias is the explicit PostgreSQL-style target range name from
	// INSERT INTO table AS alias. It is empty when the target was not aliased.
	Alias string
	// AliasPos is the byte offset of Alias. It is zero when Alias is empty.
	AliasPos int
	// Overriding records OVERRIDING SYSTEM VALUE or OVERRIDING USER VALUE.
	Overriding InsertOverriding
	// Source is the query whose single output column supplies complete JSON
	// documents. It is nil for VALUES. The source tree is deliberately distinct
	// from Returning: the former is evaluated against the pre-statement
	// snapshot, while the latter is evaluated only over rows admitted for
	// publication.
	Source *SelectStmt
	// SourcePos is the byte offset of Source's leading SELECT or query-expression
	// token. Runtime source-shape errors use it when no narrower output position
	// exists.
	SourcePos int
	// Rows are the VALUES tuples in source order. Several rows in one statement
	// are one atomic batch, which is the reason multi-row VALUES exists here at
	// all rather than being sugar for a loop.
	Rows []InsertRow
	// Columns names the flat document fields synthesized by
	// INSERT INTO t (a, b) VALUES (?, ?). It is nil when VALUES carries a
	// whole JSON document.
	Columns []*PathExpr
	// ConflictTarget optionally names the one primary-key column. Execution
	// validates it against the current table schema before admitting any row.
	ConflictTarget *PathExpr
	// ConflictTargets holds all paths in a composite ON CONFLICT (c1, c2, ...) target.
	ConflictTargets []*PathExpr
	// OnConflictDoNothing makes an identity collision a skipped row instead of
	// an error. It is the deliberately narrow, atomic subset of PostgreSQL's
	// ON CONFLICT grammar supported by the storage adapter. Only primary-key
	// conflicts can be handled, whether the target is implicit or explicit.
	OnConflictDoNothing bool
	// OnConflictPos is the byte offset of ON in the authored ON CONFLICT clause.
	OnConflictPos int
	// OnConflictUpdate carries the alternative conflict action. It is nil when
	// there is no DO UPDATE clause. The parser guarantees that this and
	// OnConflictDoNothing are mutually exclusive.
	OnConflictUpdate *InsertConflictUpdate
	// Returning is the projection evaluated over the documents this INSERT
	// publishes, in VALUES order. It is nil when the statement returns no rows.
	Returning *SelectStmt
	// Params is the number of '?' placeholders.
	Params int
	// Pos is the byte offset of the table name.
	Pos int
}

// InsertConflictUpdate is the bounded assignment program of INSERT ... ON
// CONFLICT DO UPDATE. It either replaces the complete conflicting document
// from EXCLUDED."$doc", or replaces distinct declared top-level columns with
// direct values or deterministic scalar expressions over the current row and
// EXCLUDED. The two forms never mix.
type InsertConflictUpdate struct {
	// Doc is OperandExcluded naming DocumentColumn for the whole-document form.
	// It is otherwise the zero operand and Assignments is non-empty.
	Doc Operand
	// Assignments use the same direct Operand fast path as ordinary UPDATE.
	Assignments []UpdateAssignment
	// Where selects the existing-row branch before evaluating any SET value.
	// It uses the same current (0) and EXCLUDED (1) namespaces as Expr.
	Where *Expr
	// Pos is the byte offset of UPDATE and SetPos is the first assignment.
	Pos    int
	SetPos int
}

// WholeDocument reports whether the conflict action replaces the complete
// document with EXCLUDED."$doc".
func (u *InsertConflictUpdate) WholeDocument() bool {
	return u != nil && len(u.Assignments) == 0 &&
		u.Doc.Kind == OperandExcluded && u.Doc.Text == DocumentColumn
}

// HasConflictAction reports whether INSERT has either supported ON CONFLICT
// action.
func (s *InsertStmt) HasConflictAction() bool {
	return s != nil && (s.OnConflictDoNothing || s.OnConflictUpdate != nil)
}

// An InsertRow is one VALUES tuple.
type InsertRow struct {
	// Values holds either the one whole-document operand of VALUES (?) or the
	// flat field operands corresponding to InsertStmt.Columns.
	Values []Operand
	// Exprs holds optional scalar expressions for flat VALUES entries when an
	// entry is computed (e.g. NOW(), GEN_RANDOM_UUID(), ARRAY[...], 1 + 2).
	// Nil when every entry in the row is a direct literal or placeholder.
	Exprs []*ScalarExpr
	Pos   int
}

// An UpdateStmt is one parsed UPDATE. A statement either replaces the whole
// document through Doc, or applies one or more declared top-level column
// assignments. The two forms never mix.
type UpdateStmt struct {
	// Table is the table written to.
	Table string
	// Alias is the explicit target range name, accepted as either AS alias or
	// the PostgreSQL bare form. It is empty when the target was not aliased and,
	// when present, completely hides Table from every expression qualifier.
	Alias string
	// AliasPos is the byte offset of Alias. It is zero when Alias is empty.
	AliasPos int
	// Doc is the replacement document, the right-hand side of SET "$doc" = ....
	Doc Operand
	// Assignments are declared top-level column replacements. Nested JSON paths
	// remain deliberately outside the SQL table surface: JSON documents retain
	// the explicit whole-document update form.
	Assignments []UpdateAssignment
	// Filter is the equivalent SELECT whose surviving rows this statement
	// updates: "SELECT count(*) FROM Table WHERE ...", with the same WHERE.
	Filter *SelectStmt
	// OrderBy is the mutation's optional bounded-selection ordering. The
	// driver deliberately keeps it outside Filter: query.Filter evaluates a
	// filtered scan in batches, while a mutation must choose one global set of
	// keys before it publishes a batch.
	OrderBy []OrderTerm
	// Limit caps the number of selected documents. It is nil when UPDATE acts
	// on every matching document.
	Limit *Operand
	// Returning projects the replacement documents after UPDATE, in selected
	// key order. It is nil when the statement reports only RowsAffected.
	Returning *SelectStmt
	// ReturningSources lists the distinct FROM paths carried by the winning
	// join row. When present, Returning reads [postimage, source1, ...].
	ReturningSources []PathExpr
	// Key lists the target's primary key columns, when the engine knows them.
	Key []PathExpr
	// Params is the number of '?' placeholders.
	Params int
	// Pos is the byte offset of the table name.
	Pos int
	// SetPos is the byte offset of the assignment, for diagnostics.
	SetPos int
}

// UpdateAssignment replaces one declared top-level column with one scalar.
type UpdateAssignment struct {
	Column string
	Value  Operand
	Expr   *ScalarExpr
	Pos    int
}

// A DeleteStmt is one parsed DELETE.
type DeleteStmt struct {
	// Table is the table written to.
	Table string
	// Filter is the equivalent SELECT whose surviving rows this statement
	// deletes. See [UpdateStmt.Filter].
	Filter *SelectStmt
	// Key is [UpdateStmt.Key].
	Key []PathExpr
	// OrderBy and Limit have the same bounded-selection contract as
	// [UpdateStmt.OrderBy] and [UpdateStmt.Limit].
	OrderBy []OrderTerm
	Limit   *Operand
	// Returning projects the documents removed by DELETE, in selected key
	// order. It is nil when the statement reports only RowsAffected.
	Returning *SelectStmt
	// ReturningSources lists the distinct USING paths carried by the winning
	// join row. When present, Returning reads [deletedRow, source1, ...].
	ReturningSources []PathExpr
	// Params is the number of '?' placeholders.
	Params int
	// Pos is the byte offset of the table name.
	Pos int
	// All records a DELETE written without a WHERE clause. It is a separate
	// field rather than "Filter with a nil Where" so an executor cannot reach
	// "delete everything" by forgetting to look at one pointer.
	All bool
}
