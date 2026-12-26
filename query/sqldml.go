package query

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ErrInsertSelectShape reports an INSERT query source that cannot supply one
// complete JSON document per row.
var ErrInsertSelectShape = fmt.Errorf(
	"%w: INSERT SELECT source must return exactly one JSON document column",
	ErrParameterType,
)

// InsertSelectShapeError carries the source position and the observed shape.
// Adapters use Position for protocol diagnostics and errors.Is for stable
// SQLSTATE mapping.
type InsertSelectShapeError struct {
	Pos     int
	Columns int
	Type    ValueType
	Row     int
}

func (e *InsertSelectShapeError) Error() string {
	if e.Columns != 1 {
		return fmt.Sprintf("%v; source exposes %d columns", ErrInsertSelectShape, e.Columns)
	}
	if e.Row >= 0 {
		return fmt.Sprintf(
			"%v; source row %d has type %v", ErrInsertSelectShape, e.Row+1, e.Type,
		)
	}
	return fmt.Sprintf("%v; source column has type %v", ErrInsertSelectShape, e.Type)
}

func (e *InsertSelectShapeError) Unwrap() error { return ErrInsertSelectShape }
func (e *InsertSelectShapeError) Position() int { return e.Pos }

// The mutation and definition front end: a parsed INSERT, UPDATE, DELETE,
// CREATE TABLE, or CREATE INDEX lowered to the values a storage layer can act
// on.
//
// This package does not write. It has no table handle, no writer lock, and
// no opinion about durability, and adding one would make the query engine the
// owner of a transaction boundary it cannot see the other half of. What it owns
// is the half that is genuinely its: deciding which documents a statement acts
// on, and doing so with the same compiled predicate a SELECT would use.
//
// # Which documents, and why the answer is the SELECT executor's
//
// A DELETE has to remove exactly the documents the equivalent SELECT returns.
// That is not a nice property, it is the only defensible one: a store where
// "SELECT ... WHERE p" and "DELETE ... WHERE p" disagreed about a null, an
// absent path, or a NOT over either would destroy data on the disagreement.
//
// The obvious implementation — walk the parsed predicate and test each document
// — would be a second evaluator, and a second evaluator is a second set of
// answers to every question the first one already answered: three-valued
// negation, cross-type comparison order, duplicate keys resolving to the last
// occurrence, exact-decimal numeric equality. So there is no second evaluator.
// [DMLStatement.Filter] feeds documents through the compiled plan's own filter
// phase, in batches, on a scratch Segment — the identical arrangement the
// durable backend already uses to filter a batch of raw pages — and reports the
// rows it selects. The predicate that runs is the predicate a SELECT would have
// run, because it is the same compiled predicate reached through the same call.
//
// # What this costs
//
// A filtered DELETE or UPDATE is a full scan. The candidate pruning a SELECT
// gets from persistent indexes happens before the scan, against a snapshot's
// index directory, and is bound to the backend's own execution entry point;
// this path is fed documents by a caller that has already chosen how to
// enumerate them. That is a real performance difference and it is stated rather
// than hidden: a DELETE over an indexed path reads every document, where the
// SELECT with the same WHERE reads the ones the index admits.
//
// A storage adapter may still recognize equality or membership on the table's
// declared JSON primary-key path and use point reads before it calls Filter.
// The SQL AST keeps that condition as an ordinary JSON predicate, so the
// declared field remains the one identity vocabulary at every layer.

// A DMLKind names what a [DMLStatement] does.
type DMLKind uint8

const (
	// DMLInsert writes new documents whose identity is derived from the table's
	// declared JSON primary-key path.
	DMLInsert DMLKind = iota
	// DMLUpdate replaces whole documents.
	DMLUpdate
	// DMLDelete removes documents.
	DMLDelete
	// DMLMerge executes a SQL:2003 MERGE INTO statement.
	DMLMerge
	// DDLCreateTable declares a table, with or without a schema.
	DDLCreateTable
	// DDLCreateIndex declares an index over one or more paths.
	DDLCreateIndex
	// DDLAlterTable adds one schema field through an atomic schema generation.
	DDLAlterTable
	// DDLDropTable removes a table from the SQL catalog.
	DDLDropTable
	// DDLTruncate atomically replaces a table with an empty storage incarnation.
	DDLTruncate
	// DDLDropIndex atomically replaces a table without one exact index.
	DDLDropIndex
)

// String answers the statement's leading keywords.
func (k DMLKind) String() string {
	switch k {
	case DMLInsert:
		return "INSERT"
	case DMLUpdate:
		return "UPDATE"
	case DMLDelete:
		return "DELETE"
	case DMLMerge:
		return "MERGE"
	case DDLCreateTable:
		return "CREATE TABLE"
	case DDLCreateIndex:
		return "CREATE INDEX"
	case DDLAlterTable:
		return "ALTER TABLE"
	case DDLDropTable:
		return "DROP TABLE"
	case DDLTruncate:
		return "TRUNCATE"
	case DDLDropIndex:
		return "DROP INDEX"
	}
	return "?"
}

// A DMLStatement is a prepared INSERT, UPDATE, DELETE, or CREATE.
//
// It is single-consumer and not safe for concurrent use, for the same reason
// [Statement] is: it holds the filter statement whose compiler is rewound on
// every bind. A connection pool gives each connection its own.
type DMLStatement struct {
	text       string
	kind       DMLKind
	tree       *sqlast.Statement
	joinFilter *Statement
	joinKey    int // see JoinKey

	// filter is the SELECT this statement's row selection is, or nil when the
	// statement needs no predicate evaluation — an INSERT, a DELETE with no
	// WHERE, or a DDL statement.
	filter        *Statement
	filterStorage *ReadScratch
	// source is the independently compiled SELECT of INSERT ... SELECT. It is
	// never the RETURNING projection: source reads the statement snapshot and
	// RETURNING consumes only the admitted write set.
	source *Statement
	// assignmentExpressions is the one cold sidecar for computed UPDATE or
	// INSERT ... ON CONFLICT DO UPDATE right-hand sides. A DML statement can be
	// only one kind, so sharing the slot keeps direct mutations at one pointer
	// rather than widening DMLStatement for two mutually exclusive projections.
	// Ordinary UPDATE feeds it one old document. The conflict form feeds one
	// internal JSON array whose element zero is the pre-existing row and whose
	// element one is the effective EXCLUDED candidate.
	assignmentExpressions *assignmentProjection
	// insertDocumentPositions is allocated only for INSERT query sources that
	// contain placeholders on a complete-document output lineage. Each entry is
	// the authored byte position plus one; zero retains ordinary scalar meaning
	// and keeps a placeholder at byte zero representable without a second mask.
	insertDocumentPositions []int
	// insertFlatFieldOrdinals is the once-compiled encoding order for a flat
	// VALUES insert. It contains one authored ordinal per parser-validated unique
	// field, sorted by the unescaped UTF-8 key exactly as encoding/json orders
	// object keys.
	insertFlatFieldOrdinals []uint32
	// insertFlatKeyJSONBytes is the exact combined wire size of every encoded
	// object key, including quotes and encoding/json-compatible escaping. It is
	// compiled once so row execution never rescans immutable SQL identifiers.
	insertFlatKeyJSONBytes uint64
	// insertExpressions holds the plans of computed VALUES. See
	// InsertRowExpressions.
	insertExpressions map[*sqlast.InsertRow]*InsertRowExpressions
	// all marks a DELETE written without a WHERE, which acts on every document.
	// It is distinct from "filter is nil" so that no code path can arrive at
	// "every document" by failing to look at one pointer.
	all    bool
	params int
	// paramTypes is the flattened analysis-time input contract of mutation-owned
	// SELECTs (INSERT sources and UPDATE/DELETE filters). It remains nil when
	// every mutation parameter is schemaless.
	paramTypes []ParameterType
	// paramTypePositions stores the first authored byte position plus one at
	// which each mutation parameter acquired its analyzed type. It remains nil on
	// the untyped path and is used only for diagnostics.
	paramTypePositions []int
	// paramTypeTargetDefaults preserves the target-list-default provenance of
	// mutation-owned SELECTs. It is nil unless an unresolved output was finalized
	// to text during preparation.
	paramTypeTargetDefaults []bool

	// scan is the filter pass this statement's Filter hands back, retained
	// rather than minted per execution. Its batch buffers and its scratch
	// Segment are the whole cost of a filtered scan that matches nothing, and a
	// per-execution Filter made that cost proportional to the number of times
	// the statement ran instead of to the table. Retaining it is why a
	// prepared DELETE re-executed in a loop allocates a constant amount.
	scan Filter
}

// assignmentProjection owns one synthetic SELECT shell and retained source for
// computed mutation assignments. Authored UPDATE ScalarExpr nodes may be used
// directly. ON CONFLICT nodes are deep-cloned and their virtual source zero
// (current) and source one (EXCLUDED) paths are rebased beneath the matching
// element of one internal JSON array; the parser-owned tree remains unchanged.
type assignmentProjection struct {
	statement   *Statement
	tree        sqlast.SelectStmt
	columns     []sqlast.ResultColumn
	source      store.Segment
	envelope    []byte
	firstPos    int
	expressions int
}

// PrepareDML parses one non-SELECT statement and lowers everything about it
// that does not depend on a binding.
//
// It reports every error it can before anything is written: the parser's, with
// a position; and, for a statement whose row selection is a condition, every
// plan rule the compiler enforces, because the condition is compiled here
// exactly as a SELECT's would be.
//
// A SELECT is refused by name rather than accepted: it has a result schema,
// rows, and a cursor, none of which this type carries, and [PrepareStatement]
// is the entry point that does.
func PrepareDML(src string) (*DMLStatement, error) {
	tree, err := sqlast.ParseStatement(src)
	if err != nil {
		return nil, err
	}
	return PrepareParsedDML(src, tree)
}

// PrepareParsedDML lowers an already-parsed non-SELECT statement without
// parsing its source a second time.
//
// src is retained only for diagnostics. tree must be a complete, validated
// tree returned by the sql package and must not be mutated while the returned
// DMLStatement is live. The DMLStatement retains tree but does not alter it.
// If tree came from a reusable [sqlast.Parser], that Parser must not parse
// again or be released until this DMLStatement is released: parsing rewinds
// the arena that owns tree.
//
// Catalog-owning adapters use this after inspecting the AST for storage policy
// such as derived-key requirements and supported DDL.
func PrepareParsedDML(
	src string,
	tree *sqlast.Statement,
) (*DMLStatement, error) {
	return PrepareParsedDMLWithParameterTypes(src, tree, nil)
}

// PrepareParsedDMLWithParameterTypes lowers an already-parsed non-SELECT
// statement while treating each non-unspecified entry as an analysis-time input
// type for the corresponding placeholder. Only the SELECT-owned portions of a
// mutation consume the hints: INSERT query sources, UPDATE/DELETE filters,
// computed UPDATE assignments, and computed ON CONFLICT assignments.
// The slice is borrowed only for this call. Supplying nil is exactly equivalent
// to PrepareParsedDML and preserves the ordinary allocation profile.
func PrepareParsedDMLWithParameterTypes(
	src string,
	tree *sqlast.Statement,
	parameterTypes []ParameterType,
) (*DMLStatement, error) {
	return (*DMLScratch)(nil).Prepare(src, tree, parameterTypes)
}

// DMLScratch reuses lowering storage for synchronous execution. The caller
// must release the borrowed statement before the next Prepare.
type DMLScratch struct {
	statement DMLStatement
	layout    InsertFlatLayout
	filter    ReadScratch
}

func (scratch *DMLScratch) Prepare(src string, tree *sqlast.Statement, parameterTypes []ParameterType) (*DMLStatement, error) {
	if tree == nil {
		return nil, fmt.Errorf("query: PrepareParsedDML was given a nil statement")
	}
	if tree.Kind == sqlast.KindSelect {
		return nil, fmt.Errorf(
			"query: PrepareParsedDML was given a SELECT, which returns rows; use PrepareParsedStatement")
	}
	if len(parameterTypes) > tree.Params() {
		return nil, fmt.Errorf(
			"query: %d parameter type hints exceed %d placeholders: %w",
			len(parameterTypes), tree.Params(), ErrParameterType,
		)
	}
	for _, parameterType := range parameterTypes {
		if parameterType >= ParameterTypeInvalid {
			return nil, fmt.Errorf(
				"query: invalid parameter type hint %d: %w",
				parameterType, ErrParameterType,
			)
		}
	}
	var d *DMLStatement
	var layout *InsertFlatLayout
	if scratch == nil {
		d = new(DMLStatement)
		layout = new(InsertFlatLayout)
	} else {
		d = &scratch.statement
		layout = &scratch.layout
	}
	*d = DMLStatement{text: src, tree: tree, params: tree.Params()}
	if scratch != nil {
		d.filterStorage = &scratch.filter
	}
	switch tree.Kind {
	case sqlast.KindInsert:
		d.kind = DMLInsert
		if tree.Insert.Source == nil && len(tree.Insert.Columns) != 0 {
			d.insertFlatFieldOrdinals, d.insertFlatKeyJSONBytes =
				layout.Compile(tree.Insert)
		}
		if tree.Insert.Source != nil {
			sourceParamTypes := parameterTypes
			if len(sourceParamTypes) > tree.Insert.Source.Params {
				sourceParamTypes = sourceParamTypes[:tree.Insert.Source.Params]
			}
			source, err := prepareTreeWithParameterTypesPreservingUnknownOutput(
				src, tree.Insert.Source, sourceParamTypes,
			)
			if err != nil {
				return nil, err
			}
			source.planColumns(tree.Insert.Source)
			d.source = source
			if err := validateInsertSelectShape(d.source, tree.Insert); err != nil {
				d.source.Release()
				d.source = nil
				return nil, err
			}
			if len(tree.Insert.Columns) == 0 {
				if d.params != 0 {
					d.insertDocumentPositions = make([]int, d.params)
				}
				d.source.markInsertDocumentOutput(
					0, 0, d.insertDocumentPositions, 0,
				)
			}
		}
		if err := d.prepareConflictUpdateExpressions(src, parameterTypes); err != nil {
			d.Release()
			return nil, err
		}
	case sqlast.KindUpdate:
		d.kind = DMLUpdate
		if tree.Update.Filter != nil && (len(tree.Update.Filter.From) > 1 ||
			predicateNeedsStatement(tree.Update.Filter.Where) || computesManyRows(tree.Update)) {
			if err := d.prepareUpdateFromJoin(src, tree.Update, parameterTypes); err != nil {
				d.Release()
				return nil, err
			}
			// A single-table UPDATE routed here only for its WHERE
			// subqueries still has assignments over the target row alone.
			// Writers that evaluate per row (replicated targets) need them.
			if len(tree.Update.Filter.From) == 1 {
				if err := d.prepareUpdateExpressions(src, parameterTypes); err != nil {
					d.Release()
					return nil, err
				}
			}
		} else {
			if err := d.prepareFilter(
				src, tree.Update.Filter, false, parameterTypes,
			); err != nil {
				return nil, err
			}
			if err := d.prepareUpdateExpressions(src, parameterTypes); err != nil {
				d.Release()
				return nil, err
			}
		}
	case sqlast.KindDelete:
		d.kind = DMLDelete
		if tree.Delete.Filter != nil && (len(tree.Delete.Filter.From) > 1 ||
			predicateNeedsStatement(tree.Delete.Filter.Where)) {
			if err := d.prepareDeleteUsingJoin(src, tree.Delete, parameterTypes); err != nil {
				d.Release()
				return nil, err
			}
		} else if err := d.prepareFilter(
			src, tree.Delete.Filter, tree.Delete.All, parameterTypes,
		); err != nil {
			return nil, err
		}
	case sqlast.KindCreateTable:
		d.kind = DDLCreateTable
	case sqlast.KindCreateIndex:
		d.kind = DDLCreateIndex
	case sqlast.KindAlterTable:
		d.kind = DDLAlterTable
	case sqlast.KindDropTable:
		d.kind = DDLDropTable
	case sqlast.KindTruncate:
		d.kind = DDLTruncate
	case sqlast.KindDropIndex:
		d.kind = DDLDropIndex
	case sqlast.KindMerge:
		d.kind = DMLMerge
	case sqlast.KindCreatePropertyGraph, sqlast.KindDropPropertyGraph:
		return nil, sqlast.RefusePropertyGraphDDL(src, tree)
	default:
		return nil, fmt.Errorf(
			"query: PrepareParsedDML was given unsupported statement kind %d",
			tree.Kind,
		)
	}
	if err := d.prepareParameterTypes(); err != nil {
		d.Release()
		return nil, err
	}
	return d, nil
}

func validateInsertSelectShape(source *Statement, insert *sqlast.InsertStmt) error {
	columns := source.Columns()
	pos := insert.SourcePos
	if len(insert.Columns) > 0 {
		if len(columns) != len(insert.Columns) {
			return &InsertSelectShapeError{
				Pos: pos, Columns: len(columns), Row: -1,
			}
		}
		return nil
	}
	if len(columns) != 1 {
		if len(insert.Source.Columns) > 1 {
			pos = insert.Source.Columns[1].Pos
		}
		return &InsertSelectShapeError{
			Pos: pos, Columns: len(columns), Row: -1,
		}
	}
	schema := source.AppendSchema(nil)
	if len(schema) == 1 && schema[0].Type != TypeAny &&
		schema[0].Type != TypeJSON {
		if len(insert.Source.Columns) != 0 {
			pos = insert.Source.Columns[0].Pos
		}
		return &InsertSelectShapeError{
			Pos: pos, Columns: 1, Type: schema[0].Type, Row: -1,
		}
	}
	return nil
}

// predicateNeedsStatement reports whether a single-table mutation's WHERE
// must be selected by the full SELECT engine rather than the document filter.
// The document filter evaluates path predicates only: a subquery, or a scalar
// expression over the row (id % 7 = 1, length(v) > 2), is compiled into the
// statement's scalar runtime, which the filter does not run. Routing those
// through the statement keeps the selected rows exactly the rows a SELECT with
// the same WHERE returns.
func predicateNeedsStatement(e *sqlast.Expr) bool {
	return predicateHasSubquery(e) || exprHasScalar(e)
}

// computesManyRows reports whether an UPDATE computes values for rows that its
// WHERE doesn't name by primary key. One query then finds the rows and
// computes all of their values.
func computesManyRows(u *sqlast.UpdateStmt) bool {
	if len(u.Key) == 0 || u.Limit != nil || len(u.OrderBy) != 0 || namesKey(u.Filter.Where, &u.Key[0]) {
		return false
	}
	for i := range u.Assignments {
		if u.Assignments[i].Expr != nil {
			return true
		}
	}
	return false
}

// namesKey reports whether every row e accepts has one of the key values e
// lists.
func namesKey(e *sqlast.Expr, key *sqlast.PathExpr) bool {
	if e == nil || e.Negated {
		return false
	}
	switch e.Kind {
	case sqlast.ExprAnd:
		for _, kid := range e.Kids {
			if namesKey(kid, key) {
				return true
			}
		}
		return false
	case sqlast.ExprCompare:
		if e.Op != sqlast.OpEq {
			return false
		}
	case sqlast.ExprIn:
	default:
		return false
	}
	return e.Path != nil && len(e.Path.Segments) == 1 && !e.Path.Segments[0].IsIndex &&
		e.Path.Segments[0].Key == key.Segments[0].Key
}

// predicateHasSubquery reports whether a mutation's WHERE reads another
// relation through IN, EXISTS or a scalar comparison subquery. Such a
// mutation selects its rows through the relational join filter, which runs
// the subqueries against one coherent catalog snapshot; the single-table
// document filter has no catalog to run them against.
func predicateHasSubquery(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Subquery != nil {
		return true
	}
	for _, kid := range e.Kids {
		if predicateHasSubquery(kid) {
			return true
		}
	}
	return false
}

// prepareFilter compiles the statement's row selection unless the statement
// acts on every document.
func (d *DMLStatement) prepareFilter(
	src string,
	tree *sqlast.SelectStmt,
	all bool,
	parameterTypes []ParameterType,
) error {
	d.all = all
	if tree == nil || all {
		return nil
	}
	filter, err := d.filterStorage.prepare(src, tree, parameterTypes)
	if err != nil {
		return err
	}
	d.filter = filter
	return nil
}

// JoinFilter returns the compiled multi-table SELECT statement for UPDATE ... FROM
// or DELETE ... USING, or nil for single-table mutations.
func (d *DMLStatement) JoinFilter() *Statement {
	if d == nil {
		return nil
	}
	return d.joinFilter
}

// JoinKey is the number of primary key columns JoinFilter selects in place of
// the target row, or 0 when it selects the row. The first is in cell 0 and the
// others are the last cells.
func (d *DMLStatement) JoinKey() int {
	if d == nil {
		return 0
	}
	return d.joinKey
}

// joinTarget surrounds cols with what names the target row of a match.
func (d *DMLStatement) joinTarget(key []sqlast.PathExpr, pos int, cols []sqlast.ResultColumn) []sqlast.ResultColumn {
	d.joinKey = len(key)
	out := make([]sqlast.ResultColumn, 0, max(1, len(key))+len(cols))
	if len(key) == 0 {
		out = append(out, sqlast.ResultColumn{Path: &sqlast.PathExpr{Source: 0, Pos: pos}, Pos: pos})
		return append(out, cols...)
	}
	out = append(out, sqlast.ResultColumn{Path: &key[0], Pos: pos})
	out = append(out, cols...)
	for i := range key[1:] {
		out = append(out, sqlast.ResultColumn{Path: &key[1+i], Pos: pos})
	}
	return out
}

func (d *DMLStatement) prepareDeleteUsingJoin(
	src string,
	del *sqlast.DeleteStmt,
	parameterTypes []ParameterType,
) error {
	proj := *del.Filter
	proj.Columns = d.joinTarget(del.Key, del.Pos, nil)
	stmt, err := prepareTreeWithParameterTypes(src, &proj, parameterTypes)
	if err != nil {
		return err
	}
	stmt.planColumns(&proj)
	d.joinFilter = stmt
	return nil
}

func (d *DMLStatement) prepareUpdateFromJoin(
	src string,
	upd *sqlast.UpdateStmt,
	parameterTypes []ParameterType,
) error {
	proj := *upd.Filter
	cols := make([]sqlast.ResultColumn, 0, len(upd.Assignments)+len(upd.ReturningSources))
	for i := range upd.Assignments {
		a := &upd.Assignments[i]
		if a.Expr != nil {
			cols = append(cols, sqlast.ResultColumn{Scalar: a.Expr, Pos: a.Pos})
		} else if a.Value.Kind == sqlast.OperandNull || a.Value.Kind == sqlast.OperandDefault {
			cols = append(cols, sqlast.ResultColumn{
				Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarNull, Pos: a.Pos},
				Pos:    a.Pos,
			})
		} else {
			cols = append(cols, sqlast.ResultColumn{
				Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: a.Value, Pos: a.Pos},
				Pos:    a.Pos,
			})
		}
	}
	for i := range upd.ReturningSources {
		path := &upd.ReturningSources[i]
		cols = append(cols, sqlast.ResultColumn{Path: path, Pos: path.Pos})
	}
	proj.Columns = d.joinTarget(upd.Key, upd.Pos, cols)
	stmt, err := prepareTreeWithParameterTypes(src, &proj, parameterTypes)
	if err != nil {
		return err
	}
	stmt.planColumns(&proj)
	d.joinFilter = stmt
	return nil
}

// prepareUpdateExpressions compiles every computed SET right-hand side as one
// projection over the UPDATE target relation. The mutation filter is omitted:
// writers have already selected and locked the exact old document supplied to
// EvaluateUpdateExpressions. Keeping all expression columns in one Statement
// is the structural guarantee that no assignment can observe an earlier one.
func (d *DMLStatement) prepareUpdateExpressions(
	src string,
	parameterTypes []ParameterType,
) error {
	if d == nil || d.tree == nil || d.tree.Kind != sqlast.KindUpdate ||
		d.tree.Update == nil {
		return nil
	}
	assignments := d.tree.Update.Assignments
	count := 0
	for i := range assignments {
		switch {
		case assignments[i].Expr != nil &&
			assignments[i].Value.Kind != sqlast.OperandExpression:
			return fmt.Errorf(
				"query: UPDATE assignment %q carries an expression without the expression operand marker",
				assignments[i].Column,
			)
		case assignments[i].Expr == nil &&
			assignments[i].Value.Kind == sqlast.OperandExpression:
			return fmt.Errorf(
				"query: UPDATE assignment %q has an expression operand marker without an expression",
				assignments[i].Column,
			)
		case assignments[i].Expr != nil:
			count++
		}
	}
	if count == 0 {
		return nil
	}
	if d.tree.Update.Filter == nil || len(d.tree.Update.Filter.From) != 1 {
		return fmt.Errorf(
			"query: computed UPDATE assignments require one target relation",
		)
	}
	projection := &assignmentProjection{
		columns:  make([]sqlast.ResultColumn, 0, count),
		firstPos: -1,
	}
	for i := range assignments {
		if assignments[i].Expr == nil {
			continue
		}
		if projection.firstPos < 0 {
			projection.firstPos = assignments[i].Expr.Pos
		}
		projection.columns = append(
			projection.columns,
			sqlast.ResultColumn{
				Scalar: assignments[i].Expr,
				Alias:  assignments[i].Column,
				Pos:    assignments[i].Expr.Pos,
			},
		)
	}
	projection.tree = sqlast.SelectStmt{
		Columns: projection.columns,
		From:    d.tree.Update.Filter.From,
		Params:  d.params,
	}
	prepared, err := prepareTreeWithParameterTypes(
		src, &projection.tree, parameterTypes,
	)
	if err != nil {
		return err
	}
	projection.statement = prepared
	d.assignmentExpressions = projection
	return nil
}

// prepareConflictUpdateExpressions compiles every computed ON CONFLICT SET
// right-hand side as one projection over a virtual pair of rows. Parser-owned
// paths use Source 0 for the current row and Source 1 for EXCLUDED. The query
// executor consumes one physical source, so the cloned projection rebases
// those paths beneath elements zero and one of an internal JSON array.
func (d *DMLStatement) prepareConflictUpdateExpressions(
	src string,
	parameterTypes []ParameterType,
) error {
	if d == nil || d.tree == nil || d.tree.Kind != sqlast.KindInsert ||
		d.tree.Insert == nil || d.tree.Insert.OnConflictUpdate == nil {
		return nil
	}
	action := d.tree.Insert.OnConflictUpdate
	assignments := action.Assignments
	count := 0
	for i := range assignments {
		switch {
		case assignments[i].Expr != nil &&
			assignments[i].Value.Kind != sqlast.OperandExpression:
			return fmt.Errorf(
				"query: ON CONFLICT assignment %q carries an expression without the expression operand marker",
				assignments[i].Column,
			)
		case assignments[i].Expr == nil &&
			assignments[i].Value.Kind == sqlast.OperandExpression:
			return fmt.Errorf(
				"query: ON CONFLICT assignment %q has an expression operand marker without an expression",
				assignments[i].Column,
			)
		case assignments[i].Expr != nil:
			count++
		}
	}
	if count == 0 && action.Where == nil {
		return nil
	}

	projection := &assignmentProjection{
		columns:     make([]sqlast.ResultColumn, 0, count),
		firstPos:    -1,
		expressions: count,
	}
	// The private array envelope adds exactly one container above each input.
	// Preserve the public per-document depth boundary instead of rejecting a
	// row at vibejson's default limit solely because of that implementation
	// detail.
	projection.source.Options.MaxDepth = vibejson.DefaultMaxDepth + 1
	for i := range assignments {
		if assignments[i].Expr == nil {
			continue
		}
		if projection.firstPos < 0 {
			projection.firstPos = assignments[i].Expr.Pos
		}
		expression, err := cloneConflictScalarExpression(assignments[i].Expr)
		if err != nil {
			return err
		}
		projection.columns = append(
			projection.columns,
			sqlast.ResultColumn{
				Scalar: expression,
				Alias:  assignments[i].Column,
				Pos:    assignments[i].Expr.Pos,
			},
		)
	}
	if count == 0 {
		// A guard-only action still needs a one-row selector. This private unit
		// output is never an assignment or a public RETURNING column.
		projection.columns = append(projection.columns, sqlast.ResultColumn{Scalar: &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}}})
	}
	if projection.firstPos < 0 && action.Where != nil {
		projection.firstPos = action.Where.Pos
	}
	guard, err := cloneConflictPredicate(action.Where)
	if err != nil {
		return err
	}
	projection.tree = sqlast.SelectStmt{
		Where:   guard,
		Columns: projection.columns,
		From: []sqlast.TableRef{{
			Name:     d.tree.Insert.Table,
			Alias:    "__vibedb_conflict_input",
			HasAlias: true,
			Pos:      d.tree.Insert.Pos,
		}},
		Params: d.params,
	}
	prepared, err := prepareTreeWithParameterTypes(
		src, &projection.tree, parameterTypes,
	)
	if err != nil {
		return err
	}
	projection.statement = prepared
	d.assignmentExpressions = projection
	return nil
}

// cloneConflictScalarExpression owns the complete executable tree because the
// prepared projection must retain rebased paths for every later bind. Mutating
// the parser tree temporarily is not sound: Statement keeps the AST and may
// lower it again when placeholders are rebound.
func cloneConflictScalarExpression(
	expression *sqlast.ScalarExpr,
) (*sqlast.ScalarExpr, error) {
	if expression == nil {
		return nil, nil
	}
	clone := *expression
	var err error
	clone.Path, err = cloneConflictPath(expression.Path)
	if err != nil {
		return nil, err
	}
	clone.Left, err = cloneConflictScalarExpression(expression.Left)
	if err != nil {
		return nil, err
	}
	clone.Right, err = cloneConflictScalarExpression(expression.Right)
	if err != nil {
		return nil, err
	}
	clone.Else, err = cloneConflictScalarExpression(expression.Else)
	if err != nil {
		return nil, err
	}
	if len(expression.Whens) != 0 {
		clone.Whens = make([]sqlast.ScalarWhen, len(expression.Whens))
		for i := range expression.Whens {
			clone.Whens[i] = expression.Whens[i]
			clone.Whens[i].Predicate, err = cloneConflictPredicate(
				expression.Whens[i].Predicate,
			)
			if err != nil {
				return nil, err
			}
			clone.Whens[i].Match, err = cloneConflictScalarExpression(
				expression.Whens[i].Match,
			)
			if err != nil {
				return nil, err
			}
			clone.Whens[i].Result, err = cloneConflictScalarExpression(
				expression.Whens[i].Result,
			)
			if err != nil {
				return nil, err
			}
		}
	}
	return &clone, nil
}

func cloneConflictPredicate(expression *sqlast.Expr) (*sqlast.Expr, error) {
	if expression == nil {
		return nil, nil
	}
	if expression.Subquery != nil {
		return nil, fmt.Errorf(
			"query: ON CONFLICT assignment expressions cannot contain a subquery",
		)
	}
	clone := *expression
	if len(expression.List) != 0 {
		clone.List = slices.Clone(expression.List)
	}
	var err error
	clone.Path, err = cloneConflictPath(expression.Path)
	if err != nil {
		return nil, err
	}
	clone.RightPath, err = cloneConflictPath(expression.RightPath)
	if err != nil {
		return nil, err
	}
	clone.ScalarLeft, err = cloneConflictScalarExpression(expression.ScalarLeft)
	if err != nil {
		return nil, err
	}
	clone.ScalarRight, err = cloneConflictScalarExpression(expression.ScalarRight)
	if err != nil {
		return nil, err
	}
	if len(expression.Kids) != 0 {
		clone.Kids = make([]*sqlast.Expr, len(expression.Kids))
		for i := range expression.Kids {
			clone.Kids[i], err = cloneConflictPredicate(expression.Kids[i])
			if err != nil {
				return nil, err
			}
		}
	}
	return &clone, nil
}

func cloneConflictPath(path *sqlast.PathExpr) (*sqlast.PathExpr, error) {
	if path == nil {
		return nil, nil
	}
	if path.Source == sqlast.ConflictUnresolvedSource {
		return nil, fmt.Errorf(
			"query: ON CONFLICT assignment path %q at byte %d requires catalog binding before query preparation",
			path.Spec(), path.Pos,
		)
	}
	if path.Source < 0 || path.Source > 1 {
		return nil, fmt.Errorf(
			"query: ON CONFLICT assignment path at byte %d names virtual source %d, want current row (0) or EXCLUDED (1)",
			path.Pos, path.Source,
		)
	}
	clone := *path
	clone.Source = 0
	clone.MergedUsing = 0
	clone.Segments = make([]sqlast.Segment, len(path.Segments)+1)
	clone.Segments[0] = sqlast.Segment{Index: path.Source, IsIndex: true}
	copy(clone.Segments[1:], path.Segments)
	return &clone, nil
}

// Kind reports what the statement does.
func (d *DMLStatement) Kind() DMLKind { return d.kind }

// Table returns the table the statement acts on.
func (d *DMLStatement) Table() string { return d.tree.Table() }

// NumParams returns the number of '?' placeholders.
func (d *DMLStatement) NumParams() int { return d.params }

// ParameterType reports the SQL input domain inferred for one mutation
// placeholder by its prepared source or filter. The lookup is allocation-free.
func (d *DMLStatement) ParameterType(index int) ParameterType {
	if d == nil || index < 0 || index >= d.params {
		return ParameterTypeInvalid
	}
	if index >= len(d.paramTypes) {
		return ParameterTypeUnspecified
	}
	return d.paramTypes[index]
}

// ParameterTypePosition reports the zero-based authored byte offset at which a
// mutation placeholder acquired its analyzed type. A declared-only,
// unspecified, or out-of-range parameter returns -1.
func (d *DMLStatement) ParameterTypePosition(index int) int {
	if d == nil || index < 0 || index >= d.params ||
		index >= len(d.paramTypePositions) || d.paramTypePositions[index] == 0 {
		return -1
	}
	return d.paramTypePositions[index] - 1
}

// ParameterTypeTargetDefault reports whether a mutation parameter's type came
// only from PostgreSQL's final unresolved-target coercion.
func (d *DMLStatement) ParameterTypeTargetDefault(index int) bool {
	return d != nil && index >= 0 && index < d.params &&
		index < len(d.paramTypeTargetDefaults) &&
		d.paramTypeTargetDefaults[index]
}

func (d *DMLStatement) prepareParameterTypes() error {
	if d == nil || d.params == 0 {
		return nil
	}
	var assignmentExpressions *Statement
	if d.assignmentExpressions != nil {
		assignmentExpressions = d.assignmentExpressions.statement
	}
	children := [4]*Statement{d.source, d.filter, d.joinFilter, assignmentExpressions}
	for _, child := range children {
		if child == nil || len(child.paramTypes) == 0 {
			continue
		}
		for local, paramType := range child.paramTypes {
			if paramType == ParameterTypeUnspecified {
				continue
			}
			absolute := child.paramBase + local
			if absolute < 0 || absolute >= d.params {
				return fmt.Errorf(
					"query: mutation parameter ordinal %d is outside %d parameters: %w",
					absolute, d.params, ErrParameterType,
				)
			}
			if d.paramTypes == nil {
				d.paramTypes = make([]ParameterType, d.params)
			}
			existing := d.paramTypes[absolute]
			if existing != ParameterTypeUnspecified && existing != paramType {
				return fmt.Errorf(
					"query: mutation parameter %d is inferred as both %s and %s: %w",
					absolute+1, existing, paramType, ErrParameterType,
				)
			}
			d.paramTypes[absolute] = paramType
			if child.ParameterTypeTargetDefault(local) {
				if d.paramTypeTargetDefaults == nil {
					d.paramTypeTargetDefaults = make([]bool, d.params)
				}
				d.paramTypeTargetDefaults[absolute] = true
			} else if absolute < len(d.paramTypeTargetDefaults) {
				d.paramTypeTargetDefaults[absolute] = false
			}
			if position := child.ParameterTypePosition(local); position >= 0 {
				if d.paramTypePositions == nil {
					d.paramTypePositions = make([]int, d.params)
				}
				encoded := position + 1
				if d.paramTypePositions[absolute] == 0 ||
					encoded < d.paramTypePositions[absolute] {
					d.paramTypePositions[absolute] = encoded
				}
			}
		}
	}
	return nil
}

// SQL returns the statement text as it was prepared.
func (d *DMLStatement) SQL() string { return d.text }

// Tree exposes the parsed statement, which a storage layer reads to find out
// what to write.
//
// Handing the tree back rather than re-describing it in this package's own
// vocabulary is deliberate. Every field a writer needs — the documents an
// INSERT carries, the replacement an UPDATE assigns, the paths a CREATE INDEX
// names — is already an exported, documented field of a type in sql, and a
// parallel set of accessors here would be a second description of one thing,
// with a second place for a field to be forgotten.
func (d *DMLStatement) Tree() *sqlast.Statement { return d.tree }

// InsertSource returns the independently prepared query source of INSERT ...
// SELECT, or nil for every VALUES insert and other statement kind.
func (d *DMLStatement) InsertSource() *Statement {
	if d == nil || d.kind != DMLInsert {
		return nil
	}
	return d.source
}

// InsertFlatFieldOrdinals returns the immutable sorted field order compiled for
// INSERT ... VALUES with an explicit column list.
// The capacity-clamped slice aliases the statement and remains valid only until
// Release. Whole-document and INSERT ... SELECT statements return nil.
func (d *DMLStatement) InsertFlatFieldOrdinals() []uint32 {
	if d == nil || len(d.insertFlatFieldOrdinals) == 0 {
		return nil
	}
	return d.insertFlatFieldOrdinals[:len(d.insertFlatFieldOrdinals):len(d.insertFlatFieldOrdinals)]
}

// InsertFlatKeyJSONBytes returns the exact combined encoded size of the flat
// INSERT field names. Whole-document and INSERT ... SELECT statements return
// zero.
func (d *DMLStatement) InsertFlatKeyJSONBytes() uint64 {
	if d == nil {
		return 0
	}
	return d.insertFlatKeyJSONBytes
}

var insertFlatKeyEncoder = func() vibejson.Encoder[string] {
	encoder, err := vibejson.CompileEncoder[string](vibejson.EncoderOptions{})
	if err != nil {
		panic(fmt.Sprintf("query: compile flat INSERT key encoder: %v", err))
	}
	return encoder
}()

// InsertFlatLayout holds reusable sort and escaping scratch for flat row
// encoders. It never keeps a pointer to the source statement.
type InsertFlatLayout struct {
	ordinals  []uint32
	workspace []byte
}

// Compile returns the field order (borrowed until the next call) and the
// encoded byte count for all keys of an already validated flat INSERT.
func (l *InsertFlatLayout) Compile(insert *sqlast.InsertStmt) ([]uint32, uint64) {
	n := len(insert.Columns)
	if cap(l.ordinals) < n {
		l.ordinals = make([]uint32, n)
	}
	ordinals := l.ordinals[:n]
	var keyJSONBytes uint64
	workspace := l.workspace
	for index := range ordinals {
		ordinals[index] = uint32(index)
		key := &insert.Columns[index].Segments[0].Key
		var err error
		workspace, err = insertFlatKeyEncoder.AppendJSON(workspace[:0], key)
		if err != nil {
			panic(fmt.Sprintf("query: encode validated flat INSERT key: %v", err))
		}
		keyJSONBytes += uint64(len(workspace))
	}
	slices.SortFunc(ordinals, func(left, right uint32) int {
		leftKey := insert.Columns[left].Segments[0].Key
		rightKey := insert.Columns[right].Segments[0].Key
		if order := cmp.Compare(leftKey, rightKey); order != 0 {
			return order
		}
		return cmp.Compare(left, right)
	})
	if cap(workspace) <= 4096 {
		l.workspace = workspace[:0]
	}
	return ordinals, keyJSONBytes
}

// RowSelection says how a mutation chooses the rows it changes. "No WHERE"
// and "a WHERE the row filter cannot evaluate" are separate values, so a
// writer cannot take the second for the first and change every row.
type RowSelection uint8

const (
	// SelectsNoRows is the zero value: INSERT, MERGE and DDL choose no rows
	// of a table through a WHERE. A writer holding one has nothing to scan.
	SelectsNoRows RowSelection = iota
	// SelectsEveryRow is an UPDATE or DELETE with no WHERE.
	SelectsEveryRow
	// SelectsByRowFilter is a WHERE of path predicates over one table, which
	// [DMLStatement.Filter] evaluates exactly.
	SelectsByRowFilter
	// SelectsByStatement is a WHERE only the full engine can evaluate: it
	// computes over a column, reads another relation, or joins one. The rows
	// come from [DMLStatement.JoinFilter]; the row filter refuses it.
	SelectsByStatement
)

func (s RowSelection) String() string {
	switch s {
	case SelectsEveryRow:
		return "every row"
	case SelectsByRowFilter:
		return "row filter"
	case SelectsByStatement:
		return "statement"
	}
	return "no rows"
}

// RowSelection reports how the statement chooses its rows. A writer switches
// on it and refuses the values it does not handle.
//
// A storage adapter can answer equality or membership on the declared primary
// key with point reads before opening a scan. That is an execution
// optimization over the ordinary Filter tree, not a second AST lane.
func (d *DMLStatement) RowSelection() RowSelection {
	switch {
	case d.joinFilter != nil:
		return SelectsByStatement
	case d.filter != nil:
		if d.filter.tree != nil && d.filter.tree.Where == nil {
			return SelectsEveryRow
		}
		return SelectsByRowFilter
	case d.all:
		return SelectsEveryRow
	}
	return SelectsNoRows
}

// HasUpdateExpressions reports whether UPDATE carries at least one computed
// SET right-hand side. Direct literal, placeholder, and NULL assignments do
// not require this evaluator.
func (d *DMLStatement) HasUpdateExpressions() bool {
	return d != nil && d.kind == DMLUpdate && d.assignmentExpressions != nil
}

// ValidateUpdateExpressionBindings binds the computed assignment projection
// without reading a row. Writers call it before row selection so parameter
// count, type, cast, and lowering failures do not depend on whether WHERE
// happens to match a document.
func (d *DMLStatement) ValidateUpdateExpressionBindings(args []any) error {
	if d == nil || d.kind != DMLUpdate {
		return fmt.Errorf("query: computed UPDATE assignments require an UPDATE statement")
	}
	if d.assignmentExpressions == nil {
		return nil
	}
	return d.assignmentExpressions.statement.bind(args)
}

// HasConflictUpdateExpressions reports whether INSERT ... ON CONFLICT DO
// UPDATE carries a WHERE condition or a computed SET right-hand side.
// Unguarded direct assignments retain the direct materialization path.
func (d *DMLStatement) HasConflictUpdateExpressions() bool {
	return d != nil && d.kind == DMLInsert &&
		d.assignmentExpressions != nil
}

// ConflictUpdateExpressionCount reports how many computed conflict
// assignments are emitted by EvaluateConflictUpdateExpressions. Direct
// assignments are not included.
func (d *DMLStatement) ConflictUpdateExpressionCount() int {
	if d == nil || d.kind != DMLInsert || d.assignmentExpressions == nil {
		return 0
	}
	return d.assignmentExpressions.expressions
}

// FirstConflictUpdateExpressionPosition returns the authored byte position of
// the first computed conflict SET right-hand side, otherwise its WHERE
// condition, or -1 when neither exists.
// Distributed lanes use it for positioned fail-closed diagnostics.
func (d *DMLStatement) FirstConflictUpdateExpressionPosition() int {
	if d == nil || d.kind != DMLInsert || d.assignmentExpressions == nil {
		return -1
	}
	return d.assignmentExpressions.firstPos
}

// ValidateConflictUpdateExpressionBindings binds the conflict-assignment
// projection without reading either row. Writers call it before probing for a
// collision so parameter failures do not depend on whether a candidate
// happens to take the conflict branch.
func (d *DMLStatement) ValidateConflictUpdateExpressionBindings(
	args []any,
) error {
	if d == nil || d.kind != DMLInsert {
		return fmt.Errorf(
			"query: computed ON CONFLICT assignments require an INSERT statement",
		)
	}
	if d.assignmentExpressions == nil {
		return nil
	}
	return d.assignmentExpressions.statement.bind(args)
}

// EvaluateUpdateExpressions runs every computed SET right-hand side over one
// pre-update document and returns their values in computed-assignment order.
// The returned cursor and its cells borrow e and remain valid only until e is
// used again. Callers must consume exactly one row before the next evaluation.
// maxDocumentBytes bounds the retained source row before it is copied.
func (d *DMLStatement) EvaluateUpdateExpressions(
	e *Exec,
	document []byte,
	args []any,
	maxDocumentBytes int,
) (Cursor, error) {
	if d == nil || d.kind != DMLUpdate || d.assignmentExpressions == nil {
		return Cursor{}, fmt.Errorf("query: UPDATE has no computed assignments")
	}
	if e == nil {
		return Cursor{}, fmt.Errorf("query: computed UPDATE assignments require a non-nil Exec")
	}
	// The preceding filter or assignment result may still borrow the retained
	// source. End that lifetime before Reset reuses its backing storage.
	clearExecBorrowedViews(e)
	e.Stats = ExecStats{}
	if maxDocumentBytes <= 0 || len(document) > maxDocumentBytes {
		return Cursor{}, fmt.Errorf(
			"query: UPDATE expression source document has %d bytes, limit %d",
			len(document), maxDocumentBytes,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	projection := d.assignmentExpressions
	projection.source.Reset()
	if _, err := projection.source.Append(document); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: append UPDATE expression source document: %w", err,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	return evaluateAssignmentProjection(e, projection, args, "UPDATE", false)
}

// EvaluateConflictUpdateExpressions filters the row through the conflict WHERE
// condition, then runs every computed conflict SET right-hand side over
// one current document and its effective EXCLUDED
// candidate. Both namespaces are projected together, so every assignment sees
// the same two pre-update rows and cannot observe an earlier assignment.
//
// The returned cursor and its cells borrow e and remain valid only until e is
// used again. A false or unknown condition returns zero rows. A true condition
// returns the computed assignments, or one private unit column when every SET
// value uses direct materialization. ConflictUpdateExpressionCount excludes that
// unit column. maxDocumentBytes bounds each input before envelope growth.
func (d *DMLStatement) EvaluateConflictUpdateExpressions(
	e *Exec,
	current []byte,
	excluded []byte,
	args []any,
	maxDocumentBytes int,
) (Cursor, error) {
	if d == nil || d.kind != DMLInsert ||
		d.assignmentExpressions == nil {
		return Cursor{}, fmt.Errorf(
			"query: INSERT has no computed ON CONFLICT assignments",
		)
	}
	if e == nil {
		return Cursor{}, fmt.Errorf(
			"query: computed ON CONFLICT assignments require a non-nil Exec",
		)
	}
	// A prior conflict projection may still lend cells backed by source. End
	// that lifetime before either Reset or envelope reuse can invalidate it.
	clearExecBorrowedViews(e)
	e.Stats = ExecStats{}
	if maxDocumentBytes <= 0 || len(current) > maxDocumentBytes {
		return Cursor{}, fmt.Errorf(
			"query: ON CONFLICT expression current document has %d bytes, limit %d",
			len(current), maxDocumentBytes,
		)
	}
	if len(excluded) > maxDocumentBytes {
		return Cursor{}, fmt.Errorf(
			"query: ON CONFLICT expression EXCLUDED document has %d bytes, limit %d",
			len(excluded), maxDocumentBytes,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	// Validate the two namespaces independently before concatenation. Validating
	// only the envelope is insufficient: current="1,2" and excluded="3" form
	// the valid array [1,2,3] but would silently bind EXCLUDED to the injected
	// second current value.
	if err := vibejson.Validate(current); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: invalid ON CONFLICT current document: %w", err,
		)
	}
	if err := vibejson.Validate(excluded); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: invalid ON CONFLICT EXCLUDED document: %w", err,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	const envelopeSyntaxBytes = 3 // '[', ',', ']'
	maxInt := int(^uint(0) >> 1)
	if len(current) > maxInt-envelopeSyntaxBytes ||
		len(excluded) > maxInt-envelopeSyntaxBytes-len(current) {
		return Cursor{}, fmt.Errorf(
			"query: ON CONFLICT expression source envelope exceeds the address space",
		)
	}
	needed := len(current) + len(excluded) + envelopeSyntaxBytes
	projection := d.assignmentExpressions
	if cap(projection.envelope) < needed {
		projection.envelope = make([]byte, 0, needed)
	} else {
		projection.envelope = projection.envelope[:0]
	}
	projection.envelope = append(projection.envelope, '[')
	projection.envelope = append(projection.envelope, current...)
	projection.envelope = append(projection.envelope, ',')
	projection.envelope = append(projection.envelope, excluded...)
	projection.envelope = append(projection.envelope, ']')
	if err := cancellationError(e.Options.Cancel); err != nil {
		projection.envelope = projection.envelope[:0]
		return Cursor{}, err
	}
	projection.source.Reset()
	if _, err := projection.source.Append(projection.envelope); err != nil {
		return Cursor{}, fmt.Errorf(
			"query: append ON CONFLICT expression source envelope: %w", err,
		)
	}
	if err := cancellationError(e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	return evaluateAssignmentProjection(e, projection, args, "ON CONFLICT", d.tree.Insert.OnConflictUpdate.Where != nil)
}

func evaluateAssignmentProjection(
	e *Exec,
	projection *assignmentProjection,
	args []any,
	clause string,
	allowEmpty bool,
) (Cursor, error) {
	cursor, _, err := projection.statement.RunIntermediateInto(
		e, FromSegment(&projection.source), args,
	)
	if err != nil {
		return Cursor{}, err
	}
	if (e.Result.RowCount != 1 && !(allowEmpty && e.Result.RowCount == 0)) || len(e.Result.Columns) != len(projection.columns) {
		clearExecBorrowedViews(e)
		return Cursor{}, fmt.Errorf(
			"query: %s assignment projection produced %d row(s) and %d column(s), want 1 row and %d columns: %w",
			clause, e.Result.RowCount, len(e.Result.Columns),
			len(projection.columns), ErrScalarResultShape,
		)
	}
	for i := range e.Result.Columns {
		if len(e.Result.Columns[i].Cells) != e.Result.RowCount {
			rows, cells := e.Result.RowCount, len(e.Result.Columns[i].Cells)
			clearExecBorrowedViews(e)
			return Cursor{}, &ScalarResultShapeError{
				Dependency: i, Rows: rows, Cells: cells,
			}
		}
	}
	return cursor, nil
}

// Release drops the buffers the statement retains, invalidating its plan.
func (d *DMLStatement) Release() {
	if d == nil {
		return
	}
	if !d.filterStorage.take(d.filter, true) {
		d.filter.Release()
	}
	d.joinFilter.Release()
	d.source.Release()
	if d.assignmentExpressions != nil {
		d.assignmentExpressions.statement.Release()
		*d.assignmentExpressions = assignmentProjection{}
	}
	d.scan.Release()
	for _, expressions := range d.insertExpressions {
		if expressions != nil {
			expressions.Release()
		}
	}
	*d = DMLStatement{}
}

// Document resolves a document operand to the JSON bytes to store.
//
// Bound byte slices pass through by reference because storage copies them
// when recording the write. String parameters, reusable text slots and SQL
// literals require a copy to produce owned bytes.
//
// The copy is deliberate, and the alternative was available: this package
// already holds an unsafe read-only view helper, and the parsed statement owns
// its text for as long as any execution of it. What that argument does not
// cover is what happens after Release — an unsafe view retained by a store that
// did not copy would outlive the arena it points into, and "every write
// primitive copies" is a property of four call sites in two packages rather
// than something the type system holds. One allocation on a shape that is not
// the hot one, in exchange for not depending on that, is the right trade.
func (d *DMLStatement) Document(o sqlast.Operand, args []any) ([]byte, error) {
	switch o.Kind {
	case sqlast.OperandJSON, sqlast.OperandString:
		return []byte(o.Text), nil
	case sqlast.OperandParam:
		if o.Ordinal >= len(args) {
			return nil, fmt.Errorf("query: placeholder %d was not bound", o.Ordinal+1)
		}
		arg := args[o.Ordinal]
		// The gateway binds text through reusable string slots.
		if slot, ok := arg.(*string); ok {
			if slot != nil {
				return []byte(*slot), nil
			}
			arg = nil
		}
		switch v := arg.(type) {
		case []byte:
			return v, nil
		case string:
			return []byte(v), nil
		case nil:
			return nil, fmt.Errorf(
				"query: a document was bound to NULL; to store the JSON value null, bind the two bytes \"null\"")
		default:
			return nil, fmt.Errorf(
				"query: a document was bound to %T; bind a []byte or a string holding JSON text", v)
		}
	}
	return nil, fmt.Errorf("query: a document must be JSON text, a quoted string, or a placeholder")
}

// --- the filter scan ---------------------------------------------------------

// scanBatch is how many documents one filter pass covers.
//
// It is the same order as the durable backend's own batch and for the same
// reason: the scratch Segment holding the batch, the columns extracted from it,
// and the selection written back all want to stay in cache, and a batch large
// enough to spill them turns a filter pass into a memory-bandwidth problem. A
// batch far smaller would pay the per-pass setup — the Segment reset, the
// column classification — once per handful of documents instead of once per
// cache-sized run.
const scanBatch = 256

// scanBatchBytes bounds a batch by its document bytes as well as its count, so
// a collection of megabyte documents does not build a 256-megabyte scratch
// Segment to filter 256 rows.
const scanBatchBytes = 1 << 20

// A Filter feeds documents through a prepared statement's WHERE and reports the
// ones it selects.
//
// A caller enumerates its own table — which is the only arrangement that
// works for both an in-memory snapshot and a page-backed one, and the only one
// that lets a caller overlay a transaction's own uncommitted writes on the scan
// — and hands each document to [Filter.Add]. Matching documents are reported to
// the visit function in the order they were added.
//
// Both key and doc are copied on the way in, so a caller may hand over the
// borrowed bytes a page-backed scan yields without cloning them first. They are
// []byte rather than string for exactly that reason: a durable scan hands its
// callback borrowed bytes, and a string parameter would make every document in
// the table pay one heap allocation to be rejected by the predicate. The
// key and doc a visit receives borrow the Filter's own batch buffers and are
// valid until the next Add; a visitor that keeps either copies it.
//
// A Filter is single-consumer and is owned by the [DMLStatement] that made it:
// its batch buffers and scratch Segment are retained across executions, which
// is what keeps a prepared mutation's scan cost constant rather than
// proportional to how many times it has run, and which means one statement has
// exactly one Filter at a time. It borrows the [Exec] it was made with and
// stays valid until that Exec is reused by anything else.
type Filter struct {
	plan      *plan
	statement *Statement
	e         *Exec
	docs      store.Segment
	visit     func(key, doc []byte) error

	// The pending batch: keys packed end to end in keyBuf with one end-offset
	// per row in keyEnds, and documents likewise in buf and ends. All four are
	// retained across batches, so a warmed Filter reuses them and a scan that
	// rejects every document allocates nothing at all.
	keyBuf  []byte
	keyEnds []int
	buf     []byte
	ends    []int
	err     error
	masks   []store.Mask
}

// Candidates returns the rows of snapshot that its indexes allow the filter
// to select, and false when no index narrows them. The caller still offers
// each one to [Filter.Add]. The masks are valid until the filter's next use.
func (f *Filter) Candidates(snapshot *durable.Snapshot) ([]store.Mask, bool, error) {
	if f.plan == nil || f.err != nil {
		return nil, false, f.err
	}
	memoryBytes, err := normalizeHeapMemoryBytes(f.e.Options)
	if err != nil {
		return nil, false, err
	}
	masks, _, err := f.plan.fileCandidateMasksBounded(snapshot, &f.e.file.index, &f.e.Workspace, memoryBytes, false)
	if err != nil || masks == nil {
		return nil, false, err
	}
	// Filtering a batch reuses the workspace the masks are in.
	f.masks = append(f.masks[:0], masks...)
	return f.masks, true, nil
}

// Filter begins a filtered pass over the statement's table, binding args.
//
// The returned Filter reports every document the statement's WHERE selects. A
// statement that acts on every document — a DELETE with no WHERE — returns a
// Filter that selects everything, so a caller writes one loop rather than two.
// A statement that needs no scan at all is a caller error, because it means the
// caller was about to read a table for nothing; [DMLStatement.RowSelection]
// is the question to ask first.
func (d *DMLStatement) Filter(e *Exec, args []any, visit func(key, doc []byte) error) (*Filter, error) {
	if e == nil {
		return nil, fmt.Errorf("query: Filter requires a non-nil Exec")
	}
	if visit == nil {
		return nil, fmt.Errorf("query: Filter requires a visit function")
	}
	if sel := d.RowSelection(); sel != SelectsEveryRow && sel != SelectsByRowFilter {
		// A predicate the row filter cannot evaluate must never be dropped:
		// that would select every row.
		return nil, fmt.Errorf(
			"query: %s has no document scan to filter: it selects by %s", d.kind, sel)
	}
	f := &d.scan
	f.reset()
	// Drop the previous pass before any validation that can return without a
	// Filter. In particular, a pre-canceled call must not leave the prepared
	// statement retaining an Exec and callback the caller never received.
	f.e, f.visit, f.plan, f.statement, f.err = nil, nil, nil, nil, nil
	w := &e.Workspace
	w.clearBorrowedViews()
	w.cancel = e.Options.Cancel
	if err := w.checkCanceled(); err != nil {
		return nil, err
	}
	w.resetJoinBindings()
	if d.filter == nil {
		// A DELETE with no WHERE. There is no predicate to compile and no
		// column to extract, so the batch machinery is bypassed entirely and
		// every document is reported as it arrives.
		f.e, f.visit = e, visit
		return f, nil
	}
	if d.filter.nested != nil && d.filter.nested.scalar != nil {
		// The document filter runs path predicates only. A predicate it
		// cannot evaluate must never be dropped: that would select every row.
		return nil, fmt.Errorf("query: mutation filter has a scalar predicate the document filter cannot evaluate")
	}
	if err := d.filter.bind(args); err != nil {
		return nil, err
	}
	p, err := d.filter.q.compiled()
	if err != nil {
		return nil, err
	}
	if len(p.joins) != 0 {
		// Unreachable through the parser, which gives a DML statement exactly
		// one range variable. It is checked anyway because the cost is one
		// comparison and the alternative is a nil inner binding faulting inside
		// the filter phase.
		return nil, fmt.Errorf("query: a mutation cannot join; its condition reads one table")
	}
	memoryBytes, err := normalizeHeapMemoryBytes(e.Options)
	if err != nil {
		return nil, err
	}
	w.heapWorkBudget.begin(memoryBytes)
	// A mutation scans several bounded batches through one Workspace. Pointing
	// the decoded-text high-water path at the same account makes repeated
	// refills charge retained capacity, not total bytes scanned, while
	// containment tapes share that one execution limit. The fixed batch itself
	// follows the durable target semantics and remains bounded by scanBatch and
	// scanBatchBytes rather than being treated as resident-capacity admission.
	w.heapWorkParent = &w.heapWorkBudget
	w.heapWorkTextReserved = 0
	w.eval.setWork(&w.heapWorkBudget)
	f.e, f.visit, f.plan, f.statement = e, visit, p, d.filter
	return f, nil
}

// Add offers one document to the filter. It reports the first error the pass
// has seen, whether from the filter itself or from a visit.
func (f *Filter) Add(key, doc []byte) error {
	if f.err != nil {
		return f.err
	}
	if err := f.e.Workspace.checkCanceled(); err != nil {
		return f.fail(err)
	}
	if f.plan == nil {
		if err := f.visit(key, doc); err != nil {
			return f.fail(err)
		}
		if err := f.e.Workspace.checkCanceled(); err != nil {
			return f.fail(err)
		}
		return nil
	}
	f.keyBuf = append(f.keyBuf, key...)
	f.keyEnds = append(f.keyEnds, len(f.keyBuf))
	f.buf = append(f.buf, doc...)
	f.ends = append(f.ends, len(f.buf))
	if len(f.ends) >= scanBatch || len(f.buf) >= scanBatchBytes {
		return f.flush()
	}
	return nil
}

// Done filters whatever is still buffered and reports the pass's outcome.
func (f *Filter) Done() error {
	if f.err != nil {
		return f.err
	}
	if err := f.e.Workspace.checkCanceled(); err != nil {
		return f.fail(err)
	}
	if f.plan == nil {
		return nil
	}
	return f.flush()
}

// row answers the key and document at batch position i.
func (f *Filter) row(i int) (key, doc []byte) {
	keyStart, docStart := 0, 0
	if i > 0 {
		keyStart, docStart = f.keyEnds[i-1], f.ends[i-1]
	}
	return f.keyBuf[keyStart:f.keyEnds[i]], f.buf[docStart:f.ends[i]]
}

// Release drops the storage the filter retains, including its scratch Segment.
func (f *Filter) Release() {
	if f == nil {
		return
	}
	f.docs.Reset()
	f.keyBuf, f.keyEnds, f.buf, f.ends, f.masks = nil, nil, nil, nil, nil
}

// flush filters one batch.
//
// The arrangement — reset a scratch Segment, append the batch's documents,
// extract the filter columns, select — is the durable backend's own
// makeFilePartial with the reduction removed. Reaching the filter phase through
// the plan's methods rather than through a predicate walk of our own is the
// whole point: the rows this reports are the rows a SELECT over the same
// documents would have kept, because the selection is literally the same call.
func (f *Filter) flush() error {
	if len(f.ends) == 0 {
		return nil
	}
	defer f.reset()
	docs := &f.docs
	// A one-row mutation shouldn't allocate two bulk arenas per statement.
	// Keep large rows and scans on the plan so closing it frees their storage.
	if len(f.ends) == 1 && len(f.buf) <= 1024 {
		w := &f.e.Workspace
		if w.pointFilterDocs == nil {
			w.pointFilterDocs = new(store.Segment)
			w.pointFilterDocs.Reserve(1, 1024, 32)
		}
		docs = w.pointFilterDocs
	}
	docs.Reset()
	start := 0
	for row, end := range f.ends {
		if err := cancellationCheckpoint(f.e.Workspace.cancel, row); err != nil {
			return f.fail(err)
		}
		if _, err := docs.Append(f.buf[start:end]); err != nil {
			// A stored document that no longer parses is a corrupt table,
			// not a user error, and naming the key is the only thing that makes
			// it actionable — which is why the batch keeps its keys alongside
			// its bytes rather than deriving them afterwards.
			key, _ := f.row(row)
			f.err = fmt.Errorf("query: document %q did not parse during a filtered scan: %w", key, err)
			return f.err
		}
		start = end
	}
	w := &f.e.Workspace
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.interner.Reset()
	ctx := &w.ctx
	ctx.s, ctx.rows = docs, docs.Len()
	if err := ctx.extract(f.plan, nil, w); err != nil {
		return f.fail(err)
	}
	selected, err := f.plan.selectRows(ctx, nil, false, w)
	if err != nil {
		return f.fail(err)
	}
	if err := w.eval.firstError(); err != nil {
		return f.fail(err)
	}
	for at, row := range selected {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return f.fail(err)
		}
		if err := f.visit(f.row(row)); err != nil {
			return f.fail(err)
		}
		if err := w.checkCanceled(); err != nil {
			return f.fail(err)
		}
	}
	return nil
}

func (f *Filter) fail(err error) error {
	if f.statement != nil {
		err = f.statement.translateSQLPathComparisonError(err)
	}
	f.err = err
	if errors.Is(err, ErrCanceled) {
		f.e.Workspace.clearBorrowedViews()
		f.e.Workspace.resetJoinBindings()
		f.e, f.visit = nil, nil
	}
	return err
}

func (f *Filter) reset() {
	f.keyBuf = f.keyBuf[:0]
	f.keyEnds = f.keyEnds[:0]
	f.buf = f.buf[:0]
	f.ends = f.ends[:0]
}

// --- DDL lowering ------------------------------------------------------------

// A TableDefinition is a lowered CREATE TABLE: everything a storage layer needs
// to create the table, and nothing about how to create it.
type TableDefinition struct {
	// Name is the table to create.
	Name string
	// Schema is the compiled document schema, or nil for a CREATE TABLE with no
	// column list — a table that validates nothing beyond JSON syntax.
	Schema *store.Schema
	// PrimaryKey holds the declared key paths, rendered in the engine's path
	// language, or nil.
	//
	// The compiled Schema enforces that each path is a required scalar. Physical
	// key derivation belongs to the storage adapter; see
	// [DMLStatement.LowerTable].
	PrimaryKey []string
	// IfNotExists makes an existing table a no-op rather than an error.
	IfNotExists bool
}

// LowerTable compiles a CREATE TABLE into the definition a storage layer
// creates a table from.
//
// # What a declared primary key does here
//
// With a declared column list, every path the PRIMARY KEY names becomes a
// required, non-null field of the compiled schema, constrained to the declared
// type or to the scalars when that path has no matching column. With no column
// list, `CREATE TABLE t (PRIMARY KEY (p))` is the compact schemaless spelling:
// Schema stays nil while PrimaryKey still carries p to the storage adapter,
// which must validate and derive the physical scalar key on every mutation.
//
// This lowering does not choose a physical key codec. PrimaryKey is carried out
// so the storage adapter can derive a stable physical key from the declared
// scalar JSON value without teaching the query layer about table handles
// or catalogs. The base store itself remains intentionally unaware of SQL
// declarations.
func (d *DMLStatement) LowerTable() (TableDefinition, error) {
	if d.kind != DDLCreateTable {
		return TableDefinition{}, fmt.Errorf("query: %s is not a CREATE TABLE", d.kind)
	}
	return LowerCreateTable(d.tree.CreateTable)
}

// LowerCreateTable compiles a parsed table directly for callers that only
// need the schema and key paths, without preparing an executable statement.
func LowerCreateTable(stmt *sqlast.CreateTableStmt) (TableDefinition, error) {
	def := TableDefinition{Name: stmt.Table, IfNotExists: stmt.IfNotExists}
	if len(stmt.Columns) == 0 {
		for _, key := range stmt.PrimaryKey {
			def.PrimaryKey = append(def.PrimaryKey, key.Spec())
		}
		return def, nil
	}
	// These views borrow append-only scratch until CompileSchema copies
	// the paths. No bytes in a published prefix are overwritten.
	var scratch [128]byte
	spec := scratch[:0]
	fields := make([]store.SchemaField, 0, len(stmt.Columns))
	for i := range stmt.Columns {
		column := &stmt.Columns[i]
		start := len(spec)
		spec = column.Path.AppendPointer(spec)
		fields = append(fields, store.SchemaField{
			Path:     byteview.String(spec[start:]),
			Types:    schemaTypeOf(column.Type),
			Required: column.Required,
		})
	}
	// In a declared schema, a key path with no matching column still gets a
	// required scalar field. The no-column schemaless case returned above.
	for _, key := range stmt.PrimaryKey {
		start := len(spec)
		spec = key.AppendPointer(spec)
		pointer := byteview.String(spec[start:])
		def.PrimaryKey = append(def.PrimaryKey, key.Spec())
		found := false
		for i := range fields {
			if fields[i].Path == pointer {
				fields[i].Required = true
				found = true
				break
			}
		}
		if !found {
			fields = append(fields, store.SchemaField{
				Path:     pointer,
				Types:    store.SchemaBool | store.SchemaNumber | store.SchemaString,
				Required: true,
			})
		}
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root:   store.SchemaObject,
		Fields: fields,
	})
	if err != nil {
		return TableDefinition{}, fmt.Errorf("query: CREATE TABLE %s: %w", stmt.Table, err)
	}
	def.Schema = schema
	return def, nil
}

// schemaTypeOf maps this dialect's JSON type set onto the store's.
//
// The mapping is one explicit case per bit rather than a numeric conversion,
// even though the two bit layouts happen to agree today. A conversion would
// make sql's constants and store's constants one thing spelled twice, so a
// renumbering on either side would silently permute every declared schema; a
// switch turns the same event into a compile error.
func schemaTypeOf(t sqlast.JSONType) store.SchemaType {
	var out store.SchemaType
	if t&sqlast.TypeNull != 0 {
		out |= store.SchemaNull
	}
	if t&sqlast.TypeBool != 0 {
		out |= store.SchemaBool
	}
	if t&sqlast.TypeNumber != 0 {
		out |= store.SchemaNumber
	}
	if t&sqlast.TypeInteger != 0 {
		out |= store.SchemaInteger
	}
	if t&sqlast.TypeString != 0 {
		out |= store.SchemaString
	}
	if t&sqlast.TypeArray != 0 {
		out |= store.SchemaArray
	}
	if t&sqlast.TypeObject != 0 {
		out |= store.SchemaObject
	}
	return out
}

// AlterTableDefinition is the lowered additive schema change. It carries one
// compiled store field so adapters cannot accidentally reinterpret SQL type
// bits at a catalog boundary.
type AlterTableDefinition struct {
	Table       string
	Field       store.SchemaField
	Action      sqlast.AlterTableAction
	NewName     string
	IfNotExists bool
	IfExists    bool
}

// LowerAlterTable compiles ALTER TABLE into its lowered action and schema field.
func (d *DMLStatement) LowerAlterTable() (AlterTableDefinition, error) {
	if d.kind != DDLAlterTable || d.tree.AlterTable == nil {
		return AlterTableDefinition{}, fmt.Errorf("query: %s is not an ALTER TABLE", d.kind)
	}
	stmt := d.tree.AlterTable
	def := AlterTableDefinition{
		Action:      stmt.Action,
		Table:       stmt.Table,
		NewName:     stmt.NewName,
		IfNotExists: stmt.IfNotExists,
		IfExists:    stmt.IfExists,
	}
	if stmt.Column.Path != nil {
		def.Field = store.SchemaField{
			Path:     string(stmt.Column.Path.AppendPointer(nil)),
			Types:    schemaTypeOf(stmt.Column.Type),
			Required: stmt.Column.Required,
		}
	}
	return def, nil
}

// An IndexDefinition is a lowered CREATE [UNIQUE] INDEX.
type IndexDefinition struct {
	// Definition is the store's own index definition, ready to create.
	Definition store.IndexDefinition
	// Unique requires every encoded index key to identify at most one document.
	// The catalog/storage adapter enforces this while building and maintaining
	// the index; it must not silently create an ordinary index instead.
	Unique bool
	// IfNotExists makes an existing index a no-op rather than an error.
	IfNotExists bool
	// Table is the table to index.
	Table string
	// Include holds the INCLUDE (...) paths as RFC 6901 pointers, in
	// declared order. A cluster endpoint stores them in a global entry's
	// locator; local stores ignore them.
	Include []string
}

// LowerIndex compiles a CREATE INDEX into the store's index definition.
//
// An unnamed index receives a deterministic SHA-256 name derived from a
// length-framed ordered vector of RFC 6901 paths. Framing prevents structural
// aliases such as one field named "a+b" colliding with a compound index over
// "a" and "b"; the fixed-size digest also prevents a legal long JSON path from
// manufacturing an index name too large for the durable catalog. Repeating the
// same statement therefore gives IF NOT EXISTS one stable target.
func (d *DMLStatement) LowerIndex() (IndexDefinition, error) {
	if d.kind != DDLCreateIndex {
		return IndexDefinition{}, fmt.Errorf("query: %s is not a CREATE INDEX", d.kind)
	}
	stmt := d.tree.CreateIndex
	if err := stmt.CheckUnique(d.text); err != nil {
		return IndexDefinition{}, err
	}
	out := IndexDefinition{
		IfNotExists: stmt.IfNotExists,
		Table:       stmt.Table,
		Unique:      stmt.Unique,
	}
	// The paths go to the store as RFC 6901 pointers, not as the dotted spec.
	// That is not a preference: store.CompileExactIndex hands each path to
	// vibejson.CompilePointer, which refuses anything without a leading '/',
	// and query's own candidate planner compares an index's declared columns
	// against compiledPath.indexPath, which is the pointer spelling too. A
	// dotted path here would fail to compile; one that somehow did would build
	// an index no query could ever match.
	var buf []byte
	paths := make([]string, 0, len(stmt.Paths))
	name := stmt.Name
	for _, path := range stmt.Paths {
		start := len(buf)
		buf = path.AppendPointer(buf)
		pointer := buf[start:]
		paths = append(paths, string(pointer))
	}
	if !stmt.HasName {
		hash := sha256.New()
		var size [8]byte
		for _, pointer := range paths {
			binary.BigEndian.PutUint64(size[:], uint64(len(pointer)))
			_, _ = hash.Write(size[:])
			_, _ = hash.Write(byteview.Bytes(pointer))
		}
		prefix := "idx_"
		if stmt.Unique {
			prefix = "uidx_"
		}
		name = prefix + hex.EncodeToString(hash.Sum(nil))
	}
	out.Definition = store.IndexDefinition{Name: name, Paths: paths, Unique: stmt.Unique}
	for _, path := range stmt.Include {
		out.Include = append(out.Include, string(path.AppendPointer(nil)))
	}
	if stmt.Method == "tin" {
		out.Definition.Kind = store.IndexTin
	}
	return out, nil
}
