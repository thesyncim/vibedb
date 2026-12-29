package query

import (
	"cmp"
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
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
			if err := d.source.validateInsertSelectShape(tree.Insert); err != nil {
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

func (source *Statement) validateInsertSelectShape(insert *sqlast.InsertStmt) error {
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
	var cols []sqlast.ResultColumn
	if len(del.ReturningSources) != 0 {
		cols = make([]sqlast.ResultColumn, len(del.ReturningSources))
		for i := range del.ReturningSources {
			path := &del.ReturningSources[i]
			cols[i] = sqlast.ResultColumn{Path: path, Pos: path.Pos}
		}
	}
	proj.Columns = d.joinTarget(del.Key, del.Pos, cols)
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
