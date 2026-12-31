package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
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

var dmlKindNames = [...]string{
	DMLInsert:      "INSERT",
	DMLUpdate:      "UPDATE",
	DMLDelete:      "DELETE",
	DMLMerge:       "MERGE",
	DDLCreateTable: "CREATE TABLE",
	DDLCreateIndex: "CREATE INDEX",
	DDLAlterTable:  "ALTER TABLE",
	DDLDropTable:   "DROP TABLE",
	DDLTruncate:    "TRUNCATE",
	DDLDropIndex:   "DROP INDEX",
}

// String answers the statement's leading keywords.
func (k DMLKind) String() string {
	if int(k) < len(dmlKindNames) {
		return dmlKindNames[k]
	}
	return "?"
}

// A DMLStatement is a prepared INSERT, UPDATE, DELETE, or CREATE.
//
// DMLStatement is a prepared data-modification statement.
//
// It is single-consumer and not safe for concurrent use, for the same reason
// [Statement] is: it holds the filter statement whose compiler is rewound on
// every bind. A connection pool gives each connection its own.
type DMLStatement struct {
	text       string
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
	params            int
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
	kind DMLKind
	// all marks a DELETE written without a WHERE, which acts on every document.
	// It is distinct from "filter is nil" so that no code path can arrive at
	// "every document" by failing to look at one pointer.
	all bool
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
			d.insertFlatFieldOrdinals, d.insertFlatKeyJSONBytes = layout.Compile(tree.Insert)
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
				d.source.markInsertDocumentOutput(0, 0, d.insertDocumentPositions, 0)
			}
		}
		if err := d.prepareConflictUpdateExpressions(src, parameterTypes); err != nil {
			d.Release()
			return nil, err
		}
	case sqlast.KindUpdate:
		d.kind = DMLUpdate
		useJoin := tree.Update.Filter != nil && (len(tree.Update.Filter.From) > 1 ||
			predicateNeedsStatement(tree.Update.Filter.Where) || computesManyRows(tree.Update))
		if useJoin {
			if err := d.prepareUpdateFromJoin(src, tree.Update, parameterTypes); err != nil {
				d.Release()
				return nil, err
			}
		} else if err := d.prepareFilter(src, tree.Update.Filter, false, parameterTypes); err != nil {
			return nil, err
		}
		// A single-table UPDATE routed through the join filter only for its
		// WHERE subqueries still has assignments over the target row alone.
		// Writers that evaluate per row (replicated targets) need them.
		if !useJoin || len(tree.Update.Filter.From) == 1 {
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
		} else if err := d.prepareFilter(src, tree.Delete.Filter, tree.Delete.All, parameterTypes); err != nil {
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

// DetachArgs clears argument references retained from the last execution on
// nested filter/source statements so a pooled DMLStatement never pins
// caller-owned values in memory.
func (d *DMLStatement) DetachArgs() {
	if d == nil {
		return
	}
	d.filter.DetachArgs()
	d.joinFilter.DetachArgs()
	d.source.DetachArgs()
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
