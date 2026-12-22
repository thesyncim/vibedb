package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (p *postgresStatement) Exec(context.Context, []any) (driver.Result, error) {
	return driver.Result{}, ErrExecRequiresMutation
}

type postgresWriteStatement struct {
	session                   *postgresSession
	text                      string
	kind                      sqlast.Kind
	table                     string
	insertSelectSQL           string
	insertColumns             []string
	insertOnConflictDoNothing bool
	insertOnConflictReturning bool
	insertOneRow              bool
	params                    int
	documents                 map[int]int
	compiled                  *query.DMLStatement
	returning                 *query.Statement
	activeReturning           *returningWorkspace
	directReturningLoses      bool
	distributedTxCompatible   bool
	requireDistributedTx      bool
	// foreignKeyTx reports that the statement can break or act on a foreign
	// key under the catalog at catalogGeneration.
	foreignKeyTx      bool
	txDDLTarget       bool
	paramTypes        []driver.ParamType
	catalogGeneration uint64
	closed            bool
}

// RetainedBytes accounts the one backend-owned allocation that an ordinary
// distributed VALUES write keeps after prepare: the statement wrapper and its
// owned SQL clone. Catalog validation and parsing use temporary storage, and
// this narrow shape has no compiled semantic plan, document map, or parameter
// type sidecar. Any future path that adds one of those fields must return
// false, preserving pgwire's conservative prepared-shape charge.
func (p *postgresWriteStatement) RetainedBytes() (bytes int, ok bool) {
	if p == nil || p.closed || p.compiled != nil || p.returning != nil || p.documents != nil || p.paramTypes != nil || p.requireDistributedTx {
		return 0, false
	}
	if len(p.text) > int(^uint(0)>>1)-int(unsafe.Sizeof(*p)) {
		return 0, false
	}
	return int(unsafe.Sizeof(*p)) + len(p.text), true
}

func (s *postgresSession) prepareWrite(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []query.ParameterType,
) (pgwire.BackendStatement, error) {
	if postgresDDLKind(parsed.Kind) {
		return s.prepareDDL(text, parsed)
	}
	if parsed.Kind == sqlast.KindMerge {
		return s.prepareMerge(ctx, text, parsed, parameterTypes)
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
		return nil, err
	}
	if parsed.Kind == sqlast.KindInsert && parsed.Insert.Source != nil {
		if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
			return nil, err
		}
	}
	if s.txDDL != nil {
		if info, ok := s.txDDL.shadowViews[parsed.Table()]; ok {
			if info.Materialized {
				return nil, fmt.Errorf("%w: cannot modify materialized view %q", driver.ErrWrongObjectType, info.Name)
			}
			return nil, fmt.Errorf("%w: cannot modify view %q", driver.ErrWrongObjectType, info.Name)
		}
		if s.txDDL.droppedTables[parsed.Table()] {
			return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, parsed.Table())
		}
	} else if s.backend != nil {
		if info, ok := s.backend.viewRegistry().lookupRelation(parsed.Table()); ok {
			if info.Materialized {
				return nil, fmt.Errorf("%w: cannot modify materialized view %q", driver.ErrWrongObjectType, info.Name)
			}
			return nil, fmt.Errorf("%w: cannot modify view %q", driver.ErrWrongObjectType, info.Name)
		}
	}
	if s.backend.Write == nil && s.backend.WriteBatch == nil && s.backend.DistributedTxn == nil {
		return nil, driver.ErrReadOnlyTransaction
	}
	if parsed.Kind != sqlast.KindInsert && parsed.Kind != sqlast.KindUpdate && parsed.Kind != sqlast.KindDelete {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "RF3 PostgreSQL supports INSERT, UPDATE and DELETE")
	}
	if s.backend != nil {
		switch parsed.Kind {
		case sqlast.KindUpdate:
			if parsed.Update != nil && parsed.Update.Filter != nil {
				if err := s.backend.viewRegistry().checkMatViewDependencies(parsed.Update.Filter); err != nil {
					return nil, err
				}
			}
		case sqlast.KindDelete:
			if parsed.Delete != nil && parsed.Delete.Filter != nil {
				if err := s.backend.viewRegistry().checkMatViewDependencies(parsed.Delete.Filter); err != nil {
					return nil, err
				}
			}
		}
	}
	requireDistributedTx := false
	insertOnConflictReturning := parsed.Kind == sqlast.KindInsert && parsed.ReturnsRows() &&
		(parsed.Insert.OnConflictDoNothing || parsed.Insert.OnConflictUpdate != nil)
	if insertOnConflictReturning && s.backend.DistributedTxn != nil {
		requireDistributedTx = true
	}
	var insertSelectSQL string
	var insertColumns []string
	var insertOnConflictDoNothing bool
	if parsed.Kind == sqlast.KindInsert && parsed.Insert.Source != nil {
		if parsed.Insert.OnConflictUpdate != nil {
			return nil, sqlast.NewFeatureNotSupportedError(text, 0, "INSERT ... SELECT with ON CONFLICT DO UPDATE is not supported")
		}
		var extractErr error
		insertSelectSQL, extractErr = extractInsertSelectSource(text, parsed.Insert)
		if extractErr != nil {
			return nil, sqlast.NewFeatureNotSupportedError(text, 0, "RF3 PostgreSQL INSERT ... SELECT source could not be extracted")
		}
		if s.backend != nil {
			expanded, changed, expErr := s.backend.viewRegistry().expandViewAndMatViewSQL(insertSelectSQL, parsed.Insert.Source)
			if expErr != nil {
				return nil, expErr
			}
			if changed {
				var expParser sqlast.Parser
				var expStmt sqlast.Statement
				if parseErr := expParser.ParseStatement(&expStmt, expanded); parseErr == nil && expStmt.Kind == sqlast.KindSelect && expStmt.Select != nil {
					if idx := strings.Index(text[parsed.Insert.SourcePos:], insertSelectSQL); idx >= 0 {
						start := parsed.Insert.SourcePos + idx
						text = text[:start] + expanded + text[start+len(insertSelectSQL):]
					}
					insertSelectSQL = expanded
					parsed.Insert.Source = expStmt.Select
				}
			}
		}
		insertOnConflictDoNothing = parsed.Insert.OnConflictDoNothing
		if len(parsed.Insert.Columns) > 0 {
			insertColumns = make([]string, len(parsed.Insert.Columns))
			for i, col := range parsed.Insert.Columns {
				insertColumns[i] = strings.Clone(col.Spec())
			}
		}
	}
	if parsed.Kind == sqlast.KindInsert && !replicatedConflictActionSupported(parsed.Insert.OnConflictUpdate) {
		if s.backend.DistributedTxn == nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				text, replicatedSQLConflictActionPosition(parsed.Insert),
				"RF3 PostgreSQL ON CONFLICT requires branch-aware replicated writes",
			)
		}
		requireDistributedTx = true
	}
	var returningStmt *query.Statement
	if parsed.ReturnsRows() {
		var retErr error
		returningStmt, retErr = query.PrepareParsedStatement(text, statementReturningSelect(parsed))
		if retErr != nil {
			return nil, retErr
		}
	}
	documents := postgresWriteDocumentParameters(parsed)
	parameterTypes = postgresScalarDMLParameterTypes(parameterTypes, documents)
	var compiled *query.DMLStatement
	var resolvedParameterTypes []driver.ParamType
	if len(parameterTypes) != 0 || postgresDMLNeedsParameterTypeAnalysis(parsed) ||
		hasComputedUpdateAssignments(parsed) || hasConflictExpressions(parsed) {
		var err error
		compiled, err = query.PrepareParsedDMLWithParameterTypes(
			text, parsed, parameterTypes,
		)
		if err != nil {
			if returningStmt != nil {
				returningStmt.Release()
			}
			return nil, err
		}
		resolvedParameterTypes = postgresDMLParameterTypes(compiled, documents)
		if len(resolvedParameterTypes) == 0 {
			compiled.Release()
			compiled = nil
		}
	}
	txDDLTarget := s.txDDL != nil && (s.txDDL.createdTables[parsed.Table()] ||
		s.txDDL.alteredTables[parsed.Table()] || s.txDDL.truncatedTables[parsed.Table()])
	if !txDDLTarget {
		// The catalog prepare below compiles routing only and never analyzes scalar
		// input types. The typed DML compile above is the sole semantic authority.
		if insertSelectSQL != "" {
			if coordinatorHasPhysicalReferences(parsed.Insert.Source) {
				if _, _, err := s.backend.Executor.prepareCatalogWithRefresh(ctx, insertSelectSQL); err != nil {
					if compiled != nil {
						compiled.Release()
					}
					if returningStmt != nil {
						returningStmt.Release()
					}
					return nil, err
				}
			}
			if err := s.backend.Executor.validateDistributedWriteTables(ctx, parsed); err != nil {
				if compiled != nil {
					compiled.Release()
				}
				if returningStmt != nil {
					returningStmt.Release()
				}
				return nil, err
			}
		} else if _, err := s.backend.Executor.validateCatalogPrepare(ctx, text); err != nil {
			if s.backend.DistributedTxn != nil && distributedWriteCanBypassCatalogPrepareErr(parsed, err) {
				if tableErr := s.backend.Executor.validateDistributedWriteTables(ctx, parsed); tableErr != nil {
					if compiled != nil {
						compiled.Release()
					}
					if returningStmt != nil {
						returningStmt.Release()
					}
					return nil, tableErr
				}
				requireDistributedTx = true
			} else {
				if compiled != nil {
					compiled.Release()
				}
				if returningStmt != nil {
					returningStmt.Release()
				}
				return nil, err
			}
		}
	}
	var catalogGeneration uint64
	directReturningLoses, foreignKeyTx := false, false
	if snapshot := s.backend.Executor.catalog.Current(); snapshot != nil {
		catalogGeneration = snapshot.Generation()
		if parsed.Kind != sqlast.KindDelete {
			if err := snapshot.declaredTableConstraints(parsed.Table()).WriteRefusal(); err != nil {
				if compiled != nil {
					compiled.Release()
				}
				if returningStmt != nil {
					returningStmt.Release()
				}
				return nil, err
			}
		}
		if returningStmt != nil {
			directReturningLoses = computeDirectReturningLosesRows(parsed, snapshot)
		}
		if s.backend.DistributedTxn != nil {
			tableName := parsed.Table()
			constraints := snapshot.declaredTableConstraints(tableName)
			foreignKeyTx = writesForeignKeys(snapshot, parsed)
			if parsed.Kind == sqlast.KindInsert && parsed.Insert != nil {
				if parsed.Insert.HasConflictAction() && snapshot.tableHasGlobalIndex(tableName) {
					requireDistributedTx = true
				}
				if parsed.Insert.OnConflictUpdate != nil &&
					(constraints.HasChecks() || constraints.HasGenerated() ||
						len(constraints.ForeignKeys()) != 0 || len(snapshot.referencingForeignKeys(tableName)) != 0) {
					requireDistributedTx = true
				}
			}
			// A primary-key assignment moves the row, possibly across shards,
			// which only the interactive transaction stages atomically.
			// So does UPDATE ... FROM, whose assignments read the joined row.
			if parsed.Kind == sqlast.KindUpdate && parsed.Update != nil &&
				(updateAssignsPrimaryKey(parsed.Update, snapshot, tableName) || updateReadsJoin(parsed.Update)) {
				requireDistributedTx = true
			}
			// Evaluate BEFORE validators against the complete proposed row here
			// so callers receive the trigger SQLSTATE before durable admission.
			if parsed.Kind == sqlast.KindDelete && constraints.HasDeleteTriggers() ||
				parsed.Kind != sqlast.KindDelete && (constraints.HasJSONColumns() || constraints.HasTriggers()) {
				requireDistributedTx = true
			}
		}
	}
	p := &postgresWriteStatement{
		session: s, text: strings.Clone(text), kind: parsed.Kind,
		table:                     strings.Clone(parsed.Table()),
		insertSelectSQL:           insertSelectSQL,
		insertColumns:             insertColumns,
		insertOnConflictDoNothing: insertOnConflictDoNothing,
		insertOnConflictReturning: insertOnConflictReturning,
		insertOneRow:              parsed.Kind == sqlast.KindInsert && len(parsed.Insert.Rows) == 1,
		params:                    parsed.Params(), compiled: compiled,
		returning:               returningStmt,
		directReturningLoses:    directReturningLoses,
		distributedTxCompatible: distributedTxDMLShape(parsed, text) == nil,
		requireDistributedTx:    requireDistributedTx,
		foreignKeyTx:            foreignKeyTx,
		txDDLTarget:             txDDLTarget,
		documents:               documents,
		paramTypes:              resolvedParameterTypes,
		catalogGeneration:       catalogGeneration,
	}
	s.statements[p] = struct{}{}
	return p, nil
}

func statementReturningSelect(parsed *sqlast.Statement) *sqlast.SelectStmt {
	if parsed == nil {
		return nil
	}
	switch parsed.Kind {
	case sqlast.KindInsert:
		if parsed.Insert != nil {
			return parsed.Insert.Returning
		}
	case sqlast.KindUpdate:
		if parsed.Update != nil {
			return parsed.Update.Returning
		}
	case sqlast.KindDelete:
		if parsed.Delete != nil {
			return parsed.Delete.Returning
		}
	}
	return nil
}

func postgresWriteDocumentParameters(parsed *sqlast.Statement) map[int]int {
	var documents map[int]int
	mark := func(op sqlast.Operand) {
		if op.Kind == sqlast.OperandParam {
			if documents == nil {
				documents = make(map[int]int)
			}
			documents[op.Ordinal] = op.Pos + 1
		}
	}
	if parsed.Kind == sqlast.KindInsert && len(parsed.Insert.Columns) == 0 {
		for _, row := range parsed.Insert.Rows {
			for _, op := range row.Values {
				mark(op)
			}
		}
	}
	if parsed.Kind == sqlast.KindUpdate {
		if len(parsed.Update.Assignments) == 0 {
			mark(parsed.Update.Doc)
		}
	}
	return documents
}

func postgresScalarDMLParameterTypes(
	parameterTypes []query.ParameterType,
	documents map[int]int,
) []query.ParameterType {
	if len(parameterTypes) == 0 || len(documents) == 0 {
		return parameterTypes
	}
	filtered := append([]query.ParameterType(nil), parameterTypes...)
	hasType := false
	for index := range filtered {
		if _, document := documents[index]; document {
			filtered[index] = query.ParameterTypeUnspecified
		}
		hasType = hasType || filtered[index] != query.ParameterTypeUnspecified
	}
	if !hasType {
		return nil
	}
	return filtered
}

// postgresDMLNeedsParameterTypeAnalysis reports whether a mutation-owned
// SELECT subtree contains a parameter in a PostgreSQL type-resolving construct.
// It walks the parser's AST directly: the ordinary path predicate id = $1 has
// no such node and retains the established nil compiled/type sidecars, while a
// set expression, scalar expression, derived relation, or CTE can infer a
// concrete input domain without a client-supplied Parse OID.
func postgresDMLNeedsParameterTypeAnalysis(parsed *sqlast.Statement) bool {
	if parsed == nil || parsed.Params() == 0 {
		return false
	}
	switch parsed.Kind {
	case sqlast.KindInsert:
		return parsed.Insert != nil &&
			postgresSelectNeedsParameterTypeAnalysis(parsed.Insert.Source)
	case sqlast.KindUpdate:
		if parsed.Update == nil {
			return false
		}
		for index := range parsed.Update.Assignments {
			if postgresScalarHasParameter(parsed.Update.Assignments[index].Expr) {
				return true
			}
		}
		return postgresSelectNeedsParameterTypeAnalysis(parsed.Update.Filter)
	case sqlast.KindDelete:
		return parsed.Delete != nil &&
			postgresSelectNeedsParameterTypeAnalysis(parsed.Delete.Filter)
	default:
		return false
	}
}

func postgresSelectNeedsParameterTypeAnalysis(statement *sqlast.SelectStmt) bool {
	if statement == nil {
		return false
	}
	// Set.Params is the exact parameter range owned by the complete expression.
	// PostgreSQL resolves every set output to a common type, including an
	// all-unknown output becoming text, so any parameter in this sidecar needs
	// the semantic compiler even when Parse supplied no OIDs.
	if statement.Set != nil && statement.Set.Params != 0 {
		return true
	}
	if statement.With != nil {
		for index := range statement.With.CTEs {
			if postgresSelectNeedsParameterTypeAnalysis(
				statement.With.CTEs[index].Query,
			) {
				return true
			}
		}
	}
	for index := range statement.Columns {
		if postgresScalarHasParameter(statement.Columns[index].Scalar) {
			return true
		}
	}
	for index := range statement.From {
		relation := &statement.From[index]
		// CTE references point back to definitions already visited through With;
		// following them here would form a cycle for a recursive CTE.
		if relation.Kind == sqlast.RelationDerived &&
			postgresSelectNeedsParameterTypeAnalysis(relation.Query) {
			return true
		}
		if relation.On != nil &&
			postgresExprNeedsParameterTypeAnalysis(relation.On.Expr) {
			return true
		}
	}
	if postgresExprNeedsParameterTypeAnalysis(statement.Where) ||
		postgresExprNeedsParameterTypeAnalysis(statement.Having) {
		return true
	}
	for index := range statement.OrderBy {
		if postgresScalarHasParameter(statement.OrderBy[index].Scalar) {
			return true
		}
	}
	return false
}

func postgresExprNeedsParameterTypeAnalysis(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if postgresScalarHasParameter(expr.ScalarLeft) ||
		postgresScalarHasParameter(expr.ScalarRight) ||
		postgresSelectNeedsParameterTypeAnalysis(expr.Subquery) {
		return true
	}
	for index := range expr.Kids {
		if postgresExprNeedsParameterTypeAnalysis(expr.Kids[index]) {
			return true
		}
	}
	return false
}

func postgresScalarHasParameter(expr *sqlast.ScalarExpr) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ScalarLiteral &&
		expr.Value.Kind == sqlast.OperandParam {
		return true
	}
	if postgresScalarHasParameter(expr.Left) ||
		postgresScalarHasParameter(expr.Right) ||
		postgresScalarHasParameter(expr.Else) {
		return true
	}
	for index := range expr.Whens {
		when := &expr.Whens[index]
		if postgresExprNeedsParameterTypeAnalysis(when.Predicate) ||
			postgresScalarHasParameter(when.Match) ||
			postgresScalarHasParameter(when.Result) {
			return true
		}
	}
	return false
}

func (p *postgresWriteStatement) Kind() sqlast.Kind { return p.kind }
func (p *postgresWriteStatement) ReturnsRows() bool { return p.returning != nil }
func (p *postgresWriteStatement) NumParams() int    { return p.params }
func (p *postgresWriteStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.params {
		return driver.ParamInvalid
	}
	if _, ok := p.documents[i]; ok {
		return driver.ParamDocument
	}
	return driver.ParamScalar
}
func (p *postgresWriteStatement) ParamPosition(i int) int { return p.documents[i] }
func (p *postgresWriteStatement) ParamType(i int) driver.ParamType {
	if p == nil || i < 0 || i >= p.params {
		return driver.ParamTypeInvalid
	}
	if p.compiled == nil {
		return driver.ParamTypeUnspecified
	}
	if i >= len(p.paramTypes) {
		return driver.ParamTypeUnspecified
	}
	return p.paramTypes[i]
}
func (p *postgresWriteStatement) ParamTypePosition(i int) int {
	if p == nil || p.compiled == nil {
		return -1
	}
	return p.compiled.ParameterTypePosition(i)
}
func (p *postgresWriteStatement) ParamTypeTargetDefault(i int) bool {
	return p != nil && p.compiled != nil &&
		p.compiled.ParameterTypeTargetDefault(i)
}
func (p *postgresWriteStatement) ReusableForParse() bool {
	if p == nil || p.closed || p.txDDLTarget || p.session == nil ||
		p.session.txDDL != nil ||
		p.session.state == driver.SessionClosed ||
		p.session.state == driver.SessionFailedTransaction {
		return false
	}
	snapshot := p.session.backend.Executor.catalog.Current()
	return snapshot != nil && snapshot.Generation() == p.catalogGeneration
}
func (p *postgresWriteStatement) Columns() []string {
	if p.returning != nil {
		return p.returning.Columns()
	}
	return nil
}
func (p *postgresWriteStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.returning != nil {
		return p.returning.AppendSchema(dst)
	}
	return dst
}
func (s *postgresSession) takeCachedWrite(
	text string,
	parameterTypes []driver.ParamType,
) *postgresWriteStatement {
	if s.txDDL != nil || len(parameterTypes) != 0 || s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return nil
	}
	gen := snapshot.Generation()
	materialize := func(c *postgresWriteCache) *postgresWriteStatement {
		statement := &postgresWriteStatement{
			session:                 s,
			text:                    c.text,
			kind:                    c.kind,
			table:                   c.table,
			params:                  c.params,
			catalogGeneration:       c.catalogGeneration,
			distributedTxCompatible: c.distributedTxCompatible,
			foreignKeyTx:            c.foreignKeyTx,
		}
		*c = postgresWriteCache{}
		s.statements[statement] = struct{}{}
		return statement
	}
	if s.writeCache.text == text && s.writeCache.text != "" && s.writeCache.catalogGeneration == gen {
		return materialize(&s.writeCache)
	}
	for i := range s.writeCacheExtra {
		if s.writeCacheExtra[i].text == text && s.writeCacheExtra[i].text != "" && s.writeCacheExtra[i].catalogGeneration == gen {
			return materialize(&s.writeCacheExtra[i])
		}
	}
	return nil
}

func (s *postgresSession) retainWrite(statement *postgresWriteStatement) {
	if s == nil || s.txDDL != nil || s.state == driver.SessionClosed || statement == nil ||
		statement.txDDLTarget ||
		statement.text == "" || statement.compiled != nil || statement.returning != nil ||
		statement.documents != nil || statement.paramTypes != nil ||
		statement.insertSelectSQL != "" || statement.insertColumns != nil ||
		statement.insertOnConflictDoNothing || statement.requireDistributedTx ||
		len(statement.text) > maxPostgresReadCacheSQLBytes ||
		statement.params > maxPostgresReadCacheParameters {
		return
	}
	if s.writeCache.text != "" {
		last := len(s.writeCacheExtra) - 1
		copy(s.writeCacheExtra[1:], s.writeCacheExtra[:last])
		s.writeCacheExtra[0] = s.writeCache
	}
	s.writeCache = postgresWriteCache{
		text:                    statement.text,
		kind:                    statement.kind,
		table:                   statement.table,
		params:                  statement.params,
		catalogGeneration:       statement.catalogGeneration,
		distributedTxCompatible: statement.distributedTxCompatible,
		foreignKeyTx:            statement.foreignKeyTx,
	}
}

func (p *postgresWriteStatement) Close() error {
	if !p.closed && p.session != nil {
		p.session.retainWrite(p)
	}
	p.closed = true
	p.text = ""
	p.documents = nil
	p.paramTypes = nil
	if p.compiled != nil {
		p.compiled.Release()
		p.compiled = nil
	}
	if p.activeReturning != nil {
		p.detachReturning()
	} else if p.returning != nil {
		p.returning.Release()
		p.returning = nil
	}
	delete(p.session.statements, p)
	return nil
}

// Computed cells may borrow the projection's expression buffers. Transfer
// the plan to its open cursor on Close or when a second portal needs it.
func (p *postgresWriteStatement) detachReturning() {
	w := p.activeReturning
	w.owner = nil
	w.detached = p.returning
	p.activeReturning = nil
	p.returning = nil
}

func (p *postgresWriteStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if p.returning == nil {
		return fmt.Errorf("gateway: mutation returns no rows")
	}
	if p.activeReturning != nil {
		var parser sqlast.Parser
		tree := new(sqlast.Statement)
		snap := p.session.backend.Executor.catalog.Current()
		err := snap.parseSQL(ctx, &parser, tree, p.text)
		if err == nil {
			err = (gatewayColumnResolver{snapshot: snap, session: p.session}).bindTypes(ctx, tree, make([]sqlast.SQLType, tree.Params()))
		}
		if err != nil {
			return err
		}
		next, err := query.PrepareParsedStatement(p.text, statementReturningSelect(tree))
		if err != nil {
			return err
		}
		p.detachReturning()
		p.returning = next
	}
	// RETURNING only reads the written images, in mutation order. A segment
	// avoids creating a database, primary index and synthetic keys per write.
	w, _ := returningWorkspaces.Get().(*returningWorkspace)
	if w == nil {
		w = new(returningWorkspace)
		w.closeRows = w.release
	}
	_, docs, err := p.execWrite(ctx, args, &w.image)
	if err != nil {
		w.recycle()
		return err
	}
	var src query.Source
	if len(docs) == 1 {
		w.size = len(docs[0])
		w.raw.Bind(docs[0])
		src = query.FromValidatedRaw(&w.raw)
	} else {
		for _, doc := range docs {
			w.size += len(doc)
			if _, err := w.docs.Append(doc); err != nil {
				w.discard()
				return err
			}
		}
		src = query.FromSegment(&w.docs)
	}
	s := p.session
	w.exec.Options = query.ExecOptions{
		Clock:  p.session.clock.current,
		Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Sequences: s.sequenceSession(), Extensions: s.queryExtensions(),
	}
	cursor, err := p.returning.RunInto(&w.exec, src, nil)
	if err != nil {
		w.discard()
		return err
	}
	if err := rows.SetMaterialized(cursor, w.closeRows); err != nil {
		w.discard()
		return err
	}
	w.owner = p
	p.activeReturning = w
	return nil
}

// The cursor exclusively owns the workspace until Close, even if the
// statement is closed or executed again before the rows are consumed.
var returningWorkspaces sync.Pool

type returningWorkspace struct {
	image     returningImage
	raw       query.ValidatedRawSource
	owner     *postgresWriteStatement
	detached  *query.Statement
	docs      store.Segment
	exec      query.Exec
	size      int
	closeRows func() error
}

func (w *returningWorkspace) discard() {
	w.exec.Release()
	w.exec.Options = query.ExecOptions{}
}

func (w *returningWorkspace) release() error {
	if w.owner != nil {
		w.owner.activeReturning = nil
		w.owner = nil
	} else {
		w.detached.Release()
		w.detached = nil
	}
	w.recycle()
	return nil
}

func (w *returningWorkspace) recycle() {
	w.image.row[0] = nil
	if cap(w.image.buf) > 16<<10 || w.docs.Len() > 64 || w.size > 16<<10 || w.exec.Result.RetainedBytes() > 64<<10 {
		w.discard()
		return
	}
	w.raw.Bind(nil)
	w.docs.Reset()
	w.size = 0
	w.exec.ResetReadForReuse(64 << 10)
	returningWorkspaces.Put(w)
}

// A prepared statement can predate CREATE TRIGGER. Check a new
// generation before dispatching it through the direct write path.
func (p *postgresWriteStatement) newTriggerBinding() bool {
	snap := p.session.backend.Executor.catalog.Current()
	return snap != nil && snap.Generation() != p.catalogGeneration && snap.declaredTableConstraints(p.table).HasTriggers()
}

func (p *postgresWriteStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	result, _, err := p.execWrite(ctx, args, nil)
	return result, err
}

func writeCompletion(result *Result, err error) (driver.Result, [][]byte, error) {
	if err != nil {
		return driver.Result{}, nil, err
	}
	return driver.Result{RowsAffected: result.RowsAffected}, result.ReturningDocs, nil
}

func (p *postgresWriteStatement) execWrite(ctx context.Context, args []any, image *returningImage) (driver.Result, [][]byte, error) {
	s := p.session
	if p.closed || s.state == driver.SessionClosed {
		return driver.Result{}, nil, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, nil, driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return driver.Result{}, nil, distributedtxn.ErrTransactionExpired
	}
	// Writes targeting a table created, altered, truncated, or dropped inside
	// the current DDL transaction execute against the session's shadow state.
	if s.state == driver.SessionInTransaction && s.txDDL != nil &&
		(p.txDDLTarget || s.txDDL.createdTables[p.table] || s.txDDL.alteredTables[p.table] ||
			s.txDDL.truncatedTables[p.table] || s.txDDL.droppedTables[p.table]) {
		if s.backend.Executor.catalog.Current().declaredTableConstraints(p.table).HasRowActions() {
			return driver.Result{}, nil, errTriggerNeedsInteractive
		}
		return writeCompletion(s.execTxDDLWrite(ctx, p, args))
	}
	// Inside an explicit transaction every write is staged in the interactive
	// transaction or refused there. Nothing falls back to the autocommit path:
	// a statement committed by itself would survive the block's ROLLBACK.
	if s.distTx != nil || (s.backend != nil && s.backend.DistributedTxn != nil && s.backend.Write == nil) {
		return p.execDistributedWrite(ctx, args, image)
	}
	if s.state == driver.SessionIdle && s.backend != nil &&
		s.backend.DistributedTxn != nil && (p.requireDistributedTx || argsHaveRawJSONContainer(args) ||
		p.newTriggerBinding()) {
		return p.execDistributedWrite(ctx, args, image)
	}
	// The durable autocommit path commits INSERT ... VALUES and exact
	// primary-key UPDATE through a direct recipe that carries no RETURNING
	// documents, so it answered both with no rows after committing. Those two
	// shapes run in their own interactive transaction, which stages and
	// returns the complete written document; every other RETURNING shape
	// returns its rows through the durable path.
	if p.returning != nil && s.state == driver.SessionIdle && s.backend != nil &&
		s.backend.DistributedTxn != nil && p.directReturningLosesRows() {
		return p.execDistributedWrite(ctx, args, image)
	}
	// A foreign key relates rows of two tables. The one-request path reads the
	// other table before it commits, so a concurrent write there could leave an
	// orphan row; a transaction validates that read at commit, and commits
	// CASCADE and SET NULL together with the parent row.
	if s.state == driver.SessionIdle && s.backend != nil &&
		s.backend.DistributedTxn != nil && p.needsForeignKeyTransaction() {
		return p.execDistributedWrite(ctx, args, image)
	}
	if s.state == driver.SessionInTransaction {
		if s.backend == nil || s.backend.WriteBatch == nil || p.returning != nil || p.insertSelectSQL != "" {
			return driver.Result{}, nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed writes require auto-commit mode")
		}
		if len(args) != p.params {
			return driver.Result{}, nil, ErrPlanParameters
		}
		var txParamBuf []byte
		params := make([]shardservice.Param, len(args))
		for i, value := range args {
			var err error
			params[i], err = postgresWriteParamInto(value, p.ParamKind(i) == driver.ParamDocument, &txParamBuf)
			if err != nil {
				return driver.Result{}, nil, err
			}
			// Own borrowed string/document slices so buffered writes stay valid
			// across subsequent statements (such as batched COPY FROM STDIN).
			if (params[i].Kind == shardservice.ParamString || params[i].Kind == shardservice.ParamDocument) && len(params[i].Bytes) > 0 {
				start := len(txParamBuf)
				txParamBuf = append(txParamBuf, params[i].Bytes...)
				params[i].Bytes = txParamBuf[start:len(txParamBuf):len(txParamBuf)]
			}
		}
		s.txWrites = append(s.txWrites, Query{
			SQL: p.text, Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
		})
		return driver.Result{RowsAffected: 1}, nil, nil
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed writes require auto-commit mode")
	}
	result, err := p.execAutoCommitWrite(ctx, args)
	if s.backend != nil && s.backend.DistributedTxn != nil && (p.autocommitNeedsTransaction(err) || p.insertRefusedUnexplained(err)) {
		return p.execDistributedWrite(ctx, args, image)
	}
	return writeCompletion(result, err)
}

// autocommitNeedsTransaction reports a one-request refusal that proves nothing
// was staged and that the statement's own transaction does not share: its size,
// or an UPDATE or DELETE shape the request planner does not cover.
func (p *postgresWriteStatement) autocommitNeedsTransaction(err error) bool {
	if err == nil || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return false
	}
	return errors.Is(err, ErrTransactionMutationLimit) || errors.Is(err, ErrTransactionByteLimit) ||
		p.kind != sqlast.KindInsert && errors.Is(err, ErrReplicatedSQLTransactionUnsupported)
}

// insertRefusedUnexplained reports an INSERT a shard refused for its data,
// where the refusal does not say what PostgreSQL would. It names no column
// or CHECK, and with several bad rows the shards, not the row order, decide
// which one it reports. Nothing was stored, so running the statement again
// in a transaction that reads finds the exact error, or stores the rows if
// the conflict is gone by then. An unknown outcome proves nothing and is
// never run again.
//
// A duplicate is already exact for one row. With a sequence, identity or
// random default the rerun would draw other keys and miss the duplicate, so
// there the refusal stands as well.
//
// The rerun goes away once the shard returns the row and rule it refused.
func (p *postgresWriteStatement) insertRefusedUnexplained(err error) bool {
	var refusal *ReplicatedDataRefusalError
	if p.kind != sqlast.KindInsert || !errors.As(err, &refusal) || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return false
	}
	switch refusal.Code {
	case replicatedstate.ResultKeyExists:
		return !p.insertOneRow && !p.defaultsPerRow()
	case replicatedstate.ResultUniqueIndexViolation:
		return !p.defaultsPerRow()
	}
	return true
}

// defaultsPerRow reports a table with a default that is new for every row.
func (p *postgresWriteStatement) defaultsPerRow() bool {
	if p.session == nil || p.session.backend == nil || p.session.backend.Executor == nil ||
		p.session.backend.Executor.catalog == nil {
		return false
	}
	return p.session.backend.Executor.catalog.Current().declaredTableConstraints(p.table).DefaultsPerRow()
}

// directReturningLosesRows reports a RETURNING statement the durable direct
// path would commit without returning its rows: INSERT ... VALUES, and UPDATE
// whose condition is one exact primary-key equality, on tables without global
// indexes. Tables with global indexes (e.g. UNIQUE columns) route through
// replicated_sql_transaction.go, which supports global index maintenance and
// populates ReturningDocs.
func (p *postgresWriteStatement) directReturningLosesRows() bool {
	if !p.directReturningLoses {
		return false
	}
	if p.session != nil && p.session.backend != nil &&
		p.session.backend.Executor != nil && p.session.backend.Executor.catalog != nil {
		if snap := p.session.backend.Executor.catalog.Current(); snap != nil && snap.tableHasGlobalIndex(p.table) {
			return false
		}
	}
	return true
}

func (p *postgresWriteStatement) needsForeignKeyTransaction() bool {
	if !p.distributedTxCompatible || p.session == nil || p.session.backend == nil ||
		p.session.backend.Executor == nil || p.session.backend.Executor.catalog == nil {
		return false
	}
	snap := p.session.backend.Executor.catalog.Current()
	if snap == nil || snap.Generation() == p.catalogGeneration {
		return p.foreignKeyTx
	}
	// A foreign key may have been declared since Prepare.
	return len(snap.declaredTableConstraints(p.table).ForeignKeys()) != 0 ||
		len(snap.referencingForeignKeys(p.table)) != 0
}

// writesForeignKeys reports whether a statement can add a reference to a parent
// row, or remove or change a row that others reference. An UPDATE that assigns
// no referencing and no referenced column does neither.
func writesForeignKeys(snap *Snapshot, parsed *sqlast.Statement) bool {
	table := parsed.Table()
	constraints := snap.declaredTableConstraints(table)
	switch parsed.Kind {
	case sqlast.KindInsert:
		return len(constraints.ForeignKeys()) != 0
	case sqlast.KindDelete:
		return len(snap.referencingForeignKeys(table)) != 0
	case sqlast.KindUpdate:
		if parsed.Update == nil {
			return false
		}
		assigned := func(columns []string) bool {
			// A whole document, or a generated column, can change any of them.
			return len(parsed.Update.Assignments) == 0 || constraints.HasGenerated() ||
				slices.ContainsFunc(parsed.Update.Assignments, func(a sqlast.UpdateAssignment) bool {
					return slices.ContainsFunc(columns, func(c string) bool { return strings.EqualFold(a.Column, c) })
				})
		}
		for _, fk := range constraints.ForeignKeys() {
			if assigned(fk.Columns) {
				return true
			}
		}
		for _, ref := range snap.referencingForeignKeys(table) {
			if _, columns := resolveParentRefColumns(snap, table, ref.fk.RefColumns); assigned(columns) {
				return true
			}
		}
	}
	return false
}

// updateReadsJoin reports UPDATE ... FROM or an UPDATE with a WITH clause.
func updateReadsJoin(update *sqlast.UpdateStmt) bool {
	return update.Filter != nil && (len(update.Filter.From) > 1 || update.Filter.With != nil)
}

func computeDirectReturningLosesRows(statement *sqlast.Statement, snapshot *Snapshot) bool {
	if statement == nil {
		return false
	}
	if snapshot != nil && snapshot.tableHasGlobalIndex(statement.Table()) {
		return false
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		return statement.Insert != nil && statement.Insert.Source == nil
	case sqlast.KindUpdate:
		if statement.Update == nil || snapshot == nil {
			return false
		}
		entry, ok := snapshot.replicatedTableAtBytes(byteview.Bytes(statement.Update.Table))
		if !ok {
			return false
		}
		profile, ok := snapshot.replicatedTableProfileAt(entry)
		return ok && replicatedSQLExactPrimaryFilter(statement.Update.Filter, profile.PrimaryKeys)
	}
	return false
}

const (
	maxRetainedPostgresWriteParams         = 256
	maxRetainedPostgresWriteParamTextBytes = 4 << 10
	maxRetainedPostgresWriteParamPayload   = 4 << 10
)

// execAutoCommitWrite runs one autocommit statement on the durable path, as
// one request.
func (p *postgresWriteStatement) execAutoCommitWrite(ctx context.Context, args []any) (out *Result, err error) {
	s := p.session
	if len(args) != p.params {
		return nil, ErrPlanParameters
	}
	if s.flag.Canceled() {
		return nil, query.ErrCanceled
	}
	s.paramTextBuf = s.paramTextBuf[:0]
	var params []shardservice.Param
	detachScratch := false
	if len(args) > 0 {
		prevLen := len(s.params)
		params = slices.Grow(s.params[:0], len(args))[:len(args)]
		if len(args) < prevLen {
			clear(s.params[len(args):prevLen])
		}
		s.params = params
		hasDocs := len(p.documents) != 0
		for i, value := range args {
			var perr error
			isDoc := false
			if hasDocs {
				_, isDoc = p.documents[i]
			}
			params[i], perr = postgresWriteParamInto(value, isDoc, &s.paramTextBuf)
			if perr != nil {
				clear(params[:i])
				s.params = s.params[:0]
				return nil, perr
			}
			if len(params[i].Bytes) > maxRetainedPostgresWriteParamPayload {
				detachScratch = true
			}
		}
	} else if len(s.params) > 0 {
		clear(s.params)
		s.params = s.params[:0]
	}
	if detachScratch || cap(s.params) > maxRetainedPostgresWriteParams {
		defer func() { s.params = nil }()
	}
	if cap(s.paramTextBuf) > maxRetainedPostgresWriteParamTextBytes {
		defer func() { s.paramTextBuf = nil }()
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = s.statementError(err)
		s.endStatement()
	}()
	result, err := s.backend.Write(ctx, s.authority, Query{
		SQL: p.text, Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
	})
	// Only the one durable request of the direct path can prove that nothing
	// was admitted. INSERT ... SELECT reads its source before the request, so
	// none of its errors is such proof.
	singleRequest := true
	if !errors.Is(err, durable.ErrCommitOutcomeUnknown) &&
		errors.Is(err, ErrReplicatedSQLTransactionUnsupported) {
		if p.insertSelectSQL != "" {
			singleRequest = false
			result, err = p.execInsertSelect(ctx, params)
		} else if p.kind != sqlast.KindInsert && s.backend.DistributedTxn != nil {
			return nil, err
		}
	}
	if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		return nil, err
	}
	if errors.Is(err, ErrDurableSQLAborted) {
		var snapshot *Snapshot
		if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
			snapshot = s.backend.Executor.catalog.Current()
		}
		if p.insertOnConflictReturning {
			if code, ok := DurableSQLAbortResultCode(err); ok && code == replicatedstate.ResultKeyExists {
				return nil, errors.Join(driver.ErrTransactionConflict, err)
			}
		}
		if refusal := replicatedDataRefusal(err, snapshot, p.table); refusal != nil {
			return nil, refusal
		}
		return nil, errors.Join(driver.ErrTransactionConflict, err)
	}
	if errors.Is(err, ErrReplicatedSQLTransactionUnsupported) {
		return nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "RF3 writes require INSERT VALUES (optional primary-key ON CONFLICT without global indexes), primary-key UPDATE, or primary-key equality/IN DELETE")
	}
	if err != nil {
		return nil, postgresWriteFailure(ctx, err, singleRequest)
	}
	if result == nil || result.Kind != shardservice.ResponseCompletion {
		return nil, ErrDurableSQLRequest
	}
	if s.backend != nil && s.backend.DistributedTxn != nil && p.table != "" {
		if s.backend.DistributedTxn.ActiveTxnCount() == 0 {
			if inv, ok := s.backend.DistributedTxn.Participants().(interface{ InvalidateTable(string) }); ok {
				inv.InvalidateTable(p.table)
			}
		}
	}
	return result, nil
}

func (p *postgresWriteStatement) execDistributedWrite(ctx context.Context, args []any, image *returningImage) (out driver.Result, docs [][]byte, err error) {
	s := p.session
	if len(args) != p.params {
		return driver.Result{}, nil, ErrPlanParameters
	}
	if s.flag.Canceled() {
		return driver.Result{}, nil, query.ErrCanceled
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer func() {
		err = s.statementError(err)
		s.endStatement()
	}()
	if s.state == driver.SessionInTransaction && s.distTx != nil {
		return s.execTriggerAwareWrite(ctx, s.distTx, p.text, args, image)
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, nil, driver.ErrNoTransaction
	}
	dtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
	if err != nil {
		return driver.Result{}, nil, err
	}
	res, returningDocs, err := s.execTriggerAwareWrite(ctx, dtx, p.text, args, image)
	if err != nil {
		_ = dtx.Rollback(ctx)
		return driver.Result{}, nil, err
	}
	if _, err := dtx.Commit(ctx); err != nil {
		// A cancellation before commit admission can leave the transaction active.
		_ = dtx.Rollback(context.WithoutCancel(ctx))
		return driver.Result{}, nil, err
	}
	return res, returningDocs, nil
}

func postgresDMLParameterTypes(
	statement *query.DMLStatement,
	documents map[int]int,
) []driver.ParamType {
	if statement == nil {
		return nil
	}
	var parameterTypes []driver.ParamType
	for index := 0; index < statement.NumParams(); index++ {
		if _, document := documents[index]; document {
			continue
		}
		parameterType := postgresParameterType(statement.ParameterType(index))
		if parameterType == driver.ParamTypeUnspecified {
			continue
		}
		if parameterTypes == nil {
			parameterTypes = make([]driver.ParamType, statement.NumParams())
		}
		parameterTypes[index] = parameterType
	}
	return parameterTypes
}

func formatReturningDocID(i int) string {
	if i >= 0 && i < 100_000_000 {
		var buf [8]byte
		v := i
		for pos := 7; pos >= 0; pos-- {
			buf[pos] = byte('0' + v%10)
			v /= 10
		}
		return string(buf[:])
	}
	return fmt.Sprintf("%08d", i)
}

func postgresWriteParam(value any, document bool) (shardservice.Param, error) {
	var buf []byte
	return postgresWriteParamInto(value, document, &buf)
}

func postgresRawValueWriteParam(v vibejson.RawValue, document bool) shardservice.Param {
	raw := v.TrimSpace().Src
	if document {
		return shardservice.DocumentBytesParam(raw)
	}
	if _, isNum := v.NumberBytes(); isNum {
		return shardservice.NumberBytesParam(raw)
	}
	return shardservice.StringBytesParam(raw)
}

func postgresWriteParamInto(value any, document bool, textBuf *[]byte) (shardservice.Param, error) {
	var param shardservice.Param
	switch v := value.(type) {
	case nil:
		param = shardservice.NullParam()
	case bool:
		param = shardservice.BoolParam(v)
	case *bool:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.BoolParam(*v)
		}
	case string:
		param = shardservice.StringParam(v)
	case *string:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.StringParam(*v)
		}
	case []byte:
		param = shardservice.StringBytesParam(v)
	case *[]byte:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.StringBytesParam(*v)
		}
	case int:
		start := len(*textBuf)
		*textBuf = strconv.AppendInt(*textBuf, int64(v), 10)
		end := len(*textBuf)
		param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
	case int64:
		start := len(*textBuf)
		*textBuf = strconv.AppendInt(*textBuf, v, 10)
		end := len(*textBuf)
		param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
	case *int64:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			start := len(*textBuf)
			*textBuf = strconv.AppendInt(*textBuf, *v, 10)
			end := len(*textBuf)
			param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
		}
	case float64:
		start := len(*textBuf)
		*textBuf = strconv.AppendFloat(*textBuf, v, 'g', -1, 64)
		end := len(*textBuf)
		param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
	case *float64:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			start := len(*textBuf)
			*textBuf = strconv.AppendFloat(*textBuf, *v, 'g', -1, 64)
			end := len(*textBuf)
			param = shardservice.NumberBytesParam((*textBuf)[start:end:end])
		}
	case query.Number:
		param = shardservice.NumberParam(string(v))
	case *query.Number:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = shardservice.NumberParam(string(*v))
		}
	case vibejson.RawValue:
		param = postgresRawValueWriteParam(v, document)
	case *vibejson.RawValue:
		if v == nil {
			param = shardservice.NullParam()
		} else {
			param = postgresRawValueWriteParam(*v, document)
		}
	default:
		return param, fmt.Errorf("gateway: unsupported PostgreSQL parameter %T", value)
	}
	if document {
		if param.Kind == shardservice.ParamString {
			param.Kind = shardservice.ParamDocument
		} else if param.Kind != shardservice.ParamDocument {
			return param, ErrPlanParameters
		}
	}
	if !param.Valid() {
		return param, ErrPlanParameters
	}
	return param, nil
}

func argsHaveRawJSONContainer(args []any) bool {
	for _, arg := range args {
		var rv vibejson.RawValue
		switch v := arg.(type) {
		case vibejson.RawValue:
			rv = v
		case *vibejson.RawValue:
			if v == nil {
				continue
			}
			rv = *v
		default:
			continue
		}
		if _, isNum := rv.NumberBytes(); !isNum {
			return true
		}
	}
	return false
}

// distributedWriteCanBypassCatalogPrepareErr reports whether err from the
// single-shard autocommit catalog prepare is strictly an autocommit-only
// restriction that DistributedTxSession handles natively (such as omitting a
// nullable global-index column on INSERT, targeting a UNIQUE global index in
// ON CONFLICT, or running general ON CONFLICT DO UPDATE assignments).
func distributedWriteCanBypassCatalogPrepareErr(parsed *sqlast.Statement, err error) bool {
	if parsed == nil || err == nil {
		return false
	}
	if errors.Is(err, ErrGlobalIndexMaintenanceUnsupported) {
		return true
	}
	if parsed.Kind == sqlast.KindInsert && parsed.Insert != nil {
		if parsed.Insert.HasConflictAction() && distributedTxDMLShape(parsed, "") == nil {
			var fns *sqlast.FeatureNotSupportedError
			if errors.As(err, &fns) {
				return true
			}
		}
		if parsed.Insert.OnConflictUpdate != nil &&
			(errors.Is(err, ErrDistributedWriteUnsupported) || driver.IsReplicatedConflictProgramError(err)) {
			return true
		}
	}
	return false
}

func (e *Executor) validateDistributedWriteTables(ctx context.Context, parsed *sqlast.Statement) error {
	if e == nil || e.catalog == nil {
		return ErrNoCatalog
	}
	if parsed == nil {
		return nil
	}
	tables := collectDistributedWritePhysicalTables(parsed)
	if len(tables) == 0 {
		return nil
	}
	check := func(snapshot *Snapshot) error {
		if snapshot == nil {
			return ErrNoCatalog
		}
		for _, table := range tables {
			if _, _, _, ok := snapshot.plannerTableFor(table); !ok {
				return &PlanError{
					Table:  table,
					Reason: "no placement in pinned catalog generation",
					cause:  ErrTableNotPlaced,
				}
			}
		}
		return nil
	}
	snapshot := e.catalog.Current()
	err := check(snapshot)
	if err == nil || !errors.Is(err, ErrTableNotPlaced) {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	staleGeneration := snapshot.Generation()
	profile := e.profileFor(ClassInteractive)
	opctx, cancel := context.WithTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	if refreshErr := e.refreshAfterCatalogMiss(opctx, staleGeneration); refreshErr != nil {
		return preserveCatalogMiss(err, refreshErr)
	}
	return check(e.catalog.Current())
}

func collectDistributedWritePhysicalTables(parsed *sqlast.Statement) []string {
	if parsed == nil {
		return nil
	}
	seen := make(map[string]struct{}, 4)
	var tables []string
	add := func(name string) {
		if name == "" {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		tables = append(tables, name)
	}
	add(parsed.Table())
	switch parsed.Kind {
	case sqlast.KindInsert:
		if parsed.Insert != nil && parsed.Insert.Source != nil {
			for _, t := range collectSelectPhysicalTables(parsed.Insert.Source) {
				add(t)
			}
		}
	case sqlast.KindUpdate:
		if parsed.Update != nil && parsed.Update.Filter != nil {
			for _, t := range collectSelectPhysicalTables(parsed.Update.Filter) {
				add(t)
			}
		}
	case sqlast.KindDelete:
		if parsed.Delete != nil && parsed.Delete.Filter != nil {
			for _, t := range collectSelectPhysicalTables(parsed.Delete.Filter) {
				add(t)
			}
		}
	}
	return tables
}

// One session-local parse arena serves all short distributed writes. The
// syntax tree borrows owned statement text and holds the column types and
// typed literals of one catalog generation, so a later generation parses
// again; schema, routes and triggers are resolved on every execution.
type postgresWriteScratch struct {
	text       string
	generation uint64
	parser     sqlast.Parser
	stmt       sqlast.Statement
	types      []sqlast.SQLType // as in postgresStatement.columnTypes
}

// Keep the invoker scoped to one statement. CALL and direct writes use the
// same path, including any nested audit inserts and SET ROLE changes.
func (s *postgresSession) execTriggerAwareWrite(ctx context.Context, tx *DistributedTxSession, text string, args []any, image *returningImage) (driver.Result, [][]byte, error) {
	tx.triggerInvoker = s
	defer func() { tx.triggerInvoker = nil }()
	w := s.writeScratch
	if len(text) > maxPostgresReadCacheSQLBytes {
		// Still use cursor-owned output without retaining a large parse arena.
		w = new(postgresWriteScratch)
	} else if w == nil {
		w = new(postgresWriteScratch)
		s.writeScratch = w
	}
	snap := tx.executor.catalog.Current()
	if w.text == "" || w.text != text || w.generation != snap.Generation() || w.stmt.ClockBound {
		w.text = ""
		w.stmt = sqlast.Statement{}
		if err := w.parser.ParseStatement(&w.stmt, text); err != nil {
			return driver.Result{}, nil, err
		}
		var err error
		if w.types, err = bindWrite(ctx, snap, &w.stmt); err != nil {
			return driver.Result{}, nil, err
		}
		w.text, w.generation = text, snap.Generation()
	}
	return tx.execParsedWithReturning(ctx, snap, &w.stmt, text, args, w.types, image)
}

// updateAssignsPrimaryKey reports whether an UPDATE assigns a primary-key
// column of table, or replaces whole documents (which may change the key).
func updateAssignsPrimaryKey(update *sqlast.UpdateStmt, snap *Snapshot, table string) bool {
	_, pkColumns, _ := tableMetaFromSnapshot(snap, table)
	for i := range update.Assignments {
		for _, col := range pkColumns {
			if strings.EqualFold(update.Assignments[i].Column, col) {
				return true
			}
		}
	}
	return false
}
