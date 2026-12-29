package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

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
		if info, ok := s.txDDL.shadowView(parsed.Table()); ok {
			if info.Materialized {
				return nil, fmt.Errorf("%w: cannot modify materialized view %q", driver.ErrWrongObjectType, info.Name)
			}
			return nil, fmt.Errorf("%w: cannot modify view %q", driver.ErrWrongObjectType, info.Name)
		}
		if s.txDDL.isDroppedTable(parsed.Table()) {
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
		var filter *sqlast.SelectStmt
		switch parsed.Kind {
		case sqlast.KindUpdate:
			filter = parsed.Update.Filter
		case sqlast.KindDelete:
			filter = parsed.Delete.Filter
		}
		if err := s.backend.viewRegistry().checkViews(filter); err != nil {
			return nil, err
		}
	}
	requireDistributedTx := false
	if parsed.Kind == sqlast.KindInsert && parsed.ReturnsRows() && parsed.Insert.HasConflictAction() {
		if s.backend.DistributedTxn == nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				text, parsed.Insert.OnConflictPos,
				"ON CONFLICT with RETURNING requires distributed transactions",
			)
		}
		requireDistributedTx = true
	}
	var insertSelectSQL string
	var insertColumns []string
	var insertOnConflictDoNothing bool
	if parsed.Kind == sqlast.KindInsert && parsed.Insert.Source != nil {
		if s.backend.DistributedTxn != nil {
			requireDistributedTx = true
		} else if parsed.Insert.OnConflictUpdate != nil {
			return nil, sqlast.NewFeatureNotSupportedError(text, 0, "INSERT ... SELECT with ON CONFLICT DO UPDATE is not supported")
		}
		var extractErr error
		insertSelectSQL, extractErr = extractInsertSelectSource(text, parsed.Insert)
		if extractErr != nil {
			return nil, sqlast.NewFeatureNotSupportedError(text, 0, "RF3 PostgreSQL INSERT ... SELECT source could not be extracted")
		}
		expanded, viewed, err := s.expandViews(parsed.Insert.Source)
		if err != nil {
			return nil, err
		}
		if viewed {
			var source sqlast.Statement
			if err := new(sqlast.Parser).ParseStatement(&source, expanded); err != nil {
				return nil, err
			}
			if idx := strings.Index(text[parsed.Insert.SourcePos:], insertSelectSQL); idx >= 0 {
				start := parsed.Insert.SourcePos + idx
				text = text[:start] + expanded + text[start+len(insertSelectSQL):]
			}
			insertSelectSQL, parsed.Insert.Source = expanded, source.Select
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
	txDDLTarget := s.txDDL != nil && s.txDDL.tableNeedsShadowWrite(parsed.Table())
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
			foreignKeyTx = snapshot.writesForeignKeys(parsed)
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
			// A join-selected UPDATE or DELETE runs there too: its assignments
			// read the joined row, and a row matched twice changes once.
			if parsed.Kind == sqlast.KindUpdate && parsed.Update != nil && updateAssignsPrimaryKey(parsed.Update, snapshot, tableName) ||
				(parsed.Kind == sqlast.KindUpdate || parsed.Kind == sqlast.KindDelete) && changesJoinedRows(parsed) {
				requireDistributedTx = true
			}
			// Non-exact-PK UPDATE and non-finite-PK DELETE bypass the legacy
			// Phase-1 string-rewritten SELECT "$doc" scanner and sequential
			// preimage reads in replicated_sql_dml.go, running directly on
			// internal/stmt with batched scans and parallel preimage reads.
			if !requireDistributedTx && distributedTxDMLShape(parsed, text) == nil {
				if entry, replicated := snapshot.replicatedTableAtBytes(byteview.Bytes(tableName)); replicated {
					if profile, ok := snapshot.replicatedTableProfileAt(entry); ok {
						switch parsed.Kind {
						case sqlast.KindUpdate:
							if parsed.Update != nil && (len(parsed.Update.OrderBy) != 0 || parsed.Update.Limit != nil ||
								!replicatedSQLExactPrimaryFilter(parsed.Update.Filter, profile.PrimaryKeys)) {
								requireDistributedTx = true
							}
						case sqlast.KindDelete:
							if parsed.Delete != nil && (parsed.Delete.All || len(parsed.Delete.OrderBy) != 0 || parsed.Delete.Limit != nil ||
								!replicatedSQLFinitePrimaryFilter(parsed.Delete.Filter, profile.PrimaryKeys)) {
								requireDistributedTx = true
							}
						}
					}
				}
			}
			if parsed.Kind == sqlast.KindInsert && parsed.Insert.OnConflictUpdate != nil {
				primary, _ := snapshot.distributedInsertMeta(tableName)
				if validateConflictShardKeyAssignments(parsed.Insert.OnConflictUpdate, primary) != nil {
					requireDistributedTx = true
				}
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

type writeDocParam struct {
	ordinal int
	pos     int
}

type writeDocParamSet struct {
	inline   [4]writeDocParam
	n        int
	overflow []writeDocParam
}

func (s *writeDocParamSet) add(ordinal, pos int) {
	for i := range s.n {
		if s.inline[i].ordinal == ordinal {
			s.inline[i].pos = pos
			return
		}
	}
	for i := range s.overflow {
		if s.overflow[i].ordinal == ordinal {
			s.overflow[i].pos = pos
			return
		}
	}
	entry := writeDocParam{ordinal: ordinal, pos: pos}
	if s.n < len(s.inline) {
		s.inline[s.n] = entry
		s.n++
		return
	}
	s.overflow = append(s.overflow, entry)
}

func (s *writeDocParamSet) has(ordinal int) bool {
	for i := range s.n {
		if s.inline[i].ordinal == ordinal {
			return true
		}
	}
	for i := range s.overflow {
		if s.overflow[i].ordinal == ordinal {
			return true
		}
	}
	return false
}

func (s *writeDocParamSet) pos(ordinal int) int {
	for i := range s.n {
		if s.inline[i].ordinal == ordinal {
			return s.inline[i].pos
		}
	}
	for i := range s.overflow {
		if s.overflow[i].ordinal == ordinal {
			return s.overflow[i].pos
		}
	}
	return 0
}

func (s *writeDocParamSet) empty() bool { return s.n == 0 }

func (s *writeDocParamSet) clear() { *s = writeDocParamSet{} }

func postgresWriteDocumentParameters(parsed *sqlast.Statement) writeDocParamSet {
	var documents writeDocParamSet
	mark := func(op sqlast.Operand) {
		if op.Kind == sqlast.OperandParam {
			documents.add(op.Ordinal, op.Pos+1)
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
	documents writeDocParamSet,
) []query.ParameterType {
	if len(parameterTypes) == 0 || documents.empty() {
		return parameterTypes
	}
	filtered := append([]query.ParameterType(nil), parameterTypes...)
	hasType := false
	for index := range filtered {
		if documents.has(index) {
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

func postgresDMLParameterTypes(
	statement *query.DMLStatement,
	documents writeDocParamSet,
) []driver.ParamType {
	if statement == nil {
		return nil
	}
	var parameterTypes []driver.ParamType
	for index := 0; index < statement.NumParams(); index++ {
		if documents.has(index) {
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
			(errors.Is(err, ErrDistributedWriteUnsupported) || clusterdriver.IsReplicatedConflictProgramError(err)) {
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
	var seen *bytemap.Set
	var tables []string
	add := func(name string) {
		if name == "" {
			return
		}
		if seen == nil {
			if slices.Contains(tables, name) {
				return
			}
			if len(tables) < 16 {
				tables = append(tables, name)
				return
			}
			seen = bytemap.NewSet(len(tables) + 4)
			for _, t := range tables {
				seen.AddString(t)
			}
		}
		if !seen.AddString(name) {
			return
		}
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
