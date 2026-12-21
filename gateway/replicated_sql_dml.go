package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

type replicatedSQLScannedRow struct {
	tuple    replicatedSQLKeyTuple
	document []byte
}

func replicatedMaxDocBytesInt(tableMax uint32, remaining uint64) int {
	limit := min(uint64(tableMax), remaining)
	if limit > uint64(math.MaxInt) {
		return math.MaxInt
	}
	return int(limit)
}

func (executor *Executor) executeReplicatedDMLRead(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	readQuery Query,
	profile Profile,
	remainingMutations uint64,
	remainingBytes uint64,
	hasLimit bool,
	hasOffsetOrGrouping bool,
) (*Result, error) {
	if executor == nil || data == nil || snapshot == nil {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	if remainingMutations == 0 {
		return nil, ErrTransactionMutationLimit
	}
	if remainingBytes == 0 {
		return nil, ErrTransactionByteLimit
	}
	readProfile := profile.withDefaults()
	readProfile.Policy = distribution.NewRoutePolicy(
		distribution.AdmissionAllowScatter, distribution.RouteLimits{},
	)
	readProfile.ReadPolicy = shardservice.ReadStrong
	if !hasOffsetOrGrouping && readProfile.PerShardRows > remainingMutations {
		readProfile.PerShardRows = remainingMutations
	}
	if !hasLimit && !hasOffsetOrGrouping && readProfile.MaxAggregateRows > remainingMutations {
		readProfile.MaxAggregateRows = remainingMutations
	}
	const minPlannerAggregateBytes = 1 << 20
	readByteCap := max(remainingBytes, minPlannerAggregateBytes)
	if !hasLimit && !hasOffsetOrGrouping && readProfile.MaxAggregateBytes > readByteCap {
		readProfile.MaxAggregateBytes = readByteCap
	}
	if !hasOffsetOrGrouping && readProfile.PerShardBytes > readByteCap {
		readProfile.PerShardBytes = readByteCap
	}
	var readExec *Executor
	if transport, ok := executor.client.(*ReplicatedSQLTransport); ok &&
		transport != nil && transport.Executor == data &&
		executor.catalog != nil && executor.catalog.Current() == snapshot {
		// Fast path: reuse the existing Executor (its plan cache, router pool,
		// and HLC clock) when its transport and catalog snapshot already match.
		readExec = executor
	} else {
		readExec = NewExecutor(
			&ReplicatedSQLTransport{Executor: data},
			NewCatalogHolder(snapshot),
			Options{
				MaxRetries:        -1,
				InternalAuthority: executor.internalAuthority,
				ResourceGuard:     executor.resourceGuard,
			},
		)
	}
	res, err := readExec.queryWithProfile(ctx, readQuery, readProfile)
	if err != nil {
		if errors.Is(err, ErrResultLimit) {
			if strings.Contains(err.Error(), "bytes") {
				return nil, errors.Join(ErrTransactionByteLimit, err)
			}
			return nil, errors.Join(ErrTransactionMutationLimit, err)
		}
		return nil, err
	}
	if uint64(len(res.Rows)) > remainingMutations {
		return nil, ErrTransactionMutationLimit
	}
	return res, nil
}

func buildSelectFromUpdate(sqlText, table string) (string, int, bool) {
	trimmed := strings.TrimSpace(sqlText)
	_, whereTail, setParamCount, ok := splitUpdateForGeneralRewrite(trimmed, table)
	if !ok {
		return "", 0, false
	}
	upper := strings.ToUpper(trimmed)
	updateIdx := findTopLevelKeyword(upper, "UPDATE")
	setIdx := findTopLevelKeyword(upper, "SET")
	if updateIdx < 0 || setIdx < updateIdx+len("UPDATE") {
		return "", 0, false
	}
	targetRef := extractTargetAliasOrTable(
		strings.TrimSpace(trimmed[updateIdx+len("UPDATE"):setIdx]), table,
	)
	return `SELECT ` + targetRef + `."$doc" FROM ` + whereTail, setParamCount, true
}

func bindReplicatedBypassWritePlan(
	prepared *PreparedPlan,
	args []any,
	primaryKeys []string,
) (*BoundWritePlan, error) {
	if prepared == nil || prepared.manifest == nil {
		return nil, &PlanError{Reason: "incomplete prepared write plan", cause: ErrDistributedWriteUnsupported}
	}
	if len(args) != prepared.params {
		return nil, &PlanError{
			Table:  prepared.table,
			Reason: fmt.Sprintf("got %d parameters, want %d", len(args), prepared.params),
			cause:  ErrPlanParameters,
		}
	}
	if err := validateGatewayBindArgs(args); err != nil {
		return nil, err
	}
	pointers := prepared.writeKeyPointers
	if len(pointers) != len(primaryKeys) {
		compiled, err := compileReplicatedKeyPointers(primaryKeys)
		if err != nil {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		pointers = compiled
	}
	bound := &BoundWritePlan{
		generation:   prepared.generation,
		table:        prepared.table,
		distribution: prepared.distribution,
		spec:         prepared.spec,
		manifest:     prepared.manifest,
		kind:         prepared.statement.Kind,
		keyPointers:  pointers,
	}
	if prepared.statement.Kind == sqlast.KindUpdate {
		if len(prepared.statement.Update.Assignments) == 0 {
			doc, err := writeOperandDocument(prepared.statement.Update.Doc, args)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrPlanParameters, err)
			}
			bound.updateDoc = doc
		} else {
			bound.updateAssignments = prepared.statement.Update.Assignments
			bound.updateArgs = args
		}
	}
	return bound, nil
}

func compileReplicatedKeyPointers(primaryKeys []string) ([]vibejson.CompiledPointer, error) {
	if len(primaryKeys) < 1 || len(primaryKeys) > distribution.KeyspaceWidth {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	pointers := make([]vibejson.CompiledPointer, len(primaryKeys))
	for i, pk := range primaryKeys {
		ptr, err := vibejson.CompilePointer(pk)
		if err != nil {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		pointers[i] = ptr
	}
	return pointers, nil
}

func ensureReplicatedKeyPointers(
	bound *BoundWritePlan,
	primaryKeys []string,
) ([]vibejson.CompiledPointer, error) {
	if bound != nil && len(bound.keyPointers) == len(primaryKeys) && len(primaryKeys) > 0 {
		return bound.keyPointers, nil
	}
	pointers, err := compileReplicatedKeyPointers(primaryKeys)
	if err != nil {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	if bound != nil {
		bound.keyPointers = pointers
	}
	return pointers, nil
}

func (executor *Executor) scanReplicatedSQLStatement(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	query Query,
	statement *replicatedSQLBoundStatement,
	profile Profile,
	remainingMutations uint64,
	remainingBytes uint64,
	workspace *GlobalIndexWorkspace,
) (uint64, error) {
	if statement == nil || statement.prepared == nil || statement.bound == nil {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	if data == nil {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	var (
		selectSQL        string
		selectParams     []shardservice.Param
		selectParamTypes []sqldriver.ParamType
		hasLimit         bool
	)
	switch statement.prepared.statement.Kind {
	case sqlast.KindUpdate:
		update := statement.prepared.statement.Update
		if update == nil {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		var setParamCount int
		var ok bool
		selectSQL, setParamCount, ok = buildSelectFromUpdate(query.SQL, statement.prepared.table)
		returningParamCount := 0
		if update.Returning != nil && update.Returning.Params > 0 {
			returningParamCount = update.Returning.Params
		}
		if !ok || setParamCount < 0 || setParamCount+returningParamCount > len(query.Params) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		selectEnd := len(query.Params) - returningParamCount
		selectParams = query.Params[setParamCount:selectEnd]
		if len(query.ParamTypes) >= selectEnd && len(query.ParamTypes) > 0 {
			selectParamTypes = query.ParamTypes[setParamCount:selectEnd]
		}
		hasLimit = update.Limit != nil
	case sqlast.KindDelete:
		del := statement.prepared.statement.Delete
		if del == nil {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		selectSQL = buildSelectFromDelete(query.SQL, statement.prepared.table)
		if selectSQL == "" {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		returningParamCount := 0
		if del.Returning != nil && del.Returning.Params > 0 {
			returningParamCount = del.Returning.Params
		}
		if returningParamCount > len(query.Params) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		selectEnd := len(query.Params) - returningParamCount
		selectParams = query.Params[:selectEnd]
		if len(query.ParamTypes) >= selectEnd && len(query.ParamTypes) > 0 {
			selectParamTypes = query.ParamTypes[:selectEnd]
		}
		hasLimit = del.Limit != nil
	default:
		return 0, ErrReplicatedSQLTransactionUnsupported
	}

	matched, err := executor.executeReplicatedDMLRead(
		ctx, snapshot, data,
		Query{
			SQL:        selectSQL,
			Params:     selectParams,
			ParamTypes: selectParamTypes,
			Class:      query.Class,
		},
		profile, remainingMutations, remainingBytes, hasLimit, false,
	)
	if err != nil {
		return 0, err
	}
	if len(matched.Rows) == 0 {
		statement.scannedRows = nil
		return 0, nil
	}
	pointers, err := ensureReplicatedKeyPointers(statement.bound, statement.profile.PrimaryKeys)
	if err != nil {
		return 0, err
	}
	rows := make([]replicatedSQLScannedRow, 0, len(matched.Rows))
	var seenBytes uint64
	for _, row := range matched.Rows {
		if len(row) != 1 || row[0].Null || len(row[0].Bytes) == 0 {
			return 0, ErrMalformedRequest
		}
		doc := row[0].Bytes
		if uint64(len(doc)) > uint64(statement.profile.MaxDocumentBytes) {
			return 0, ErrTransactionByteLimit
		}
		if uint64(len(doc)) > remainingBytes-seenBytes {
			return 0, ErrTransactionByteLimit
		}
		seenBytes += uint64(len(doc))
		tuple, tupleErr := replicatedSQLDocumentPrimaryTupleOwned(doc, pointers, workspace)
		if tupleErr != nil {
			return 0, tupleErr
		}
		rows = append(rows, replicatedSQLScannedRow{
			tuple:    tuple,
			document: doc,
		})
	}
	statement.scannedRows = rows
	return seenBytes, nil
}

func (executor *Executor) materializeReplicatedInsertSelect(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	query Query,
	statement *replicatedSQLBoundStatement,
	profile Profile,
	remainingMutations uint64,
	remainingBytes uint64,
	workspace *GlobalIndexWorkspace,
) (uint64, error) {
	if statement == nil || statement.prepared == nil || statement.bound == nil {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	if data == nil {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	insert := statement.prepared.statement.Insert
	if insert == nil || insert.Source == nil {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	sourceSQL, err := extractInsertSelectSource(query.SQL, insert)
	if err != nil {
		return 0, err
	}
	sourceParamCount := insert.Source.Params
	if sourceParamCount < 0 || sourceParamCount > len(query.Params) {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	var sourceParamTypes []sqldriver.ParamType
	if len(query.ParamTypes) >= sourceParamCount && len(query.ParamTypes) > 0 {
		sourceParamTypes = query.ParamTypes[:sourceParamCount]
	}
	hasOffsetOrGrouping := insert.Source.Offset != nil || len(insert.Source.GroupBy) != 0 || insert.Source.Distinct
	sourceRes, err := executor.executeReplicatedDMLRead(
		ctx, snapshot, data,
		Query{
			SQL:        sourceSQL,
			Params:     query.Params[:sourceParamCount],
			ParamTypes: sourceParamTypes,
			Class:      query.Class,
		},
		profile, remainingMutations, remainingBytes, insert.Source.Limit != nil, hasOffsetOrGrouping,
	)
	if err != nil {
		return 0, err
	}
	if len(sourceRes.Rows) == 0 {
		statement.bound.rowKeys = nil
		statement.bound.insertDoc = nil
		statement.bound.insertDocs = nil
		return 0, nil
	}
	pointers, err := ensureReplicatedKeyPointers(statement.bound, statement.profile.PrimaryKeys)
	if err != nil {
		return 0, err
	}
	var colNames []string
	if len(insert.Columns) > 0 {
		colNames = make([]string, len(insert.Columns))
		for i, col := range insert.Columns {
			if col == nil || len(col.Segments) != 1 || col.Segments[0].IsIndex || col.Segments[0].Key == "" {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
			colNames[i] = col.Segments[0].Key
		}
	}
	constraints := snapshot.declaredTableConstraints(statement.profile.Table)
	rowCount := len(sourceRes.Rows)
	rowKeys := make([][]distribution.Scalar, rowCount)
	docs := make([][]byte, rowCount)
	var materializedBytes uint64
	for i, row := range sourceRes.Rows {
		maxBytes := replicatedMaxDocBytesInt(
			statement.profile.MaxDocumentBytes,
			remainingBytes-materializedBytes,
		)
		doc, matErr := materializeInsertSelectRow(colNames, row, maxBytes)
		if matErr != nil {
			return 0, matErr
		}
		if constraints.HasDefaults() {
			doc, matErr = constraints.ApplyDefaultsWithIdentity(doc, maxBytes, insert.Overriding, sqldriver.ExprEnv{Sequences: executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
			if matErr != nil {
				return 0, matErr
			}
		}
		if uint64(len(doc)) > remainingBytes-materializedBytes {
			return 0, ErrTransactionByteLimit
		}
		materializedBytes += uint64(len(doc))
		tuple, tupleErr := replicatedSQLDocumentPrimaryTupleOwned(doc, pointers, workspace)
		if tupleErr != nil {
			return 0, tupleErr
		}
		rowKey := make([]distribution.Scalar, tuple.arity)
		copy(rowKey, tuple.slice())
		rowKeys[i] = rowKey
		docs[i] = doc
	}
	statement.bound.rowKeys = rowKeys
	if rowCount == 1 {
		statement.bound.insertDoc = docs[0]
	} else {
		statement.bound.insertDocs = docs
	}
	if err := statement.prepared.bindGlobalIndexInsertDocuments(statement.bound, docs); err != nil {
		return 0, err
	}
	return materializedBytes, nil
}

func materializeInsertSelectRow(
	columns []string,
	row []shardservice.Cell,
	maxDocBytes int,
) ([]byte, error) {
	if maxDocBytes <= 0 {
		return nil, ErrTransactionByteLimit
	}
	var raw []byte
	if len(columns) > 0 {
		if len(row) != len(columns) {
			return nil, ErrMalformedRequest
		}
		buf := make([]byte, 0, 128)
		buf = append(buf, '{')
		for i, col := range columns {
			if i > 0 {
				buf = append(buf, ',')
			}
			keyBytes, err := vibejson.Marshal(&col)
			if err != nil {
				return nil, err
			}
			buf = append(buf, keyBytes...)
			buf = append(buf, ':')
			if row[i].Null {
				buf = append(buf, "null"...)
			} else {
				buf = append(buf, row[i].Bytes...)
			}
			if len(buf) > maxDocBytes {
				return nil, ErrTransactionByteLimit
			}
		}
		buf = append(buf, '}')
		raw = buf
	} else {
		if len(row) != 1 || row[0].Null || len(row[0].Bytes) == 0 {
			return nil, ErrMalformedRequest
		}
		raw = row[0].Bytes
	}
	if len(raw) > maxDocBytes {
		return nil, ErrTransactionByteLimit
	}
	canonical, err := vibejson.AppendCanonicalize(nil, raw)
	if err != nil {
		return nil, err
	}
	if len(canonical) > maxDocBytes {
		return nil, ErrTransactionByteLimit
	}
	return canonical, nil
}

func (p *PreparedPlan) bindGlobalIndexInsertDocuments(
	bound *BoundWritePlan,
	docs [][]byte,
) error {
	if len(p.writeGlobalIndexes) == 0 || p.writeInsertConflict || len(docs) == 0 {
		return nil
	}
	bound.globalIndexes = make([]boundGlobalIndexMutation, 0, len(docs)*len(p.writeGlobalIndexes))
	bound.globalIndexArena = bound.globalIndexArena[:0]
	workspace := GlobalIndexWorkspace{locatorJSON: &bound.globalIndexLocatorJSON}
	baseMapper := distribution.NewNativeMapperWithBucketBits(
		bound.spec.Arity, bound.spec.EffectiveBucketBits(),
	)
	for rowOrdinal, document := range docs {
		basePoint, err := baseMapper.PointFor(bound.rowKeys[rowOrdinal])
		if err != nil {
			return fmt.Errorf("global index base row %d: %w", rowOrdinal, err)
		}
		baseTarget, ok := bound.manifest.ResolvePointTarget(basePoint)
		if !ok {
			return &CatalogError{Reason: "global index base row maps outside active manifest"}
		}
		for indexOrdinal := range p.writeGlobalIndexes {
			prepared := &p.writeGlobalIndexes[indexOrdinal]
			route, present, routeErr := prepared.program.RouteDocumentOptional(document, &workspace)
			if routeErr != nil {
				return fmt.Errorf(
					"global index %s row %d: %w",
					prepared.program.metadata.Name, rowOrdinal, routeErr,
				)
			}
			if !present {
				continue
			}
			if !sameWriteTarget(route.BaseTarget, baseTarget) {
				return &CatalogError{Reason: "global index locator does not identify the inserted base owner"}
			}
			bound.appendGlobalIndexRouteForRow(prepared, route, shardservice.MutationGlobalIndexPut, rowOrdinal)
		}
	}
	return nil
}

func isReplicatedExactPKUpdate(
	prepared *PreparedPlan,
	bound *BoundWritePlan,
	primaryKeys []string,
) bool {
	if prepared == nil || bound == nil || prepared.statement.Kind != sqlast.KindUpdate {
		return false
	}
	update := prepared.statement.Update
	if update == nil || len(update.OrderBy) != 0 || update.Limit != nil ||
		!replicatedSQLExactPrimaryFilter(update.Filter, primaryKeys) {
		return false
	}
	_, ok := replicatedSQLExactConstraint(bound.constraints, len(primaryKeys))
	return ok
}

func isReplicatedFinitePKDelete(
	prepared *PreparedPlan,
	bound *BoundWritePlan,
	primaryKeys []string,
) bool {
	if prepared == nil || bound == nil || prepared.statement.Kind != sqlast.KindDelete {
		return false
	}
	del := prepared.statement.Delete
	if del == nil || del.All || len(del.OrderBy) != 0 || del.Limit != nil ||
		!replicatedSQLFinitePrimaryFilter(del.Filter, primaryKeys) {
		return false
	}
	if len(primaryKeys) == 1 {
		return len(bound.constraints) == 1 &&
			bound.constraints[0].Kind == distribution.DomainFinite &&
			len(bound.constraints[0].Values) > 0
	}
	_, ok := replicatedSQLExactConstraint(bound.constraints, len(primaryKeys))
	return ok
}
