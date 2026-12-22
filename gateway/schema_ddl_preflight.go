package gateway

import (
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	jsondoc "github.com/thesyncim/vibejson/document"
)

const schemaDDLPreflightPageRows = 512

// ValidateReplicatedSchemaDDLData validates existing rows across every shard
// of table for data-dependent online ALTER TABLE actions (SET NOT NULL, ADD
// CHECK, and ALTER COLUMN TYPE) before starting shard shadow builds and again
// under the exclusive route drain. Failing here returns exact PostgreSQL
// SQLSTATE errors (23502, 23514, 22P02, 42804, 22012, 22003) without leaving
// uncommitted shadows or mutating the catalog.
func ValidateReplicatedSchemaDDLData(
	ctx context.Context,
	snapshot *Snapshot,
	replicatedExec *ReplicatedExecutor,
	table, sql string,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if snapshot == nil {
		return ErrNoCatalog
	}
	if replicatedExec == nil {
		return ErrReplicatedSQLWriteUnavailable
	}
	statement, err := sqlast.ParseStatement(sql)
	if err != nil {
		return err
	}
	if statement == nil || statement.Kind != sqlast.KindAlterTable || statement.AlterTable == nil {
		return nil
	}
	alt := statement.AlterTable
	switch alt.Action {
	case sqlast.AlterSetNotNull:
		return validateReplicatedSetNotNullData(ctx, snapshot, replicatedExec, table, alt)
	case sqlast.AlterAddConstraint:
		// BEFORE triggers apply only to proposed writes. Their physical CHECK
		// representation must never cause a scan of historical rows.
		if _, trigger, err := sqldriver.ParseReplicatedTriggerCheck(alt.NewName, alt.Column.CheckSQL); trigger {
			return err
		}
		return validateReplicatedAddCheckData(ctx, snapshot, replicatedExec, table, alt)
	case sqlast.AlterSetType:
		return validateReplicatedAlterTypeData(ctx, snapshot, replicatedExec, table, sql, alt)
	default:
		return nil
	}
}

func validateReplicatedSetNotNullData(
	ctx context.Context,
	snapshot *Snapshot,
	replicatedExec *ReplicatedExecutor,
	table string,
	alt *sqlast.AlterTableStmt,
) error {
	if alt.Column.Path == nil {
		return ErrSchemaRollout
	}
	ptr := string(alt.Column.Path.AppendPointer(nil))
	info, ok := snapshot.declaredTableInfo(table)
	if !ok {
		return nil
	}
	for _, col := range info.Columns {
		if col.Path == ptr && col.Required && col.Types&sqlast.TypeNull == 0 {
			return nil
		}
	}
	colName := strings.TrimPrefix(ptr, "/")
	checkSQL := fmt.Sprintf(
		`SELECT 1 FROM %s WHERE %s IS NULL OR %s IS MISSING LIMIT 1`,
		quoteSQLIdentifier(table), quoteSQLIdentifier(colName), quoteSQLIdentifier(colName),
	)
	foundViolation, err := replicatedTableAnyShardHasRow(ctx, snapshot, replicatedExec, table, checkSQL)
	if err != nil {
		return err
	}
	if foundViolation {
		return &store.SchemaViolationError{
			Path:   ptr,
			Actual: jsondoc.Null,
		}
	}
	return nil
}

func validateReplicatedAddCheckData(
	ctx context.Context,
	snapshot *Snapshot,
	replicatedExec *ReplicatedExecutor,
	table string,
	alt *sqlast.AlterTableStmt,
) error {
	chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
	if chkSQL == "" {
		return nil
	}
	querySQL := fmt.Sprintf(
		`SELECT 1 FROM %s WHERE NOT (%s) LIMIT 1`,
		quoteSQLIdentifier(table), chkSQL,
	)
	foundViolation, err := replicatedTableAnyShardHasRow(ctx, snapshot, replicatedExec, table, querySQL)
	if err != nil {
		return err
	}
	if foundViolation {
		if alt.NewName != "" {
			return fmt.Errorf("%w: check constraint %q of relation %q is violated by some row",
				sqldriver.ErrCheckViolation, alt.NewName, table)
		}
		return fmt.Errorf("%w: check constraint of relation %q is violated by some row",
			sqldriver.ErrCheckViolation, table)
	}
	return nil
}

func validateReplicatedAlterTypeData(
	ctx context.Context,
	snapshot *Snapshot,
	replicatedExec *ReplicatedExecutor,
	table, sql string,
	alt *sqlast.AlterTableStmt,
) error {
	if alt.Column.Path == nil {
		return ErrSchemaRollout
	}
	ptr := string(alt.Column.Path.AppendPointer(nil))
	colName := strings.TrimPrefix(ptr, "/")
	info, ok := snapshot.declaredTableInfo(table)
	if !ok {
		return nil
	}
	var oldCol sqldriver.ColumnInfo
	foundCol := false
	for _, col := range info.Columns {
		if col.Path == ptr {
			oldCol = col
			foundCol = true
			break
		}
	}
	if !foundCol {
		return nil
	}
	if !sqldriver.AlterTypeNeedsRowRewrite(oldCol.Types, alt.Column.Type, alt.UsingSQL) {
		return nil
	}
	conv, err := sqldriver.NewAlterTypeConverter(colName, alt.Column.Type, oldCol.Required, alt.UsingSQL, tableInfoColumns{info.Columns})
	if err != nil {
		return err
	}
	defer conv.Close()

	// Compile any CHECK constraints on the target schema so converted rows are
	// also validated against existing table CHECK constraints.
	var targetConstraints *sqldriver.ClusterTableConstraints
	if state, stateErr := initialCatalogState(snapshot); stateErr == nil {
		if decls, _, declErr := schemaDDLPlanDeclarations(state, table, sql); declErr == nil {
			for _, d := range decls {
				if d.Table == table {
					if compiled, cErr := sqldriver.CompileClusterTableConstraints(d.CreateTable); cErr == nil && compiled.HasChecks() {
						targetConstraints = compiled
					}
					break
				}
			}
		}
	}

	baseProfile, ok := snapshotReplicatedTableProfile(snapshot, table)
	if !ok || baseProfile.Relation == 0 {
		return ErrReplicatedSQLWriteUnavailable
	}
	pkCols := tablePrimaryKeyColumns(baseProfile.PrimaryKeys)
	if len(pkCols) == 0 {
		return ErrSchemaRollout
	}
	_, spec, manifest, ok := snapshot.plannerTableFor(table)
	if !ok || manifest == nil {
		return ErrSchemaRollout
	}

	profile := (Profile{}).withDefaults()
	pageRows := min(uint64(schemaDDLPreflightPageRows), profile.PerShardRows)
	if pageRows == 0 {
		pageRows = schemaDDLPreflightPageRows
	}
	pageBytes := max(profile.PerShardBytes, uint64(defaultOnlineBackfillPageBytes))
	firstPageSQL, nextPageSQL := buildCompositeKeysetPageSQL(table, pkCols, pageRows)

	for shardIdx := 0; shardIdx < manifest.ShardCount(); shardIdx++ {
		shardMeta, ok := manifest.ShardMetadataAt(shardIdx)
		if !ok {
			return ErrSchemaRollout
		}
		var replicas [ServingReplicaCount]ReplicatedEndpoint
		route, ok := snapshot.ResolveReplicatedRoute(spec.Name, shardMeta.ID, replicas[:0])
		if !ok {
			return ErrReplicatedRoute
		}
		var afterParams []shardservice.Param
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			var pageResp *shardservice.ShardResponse
			var nextCursor []shardservice.Param
			scanned := false
			for attempt := 0; attempt < maxOnlineBackfillPageRetries; attempt++ {
				req := &shardservice.ShardRequest{
					Distribution:         route.Distribution,
					Shard:                route.Shard,
					AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
					RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
					OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
					ExecutionMode:        shardservice.ExecutionReadOnly,
					ReadPolicy:           shardservice.ReadStrong,
					Deadline:             profile.PerShardDeadline,
					MaxRows:              pageRows,
					MaxResultBytes:       pageBytes,
					SQL:                  firstPageSQL,
				}
				if len(afterParams) > 0 {
					req.SQL = nextPageSQL
					req.Params = expandKeysetCursorParams(afterParams)
				}
				resp, queryErr := replicatedExec.QuerySQL(ctx, route, req)
				if queryErr != nil {
					if isRetryableBackfillError(queryErr) {
						if err := sleepBackfillRetry(ctx, attempt); err != nil {
							return err
						}
						continue
					}
					return queryErr
				}
				if resp == nil {
					return ErrSchemaRollout
				}
				if resp.Kind == shardservice.ResponseError {
					return shardError(resp)
				}
				pageResp = resp
				docIdx := len(pkCols)
				for _, row := range shardservice.JSONRows(&resp.Rows) {
					if len(row) < docIdx+1 || row[docIdx].Null || len(row[docIdx].Bytes) == 0 {
						return ErrSchemaRollout
					}
					converted, convErr := conv.ConvertDocument(row[docIdx].Bytes, int(baseProfile.MaxDocumentBytes))
					if convErr != nil {
						return convErr
					}
					if targetConstraints != nil {
						if chkErr := targetConstraints.ValidateCheck(converted, sqlClockFrom(ctx)); chkErr != nil {
							return chkErr
						}
					}
				}
				if resp.Rows.Len() > 0 {
					lastRow := shardservice.JSONRow(&resp.Rows, resp.Rows.Len()-1)
					if len(lastRow) < len(pkCols) {
						return ErrSchemaRollout
					}
					cursorParams := make([]shardservice.Param, len(pkCols))
					for ci := range pkCols {
						if lastRow[ci].Null || len(lastRow[ci].Bytes) == 0 {
							return ErrSchemaRollout
						}
						cursorParam, paramErr := backfillCursorParam(lastRow[ci].Bytes)
						if paramErr != nil {
							return paramErr
						}
						cursorParams[ci] = cursorParam
					}
					nextCursor = cursorParams
				}
				scanned = true
				break
			}
			if !scanned {
				return ErrReplicatedTransactionConflict
			}
			if pageResp == nil || uint64(pageResp.Rows.Len()) < pageRows {
				break
			}
			afterParams = nextCursor
		}
	}
	return nil
}

func replicatedTableAnyShardHasRow(
	ctx context.Context,
	snapshot *Snapshot,
	replicatedExec *ReplicatedExecutor,
	table, querySQL string,
) (bool, error) {
	_, spec, manifest, ok := snapshot.plannerTableFor(table)
	if !ok || manifest == nil {
		return false, ErrSchemaRollout
	}
	profile := (Profile{}).withDefaults()
	for shardIdx := 0; shardIdx < manifest.ShardCount(); shardIdx++ {
		shardMeta, ok := manifest.ShardMetadataAt(shardIdx)
		if !ok {
			return false, ErrSchemaRollout
		}
		var replicas [ServingReplicaCount]ReplicatedEndpoint
		route, ok := snapshot.ResolveReplicatedRoute(spec.Name, shardMeta.ID, replicas[:0])
		if !ok {
			return false, ErrReplicatedRoute
		}
		checked := false
		for attempt := 0; attempt < maxOnlineBackfillPageRetries; attempt++ {
			req := &shardservice.ShardRequest{
				Distribution:         route.Distribution,
				Shard:                route.Shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
				RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
				OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
				ExecutionMode:        shardservice.ExecutionReadOnly,
				ReadPolicy:           shardservice.ReadStrong,
				Deadline:             profile.PerShardDeadline,
				MaxRows:              1,
				MaxResultBytes:       profile.PerShardBytes,
				SQL:                  querySQL,
			}
			resp, queryErr := replicatedExec.QuerySQL(ctx, route, req)
			if queryErr != nil {
				if isRetryableBackfillError(queryErr) {
					if err := sleepBackfillRetry(ctx, attempt); err != nil {
						return false, err
					}
					continue
				}
				return false, queryErr
			}
			if resp == nil {
				return false, ErrSchemaRollout
			}
			if resp.Kind == shardservice.ResponseError {
				return false, shardError(resp)
			}
			if resp.Rows.Len() > 0 {
				return true, nil
			}
			checked = true
			break
		}
		if !checked {
			return false, ErrReplicatedTransactionConflict
		}
	}
	return false, nil
}
