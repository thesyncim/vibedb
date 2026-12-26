package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// commitTxDDL commits staged cluster DDL alongside any pre-DDL or post-DDL DML,
// strictly obeying the shard-level invariant:
//
//	schema-transition=refused-over-active-transaction
//
// Ordering:
//  1. Preflight catalog-generation CAS conflict check on all touched base tables.
//     Created and altered sequences follow, before any row that holds one of
//     their values.
//  2. Terminate any open interactive dtx BEFORE running DDLBatch:
//     - If dtx has staged pre-DDL writes (or txWrites non-empty), commit them FIRST.
//     - If dtx is clean (no writes), roll it back so ActiveTransactionCount == 0!
//  3. Execute coalesced catalog DDL statements via DDLBatch (or fallback DDL).
//  4. Replay rows buffered in newTables + alteredDeferredWrites atomically; on
//     failure, issue compensating DROP TABLE IF EXISTS for every surviving newly
//     created table so no half-created schema leaks.
//  5. Commit shadow views and drop sequences.
func (s *postgresSession) commitTxDDL(
	ctx context.Context,
	st *sessionDDLState,
	dtx *DistributedTxSession,
	pendingWrites []Query,
) (resultErr error) {
	if st == nil {
		return nil
	}

	ctx, j, err := s.backend.jobs.Begin(ctx, s.sessionUser, "", "DDL BATCH")
	if err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}
	defer func() { resultErr = j.Complete(ctx, resultErr) }()
	if err := SealSchemaJob(ctx); err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}
	// Collect catalog DDL SQL statements in execution order and coalesce trivial
	// CREATE TABLE t; ...; DROP TABLE t; pairs into net no-ops.
	var rawCatalogSQLs []string
	for _, op := range st.ops {
		if op.isCatalogDDL {
			rawCatalogSQLs = append(rawCatalogSQLs, op.sql)
		}
	}
	effectiveSQLs, survivingCreatedTables, err := CoalesceClusterDDLBatch(rawCatalogSQLs)
	if err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}

	// 1. Preflight catalog-generation CAS conflict check against current catalog.
	if len(effectiveSQLs) > 0 {
		if conflictErr := s.checkTxDDLCatalogConflicts(st); conflictErr != nil {
			if dtx != nil {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
			}
			return conflictErr
		}
	}

	undoSequences, err := s.commitSequences(ctx, st)
	rowsCommitted := false
	defer func() {
		// A stored row may hold a value drawn since, which must not come up again.
		if resultErr != nil && !rowsCommitted && !isIndeterminateCommitError(resultErr) {
			undoSequences()
		}
	}()
	if err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}

	// 2. Terminate dtx / flush pre-DDL txWrites BEFORE running schema transitions
	//    so ActiveTransactionCount == 0 during every shard schema cut!
	if dtx != nil {
		if !dtx.IsClean() {
			if _, err := dtx.Commit(ctx); err != nil {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
				return err
			}
			rowsCommitted = true
		} else {
			if err := dtx.Rollback(ctx); err != nil {
				return err
			}
		}
	} else if len(pendingWrites) > 0 {
		if s.backend != nil && s.backend.WriteBatch != nil {
			if _, err := s.backend.WriteBatch(ctx, s.authority, pendingWrites); err != nil {
				return commitWriteFailure(ctx, err)
			}
			rowsCommitted = true
		} else if s.backend != nil && s.backend.Write != nil {
			for _, q := range pendingWrites {
				if _, err := s.backend.Write(ctx, s.authority, q); err != nil {
					return commitWriteFailure(ctx, err)
				}
				rowsCommitted = true
			}
		}
	}

	// 3. Execute coalesced catalog DDL batch while ActiveTransactionCount == 0.
	if len(effectiveSQLs) > 0 {
		if s.backend != nil && s.backend.DDLBatch != nil {
			if err := s.backend.DDLBatch(ctx, s.authority, st.baseCatalogGen, effectiveSQLs); err != nil {
				return err
			}
		} else if s.backend != nil && s.backend.DDL != nil {
			var createdSoFar []string
			for _, stmtSQL := range effectiveSQLs {
				if err := s.backend.DDL(ctx, s.authority, stmtSQL); err != nil {
					if !isIndeterminateCommitError(err) {
						if compErr := s.compensateDropCreatedTables(ctx, createdSoFar); compErr != nil {
							return errors.Join(err, compErr)
						}
					}
					return err
				}
				var p sqlast.Parser
				var parsed sqlast.Statement
				if p.ParseStatement(&parsed, stmtSQL) == nil && parsed.CreateTable != nil {
					createdSoFar = append(createdSoFar, parsed.CreateTable.Table)
				}
			}
		} else {
			return sqlast.NewFeatureNotSupportedError(effectiveSQLs[0], 0, "coordinated SQL DDL is not configured for this endpoint")
		}
	}

	// 4. Replay rows buffered in surviving newly created tables + deferred altered writes.
	replayQueries := buildReplayQueriesForTxDDL(st, survivingCreatedTables)
	if len(replayQueries) > 0 {
		if err := s.replayTxDDLWrites(ctx, replayQueries); err != nil {
			if !isIndeterminateCommitError(err) {
				if compErr := s.compensateDropCreatedTables(ctx, survivingCreatedTables); compErr != nil {
					return errors.Join(err, compErr)
				}
			}
			return err
		}
		rowsCommitted = true
	}

	// 5. Apply shadow views and drop sequences.
	if st.viewsTouched && s.backend != nil {
		replaced, err := s.commitShadowViews(st)
		if err != nil {
			return err
		}
		if replaced {
			s.endOldLeases()
		}
	}
	return s.dropCommittedSequences(ctx, st)
}

func (s *postgresSession) checkTxDDLCatalogConflicts(st *sessionDDLState) error {
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	cur := s.backend.Executor.catalog.Current()
	if cur == nil || cur.Generation() == st.baseCatalogGen {
		return nil
	}
	// Catalog generation advanced concurrently: verify no table touched by this
	// transaction changed existence, schema generation, or declaration!
	profiles := cur.ReplicatedTableProfiles()
	var profileIdx bytemap.Table[uint32]
	if len(profiles) > 0 {
		profileIdx.Reserve(len(profiles))
		for i := range profiles {
			profileIdx.PutString(profiles[i].Table, uint32(i))
		}
	}
	decls := cur.ReplicatedTableDeclarations()
	var declIdx bytemap.Table[uint32]
	if len(decls) > 0 {
		declIdx.Reserve(len(decls))
		for i := range decls {
			declIdx.PutString(decls[i].Table, uint32(i))
		}
	}
	var touched bytemap.Set
	for _, op := range st.ops {
		if !op.isCatalogDDL || op.table == "" {
			continue
		}
		if !touched.AddString(op.table) {
			continue
		}
		tbl := op.table
		e, _ := st.tableEntry(tbl)
		existed := e != nil && e.flags&ddlTblBaseExisted != 0
		pIdx, curExists := profileIdx.GetString(tbl)
		if !existed {
			if curExists {
				return fmt.Errorf("%w: table %q was created concurrently", driver.ErrTransactionConflict, tbl)
			}
			continue
		}
		if !curExists {
			return fmt.Errorf("%w: table %q was dropped concurrently", driver.ErrTransactionConflict, tbl)
		}
		var curDecl string
		if dIdx, ok := declIdx.GetString(tbl); ok {
			curDecl = decls[dIdx].CreateTable
		}
		if profiles[pIdx].SchemaGeneration != e.baseSchemaGen || curDecl != e.baseDecl {
			return fmt.Errorf("%w: table %q schema was modified concurrently", driver.ErrTransactionConflict, tbl)
		}
	}
	return nil
}

func buildReplayQueriesForTxDDL(st *sessionDDLState, survivingCreated []string) []Query {
	var queries []Query
	for _, tableName := range survivingCreated {
		e, ok := st.tableEntry(tableName)
		if !ok || e.newTable == nil || len(e.newTable.order) == 0 {
			continue
		}
		nt := e.newTable
		var insSQL strings.Builder
		insSQL.WriteString("INSERT INTO ")
		insSQL.WriteString(quoteSQLIdentifier(tableName))
		insSQL.WriteString(" VALUES ")
		params := make([]shardservice.Param, 0, len(nt.order))
		for i, idx := range nt.order {
			if i > 0 {
				insSQL.WriteString(", ")
			}
			insSQL.WriteString("(?)")
			params = append(params, shardservice.DocumentBytesParam(bytes.Clone(nt.docAtEntry(idx))))
		}
		queries = append(queries, Query{
			SQL:    insSQL.String(),
			Params: params,
			Class:  ClassBatch,
		})
	}
	for _, dw := range st.alteredDeferredWrites {
		queries = append(queries, Query{
			SQL:        dw.sql,
			Params:     dw.params,
			ParamTypes: dw.paramTypes,
			Class:      ClassBatch,
		})
	}
	return queries
}

func (s *postgresSession) replayTxDDLWrites(ctx context.Context, queries []Query) error {
	if len(queries) == 0 || s.backend == nil {
		return nil
	}
	// Prefer an atomic DistributedTxSession when DistributedTxn is configured.
	if s.backend.DistributedTxn != nil {
		replayDtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
		if err != nil {
			return err
		}
		for _, q := range queries {
			args := decodeShardParamsToArgs(q.Params)
			if _, err := replayDtx.ExecSQL(ctx, q.SQL, args); err != nil {
				_ = replayDtx.Rollback(context.WithoutCancel(ctx))
				return err
			}
		}
		if _, err := replayDtx.Commit(ctx); err != nil {
			_ = replayDtx.Rollback(context.WithoutCancel(ctx))
			return err
		}
		return nil
	}
	if s.backend.WriteBatch != nil {
		_, err := s.backend.WriteBatch(ctx, s.authority, queries)
		return commitWriteFailure(ctx, err)
	}
	if s.backend.Write != nil {
		for _, q := range queries {
			if _, err := s.backend.Write(ctx, s.authority, q); err != nil {
				return commitWriteFailure(ctx, err)
			}
		}
		return nil
	}
	return driver.ErrReadOnlyTransaction
}

func decodeShardParamsToArgs(params []shardservice.Param) []any {
	if len(params) == 0 {
		return nil
	}
	out := make([]any, len(params))
	for i, p := range params {
		switch p.Kind {
		case shardservice.ParamNull:
			out[i] = nil
		case shardservice.ParamBool:
			out[i] = p.Bool
		case shardservice.ParamString:
			out[i] = string(p.Bytes)
		case shardservice.ParamDocument:
			out[i] = bytes.Clone(p.Bytes)
		case shardservice.ParamNumber:
			out[i] = query.Number(string(p.Bytes))
		default:
			out[i] = string(p.Bytes)
		}
	}
	return out
}

func isIndeterminateCommitError(err error) bool {
	return errors.Is(err, ErrCommitOutcomeUnknown) ||
		errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) ||
		errors.Is(err, raftservice.ErrOutcomeUnknown)
}

func (s *postgresSession) compensateDropCreatedTables(ctx context.Context, createdTables []string) error {
	if len(createdTables) == 0 || s.backend == nil {
		return nil
	}
	compCtx := context.WithoutCancel(ctx)
	dropSQLs := make([]string, 0, len(createdTables))
	for i := len(createdTables) - 1; i >= 0; i-- {
		dropSQLs = append(dropSQLs, "DROP TABLE IF EXISTS "+quoteSQLIdentifier(createdTables[i]))
	}
	if s.backend.DDLBatch != nil {
		return s.backend.DDLBatch(compCtx, s.authority, 0, dropSQLs)
	}
	if s.backend.DDL != nil {
		var compErr error
		for _, sqlText := range dropSQLs {
			if err := s.backend.DDL(compCtx, s.authority, sqlText); err != nil {
				compErr = errors.Join(compErr, err)
			}
		}
		return compErr
	}
	return nil
}

// commitShadowViews publishes a transaction's view changes. replaced reports
// that one took away or changed a view that already existed.
func (s *postgresSession) commitShadowViews(st *sessionDDLState) (replaced bool, err error) {
	reg := s.backend.viewRegistry()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	saved := reg.views.clone()
	for i := range st.viewEntries {
		e := &st.viewEntries[i]
		if e.flags&ddlViewDropped != 0 && e.flags&ddlViewCreated == 0 {
			_, had := saved.get(e.name)
			reg.views.delete(e.name)
			replaced = replaced || had
		}
		if e.flags&ddlViewCreated != 0 && e.flags&ddlViewShadow != 0 {
			_, had := saved.get(e.name)
			replaced = replaced || had
			reg.views.set(cloneViewInfo(e.info))
		}
	}
	if err := reg.saveLocked(context.Background()); err != nil {
		reg.views = saved
		return false, err
	}
	return replaced, nil
}

// Unused import guards.
var _ = errors.Is
