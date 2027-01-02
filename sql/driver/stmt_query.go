package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// queryRows is the typed query primitive shared by database/sql and the public
// runtime. args must be connection-owned storage: it is cleared on return so an
// idle session never pins caller values. Runtime callers copy interface headers
// into conn.args before arriving here.
func (s *stmt) queryRows(ctx context.Context, args []any) (*rows, error) {
	return s.queryRowsCandidates(ctx, args, nil, nil, nil)
}

func (s *stmt) queryRowsCandidates(
	ctx context.Context,
	args []any,
	primaryPaths [][]byte,
	candidateKeys [][]byte,
	open pagedReader,
) (*rows, error) {
	defer clear(args)
	candidateRead := candidateKeys != nil
	if s.closed {
		return nil, errors.New("vibedb: statement is closed")
	}
	if !candidateRead && s.query != nil &&
		s.conn.pointExecution() == nil && s.conn.tx == nil && !s.conn.inExplicitTransaction() &&
		s.conn.clock.depth == 0 && !s.mutationCTE && s.mutation == nil && !s.explain &&
		!s.referencesGraph && !s.tempOp && !s.hasTempDep && s.portal == nil &&
		s.outputProcedure() == nil && s.views == nil && s.conn.exec.Options.Graph == nil &&
		(s.tree == nil || s.tree.Select == nil || s.tree.Select.LockMode == sqlast.RowLockNone) &&
		(s.pointCandidate || s.compositePointCandidate) && len(s.dependencies) <= 1 && s.conn.db != nil &&
		(s.conn.db.routines == nil || s.conn.db.routines.Count() == 0) {
		if s.query.IsDirectPoint() {
			if r, ok, err := s.tryFastDirectPointQuery(ctx, args); ok {
				return r, err
			}
		} else if s.pointCandidate && s.pointPredicate != nil && s.pointPredicate.Kind == sqlast.ExprIn &&
			s.computed == nil && len(s.paramColumnTypes) == 0 {
			if r, ok, err := s.tryFastColumnarMultiInQuery(ctx, args); ok {
				return r, err
			}
		}
	}
	s.conn.enterStatement(ctx)
	defer s.conn.leaveStatement()
	s.conn.applyTrgmExecOptions()
	isScalarGraphCandidate := s.query != nil && s.query.Table() == "" && len(s.dependencies) == 0 && !s.mutationCTE && !s.explain
	if isScalarGraphCandidate && (s.referencesGraph || s.conn.functionRegistry().hasGraph()) && (s.conn.exec.Options.Graph == nil || s.conn.exec.Options.Graph.Catalog == nil) &&
		s.conn.hasPersistentPropertyGraphs() {
		s.conn.attachSessionGraphsIfNeeded()
	}
	if g := s.conn.exec.Options.Graph; g != nil {
		previous := g.Context
		g.Context = ctx
		if catalog, ok := g.Catalog.(*sessionGraphs); ok {
			catalog.scalar = isScalarGraphCandidate
		}
		defer func() {
			if catalog, ok := g.Catalog.(*sessionGraphs); ok {
				catalog.finish()
			}
			g.Context = previous
		}()
	}
	if (s.mutationCTE || s.mutation != nil) && s.conn.memory != nil {
		s.conn.temps.beforeWrite()
	}
	if s.mutationCTE {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support data-modifying CTEs")
		}
		if err := s.checkPositionalArgumentCount(len(args)); err != nil {
			return nil, err
		}
		if err := s.checkQueryReady(ctx); err != nil {
			return nil, err
		}
		return s.queryMutationCTEArgs(ctx, args)
	}
	if s.sqlPrepare != nil && s.sqlPrepare.returnsRows() {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support EXECUTE")
		}
		if err := s.checkQueryReady(ctx); err != nil {
			return nil, err
		}
		return s.conn.querySQLPrepare(ctx, s.sqlPrepare)
	}
	if s.query == nil && !s.explain && s.outputProcedure() == nil && (s.portal == nil || s.portal.IsClose || s.portal.IsMove) {
		return nil, fmt.Errorf("vibedb: %s returns no rows; use Exec", s.tree.Kind)
	}
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		return nil, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		return nil, err
	}
	if err := s.checkQueryReady(ctx); err != nil {
		return nil, err
	}

	return s.dispatchQuery(ctx, args, primaryPaths, candidateKeys, open)
}

func (s *stmt) checkQueryReady(ctx context.Context) error {
	if err := s.conn.usable(ctx); err != nil {
		return err
	}
	if s.conn.open {
		return errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		return err
	}
	return contextCheckpoint(ctx)
}

func (s *stmt) dispatchQuery(ctx context.Context, args []any, primaryPaths, candidateKeys [][]byte, open pagedReader) (*rows, error) {
	candidateRead := candidateKeys != nil
	if s.portal != nil {
		cur, err := s.portal.Fetch(&s.conn.portals, &s.conn.exec)
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cur, nil), nil
	}
	if s.outputProcedure() != nil {
		if candidateRead || s.conn.pointExecution() != nil {
			return nil, errors.New("CALL does not accept candidate reads")
		}
		return s.queryProcedureRows(ctx, args)
	}
	if s.conn.pointExecution() != nil {
		return s.queryPointExecution(ctx, args, primaryPaths, candidateKeys)
	}
	if s.tempOp || s.hasTempDep {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support temporary tables")
		}
		return s.queryTempRows(ctx, args, open)
	}
	if s.explain {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys cannot execute EXPLAIN")
		}
		return s.queryExplainRows(ctx, args)
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil && s.tree.Merge.Returning != nil {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys require a read-only SELECT")
		}
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		cursor, err := s.conn.queryMergeReturningCursor(ctx, s.tree.Merge, args, s.query.Columns())
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	if s.mutation != nil {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys require a read-only SELECT")
		}
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		return s.queryReturningRows(ctx, args)
	}
	if sourceIndependentStatement(s.query) {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys require one physical table")
		}
		return s.queryIndependentRows(ctx, args)
	}
	if s.virtualCatalog {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support virtual catalog queries")
		}
		return s.queryVirtualCatalogRows(ctx, args)
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindSelect && s.tree.Select != nil &&
		s.tree.Select.LockMode != sqlast.RowLockNone {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support row-locking SELECT")
		}
		return s.queryLockedRows(ctx, args)
	}
	if s.conn.tx != nil {
		return s.queryTransactionRows(ctx, args, primaryPaths, candidateKeys, open)
	}
	return s.queryStoredRows(ctx, args, primaryPaths, candidateKeys)
}

func (s *stmt) queryProcedureRows(ctx context.Context, args []any) (*rows, error) {
	firstPortal := len(s.conn.portals.entries)
	if _, err := s.execCall(ctx, args, &s.conn.exec); err != nil {
		return nil, err
	}
	cur, err := query.NewResultCursor(&s.conn.exec.Result)
	if err != nil {
		return nil, err
	}
	s.conn.open = true
	r := s.conn.resetRows(s, cur, nil)
	// CALL appends exports in declaration order. The connection
	// cannot modify the registry until the result is closed.
	if len(s.conn.portals.entries) > firstPortal {
		r.pendingPortals = s.conn.portals.entries[firstPortal:]
	}
	return r, nil
}

func (s *stmt) queryExplainRows(ctx context.Context, args []any) (*rows, error) {
	if s.tree != nil && s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil {
		m := s.tree.Merge
		plan := fmt.Sprintf("Merge on %s (clauses=%d)", m.TargetTable, len(m.Clauses))
		if s.analyze {
			if err := s.conn.requireDirectWriteAllowed(); err != nil {
				return nil, err
			}
			started := time.Now()
			affected, _, _, err := s.conn.runMergeInternal(ctx, m, args, false)
			if err != nil {
				return nil, err
			}
			plan = fmt.Sprintf("%s (actual rows=%d time=%s)", plan, affected, time.Since(started))
		}
		s.conn.open = true
		return s.conn.resetRows(s, query.NewTextCursor("QUERY PLAN", plan), nil), nil
	}
	if s.analyze {
		return s.analyzeRows(ctx, args)
	}
	if s.conn.tx != nil {
		var views []viewDependency
		if s.views != nil {
			views = s.views.dependencies
		}
		if err := s.conn.tx.refreshStatementCut(
			ctx, s.query.Table(), s.dependencies, views,
		); err != nil {
			return nil, err
		}
	}
	plan, err := s.explainPlan(ctx, args)
	if err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(
		s, query.NewTextCursor("QUERY PLAN", plan), nil,
	), nil
}

func (s *stmt) queryReturningRows(ctx context.Context, args []any) (*rows, error) {
	var err error
	var cursor query.Cursor
	if s.conn.tx != nil {
		if handled, _, pErr := s.conn.tryExecPartitionedInTx(ctx, s.mutation, args, s, s.query, &cursor); handled {
			err = pErr
		} else if handled, cur, txErr := s.conn.tx.tryExecExtendedMutationReturningContext(ctx, s, args); handled {
			cursor, err = cur, txErr
		} else {
			cursor, err = s.conn.tx.execPreparedMutationReturningContext(
				ctx, s, args,
			)
		}
	} else {
		cursor, err = s.conn.preparedMutationReturningContext(
			ctx, s, args,
		)
		if err != nil && errors.Is(err, durable.ErrBatchTooLarge) && s.stagedAutocommitEligible(0) {
			cursor, err = s.queryStagedAutocommit(ctx, args)
		}
	}
	if err != nil {
		s.conn.dropReturningStream()
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

// A source-independent SELECT or compound (including bare/all-VALUES) uses the
// complete prepared set runtime and its ordinary result/intermediate
// accounts. The parser and dependency walk prove that a statement reaching
// this branch has no physical relation, so it cannot divert a stored-row
// query or its transaction snapshot.
func (s *stmt) queryIndependentRows(ctx context.Context, args []any) (*rows, error) {
	if s.conn.tx != nil && s.views != nil && len(s.views.dependencies) != 0 {
		if err := s.conn.tx.refreshStatementCut(
			ctx, "", nil, s.views.dependencies,
		); err != nil {
			return nil, err
		}
	}
	if err := s.validatePreparedViewDependencies(ctx); err != nil {
		return nil, err
	}
	return s.runQuerySource(ctx, args, query.Source{})
}

func (s *stmt) openRowsChecked(ctx context.Context, cursor query.Cursor) (*rows, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

func (s *stmt) runQuerySource(ctx context.Context, args []any, source query.Source) (*rows, error) {
	cursor, runErr := s.query.RunInto(&s.conn.exec, source, args)
	if runErr != nil {
		return nil, runErr
	}
	return s.openRowsChecked(ctx, cursor)
}

func (s *stmt) queryPointKeys(args []any, candidateKeys [][]byte, maxKeyBytes int) ([]string, error) {
	if candidateKeys != nil {
		return s.conn.borrowPointCandidateKeys(candidateKeys, maxKeyBytes)
	}
	return s.conn.bindPointPredicateKeys(s.pointPredicate, args, maxKeyBytes)
}

func (s *stmt) queryIndexSource(ctx context.Context, args []any, t *table, snapshot *durable.Snapshot) (query.Source, bool, bool, error) {
	if s.hnswPlan != nil {
		src, used, vector, err := s.conn.hnswQuerySource(ctx, s.hnswPlan, t, snapshot, args)
		if used || err != nil {
			return src, used, vector, err
		}
	}
	if s.sidecar != nil {
		src, used, err := s.conn.sidecarQuerySource(ctx, s.sidecar, t, snapshot, args)
		return src, used, false, err
	}
	return query.Source{}, false, false, nil
}

// acquireQuerySnapshot pins the table for one query. A live snapshot leaves the
// rows of the last writes in memory, which suits a query that reads few rows.
func (c *conn) acquireQuerySnapshot(collection *durable.Table, live bool) (*durable.Snapshot, bool, error) {
	if !c.querySnapInUse && c.rowset.snapshot != &c.querySnap {
		if live {
			if err := collection.SnapshotLiveInto(&c.querySnap); err != nil {
				return nil, false, err
			}
			c.querySnapInUse = true
			return &c.querySnap, true, nil
		}
		if err := collection.SnapshotIntoExclusive(&c.querySnap); err != nil {
			return nil, false, err
		}
		c.querySnapInUse = true
		return &c.querySnap, true, nil
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		return nil, false, err
	}
	return snapshot, false, nil
}

func (c *conn) releaseQuerySnapshot(snapshot *durable.Snapshot, inline bool) {
	if snapshot != nil {
		_ = snapshot.Close()
	}
	if inline {
		c.querySnapInUse = false
	}
}

func (c *conn) borrowPointCandidateKeys(
	encoded [][]byte,
	maxKeyBytes int,
) ([]string, error) {
	clear(c.pointKeys)
	c.pointKeys = c.pointKeys[:0]
	for i := range encoded {
		key := encoded[i]
		if len(key) == 0 || len(key) > maxKeyBytes ||
			(i != 0 && bytes.Compare(encoded[i-1], key) >= 0) {
			clear(c.pointKeys)
			c.pointKeys = c.pointKeys[:0]
			return nil, fmt.Errorf("vibedb: candidate primary key %d is not canonical", i)
		}
		c.pointKeys = append(c.pointKeys, byteview.String(key))
	}
	return c.pointKeys, nil
}
