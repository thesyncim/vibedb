package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
	if !candidateRead && s.query != nil && s.query.IsDirectPoint() &&
		s.conn.pointRead == nil && s.conn.tx == nil && !s.conn.inExplicitTransaction() &&
		s.conn.clock.depth == 0 && !s.mutationCTE && s.mutation == nil && !s.explain &&
		!s.referencesGraph && !s.tempOp && !s.hasTempDep && s.portal == nil &&
		s.outputProcedure() == nil && s.views == nil && s.conn.exec.Options.Graph == nil &&
		s.pointCandidate && len(s.dependencies) <= 1 && s.conn.db != nil &&
		(s.conn.db.wasmFuncs == nil || s.conn.db.wasmFuncs.Count() == 0) {
		if r, ok, err := s.tryFastDirectPointQuery(ctx, args); ok {
			return r, err
		}
	}
	s.conn.enterStatement(ctx)
	defer s.conn.leaveStatement()
	s.conn.applyTrgmExecOptions()
	isScalarGraphCandidate := s.query != nil && s.query.Table() == "" && len(s.dependencies) == 0 && !s.mutationCTE && !s.explain
	if s.referencesGraph && isScalarGraphCandidate && (s.conn.exec.Options.Graph == nil || s.conn.exec.Options.Graph.Catalog == nil) &&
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
		if err := s.conn.usable(ctx); err != nil {
			return nil, err
		}
		if s.conn.open {
			return nil, errors.New("vibedb: close the current rows before querying again on this connection")
		}
		if err := s.checkRBAC(); err != nil {
			return nil, err
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		return s.queryMutationCTEArgs(ctx, args)
	}
	if s.query == nil && !s.explain && s.outputProcedure() == nil && (s.portal == nil || s.portal.IsClose) {
		return nil, fmt.Errorf("vibedb: %s returns no rows; use Exec", s.tree.Kind)
	}
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		return nil, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		return nil, err
	}
	if err := s.conn.usable(ctx); err != nil {
		return nil, err
	}
	if s.conn.open {
		return nil, errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.portal != nil {
		cur, err := s.portal.Fetch(&s.conn.portals, &s.conn.exec)
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cur, nil), nil
	}
	if s.outputProcedure() != nil {
		if candidateRead || s.conn.pointRead != nil {
			return nil, errors.New("CALL does not accept candidate reads")
		}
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
	if s.conn.pointRead != nil {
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
		var cursor query.Cursor
		if s.conn.tx != nil {
			if handled, cur, txErr := s.conn.tx.tryExecExtendedMutationReturningContext(ctx, s, args); handled {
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
	if sourceIndependentStatement(s.query) {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys require one physical table")
		}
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
		cursor, runErr := s.query.RunInto(&s.conn.exec, query.Source{}, args)
		if runErr != nil {
			return nil, runErr
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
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
		if err := s.conn.tx.beginQueryStatement(ctx, s); err != nil {
			return nil, err
		}
		if err := s.validateTransactionViewDependencies(); err != nil {
			return nil, err
		}
		if s.transactionRequiresCatalogSource() {
			if candidateRead {
				return nil, errors.New("vibedb: candidate keys do not support catalog joins")
			}
			for _, dependency := range s.dependencies {
				if st := s.conn.tx.tables.get(dependency.name); st != nil && st.incarnation != nil &&
					st.incarnation.meta.isUnpopulatedMatView() {
					return nil, fmt.Errorf(
						"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
						ErrMaterializedViewNotPopulated, dependency.name,
					)
				}
			}
			if open != nil && s.pageJoinEligible(false) {
				return nil, open.openPaged(ctx, s, args, nil, nil)
			}
			if cursor, handled, err := s.tryRunTxCleanDurableCatalog(ctx, args); handled {
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
			if s.txDirectJoinEligible() {
				txJoinSrc := s.conn.bindTransactionJoinIndexSource(s.conn.tx, s.dependencies)
				txJoinRows := s.conn.tx.maxDependencyRows(s.dependencies)
				prevWorkers := s.conn.exec.Options.Workers
				if w := driverDynamicWorkers(prevWorkers, txJoinRows, false); w != prevWorkers {
					s.conn.exec.Options.Workers = w
				}
				s.conn.exec.Options.JoinIndexSource = txJoinSrc
				cursor, err := s.query.RunInto(&s.conn.exec, query.Source{}, args)
				s.conn.exec.Options.JoinIndexSource = nil
				s.conn.exec.Options.Workers = prevWorkers
				s.conn.unbindJoinIndexSource()
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
			if len(s.dependencies) == 0 && s.query.Table() == "" {
				cursor, err := s.query.RunInto(&s.conn.exec, query.Source{}, args)
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
			source, err := s.conn.materializeTransactionJoinSource(
				ctx, s.conn.tx, s.query.Table(), s.dependencies)
			if err != nil {
				return nil, err
			}
			txJoinRows := s.conn.tx.maxDependencyRows(s.dependencies)
			prevWorkers := s.conn.exec.Options.Workers
			if w := driverDynamicWorkers(prevWorkers, txJoinRows, false); w != prevWorkers {
				s.conn.exec.Options.Workers = w
				defer func() { s.conn.exec.Options.Workers = prevWorkers }()
			}
			cursor, err := s.query.RunInto(&s.conn.exec, source, args)
			if err != nil {
				return nil, err
			}
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}
		state, ok := s.conn.tx.tables.find(s.query.Table())
		if !ok {
			return nil, s.missingDependency(s.query.Table(), true)
		}
		if state.incarnation != nil && state.incarnation.meta.isUnpopulatedMatView() {
			return nil, fmt.Errorf(
				"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
				ErrMaterializedViewNotPopulated, s.query.Table(),
			)
		}
		if candidateRead && !primaryPathsMatchTable(primaryPaths, state.primaryKey, state.primaryKeys) {
			return nil, errors.New("vibedb: candidate primary path does not match the live table")
		}
		if open != nil && state.snapshot != nil && s.pageCursorEligible() {
			return nil, open.openPaged(ctx, s, args, nil, state)
		}
		var source query.Source
		var txNeedVectorExt bool
		pointPredicate := s.pointPredicate
		pointRead := candidateRead || s.pointCandidate && s.pointPath == state.rowKeyPath()
		if pointRead && s.conn.tx.isolation == IsolationSerializable {
			if !candidateRead {
				_, pointRead = s.conn.tx.serializablePointQuery(s)
			}
		}
		// A search over a point read parses against the base snapshot's tin
		// index, which is the read state only when nothing is staged. Staged
		// rows' terms live in the overlay, whose source indexes them.
		fullTextBase := state.snapshot != nil && !state.truncated && state.writes.count() == 0 &&
			(state.readCut == nil || state.readCut.FullOwnership())
		if pointRead && s.query.UsesFullText() && !fullTextBase {
			pointRead = false
		}
		if pointRead {
			var keys []string
			var keyErr error
			if candidateRead {
				keys, keyErr = s.conn.borrowPointCandidateKeys(
					candidateKeys, state.limits.MaxKeyBytes,
				)
			} else {
				keys, keyErr = s.conn.bindPointPredicateKeys(
					pointPredicate, args, state.limits.MaxKeyBytes)
			}
			if keyErr != nil {
				return nil, keyErr
			}
			s.conn.tx.trackSerializablePointReads(state, keys)
			source, err = s.conn.pointTransactionSource(
				ctx, state, keys, s.views == nil && !s.query.RequiresCatalog(),
			)
			if !candidateRead && errors.Is(err, errPointMaterializationTooLarge) {
				source, err = s.conn.tx.querySource(s.query.Table())
			} else if err == nil && s.query.UsesFullText() {
				source = source.WithFullTextSnapshot(state.snapshot)
			}
		} else if !state.incarnation.isColumnar() && s.transactionPrimaryRangeEligible(state) {
			bounds, eligible, empty, bindErr := s.conn.bindPrimaryRangeProgram(s.primaryRange, args, state.limits.MaxKeyBytes)
			switch {
			case bindErr != nil:
				err = bindErr
			case empty:
				source = query.FromSnapshot(store.Snapshot{})
			case !eligible:
				source, err = s.conn.tx.querySource(s.query.Table())
			default:
				s.conn.fileRange.Bind(bounds.lower, bounds.upper, bounds.lowerExclusive)
				s.conn.fileRange.BindPrimaryOrder(s.primaryRange.path)
				if s.primaryRange.coversPredicate {
					s.conn.fileRange.BindPrimaryPredicate(s.primaryRange.path)
				}
				if state.readCut != nil && !state.readCut.FullOwnership() {
					// A replica owning part of the placement seeks the same
					// span and drops the keys it does not own.
					s.conn.fileRange.BindKeyFilter(state)
				}
				source = query.FromFileRange(state.snapshot, &s.conn.fileRange)
			}
		} else {
			hnswUsed := false
			if s.hnswPlan != nil && state.snapshot != nil && !state.truncated && state.writes.count() == 0 &&
				(state.readCut == nil || state.readCut.FullOwnership()) {
				source, hnswUsed, txNeedVectorExt, err = s.conn.hnswQuerySource(
					ctx, s.hnswPlan, state.incarnation, state.snapshot, args,
				)
			}
			if !hnswUsed && err == nil && s.sidecar != nil && state.snapshot != nil && !state.truncated && state.writes.count() == 0 &&
				(state.readCut == nil || state.readCut.FullOwnership()) {
				source, hnswUsed, err = s.conn.sidecarQuerySource(
					ctx, s.sidecar, state.incarnation, state.snapshot, args,
				)
			}
			if !hnswUsed && err == nil {
				source, err = s.conn.tx.querySource(s.query.Table())
			}
		}
		if err != nil {
			return nil, err
		}
		// A validated point source borrows the session document for synchronous
		// execution. Result cells use executor-owned storage. Clear this wrapper
		// on errors and panics too, before the caller can retire the transaction.
		defer s.conn.pointSource.Bind(nil)
		var txRows uint64
		if !pointRead && state.snapshot != nil {
			txRows = state.snapshot.Len()
		}
		prevWorkers := s.conn.exec.Options.Workers
		if w := driverDynamicWorkers(prevWorkers, txRows, pointRead); w != prevWorkers {
			s.conn.exec.Options.Workers = w
			defer func() { s.conn.exec.Options.Workers = prevWorkers }()
		}
		if txNeedVectorExt {
			prevExt := s.conn.exec.Options.Extensions
			s.conn.exec.Options.Extensions = s.conn.db.hnsw.vectorFallbackExt(prevExt)
			defer func() { s.conn.exec.Options.Extensions = prevExt }()
		}
		if sink := s.conn.columns; sink != nil {
			// The source is the one a cursor would read, so ownership,
			// staged rows and undo images decide here as they do there.
			streamed, err := s.query.StreamColumns(&s.conn.exec, source, args, sink)
			if err == nil && streamed {
				err = contextCheckpoint(ctx)
			}
			if err != nil || streamed {
				s.conn.streamed = streamed
				return nil, err
			}
		}
		cursor, err := s.query.RunInto(&s.conn.exec, source, args)
		if err != nil {
			return nil, err
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		s.conn.db.mu.RUnlock()
		return nil, err
	}
	execution, span := s.query, s.primaryRange
	if scan := s.joinScan; scan != nil && !candidateRead && s.conn.tx == nil {
		// Recheck the key contract under the same catalog lock used to
		// pin the snapshot. A replacement table may have a different key.
		t := s.conn.db.tables.get(execution.Table())
		if t != nil && t.meta != nil && !t.isColumnar() && len(t.primaries) <= 1 && t.meta.PrimaryKey == scan.bounds.path {
			execution, span = scan.query, scan.bounds
		}
	}
	if execution == s.query && s.requiresCatalogSource() {
		if candidateRead {
			s.conn.db.mu.RUnlock()
			return nil, errors.New("vibedb: candidate keys do not support catalog joins")
		}
		if r, ok, err := s.tryExecColumnarEquiJoinLocked(ctx, args); ok {
			return r, err
		}
		hasPartitionedDep := false
		for _, dep := range s.dependencies {
			if dt, ok := s.conn.db.tables.find(dep.name); ok && dt.meta != nil && dt.meta.Partitioning.isParent() {
				hasPartitionedDep = true
				break
			}
		}
		if hasPartitionedDep {
			return s.queryPartitionedJoinRowsLocked(ctx, args)
		}
		hasColumnarDep := false
		var depKeyMetaBuf [8]joinTableKeyMeta
		var depKeyMeta []joinTableKeyMeta
		collectJoinMeta := !s.usesDirectDurableCatalog() && s.tree != nil &&
			s.tree.Kind == sqlast.KindSelect && s.tree.Select != nil && s.tree.Select.Where != nil
		if collectJoinMeta {
			if len(s.dependencies) <= len(depKeyMetaBuf) {
				depKeyMeta = depKeyMetaBuf[:0]
			} else {
				depKeyMeta = make([]joinTableKeyMeta, 0, len(s.dependencies))
			}
		}
		for _, dep := range s.dependencies {
			dt, ok := s.conn.db.tables.find(dep.name)
			if !ok {
				continue
			}
			if dt.isColumnar() {
				hasColumnarDep = true
			}
			if collectJoinMeta {
				km := joinTableKeyMeta{table: dep.name, columnar: dt.isColumnar(), primaryKey: dt.rowKeyPath()}
				if limits, lerr := dt.mutationLimits(); lerr == nil {
					km.maxKeyBytes = limits.MaxKeyBytes
				}
				depKeyMeta = append(depKeyMeta, km)
			}
		}
		if collectJoinMeta {
			sortJoinTableKeyMeta(depKeyMeta)
		}
		if s.usesDirectDurableCatalog() && !hasColumnarDep {
			s.conn.prepareJoinIndexSourceMetaLocked(s.dependencies)
		}
		catalog, snapshotErr := s.snapshotCatalogDependenciesLocked(ctx)
		s.conn.db.mu.RUnlock()
		if snapshotErr != nil {
			s.conn.unbindJoinIndexSource()
			return nil, snapshotErr
		}
		if s.usesDirectDurableCatalog() && !hasColumnarDep {
			// Generalized SQL joins materialize their physical, derived, and CTE
			// operands inside the query runtime. Give that runtime the coherent
			// durable catalog directly so every physical operand can retain its
			// durable scan/index path. The catalog is needed only until RunInto
			// returns: durable cells are copied into result- or relation-owned
			// storage before then.
			joinIdxSrc := s.conn.bindDurableJoinIndexSource(catalog)
			catalogRows := maxCatalogDependencyRows(catalog, s.dependencies)
			prevWorkers := s.conn.exec.Options.Workers
			if w := driverDynamicWorkers(prevWorkers, catalogRows, false); w != prevWorkers {
				s.conn.exec.Options.Workers = w
			}
			s.conn.exec.Options.JoinIndexSource = joinIdxSrc
			cursor, runErr := s.query.RunInto(
				&s.conn.exec,
				query.FromFileDatabase(*catalog, s.query.Table()),
				args,
			)
			s.conn.exec.Options.JoinIndexSource = nil
			s.conn.exec.Options.Workers = prevWorkers
			s.conn.unbindJoinIndexSource()
			closeErr := catalog.Close()
			if runErr != nil {
				if closeErr != nil {
					return nil, errors.Join(runErr, closeErr)
				}
				return nil, runErr
			}
			if closeErr != nil {
				return nil, closeErr
			}
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}
		if len(s.dependencies) == 0 && s.query.Table() == "" {
			if closeErr := catalog.Close(); closeErr != nil {
				return nil, closeErr
			}
			cursor, runErr := s.query.RunInto(&s.conn.exec, query.Source{}, args)
			if runErr != nil {
				return nil, runErr
			}
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}
		catalogRows := maxCatalogDependencyRows(catalog, s.dependencies)
		pointKeys := s.extractJoinPrimaryPointKeys(depKeyMeta, args)
		source, materializeErr := s.conn.materializeDurableJoinSourceFiltered(
			ctx, catalog, s.query.Table(), s.dependencies, pointKeys, s.joinedPrimaryRange(depKeyMeta, args))
		closeErr := catalog.Close()
		if err := errors.Join(materializeErr, closeErr); err != nil {
			return nil, err
		}
		prevWorkers := s.conn.exec.Options.Workers
		if w := driverDynamicWorkers(prevWorkers, catalogRows, false); w != prevWorkers {
			s.conn.exec.Options.Workers = w
			defer func() { s.conn.exec.Options.Workers = prevWorkers }()
		}
		cursor, runErr := s.query.RunInto(&s.conn.exec, source, args)
		if runErr != nil {
			return nil, runErr
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	t, ok := s.conn.db.tables.find(s.query.Table())
	if !ok {
		s.conn.db.mu.RUnlock()
		return nil, s.missingDependency(s.query.Table(), false)
	}
	if t.meta.isUnpopulatedMatView() {
		s.conn.db.mu.RUnlock()
		return nil, fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
			ErrMaterializedViewNotPopulated, s.query.Table(),
		)
	}
	if t.meta.Partitioning.isParent() {
		return s.queryPartitionedRows(ctx, t, args)
	}
	if candidateRead && !primaryPathsMatchTable(primaryPaths, t.meta.PrimaryKey, t.meta.PrimaryKeys) {
		s.conn.db.mu.RUnlock()
		return nil, errors.New("vibedb: candidate primary path does not match the live table")
	}
	var (
		source             query.Source
		snapshot           *durable.Snapshot
		inlineColumnarSnap bool
		inlineQuerySnap    bool
		needVectorExt      bool
		hnswUsed           bool
	)
	primaryPath := ""
	if len(t.meta.PrimaryKeys) <= 1 {
		primaryPath = t.meta.PrimaryKey
	}
	pointPredicate := s.pointPredicate
	if candidateRead || s.pointCandidate && s.pointPath == t.rowKeyPath() {
		limits, limitErr := t.mutationLimits()
		if limitErr != nil {
			err = limitErr
		} else {
			var keys []string
			var keyErr error
			if candidateRead {
				keys, keyErr = s.conn.borrowPointCandidateKeys(
					candidateKeys, limits.MaxKeyBytes,
				)
			} else {
				keys, keyErr = s.conn.bindPointPredicateKeys(
					pointPredicate, args, limits.MaxKeyBytes)
			}
			if keyErr != nil {
				err = keyErr
			} else if t.collection == nil {
				source = query.FromSnapshot(store.Snapshot{})
			} else {
				source, err = s.conn.pointTableSource(
					ctx, t, keys, s.views == nil && !s.query.RequiresCatalog(),
				)
				if err == nil && s.query.UsesFullText() {
					// The fetched rows carry no tin index; the search
					// parses against the table's own snapshot.
					snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, false)
					if err == nil {
						source = source.WithFullTextSnapshot(snapshot)
					}
				}
				if !candidateRead && errors.Is(err, errPointMaterializationTooLarge) {
					snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, false)
					if err == nil {
						if t.isColumnar() {
							source = query.FromFileColumnar(snapshot, t.columnarSchema)
						} else {
							source = query.FromFile(snapshot)
						}
					}
				}
			}
		}
	} else if !t.isColumnar() && span != nil && span.path == t.meta.PrimaryKey {
		limits, limitErr := t.mutationLimits()
		if limitErr != nil {
			err = limitErr
		} else {
			bounds, eligible, empty, bindErr := s.conn.bindPrimaryRangeProgram(
				span, args, limits.MaxKeyBytes,
			)
			switch {
			case bindErr != nil:
				err = bindErr
			case empty || t.collection == nil:
				source = query.FromSnapshot(store.Snapshot{})
			case !eligible:
				snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, false)
				if err == nil {
					source = query.FromFile(snapshot)
				}
			default:
				short := s.rowQuery && bounds.lower != nil && bounds.upper != nil
				snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, short)
				if err == nil {
					s.conn.fileRange.Bind(
						bounds.lower, bounds.upper, bounds.lowerExclusive,
					)
					s.conn.fileRange.BindPrimaryOrder(span.path)
					if span.coversPredicate {
						s.conn.fileRange.BindPrimaryPredicate(span.path)
					}
					source = query.FromFileRange(snapshot, &s.conn.fileRange)
				}
			}
		}
	} else if t.collection == nil {
		source = query.FromSnapshot(store.Snapshot{})
	} else {
		if s.hnswPlan != nil {
			source, hnswUsed, needVectorExt, err = s.conn.hnswQuerySource(
				ctx, s.hnswPlan, t, nil, args,
			)
		}
		if !hnswUsed && err == nil && s.sidecar != nil {
			source, hnswUsed, err = s.conn.sidecarQuerySource(
				ctx, s.sidecar, t, nil, args,
			)
		}
		if !hnswUsed && err == nil {
			if t.isColumnar() {
				err = t.collection.SnapshotInto(&s.conn.columnarSnap)
				if err == nil {
					inlineColumnarSnap = true
					source = query.FromFileColumnar(&s.conn.columnarSnap, t.columnarSchema)
				}
			} else {
				snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, s.indexLookup)
				if err == nil {
					source = query.FromFile(snapshot)
				}
			}
		}
	}
	s.conn.db.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	var scanRows uint64
	if snapshot != nil {
		scanRows = snapshot.Len()
	} else if inlineColumnarSnap {
		scanRows = s.conn.columnarSnap.Len()
	}
	prevWorkers := s.conn.exec.Options.Workers
	if w := driverDynamicWorkers(prevWorkers, scanRows, false); w != prevWorkers {
		s.conn.exec.Options.Workers = w
		defer func() { s.conn.exec.Options.Workers = prevWorkers }()
	}
	if needVectorExt {
		prevExt := s.conn.exec.Options.Extensions
		s.conn.exec.Options.Extensions = s.conn.db.hnsw.vectorFallbackExt(prevExt)
		defer func() { s.conn.exec.Options.Extensions = prevExt }()
	}
	s.conn.exec.Options.PrimaryPath = primaryPath
	cursor, err := execution.RunInto(&s.conn.exec, source, args)
	s.conn.exec.Options.PrimaryPath = ""
	if inlineColumnarSnap {
		closeErr := s.conn.columnarSnap.Close()
		if err == nil {
			err = closeErr
		}
	}
	if err != nil {
		s.conn.releaseQuerySnapshot(snapshot, inlineQuerySnap)
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.conn.releaseQuerySnapshot(snapshot, inlineQuerySnap)
		return nil, err
	}
	s.conn.open = true
	rowset := s.conn.resetRows(s, cursor, snapshot)
	if inlineQuerySnap {
		s.conn.querySnapInUse = false
	}
	return rowset, nil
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
