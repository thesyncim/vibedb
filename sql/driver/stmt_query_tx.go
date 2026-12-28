package driver

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

func (s *stmt) queryTransactionRows(ctx context.Context, args []any, primaryPaths, candidateKeys [][]byte, open pagedReader) (*rows, error) {
	candidateRead := candidateKeys != nil
	if !candidateRead && !s.transactionRequiresCatalogSource() && s.query != nil && s.query.Table() != "" {
		if handled, r, err := s.tryQueryPartitionedInTx(ctx, args); handled {
			return r, err
		}
	}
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
		return s.queryTransactionCatalog(ctx, args, open)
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
	source, pointRead, txNeedVectorExt, err := s.transactionReadSource(ctx, args, state, candidateKeys)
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
	return s.runQuerySource(ctx, args, source)
}

func (s *stmt) transactionReadSource(ctx context.Context, args []any, state *txTable, candidateKeys [][]byte) (query.Source, bool, bool, error) {
	candidateRead := candidateKeys != nil
	var err error
	var source query.Source
	var txNeedVectorExt bool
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
		keys, keyErr := s.queryPointKeys(args, candidateKeys, state.limits.MaxKeyBytes)
		if keyErr != nil {
			return query.Source{}, false, false, keyErr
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
		var used bool
		if fullTextBase {
			source, used, txNeedVectorExt, err = s.queryIndexSource(ctx, args, state.incarnation, state.snapshot)
		}
		if !used && err == nil {
			source, err = s.conn.tx.querySource(s.query.Table())
		}
	}
	return source, pointRead, txNeedVectorExt, err
}

func (s *stmt) queryTransactionCatalog(ctx context.Context, args []any, open pagedReader) (*rows, error) {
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
		return s.runQuerySource(ctx, args, query.Source{})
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
	return s.runQuerySource(ctx, args, source)
}
