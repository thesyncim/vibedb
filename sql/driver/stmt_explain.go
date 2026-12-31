package driver

import (
	"context"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// analyzeRows deliberately re-enters the existing normal query path. This
// keeps EXPLAIN ANALYZE honest: it measures the same source selection, bind,
// index admission, joins, scans, and result pipeline that SELECT uses. The
// plain SELECT path never reaches this method and pays no timer/counter cost.
func (s *stmt) analyzeRows(ctx context.Context, args []any) (*rows, error) {
	started := time.Now()
	s.explain = false
	resultRows, err := s.queryRows(ctx, args)
	s.explain = true
	if err != nil {
		return nil, err
	}
	returned := 0
	for {
		for resultRows.cursor.Next() {
			returned++
		}
		if resultRows.more == nil {
			break
		}
		ok, moreErr := resultRows.more.next(&resultRows.cursor)
		if moreErr != nil {
			resultRows.more.close()
			resultRows.more = nil
			_ = resultRows.Close()
			return nil, moreErr
		}
		if !ok {
			resultRows.more.close()
			resultRows.more = nil
			break
		}
	}

	options := query.ExplainOptions{}
	if resultRows.snapshot != nil {
		options.IndexCatalogKnown = true
		options.IndexRanges = true
		options.Indexes = resultRows.snapshot.AppendIndexes(nil)
	} else {
		options, err = s.explainOptions(ctx)
		if err != nil {
			_ = resultRows.Close()
			return nil, err
		}
	}
	pointSource := resultRows.snapshot == nil
	if err := resultRows.Close(); err != nil {
		return nil, err
	}
	stats := s.conn.exec.Stats
	var compressedStats *query.CompressedExecStats
	if stats.ColumnarScan {
		cs := s.conn.exec.ColumnarCompressedStats()
		compressedStats = &cs
	}
	plan, err := s.query.ExplainAnalyze(options, query.ExplainAnalysis{
		ElapsedNanoseconds: time.Since(started).Nanoseconds(),
		Rows:               returned,
		ActualAccessPath:   s.analyzeAccessPath(options.PrimaryPoint, pointSource, stats),
		Stats:              stats,
		CompressedStats:    compressedStats,
	})
	if err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(
		s, query.NewTextCursor("QUERY PLAN", plan), nil,
	), nil
}

func (s *stmt) analyzeAccessPath(
	primaryPoint, pointSource bool,
	stats query.ExecStats,
) string {
	if stats.ColumnPlan {
		return "column-plan"
	}
	if s.requiresCatalogSource() {
		switch {
		case stats.JoinBuilds != 0:
			return "hash-build-and-probe"
		case stats.JoinMemberships != 0:
			return "join-membership"
		case stats.JoinLookups != 0:
			if s.query != nil && s.query.UsesGeneralizedRelationJoin() {
				return "index-nested-loop"
			}
			return "join-key-lookup"
		default:
			return "join-no-matches"
		}
	}
	if primaryPoint && pointSource {
		return "primary-key-point"
	}
	if stats.PrimaryRangeBounded {
		return "primary-key-range"
	}
	if stats.IndexBounded {
		return "exact-index"
	}
	return "full-scan"
}

// explainPlan is cold-path work: it binds only the EXPLAIN statement, captures
// immutable index metadata, and never opens a row source. Keeping it here
// leaves normal query execution on the existing source-selection and RunInto
// path with no explain-specific planner work.
func (s *stmt) explainPlan(ctx context.Context, args []any) (string, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return "", err
	}
	options, err := s.explainOptions(ctx)
	if err != nil {
		return "", err
	}
	plan, err := s.query.ExplainBoundWith(args, options)
	if err != nil {
		return "", err
	}
	if pruneLine, perr := s.explainPartitionPruning(ctx, args); perr == nil && pruneLine != "" {
		plan += pruneLine
	}
	return plan, nil
}

func (s *stmt) explainOptions(ctx context.Context) (query.ExplainOptions, error) {
	if err := s.validatePreparedViewDependencies(ctx); err != nil {
		return query.ExplainOptions{}, err
	}
	options := query.ExplainOptions{}
	// A catalog-dependent relation plan may read several physical sources, while
	// ExplainOptions carries one index catalog. Keep that part of the plan
	// logical rather than attributing one operand's indexes to every source;
	// EXPLAIN ANALYZE still reports the generalized stages' actual algorithms
	// and counters. Dependency validation uses the same coherent catalog cut.
	if s.requiresCatalogSource() {
		return options, s.validateCatalogDependenciesForExplain(ctx)
	}
	collection := s.query.Table()
	if sourceIndependentStatement(s.query) {
		return options, contextCheckpoint(ctx)
	}
	options.IndexCatalogKnown = true
	setColumnar := func(t *table) {
		if t.isColumnar() {
			options.ColumnarStorage = true
			options.ColumnarSchema = t.columnarSchema
		}
	}
	if s.conn.tx != nil {
		state, ok := s.conn.tx.tables.find(collection)
		if !ok {
			return query.ExplainOptions{}, s.missingDependency(collection, true)
		}
		if state.snapshot != nil && !state.truncated {
			options.IndexRanges = true
			options.Indexes = state.snapshot.AppendIndexes(options.Indexes)
		}
		options.PrimaryPoint = s.pointCandidate && s.pointPath == state.rowKeyPath()
		options.PrimaryRange = !state.incarnation.isColumnar() && s.transactionPrimaryRangeEligible(state)
		setColumnar(state.incarnation)
		return options, contextCheckpoint(ctx)
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return query.ExplainOptions{}, err
	}
	t, ok := s.conn.db.tables.find(collection)
	if !ok {
		s.conn.db.mu.RUnlock()
		return query.ExplainOptions{}, s.missingDependency(collection, false)
	}
	options.PrimaryPoint = s.pointCandidate && s.pointPath == t.rowKeyPath()
	options.PrimaryRange = !t.isColumnar() && s.primaryRange != nil && s.primaryRange.path == t.meta.PrimaryKey
	setColumnar(t)
	if t.collection == nil {
		s.conn.db.mu.RUnlock()
		return options, contextCheckpoint(ctx)
	}
	snapshot, err := t.collection.Snapshot()
	s.conn.db.mu.RUnlock()
	if err != nil {
		return query.ExplainOptions{}, err
	}
	options.Indexes = snapshot.AppendIndexes(options.Indexes)
	options.IndexRanges = true
	closeErr := snapshot.Close()
	if closeErr != nil {
		return query.ExplainOptions{}, closeErr
	}
	return options, contextCheckpoint(ctx)
}
