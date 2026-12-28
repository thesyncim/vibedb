package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

const analyzeMaxConcurrency = 8

// Analyze collects live per-shard table and column statistics across all shards
// for the target table (or all user tables in the catalog when table is empty),
// merges them without double-counting NDV or biasing toward small shards,
// publishes them to the gateway's live catalog statistics cache, and
// invalidates cached physical plans.
func (e *Executor) Analyze(ctx context.Context, table string, columns []string) ([]TableStatistics, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if e == nil || e.catalog == nil || e.client == nil {
		return nil, ErrNoCatalog
	}
	if e.resourceGuard != nil {
		if err := e.resourceGuard.AdmitRead(); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	profile := e.profileFor(ClassBatch)
	var staleGen uint64
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		snap, lease, err := e.pin(ctx, attempt, staleGen)
		if err != nil {
			return nil, err
		}
		results, partialTable, analyzeErr := e.analyzePinned(ctx, snap, profile, table, columns)
		gen := snap.Generation()
		lease.release()

		if analyzeErr == nil {
			if len(results) > 0 {
				var partialTables []string
				if partialTable != "" {
					partialTables = []string{partialTable}
				}
				if pubErr := e.catalog.UpdateTableStatistics(results, partialTables); pubErr != nil {
					return nil, pubErr
				}
				e.InvalidatePlanCache()
			}
			return results, nil
		}
		if errors.Is(analyzeErr, driver.ErrTableNotFound) && attempt == 0 && e.refresh != nil {
			refreshCtx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
			refreshErr := e.refreshAfterCatalogMiss(refreshCtx, gen)
			cancel()
			if refreshErr == nil {
				staleGen = 0
				continue
			}
			return nil, analyzeErr
		}
		if isStaleErr(analyzeErr) && attempt < e.maxRetry {
			staleGen = gen
			e.metrics.observeRetry()
			continue
		}
		return nil, analyzeErr
	}
}

func (e *Executor) analyzePinned(
	ctx context.Context,
	snap *Snapshot,
	profile Profile,
	table string,
	columns []string,
) ([]TableStatistics, string, error) {
	var targetTables, requested []string
	if table != "" {
		if _, _, _, placed := snap.plannerTableFor(table); !placed {
			return nil, "", fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
		}
		if err := snap.validateClusterAnalyzeColumns(table, columns); err != nil {
			return nil, "", err
		}
		targetTables = []string{table}
		requested = dedupeStrings(columns)
	} else {
		targetTables = snap.analyzeUserTables()
	}
	if len(targetTables) == 0 {
		return nil, "", nil
	}

	results := make([]TableStatistics, 0, len(targetTables))
	var partialTable string
	if len(requested) > 0 {
		partialTable = table
	}

	for _, tbl := range targetTables {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		stat, err := e.analyzeSingleTable(ctx, snap, profile, tbl, requested)
		if err != nil {
			return nil, "", err
		}
		results = append(results, stat)
	}
	return results, partialTable, nil
}

func (snap *Snapshot) analyzeUserTables() []string {
	if snap == nil {
		return nil
	}
	if profiles := snap.ReplicatedTableProfiles(); len(profiles) > 0 {
		names := make([]string, 0, len(profiles))
		for _, p := range profiles {
			if p.Table != "" {
				names = append(names, p.Table)
			}
		}
		slices.Sort(names)
		return slices.Compact(names)
	}
	globalRelations := bytemap.NewSet(0)
	for i := 0; i < snap.PlacementCount(); i++ {
		p, ok := snap.PlacementAt(i)
		if !ok {
			continue
		}
		indexes := snap.Indexes(p.Table)
		for idx := 0; idx < indexes.Len(); idx++ {
			meta, ok := indexes.At(idx)
			if ok && meta.Global() && meta.Relation != "" {
				globalRelations.AddString(meta.Relation)
			}
		}
	}
	names := make([]string, 0, snap.PlacementCount())
	for i := 0; i < snap.PlacementCount(); i++ {
		p, ok := snap.PlacementAt(i)
		if !ok || p.Table == "" {
			continue
		}
		if globalRelations.HasString(p.Table) {
			continue
		}
		names = append(names, p.Table)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func (snap *Snapshot) declaredTopLevelColumns(table string) ([]string, bool) {
	if snap == nil {
		return nil, false
	}
	info, ok := snap.declaredTableInfo(table)
	if !ok || len(info.Columns) == 0 {
		return nil, false
	}
	cols := make([]string, 0, len(info.Columns))
	for _, col := range info.Columns {
		if name, top := pointerTopLevelColumn(col.Path); top {
			cols = append(cols, name)
		}
	}
	return cols, len(cols) > 0
}

func (snap *Snapshot) validateClusterAnalyzeColumns(table string, columns []string) error {
	if len(columns) == 0 {
		return nil
	}
	declared, hasDecl := snap.declaredTopLevelColumns(table)
	if !hasDecl {
		return nil
	}
	allowed := bytemap.NewSet(len(declared))
	for _, c := range declared {
		allowed.AddString(c)
	}
	for _, col := range columns {
		if !allowed.HasString(col) {
			return fmt.Errorf("%w: column %q of relation %q does not exist", query.ErrUndefinedColumn, col, table)
		}
	}
	return nil
}

func (snap *Snapshot) tableAnalyzeColumnList(table string, placementColumns, requested []string) (cols []string, explicit, hasDeclared bool) {
	if len(requested) > 0 {
		return requested, true, true
	}
	cols, hasDeclared = snap.declaredTopLevelColumns(table)
	// attachReplicatedTableProfiles verifies that the primary keys of a
	// replicated table exactly match its placement columns.
	for _, ptr := range placementColumns {
		if name, top := pointerTopLevelColumn(ptr); top {
			cols = append(cols, name)
		}
	}
	indexes := snap.Indexes(table)
	for i := 0; i < indexes.Len(); i++ {
		if meta, ok := indexes.At(i); ok {
			for j := uint8(0); j < meta.PathCount; j++ {
				if name, top := pointerTopLevelColumn(meta.Paths[j]); top {
					cols = append(cols, name)
				}
			}
		}
	}
	return dedupeStrings(cols), false, hasDeclared
}

func (e *Executor) analyzeSingleTable(
	ctx context.Context,
	snap *Snapshot,
	profile Profile,
	table string,
	requestedCols []string,
) (TableStatistics, error) {
	placement, spec, manifest, placed := snap.plannerTableFor(table)
	if !placed || manifest == nil {
		return TableStatistics{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	shardCount := manifest.ShardCount()
	if shardCount == 0 {
		return TableStatistics{}, &CatalogError{Reason: fmt.Sprintf("table %q has no active shards", table)}
	}

	targetCols, explicitCols, hasDeclared := snap.tableAnalyzeColumnList(table, placement.Columns, requestedCols)

	// Attach pinned snapshot context so ReplicatedSQLTransport resolves routes
	// strictly from this exact catalog generation.
	attemptCtx := ctx
	if _, replicated := e.client.(*ReplicatedSQLTransport); replicated {
		attemptCtx = context.WithValue(ctx, replicatedSQLSnapshotKey{}, &replicatedSQLAttempt{
			snapshot:         snap,
			skipObservations: true,
		})
	}
	var readCut hlc.Timestamp
	if shardCount > 1 {
		readCut = e.hlcClock().Now()
	}

	opctx, cancel := tightenTimeoutSignal(attemptCtx, max(profile.GlobalDeadline, 30*time.Second))
	defer cancel()

	shardResults := make([]*shardTableAnalysis, shardCount)
	var (
		errMu    sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	workers := min(shardCount, analyzeMaxConcurrency)
	if profile.MaxConcurrency > 0 {
		workers = min(workers, profile.MaxConcurrency)
	}
	workers = max(1, workers)

	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for shardIdx := range jobs {
				if opctx.Err() != nil {
					return
				}
				res, err := e.analyzeShard(
					opctx, snap, placement, spec, manifest, shardIdx,
					readCut, profile, table, targetCols, explicitCols, hasDeclared,
				)
				if err != nil {
					fail(err)
					return
				}
				shardResults[shardIdx] = res
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range shardCount {
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()

	if firstErr != nil {
		return TableStatistics{}, firstErr
	}
	return mergeShardTableAnalyses(table, targetCols, shardResults), nil
}

func dedupeStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	var seen bytemap.Set
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if seen.Len() > 0 {
			if !seen.AddString(s) {
				continue
			}
		} else if slices.Contains(out, s) {
			continue
		} else if len(out) >= 16 {
			seen.Reserve(len(in))
			for _, existing := range out {
				seen.AddString(existing)
			}
			seen.AddString(s)
		}
		out = append(out, s)
	}
	return out
}
