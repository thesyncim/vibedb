package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	analyzeMaxConcurrency       = 8
	analyzeExactScanRowCap      = 8192
	analyzeSampleRowCap         = 2048
	analyzeDistinctSketchCap    = 4096
	analyzeMaxMostCommon        = 64
	analyzeHistogramBuckets     = 32
	analyzeAggColChunk          = 64
	analyzeMaxDiscoveredColumns = 128
	analyzeMaxScalarBytes       = 1024
	analyzeMaxTrackedValues     = 4096
)

// DistributedStatisticsStore optionally persists ANALYZE table statistics
// durably across gateway restarts without modifying authoritative catalog
// generation numbers or wire/disk grammars.
type DistributedStatisticsStore interface {
	Load(ctx context.Context) ([]TableStatistics, error)
	Save(ctx context.Context, stats []TableStatistics) error
}

// FileStatisticsStore is a crash-safe, SHA-256-checksummed store for
// ANALYZE-collected distributed table statistics. Writes use temp-file +
// chmod(0600) + fsync + atomic rename + directory fsync.
type FileStatisticsStore struct {
	path string
	mu   sync.Mutex
}

// NewFileStatisticsStore creates a FileStatisticsStore persisted at path.
func NewFileStatisticsStore(path string) (*FileStatisticsStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("gateway: empty statistics store path")
	}
	clean := filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, fmt.Errorf("gateway: create statistics store dir: %w", err)
	}
	return &FileStatisticsStore{path: clean}, nil
}

var statsStoreMagic = [8]byte{'V', 'D', 'B', 'S', 'T', 'A', 'T', 'S'}

const statsStoreFormatVersion uint16 = 1

func encodeStatisticsStoreFrame(stats []TableStatistics) ([]byte, error) {
	ordered := slices.Clone(stats)
	slices.SortFunc(ordered, func(a, b TableStatistics) int {
		return strings.Compare(a.Table, b.Table)
	})
	payload, err := vibejson.Marshal(&ordered)
	if err != nil {
		return nil, err
	}
	var buf []byte
	buf = append(buf, statsStoreMagic[:]...)
	buf = binary.LittleEndian.AppendUint16(buf, statsStoreFormatVersion)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = append(buf, payload...)
	sum := sha256.Sum256(buf)
	buf = append(buf, sum[:]...)
	return buf, nil
}

func decodeStatisticsStoreFrame(raw []byte) ([]TableStatistics, error) {
	const headerLen = 8 + 2 + 4
	if len(raw) < headerLen+sha256.Size {
		return nil, fmt.Errorf("gateway: truncated statistics store frame (%d bytes)", len(raw))
	}
	body := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], trailer) {
		return nil, fmt.Errorf("gateway: statistics store checksum mismatch")
	}
	if !bytes.Equal(body[:8], statsStoreMagic[:]) {
		return nil, fmt.Errorf("gateway: invalid statistics store magic")
	}
	if ver := binary.LittleEndian.Uint16(body[8:10]); ver != statsStoreFormatVersion {
		return nil, fmt.Errorf("gateway: unsupported statistics store version %d", ver)
	}
	n := int(binary.LittleEndian.Uint32(body[10:14]))
	if headerLen+n != len(body) {
		return nil, fmt.Errorf("gateway: statistics store payload length mismatch")
	}
	var stats []TableStatistics
	if err := vibejson.Unmarshal(body[headerLen:], &stats); err != nil {
		return nil, err
	}
	return stats, nil
}

func (s *FileStatisticsStore) Load(ctx context.Context) ([]TableStatistics, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return decodeStatisticsStoreFrame(raw)
}

// fsyncDirHook syncs the directory of the statistics store. Tests override it
// to inject faults after the atomic rename.
var fsyncDirHook = fsyncDir

func (s *FileStatisticsStore) Save(ctx context.Context, stats []TableStatistics) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := encodeStatisticsStoreFrame(stats)
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".stats-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return err
	}
	cleanup = false
	if err := fsyncDirHook(dir); err != nil {
		return fmt.Errorf("gateway: sync statistics store directory %q: %w: %w", dir, ErrCommitOutcomeUnknown, err)
	}
	return nil
}

func (b *PostgreSQLBackend) loadPersistedStatistics() {
	if b == nil || b.StatsStore == nil || b.Executor == nil || b.Executor.catalog == nil {
		return
	}
	b.statsOnce.Do(func() {
		loaded, err := b.StatsStore.Load(context.Background())
		if err != nil || len(loaded) == 0 {
			return
		}
		if err := b.Executor.catalog.UpdateTableStatistics(loaded, nil); err == nil {
			b.Executor.InvalidatePlanCache()
		}
	})
}

// UpdateTableStatistics merges updated TableStatistics entries into the
// CatalogHolder's lock-free live statistics overlay, increments the monotonic
// statistics epoch, and invalidates the current snapshot's prepared plan cache.
// When partialColumns[table] is true, existing column/group statistics for
// unmentioned columns of that table are preserved.
func (h *CatalogHolder) UpdateTableStatistics(
	updates []TableStatistics,
	partialColumns map[string]bool,
) error {
	var partialSet *bytemap.Set
	if len(partialColumns) > 0 {
		set := bytemap.NewSet(len(partialColumns))
		for table, partial := range partialColumns {
			if partial {
				set.AddString(table)
			}
		}
		if set.Len() > 0 {
			partialSet = set
		}
	}
	return h.updateTableStatisticsPartial(updates, "", partialSet)
}

func (h *CatalogHolder) updateTableStatisticsPartial(
	updates []TableStatistics,
	partialTable string,
	partialColumns *bytemap.Set,
) error {
	if h == nil {
		return ErrNoCatalog
	}
	h.liveStatsMu.Lock()
	defer h.liveStatsMu.Unlock()

	cur := h.Current()
	if cur == nil {
		return ErrNoCatalog
	}

	byTableIdx := bytemap.NewTable[uint32](len(updates))
	byTable := make([]TableStatistics, 0, len(updates))
	putTable := func(desc TableStatistics) {
		if idx, exists := byTableIdx.GetString(desc.Table); exists {
			byTable[idx] = desc
			return
		}
		byTableIdx.PutString(desc.Table, uint32(len(byTable)))
		byTable = append(byTable, desc)
	}
	if existing := h.liveStats.Load(); existing != nil {
		for _, desc := range existing.Descriptors() {
			putTable(desc)
		}
	} else if cur.statistics != nil {
		for _, desc := range cur.statistics.Descriptors() {
			putTable(desc)
		}
	}

	for _, upd := range updates {
		if _, _, _, placed := cur.plannerTableFor(upd.Table); !placed {
			continue
		}
		if (partialTable != "" && upd.Table == partialTable) || (partialColumns != nil && partialColumns.HasString(upd.Table)) {
			if idx, exists := byTableIdx.GetString(upd.Table); exists {
				upd = mergePartialTableStatistics(byTable[idx], upd)
			}
		}
		putTable(upd)
	}

	// Prune tables that are no longer placed in the current catalog and filter
	// partitions to those active in cur.
	merged := make([]TableStatistics, 0, len(byTable))
	activeParts := bytemap.NewSet(8)
	for _, desc := range byTable {
		_, _, manifest, placed := cur.plannerTableFor(desc.Table)
		if !placed || manifest == nil {
			continue
		}
		activeParts.Reset()
		activeParts.Reserve(manifest.ShardCount())
		for i := 0; i < manifest.ShardCount(); i++ {
			md, _ := manifest.ShardMetadataAt(i)
			activeParts.Add([]byte(md.ID))
		}
		if len(desc.Partitions) > 0 {
			kept := make([]PartitionStatistics, 0, len(desc.Partitions))
			for _, p := range desc.Partitions {
				if activeParts.HasString(p.Partition) {
					kept = append(kept, p)
				}
			}
			desc.Partitions = kept
		}
		merged = append(merged, desc)
	}
	slices.SortFunc(merged, func(a, b TableStatistics) int {
		return strings.Compare(a.Table, b.Table)
	})

	catalog, err := queryplanner.NewStatisticsCatalog(cur.Generation(), merged)
	if err != nil {
		return err
	}
	h.liveStats.Store(catalog)
	h.statsEpoch.Add(1)
	cur.planCache.Store(nil)
	return nil
}

// LiveStatisticsDescriptors returns an independently owned snapshot of the
// CatalogHolder's live statistics descriptors for persistence or inspection.
func (h *CatalogHolder) LiveStatisticsDescriptors() []TableStatistics {
	if h == nil {
		return nil
	}
	live := h.liveStats.Load()
	if live == nil {
		return nil
	}
	return live.Descriptors()
}

func mergePartialTableStatistics(prev, upd TableStatistics) TableStatistics {
	out := upd

	colIdx := bytemap.NewTable[uint32](len(prev.Columns) + len(upd.Columns))
	out.Columns = make([]ColumnStatistics, 0, len(prev.Columns)+len(upd.Columns))
	for _, c := range prev.Columns {
		colIdx.PutString(c.Path, uint32(len(out.Columns)))
		out.Columns = append(out.Columns, c)
	}
	for _, c := range upd.Columns {
		if idx, ok := colIdx.GetString(c.Path); ok {
			out.Columns[idx] = c
			continue
		}
		colIdx.PutString(c.Path, uint32(len(out.Columns)))
		out.Columns = append(out.Columns, c)
	}
	slices.SortFunc(out.Columns, func(a, b ColumnStatistics) int {
		return strings.Compare(a.Path, b.Path)
	})

	var keyBuf []byte
	var sortedPaths []string
	appendGroupKey := func(paths []string) []byte {
		sortedPaths = append(sortedPaths[:0], paths...)
		slices.Sort(sortedPaths)
		keyBuf = keyBuf[:0]
		for i, p := range sortedPaths {
			if i > 0 {
				keyBuf = append(keyBuf, 0)
			}
			keyBuf = append(keyBuf, p...)
		}
		return keyBuf
	}
	grpIdx := bytemap.NewTable[uint32](len(prev.Groups) + len(upd.Groups))
	out.Groups = make([]GroupStatistics, 0, len(prev.Groups)+len(upd.Groups))
	for _, g := range prev.Groups {
		k := appendGroupKey(g.Paths)
		if idx, ok := grpIdx.Get(k); ok {
			out.Groups[idx] = g
			continue
		}
		grpIdx.Put(k, uint32(len(out.Groups)))
		out.Groups = append(out.Groups, g)
	}
	for _, g := range upd.Groups {
		k := appendGroupKey(g.Paths)
		if idx, ok := grpIdx.Get(k); ok {
			out.Groups[idx] = g
			continue
		}
		grpIdx.Put(k, uint32(len(out.Groups)))
		out.Groups = append(out.Groups, g)
	}

	prevPartIdx := bytemap.NewTable[uint32](len(prev.Partitions))
	for i := range prev.Partitions {
		prevPartIdx.PutString(prev.Partitions[i].Partition, uint32(i))
	}
	pgIdx := bytemap.NewTable[uint32](0)
	for i := range out.Partitions {
		p := &out.Partitions[i]
		pIdx, ok := prevPartIdx.GetString(p.Partition)
		if !ok || len(prev.Partitions[pIdx].Groups) == 0 {
			continue
		}
		prevGroups := prev.Partitions[pIdx].Groups
		pgIdx.Reset()
		pgIdx.Reserve(len(prevGroups) + len(p.Groups))
		mergedGroups := make([]GroupStatistics, 0, len(prevGroups)+len(p.Groups))
		for _, g := range prevGroups {
			k := appendGroupKey(g.Paths)
			if idx, exists := pgIdx.Get(k); exists {
				mergedGroups[idx] = g
				continue
			}
			pgIdx.Put(k, uint32(len(mergedGroups)))
			mergedGroups = append(mergedGroups, g)
		}
		for _, g := range p.Groups {
			k := appendGroupKey(g.Paths)
			if idx, exists := pgIdx.Get(k); exists {
				mergedGroups[idx] = g
				continue
			}
			pgIdx.Put(k, uint32(len(mergedGroups)))
			mergedGroups = append(mergedGroups, g)
		}
		p.Groups = mergedGroups
	}
	return out
}

// --- PostgreSQL wire ANALYZE statement ---------------------------------------

type postgresAnalyzeStatement struct {
	session *postgresSession
	text    string
	table   string
	columns []string
	closed  bool
}

func (s *postgresSession) prepareAnalyze(
	ctx context.Context,
	text string,
	stmt *sqlast.AnalyzeStmt,
) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilityDataRead | serviceauthz.CapabilitySchema); err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, ErrMalformedRequest
	}
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil, ErrNoCatalog
	}
	if stmt.Table != "" {
		analyzeTarget := stmt.Table
		if info, ok := s.backend.viewRegistry().lookupRelation(stmt.Table); ok {
			if !info.Materialized {
				return nil, fmt.Errorf("%w: cannot analyze view %q", driver.ErrWrongObjectType, stmt.Table)
			}
			if !info.Populated {
				return nil, fmt.Errorf("%w: materialized view %q has not been populated", driver.ErrMaterializedViewNotPopulated, stmt.Table)
			}
			for _, col := range stmt.Columns {
				if col == clusterMatViewRowIDColumn {
					return nil, fmt.Errorf("%w: column %q of relation %q does not exist", query.ErrUndefinedColumn, col, stmt.Table)
				}
			}
			analyzeTarget = info.BackingTable
		}
		snap, err := s.backend.Executor.snapshotForTableWithRefresh(ctx, analyzeTarget)
		if err != nil {
			return nil, err
		}
		if err := validateClusterAnalyzeColumns(snap, analyzeTarget, stmt.Columns); err != nil {
			return nil, err
		}
	}
	cols := make([]string, len(stmt.Columns))
	for i, c := range stmt.Columns {
		cols[i] = strings.Clone(c)
	}
	p := &postgresAnalyzeStatement{
		session: s,
		text:    strings.Clone(text),
		table:   strings.Clone(stmt.Table),
		columns: cols,
	}
	s.statements[p] = struct{}{}
	return p, nil
}

func (e *Executor) snapshotForTableWithRefresh(ctx context.Context, table string) (*Snapshot, error) {
	if e == nil || e.catalog == nil {
		return nil, ErrNoCatalog
	}
	snap := e.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	if _, _, _, ok := snap.plannerTableFor(table); ok {
		return snap, nil
	}
	if e.refresh != nil {
		refreshCtx, cancel := tightenTimeout(ctx, e.profileFor(ClassBatch).GlobalDeadline)
		refreshErr := e.refreshAfterCatalogMiss(refreshCtx, snap.Generation())
		cancel()
		if refreshErr == nil {
			if refreshed := e.catalog.Current(); refreshed != nil {
				if _, _, _, ok := refreshed.plannerTableFor(table); ok {
					return refreshed, nil
				}
			}
		}
	}
	return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
}

func (p *postgresAnalyzeStatement) Kind() sqlast.Kind               { return sqlast.KindAnalyze }
func (p *postgresAnalyzeStatement) ReturnsRows() bool               { return false }
func (p *postgresAnalyzeStatement) NumParams() int                  { return 0 }
func (p *postgresAnalyzeStatement) ParamKind(int) driver.ParamKind  { return driver.ParamInvalid }
func (p *postgresAnalyzeStatement) ParamPosition(int) int           { return 0 }
func (p *postgresAnalyzeStatement) ParamType(int) driver.ParamType  { return driver.ParamTypeInvalid }
func (p *postgresAnalyzeStatement) ParamTypePosition(int) int       { return -1 }
func (p *postgresAnalyzeStatement) ParamTypeTargetDefault(int) bool { return false }
func (p *postgresAnalyzeStatement) ReusableForParse() bool          { return false }
func (p *postgresAnalyzeStatement) Columns() []string               { return nil }
func (p *postgresAnalyzeStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return dst
}
func (p *postgresAnalyzeStatement) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return fmt.Errorf("gateway: ANALYZE returns no rows")
}

func (p *postgresAnalyzeStatement) Close() error {
	p.closed = true
	if p.session != nil {
		delete(p.session.statements, p)
	}
	return nil
}

func (p *postgresAnalyzeStatement) Exec(ctx context.Context, args []any) (result driver.Result, resultErr error) {
	s := p.session
	if p.closed || s == nil || s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.txReadOnly || (s.distTx != nil && s.distTx.ReadOnly()) {
		return driver.Result{}, fmt.Errorf("%w: cannot execute ANALYZE in a read-only transaction", driver.ErrReadOnlyTransaction)
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, driver.ErrDDLInTransaction
	}
	if len(args) != 0 {
		return driver.Result{}, ErrPlanParameters
	}
	if err := ctx.Err(); err != nil {
		return driver.Result{}, err
	}
	if s.flag.Canceled() {
		return driver.Result{}, query.ErrCanceled
	}
	jobCtx, j, startErr := s.backend.jobs.Begin(ctx, s.sessionUser, p.table, "ANALYZE")
	if startErr != nil {
		return driver.Result{}, startErr
	}
	ctx = jobCtx
	defer func() { resultErr = j.Complete(ctx, resultErr) }()
	if e := SealSchemaJob(ctx); e != nil {
		return driver.Result{}, e
	}
	analyzeTarget := p.table
	if p.table != "" && s.backend != nil {
		if info, ok := s.backend.viewRegistry().lookupRelation(p.table); ok {
			if !info.Materialized {
				return driver.Result{}, fmt.Errorf("%w: cannot analyze view %q", driver.ErrWrongObjectType, p.table)
			}
			if !info.Populated {
				return driver.Result{}, fmt.Errorf("%w: materialized view %q has not been populated", driver.ErrMaterializedViewNotPopulated, p.table)
			}
			analyzeTarget = info.BackingTable
		}
	}

	stmtCtx, err := s.beginStatement(ctx)
	if err != nil {
		return driver.Result{}, err
	}
	defer s.endStatement()

	if _, err := s.backend.Executor.Analyze(stmtCtx, analyzeTarget, p.columns); err != nil {
		return driver.Result{}, s.statementError(postgresReadFailure(stmtCtx, err))
	}
	if s.backend.StatsStore != nil {
		if saveErr := s.backend.StatsStore.Save(stmtCtx, s.backend.Executor.catalog.LiveStatisticsDescriptors()); saveErr != nil {
			return driver.Result{}, s.statementError(saveErr)
		}
	}
	return driver.Result{}, nil
}

// --- Distributed Cluster ANALYZE Execution -----------------------------------

// Analyze collects live per-shard table and column statistics across all shards
// for the target table (or all user tables in the catalog when table is empty),
// merges them without double-counting NDV or biasing toward small shards,
// publishes them to the gateway's live catalog statistics cache, and
// invalidates cached physical plans.
func (e *Executor) Analyze(ctx context.Context, table string, columns []string) ([]TableStatistics, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if e == nil || e.catalog == nil {
		return nil, ErrNoCatalog
	}
	if e.client == nil {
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
				if pubErr := e.catalog.updateTableStatisticsPartial(results, partialTable, nil); pubErr != nil {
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
	var targetTables []string
	if table != "" {
		if _, _, _, placed := snap.plannerTableFor(table); !placed {
			return nil, "", fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
		}
		if err := validateClusterAnalyzeColumns(snap, table, columns); err != nil {
			return nil, "", err
		}
		targetTables = []string{table}
	} else {
		targetTables = analyzeUserTables(snap)
	}
	if len(targetTables) == 0 {
		return nil, "", nil
	}

	dedupCols := dedupeStrings(columns)
	results := make([]TableStatistics, 0, len(targetTables))
	var partialTable string
	if table != "" && len(dedupCols) > 0 {
		partialTable = table
	}

	for _, tbl := range targetTables {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		var reqCols []string
		if table != "" {
			reqCols = dedupCols
		}
		stat, err := e.analyzeSingleTable(ctx, snap, profile, tbl, reqCols)
		if err != nil {
			return nil, "", err
		}
		results = append(results, stat)
	}
	return results, partialTable, nil
}

func analyzeUserTables(snap *Snapshot) []string {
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

func declaredTopLevelColumns(snap *Snapshot, table string) ([]string, bool) {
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
	return dedupeStrings(cols), len(cols) > 0
}

func validateClusterAnalyzeColumns(snap *Snapshot, table string, columns []string) error {
	if len(columns) == 0 {
		return nil
	}
	declared, hasDecl := declaredTopLevelColumns(snap, table)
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

func tableAnalyzeColumnList(snap *Snapshot, table string, requested []string) (cols []string, explicit, hasDeclared bool) {
	if len(requested) > 0 {
		return dedupeStrings(requested), true, true
	}
	declared, hasDecl := declaredTopLevelColumns(snap, table)
	cols = append(cols, declared...)
	if placement, _, _, ok := snap.plannerTableFor(table); ok {
		for _, ptr := range placement.Columns {
			if name, top := pointerTopLevelColumn(ptr); top {
				cols = append(cols, name)
			}
		}
	}
	for _, prof := range snap.ReplicatedTableProfiles() {
		if prof.Table == table {
			for _, pk := range prof.PrimaryKeys {
				if name, top := pointerTopLevelColumn(pk); top {
					cols = append(cols, name)
				}
			}
			break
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
	return dedupeStrings(cols), false, hasDecl
}

// --- KMV Bottom-K Distinct Sketch --------------------------------------------

type analyzeDistinctSketch struct {
	hashes   []uint64
	capacity int
	full     bool
}

func newAnalyzeDistinctSketch(capacity int) analyzeDistinctSketch {
	if capacity < 16 {
		capacity = analyzeDistinctSketchCap
	}
	return analyzeDistinctSketch{capacity: capacity}
}

func (s *analyzeDistinctSketch) add(h uint64) {
	if s.capacity == 0 {
		s.capacity = analyzeDistinctSketchCap
	}
	if len(s.hashes) == s.capacity && h >= s.hashes[len(s.hashes)-1] {
		s.full = s.full || h > s.hashes[len(s.hashes)-1]
		return
	}
	i, exists := slices.BinarySearch(s.hashes, h)
	if exists {
		return
	}
	if len(s.hashes) == s.capacity {
		s.full = true
		if i == len(s.hashes) {
			return
		}
		s.hashes = s.hashes[:len(s.hashes)-1]
	}
	s.hashes = append(s.hashes, 0)
	copy(s.hashes[i+1:], s.hashes[i:])
	s.hashes[i] = h
}

func (s *analyzeDistinctSketch) merge(other analyzeDistinctSketch) {
	if len(other.hashes) == 0 && !other.full {
		return
	}
	if s.capacity == 0 {
		s.capacity = max(other.capacity, analyzeDistinctSketchCap)
	}
	out := make([]uint64, 0, min(s.capacity, len(s.hashes)+len(other.hashes)))
	i, j := 0, 0
	full := s.full || other.full
	for i < len(s.hashes) || j < len(other.hashes) {
		var h uint64
		switch {
		case j == len(other.hashes) || (i < len(s.hashes) && s.hashes[i] < other.hashes[j]):
			h = s.hashes[i]
			i++
		case i == len(s.hashes) || other.hashes[j] < s.hashes[i]:
			h = other.hashes[j]
			j++
		default:
			h = s.hashes[i]
			i++
			j++
		}
		if len(out) == s.capacity {
			full = true
			break
		}
		out = append(out, h)
	}
	s.hashes, s.full = out, full
}

func (s analyzeDistinctSketch) estimate(maxRows float64) Estimate {
	if maxRows <= 0 {
		return queryplanner.ExactEstimate(0)
	}
	if !s.full {
		v := min(maxRows, float64(len(s.hashes)))
		return queryplanner.ExactEstimate(v)
	}
	k := float64(len(s.hashes))
	threshold := (float64(s.hashes[len(s.hashes)-1]) + 1) / math.Exp2(64)
	value := min(maxRows, max(k, (k-1)/threshold))
	relative := 3 / math.Sqrt(max(1, k-2))
	return Estimate{
		Value:      value,
		Lower:      max(k, value/(1+relative)),
		Upper:      min(maxRows, value/max(0.01, 1-relative)),
		Confidence: 0.99,
	}
}

// --- Per-Shard Analysis State ------------------------------------------------

type shardColumnAnalysis struct {
	name           string
	hasExactAgg    bool
	exactNonNull   uint64
	scannedNulls   uint64
	scannedNonNull uint64
	valueBytes     uint64
	sketch         analyzeDistinctSketch
	hasMin         bool
	minVal         []byte
	hasMax         bool
	maxVal         []byte
	valueCounts    bytemap.Table[uint64]
	valueMapCapped bool
}

func newShardColumnAnalysis(name string) *shardColumnAnalysis {
	return &shardColumnAnalysis{
		name:        strings.Clone(name),
		sketch:      newAnalyzeDistinctSketch(analyzeDistinctSketchCap),
		valueCounts: *bytemap.NewTable[uint64](32),
	}
}

func (c *shardColumnAnalysis) updateMinMaxBytes(canonical []byte) {
	view := byteview.String(canonical)
	if !c.hasMin {
		c.minVal, c.hasMin = append(c.minVal[:0], canonical...), true
	} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(view, byteview.String(c.minVal)); err == nil && cmp < 0 {
		c.minVal = append(c.minVal[:0], canonical...)
	}
	if !c.hasMax {
		c.maxVal, c.hasMax = append(c.maxVal[:0], canonical...), true
	} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(view, byteview.String(c.maxVal)); err == nil && cmp > 0 {
		c.maxVal = append(c.maxVal[:0], canonical...)
	}
}

func (c *shardColumnAnalysis) observeRawValue(raw []byte, kind byte, scratch []byte) []byte {
	if kind == '0' || len(raw) == 0 {
		c.scannedNulls++
		return scratch
	}
	c.scannedNonNull++
	if kind == '{' || kind == '[' {
		c.valueBytes += uint64(len(raw))
		c.sketch.add(xxhash.Sum64(raw))
		return scratch
	}
	canonicalBytes, err := queryplanner.AppendCanonicalScalarJSON(scratch[:0], raw)
	if err != nil {
		c.valueBytes += uint64(len(raw))
		c.sketch.add(xxhash.Sum64(raw))
		return scratch
	}
	c.valueBytes += uint64(len(canonicalBytes))
	c.sketch.add(xxhash.Sum64(canonicalBytes))
	if len(canonicalBytes) <= analyzeMaxScalarBytes {
		if ptr, exists := c.valueCounts.GetPtr(canonicalBytes); exists {
			*ptr++
		} else if !c.valueMapCapped {
			c.valueCounts.Put(canonicalBytes, 1)
			if c.valueCounts.Len() >= analyzeMaxTrackedValues {
				c.valueMapCapped = true
			}
			c.updateMinMaxBytes(canonicalBytes)
		} else {
			c.updateMinMaxBytes(canonicalBytes)
		}
	}
	return canonicalBytes
}

type shardTableAnalysis struct {
	partition       string
	exactRows       uint64
	scannedRows     uint64
	scannedDocBytes uint64
	census          bool
	colIdx          bytemap.Table[uint32]
	columns         []*shardColumnAnalysis
}

func (a *shardTableAnalysis) column(name string) *shardColumnAnalysis {
	if a == nil {
		return nil
	}
	idx, ok := a.colIdx.GetString(name)
	if !ok {
		return nil
	}
	return a.columns[idx]
}

func (a *shardTableAnalysis) setColumn(ca *shardColumnAnalysis) {
	if idx, ok := a.colIdx.GetString(ca.name); ok {
		a.columns[idx] = ca
		return
	}
	a.colIdx.PutString(ca.name, uint32(len(a.columns)))
	a.columns = append(a.columns, ca)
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

	targetCols, explicitCols, hasDeclared := tableAnalyzeColumnList(snap, table, requestedCols)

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

func (e *Executor) execAnalyzeShardSQL(
	ctx context.Context,
	snap *Snapshot,
	placement distribution.TablePlacement,
	spec distribution.DistributionSpec,
	manifest *distribution.Manifest,
	shardIdx int,
	readCut hlc.Timestamp,
	profile Profile,
	sqlText string,
	maxRows uint64,
	maxBytes uint64,
) (*shardservice.ShardResponse, error) {
	shard, ok := manifest.ShardMetadataAt(shardIdx)
	if !ok || shard.LeaderCount == 0 {
		return nil, ErrNoCatalog
	}
	endpoint, ok := manifest.ShardLeaderAt(shardIdx, 0)
	if !ok {
		return nil, ErrNoCatalog
	}
	addr, err := snap.Address(endpoint)
	if err != nil {
		return nil, err
	}
	target := distribution.Target{
		Shard:                shard.ID,
		AllocationGeneration: shard.AllocationGeneration,
		ManifestOrdinal:      shardIdx,
		Endpoint:             endpoint,
		OwnershipEpoch:       shard.Epoch,
		Role:                 distribution.RoleLeader,
	}
	bucketBits, scopes := wholeShardAccessScope(manifest, target, spec.EffectiveBucketBits())
	deadline := max(profile.PerShardDeadline, 15*time.Second)

	req := shardRequestPool.Get().(*shardservice.ShardRequest)
	*req = shardservice.ShardRequest{
		SQL:                  sqlText,
		Distribution:         placement.Distribution,
		Shard:                shard.ID,
		AllocationGeneration: shard.AllocationGeneration,
		RoutingVersion:       manifest.Version(),
		OwnershipEpoch:       shard.Epoch,
		ReadPolicy:           shardservice.ReadStrong,
		ReadCut:              readCut,
		ExecutionMode:        shardservice.ExecutionReadOnly,
		Deadline:             deadline,
		MaxRows:              maxRows,
		MaxResultBytes:       maxBytes,
		BucketBits:           bucketBits,
		AccessScopes:         scopes,
	}
	if auth, ok := serviceauthz.FromContext(ctx); ok {
		req.Authority = auth
	}
	sctx, cancel := tightenTimeout(ctx, deadline)
	resp, err := e.client.Do(sctx, addr, req)
	cancel()
	*req = shardservice.ShardRequest{}
	shardRequestPool.Put(req)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, ErrMalformedRequest
	}
	if resp.Kind == shardservice.ResponseError {
		return nil, shardError(resp)
	}
	e.observeShardTimestamp(resp.ObservedTimestamp())
	return resp, nil
}

func (e *Executor) analyzeShard(
	ctx context.Context,
	snap *Snapshot,
	placement distribution.TablePlacement,
	spec distribution.DistributionSpec,
	manifest *distribution.Manifest,
	shardIdx int,
	readCut hlc.Timestamp,
	profile Profile,
	table string,
	targetCols []string,
	explicitCols bool,
	hasDeclared bool,
) (*shardTableAnalysis, error) {
	shardMeta, ok := manifest.ShardMetadataAt(shardIdx)
	if !ok {
		return nil, ErrNoCatalog
	}
	result := &shardTableAnalysis{
		partition: string(shardMeta.ID),
		columns:   make([]*shardColumnAnalysis, 0, len(targetCols)),
	}
	result.colIdx.Reserve(len(targetCols))
	for _, col := range targetCols {
		result.setColumn(newShardColumnAnalysis(col))
	}

	quotedTable := quoteSQLIdentifier(table)
	maxBytes := uint64(shardservice.MaxReplicatedSQLResultBytes)

	// Pass 1: Exact per-shard row count, exact per-column non-null counts, and
	// exact per-column scalar min/max values in O(1) network rows.
	if len(targetCols) == 0 {
		resp, err := e.execAnalyzeShardSQL(
			ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
			"SELECT COUNT(*) FROM "+quotedTable, 1, maxBytes,
		)
		if err != nil {
			return nil, err
		}
		rows, err := parseAnalyzeUint64Cell(resp, 0, 0)
		if err != nil {
			return nil, err
		}
		result.exactRows = rows
	} else {
		for start := 0; start < len(targetCols); start += analyzeAggColChunk {
			end := min(start+analyzeAggColChunk, len(targetCols))
			chunk := targetCols[start:end]
			var sb strings.Builder
			sb.WriteString("SELECT ")
			includeTotal := start == 0
			if includeTotal {
				sb.WriteString("COUNT(*)")
			}
			for i, col := range chunk {
				if includeTotal || i > 0 {
					sb.WriteString(", ")
				}
				qcol := quoteSQLIdentifier(col)
				sb.WriteString("COUNT(")
				sb.WriteString(qcol)
				sb.WriteString("), MIN(")
				sb.WriteString(qcol)
				sb.WriteString("), MAX(")
				sb.WriteString(qcol)
				sb.WriteByte(')')
			}
			sb.WriteString(" FROM ")
			sb.WriteString(quotedTable)

			resp, err := e.execAnalyzeShardSQL(
				ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
				sb.String(), 1, maxBytes,
			)
			if err != nil {
				return nil, err
			}
			cellIdx := 0
			if includeTotal {
				rows, err := parseAnalyzeUint64Cell(resp, 0, 0)
				if err != nil {
					return nil, err
				}
				result.exactRows = rows
				cellIdx = 1
			}
			if resp.Rows.Len() > 0 {
				for i := range chunk {
					ca := result.columns[start+i]
					ca.hasExactAgg = true
					if cellIdx < resp.Rows.Columns() {
						if nn, err := parseAnalyzeUint64Cell(resp, 0, cellIdx); err == nil {
							ca.exactNonNull = nn
						}
					}
					if value, ok := documentAt(&resp.Rows, 0, cellIdx+1); ok {
						if canon, err := queryplanner.CanonicalScalarJSON(string(value)); err == nil && canon != "null" && len(canon) <= analyzeMaxScalarBytes {
							ca.minVal, ca.hasMin = append(ca.minVal[:0], canon...), true
						}
					}
					if value, ok := documentAt(&resp.Rows, 0, cellIdx+2); ok {
						if canon, err := queryplanner.CanonicalScalarJSON(string(value)); err == nil && canon != "null" && len(canon) <= analyzeMaxScalarBytes {
							ca.maxVal, ca.hasMax = append(ca.maxVal[:0], canon...), true
						}
					}
					cellIdx += 3
				}
			}
		}
	}

	if result.exactRows == 0 {
		result.census = true
		return result, nil
	}

	// Pass 2: Full census scan (when shard fits bounded row/byte cap) or
	// bounded sample scan for KMV distinct sketches, widths, MCVs, and histograms.
	var (
		scanResp     *shardservice.ShardResponse
		projectedDoc bool
		scanErr      error
	)
	if result.exactRows <= analyzeExactScanRowCap {
		scanResp, scanErr = e.execAnalyzeShardSQL(
			ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
			`SELECT "$doc" FROM `+quotedTable,
			max(result.exactRows+1, analyzeExactScanRowCap),
			maxBytes,
		)
		if scanErr == nil {
			result.census = uint64(scanResp.Rows.Len()) >= result.exactRows
		} else if !errors.Is(scanErr, ErrResultLimit) {
			return nil, scanErr
		}
	}
	if scanResp == nil {
		sampleLimit := min(result.exactRows, uint64(analyzeSampleRowCap))
		scanResp, scanErr = e.execAnalyzeShardSQL(
			ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
			fmt.Sprintf(`SELECT "$doc" FROM %s LIMIT %d`, quotedTable, sampleLimit),
			sampleLimit+1,
			maxBytes,
		)
		if scanErr != nil {
			if !errors.Is(scanErr, ErrResultLimit) || len(targetCols) == 0 {
				return nil, scanErr
			}
			// Wide documents exceeded byte cap: project only target columns.
			var proj strings.Builder
			proj.WriteString("SELECT ")
			for i, col := range targetCols {
				if i > 0 {
					proj.WriteString(", ")
				}
				proj.WriteString(quoteSQLIdentifier(col))
			}
			fmt.Fprintf(&proj, " FROM %s LIMIT %d", quotedTable, sampleLimit)
			scanResp, scanErr = e.execAnalyzeShardSQL(
				ctx, snap, placement, spec, manifest, shardIdx, readCut, profile,
				proj.String(), sampleLimit+1, maxBytes,
			)
			if scanErr != nil {
				return nil, scanErr
			}
			projectedDoc = true
		}
		result.census = uint64(scanResp.Rows.Len()) >= result.exactRows
	}

	allowDiscovery := !explicitCols && !hasDeclared
	var scratch []byte
	if projectedDoc {
		for row := range scanResp.Rows.Len() {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			result.scannedRows++
			rowBytes := uint64(2)
			for i, col := range targetCols {
				ca := result.columns[i]
				raw, ok := documentAt(&scanResp.Rows, row, i)
				if !ok {
					ca.scannedNulls++
					continue
				}
				rowBytes += uint64(len(col)+len(raw)) + 4
				kind := classifyJSONValueKind(raw)
				scratch = ca.observeRawValue(raw, kind, scratch)
			}
			result.scannedDocBytes += rowBytes
		}
		return result, nil
	}

	// Full JSON document scan: exact physical RowBytes and automatic column discovery.
	seen := make([]uint64, (analyzeMaxDiscoveredColumns+63)/64)

	for row := range scanResp.Rows.Len() {
		if row&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		doc, ok := documentAt(&scanResp.Rows, row, 0)
		if !ok {
			continue
		}
		result.scannedRows++
		result.scannedDocBytes += uint64(len(doc))
		clear(seen)

		scanAnalyzeTopLevelJSONObject(doc, func(key, rawVal []byte, kind byte) {
			idx, ok := result.colIdx.Get(key)
			if !ok {
				if !allowDiscovery || len(result.columns) >= analyzeMaxDiscoveredColumns {
					return
				}
				name := string(key)
				ca := newShardColumnAnalysis(name)
				ca.scannedNulls = result.scannedRows - 1
				idx = uint32(len(result.columns))
				result.colIdx.Put(key, idx)
				result.columns = append(result.columns, ca)
				if int(idx)/64 >= len(seen) {
					seen = append(seen, 0)
				}
			}
			seen[idx>>6] |= 1 << (uint(idx) & 63)
			scratch = result.columns[idx].observeRawValue(rawVal, kind, scratch)
		})

		for i, ca := range result.columns {
			if seen[i>>6]&(1<<(uint(i)&63)) == 0 {
				ca.scannedNulls++
			}
		}
	}
	return result, nil
}

// --- Cross-Shard Merge -------------------------------------------------------

func mergeShardTableAnalyses(
	table string,
	seedCols []string,
	shards []*shardTableAnalysis,
) TableStatistics {
	ordered := slices.Clone(shards)
	slices.SortFunc(ordered, func(a, b *shardTableAnalysis) int {
		return strings.Compare(a.partition, b.partition)
	})

	var totalRows uint64
	var weightedDocBytes float64
	allCensus := true
	colSet := bytemap.NewSet(len(seedCols))
	allCols := make([]string, 0, len(seedCols))
	addCol := func(name string) {
		if colSet.AddString(name) {
			allCols = append(allCols, name)
		}
	}
	for _, c := range seedCols {
		addCol(c)
	}
	for _, sh := range ordered {
		if sh == nil {
			continue
		}
		totalRows += sh.exactRows
		if !sh.census {
			allCensus = false
		}
		if sh.scannedRows > 0 && sh.exactRows > 0 {
			avg := float64(sh.scannedDocBytes) / float64(sh.scannedRows)
			weightedDocBytes += avg * float64(sh.exactRows)
		}
		for _, ca := range sh.columns {
			addCol(ca.name)
		}
	}
	slices.SortFunc(allCols, func(a, b string) int {
		return strings.Compare(columnToJSONPointer(a), columnToJSONPointer(b))
	})

	avgRowBytes := 0.0
	if totalRows > 0 {
		avgRowBytes = weightedDocBytes / float64(totalRows)
	}
	out := TableStatistics{
		Table:      table,
		Rows:       queryplanner.ExactEstimate(float64(totalRows)),
		RowBytes:   queryplanner.ExactEstimate(avgRowBytes),
		Partitions: make([]PartitionStatistics, 0, len(ordered)),
	}
	for _, sh := range ordered {
		if sh == nil {
			continue
		}
		part := PartitionStatistics{
			Partition: sh.partition,
			Rows:      queryplanner.ExactEstimate(float64(sh.exactRows)),
		}
		if sh.exactRows > 0 {
			for _, col := range allCols {
				ca := sh.column(col)
				if ca == nil {
					continue
				}
				nonNull := ca.scannedNonNull
				if ca.hasExactAgg {
					nonNull = ca.exactNonNull
				}
				localDistinct := ca.sketch.estimate(float64(max(nonNull, ca.scannedNonNull)))
				if !sh.census && ca.scannedNonNull > 0 && nonNull > ca.scannedNonNull {
					localDistinct = scaleSampledDistinct(localDistinct, float64(ca.scannedNonNull), float64(nonNull), countShardSingletons(ca))
				}
				hasNulls := sh.exactRows > nonNull
				if hasNulls {
					localDistinct.Value = min(float64(sh.exactRows), localDistinct.Value+1)
					localDistinct.Lower = min(localDistinct.Value, localDistinct.Lower+1)
					localDistinct.Upper = min(float64(sh.exactRows), localDistinct.Upper+1)
				}
				part.Groups = append(part.Groups, GroupStatistics{
					Paths:    []string{columnToJSONPointer(col)},
					Distinct: localDistinct,
				})
			}
		}
		out.Partitions = append(out.Partitions, part)
	}

	for _, col := range allCols {
		colPath := columnToJSONPointer(col)
		colStat, groupStat := mergeColumnAcrossShards(col, colPath, totalRows, allCensus, ordered)
		out.Columns = append(out.Columns, colStat)
		if totalRows > 0 {
			out.Groups = append(out.Groups, groupStat)
		}
	}
	return out
}

func mergeColumnAcrossShards(
	colName, colPath string,
	totalRows uint64,
	allCensus bool,
	shards []*shardTableAnalysis,
) (ColumnStatistics, GroupStatistics) {
	if totalRows == 0 {
		return ColumnStatistics{
			Path:     colPath,
			Distinct: queryplanner.ExactEstimate(0),
		}, GroupStatistics{
			Paths:    []string{colPath},
			Distinct: queryplanner.ExactEstimate(0),
		}
	}

	mergedSketch := newAnalyzeDistinctSketch(analyzeDistinctSketchCap)
	var (
		exactAggComplete = true
		exactNonNullSum  uint64
		weightedNonNull  float64
		totalScannedNN   uint64
		weightedValBytes float64
		hasMin, hasMax   bool
		minVal, maxVal   []byte
		weightedValues   = bytemap.NewTable[float64](64)
		rawSampleCounts  = bytemap.NewTable[uint64](64)
		anyValueCapped   bool
	)

	for _, sh := range shards {
		if sh == nil || sh.exactRows == 0 {
			continue
		}
		ca := sh.column(colName)
		if ca == nil {
			// Column absent on this shard -> all rows NULL on this shard.
			continue
		}
		if ca.hasExactAgg {
			exactNonNullSum += ca.exactNonNull
		} else {
			exactAggComplete = false
		}
		weight := 1.0
		if sh.scannedRows > 0 {
			weight = float64(sh.exactRows) / float64(sh.scannedRows)
		}
		shardNN := float64(ca.scannedNonNull) * weight
		if ca.hasExactAgg {
			shardNN = float64(ca.exactNonNull)
		}
		weightedNonNull += shardNN
		totalScannedNN += ca.scannedNonNull
		if ca.scannedNonNull > 0 {
			avgVal := float64(ca.valueBytes) / float64(ca.scannedNonNull)
			weightedValBytes += avgVal * shardNN
		}
		mergedSketch.merge(ca.sketch)
		if ca.hasMin {
			if !hasMin {
				minVal, hasMin = ca.minVal, true
			} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(byteview.String(ca.minVal), byteview.String(minVal)); err == nil && cmp < 0 {
				minVal = ca.minVal
			}
		}
		if ca.hasMax {
			if !hasMax {
				maxVal, hasMax = ca.maxVal, true
			} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(byteview.String(ca.maxVal), byteview.String(maxVal)); err == nil && cmp > 0 {
				maxVal = ca.maxVal
			}
		}
		if ca.valueMapCapped {
			anyValueCapped = true
		}
		ca.valueCounts.Iterate(func(val []byte, cnt uint64) bool {
			if wp, ok := weightedValues.GetPtr(val); ok {
				*wp += float64(cnt) * weight
			} else {
				weightedValues.Put(val, float64(cnt)*weight)
			}
			if rp, ok := rawSampleCounts.GetPtr(val); ok {
				*rp += cnt
			} else {
				rawSampleCounts.Put(val, cnt)
			}
			return true
		})
	}

	var totalNonNull uint64
	if exactAggComplete {
		totalNonNull = min(exactNonNullSum, totalRows)
	} else {
		totalNonNull = min(uint64(math.Round(weightedNonNull)), totalRows)
	}
	totalNulls := totalRows - totalNonNull
	nullFrac := float64(totalNulls) / float64(totalRows)
	nonNullFrac := max(0.0, 1.0-nullFrac)

	avgValBytes := 0.0
	if totalNonNull > 0 {
		avgValBytes = weightedValBytes / float64(totalNonNull)
		if avgValBytes > math.MaxFloat32 {
			avgValBytes = math.MaxFloat32
		}
	}

	var distinct Estimate
	if totalNonNull == 0 {
		distinct = queryplanner.ExactEstimate(0)
	} else if allCensus {
		distinct = mergedSketch.estimate(float64(totalNonNull))
	} else {
		sampleEst := mergedSketch.estimate(float64(max(totalScannedNN, 1)))
		singletons := 0.0
		rawSampleCounts.Iterate(func(_ []byte, cnt uint64) bool {
			if cnt == 1 {
				singletons++
			}
			return true
		})
		if anyValueCapped && sampleEst.Value > float64(rawSampleCounts.Len()) {
			singletons += sampleEst.Value - float64(rawSampleCounts.Len())
		}
		distinct = scaleSampledDistinct(sampleEst, float64(totalScannedNN), float64(totalNonNull), singletons)
	}

	// Build MostCommon and Histogram strictly respecting planner.StatisticsCatalog bounds.
	var mostCommon []ValueFrequency
	var histogram []HistogramBucket
	if totalNonNull > 0 && nonNullFrac > 0 {
		entries, totalWeight := collectWeightedScalarEntries(weightedValues)
		mostCommon = buildAnalyzeMostCommon(entries, totalWeight, nonNullFrac, float64(totalNonNull), distinct.Value, allCensus && !anyValueCapped)
		histogram = buildAnalyzeHistogram(entries, totalWeight, weightedValues, nonNullFrac, distinct.Value, hasMin, byteview.String(minVal), hasMax, byteview.String(maxVal))
	}

	// GroupStatistics distinct includes NULL as one group when NULLs exist.
	groupDistinct := distinct
	if totalNulls > 0 {
		groupDistinct.Value = min(float64(totalRows), groupDistinct.Value+1)
		groupDistinct.Lower = min(groupDistinct.Value, groupDistinct.Lower+1)
		groupDistinct.Upper = min(float64(totalRows), groupDistinct.Upper+1)
	}
	var groupMCV []TupleFrequency
	if allCensus && !anyValueCapped {
		var totalGroupFreq float64
		maxTuples := int(math.Floor(groupDistinct.Upper))
		for _, vf := range mostCommon {
			if len(groupMCV) >= maxTuples {
				break
			}
			if totalGroupFreq+vf.Frequency > 1.0-1e-9 {
				break
			}
			groupMCV = append(groupMCV, TupleFrequency{
				Values:    []string{vf.Value},
				Frequency: queryplanner.ExactEstimate(vf.Frequency),
			})
			totalGroupFreq += vf.Frequency
		}
		if totalNulls > 0 && nullFrac > 0 && len(groupMCV) < maxTuples && totalGroupFreq+nullFrac <= 1.0 {
			groupMCV = append(groupMCV, TupleFrequency{
				Values:    []string{"null"},
				Frequency: queryplanner.ExactEstimate(nullFrac),
			})
		}
	}

	return ColumnStatistics{
		Path:          colPath,
		Distinct:      distinct,
		NullFraction:  nullFrac,
		AvgValueBytes: avgValBytes,
		MostCommon:    mostCommon,
		Histogram:     histogram,
	}, GroupStatistics{
		Paths:      []string{colPath},
		Distinct:   groupDistinct,
		MostCommon: groupMCV,
	}
}

// scaleSampledDistinct applies the Haas-Stokes / PostgreSQL analyze.c
// Charikar-Chaudhuri estimator to extrapolate sample NDV to full population N:
//
//	D_hat = (S * d) / (S - f1 + f1 * (S / N))
//
// Exact at both extremes: low-cardinality (f1 == 0 => D_hat == d) and unique
// columns (f1 == S => D_hat == N).
func scaleSampledDistinct(sampleEst Estimate, sampledRows, totalRows, singletons float64) Estimate {
	if totalRows <= 0 {
		return queryplanner.ExactEstimate(0)
	}
	if sampledRows <= 0 || sampledRows >= totalRows {
		return Estimate{
			Value:      min(totalRows, sampleEst.Value),
			Lower:      min(totalRows, sampleEst.Lower),
			Upper:      min(totalRows, sampleEst.Upper),
			Confidence: sampleEst.Confidence,
		}.Normalize(min(totalRows, sampleEst.Value))
	}
	f1 := min(singletons, sampledRows)
	d := sampleEst.Value
	denom := sampledRows - f1 + f1*(sampledRows/totalRows)
	est := d
	if denom > 0 {
		est = (sampledRows * d) / denom
	}
	est = min(totalRows, max(d, est))
	lower := min(est, max(1.0, sampleEst.Lower))
	upper := min(totalRows, max(est, est*1.25))
	conf := min(0.95, sampleEst.Confidence)
	if f1 == 0 && !math.IsNaN(sampleEst.Confidence) {
		upper = min(totalRows, max(est, sampleEst.Upper))
	}
	return Estimate{
		Value:      est,
		Lower:      lower,
		Upper:      upper,
		Confidence: conf,
	}.Normalize(est)
}

func countShardSingletons(ca *shardColumnAnalysis) float64 {
	if ca == nil {
		return 0
	}
	var f1 float64
	ca.valueCounts.Iterate(func(_ []byte, cnt uint64) bool {
		if cnt == 1 {
			f1++
		}
		return true
	})
	return f1
}

type weightedScalarEntry struct {
	value  []byte
	weight float64
}

func collectWeightedScalarEntries(weightedValues *bytemap.Table[float64]) ([]weightedScalarEntry, float64) {
	if weightedValues == nil || weightedValues.Len() == 0 {
		return nil, 0
	}
	var totalWeight float64
	entries := make([]weightedScalarEntry, 0, weightedValues.Len())
	weightedValues.Iterate(func(val []byte, w float64) bool {
		if w <= 0 {
			return true
		}
		totalWeight += w
		entries = append(entries, weightedScalarEntry{value: val, weight: w})
		return true
	})
	return entries, totalWeight
}

func buildAnalyzeMostCommon(
	entries []weightedScalarEntry,
	totalWeight float64,
	nonNullFrac float64,
	totalNonNull float64,
	distinct float64,
	exactMap bool,
) []ValueFrequency {
	if len(entries) == 0 || totalWeight <= 0 || nonNullFrac <= 0 {
		return nil
	}
	slices.SortFunc(entries, func(a, b weightedScalarEntry) int {
		if a.weight != b.weight {
			if a.weight > b.weight {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.value, b.value)
	})

	denom := totalWeight
	if !exactMap && totalNonNull > denom {
		denom = totalNonNull
	}

	// Reserve a tiny epsilon below nonNullFrac so floating-point summation can
	// never trip validateColumnStatistic's commonTotal <= 1 - NullFraction check.
	maxCommonSum := nonNullFrac * (1.0 - 1e-9)
	minThreshold := 0.0
	if !exactMap || distinct > float64(analyzeMaxMostCommon) {
		minThreshold = max(0.005, 1.5*nonNullFrac/max(distinct, 1.0))
	}

	limit := min(len(entries), analyzeMaxMostCommon)
	out := make([]ValueFrequency, 0, limit)
	var sum float64
	for i := 0; i < limit; i++ {
		freq := (entries[i].weight / denom) * nonNullFrac
		if freq <= 0 || freq < minThreshold {
			continue
		}
		if sum+freq > maxCommonSum {
			freq = maxCommonSum - sum
			if freq <= 1e-12 {
				break
			}
		}
		out = append(out, ValueFrequency{Value: string(entries[i].value), Frequency: freq})
		sum += freq
	}
	return out
}

func buildAnalyzeHistogram(
	entries []weightedScalarEntry,
	totalWeight float64,
	weightedValues *bytemap.Table[float64],
	nonNullFrac float64,
	distinct float64,
	hasMin bool,
	minVal string,
	hasMax bool,
	maxVal string,
) []HistogramBucket {
	if nonNullFrac <= 0 {
		return nil
	}
	// Anchor exact min/max if absent from the tracked value map.
	var keyBuf [128]byte
	if hasMin {
		minBytes := appendStringKey(keyBuf[:0], minVal)
		if weightedValues == nil || !weightedValues.Has(minBytes) {
			entries = append(entries, weightedScalarEntry{value: byteview.Bytes(minVal), weight: 0})
		}
	}
	if hasMax && (!hasMin || maxVal != minVal) {
		maxBytes := appendStringKey(keyBuf[:0], maxVal)
		if weightedValues == nil || !weightedValues.Has(maxBytes) {
			entries = append(entries, weightedScalarEntry{value: byteview.Bytes(maxVal), weight: 0})
		}
	}
	if len(entries) == 0 {
		return nil
	}
	slices.SortFunc(entries, func(a, b weightedScalarEntry) int {
		av := byteview.String(a.value)
		bv := byteview.String(b.value)
		cmp, err := queryplanner.CompareCanonicalScalarJSON(av, bv)
		if err != nil {
			return bytes.Compare(a.value, b.value)
		}
		return cmp
	})
	// Deduplicate any equal canonical keys (should already be unique).
	deduped := entries[:0]
	for _, e := range entries {
		if len(deduped) > 0 {
			prev := byteview.String(deduped[len(deduped)-1].value)
			cur := byteview.String(e.value)
			if cmp, err := queryplanner.CompareCanonicalScalarJSON(prev, cur); err == nil && cmp == 0 {
				deduped[len(deduped)-1].weight += e.weight
				continue
			}
		}
		deduped = append(deduped, e)
	}
	entries = deduped
	if len(entries) == 0 {
		return nil
	}

	maxFreq := min(1.0, nonNullFrac)
	if len(entries) == 1 {
		return []HistogramBucket{{
			Upper:     string(entries[0].value),
			Frequency: maxFreq,
			Distinct:  max(1.0, min(distinct, 1.0)),
		}}
	}

	// Build strictly increasing cumulative buckets anchored at entries[0] (exact min)
	// and entries[len-1] (exact max), with up to analyzeHistogramBuckets-2 interior
	// equi-depth quantile boundaries.
	totalDistinct := max(float64(len(entries)), distinct)
	buckets := make([]HistogramBucket, 0, min(len(entries), analyzeHistogramBuckets))

	minFreq := maxFreq / max(totalDistinct, 2.0) * 0.5
	if totalWeight > 0 && entries[0].weight > 0 {
		minFreq = (entries[0].weight / totalWeight) * maxFreq
	}
	// Guarantee strictly positive and strictly below maxFreq so the final bucket increases.
	minFreq = max(minFreq, maxFreq*1e-6)
	if minFreq >= maxFreq*(1.0-1e-6) {
		minFreq = maxFreq * 0.5
	}
	buckets = append(buckets, HistogramBucket{
		Upper:     string(entries[0].value),
		Frequency: minFreq,
		Distinct:  1,
	})

	interiorSlots := analyzeHistogramBuckets - 2
	if len(entries) > 2 && interiorSlots > 0 && totalWeight > 0 {
		cumWeight := entries[0].weight
		nextTarget := 1
		step := totalWeight / float64(interiorSlots+1)
		for i := 1; i < len(entries)-1; i++ {
			cumWeight += entries[i].weight
			if cumWeight < float64(nextTarget)*step {
				continue
			}
			for nextTarget <= interiorSlots && cumWeight >= float64(nextTarget)*step {
				nextTarget++
			}
			freq := (cumWeight / totalWeight) * maxFreq
			prev := buckets[len(buckets)-1]
			if freq <= prev.Frequency+1e-9 || freq >= maxFreq-1e-9 {
				continue
			}
			if cmp, err := queryplanner.CompareCanonicalScalarJSON(prev.Upper, byteview.String(entries[i].value)); err != nil || cmp >= 0 {
				continue
			}
			distAt := max(prev.Distinct, math.Round(totalDistinct*(freq/maxFreq)))
			buckets = append(buckets, HistogramBucket{
				Upper:     string(entries[i].value),
				Frequency: freq,
				Distinct:  distAt,
			})
			if len(buckets) >= analyzeHistogramBuckets-1 {
				break
			}
		}
	}

	last := entries[len(entries)-1]
	prev := buckets[len(buckets)-1]
	if cmp, err := queryplanner.CompareCanonicalScalarJSON(prev.Upper, byteview.String(last.value)); err == nil && cmp < 0 && maxFreq > prev.Frequency {
		buckets = append(buckets, HistogramBucket{
			Upper:     string(last.value),
			Frequency: maxFreq,
			Distinct:  max(prev.Distinct, totalDistinct),
		})
	} else {
		buckets[len(buckets)-1].Frequency = maxFreq
		buckets[len(buckets)-1].Distinct = max(buckets[len(buckets)-1].Distinct, totalDistinct)
	}
	return buckets
}

// --- JSON & Cell Helpers -----------------------------------------------------

func parseAnalyzeUint64Cell(resp *shardservice.ShardResponse, rowIdx, colIdx int) (uint64, error) {
	if resp == nil || rowIdx >= resp.Rows.Len() || colIdx >= resp.Rows.Columns() {
		return 0, nil
	}
	cell := resp.Rows.Cell(rowIdx, colIdx)
	if cell.IsNull() {
		return 0, nil
	}
	if n, ok := cell.Int64(); ok && n >= 0 {
		return uint64(n), nil
	}
	s := byteview.String(cell.JSON())
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return u, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("gateway: invalid ANALYZE count cell %q", s)
	}
	return uint64(math.Round(f)), nil
}

func classifyJSONValueKind(b []byte) byte {
	i := skipAnalyzeJSONSpace(b, 0)
	if i >= len(b) {
		return '0'
	}
	switch b[i] {
	case '"':
		return '"'
	case '{', '[':
		return b[i]
	case 't':
		return 't'
	case 'f':
		return 'f'
	case 'n':
		return '0'
	default:
		return 'n'
	}
}

func scanAnalyzeTopLevelJSONObject(doc []byte, visit func(key, rawVal []byte, kind byte)) {
	n := len(doc)
	i := skipAnalyzeJSONSpace(doc, 0)
	if i >= n || doc[i] != '{' {
		return
	}
	i = skipAnalyzeJSONSpace(doc, i+1)
	if i >= n || doc[i] == '}' {
		return
	}
	for i < n {
		if doc[i] != '"' {
			return
		}
		keyStart := i + 1
		keyEnd := skipAnalyzeJSONString(doc, i)
		if keyEnd <= keyStart || keyEnd > n {
			return
		}
		keyBytes := doc[keyStart : keyEnd-1]
		if bytes.IndexByte(keyBytes, '\\') >= 0 {
			var unescaped string
			if err := vibejson.Unmarshal(doc[i:keyEnd], &unescaped); err == nil {
				keyBytes = []byte(unescaped)
			}
		}
		i = skipAnalyzeJSONSpace(doc, keyEnd)
		if i >= n || doc[i] != ':' {
			return
		}
		i = skipAnalyzeJSONSpace(doc, i+1)
		if i >= n {
			return
		}
		valStart := i
		valEnd, kind := skipAnalyzeJSONValue(doc, i)
		if valEnd <= valStart || valEnd > n {
			return
		}
		visit(keyBytes, doc[valStart:valEnd], kind)
		i = skipAnalyzeJSONSpace(doc, valEnd)
		if i >= n {
			return
		}
		if doc[i] == ',' {
			i = skipAnalyzeJSONSpace(doc, i+1)
			continue
		}
		return
	}
}

func skipAnalyzeJSONSpace(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func skipAnalyzeJSONString(b []byte, i int) int {
	i++
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1
		}
		if c == '\\' {
			i += 2
			continue
		}
		i++
	}
	return len(b)
}

func skipAnalyzeJSONValue(b []byte, i int) (int, byte) {
	if i >= len(b) {
		return i, 0
	}
	switch b[i] {
	case '"':
		return skipAnalyzeJSONString(b, i), '"'
	case '{', '[':
		kind := b[i]
		depth := 1
		i++
		for i < len(b) && depth > 0 {
			switch b[i] {
			case '"':
				i = skipAnalyzeJSONString(b, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			i++
		}
		return i, kind
	case 't':
		if i+4 <= len(b) {
			return i + 4, 't'
		}
		return len(b), 't'
	case 'f':
		if i+5 <= len(b) {
			return i + 5, 'f'
		}
		return len(b), 'f'
	case 'n':
		if i+4 <= len(b) {
			return i + 4, '0'
		}
		return len(b), '0'
	default:
		start := i
		for i < len(b) {
			switch b[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i, 'n'
			}
			i++
		}
		if i > start {
			return i, 'n'
		}
		return i, 0
	}
}

func appendStringKey(dst []byte, s string) []byte {
	return append(dst, s...)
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
