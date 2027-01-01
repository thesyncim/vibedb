package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
	"weak"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

const (
	maxAnalyzedColumns  = 128
	maxStatScalarBytes  = 1024
	vcs1FullSampleCap   = 65536
	vcs1CorrMaxCols     = 16
	vcs1CorrSampleCap   = 4096
	vcs1CorrPairHashCap = 1 << 14
)

// vcs1StatsEntry holds a CRC32C-verified VCS1 binary stats blob associated with
// a table's current TableStats snapshot.
type vcs1StatsEntry struct {
	rowCount        uint64
	updatedUnixNano int64
	raw             []byte
}

type vcs1StatsTableMap struct {
	mu      sync.RWMutex
	index   bytemap.Table[uint32]
	entries []vcs1StatsEntry
	free    []uint32
}

var (
	vcs1RegistryMu sync.RWMutex
	vcs1Registry   = make(map[weak.Pointer[database]]*vcs1StatsTableMap)
)

func (db *database) vcs1TableMap(create bool) *vcs1StatsTableMap {
	if db == nil {
		return nil
	}
	wp := weak.Make(db)
	vcs1RegistryMu.RLock()
	m := vcs1Registry[wp]
	vcs1RegistryMu.RUnlock()
	if m != nil || !create {
		return m
	}
	vcs1RegistryMu.Lock()
	defer vcs1RegistryMu.Unlock()
	if m = vcs1Registry[wp]; m != nil {
		return m
	}
	m = &vcs1StatsTableMap{}
	vcs1Registry[wp] = m
	runtime.AddCleanup(db, func(key weak.Pointer[database]) {
		vcs1RegistryMu.Lock()
		delete(vcs1Registry, key)
		vcs1RegistryMu.Unlock()
	}, wp)
	return m
}

func (db *database) storeVCS1Stats(table string, st *TableStats, raw []byte) {
	if db == nil || st == nil {
		return
	}
	if len(raw) == 0 {
		db.deleteVCS1Stats(table)
		return
	}
	m := db.vcs1TableMap(true)
	rawCopy := make([]byte, len(raw))
	copy(rawCopy, raw)
	entry := vcs1StatsEntry{
		rowCount:        st.RowCount,
		updatedUnixNano: st.UpdatedUnixNano,
		raw:             rawCopy,
	}
	m.mu.Lock()
	if idx, ok := m.index.GetString(table); ok {
		m.entries[idx] = entry
	} else {
		var slot uint32
		if n := len(m.free); n > 0 {
			slot = m.free[n-1]
			m.free = m.free[:n-1]
			m.entries[slot] = entry
		} else {
			slot = uint32(len(m.entries))
			m.entries = append(m.entries, entry)
		}
		m.index.PutString(table, slot)
	}
	m.mu.Unlock()
}

func (db *database) deleteVCS1Stats(table string) {
	m := db.vcs1TableMap(false)
	if m == nil {
		return
	}
	m.mu.Lock()
	if idx, deleted := m.index.DeleteString(table); deleted {
		m.entries[idx] = vcs1StatsEntry{}
		m.free = append(m.free, idx)
	}
	m.mu.Unlock()
}

func (db *database) loadVCS1Stats(table string, st *TableStats) (vcs1StatsEntry, bool) {
	if db == nil || st == nil {
		return vcs1StatsEntry{}, false
	}
	m := db.vcs1TableMap(false)
	if m == nil {
		return vcs1StatsEntry{}, false
	}
	m.mu.RLock()
	idx, ok := m.index.GetString(table)
	var entry vcs1StatsEntry
	if ok {
		entry = m.entries[idx]
	}
	m.mu.RUnlock()
	if !ok || entry.rowCount != st.RowCount || entry.updatedUnixNano != st.UpdatedUnixNano {
		return vcs1StatsEntry{}, false
	}
	return entry, len(entry.raw) > 0
}

// TableVCS1Stats opens and CRC32C-validates the unified VCS1 binary statistics
// blob for the named table, if ANALYZE has produced one matching the table's
// current persisted TableStats.
func (s *Session) TableVCS1Stats(ctx context.Context, name string) (storeio.VCS1StatsView, bool, error) {
	if err := s.live(); err != nil {
		return storeio.VCS1StatsView{}, false, err
	}
	d := s.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return storeio.VCS1StatsView{}, false, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return storeio.VCS1StatsView{}, false, ErrDatabaseClosed
	}
	meta, ok := d.catalog.Tables.find(name)
	if !ok || meta == nil {
		return storeio.VCS1StatsView{}, false, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	entry, ok := d.loadVCS1Stats(name, meta.Stats)
	if !ok {
		return storeio.VCS1StatsView{}, false, nil
	}
	var view storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(entry.raw, &view); err != nil {
		return storeio.VCS1StatsView{}, false, err
	}
	return view, true, nil
}

// TableVCS1StatsBytes returns a copy of the verified VCS1 binary statistics
// blob for the named table, if present.
func (s *Session) TableVCS1StatsBytes(ctx context.Context, name string) ([]byte, bool, error) {
	view, ok, err := s.TableVCS1Stats(ctx, name)
	if err != nil || !ok {
		return nil, ok, err
	}
	out := make([]byte, len(view.Raw))
	copy(out, view.Raw)
	return out, true, nil
}

func validateAnalyzeColumns(table string, meta *tableMeta, cols []string) error {
	if len(cols) == 0 || meta == nil {
		return nil
	}
	totalDeclared := 0
	if meta.Schema != nil {
		totalDeclared += len(meta.Schema.Fields)
	}
	if meta.MaterializedView != nil {
		totalDeclared += len(meta.MaterializedView.Outputs)
	}
	if totalDeclared == 0 {
		return nil
	}
	if totalDeclared <= 16 {
		hasDeclared := false
		if meta.Schema != nil {
			for i := range meta.Schema.Fields {
				p := meta.Schema.Fields[i].Path
				if len(p) > 1 && p[0] == '/' && strings.IndexByte(p[1:], '/') < 0 {
					hasDeclared = true
					break
				}
			}
		}
		if !hasDeclared && meta.MaterializedView != nil && len(meta.MaterializedView.Outputs) > 0 {
			hasDeclared = true
		}
		if !hasDeclared {
			return nil
		}
		for _, col := range cols {
			found := false
			if meta.Schema != nil {
				for i := range meta.Schema.Fields {
					p := meta.Schema.Fields[i].Path
					if len(p) > 1 && p[0] == '/' && strings.IndexByte(p[1:], '/') < 0 && p[1:] == col {
						found = true
						break
					}
				}
			}
			if !found && meta.MaterializedView != nil {
				for _, out := range meta.MaterializedView.Outputs {
					if out == col {
						found = true
						break
					}
				}
			}
			if !found {
				return fmt.Errorf("%w: column %q of relation %q does not exist", query.ErrUndefinedColumn, col, table)
			}
		}
		return nil
	}
	var declared bytemap.Set
	declared.Reserve(totalDeclared)
	if meta.Schema != nil {
		for i := range meta.Schema.Fields {
			p := meta.Schema.Fields[i].Path
			if len(p) > 1 && p[0] == '/' && strings.IndexByte(p[1:], '/') < 0 {
				declared.AddString(p[1:])
			}
		}
	}
	if meta.MaterializedView != nil {
		for _, out := range meta.MaterializedView.Outputs {
			declared.AddString(out)
		}
	}
	if declared.Len() == 0 {
		return nil
	}
	for _, col := range cols {
		if !declared.HasString(col) {
			return fmt.Errorf("%w: column %q of relation %q does not exist", query.ErrUndefinedColumn, col, table)
		}
	}
	return nil
}

func computeTableStats(
	ctx context.Context,
	meta *tableMeta,
	snapshot *durable.Snapshot,
	selectedColumns ...string,
) (*TableStats, []byte, error) {

	var cols []colStatsAccumulator
	var colIndex bytemap.Table[uint32]
	colIndex.Reserve(16)
	restrictCols := len(selectedColumns) > 0

	addCol := func(name string, priorRows uint64) int {
		if idx, ok := colIndex.GetString(name); ok {
			return int(idx)
		}
		if len(cols) >= maxAnalyzedColumns {
			return -1
		}
		owned := strings.Clone(name)
		idx := len(cols)
		acc := colStatsAccumulator{
			name:      owned,
			nullCount: priorRows,
		}
		acc.vcs1Spec.NullCount = priorRows
		cols = append(cols, acc)
		colIndex.PutString(owned, uint32(idx))
		return idx
	}

	if restrictCols {
		for _, col := range selectedColumns {
			addCol(col, 0)
		}
	} else if meta != nil {
		// Pre-seed declared top-level columns from schema or materialized view outputs.
		if meta.Schema != nil {
			for i := range meta.Schema.Fields {
				p := meta.Schema.Fields[i].Path
				if len(p) > 1 && p[0] == '/' && strings.IndexByte(p[1:], '/') < 0 {
					addCol(p[1:], 0)
				}
			}
		}
		if meta.MaterializedView != nil {
			for _, out := range meta.MaterializedView.Outputs {
				addCol(out, 0)
			}
		}
	}

	var rowCount uint64
	if snapshot != nil {
		var seen [2]uint64
		observeDoc := func(doc []byte) error {
			if rowCount&1023 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			seen[0], seen[1] = 0, 0
			scanTopLevelJSONObject(doc, func(key, rawVal []byte, kind byte) {
				idxU, ok := colIndex.Get(key)
				var idx int
				if ok {
					idx = int(idxU)
				} else {
					if restrictCols {
						return
					}
					idx = addCol(string(key), rowCount)
					if idx < 0 {
						return
					}
				}
				seen[idx>>6] |= 1 << (uint(idx) & 63)
				cols[idx].observeValue(rawVal, kind, rowCount)
			})
			// Count absent declared/discovered columns in this row as NULL.
			for i := range cols {
				if seen[i>>6]&(1<<(uint(i)&63)) == 0 {
					cols[i].nullCount++
					if !cols[i].vcs1Invalid {
						cols[i].vcs1Spec.AddNull()
					}
				}
			}
			rowCount++
			return nil
		}
		var err error
		if meta != nil && meta.Columnar {
			var handled bool
			rowCount, handled, err = analyzeColumnarSnapshot(ctx, meta, snapshot, &cols, &colIndex, restrictCols, addCol)
			if !handled && err == nil {
				rowCount = 0
				err = scanColumnarSnapshotDocs(snapshot, observeDoc)
			}
		} else {
			vrtSchema := snapshot.TypedTupleSchema()
			var jsonBuf []byte
			err = snapshot.RangeRaw(func(_, doc []byte) error {
				if vrtSchema != nil && durable.IsTypedTuple(doc) {
					var derr error
					jsonBuf, derr = durable.AppendVRT1AsCanonicalJSON(jsonBuf[:0], vrtSchema, doc)
					if derr != nil {
						return derr
					}
					return observeDoc(jsonBuf)
				}
				return observeDoc(doc)
			})
		}
		if err != nil {
			return nil, nil, err
		}
	}

	// Sort columns alphabetically to match TableStats.Columns and assign VCS1 colIDs 0..N-1.
	sort.Slice(cols, func(i, j int) bool {
		return cols[i].name < cols[j].name
	})

	var vcs1Raw []byte
	var vcs1Count int
	var vcs1View storeio.VCS1StatsView
	hasVCS1 := false

	// Build unified VCS1 blob when within exact full-sample bounds (so
	// nonNull + nullCount == rowCount holds exactly for every column).
	var vcs1ColIDsBuf [maxAnalyzedColumns]int32
	vcs1ColIDs := vcs1ColIDsBuf[:len(cols)]
	for i := range vcs1ColIDs {
		vcs1ColIDs[i] = -1
	}
	if len(cols) > 0 && rowCount <= vcs1FullSampleCap {
		var b storeio.VCS1Builder
		b.Reset(0, rowCount)
		for i := range cols {
			acc := &cols[i]
			if acc.vcs1Invalid || acc.sampleFull {
				continue
			}
			if acc.vcs1Kind == 0 {
				if rowCount != 0 {
					continue
				}
				kind := meta.schemaFieldVCS1Kind(acc.name)
				acc.vcs1Kind = kind
				acc.vcs1Spec.Kind = kind
			}
			if uint64(len(acc.vcs1Spec.Values)) != acc.nonNullCount || acc.vcs1Spec.NullCount != acc.nullCount {
				continue
			}
			colID := uint32(len(b.Cols))
			acc.vcs1Spec.ColID = colID
			vcs1ColIDs[i] = int32(colID)
			b.Cols = append(b.Cols, acc.vcs1Spec)
		}
		vcs1Count = len(b.Cols)
		if vcs1Count > 0 {
			if rowCount > 1 && len(b.Cols) <= vcs1CorrMaxCols {
				b.Corrs = computeVCS1Correlations(b.Cols, rowCount)
			}
			if encoded, err := b.AppendInto(nil); err == nil {
				if err := storeio.OpenVCS1Into(encoded, &vcs1View); err == nil {
					vcs1Raw = encoded
					hasVCS1 = true
				}
			}
		}
	}

	stats := &TableStats{
		RowCount:        rowCount,
		UpdatedUnixNano: time.Now().UnixNano(),
	}
	if len(cols) > 0 {
		stats.Columns = make([]ColumnStats, len(cols))
		var vcs1ViewIdxBuf [maxAnalyzedColumns]int32
		vcs1ViewIdx := vcs1ViewIdxBuf[:vcs1Count]
		for i := range vcs1ViewIdx {
			vcs1ViewIdx[i] = -1
		}
		if hasVCS1 {
			for i := 0; i < vcs1View.ColCount; i++ {
				cv := vcs1View.ColumnAt(i)
				if int(cv.ColID) < len(vcs1ViewIdx) {
					vcs1ViewIdx[cv.ColID] = int32(i)
				}
			}
		}
		for i := range cols {
			acc := &cols[i]
			var distinct uint64
			if cid := vcs1ColIDs[i]; hasVCS1 && cid >= 0 && int(cid) < len(vcs1ViewIdx) && vcs1ViewIdx[cid] >= 0 {
				distinct = vcs1View.ColumnAt(int(vcs1ViewIdx[cid])).NDV
			} else if !acc.vcs1Invalid {
				distinct = clampHLL(acc.vcs1Spec.HLL.Estimate(), acc.nonNullCount)
			} else {
				distinct = clampHLL(acc.hll.Estimate(), acc.nonNullCount)
			}
			cs := ColumnStats{
				Name:             acc.name,
				NullCount:        acc.nullCount,
				NonNullCount:     acc.nonNullCount,
				DistinctEstimate: distinct,
			}
			if acc.hasMinMax {
				cs.MinJSON = acc.minVal.jsonString()
				cs.MaxJSON = acc.maxVal.jsonString()
			}
			stats.Columns[i] = cs
		}
	}
	return stats, vcs1Raw, nil
}

func (meta *tableMeta) schemaFieldVCS1Kind(name string) storeio.VCS1Kind {
	if meta == nil || meta.Schema == nil {
		return storeio.VCS1KindString
	}
	target := "/" + name
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.Path != target {
			continue
		}
		var fold foldBuffer
		sqlType := fold.upper(strings.TrimSpace(f.SQLType))
		switch {
		case strings.HasPrefix(sqlType, "INT"), sqlType == "BIGINT", sqlType == "SMALLINT", sqlType == "SERIAL", sqlType == "BIGSERIAL":
			return storeio.VCS1KindInt64
		case strings.HasPrefix(sqlType, "DOUBLE"), sqlType == "REAL", strings.HasPrefix(sqlType, "FLOAT"):
			return storeio.VCS1KindFloat64
		case sqlType == "BOOLEAN", sqlType == "BOOL":
			return storeio.VCS1KindBool
		default:
			return storeio.VCS1KindString
		}
	}
	return storeio.VCS1KindString
}

// computeVCS1Correlations computes pairwise Pearson correlation (for numeric/bool
// columns) and functional dependency strength over a bounded sample of columns
// that have zero NULLs (so Values[r] aligns row-for-row without extra bitmaps).
func computeVCS1Correlations(cols []storeio.VCS1ColSpec, rowCount uint64) []storeio.VCS1CorrEntry {
	if rowCount < 2 || len(cols) < 2 {
		return nil
	}
	stride := uint64(1)
	if rowCount > vcs1CorrSampleCap {
		stride = rowCount / vcs1CorrSampleCap
		if stride < 1 {
			stride = 1
		}
	}
	var out []storeio.VCS1CorrEntry
	seenA := newUint64Set(256)
	seenB := newUint64Set(256)
	seenPair := newPairUint64Set(512)

	for i := 0; i < len(cols); i++ {
		ca := &cols[i]
		if ca.NullCount != 0 || uint64(len(ca.Values)) != rowCount {
			continue
		}
		for j := i + 1; j < len(cols); j++ {
			cb := &cols[j]
			if cb.NullCount != 0 || uint64(len(cb.Values)) != rowCount {
				continue
			}
			seenA.reset()
			seenB.reset()
			seenPair.reset()
			keysA := ca.Values
			if len(ca.MCVKeys) == len(ca.Values) {
				keysA = ca.MCVKeys
			}
			keysB := cb.Values
			if len(cb.MCVKeys) == len(cb.Values) {
				keysB = cb.MCVKeys
			}
			numA := ca.Kind != storeio.VCS1KindString
			numB := cb.Kind != storeio.VCS1KindString
			var sumX, sumY, sumXX, sumYY, sumXY float64
			var x0, y0 float64
			var n float64
			pairCapped := false
			for r := uint64(0); r < rowCount; r += stride {
				ka, kb := keysA[r], keysB[r]
				seenA.add(ka)
				seenB.add(kb)
				if !pairCapped {
					if seenPair.len() >= vcs1CorrPairHashCap {
						pairCapped = true
					} else {
						seenPair.add(ka, kb)
					}
				}
				if numA && numB {
					if n == 0 {
						x0 = vcs1NumericValue(ca.Kind, ca.Values[r])
						y0 = vcs1NumericValue(cb.Kind, cb.Values[r])
					}
					x := vcs1NumericValue(ca.Kind, ca.Values[r]) - x0
					y := vcs1NumericValue(cb.Kind, cb.Values[r]) - y0
					sumX += x
					sumY += y
					sumXX += x * x
					sumYY += y * y
					sumXY += x * y
				}
				n++
			}
			if n < 2 {
				continue
			}
			var corrMilli int16
			if numA && numB {
				dx := n*sumXX - sumX*sumX
				dy := n*sumYY - sumY*sumY
				if dx > 0 && dy > 0 {
					r := (n*sumXY - sumX*sumY) / math.Sqrt(dx*dy)
					if r > 1 {
						r = 1
					} else if r < -1 {
						r = -1
					}
					corrMilli = int16(math.Round(r * 1000))
				}
			}
			ndvA := uint64(seenA.len())
			ndvB := uint64(seenB.len())
			jointNDV := uint64(seenPair.len())
			if pairCapped {
				jointNDV = max(jointNDV, max(ndvA, ndvB))
			}
			var fdAB, fdBA uint16
			if jointNDV > 0 {
				fdAB = uint16(min(1000, uint64(math.Round(1000*float64(ndvA)/float64(jointNDV)))))
				fdBA = uint16(min(1000, uint64(math.Round(1000*float64(ndvB)/float64(jointNDV)))))
			}
			var flags uint16
			if corrMilli >= 300 || corrMilli <= -300 {
				flags |= storeio.VCS1CorrFlagVCD1
			}
			if fdAB >= 800 || fdBA >= 800 {
				flags |= storeio.VCS1CorrFlagVFD1
			}
			out = append(out, storeio.VCS1CorrEntry{
				ColA:      ca.ColID,
				ColB:      cb.ColID,
				CorrMilli: corrMilli,
				FDABMilli: fdAB,
				FDBAMilli: fdBA,
				Flags:     flags,
				JointNDV:  jointNDV,
			})
		}
	}
	return out
}

func vcs1NumericValue(kind storeio.VCS1Kind, orderKey uint64) float64 {
	switch kind {
	case storeio.VCS1KindInt64:
		return float64(int64(orderKey ^ (1 << 63)))
	case storeio.VCS1KindFloat64:
		var bits uint64
		if orderKey&(1<<63) != 0 {
			bits = orderKey ^ (1 << 63)
		} else {
			bits = ^orderKey
		}
		return math.Float64frombits(bits)
	case storeio.VCS1KindBool:
		return float64(orderKey)
	default:
		return 0
	}
}

func (c *conn) execAnalyze(
	ctx context.Context,
	analyze *sqlast.AnalyzeStmt,
) (sqldriver.Result, error) {
	var targetNames []string
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	if c.db.closed {
		c.db.mu.RUnlock()
		return nil, sqldriver.ErrBadConn
	}
	if analyze.Table != "" {
		if _, isView := c.db.catalog.Views.find(analyze.Table); isView {
			c.db.mu.RUnlock()
			return nil, &wrongObjectTypeError{
				operation: "ANALYZE",
				name:      analyze.Table,
				actual:    "view",
				expected:  "table",
				hint:      "ordinary views have no physical storage to analyze",
				pos:       analyze.Pos,
			}
		}
		t, ok := c.db.tables.find(analyze.Table)
		if !ok {
			c.db.mu.RUnlock()
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, analyze.Table)
		}
		if t.meta.isUnpopulatedMatView() {
			c.db.mu.RUnlock()
			return nil, fmt.Errorf(
				"%w: %q; run REFRESH MATERIALIZED VIEW before ANALYZE",
				ErrMaterializedViewNotPopulated, analyze.Table,
			)
		}
		if err := validateAnalyzeColumns(analyze.Table, t.meta, analyze.Columns); err != nil {
			c.db.mu.RUnlock()
			return nil, err
		}
		targetNames = []string{analyze.Table}
	} else {
		targetNames = make([]string, 0, c.db.tables.len())
		for name, t := range c.db.tables.all {
			if t == nil || t.meta.isUnpopulatedMatView() {
				continue
			}
			targetNames = append(targetNames, name)
		}
		sort.Strings(targetNames)
	}
	c.db.mu.RUnlock()

	type computedStats struct {
		name    string
		stats   *TableStats
		vcs1Raw []byte

		oldStats *TableStats
		applied  bool
	}
	computed := make([]computedStats, 0, len(targetNames))
	for _, name := range targetNames {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		t, ok := c.db.tables.find(name)
		if !ok || t == nil || t.meta.isUnpopulatedMatView() {
			c.db.mu.RUnlock()
			continue
		}
		metaCopy := t.meta.clone()
		var snapshot *durable.Snapshot
		var snapErr error
		if t.collection != nil {
			snapshot, snapErr = t.collection.Snapshot()
		}
		c.db.mu.RUnlock()
		if snapErr != nil {
			return nil, snapErr
		}
		stats, vcs1Raw, statsErr := computeTableStats(ctx, metaCopy, snapshot, analyze.Columns...)
		if snapshot != nil {
			if closeErr := snapshot.Close(); closeErr != nil && statsErr == nil {
				statsErr = closeErr
			}
		}
		if statsErr != nil {
			return nil, statsErr
		}
		if len(analyze.Columns) > 0 && metaCopy != nil && metaCopy.Stats != nil {
			stats = metaCopy.Stats.mergePartial(stats)
			// Drop stale full-table VCS1 blob on partial column ANALYZE.
			vcs1Raw = nil

		}
		computed = append(computed, computedStats{
			name:    name,
			stats:   stats,
			vcs1Raw: vcs1Raw,
		})
	}

	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := c.db.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if len(computed) == 0 {
		return result{}, nil
	}
	previousPending := c.db.catalogWritePending
	for i := range computed {
		entry := &computed[i]
		meta := c.db.catalog.Tables.get(entry.name)
		if meta == nil {
			continue
		}
		entry.oldStats = meta.Stats
		entry.applied = true
		meta.Stats = entry.stats
	}
	published, persistErr := c.db.persistCatalogLocked()
	if persistErr != nil && !published {
		for i := range computed {
			entry := &computed[i]
			if !entry.applied {
				continue
			}
			if meta := c.db.catalog.Tables.get(entry.name); meta != nil {
				meta.Stats = entry.oldStats
			}
		}
		c.db.catalogWritePending = previousPending
		return nil, persistErr
	}
	if persistErr != nil {
		return nil, persistErr
	}
	for i := range computed {
		entry := &computed[i]
		if !entry.applied {
			continue
		}
		c.db.storeVCS1Stats(entry.name, entry.stats, entry.vcs1Raw)
	}
	return result{}, nil
}

func (existing *TableStats) mergePartial(updated *TableStats) *TableStats {
	if existing == nil || len(existing.Columns) == 0 {
		return updated
	}
	var index bytemap.Table[uint32]
	index.Reserve(len(existing.Columns) + len(updated.Columns))
	mergedCols := make([]ColumnStats, 0, len(existing.Columns)+len(updated.Columns))
	for _, cols := range [...][]ColumnStats{existing.Columns, updated.Columns} {
		for _, c := range cols {
			if idx, ok := index.GetString(c.Name); ok {
				mergedCols[idx] = c
				continue
			}
			index.PutString(c.Name, uint32(len(mergedCols)))
			mergedCols = append(mergedCols, c)
		}
	}
	sort.Slice(mergedCols, func(i, j int) bool {
		return mergedCols[i].Name < mergedCols[j].Name
	})
	return &TableStats{
		RowCount:        updated.RowCount,
		UpdatedUnixNano: updated.UpdatedUnixNano,
		Columns:         mergedCols,
	}
}

// TableStats returns a snapshot copy of the persisted ANALYZE statistics for
// the named table or materialized view. It returns (nil, nil) if ANALYZE has
// not yet been run on that relation.
func (s *Session) TableStats(ctx context.Context, name string) (*TableStats, error) {
	if err := s.live(); err != nil {
		return nil, err
	}
	d := s.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, ErrDatabaseClosed
	}
	meta, ok := d.catalog.Tables.find(name)
	if !ok || meta == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	return meta.Stats.clone(), nil
}
