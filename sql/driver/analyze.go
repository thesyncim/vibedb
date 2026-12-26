package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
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

func getVCS1TableMap(db *database, create bool) *vcs1StatsTableMap {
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

func storeVCS1Stats(db *database, table string, st *TableStats, raw []byte, _ []string) {
	if db == nil || st == nil {
		return
	}
	if len(raw) == 0 {
		deleteVCS1Stats(db, table)
		return
	}
	m := getVCS1TableMap(db, true)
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

func deleteVCS1Stats(db *database, table string) {
	m := getVCS1TableMap(db, false)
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

func loadVCS1Stats(db *database, table string, st *TableStats) (vcs1StatsEntry, bool) {
	if db == nil || st == nil {
		return vcs1StatsEntry{}, false
	}
	m := getVCS1TableMap(db, false)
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
	meta, ok := d.catalog.Tables[name]
	if !ok || meta == nil {
		return storeio.VCS1StatsView{}, false, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	entry, ok := loadVCS1Stats(d, name, meta.Stats)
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

type scalarKind uint8

const (
	scalarNone scalarKind = iota
	scalarBool
	scalarNumber
	scalarString
)

type scalarBound struct {
	kind   scalarKind
	boolV  bool
	intV   int64
	isInt  bool
	floatV float64
	raw    []byte
}

func parseScalarBound(raw []byte, jsonKind byte) (scalarBound, bool) {
	if len(raw) == 0 || len(raw) > maxStatScalarBytes {
		return scalarBound{}, false
	}
	switch jsonKind {
	case 't':
		return scalarBound{kind: scalarBool, boolV: true, raw: raw}, true
	case 'f':
		return scalarBound{kind: scalarBool, boolV: false, raw: raw}, true
	case 'n':
		if iv, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
			return scalarBound{kind: scalarNumber, intV: iv, isInt: true, floatV: float64(iv), raw: raw}, true
		}
		if fv, err := strconv.ParseFloat(string(raw), 64); err == nil && !math.IsNaN(fv) {
			return scalarBound{kind: scalarNumber, floatV: fv, raw: raw}, true
		}
		return scalarBound{}, false
	case '"':
		return scalarBound{kind: scalarString, raw: raw}, true
	default:
		return scalarBound{}, false
	}
}

func compareScalarBound(a, b scalarBound) int {
	if a.kind != b.kind {
		if a.kind < b.kind {
			return -1
		}
		return 1
	}
	switch a.kind {
	case scalarBool:
		if a.boolV == b.boolV {
			return 0
		}
		if !a.boolV && b.boolV {
			return -1
		}
		return 1
	case scalarNumber:
		if a.isInt && b.isInt {
			if a.intV < b.intV {
				return -1
			}
			if a.intV > b.intV {
				return 1
			}
			return 0
		}
		if a.floatV < b.floatV {
			return -1
		}
		if a.floatV > b.floatV {
			return 1
		}
		return 0
	case scalarString:
		return compareJSONStrings(a.raw, b.raw)
	default:
		return 0
	}
}

func compareJSONStrings(a, b []byte) int {
	// Fast path: neither JSON string contains an escape sequence.
	if len(a) >= 2 && len(b) >= 2 && bytes.IndexByte(a, '\\') < 0 && bytes.IndexByte(b, '\\') < 0 {
		return bytes.Compare(a[1:len(a)-1], b[1:len(b)-1])
	}
	var ua, ub string
	if errA := vibejson.Unmarshal(a, &ua); errA == nil {
		if errB := vibejson.Unmarshal(b, &ub); errB == nil {
			return strings.Compare(ua, ub)
		}
	}
	return bytes.Compare(a, b)
}

func unquoteJSONString(raw []byte) (string, bool) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return "", false
	}
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return string(inner), true
	}
	var s string
	if err := vibejson.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func formatJSONString(s string) string {
	clean := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == '"' || c == '\\' || c >= 0x7f {
			clean = false
			break
		}
	}
	if clean {
		buf := make([]byte, len(s)+2)
		buf[0] = '"'
		copy(buf[1:], s)
		buf[len(s)+1] = '"'
		return string(buf)
	}
	b, err := vibejson.Marshal(&s)
	if err != nil {
		return strconv.Quote(s)
	}
	return string(b)
}

func clampHLL(est, nonNull uint64) uint64 {
	if nonNull == 0 {
		return 0
	}
	if est < 1 {
		return 1
	}
	if est > nonNull {
		return nonNull
	}
	return est
}

// colStatsAccumulator tracks both legacy ColumnStats fields and full VCS1
// column inputs (VCS1HLL with 1,024 registers, exact NDV <= 64, equi-depth
// histograms, MCVs, and avgWidth).
type colStatsAccumulator struct {
	name         string
	nullCount    uint64
	nonNullCount uint64
	hll          storeio.VCS1HLL
	hasMinMax    bool
	minVal       scalarBound
	maxVal       scalarBound

	// VCS1 typed observation state. Disabled when a column mixes incompatible
	// JSON types or contains objects/arrays.
	vcs1Kind    storeio.VCS1Kind
	vcs1Invalid bool
	vcs1Spec    storeio.VCS1ColSpec
	// Numeric tracking for Pearson correlation (bounded to vcs1CorrSampleCap).
	sampleFull bool
}

func (c *colStatsAccumulator) observeValue(raw []byte, kind byte, rowIdx uint64) {
	if kind == '0' { // JSON null
		c.nullCount++
		if !c.vcs1Invalid {
			c.vcs1Spec.AddNull()
		}
		return
	}
	c.nonNullCount++
	bound, ok := parseScalarBound(raw, kind)
	if ok {
		if !c.hasMinMax {
			minCopy := bound
			minCopy.raw = append(c.minVal.raw[:0], bound.raw...)
			maxCopy := bound
			maxCopy.raw = append(c.maxVal.raw[:0], bound.raw...)
			c.minVal = minCopy
			c.maxVal = maxCopy
			c.hasMinMax = true
		} else {
			if compareScalarBound(bound, c.minVal) < 0 {
				rawBuf := append(c.minVal.raw[:0], bound.raw...)
				c.minVal = bound
				c.minVal.raw = rawBuf
			}
			if compareScalarBound(bound, c.maxVal) > 0 {
				rawBuf := append(c.maxVal.raw[:0], bound.raw...)
				c.maxVal = bound
				c.maxVal.raw = rawBuf
			}
		}
	}

	// Track VCS1 typed stats and VCS1HLL.
	hllRecorded := false
	if !c.vcs1Invalid {
		if rowIdx >= vcs1FullSampleCap {
			c.sampleFull = true
		}
		switch kind {
		case 't', 'f':
			b := kind == 't'
			if c.vcs1Kind == 0 {
				c.vcs1Kind = storeio.VCS1KindBool
				c.vcs1Spec.Kind = storeio.VCS1KindBool
			} else if c.vcs1Kind != storeio.VCS1KindBool {
				c.vcs1Invalid = true
			}
			if !c.vcs1Invalid {
				if !c.sampleFull {
					c.vcs1Spec.AddBool(b)
				} else {
					c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyBool(b))
				}
				hllRecorded = true
			}
		case 'n':
			if !ok {
				c.vcs1Invalid = true
			} else if bound.isInt {
				if c.vcs1Kind == 0 {
					c.vcs1Kind = storeio.VCS1KindInt64
					c.vcs1Spec.Kind = storeio.VCS1KindInt64
				} else if c.vcs1Kind == storeio.VCS1KindFloat64 {
					bound.isInt = false
					bound.floatV = float64(bound.intV)
				} else if c.vcs1Kind != storeio.VCS1KindInt64 {
					c.vcs1Invalid = true
				}
				if !c.vcs1Invalid {
					if c.vcs1Kind == storeio.VCS1KindInt64 {
						if !c.sampleFull {
							c.vcs1Spec.AddInt64(bound.intV)
						} else {
							c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyInt64(bound.intV))
						}
					} else {
						if !c.sampleFull {
							c.vcs1Spec.AddFloat64(bound.floatV)
						} else {
							c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(bound.floatV))
						}
					}
					hllRecorded = true
				}
			} else {
				if c.vcs1Kind == 0 {
					c.vcs1Kind = storeio.VCS1KindFloat64
					c.vcs1Spec.Kind = storeio.VCS1KindFloat64
				} else if c.vcs1Kind == storeio.VCS1KindInt64 {
					c.promoteIntToFloat()
				} else if c.vcs1Kind != storeio.VCS1KindFloat64 {
					c.vcs1Invalid = true
				}
				if !c.vcs1Invalid {
					if !c.sampleFull {
						c.vcs1Spec.AddFloat64(bound.floatV)
					} else {
						c.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(bound.floatV))
					}
					hllRecorded = true
				}
			}
		case '"':
			if c.vcs1Kind == 0 {
				c.vcs1Kind = storeio.VCS1KindString
				c.vcs1Spec.Kind = storeio.VCS1KindString
			} else if c.vcs1Kind != storeio.VCS1KindString {
				c.vcs1Invalid = true
			}
			if !c.vcs1Invalid {
				s, sOK := unquoteJSONString(raw)
				if !sOK {
					c.vcs1Invalid = true
				} else {
					if !c.sampleFull {
						c.vcs1Spec.AddString(s)
					} else {
						hk := storeio.VCS1HashString(s)
						c.vcs1Spec.HLL.AddHash(vcs1Mix64(hk))
					}
					hllRecorded = true
				}
			}
		default:
			c.vcs1Invalid = true
		}
	}
	if !hllRecorded {
		c.hll.AddHash(vcs1Mix64(storeio.VCS1HashString(string(raw))))
	}
}

func (c *colStatsAccumulator) promoteIntToFloat() {
	c.vcs1Kind = storeio.VCS1KindFloat64
	c.vcs1Spec.Kind = storeio.VCS1KindFloat64
	c.vcs1Spec.HLL.Reset()
	for i, k := range c.vcs1Spec.Values {
		iv := int64(k ^ (1 << 63))
		fk := storeio.VCS1OrderKeyFloat64(float64(iv))
		c.vcs1Spec.Values[i] = fk
		c.vcs1Spec.HLL.AddUint64(fk)
	}
}

func vcs1Mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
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

// computeTableStats computes table and column statistics plus a unified
// CRC32C-verified VCS1 binary blob. Callers with a snapshot-matching
// TableVRS1Index should use computeTableStatsWithVRS1 for the zero-JSON fast path.
func computeTableStats(
	ctx context.Context,
	meta *tableMeta,
	snapshot *durable.Snapshot,
	selectedColumns ...string,
) (*TableStats, error) {
	stats, _, _, err := computeTableStatsFull(ctx, meta, snapshot, nil, selectedColumns...)
	return stats, err
}

func computeTableStatsWithVRS1(
	ctx context.Context,
	meta *tableMeta,
	snapshot *durable.Snapshot,
	vrs1Idx *durable.TableVRS1Index,
	selectedColumns ...string,
) (*TableStats, []byte, []string, error) {
	return computeTableStatsFull(ctx, meta, snapshot, vrs1Idx, selectedColumns...)
}

func computeTableStatsFull(
	ctx context.Context,
	meta *tableMeta,
	snapshot *durable.Snapshot,
	vrs1Idx *durable.TableVRS1Index,
	selectedColumns ...string,
) (*TableStats, []byte, []string, error) {
	// Zero-JSON fast path when a snapshot-matching TableVRS1Index is attached.
	if vrs1Idx != nil && meta != nil {
		if stats, raw, colNames, ok, err := computeTableStatsFromVRS1(ctx, meta, vrs1Idx, selectedColumns...); err != nil {
			return nil, nil, nil, err
		} else if ok {
			return stats, raw, colNames, nil
		}
	}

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
			err = scanColumnarSnapshotDocs(snapshot, observeDoc)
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
			return nil, nil, nil, err
		}
	}

	// Sort columns alphabetically to match TableStats.Columns and assign VCS1 colIDs 0..N-1.
	sort.Slice(cols, func(i, j int) bool {
		return cols[i].name < cols[j].name
	})

	var vcs1Raw []byte
	var vcs1Names []string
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
		vcs1Names = make([]string, 0, len(cols))
		for i := range cols {
			acc := &cols[i]
			if acc.vcs1Invalid || acc.sampleFull {
				continue
			}
			if acc.vcs1Kind == 0 {
				if rowCount != 0 {
					continue
				}
				kind := schemaFieldVCS1Kind(meta, acc.name)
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
			vcs1Names = append(vcs1Names, acc.name)
		}
		if len(b.Cols) > 0 {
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
		vcs1ViewIdx := vcs1ViewIdxBuf[:len(vcs1Names)]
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
				cs.MinJSON = string(acc.minVal.raw)
				cs.MaxJSON = string(acc.maxVal.raw)
			}
			stats.Columns[i] = cs
		}
	}
	return stats, vcs1Raw, vcs1Names, nil
}

// computeTableStatsFromVRS1 computes full TableStats and a CRC32C-verified VCS1
// binary blob directly from a snapshot-matching TableVRS1Index with zero JSON
// parsing or document scanning.
func computeTableStatsFromVRS1(
	ctx context.Context,
	meta *tableMeta,
	idx *durable.TableVRS1Index,
	selectedColumns ...string,
) (*TableStats, []byte, []string, bool, error) {
	schema, _, colNames, ok := compileTableVRS1Schema(meta)
	if !ok || idx.Schema() == nil || len(colNames) != idx.Schema().ColumnCount() {
		return nil, nil, nil, false, nil
	}
	rowCount := uint64(idx.RowCount)
	nRows := idx.RowCount

	// Determine target columns in sorted order (matching TableStats.Columns).
	type targetCol struct {
		name string
		ord  int
		kind durable.TypedColumnKind
	}
	var targets []targetCol
	if len(selectedColumns) > 0 {
		var byName bytemap.Table[uint32]
		if len(colNames) > 16 {
			byName.Reserve(len(colNames))
			for i, nm := range colNames {
				byName.PutString(nm, uint32(i))
			}
		}
		var seenInline [2]uint64
		var seenWide []bool
		if len(colNames) > 128 {
			seenWide = make([]bool, len(colNames))
		}
		targets = make([]targetCol, 0, len(selectedColumns))
		for _, sel := range selectedColumns {
			ord := -1
			if len(colNames) <= 16 {
				for i, nm := range colNames {
					if nm == sel {
						ord = i
						break
					}
				}
			} else if idx, ok := byName.GetString(sel); ok {
				ord = int(idx)
			}
			if ord < 0 {
				return nil, nil, nil, false, nil
			}
			if seenWide != nil {
				if seenWide[ord] {
					continue
				}
				seenWide[ord] = true
			} else {
				bit := uint64(1) << (uint(ord) & 63)
				if seenInline[ord>>6]&bit != 0 {
					continue
				}
				seenInline[ord>>6] |= bit
			}
			k, err := schema.ColumnKind(ord)
			if err != nil {
				return nil, nil, nil, false, nil
			}
			targets = append(targets, targetCol{name: sel, ord: ord, kind: k})
		}
	} else {
		targets = make([]targetCol, 0, len(colNames))
		for i, nm := range colNames {
			k, err := schema.ColumnKind(i)
			if err != nil {
				return nil, nil, nil, false, nil
			}
			targets = append(targets, targetCol{name: nm, ord: i, kind: k})
		}
	}
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].name < targets[j].name
	})

	if err := contextCheckpoint(ctx); err != nil {
		return nil, nil, nil, false, err
	}

	fullSample := rowCount <= vcs1FullSampleCap
	var scratch storeio.VRT1StripeScratch
	var intBuf []int64
	var floatBuf []float64
	var boolBuf []bool
	var textBytes []byte
	var textSpans [][]byte
	var uuidBuf [][16]byte
	var nullBuf []byte
	if nRows > 0 {
		nullBuf = make([]byte, (nRows+7)/8)
	}

	colStats := make([]ColumnStats, len(targets))
	vcs1Names := make([]string, 0, len(targets))
	var builder storeio.VCS1Builder
	builder.Reset(idx.Identity.Generation, rowCount)

	for ti, tc := range targets {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, nil, nil, false, err
		}
		var spec storeio.VCS1ColSpec
		var nullCount, nonNullCount uint64
		var hasMinMax bool
		var minJSON, maxJSON string
		var colKind storeio.VCS1Kind

		switch tc.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			colKind = storeio.VCS1KindInt64
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				intBuf, nullBuf, err = idx.ProjectInt64ColumnInto(intBuf[:0], nullBuf[:0], tc.ord)
				if err != nil {
					return nil, nil, nil, false, err
				}
				var minV, maxV int64
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := intBuf[r]
					nonNullCount++
					if fullSample {
						spec.AddInt64(v)
					} else {
						spec.HLL.AddUint64(storeio.VCS1OrderKeyInt64(v))
					}
					if !hasMinMax {
						minV, maxV, hasMinMax = v, v, true
					} else {
						if v < minV {
							minV = v
						}
						if v > maxV {
							maxV = v
						}
					}
				}
				if hasMinMax {
					minJSON = strconv.FormatInt(minV, 10)
					maxJSON = strconv.FormatInt(maxV, 10)
				}
			}
		case durable.TypedColFloat64:
			colKind = storeio.VCS1KindFloat64
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				floatBuf, nullBuf, err = idx.ProjectFloat64ColumnInto(floatBuf[:0], nullBuf[:0], tc.ord, &scratch)
				if err != nil {
					return nil, nil, nil, false, err
				}
				var minV, maxV float64
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := floatBuf[r]
					if math.IsNaN(v) {
						nonNullCount++
						spec.AddFloat64(0)
						continue
					}
					nonNullCount++
					if fullSample {
						spec.AddFloat64(v)
					} else {
						spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(v))
					}
					if !hasMinMax {
						minV, maxV, hasMinMax = v, v, true
					} else {
						if v < minV {
							minV = v
						}
						if v > maxV {
							maxV = v
						}
					}
				}
				if hasMinMax {
					minJSON = strconv.FormatFloat(minV, 'g', -1, 64)
					maxJSON = strconv.FormatFloat(maxV, 'g', -1, 64)
				}
			}
		case durable.TypedColBool:
			colKind = storeio.VCS1KindBool
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				boolBuf, nullBuf, err = idx.ProjectBoolColumnInto(boolBuf[:0], nullBuf[:0], tc.ord)
				if err != nil {
					return nil, nil, nil, false, err
				}
				var minV, maxV bool
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := boolBuf[r]
					nonNullCount++
					if fullSample {
						spec.AddBool(v)
					} else {
						spec.HLL.AddUint64(storeio.VCS1OrderKeyBool(v))
					}
					if !hasMinMax {
						minV, maxV, hasMinMax = v, v, true
					} else {
						if !v {
							minV = false
						}
						if v {
							maxV = true
						}
					}
				}
				if hasMinMax {
					if minV {
						minJSON = "true"
					} else {
						minJSON = "false"
					}
					if maxV {
						maxJSON = "true"
					} else {
						maxJSON = "false"
					}
				}
			}
		case durable.TypedColText:
			colKind = storeio.VCS1KindString
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				textBytes, textSpans, nullBuf, err = idx.ProjectTextColumnInto(textBytes[:0], textSpans[:0], nullBuf[:0], tc.ord, &scratch)
				if err != nil {
					return nil, nil, nil, false, err
				}
				var minB, maxB []byte
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					v := textSpans[r]
					nonNullCount++
					if fullSample {
						spec.AddString(string(v))
					} else {
						hk := storeio.VCS1HashString(string(v))
						spec.HLL.AddHash(vcs1Mix64(hk))
					}
					if !hasMinMax {
						minB = append(minB[:0], v...)
						maxB = append(maxB[:0], v...)
						hasMinMax = true
					} else {
						if bytes.Compare(v, minB) < 0 {
							minB = append(minB[:0], v...)
						}
						if bytes.Compare(v, maxB) > 0 {
							maxB = append(maxB[:0], v...)
						}
					}
				}
				if hasMinMax {
					minJSON = formatJSONString(string(minB))
					maxJSON = formatJSONString(string(maxB))
				}
			}
		case durable.TypedColUUID:
			colKind = storeio.VCS1KindString
			spec.Reset(uint32(ti), colKind)
			if nRows > 0 {
				var err error
				uuidBuf, nullBuf, err = idx.ProjectUUIDColumnInto(uuidBuf[:0], nullBuf[:0], tc.ord)
				if err != nil {
					return nil, nil, nil, false, err
				}
				var minU, maxU [16]byte
				for r := 0; r < nRows; r++ {
					if len(nullBuf) > 0 && (nullBuf[r>>3]&(1<<(uint(r)&7))) != 0 {
						nullCount++
						spec.AddNull()
						continue
					}
					u := uuidBuf[r]
					s := formatUUIDBytes(u)
					nonNullCount++
					if fullSample {
						spec.AddString(s)
					} else {
						hk := storeio.VCS1HashString(s)
						spec.HLL.AddHash(vcs1Mix64(hk))
					}
					if !hasMinMax {
						minU, maxU, hasMinMax = u, u, true
					} else {
						if bytes.Compare(u[:], minU[:]) < 0 {
							minU = u
						}
						if bytes.Compare(u[:], maxU[:]) > 0 {
							maxU = u
						}
					}
				}
				if hasMinMax {
					minJSON = formatJSONString(formatUUIDBytes(minU))
					maxJSON = formatJSONString(formatUUIDBytes(maxU))
				}
			}
		default:
			return nil, nil, nil, false, nil
		}

		cs := ColumnStats{
			Name:             tc.name,
			NullCount:        nullCount,
			NonNullCount:     nonNullCount,
			DistinctEstimate: clampHLL(spec.HLL.Estimate(), nonNullCount),
			MinJSON:          minJSON,
			MaxJSON:          maxJSON,
		}
		colStats[ti] = cs
		if fullSample {
			builder.Cols = append(builder.Cols, spec)
			vcs1Names = append(vcs1Names, tc.name)
		}
	}

	var vcs1Raw []byte
	if fullSample && len(builder.Cols) > 0 {
		if rowCount > 1 && len(builder.Cols) <= vcs1CorrMaxCols {
			builder.Corrs = computeVCS1Correlations(builder.Cols, rowCount)
		}
		encoded, err := builder.AppendInto(nil)
		if err != nil {
			return nil, nil, nil, false, err
		}
		var view storeio.VCS1StatsView
		if err := storeio.OpenVCS1Into(encoded, &view); err != nil {
			return nil, nil, nil, false, err
		}
		vcs1Raw = encoded
		for i := 0; i < view.ColCount; i++ {
			cv := view.ColumnAt(i)
			if int(cv.ColID) < len(colStats) {
				colStats[cv.ColID].DistinctEstimate = cv.NDV
			}
		}
	}

	stats := &TableStats{
		RowCount:        rowCount,
		UpdatedUnixNano: time.Now().UnixNano(),
		Columns:         colStats,
	}
	return stats, vcs1Raw, vcs1Names, true, nil
}

func formatUUIDBytes(u [16]byte) string {
	const hex = "0123456789abcdef"
	var buf [36]byte
	buf[8], buf[13], buf[18], buf[23] = '-', '-', '-', '-'
	dst := 0
	for i, b := range u {
		if dst == 8 || dst == 13 || dst == 18 || dst == 23 {
			dst++
		}
		buf[dst] = hex[b>>4]
		buf[dst+1] = hex[b&0x0f]
		dst += 2
		_ = i
	}
	return string(buf[:])
}

func schemaFieldVCS1Kind(meta *tableMeta, name string) storeio.VCS1Kind {
	if meta == nil || meta.Schema == nil {
		return storeio.VCS1KindString
	}
	target := "/" + name
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.Path != target {
			continue
		}
		sqlType := strings.ToUpper(strings.TrimSpace(f.SQLType))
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
	seenA := make(map[uint64]struct{}, 256)
	seenB := make(map[uint64]struct{}, 256)
	seenPair := make(map[[2]uint64]struct{}, 512)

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
			clear(seenA)
			clear(seenB)
			clear(seenPair)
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
				seenA[ka] = struct{}{}
				seenB[kb] = struct{}{}
				if !pairCapped {
					if len(seenPair) >= vcs1CorrPairHashCap {
						pairCapped = true
					} else {
						seenPair[[2]uint64{ka, kb}] = struct{}{}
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
			ndvA := uint64(len(seenA))
			ndvB := uint64(len(seenB))
			jointNDV := uint64(len(seenPair))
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

// scanTopLevelJSONObject walks a validated JSON object's top-level key/value
// pairs in a single linear pass with zero heap allocations.
// kind is: '0' (null), 't' (true), 'f' (false), 'n' (number), '"' (string),
// '{' (object), '[' (array).
func scanTopLevelJSONObject(doc []byte, visit func(key, rawVal []byte, kind byte)) {
	n := len(doc)
	i := skipJSONSpace(doc, 0)
	if i >= n || doc[i] != '{' {
		return
	}
	i = skipJSONSpace(doc, i+1)
	if i >= n || doc[i] == '}' {
		return
	}
	for i < n {
		if doc[i] != '"' {
			return
		}
		keyStart := i + 1
		keyEnd := skipJSONString(doc, i)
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
		i = skipJSONSpace(doc, keyEnd)
		if i >= n || doc[i] != ':' {
			return
		}
		i = skipJSONSpace(doc, i+1)
		if i >= n {
			return
		}
		valStart := i
		valEnd, kind := skipJSONValue(doc, i)
		if valEnd <= valStart || valEnd > n {
			return
		}
		visit(keyBytes, doc[valStart:valEnd], kind)
		i = skipJSONSpace(doc, valEnd)
		if i >= n {
			return
		}
		if doc[i] == ',' {
			i = skipJSONSpace(doc, i+1)
			continue
		}
		if doc[i] == '}' {
			return
		}
		return
	}
}

func skipJSONSpace(b []byte, i int) int {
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

// skipJSONString starts at the opening '"' and returns the index just past the
// closing '"'.
func skipJSONString(b []byte, i int) int {
	i++ // skip opening '"'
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

func skipJSONValue(b []byte, i int) (int, byte) {
	if i >= len(b) {
		return i, 0
	}
	switch b[i] {
	case '"':
		return skipJSONString(b, i), '"'
	case '{', '[':
		kind := b[i]
		depth := 1
		i++
		for i < len(b) && depth > 0 {
			switch b[i] {
			case '"':
				i = skipJSONString(b, i)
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
		// Number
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
		if _, isView := c.db.catalog.Views[analyze.Table]; isView {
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
		t, ok := c.db.tables[analyze.Table]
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
		targetNames = make([]string, 0, len(c.db.tables))
		for name, t := range c.db.tables {
			if t == nil || t.meta.isUnpopulatedMatView() {
				continue
			}
			targetNames = append(targetNames, name)
		}
		sort.Strings(targetNames)
	}
	c.db.mu.RUnlock()

	type computedStats struct {
		name     string
		stats    *TableStats
		vcs1Raw  []byte
		vcs1Cols []string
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
		t, ok := c.db.tables[name]
		if !ok || t == nil || t.meta.isUnpopulatedMatView() {
			c.db.mu.RUnlock()
			continue
		}
		metaCopy := cloneTableMeta(t.meta)
		var snapshot *durable.Snapshot
		var vrs1Idx *durable.TableVRS1Index
		var snapErr error
		if t.collection != nil {
			snapshot, snapErr = t.collection.Snapshot()
			if snapErr == nil && snapshot != nil {
				vrs1Idx = t.collection.AttachedVRS1ForSnapshot(snapshot)
			}
		}
		c.db.mu.RUnlock()
		if snapErr != nil {
			return nil, snapErr
		}
		stats, vcs1Raw, vcs1Cols, statsErr := computeTableStatsWithVRS1(ctx, metaCopy, snapshot, vrs1Idx, analyze.Columns...)
		if snapshot != nil {
			if closeErr := snapshot.Close(); closeErr != nil && statsErr == nil {
				statsErr = closeErr
			}
		}
		if statsErr != nil {
			return nil, statsErr
		}
		if len(analyze.Columns) > 0 && metaCopy != nil && metaCopy.Stats != nil {
			stats = mergePartialEmbeddedTableStats(metaCopy.Stats, stats)
			// Drop stale full-table VCS1 blob on partial column ANALYZE.
			vcs1Raw = nil
			vcs1Cols = nil
		}
		computed = append(computed, computedStats{
			name:     name,
			stats:    stats,
			vcs1Raw:  vcs1Raw,
			vcs1Cols: vcs1Cols,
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
		meta := c.db.catalog.Tables[entry.name]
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
			if meta := c.db.catalog.Tables[entry.name]; meta != nil {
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
		storeVCS1Stats(c.db, entry.name, entry.stats, entry.vcs1Raw, entry.vcs1Cols)
	}
	return result{}, nil
}

func mergePartialEmbeddedTableStats(existing, updated *TableStats) *TableStats {
	if existing == nil || len(existing.Columns) == 0 {
		return updated
	}
	var index bytemap.Table[uint32]
	index.Reserve(len(existing.Columns) + len(updated.Columns))
	mergedCols := make([]ColumnStats, 0, len(existing.Columns)+len(updated.Columns))
	for _, c := range existing.Columns {
		if idx, ok := index.GetString(c.Name); ok {
			mergedCols[idx] = c
			continue
		}
		index.PutString(c.Name, uint32(len(mergedCols)))
		mergedCols = append(mergedCols, c)
	}
	for _, c := range updated.Columns {
		if idx, ok := index.GetString(c.Name); ok {
			mergedCols[idx] = c
			continue
		}
		index.PutString(c.Name, uint32(len(mergedCols)))
		mergedCols = append(mergedCols, c)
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
	meta, ok := d.catalog.Tables[name]
	if !ok || meta == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	return cloneTableStats(meta.Stats), nil
}
