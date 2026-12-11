package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/keyhash"
)

const (
	hllPrecision       = 7
	hllRegisters       = 1 << hllPrecision // 128 bytes fixed-size register array
	hllAlpha128        = 0.7213 / (1.0 + 1.079/float64(hllRegisters))
	maxAnalyzedColumns = 128
	maxStatScalarBytes = 1024
)

// hll128 is a GC-invisible 128-byte HyperLogLog register array for O(1)-memory
// cardinality estimation per column.
type hll128 struct {
	regs [hllRegisters]uint8
}

func (h *hll128) add(val []byte) {
	hash := hllHash64(val)
	idx := hash >> (64 - hllPrecision)
	w := hash << hllPrecision
	var rho uint8
	if w == 0 {
		rho = 64 - hllPrecision + 1
	} else {
		rho = uint8(bits.LeadingZeros64(w)) + 1
	}
	if rho > h.regs[idx] {
		h.regs[idx] = rho
	}
}

func (h *hll128) estimate(nonNull uint64) uint64 {
	if nonNull == 0 {
		return 0
	}
	sum := 0.0
	zeros := 0
	for i := range h.regs {
		r := h.regs[i]
		if r == 0 {
			zeros++
		}
		sum += math.Ldexp(1.0, -int(r))
	}
	est := hllAlpha128 * float64(hllRegisters) * float64(hllRegisters) / sum
	if est <= 2.5*float64(hllRegisters) && zeros > 0 {
		est = float64(hllRegisters) * math.Log(float64(hllRegisters)/float64(zeros))
	}
	rounded := uint64(math.Round(est))
	if rounded < 1 {
		rounded = 1
	}
	if rounded > nonNull {
		rounded = nonNull
	}
	return rounded
}

func hllHash64(b []byte) uint64 {
	h1 := uint64(keyhash.Bytes(b))
	extra := uint64(len(b))
	if len(b) > 0 {
		extra = (extra << 8) | uint64(b[0])
		extra = (extra << 8) | uint64(b[len(b)-1])
		extra = (extra << 8) | uint64(b[len(b)>>1])
	}
	h2 := uint64(keyhash.Word(extra, 8))
	x := (h1 << 32) | h2
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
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

type colStatsAccumulator struct {
	name         string
	nullCount    uint64
	nonNullCount uint64
	hll          hll128
	hasMinMax    bool
	minVal       scalarBound
	maxVal       scalarBound
}

func (c *colStatsAccumulator) observeValue(raw []byte, kind byte) {
	if kind == '0' { // JSON null
		c.nullCount++
		return
	}
	c.nonNullCount++
	c.hll.add(raw)
	bound, ok := parseScalarBound(raw, kind)
	if !ok {
		return
	}
	if !c.hasMinMax {
		minCopy := bound
		minCopy.raw = append(c.minVal.raw[:0], bound.raw...)
		maxCopy := bound
		maxCopy.raw = append(c.maxVal.raw[:0], bound.raw...)
		c.minVal = minCopy
		c.maxVal = maxCopy
		c.hasMinMax = true
		return
	}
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

func validateAnalyzeColumns(table string, meta *tableMeta, cols []string) error {
	if len(cols) == 0 || meta == nil {
		return nil
	}
	declared := make(map[string]struct{})
	if meta.Schema != nil {
		for i := range meta.Schema.Fields {
			p := meta.Schema.Fields[i].Path
			if len(p) > 1 && p[0] == '/' && strings.IndexByte(p[1:], '/') < 0 {
				declared[p[1:]] = struct{}{}
			}
		}
	}
	if meta.MaterializedView != nil {
		for _, out := range meta.MaterializedView.Outputs {
			declared[out] = struct{}{}
		}
	}
	if len(declared) == 0 {
		return nil
	}
	for _, col := range cols {
		if _, ok := declared[col]; !ok {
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
) (*TableStats, error) {
	var cols []colStatsAccumulator
	colIndex := make(map[string]int, 16)
	restrictCols := len(selectedColumns) > 0

	addCol := func(name string, priorRows uint64) int {
		if idx, ok := colIndex[name]; ok {
			return idx
		}
		if len(cols) >= maxAnalyzedColumns {
			return -1
		}
		owned := strings.Clone(name)
		idx := len(cols)
		cols = append(cols, colStatsAccumulator{
			name:      owned,
			nullCount: priorRows,
		})
		colIndex[owned] = idx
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
				idx, ok := colIndex[string(key)]
				if !ok {
					if restrictCols {
						return
					}
					idx = addCol(string(key), rowCount)
					if idx < 0 {
						return
					}
				}
				seen[idx>>6] |= 1 << (uint(idx) & 63)
				cols[idx].observeValue(rawVal, kind)
			})
			// Count absent declared/discovered columns in this row as NULL.
			for i := range cols {
				if seen[i>>6]&(1<<(uint(i)&63)) == 0 {
					cols[i].nullCount++
				}
			}
			rowCount++
			return nil
		}
		var err error
		if meta != nil && meta.Columnar {
			err = scanColumnarSnapshotDocs(snapshot, observeDoc)
		} else {
			err = snapshot.RangeRaw(func(_, doc []byte) error {
				return observeDoc(doc)
			})
		}
		if err != nil {
			return nil, err
		}
	}

	stats := &TableStats{
		RowCount:        rowCount,
		UpdatedUnixNano: time.Now().UnixNano(),
	}
	if len(cols) > 0 {
		stats.Columns = make([]ColumnStats, len(cols))
		for i := range cols {
			acc := &cols[i]
			cs := ColumnStats{
				Name:             acc.name,
				NullCount:        acc.nullCount,
				NonNullCount:     acc.nonNullCount,
				DistinctEstimate: acc.hll.estimate(acc.nonNullCount),
			}
			if acc.hasMinMax {
				cs.MinJSON = string(acc.minVal.raw)
				cs.MaxJSON = string(acc.maxVal.raw)
			}
			stats.Columns[i] = cs
		}
		sort.Slice(stats.Columns, func(i, j int) bool {
			return stats.Columns[i].Name < stats.Columns[j].Name
		})
	}
	return stats, nil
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

	computed := make(map[string]*TableStats, len(targetNames))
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
		var snapErr error
		if t.collection != nil {
			snapshot, snapErr = t.collection.Snapshot()
		}
		c.db.mu.RUnlock()
		if snapErr != nil {
			return nil, snapErr
		}
		stats, statsErr := computeTableStats(ctx, metaCopy, snapshot, analyze.Columns...)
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
		}
		computed[name] = stats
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
	saved := make(map[string]*TableStats, len(computed))
	for name, stats := range computed {
		meta := c.db.catalog.Tables[name]
		if meta == nil {
			continue
		}
		saved[name] = meta.Stats
		meta.Stats = stats
	}
	published, persistErr := c.db.persistCatalogLocked()
	if persistErr != nil && !published {
		for name, oldStats := range saved {
			if meta := c.db.catalog.Tables[name]; meta != nil {
				meta.Stats = oldStats
			}
		}
		c.db.catalogWritePending = previousPending
		return nil, persistErr
	}
	if persistErr != nil {
		return nil, persistErr
	}
	return result{}, nil
}

func mergePartialEmbeddedTableStats(existing, updated *TableStats) *TableStats {
	if existing == nil || len(existing.Columns) == 0 {
		return updated
	}
	byName := make(map[string]ColumnStats, len(existing.Columns)+len(updated.Columns))
	for _, c := range existing.Columns {
		byName[c.Name] = c
	}
	for _, c := range updated.Columns {
		byName[c.Name] = c
	}
	mergedCols := make([]ColumnStats, 0, len(byName))
	for _, c := range byName {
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
