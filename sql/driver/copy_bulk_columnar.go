package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// CopyColumnKind identifies the physical slab layout for one bulk COPY column.
type CopyColumnKind uint8

const (
	CopyColumnInt64 CopyColumnKind = iota
	CopyColumnFloat64
	CopyColumnBool
	CopyColumnBytes
)

// CopyColumnBatch carries one column-major batch decoded directly from COPY
// TEXT, CSV, or BINARY wire streams without per-row []any boxing or AST work.
// Slices remain valid only during the synchronous WriteBatch call.
type CopyColumnBatch struct {
	Kind      CopyColumnKind
	Ints      []int64
	Floats    []float64
	Bools     []bool
	Data      []byte
	Offsets   []uint32
	Nulls     []uint64
	NullCount int
}

// IsNull reports whether row is NULL in c.
func (c *CopyColumnBatch) IsNull(row int) bool {
	return (c.Nulls[row>>6] & (uint64(1) << (uint(row) & 63))) != 0
}

// BytesAt returns the flat byte slice for non-null CopyColumnBytes row.
func (c *CopyColumnBatch) BytesAt(row int) []byte {
	return c.Data[c.Offsets[row]:c.Offsets[row+1]]
}

type copyBulkColMeta struct {
	inputIdx  int // index in caller's cols / CopyColumnBatch slice (-1 if omitted)
	jsonKey   string
	quotedKey string // pre-quoted `"name":` prefix for direct canonical JSON emit
	schemaTyp store.SchemaType
	typed     typedColumn
	nullable  bool
	isPK      bool
}

// CopyBulkWriter stages decoded column-major COPY batches directly into an
// active transaction's write overlay with zero []any boxing, zero SQL AST
// walking, and zero vibejson tape validation. Atomicity, duplicate-PK checks,
// and durability are enforced identically by the owning transaction.
type CopyBulkWriter struct {
	session *Session
	tx      *tx
	state   *txTable
	table   string
	limits  durable.Options
	now     time.Time

	cols      []copyBulkColMeta // sorted strictly ascending by jsonKey
	pkPos     int               // index into cols
	pkKind    CopyColumnKind
	pkTyped   typedColumn
	closed    bool
	checkDisk bool

	docBuf       []byte
	keyBuf       []byte
	valBuf       []byte
	numBuf       [64]byte
	prevKey      []byte
	minKey       []byte
	maxKey       []byte
	hasMaxKey    bool
	allAscending bool
	orderIdx     []int
	batchAsc     bool
	keyOffs      []uint32
	docOffs      []uint32
	keyArena     []byte
	docArena     []byte
	firstBatch   bool
	bytesAdded   uint64
	slab         *txCopyBulkSlab
	mem          *MemoryCopyBulkWriter
	wide         *wideColumnarCopyWriter
}

// BeginCopyBulk prepares a direct typed bulk COPY writer for table/cols inside
// the session's active transaction. It returns (nil, false, nil) when the table
// or transaction requires the general SQL INSERT path (triggers, checks,
// foreign keys, secondary indexes, composite PK, defaults on omitted columns,
// columnar storage, replication, serializable isolation, or unsupported types).
func (s *Session) BeginCopyBulk(ctx context.Context, tableName string, cols []string) (*CopyBulkWriter, bool, error) {
	if s == nil || s.conn == nil || len(cols) == 0 {
		return nil, false, nil
	}
	c := s.conn
	explicitTemp := false
	if rest, ok := strings.CutPrefix(tableName, "pg_temp."); ok {
		explicitTemp = true
		tableName = rest
	}
	if c.db == nil {
		if c.temps == nil || !c.temps.inTx || c.temps.txReadOnly {
			return nil, false, nil
		}
		tbl, _, _ := c.temps.lookup(tableName)
		if tbl == nil || !tbl.allowsColumnWrite() {
			return nil, false, nil
		}
		c.temps.beforeWrite()
		mw, ok, err := s.BeginMemoryCopyBulk(ctx, tableName, cols)
		if err != nil || !ok || mw == nil {
			return nil, ok, err
		}
		return &CopyBulkWriter{session: s, mem: mw}, true, nil
	}
	if c.tx == nil {
		return nil, false, nil
	}
	t := c.tx
	if c.temps != nil && !t.done && !t.readOnly && !t.accessReadOnly && !c.temps.txReadOnly &&
		t.isolation != IsolationSerializable && len(t.savepoints) == 0 && !t.hasPendingDDL() {
		if tbl, _, _ := c.temps.lookup(tableName); tbl != nil {
			if !tbl.allowsColumnWrite() {
				return nil, false, nil
			}
			c.temps.beforeWrite()
			mw, ok, err := s.BeginMemoryCopyBulk(ctx, tableName, cols)
			if err != nil || !ok || mw == nil {
				return nil, ok, err
			}
			return &CopyBulkWriter{session: s, mem: mw}, true, nil
		}
	}
	if explicitTemp {
		return nil, false, nil
	}
	db := c.db
	if t.done || t.readOnly || t.hasPendingDDL() || t.isolation == IsolationSerializable ||
		t.primaryMutationGuard != nil || len(t.savepoints) > 0 ||
		db.replicatedApplyTable != nil || db.replicatedChildStageClaim != nil ||
		c.clusterBinding(tableName) != nil ||
		(c.temps != nil && c.temps.tables[strings.ToLower(tableName)] != nil) {
		return nil, false, nil
	}

	db.mu.Lock()
	layout, exists := t.tableLayoutAtBegin(tableName)
	if !exists || layout.limitsErr != nil || layout.incarnation == nil {
		db.mu.Unlock()
		return nil, false, nil
	}
	meta := layout.incarnation.meta
	if meta != nil && layout.caps.Has(TableCapWideColumnarCopyEligible) && layout.incarnation.isColumnar() {
		// Direct-to-wide-columnar streaming COPY FROM (non-partitioned and
		// partitioned USING columnar tables — zero JSON formatting/parsing!).
		ww, wOK, wErr := s.beginWideColumnarCopyLocked(ctx, t, layout, cols)
		db.mu.Unlock()
		if wErr != nil || !wOK || ww == nil {
			return nil, wOK, wErr
		}
		return &CopyBulkWriter{session: s, tx: t, table: layout.name, wide: ww}, true, nil
	}
	if meta == nil || !layout.caps.Has(TableCapCopyBulkEligible) {
		db.mu.Unlock()
		return nil, false, nil
	}
	// If the table already has writes or spilled state in this tx, fall back.
	if existing := t.tables[layout.name]; existing != nil && (existing.writes.spill != nil || existing.writes.count() > 0) {
		db.mu.Unlock()
		return nil, false, nil
	}
	if err := db.settleCatalogLocked(); err != nil {
		db.mu.Unlock()
		return nil, false, err
	}
	current := db.tables[layout.name]
	if current == nil || current != layout.incarnation {
		db.mu.Unlock()
		return nil, false, nil
	}

	fields := meta.Schema.Fields
	colMeta := make([]copyBulkColMeta, 0, len(fields))
	seenCols := make(map[string]int, len(cols))
	for i, name := range cols {
		if _, dup := seenCols[name]; dup {
			db.mu.Unlock()
			return nil, false, nil
		}
		seenCols[name] = i
	}
	pkName := layout.primaryKey
	if k, ok := unescapeTopLevelPointerKey(pkName); ok {
		pkName = k
	}
	matched := 0
	for i := range fields {
		f := &fields[i]
		fName, okPath := unescapeTopLevelPointerKey(f.Path)
		if !okPath {
			db.mu.Unlock()
			return nil, false, nil
		}
		tk, dim := classifyTypedSQLType(f.SQLType)
		if tk == typedNumeric && dim == 0 {
			tk = typedNone // a number is stored as written
		}
		switch tk {
		case typedNone, typedInt2, typedInt4, typedInt8, typedFloat8, typedBytea, typedUUID, typedDate, typedTime, typedTimeTZ, typedTimestamp, typedTimestampTZ,
			typedVarchar, typedBPChar:
		default:
			db.mu.Unlock()
			return nil, false, nil
		}
		st := store.SchemaType(f.Types)
		base := st &^ store.SchemaNull
		switch base {
		case store.SchemaInteger, store.SchemaNumber, store.SchemaInteger | store.SchemaNumber, store.SchemaBool, store.SchemaString:
		default:
			db.mu.Unlock()
			return nil, false, nil
		}
		inIdx, present := seenCols[fName]
		if !present {
			inIdx = -1
			if fName == pkName || f.DefaultSQL != "" || f.Required || (st&store.SchemaNull) == 0 {
				db.mu.Unlock()
				return nil, false, nil
			}
		} else {
			matched++
		}
		isPK := fName == pkName
		nullable := !isPK && !f.Required && (st&store.SchemaNull) != 0
		colMeta = append(colMeta, copyBulkColMeta{
			inputIdx:  inIdx,
			jsonKey:   fName,
			quotedKey: string(appendJSONString(nil, fName)) + ":",
			schemaTyp: base,
			typed:     typedColumn{key: fName, kind: tk, dim: dim},
			nullable:  nullable,
			isPK:      isPK,
		})
	}
	if matched != len(cols) {
		db.mu.Unlock()
		return nil, false, nil
	}

	// Sort columns strictly ascending by JSON key name for canonical JSON emission.
	for i := 1; i < len(colMeta); i++ {
		j := i
		for j > 0 && colMeta[j-1].jsonKey > colMeta[j].jsonKey {
			colMeta[j-1], colMeta[j] = colMeta[j], colMeta[j-1]
			j--
		}
	}
	pkPos := -1
	for i := range colMeta {
		if colMeta[i].isPK {
			pkPos = i
			break
		}
	}
	if pkPos < 0 || colMeta[pkPos].inputIdx < 0 {
		db.mu.Unlock()
		return nil, false, nil
	}

	// Ensure txTable state is registered identically to refreshStatementCut.
	state := t.tables[layout.name]
	if state == nil {
		state = c.borrowTable(layout.name)
		if state == nil {
			state = new(txTable)
		}
		resetTableState(state, layout.name, layout, true)
		state.conflicts = &layout.incarnation.conflicts
		if layout.incarnation.collection != nil {
			if state.snapshot == nil {
				state.snapshot = new(durable.Snapshot)
			}
			if err := layout.incarnation.collection.SnapshotInto(state.snapshot); err != nil {
				db.mu.Unlock()
				return nil, false, err
			}
		} else {
			state.snapshot = nil
		}
		if t.tables == nil {
			t.tables = make(map[string]*txTable)
		}
		state.conflictRevision = state.conflicts.begin()
		state.statementRevision = state.conflictRevision
		t.tables[layout.name] = state
	}
	if state.copyHoleCount == 0 {
		var segLens []uint16
		segOK := true
		for i := range colMeta {
			if colMeta[i].inputIdx < 0 {
				continue
			}
			// Leading '{' for first emitted field or ',' for subsequent fields, plus quotedKey.
			sl := 1 + len(colMeta[i].quotedKey)
			if sl > 0xFFFF {
				segOK = false
				break
			}
			segLens = append(segLens, uint16(sl))
		}
		if segOK && len(segLens) > 0 {
			segLens = append(segLens, 1) // trailing '}'
			state.copySegLens = segLens
			state.copyHoleCount = len(segLens) - 1
			state.copyHoleLensOK = true
		}
	}
	checkDisk := state.snapshot != nil && !state.snapshot.IsEmpty()
	canDirectSlab := !checkDisk &&
		t.distributedTarget == nil &&
		state.writes.spill == nil &&
		state.writes.count() == 0 &&
		state.copySlab == nil &&
		colMeta[pkPos].schemaTyp == store.SchemaInteger &&
		colMeta[pkPos].typed.kind == typedNone ||
		(!checkDisk && t.distributedTarget == nil && state.writes.spill == nil && state.writes.count() == 0 && state.copySlab == nil && colMeta[pkPos].schemaTyp == store.SchemaInteger && (colMeta[pkPos].typed.kind == typedInt2 || colMeta[pkPos].typed.kind == typedInt4 || colMeta[pkPos].typed.kind == typedInt8))
	if canDirectSlab && (layout.incarnation.collection == nil || layout.incarnation.collection.IsEmpty()) {
		// Direct typed slab stages column-major chunks without Go map or JSON assembly.
	} else {
		canDirectSlab = false
	}
	db.mu.Unlock()

	if err := contextCheckpoint(ctx); err != nil {
		return nil, false, err
	}
	var pkKind CopyColumnKind
	switch colMeta[pkPos].schemaTyp {
	case store.SchemaInteger:
		pkKind = CopyColumnInt64
	case store.SchemaNumber, store.SchemaInteger | store.SchemaNumber:
		pkKind = CopyColumnFloat64
	case store.SchemaBool:
		pkKind = CopyColumnBool
	default:
		pkKind = CopyColumnBytes
	}
	nowTime := time.Now().UTC()
	if clk := c.exprEnv().Clock; clk.Statement != 0 {
		nowTime = time.Unix(0, clk.Statement).UTC()
	} else if clk.Transaction != 0 {
		nowTime = time.Unix(0, clk.Transaction).UTC()
	}
	var slab *txCopyBulkSlab
	if canDirectSlab {
		slab = borrowCopySlab(colMeta, pkPos, layout.limits, nowTime)
		if slab != nil {
			state.copySlab = slab
			state.copyBulk = true
		}
	}
	w := &CopyBulkWriter{
		session:      s,
		tx:           t,
		state:        state,
		table:        layout.name,
		limits:       layout.limits,
		now:          nowTime,
		cols:         colMeta,
		pkPos:        pkPos,
		pkKind:       pkKind,
		pkTyped:      colMeta[pkPos].typed,
		checkDisk:    checkDisk,
		firstBatch:   true,
		allAscending: true,
		slab:         slab,
	}
	if slab == nil {
		w.docBuf = make([]byte, 0, 256)
		w.keyBuf = make([]byte, 0, 64)
		w.valBuf = make([]byte, 0, 128)
		w.keyOffs = make([]uint32, 0, 4097)
		w.docOffs = make([]uint32, 0, 4097)
		w.keyArena = make([]byte, 0, 4096*16)
		w.docArena = make([]byte, 0, 4096*96)
	}
	return w, true, nil
}

// --- Direct-to-Wide-Columnar Streaming COPY FROM -----------------------------

// widePendingFlushBytes caps buffered pre-encoded wide blocks per partition
// before flushing directly to disk via AppendColumnarWideBlocks so huge
// streaming COPY loads stay bounded in RAM.
const widePendingFlushBytes = 64 << 20

type widePartitionBuf struct {
	tableName           string
	table               *table
	wb                  columnbatch.WideBatch
	keys                [][]byte
	keySpans            []wideKeySpan
	keyArena            []byte
	prevKey             []byte
	strictlyAsc         bool
	seenKeys            map[string]struct{}
	hadExisting         bool
	flushCount          int
	needsSeal           bool
	pendingBlocks       []durable.PreparedWideBlock
	pendingBytes        int
	rowsFlushed         uint64
	flushedToDisk       bool
	wideNeedDupChk      bool
	wideBuilder         storeio.ColumnarWideLeafBuilder
	pendingConflictKeys [][]byte
}

type wideKeySpan struct {
	start, end uint32
}

type wideColumnarCopyWriter struct {
	ctx           context.Context
	db            *database
	tx            *tx
	state         *txTable
	parentName    string
	parentTable   *table
	isPartitioned bool
	pm            *tablePartitionMeta
	limits        durable.Options

	specs          []columnbatch.ColSpec
	colTypes       []columnbatch.ColType
	inputForPhys   []int
	nullable       []bool
	pkPhysIdx      int
	pkType         columnbatch.ColType
	partKeyPhysIdx int
	partKeyType    columnbatch.ColType
	clusterByCols  []int
	skipTextCols   []int

	firstBatch bool
	rowsTotal  int64
	buffers    map[string]*widePartitionBuf
	bufOrder   []string
	numBuf     [64]byte
	discarded  bool
	flushed    bool
}

func (s *Session) beginWideColumnarCopyLocked(
	ctx context.Context,
	t *tx,
	layout transactionTableLayout,
	cols []string,
) (*wideColumnarCopyWriter, bool, error) {
	c := s.conn
	db := c.db
	tbl := layout.incarnation
	meta := tbl.meta
	if tbl == nil || meta == nil || !tbl.isColumnar() {
		return nil, false, nil
	}
	if len(tbl.columnarCols) == 0 {
		if err := tbl.initColumnarLayout(); err != nil {
			return nil, false, nil
		}
	}
	fields := meta.Schema.Fields
	if len(fields) != len(tbl.columnarCols) {
		return nil, false, nil
	}
	for i := range fields {
		if fields[i].GeneratedExpr != "" || fields[i].Identity != "" {
			return nil, false, nil
		}
		if tbl.columnarCols[i].Type == columnbatch.TypeDynamic {
			return nil, false, nil
		}
	}
	if existing := t.tables[layout.name]; existing != nil && (existing.writes.spill != nil || existing.writes.count() > 0 || existing.copyWide != nil) {
		return nil, false, nil
	}

	seenCols := make(map[string]int, len(cols))
	for i, name := range cols {
		if _, dup := seenCols[name]; dup {
			return nil, false, nil
		}
		seenCols[name] = i
	}

	pkName := layout.primaryKey
	if k, ok := unescapeTopLevelPointerKey(pkName); ok {
		pkName = k
	}
	nCols := len(tbl.columnarCols)
	inputForPhys := make([]int, nCols)
	nullable := make([]bool, nCols)
	colTypes := make([]columnbatch.ColType, nCols)
	pkPhysIdx := -1
	matched := 0
	for pi, spec := range tbl.columnarCols {
		colTypes[pi] = spec.Type
		inIdx, present := seenCols[spec.Name]
		if !present {
			inputForPhys[pi] = -1
			if spec.Name == pkName || fields[pi].DefaultSQL != "" || fields[pi].Required ||
				(store.SchemaType(fields[pi].Types)&store.SchemaNull) == 0 {
				return nil, false, nil
			}
		} else {
			inputForPhys[pi] = inIdx
			matched++
		}
		if spec.Name == pkName {
			pkPhysIdx = pi
		}
		nullable[pi] = spec.Name != pkName && !fields[pi].Required &&
			(store.SchemaType(fields[pi].Types)&store.SchemaNull) != 0
	}
	if matched != len(cols) || pkPhysIdx < 0 || inputForPhys[pkPhysIdx] < 0 {
		return nil, false, nil
	}

	isPartitioned := meta.Partitioning.isParent()
	partKeyPhysIdx := -1
	var partKeyType columnbatch.ColType
	var pm *tablePartitionMeta
	if isPartitioned {
		pm = meta.Partitioning
		pkc := strings.TrimPrefix(pm.KeyColumn, "/")
		partKeyPhysIdx = findColumnarColIndex(tbl.columnarCols, pkc)
		if partKeyPhysIdx < 0 || inputForPhys[partKeyPhysIdx] < 0 {
			return nil, false, nil
		}
		partKeyType = tbl.columnarCols[partKeyPhysIdx].Type
		if partKeyType != columnbatch.TypeInt64 && partKeyType != columnbatch.TypeBytes {
			return nil, false, nil
		}
	}

	var clusterByCols []int
	var skipTextCols []int
	if pm != nil {
		for _, cn := range pm.ClusterBy {
			if idx := findColumnarColIndex(tbl.columnarCols, cn); idx >= 0 {
				clusterByCols = append(clusterByCols, idx)
			}
		}
		for _, cn := range pm.SkipColumns {
			if idx := findColumnarColIndex(tbl.columnarCols, cn); idx >= 0 {
				if tbl.columnarCols[idx].Type == columnbatch.TypeBytes {
					skipTextCols = append(skipTextCols, idx)
				}
			}
		}
	}
	if len(clusterByCols) == 0 {
		clusterByCols = []int{pkPhysIdx}
	}
	if len(skipTextCols) == 0 {
		for i := range tbl.columnarCols {
			if tbl.columnarCols[i].Type == columnbatch.TypeBytes {
				skipTextCols = append(skipTextCols, i)
			}
		}
	}

	state := t.tables[layout.name]
	if state == nil {
		state = c.borrowTable(layout.name)
		if state == nil {
			state = new(txTable)
		}
		resetTableState(state, layout.name, layout, true)
		state.conflicts = &tbl.conflicts
		if t.tables == nil {
			t.tables = make(map[string]*txTable)
		}
		state.conflictRevision = state.conflicts.begin()
		state.statementRevision = state.conflictRevision
		t.tables[layout.name] = state
	}

	ww := &wideColumnarCopyWriter{
		ctx:            ctx,
		db:             db,
		tx:             t,
		state:          state,
		parentName:     layout.name,
		parentTable:    tbl,
		isPartitioned:  isPartitioned,
		pm:             pm,
		limits:         layout.limits,
		specs:          tbl.columnarCols,
		colTypes:       colTypes,
		inputForPhys:   inputForPhys,
		nullable:       nullable,
		pkPhysIdx:      pkPhysIdx,
		pkType:         tbl.columnarCols[pkPhysIdx].Type,
		partKeyPhysIdx: partKeyPhysIdx,
		partKeyType:    partKeyType,
		clusterByCols:  clusterByCols,
		skipTextCols:   skipTextCols,
		firstBatch:     true,
		buffers:        make(map[string]*widePartitionBuf),
	}
	state.copyWide = ww
	return ww, true, nil
}

func (w *wideColumnarCopyWriter) getOrCreateBufLocked(partName string) (*widePartitionBuf, error) {
	if pb, ok := w.buffers[partName]; ok {
		return pb, nil
	}
	tbl := w.db.tables[partName]
	if tbl == nil {
		return nil, fmt.Errorf("%w: partition %q", ErrTableNotFound, partName)
	}
	hadExisting := tbl.collection != nil && !tbl.collection.IsEmpty()
	pb := &widePartitionBuf{
		tableName:   partName,
		table:       tbl,
		strictlyAsc: true,
		hadExisting: hadExisting,
	}
	pb.wb.ResetSchema(w.specs...)
	w.buffers[partName] = pb
	w.bufOrder = append(w.bufOrder, partName)
	return pb, nil
}

func (w *wideColumnarCopyWriter) resolvePartitionKey(cols []CopyColumnBatch, row int) (kNum int64, kStr string, isNum bool, err error) {
	cb := &cols[w.inputForPhys[w.partKeyPhysIdx]]
	if cb.NullCount > 0 && cb.IsNull(row) {
		return 0, "", false, fmt.Errorf("vibedb: partition key column %q cannot be NULL", strings.TrimPrefix(w.pm.KeyColumn, "/"))
	}
	switch w.partKeyType {
	case columnbatch.TypeInt64:
		return cb.Ints[row], "", true, nil
	case columnbatch.TypeBytes:
		raw := string(cb.BytesAt(row))
		if isTemporalPartitionType(w.pm.KeyType) {
			if n, canon, ok := parseTimestampToNano(raw); ok {
				return n, canon, true, nil
			}
			// Handle short PG offsets like "+00" / "-05" emitted by COPY TEXT/CSV.
			for _, layout := range [...]string{
				"2006-01-02 15:04:05.999999999-07",
				"2006-01-02 15:04:05-07",
			} {
				if parsed, perr := time.Parse(layout, strings.TrimSpace(raw)); perr == nil {
					utc := parsed.UTC()
					return utc.UnixNano(), utc.Format(time.RFC3339Nano), true, nil
				}
			}
			return 0, "", false, fmt.Errorf("vibedb: invalid timestamp partition key %q", raw)
		}
		return 0, raw, false, nil
	default:
		return 0, "", false, errors.New("vibedb: unsupported partition key column type in COPY")
	}
}

func (w *wideColumnarCopyWriter) validateBatchKinds(cols []CopyColumnBatch) error {
	for pi := range w.specs {
		inIdx := w.inputForPhys[pi]
		if inIdx < 0 {
			continue
		}
		if inIdx >= len(cols) {
			return fmt.Errorf("vibedb: COPY batch missing column %q", w.specs[pi].Name)
		}
		cb := &cols[inIdx]
		switch w.colTypes[pi] {
		case columnbatch.TypeInt64:
			if cb.Kind != CopyColumnInt64 {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		case columnbatch.TypeFloat64:
			if cb.Kind != CopyColumnFloat64 && cb.Kind != CopyColumnInt64 {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		case columnbatch.TypeBool:
			if cb.Kind != CopyColumnBool {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		case columnbatch.TypeBytes:
			if cb.Kind != CopyColumnBytes {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", w.specs[pi].Name)
			}
		default:
			return fmt.Errorf("vibedb: unsupported columnar COPY column type for %q", w.specs[pi].Name)
		}
	}
	return nil
}

func (w *wideColumnarCopyWriter) encodePK(pb *widePartitionBuf, cols []CopyColumnBatch, row int) (start, end uint32, err error) {
	cb := &cols[w.inputForPhys[w.pkPhysIdx]]
	if cb.NullCount > 0 && cb.IsNull(row) {
		return 0, 0, fmt.Errorf("null value in column %q of relation %q violates not-null constraint", w.specs[w.pkPhysIdx].Name, w.parentName)
	}
	kStart := len(pb.keyArena)
	switch w.pkType {
	case columnbatch.TypeInt64:
		nb := strconv.AppendInt(w.numBuf[:0], cb.Ints[row], 10)
		size, ok := orderedkey.NumberEncodedSize(nb)
		if !ok {
			return 0, 0, errors.New("vibedb: invalid integer primary key")
		}
		if size > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendNumber(pb.keyArena, nb, orderedkey.Ascending)
	case columnbatch.TypeFloat64:
		var f float64
		if cb.Kind == CopyColumnInt64 {
			f = float64(cb.Ints[row])
		} else {
			f = cb.Floats[row]
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, 0, errors.New("vibedb: invalid float primary key")
		}
		nb := pginput.AppendFloat8(w.numBuf[:0], f)
		size, ok := orderedkey.NumberEncodedSize(nb)
		if !ok {
			return 0, 0, errors.New("vibedb: invalid float primary key")
		}
		if size > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendNumber(pb.keyArena, nb, orderedkey.Ascending)
	case columnbatch.TypeBool:
		if w.limits.MaxKeyBytes < 1 {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendBool(pb.keyArena, cb.Bools[row], orderedkey.Ascending)
	case columnbatch.TypeBytes:
		raw := cb.BytesAt(row)
		if len(raw)+2 > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
		pb.keyArena, _ = orderedkey.AppendString(pb.keyArena, raw, orderedkey.Ascending)
		if len(pb.keyArena)-kStart > w.limits.MaxKeyBytes {
			return 0, 0, durable.ErrKeyTooLarge
		}
	default:
		return 0, 0, errors.New("vibedb: unsupported primary key type")
	}
	return uint32(kStart), uint32(len(pb.keyArena)), nil
}

func (pb *widePartitionBuf) checkAndRecordKey(kStart, kEnd uint32) error {
	curKey := pb.keyArena[kStart:kEnd]
	if pb.strictlyAsc && len(pb.prevKey) > 0 {
		cmp := bytes.Compare(pb.prevKey, curKey)
		if cmp == 0 {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(curKey))
		}
		if cmp > 0 {
			pb.strictlyAsc = false
			if pb.seenKeys == nil {
				pb.seenKeys = make(map[string]struct{}, max(pb.wb.Rows*2, 1024))
			}
			for _, sp := range pb.keySpans {
				pb.seenKeys[string(pb.keyArena[sp.start:sp.end])] = struct{}{}
			}
			if pb.flushCount > 0 {
				pb.wideNeedDupChk = true
			}
			if _, dup := pb.seenKeys[string(curKey)]; dup {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(curKey))
			}
			pb.seenKeys[string(curKey)] = struct{}{}
		}
	} else if !pb.strictlyAsc {
		if pb.seenKeys == nil {
			pb.seenKeys = make(map[string]struct{}, max(pb.wb.Rows*2, 1024))
		}
		if _, dup := pb.seenKeys[string(curKey)]; dup {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(curKey))
		}
		pb.seenKeys[string(curKey)] = struct{}{}
	}
	pb.prevKey = append(pb.prevKey[:0], curKey...)
	pb.keySpans = append(pb.keySpans, wideKeySpan{start: kStart, end: kEnd})
	return nil
}

func (w *wideColumnarCopyWriter) writeBatch(cols []CopyColumnBatch, rows int) error {
	if w.discarded || w.flushed || rows == 0 {
		return nil
	}
	if w.tx.done {
		return errors.New("vibedb: bulk COPY transaction state is no longer active")
	}
	if w.firstBatch {
		if err := w.validateBatchKinds(cols); err != nil {
			return err
		}
		w.firstBatch = false
	}

	// Fast NOT NULL check over each non-nullable input column before appending.
	for pi := range w.specs {
		inIdx := w.inputForPhys[pi]
		if inIdx < 0 || w.nullable[pi] {
			continue
		}
		cb := &cols[inIdx]
		if cb.NullCount > 0 {
			for r := 0; r < rows; r++ {
				if cb.IsNull(r) {
					return fmt.Errorf("null value in column %q of relation %q violates not-null constraint", w.specs[pi].Name, w.parentName)
				}
			}
		}
	}

	w.db.mu.Lock()
	defer w.db.mu.Unlock()

	for r := 0; r < rows; r++ {
		if (r & 1023) == 0 {
			if err := contextCheckpoint(w.ctx); err != nil {
				return err
			}
		}
		targetName := w.parentName
		if w.isPartitioned {
			kNum, kStr, isNum, err := w.resolvePartitionKey(cols, r)
			if err != nil {
				return err
			}
			childName, _, found := findPartitionForKey(w.pm, kNum, kStr, isNum)
			if !found {
				if w.pm.IntervalNS <= 0 || !isNum {
					return fmt.Errorf("vibedb: no partition of relation %q found for row key %q", w.parentName, kStr)
				}
				bStart, _, ok := alignedBucket(kNum, w.pm.IntervalNS)
				if !ok {
					return fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
				}
				if err := w.db.ensureAutoPartitionChildrenLocked(w.ctx, w.parentName, w.parentTable, []int64{bStart}); err != nil {
					return err
				}
				childName = autoChildTableName(w.parentName, bStart)
			}
			targetName = childName
		}

		pb, err := w.getOrCreateBufLocked(targetName)
		if err != nil {
			return err
		}
		kStart, kEnd, err := w.encodePK(pb, cols, r)
		if err != nil {
			return err
		}
		if err := pb.checkAndRecordKey(kStart, kEnd); err != nil {
			return err
		}

		// Append typed column values directly into WideBatch (ZERO JSON!).
		for pi := range w.specs {
			inIdx := w.inputForPhys[pi]
			dstCol := &pb.wb.Cols[pi]
			if inIdx < 0 {
				dstCol.AppendWideNull()
				continue
			}
			cb := &cols[inIdx]
			if cb.NullCount > 0 && cb.IsNull(r) {
				dstCol.AppendWideNull()
				continue
			}
			switch w.colTypes[pi] {
			case columnbatch.TypeInt64:
				dstCol.AppendWideInt64(cb.Ints[r])
			case columnbatch.TypeFloat64:
				var f float64
				if cb.Kind == CopyColumnInt64 {
					f = float64(cb.Ints[r])
				} else {
					f = cb.Floats[r]
				}
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("vibedb: non-finite float in column %q", w.specs[pi].Name)
				}
				dstCol.AppendWideFloat64(f)
			case columnbatch.TypeBool:
				dstCol.AppendWideBool(cb.Bools[r])
			case columnbatch.TypeBytes:
				raw := cb.BytesAt(r)
				if len(raw) > columnbatch.MaxCellLen {
					return fmt.Errorf("vibedb: columnar column %q value of %d bytes exceeds the %d-byte cell limit: %w",
						w.specs[pi].Name, len(raw), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge)
				}
				if !utf8.Valid(raw) {
					return fmt.Errorf("vibedb: invalid UTF-8 in column %q", w.specs[pi].Name)
				}
				dstCol.AppendWideBytes(raw)
			}
		}
		pb.wb.Rows++
		w.rowsTotal++

		// Flush full 65,536-row partition buffer directly as a wide VCSB block!
		if pb.wb.Rows == storeio.ColumnarWideLeafMaxRows {
			if err := w.flushPartitionLocked(pb, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (pb *widePartitionBuf) buildKeys() [][]byte {
	n := len(pb.keySpans)
	if cap(pb.keys) < n {
		pb.keys = make([][]byte, n)
	} else {
		pb.keys = pb.keys[:n]
	}
	for i, sp := range pb.keySpans {
		pb.keys[i] = pb.keyArena[sp.start:sp.end:sp.end]
	}
	return pb.keys
}

func (pb *widePartitionBuf) resetBatch() {
	pb.wb.Reset()
	pb.keySpans = pb.keySpans[:0]
	pb.keys = pb.keys[:0]
	pb.keyArena = pb.keyArena[:0]
	pb.prevKey = pb.prevKey[:0]
}

func (pb *widePartitionBuf) resetBatchKeepPrev() {
	pb.wb.Reset()
	pb.keySpans = pb.keySpans[:0]
	pb.keys = pb.keys[:0]
	pb.keyArena = pb.keyArena[:0]
}

// checkExistingPKDup verifies that no PK value in pb.wb.Cols[w.pkPhysIdx]
// already exists in tbl.collection (works for both legacy VCSB leaves AND wide
// VCSB blocks whose physical keyBlock was cluster-rekeyed).
func (w *wideColumnarCopyWriter) checkExistingPKDup(tbl *table, pb *widePartitionBuf) error {
	if tbl == nil || tbl.collection == nil || pb.wb.Rows == 0 {
		return nil
	}
	snap, err := tbl.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	if snap.Len() == 0 {
		return nil
	}
	pkCol := &pb.wb.Cols[w.pkPhysIdx]
	var (
		hasMinMax bool
		minI64    int64
		maxI64    int64
		minB      []byte
		maxB      []byte
		i64Set    map[int64]struct{}
		strSet    map[string]struct{}
		rawSc     durable.ColumnarRawScanScratch
		stripeBuf []byte
		decodeB   = columnbatch.GetBatch()
	)
	defer columnbatch.PutBatch(decodeB)

	switch w.pkType {
	case columnbatch.TypeInt64:
		i64Set = make(map[int64]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if pkCol.IsNull(r) {
				continue
			}
			v := pkCol.I64[r]
			if !hasMinMax {
				minI64, maxI64, hasMinMax = v, v, true
			} else {
				if v < minI64 {
					minI64 = v
				}
				if v > maxI64 {
					maxI64 = v
				}
			}
			i64Set[v] = struct{}{}
		}
	case columnbatch.TypeBytes:
		strSet = make(map[string]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if pkCol.IsNull(r) {
				continue
			}
			b := pkCol.Bytes(r)
			if !hasMinMax {
				minB, maxB, hasMinMax = b, b, true
			} else {
				if bytes.Compare(b, minB) < 0 {
					minB = b
				}
				if bytes.Compare(b, maxB) > 0 {
					maxB = b
				}
			}
			strSet[string(b)] = struct{}{}
		}
	default:
		keys := pb.buildKeys()
		dupKey, found, derr := tbl.collection.ContainsAnyColumnarKey(keys)
		if derr != nil {
			return derr
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(dupKey))
		}
		return nil
	}
	if !hasMinMax {
		return nil
	}
	pkCols := []int{w.pkPhysIdx}
	var dupFound bool
	var dupDesc string
	scanErr := snap.ScanColumnarRawStripesInto(&rawSc, func(v *durable.ColumnarRawBlockView) error {
		sm := v.SkipMeta()
		if sm.Valid() {
			if w.pkType == columnbatch.TypeInt64 && sm.CanSkipInt64Range(w.pkPhysIdx, minI64, maxI64, true, true) {
				return nil
			}
			if w.pkType == columnbatch.TypeBytes && sm.CanSkipBytesRange(w.pkPhysIdx, minB, maxB, true, true) {
				return nil
			}
		}
		stripe, merr := v.MaterializeStripeInto(stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			stripeBuf = stripe
		}
		for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
			cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
			if derr := columnbatch.DecodeWideStripeChunkInto(decodeB, stripe, start, cr, pkCols); derr != nil {
				return derr
			}
			col := &decodeB.Cols[0]
			for r := 0; r < cr; r++ {
				if col.IsNull(r) {
					continue
				}
				if w.pkType == columnbatch.TypeInt64 {
					val := col.I64[r]
					if _, dup := i64Set[val]; dup {
						dupFound = true
						dupDesc = strconv.FormatInt(val, 10)
						return ErrDuplicatePrimaryKey
					}
				} else {
					val := string(col.Bytes(r))
					if _, dup := strSet[val]; dup {
						dupFound = true
						dupDesc = val
						return ErrDuplicatePrimaryKey
					}
				}
			}
		}
		return nil
	})
	if dupFound {
		return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, dupDesc)
	}
	return scanErr
}

// checkPendingBlocksPKDup verifies that no PK value in pb.wb.Cols[w.pkPhysIdx]
// already exists in any in-memory pre-encoded block in pb.pendingBlocks.
func (w *wideColumnarCopyWriter) checkPendingBlocksPKDup(pb *widePartitionBuf) error {
	if len(pb.pendingBlocks) == 0 || pb.wb.Rows == 0 {
		return nil
	}
	pkCol := &pb.wb.Cols[w.pkPhysIdx]
	var (
		i64Set  map[int64]struct{}
		strSet  map[string]struct{}
		decodeB = columnbatch.GetBatch()
		pkCols  = []int{w.pkPhysIdx}
	)
	defer columnbatch.PutBatch(decodeB)

	switch w.pkType {
	case columnbatch.TypeInt64:
		i64Set = make(map[int64]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if !pkCol.IsNull(r) {
				i64Set[pkCol.I64[r]] = struct{}{}
			}
		}
	case columnbatch.TypeBytes:
		strSet = make(map[string]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if !pkCol.IsNull(r) {
				strSet[string(pkCol.Bytes(r))] = struct{}{}
			}
		}
	default:
		// Non-int/bytes PKs fall back to seenKeys map which tracks every key.
		return nil
	}
	for bi := range pb.pendingBlocks {
		blk := &pb.pendingBlocks[bi]
		stripe := blk.Stripe()
		rows := blk.Rows()
		for start := 0; start < rows; start += columnbatch.MaxBatchRows {
			cr := min(columnbatch.MaxBatchRows, rows-start)
			if err := columnbatch.DecodeWideStripeChunkInto(decodeB, stripe, start, cr, pkCols); err != nil {
				return err
			}
			col := &decodeB.Cols[0]
			for r := 0; r < cr; r++ {
				if col.IsNull(r) {
					continue
				}
				if w.pkType == columnbatch.TypeInt64 {
					val := col.I64[r]
					if _, dup := i64Set[val]; dup {
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, strconv.FormatInt(val, 10))
					}
				} else {
					val := string(col.Bytes(r))
					if _, dup := strSet[val]; dup {
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, val)
					}
				}
			}
		}
	}
	return nil
}

// flushPartitionLocked writes pb's accumulated WideBatch to pb.table.
// Caller holds w.db.mu.Lock().
func (w *wideColumnarCopyWriter) flushPartitionLocked(pb *widePartitionBuf, finalSeal bool) error {
	if pb.wb.Rows == 0 {
		if finalSeal {
			if len(pb.pendingBlocks) > 0 {
				tbl := w.db.tables[pb.tableName]
				if tbl == nil {
					return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
				}
				if tbl.collection == nil {
					if _, err := w.db.materializeLocked(pb.tableName, nil); err != nil {
						return err
					}
					tbl = w.db.tables[pb.tableName]
					pb.table = tbl
				}
				var err error
				if pb.flushedToDisk {
					err = tbl.collection.AppendColumnarWideBlocks(pb.pendingBlocks)
				} else {
					err = tbl.collection.PutColumnarWideBlocks(pb.pendingBlocks)
				}
				if err != nil {
					return err
				}
				if !tbl.conflicts.recordWriteIfNoActive() && len(pb.pendingConflictKeys) > 0 {
					tbl.conflicts.recordBinary(rawBinaryKeys(pb.pendingConflictKeys))
				}
				pb.pendingConflictKeys = nil
				pb.pendingBlocks = nil
				pb.pendingBytes = 0
				pb.flushedToDisk = true
			}
			if pb.needsSeal && pb.table != nil && pb.table.collection != nil {
				if _, err := pb.table.collection.SealWideColumnar(w.clusterByCols, w.skipTextCols); err != nil {
					return err
				}
				pb.needsSeal = false
			}
		}
		return nil
	}
	keys := pb.buildKeys()
	tbl := w.db.tables[pb.tableName]
	if tbl == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
	}
	if tbl.collection == nil {
		if _, err := w.db.materializeLocked(pb.tableName, nil); err != nil {
			return err
		}
		tbl = w.db.tables[pb.tableName]
		pb.table = tbl
	}
	if pb.hadExisting || pb.flushedToDisk {
		if err := w.checkExistingPKDup(tbl, pb); err != nil {
			return err
		}
	}
	if pb.wideNeedDupChk && len(pb.pendingBlocks) > 0 {
		if err := w.checkPendingBlocksPKDup(pb); err != nil {
			return err
		}
	}

	// Direct-to-wide fast path for empty partitions (both single-block AND
	// multi-block >65,536 rows!): encode each <=65,536-row buffer ONCE into a
	// sealed wide "VCSB" block with monotonically increasing physical keys —
	// zero tiny 4,096-row leaves, zero re-read, zero re-encode, and ONE COW
	// root swap + fsync per partition on commit (or per 64 MiB RAM cap).
	if !pb.hadExisting && !pb.needsSeal {
		blockBase := uint64(1) + pb.rowsFlushed
		prepared, err := durable.PrepareColumnarWideBlock(
			keys, &pb.wb, w.clusterByCols, w.skipTextCols, blockBase, &pb.wideBuilder,
		)
		if err != nil {
			return err
		}
		pb.rowsFlushed += uint64(prepared.Rows())
		pb.pendingBlocks = append(pb.pendingBlocks, prepared)
		pb.pendingBytes += prepared.ApproxBytes()
		pb.flushCount++

		commitNow := finalSeal || pb.pendingBytes >= widePendingFlushBytes
		if commitNow {
			if pb.flushedToDisk {
				err = tbl.collection.AppendColumnarWideBlocks(pb.pendingBlocks)
			} else {
				err = tbl.collection.PutColumnarWideBlocks(pb.pendingBlocks)
			}
			if err != nil {
				return err
			}
			if !tbl.conflicts.recordWriteIfNoActive() {
				if len(pb.pendingConflictKeys) > 0 {
					tbl.conflicts.recordBinary(rawBinaryKeys(pb.pendingConflictKeys))
				}
				tbl.conflicts.recordBinary(rawBinaryKeys(keys))
			}
			pb.pendingConflictKeys = nil
			pb.pendingBlocks = nil
			pb.pendingBytes = 0
			pb.flushedToDisk = true
		} else if !tbl.conflicts.recordWriteIfNoActive() {
			for _, k := range keys {
				pb.pendingConflictKeys = append(pb.pendingConflictKeys, bytes.Clone(k))
			}
		}

		// Preserve prevKey across mid-stream flushes while strictly ascending so
		// monotonic PK streams never allocate a seenKeys hash map.
		if !finalSeal && pb.strictlyAsc {
			pb.resetBatchKeepPrev()
		} else {
			pb.resetBatch()
		}
		return nil
	}

	// Non-empty existing partition: append via PutColumnarBatches (preserves
	// all existing rows) and seal into clustered wide "VCSB" blocks on final EOF.
	numBatches := (pb.wb.Rows + columnbatch.MaxBatchRows - 1) / columnbatch.MaxBatchRows
	batches := make([]*columnbatch.Batch, 0, numBatches)
	defer func() {
		for _, b := range batches {
			columnbatch.PutBatch(b)
		}
	}()
	for start := 0; start < pb.wb.Rows; start += columnbatch.MaxBatchRows {
		end := min(start+columnbatch.MaxBatchRows, pb.wb.Rows)
		b := columnbatch.GetBatch()
		b.ResetSchema(w.specs...)
		for ci := range w.specs {
			srcCol := &pb.wb.Cols[ci]
			dstCol := &b.Cols[ci]
			for row := start; row < end; row++ {
				if srcCol.IsNull(row) {
					dstCol.AppendNull()
					continue
				}
				switch srcCol.Type {
				case columnbatch.TypeInt64:
					dstCol.AppendInt64(srcCol.I64[row])
				case columnbatch.TypeFloat64:
					dstCol.AppendFloat64(srcCol.F64[row])
				case columnbatch.TypeBool:
					dstCol.AppendBool(srcCol.Bool(row))
				case columnbatch.TypeBytes:
					dstCol.AppendBytes(srcCol.Bytes(row))
				}
			}
		}
		b.Rows = end - start
		batches = append(batches, b)
	}
	if err := tbl.collection.PutColumnarBatches(keys, batches); err != nil {
		return err
	}
	if !tbl.conflicts.recordWriteIfNoActive() {
		tbl.conflicts.recordBinary(rawBinaryKeys(keys))
	}
	pb.needsSeal = true
	pb.flushCount++
	if !finalSeal && pb.seenKeys == nil {
		pb.seenKeys = make(map[string]struct{}, len(keys))
		for _, k := range keys {
			pb.seenKeys[string(k)] = struct{}{}
		}
	}
	pb.resetBatch()

	if finalSeal && pb.needsSeal {
		if _, err := tbl.collection.SealWideColumnar(w.clusterByCols, w.skipTextCols); err != nil {
			return err
		}
		pb.needsSeal = false
	}
	return nil
}

// flushAllLocked commits all remaining wide partition buffers on tx.Commit.
// Caller holds db.mu.Lock().
func (w *wideColumnarCopyWriter) flushAllLocked(db *database) error {
	if w.discarded || w.flushed {
		return nil
	}
	w.db = db
	// Preflight duplicate checks across all buffered partitions against disk
	// and pending in-memory blocks before publishing any final buffer so errors
	// fail closed cleanly.
	for _, name := range w.bufOrder {
		pb := w.buffers[name]
		if pb.wb.Rows == 0 {
			continue
		}
		if pb.hadExisting || pb.flushedToDisk {
			tbl := db.tables[pb.tableName]
			if tbl != nil && tbl.collection != nil {
				if err := w.checkExistingPKDup(tbl, pb); err != nil {
					return err
				}
			}
		}
		if pb.wideNeedDupChk && len(pb.pendingBlocks) > 0 {
			if err := w.checkPendingBlocksPKDup(pb); err != nil {
				return err
			}
		}
	}
	for _, name := range w.bufOrder {
		pb := w.buffers[name]
		if err := w.flushPartitionLocked(pb, true); err != nil {
			return err
		}
	}
	w.flushed = true
	w.discard()
	return nil
}

func (w *wideColumnarCopyWriter) discard() {
	if w.discarded {
		return
	}
	w.discarded = true
	for _, pb := range w.buffers {
		pb.resetBatch()
		pb.seenKeys = nil
		pb.pendingBlocks = nil
		pb.pendingBytes = 0
		pb.pendingConflictKeys = nil
		pb.wideBuilder.Reset()
	}
	w.buffers = nil
	w.bufOrder = nil
}
