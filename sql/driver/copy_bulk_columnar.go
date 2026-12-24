package driver

import (
	"context"
	"strings"
	"time"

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
	tbl := layout.incarnation
	meta := tbl.meta
	if meta == nil || meta.Schema == nil || tbl.isColumnar() ||
		len(layout.primaryKeys) > 1 || layout.primaryKey == "" ||
		len(meta.Indexes) > 0 || len(meta.Triggers) > 0 ||
		len(meta.Checks) > 0 || len(meta.ForeignKeys) > 0 {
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
		if f.GeneratedExpr != "" || f.Identity != "" {
			db.mu.Unlock()
			return nil, false, nil
		}
		tk, dim := classifyTypedSQLType(f.SQLType)
		switch tk {
		case typedNone, typedInt2, typedInt4, typedInt8, typedBytea, typedUUID, typedDate, typedTime, typedTimeTZ, typedTimestamp, typedTimestampTZ:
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
