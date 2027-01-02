package driver

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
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
	jsonKey   string
	quotedKey string // pre-quoted `"name":` prefix for direct canonical JSON emit
	typed     typedColumn
	inputIdx  int // index in caller's cols / CopyColumnBatch slice (-1 if omitted)
	schemaTyp store.SchemaType
	nullable  bool
	isPK      bool
}

// CopyBulkWriter stages decoded column-major COPY batches directly into an
// active transaction's write overlay with zero []any boxing, zero SQL AST
// walking, and zero vibejson tape validation. Atomicity, duplicate-PK checks,
// and durability are enforced identically by the owning transaction.
type CopyBulkWriter struct {
	now          time.Time
	session      *Session
	tx           *tx
	state        *txTable
	slab         *txCopyBulkSlab
	mem          *MemoryCopyBulkWriter
	wide         *wideColumnarCopyWriter
	table        string
	cols         []copyBulkColMeta // sorted strictly ascending by jsonKey
	docBuf       []byte
	keyBuf       []byte
	valBuf       []byte
	prevKey      []byte
	minKey       []byte
	maxKey       []byte
	orderIdx     []int
	keyOffs      []uint32
	docOffs      []uint32
	keyArena     []byte
	docArena     []byte
	pkTyped      typedColumn
	limits       durable.Options
	pkPos        int // index into cols
	bytesAdded   uint64
	numBuf       [64]byte
	pkKind       CopyColumnKind
	closed       bool
	checkDisk    bool
	hasMaxKey    bool
	allAscending bool
	batchAsc     bool
	firstBatch   bool
}

// BeginCopyBulk prepares a direct typed bulk COPY writer for table/cols inside
// the session's active transaction. It returns (nil, false, nil) when the table
// or transaction requires the general SQL INSERT path (triggers, checks,
// foreign keys, secondary indexes, composite PK, defaults on omitted columns,
// replication, serializable isolation, or unsupported types).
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
		return s.beginTempCopy(ctx, tbl, tableName, cols)
	}
	if c.tx == nil {
		return nil, false, nil
	}
	t := c.tx
	if c.temps != nil && !t.done && !t.readOnly && !t.accessReadOnly && !c.temps.txReadOnly &&
		t.isolation != IsolationSerializable && len(t.savepoints) == 0 && !t.hasPendingDDL() {
		if tbl, _, _ := c.temps.lookup(tableName); tbl != nil {
			return s.beginTempCopy(ctx, tbl, tableName, cols)
		}
	}
	if explicitTemp {
		return nil, false, nil
	}
	db := c.db
	var fold foldBuffer
	if t.done || t.readOnly || t.hasPendingDDL() || t.isolation == IsolationSerializable ||
		t.primaryMutationGuard != nil || len(t.savepoints) > 0 ||
		db.getReplicatedApplyTable() != nil || db.getReplicatedChildStageClaim() != nil ||
		c.clusterBinding(tableName) != nil ||
		(c.temps != nil && c.temps.tables.get(fold.lower(tableName)) != nil) {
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
	if existing := t.tables.get(layout.name); existing != nil &&
		(existing.writes.Spill() != nil || existing.writes.count() > 0 ||
			existing.copySlab != nil || existing.bulkStream != nil || existing.copyWide != nil) {
		db.mu.Unlock()
		return nil, false, nil
	}
	if err := db.settleCatalogLocked(); err != nil {
		db.mu.Unlock()
		return nil, false, err
	}
	if current := db.tables.get(layout.name); current == nil || current != layout.incarnation {
		db.mu.Unlock()
		return nil, false, nil
	}
	colMeta, pkPos, ok := buildCopyBulkColMeta(meta, layout, cols)
	if !ok {
		db.mu.Unlock()
		return nil, false, nil
	}
	state, err := t.copyTableLocked(layout, true)
	if err != nil {
		db.mu.Unlock()
		return nil, false, err
	}
	initCopyHoleSegLens(state, colMeta)
	checkDisk := state.snapshot != nil && !state.snapshot.IsEmpty()
	canDirectSlab := copyBulkCanDirectSlab(t, layout, state, colMeta, pkPos, checkDisk)
	db.mu.Unlock()

	if err := contextCheckpoint(ctx); err != nil {
		return nil, false, err
	}
	return newCopyBulkWriter(s, t, layout, state, colMeta, pkPos, checkDisk, canDirectSlab), true, nil
}

func buildCopyBulkColMeta(meta *tableMeta, layout transactionTableLayout, cols []string) ([]copyBulkColMeta, int, bool) {
	fields := meta.Schema.Fields
	colMeta := make([]copyBulkColMeta, 0, len(fields))
	var input copyInputColumns
	if !input.init(cols) {
		return nil, -1, false
	}
	pkName := layout.copyPrimaryName()
	matched := 0
	for i := range fields {
		f := &fields[i]
		fName, okPath := unescapeTopLevelPointerKey(f.Path)
		if !okPath {
			return nil, -1, false
		}
		tk, dim := classifyTypedSQLType(f.SQLType)
		if f.ExactNumeric || tk == typedNumeric {
			return nil, -1, false
		}
		switch tk {
		case typedNone, typedInt2, typedInt4, typedInt8, typedFloat4, typedFloat8, typedBytea, typedUUID, typedDate, typedTime, typedTimeTZ, typedTimestamp, typedTimestampTZ,
			typedVarchar, typedBPChar:
		default:
			return nil, -1, false
		}
		st := store.SchemaType(f.Types)
		base := st &^ store.SchemaNull
		switch base {
		case store.SchemaInteger, store.SchemaNumber, store.SchemaInteger | store.SchemaNumber, store.SchemaBool, store.SchemaString:
		default:
			return nil, -1, false
		}
		inIdx := input.position(fName)
		if inIdx < 0 {
			if fName == pkName || f.DefaultSQL != "" || f.Required || (st&store.SchemaNull) == 0 {
				return nil, -1, false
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
		return nil, -1, false
	}
	// Sort columns strictly ascending by JSON key name for canonical JSON emission.
	slices.SortFunc(colMeta, func(a, b copyBulkColMeta) int {
		return strings.Compare(a.jsonKey, b.jsonKey)
	})
	for i := range colMeta {
		if colMeta[i].isPK {
			if colMeta[i].inputIdx < 0 {
				return nil, -1, false
			}
			return colMeta, i, true
		}
	}
	return nil, -1, false
}

func initCopyHoleSegLens(state *txTable, colMeta []copyBulkColMeta) {
	if state.copyHoleCount != 0 {
		return
	}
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

func copyBulkCanDirectSlab(t *tx, layout transactionTableLayout, state *txTable, colMeta []copyBulkColMeta, pkPos int, checkDisk bool) bool {
	pk := &colMeta[pkPos]
	kind := pk.typed.kind
	return !checkDisk && t.distributedTarget == nil &&
		state.writes.Spill() == nil && state.writes.count() == 0 && state.copySlab == nil &&
		pk.schemaTyp == store.SchemaInteger &&
		(kind == typedNone || kind == typedInt2 || kind == typedInt4 || kind == typedInt8) &&
		(layout.incarnation.collection == nil || layout.incarnation.collection.IsEmpty()) &&
		!slices.ContainsFunc(colMeta, func(cm copyBulkColMeta) bool { return cm.typed.kind == typedFloat4 })
}

func newCopyBulkWriter(
	s *Session,
	t *tx,
	layout transactionTableLayout,
	state *txTable,
	colMeta []copyBulkColMeta,
	pkPos int,
	checkDisk, canDirectSlab bool,
) *CopyBulkWriter {
	pk := &colMeta[pkPos]
	nowTime := time.Now().UTC()
	if clk := s.conn.exprEnv().Clock; clk.Statement != 0 {
		nowTime = time.UnixMicro(clk.Statement).UTC()
	} else if clk.Transaction != 0 {
		nowTime = time.UnixMicro(clk.Transaction).UTC()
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
		pkKind:       copyColumnKindForSchema(pk.schemaTyp),
		pkTyped:      pk.typed,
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
	return w
}

func copyColumnKindForSchema(st store.SchemaType) CopyColumnKind {
	switch st {
	case store.SchemaInteger:
		return CopyColumnInt64
	case store.SchemaNumber, store.SchemaInteger | store.SchemaNumber:
		return CopyColumnFloat64
	case store.SchemaBool:
		return CopyColumnBool
	default:
		return CopyColumnBytes
	}
}

func (s *Session) beginTempCopy(ctx context.Context, tbl *tempTable, name string, cols []string) (*CopyBulkWriter, bool, error) {
	if tbl == nil || !tbl.allowsColumnWrite() {
		return nil, false, nil
	}
	s.conn.temps.beforeWrite()
	mw, ok, err := s.BeginMemoryCopyBulk(ctx, name, cols)
	if err != nil || !ok || mw == nil {
		return nil, ok, err
	}
	return &CopyBulkWriter{session: s, mem: mw}, true, nil
}

// copyInputColumns maps physical fields to caller positions. Use the same
// duplicate check and omission rules for row and wide columnar writers.
type copyInputColumns struct {
	names     []string
	positions bytemap.Table[uint32]
}

func (input *copyInputColumns) init(cols []string) bool {
	if len(cols) <= 16 {
		input.names = cols
		for i, name := range cols {
			if slices.Contains(cols[:i], name) {
				return false
			}
		}
	} else {
		input.positions.Reserve(len(cols))
		for i, name := range cols {
			if _, dup := input.positions.PutString(name, uint32(i)); dup {
				return false
			}
		}
	}
	return true
}

func (input *copyInputColumns) position(name string) int {
	if input.names != nil {
		return slices.Index(input.names, name)
	}
	if i, ok := input.positions.GetString(name); ok {
		return int(i)
	}
	return -1
}

func (layout *transactionTableLayout) copyPrimaryName() string {
	if k, ok := unescapeTopLevelPointerKey(layout.primaryKey); ok {
		return k
	}
	return layout.primaryKey
}

// copyTableLocked registers the statement cut after checking writer
// eligibility. Only row writers need a snapshot for duplicate checks.
func (t *tx) copyTableLocked(layout transactionTableLayout, withSnapshot bool) (*txTable, error) {
	if state := t.tables.get(layout.name); state != nil {
		return state, nil
	}
	state := t.conn.borrowTable(layout.name)
	if state == nil {
		state = new(txTable)
	}
	state.reset(layout.name, layout, true)
	state.conflicts = &layout.incarnation.conflicts
	if withSnapshot {
		if collection := layout.incarnation.collection; collection != nil {
			if state.snapshot == nil {
				state.snapshot = new(durable.Snapshot)
			}
			if err := collection.SnapshotInto(state.snapshot); err != nil {
				return nil, err
			}
		} else {
			state.snapshot = nil
		}
	}
	t.ensureTables()
	state.conflictRevision = state.conflicts.begin()
	state.statementRevision = state.conflictRevision
	t.tables.set(layout.name, state)
	return state, nil
}

// checkCopyColumnNotNull validates that a non-nullable CopyColumnBatch has no
// NULL bits set across [0, rows). Pass an empty tableName to omit the relation
// suffix in the error message.
func checkCopyColumnNotNull(cb *CopyColumnBatch, rows int, colName, tableName string) error {
	if cb.NullCount == 0 {
		return nil
	}
	for r := range rows {
		if cb.IsNull(r) {
			if tableName == "" {
				return fmt.Errorf("null value in column %q violates not-null constraint", colName)
			}
			return fmt.Errorf("null value in column %q of relation %q violates not-null constraint", colName, tableName)
		}
	}
	return nil
}

func appendOrderedCopyPKNumber(dst, nb []byte, maxKeyBytes int) ([]byte, error) {
	if sz, ok := orderedkey.NumberEncodedSize(nb); !ok || sz > maxKeyBytes {
		return dst, durable.ErrKeyTooLarge
	}
	dst, _ = orderedkey.AppendNumber(dst, nb, orderedkey.Ascending)
	return dst, nil
}

func appendOrderedCopyPKBytes(dst, raw []byte, maxKeyBytes int) ([]byte, error) {
	if len(raw)+2 > maxKeyBytes {
		return dst, durable.ErrKeyTooLarge
	}
	start := len(dst)
	var ok bool
	dst, ok = orderedkey.AppendString(dst, raw, orderedkey.Ascending)
	if !ok {
		return dst[:start], fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
	}
	if len(dst)-start > maxKeyBytes {
		return dst[:start], durable.ErrKeyTooLarge
	}
	return dst, nil
}

func (state *txTable) stageCopySpill(keyArena, docArena []byte, keyOffs, docOffs []uint32, rows int, rev uint64) error {
	set := state.writes.Spill()
	for r := range rows {
		ks := byteview.String(keyArena[keyOffs[r]:keyOffs[r+1]])
		doc := docArena[docOffs[r]:docOffs[r+1]:docOffs[r+1]]
		if _, existed, err := set.Put(ks, doc, false, false, rev); err != nil {
			return err
		} else if !existed {
			state.writes.AddDelta(1)
		}
	}
	return nil
}
