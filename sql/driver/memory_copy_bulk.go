package driver

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

// MemoryCopyBulkWriter ingests column-major CopyColumnBatch slabs directly into
// an in-memory or temp table (*tempTable), avoiding per-row []any boxing and
// SQL INSERT AST walking while enforcing NOT NULL, integer width bounds, UTF-8,
// and duplicate-primary-key checks atomically per batch.
type MemoryCopyBulkWriter struct {
	session    *Session
	tbl        *tempTable
	cols       []memoryBulkCol
	firstBatch bool
	closed     bool
	unpacked   bool

	// Reusable scratch used only when falling back to memoryRows for unsorted PKs.
	keyBuf []byte
	docBuf []byte
}

type memoryBulkCol struct {
	inputIdx  int
	fieldIdx  int
	name      string
	prefix    []byte
	isText    bool
	isPK      bool
	isTextPK  bool
	nullable  bool
	lo, hi    int64
	schemaTyp store.SchemaType
}

func dupPKError(tableName string) error {
	return fmt.Errorf("duplicate key value violates unique constraint %q", tableName+"_pkey")
}

// BeginMemoryCopyBulk prepares a direct column-major bulk COPY writer for an
// in-memory database table (OpenMemory / NewMemorySession) or a session temp
// table. Returns (nil, false, nil) when the table is missing or requires the
// general SQL INSERT path (composite PK, defaults, generated/identity columns,
// checks, triggers, unique indexes, foreign keys, views, or non-integer/text
// column types).
//
// Note: Durable non-temp tables continue to use Session.BeginCopyBulk.
func (s *Session) BeginMemoryCopyBulk(ctx context.Context, tableName string, cols []string) (*MemoryCopyBulkWriter, bool, error) {
	if s == nil || s.conn == nil || s.conn.temps == nil || len(cols) == 0 || s.conn.isReadOnlyTx() {
		return nil, false, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, false, err
	}
	tbl, _, _ := s.conn.temps.lookup(tableName)
	if tbl == nil || !tbl.allowsColumnWrite() || tbl.meta == nil || tbl.meta.Schema == nil {
		return nil, false, nil
	}
	schema := tbl.meta.Schema
	if len(schema.Fields) != len(cols) || len(cols) > 64 || store.SchemaType(schema.Root) != store.SchemaObject {
		return nil, false, nil
	}
	m := &tbl.rows
	if m.count != 0 && m.columns == nil {
		return nil, false, nil
	}
	var input copyInputColumns
	if !input.init(cols) {
		return nil, false, nil
	}
	meta := make([]memoryBulkCol, 0, len(schema.Fields))
	pkIdx, maxDoc := -1, 1
	for i := range schema.Fields {
		f := &schema.Fields[i]
		fName, okPath := unescapeTopLevelPointerKey(f.Path)
		if !okPath || strings.ContainsAny(fName, "~/") {
			return nil, false, nil
		}
		inIdx := input.position(fName)
		if inIdx < 0 {
			return nil, false, nil
		}
		lo, hi, isText, isPK, extra, ok := classifyMemoryColumnField(f, fName, tbl.meta.PrimaryKey)
		if !ok {
			return nil, false, nil
		}
		maxDoc += extra
		if isPK {
			pkIdx = len(meta)
		}
		st := store.SchemaType(f.Types)
		nullable := !isPK && !f.Required && (st&store.SchemaNull) != 0
		meta = append(meta, memoryBulkCol{
			inputIdx: inIdx, name: fName, isText: isText, isPK: isPK, isTextPK: isText && isPK,
			nullable: nullable, lo: lo, hi: hi, schemaTyp: st &^ store.SchemaNull,
		})
	}
	if pkIdx < 0 {
		return nil, false, nil
	}
	// Sort strictly ascending by column name to match memoryColumns layout.
	slices.SortFunc(meta, func(a, b memoryBulkCol) int { return strings.Compare(a.name, b.name) })
	for i := range meta {
		meta[i].prefix, meta[i].fieldIdx = columnFieldPrefix(i, meta[i].name), i
		maxDoc += len(meta[i].prefix)
	}
	if maxDoc > tempMutationLimits().MaxDocumentBytes {
		return nil, false, nil
	}

	d := m.columns
	acquired := false
	if d == nil {
		d = s.conn.temps.acquireColumns(schema)
		acquired = d != nil
	}
	if d == nil {
		d = &memoryColumns{schema: schema, fields: make([]memoryField, len(meta)), primary: -1}
		for i := range meta {
			mc := &meta[i]
			d.initField(i, mc.name, mc.prefix, mc.lo, mc.hi, mc.isText, mc.isPK)
		}
		if d.primary < 0 {
			return nil, false, nil
		}
		m.columns = d
	} else {
		if d.schema != schema || len(d.fields) != len(meta) {
			if acquired {
				s.conn.temps.recycled = d
			}
			return nil, false, nil
		}
		for i := range meta {
			if d.fields[i].name != meta[i].name {
				if acquired {
					s.conn.temps.recycled = d
				}
				return nil, false, nil
			}
		}
		m.columns = d
	}
	s.conn.temps.beforeWrite()
	return &MemoryCopyBulkWriter{session: s, tbl: tbl, cols: meta, firstBatch: true}, true, nil
}

// readValidText reads the column's text in row, enforces VARCHAR(n), and validates UTF-8.
func (mc *memoryBulkCol) readValidText(cb *CopyColumnBatch, row int) ([]byte, error) {
	raw := cb.BytesAt(row)
	if int64(len(raw)) > mc.hi {
		var err error
		if raw, err = (&typedColumn{key: mc.name, kind: typedVarchar, dim: int(mc.hi)}).cutText(raw); err != nil {
			return nil, err
		}
	}
	if !utf8.Valid(raw) {
		return nil, fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
	}
	return raw, nil
}

func (mc *memoryBulkCol) checkIntRange(v int64, tableName string) error {
	if v < mc.lo || v > mc.hi {
		return fmt.Errorf("integer out of range in column %q of relation %q", mc.name, tableName)
	}
	return nil
}

// WriteBatch appends one column-major batch into the owning tempTable.
// All constraint checks are applied atomically for the batch: on any error the
// table is rewound to its pre-batch state.
func (w *MemoryCopyBulkWriter) WriteBatch(cols []CopyColumnBatch, rows int) error {
	if w == nil || w.closed || rows == 0 {
		return nil
	}
	if w.firstBatch {
		for i := range w.cols {
			mc := &w.cols[i]
			cb := &cols[mc.inputIdx]
			if mc.isText && cb.Kind != CopyColumnBytes || !mc.isText && cb.Kind != CopyColumnInt64 {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", mc.name)
			}
		}
		w.firstBatch = false
	}

	// Fast NOT NULL check over each non-nullable column's null bitmap; detect
	// NULL values in nullable columns so we unpack out of memoryColumns.
	hasNullableNulls := false
	for i := range w.cols {
		mc := &w.cols[i]
		cb := &cols[mc.inputIdx]
		if !mc.nullable {
			if err := checkCopyColumnNotNull(cb, rows, mc.name, w.tbl.name); err != nil {
				return err
			}
			continue
		}
		if !hasNullableNulls && cb.NullCount > 0 {
			for r := range rows {
				if cb.IsNull(r) {
					hasNullableNulls = true
					break
				}
			}
		}
	}

	m := &w.tbl.rows
	if w.unpacked || m.columns == nil {
		return w.writeBatchRows(cols, rows)
	}
	if hasNullableNulls {
		return w.unpackAndWriteBatch(cols, rows)
	}

	d := m.columns
	if d.keys != nil && !d.keys.reserve(m.count+rows) {
		return w.unpackAndWriteBatch(cols, rows)
	}

	prevCount, prevFirst, prevGap := m.count, m.first, d.gap
	var marksBuf [64]dictionaryMark
	marks := d.captureMarks(&marksBuf)
	rewind := func() {
		d.rewind(prevCount, marks)
		d.gap, m.first, m.count = prevGap, prevFirst, prevCount
	}
	committed := false
	defer func() {
		if !committed && m.columns == d {
			rewind()
		}
	}()
	fallback := func() error {
		rewind()
		committed = true
		return w.unpackAndWriteBatch(cols, rows)
	}

	first := m.first
	pkCol := &w.cols[d.primary]
	pkBatch := &cols[pkCol.inputIdx]

	for r := range rows {
		at := prevCount + r
		if d.keys != nil {
			raw, err := pkCol.readValidText(pkBatch, r)
			if err != nil {
				return err
			}
			if len(raw) > maxPageKeyBytes {
				return fallback()
			}
			if !d.keys.insert(byteview.String(raw)) {
				return dupPKError(w.tbl.name)
			}
		} else {
			id := pkBatch.Ints[r]
			if err := pkCol.checkIntRange(id, w.tbl.name); err != nil {
				return err
			}
			if id <= -1e18 || id >= 1e18 {
				return fallback()
			}
			if at == 0 {
				first = id
			} else if !d.appendID(at, first, id) {
				// Distinguish duplicate key from valid unsorted integer PK.
				if d.idRow(first, at, id) >= 0 {
					return dupPKError(w.tbl.name)
				}
				return fallback()
			}
		}

		for i := range w.cols {
			if i == d.primary {
				continue
			}
			mc := &w.cols[i]
			f := &d.fields[i]
			cb := &cols[mc.inputIdx]
			if mc.isText {
				raw, err := mc.readValidText(cb, r)
				if err != nil {
					return err
				}
				code, ok := f.text.code(byteview.String(raw))
				if !ok {
					return fallback()
				}
				f.set(at, code)
			} else {
				v := cb.Ints[r]
				if err := mc.checkIntRange(v, w.tbl.name); err != nil {
					return err
				}
				f.set(at, uint64(v<<1)^uint64(v>>63))
			}
		}
	}

	m.heap, m.unique = nil, nil
	m.first = first
	m.count = prevCount + rows
	committed = true
	return nil
}

func (w *MemoryCopyBulkWriter) unpackAndWriteBatch(cols []CopyColumnBatch, rows int) error {
	m := &w.tbl.rows
	if m.columns != nil {
		m.unpack()
	}
	w.unpacked = true
	return w.writeBatchRows(cols, rows)
}

func (w *MemoryCopyBulkWriter) writeBatchRows(cols []CopyColumnBatch, rows int) error {
	m := &w.tbl.rows
	prevRows := m.clone()
	pkIdx := -1
	for i := range w.cols {
		if w.cols[i].isPK {
			pkIdx = i
			break
		}
	}
	if pkIdx < 0 {
		return fmt.Errorf("vibedb: missing primary key on table %q", w.tbl.name)
	}
	committed := false
	defer func() {
		if !committed {
			*m = prevRows
		}
	}()
	if len(m.slots) == 0 {
		size := 8
		for size*3/4 < m.count+rows {
			size *= 2
		}
		m.rebuild(size)
	}
	limits := tempMutationLimits()
	for r := range rows {
		key := w.keyBuf[:0]
		doc := w.docBuf[:0]
		pkMC := &w.cols[pkIdx]
		pkCB := &cols[pkMC.inputIdx]
		if pkMC.isTextPK {
			raw, err := pkMC.readValidText(pkCB, r)
			if err != nil {
				return err
			}
			if len(raw)+2 > limits.MaxKeyBytes {
				return durable.ErrKeyTooLarge
			}
			var ok bool
			key, ok = orderedkey.AppendString(key, raw, orderedkey.Ascending)
			if !ok {
				return fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
			}
			if len(key) > limits.MaxKeyBytes {
				return durable.ErrKeyTooLarge
			}
		} else {
			v := pkCB.Ints[r]
			if err := pkMC.checkIntRange(v, w.tbl.name); err != nil {
				return err
			}
			var num [24]byte
			nb := strconv.AppendInt(num[:0], v, 10)
			if sz, ok := orderedkey.NumberEncodedSize(nb); !ok || sz > limits.MaxKeyBytes {
				return durable.ErrKeyTooLarge
			}
			key, _ = orderedkey.AppendNumber(key, nb, orderedkey.Ascending)
		}
		if _, existing := m.probe(byteview.String(key)); existing >= 0 {
			return dupPKError(w.tbl.name)
		}
		for i := range w.cols {
			mc := &w.cols[i]
			cb := &cols[mc.inputIdx]
			doc = append(doc, mc.prefix...)
			if cb.NullCount > 0 && cb.IsNull(r) {
				if !mc.nullable {
					return fmt.Errorf("null value in column %q of relation %q violates not-null constraint", mc.name, w.tbl.name)
				}
				doc = append(doc, "null"...)
				continue
			}
			if mc.isText {
				raw, err := mc.readValidText(cb, r)
				if err != nil {
					return err
				}
				doc = appendJSONString(doc, byteview.String(raw))
			} else {
				v := cb.Ints[r]
				if err := mc.checkIntRange(v, w.tbl.name); err != nil {
					return err
				}
				doc = strconv.AppendInt(doc, v, 10)
			}
		}
		doc = append(doc, '}')
		if limits.MaxDocumentBytes > 0 && len(doc) > limits.MaxDocumentBytes {
			return durable.ErrDocumentTooLarge
		}
		w.keyBuf = key
		w.docBuf = doc
		m.insert(string(key), doc)
	}
	m.heap, m.unique = nil, nil
	committed = true
	return nil
}

// Close releases temporary scratch buffers retained on w.
func (w *MemoryCopyBulkWriter) Close() {
	if w == nil || w.closed {
		return
	}
	w.closed = true
	w.keyBuf = nil
	w.docBuf = nil
}
