package driver

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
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
	lo, hi    int64
	schemaTyp store.SchemaType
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
	if s == nil || s.conn == nil || s.conn.temps == nil || len(cols) == 0 {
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
	if len(schema.Fields) != len(cols) || len(cols) > 64 ||
		store.SchemaType(schema.Root) != store.SchemaObject {
		return nil, false, nil
	}
	m := &tbl.rows
	if m.count != 0 && m.columns == nil {
		return nil, false, nil
	}

	var seen bytemap.Table[int]
	useSeenMap := len(cols) > 16
	if useSeenMap {
		seen.Reserve(len(cols))
		for i, name := range cols {
			if _, dup := seen.GetString(name); dup {
				return nil, false, nil
			}
			seen.PutString(name, i)
		}
	} else {
		for i := range cols {
			for j := range i {
				if cols[j] == cols[i] {
					return nil, false, nil
				}
			}
		}
	}

	meta := make([]memoryBulkCol, 0, len(schema.Fields))
	pkIdx := -1
	maxDoc := 1
	for i := range schema.Fields {
		f := &schema.Fields[i]
		fName, okPath := unescapeTopLevelPointerKey(f.Path)
		if !okPath || strings.ContainsAny(fName, "~/") {
			return nil, false, nil
		}
		if f.Identity != "" || f.GeneratedExpr != "" || f.DefaultSQL != "" || f.ExactNumeric {
			return nil, false, nil
		}
		width, limit := classifyTypedSQLType(f.SQLType)
		if f.SQLType != "" && width < typedInt2 && width != typedVarchar {
			return nil, false, nil
		}
		inIdx := -1
		if useSeenMap {
			var ok bool
			inIdx, ok = seen.GetString(fName)
			if !ok {
				return nil, false, nil
			}
		} else {
			for j, name := range cols {
				if name == fName {
					inIdx = j
					break
				}
			}
			if inIdx < 0 {
				return nil, false, nil
			}
		}
		st := store.SchemaType(f.Types) &^ store.SchemaNull
		lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
		if width >= typedInt2 {
			bits := width.integerBits()
			lo, hi = int64(-1)<<(bits-1), int64(1)<<(bits-1)-1
		} else if width == typedVarchar {
			hi = int64(limit)
		}
		isPK := f.Path == tbl.meta.PrimaryKey
		var isText, isTextPK bool
		switch st {
		case store.SchemaInteger:
			maxDoc += 20
		case store.SchemaString:
			isText = true
			if isPK {
				isTextPK = true
			}
			maxDoc += 6*maxColumnTextBytes + 2
		default:
			return nil, false, nil
		}
		if isPK {
			pkIdx = len(meta)
		}
		meta = append(meta, memoryBulkCol{
			inputIdx:  inIdx,
			name:      fName,
			isText:    isText,
			isPK:      isPK,
			isTextPK:  isTextPK,
			lo:        lo,
			hi:        hi,
			schemaTyp: st,
		})
	}
	if pkIdx < 0 {
		return nil, false, nil
	}

	// Sort strictly ascending by column name to match memoryColumns layout.
	for i := 1; i < len(meta); i++ {
		j := i
		for j > 0 && meta[j-1].name > meta[j].name {
			meta[j-1], meta[j] = meta[j], meta[j-1]
			j--
		}
	}
	for i := range meta {
		sep := byte(',')
		if i == 0 {
			sep = '{'
		}
		meta[i].prefix = append(appendJSONString([]byte{sep}, meta[i].name), ':')
		meta[i].fieldIdx = i
		maxDoc += len(meta[i].prefix)
	}
	if maxDoc > tempMutationLimits().MaxDocumentBytes {
		return nil, false, nil
	}

	d := m.columns
	if d == nil {
		if tc := s.conn.temps; tc.recycled != nil && tc.recycled.schema == schema {
			d, tc.recycled = tc.recycled, nil
		}
	}
	if d == nil {
		d = &memoryColumns{schema: schema, fields: make([]memoryField, len(meta)), primary: -1}
		for i := range meta {
			mc := &meta[i]
			f := &d.fields[i]
			f.name = mc.name
			f.prefix = mc.prefix
			f.lo, f.hi = mc.lo, mc.hi
			if mc.isPK {
				d.primary = i
				if mc.isTextPK {
					d.keys = &memoryTextKeys{maxBytes: tempMutationLimits().MaxKeyBytes}
				}
			} else if mc.isText {
				f.text = &memoryDictionary{codes: make(map[string]byte)}
			}
		}
		if d.primary < 0 {
			return nil, false, nil
		}
		m.columns = d
	} else {
		if d.schema != schema || len(d.fields) != len(meta) {
			return nil, false, nil
		}
		for i := range meta {
			if d.fields[i].name != meta[i].name {
				return nil, false, nil
			}
		}
	}

	return &MemoryCopyBulkWriter{
		session:    s,
		tbl:        tbl,
		cols:       meta,
		firstBatch: true,
	}, true, nil
}

// cutText reads the column's text in row and enforces its VARCHAR(n).
func (mc *memoryBulkCol) cutText(cb *CopyColumnBatch, row int) ([]byte, error) {
	raw := cb.BytesAt(row)
	if int64(len(raw)) <= mc.hi {
		return raw, nil
	}
	return cutText(&typedColumn{key: mc.name, kind: typedVarchar, dim: int(mc.hi)}, raw)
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
			if mc.isText && cb.Kind != CopyColumnBytes {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", mc.name)
			}
			if !mc.isText && cb.Kind != CopyColumnInt64 {
				return fmt.Errorf("vibedb: COPY column %q kind mismatch", mc.name)
			}
		}
		w.firstBatch = false
	}

	// Fast NOT NULL check over each column's null bitmap.
	for i := range w.cols {
		mc := &w.cols[i]
		cb := &cols[mc.inputIdx]
		if cb.NullCount > 0 {
			for r := range rows {
				if cb.IsNull(r) {
					return fmt.Errorf("null value in column %q of relation %q violates not-null constraint", mc.name, w.tbl.name)
				}
			}
		}
	}

	m := &w.tbl.rows
	if w.unpacked || m.columns == nil {
		return w.writeBatchRows(cols, rows)
	}

	d := m.columns
	if d.keys != nil && !d.keys.reserve(m.count+rows) {
		return w.unpackAndWriteBatch(cols, rows)
	}

	prevCount := m.count
	prevFirst := m.first
	prevGap := d.gap
	var marks [64]dictionaryMark
	for i := range d.fields {
		if dict := d.fields[i].text; dict != nil {
			marks[i] = dictionaryMark{uint16(len(dict.values)), uint32(len(dict.raw))}
		}
	}
	committed := false
	defer func() {
		if !committed && m.columns == d {
			d.rewind(prevCount, marks[:len(d.fields)])
			d.gap = prevGap
			m.first = prevFirst
			m.count = prevCount
		}
	}()

	first := m.first
	pkCol := &w.cols[d.primary]
	pkBatch := &cols[pkCol.inputIdx]

	for r := range rows {
		at := prevCount + r
		if d.keys != nil {
			raw, err := pkCol.cutText(pkBatch, r)
			if err != nil {
				return err
			}
			if !utf8.Valid(raw) {
				return fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
			}
			keyStr := byteview.String(raw)
			if len(raw) > maxPageKeyBytes {
				d.rewind(prevCount, marks[:len(d.fields)])
				d.gap = prevGap
				m.first = prevFirst
				m.count = prevCount
				committed = true
				return w.unpackAndWriteBatch(cols, rows)
			}
			if !d.keys.insert(keyStr) {
				return fmt.Errorf("duplicate key value violates unique constraint %q", w.tbl.name+"_pkey")
			}
		} else {
			id := pkBatch.Ints[r]
			if id < pkCol.lo || id > pkCol.hi {
				return fmt.Errorf("integer out of range in column %q of relation %q", pkCol.name, w.tbl.name)
			}
			if id <= -1e18 || id >= 1e18 {
				d.rewind(prevCount, marks[:len(d.fields)])
				d.gap = prevGap
				m.first = prevFirst
				m.count = prevCount
				committed = true
				return w.unpackAndWriteBatch(cols, rows)
			}
			if at == 0 {
				first = id
			} else if !d.appendID(at, first, id) {
				// Distinguish duplicate key from valid unsorted integer PK.
				if d.idMatches(at-1, first, id) {
					return fmt.Errorf("duplicate key value violates unique constraint %q", w.tbl.name+"_pkey")
				}
				d.rewind(prevCount, marks[:len(d.fields)])
				d.gap = prevGap
				m.first = prevFirst
				m.count = prevCount
				committed = true
				return w.unpackAndWriteBatch(cols, rows)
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
				raw, err := mc.cutText(cb, r)
				if err != nil {
					return err
				}
				if !utf8.Valid(raw) {
					return fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
				}
				code, ok := f.text.code(byteview.String(raw))
				if !ok {
					d.rewind(prevCount, marks[:len(d.fields)])
					d.gap = prevGap
					m.first = prevFirst
					m.count = prevCount
					committed = true
					return w.unpackAndWriteBatch(cols, rows)
				}
				f.set(at, code)
			} else {
				v := cb.Ints[r]
				if v < mc.lo || v > mc.hi {
					return fmt.Errorf("integer out of range in column %q of relation %q", mc.name, w.tbl.name)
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

func (d *memoryColumns) idMatches(last int, first, id int64) bool {
	if last < 0 {
		return false
	}
	if d.id(last, first) == id {
		return true
	}
	if d.gap == 0 || id-first < int64(d.gap) {
		return id >= first && id-first <= int64(last)
	}
	lo, hi := d.gap, last+1
	for lo < hi {
		mid := lo + (hi-lo)/2
		k := d.id(mid, first)
		if k < id {
			lo = mid + 1
		} else if k > id {
			hi = mid
		} else {
			return true
		}
	}
	return false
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
	for r := range rows {
		key := w.keyBuf[:0]
		doc := w.docBuf[:0]
		pkMC := &w.cols[pkIdx]
		pkCB := &cols[pkMC.inputIdx]
		if pkMC.isTextPK {
			raw, err := pkMC.cutText(pkCB, r)
			if err != nil {
				return err
			}
			if !utf8.Valid(raw) {
				return fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
			}
			var ok bool
			key, ok = orderedkey.AppendString(key, raw, orderedkey.Ascending)
			if !ok {
				return fmt.Errorf("key too large in column %q of relation %q", pkMC.name, w.tbl.name)
			}
		} else {
			v := pkCB.Ints[r]
			if v < pkMC.lo || v > pkMC.hi {
				return fmt.Errorf("integer out of range in column %q of relation %q", pkMC.name, w.tbl.name)
			}
			var num [20]byte
			key, _ = orderedkey.AppendNumber(key, strconv.AppendInt(num[:0], v, 10), orderedkey.Ascending)
		}
		if _, existing := m.probe(byteview.String(key)); existing >= 0 {
			return fmt.Errorf("duplicate key value violates unique constraint %q", w.tbl.name+"_pkey")
		}
		for i := range w.cols {
			mc := &w.cols[i]
			cb := &cols[mc.inputIdx]
			doc = append(doc, mc.prefix...)
			if mc.isText {
				raw, err := mc.cutText(cb, r)
				if err != nil {
					return err
				}
				if !utf8.Valid(raw) {
					return fmt.Errorf("invalid byte sequence for encoding \"UTF8\"")
				}
				doc = appendJSONString(doc, byteview.String(raw))
			} else {
				v := cb.Ints[r]
				if v < mc.lo || v > mc.hi {
					return fmt.Errorf("integer out of range in column %q of relation %q", mc.name, w.tbl.name)
				}
				doc = strconv.AppendInt(doc, v, 10)
			}
		}
		doc = append(doc, '}')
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
