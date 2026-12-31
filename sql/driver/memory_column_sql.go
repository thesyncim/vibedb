package driver

import (
	"context"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// These are admission thresholds for an encoding, never SQL limits.
const maxColumnTextBytes = 256

func classifyMemoryColumnField(field *schemaFieldMeta, name, primaryKey string) (lo, hi int64, isText, isPK bool, docExtra int, ok bool) {
	if field == nil || field.Identity != "" || field.GeneratedExpr != "" || field.DefaultSQL != "" || field.ExactNumeric {
		return 0, 0, false, false, 0, false
	}
	width, limit := classifyTypedSQLType(field.SQLType)
	lo, hi = math.MinInt64, math.MaxInt64
	switch width {
	case typedNone:
		if field.SQLType != "" {
			return 0, 0, false, false, 0, false
		}
	case typedInt2, typedInt4, typedInt8:
		bits := width.integerBits()
		lo, hi = int64(-1)<<(bits-1), int64(1)<<(bits-1)-1
	case typedVarchar:
		hi = int64(limit)
	default:
		return 0, 0, false, false, 0, false
	}
	isPK = field.Path == primaryKey
	switch store.SchemaType(field.Types) &^ store.SchemaNull {
	case store.SchemaInteger:
		return lo, hi, false, isPK, 20, true
	case store.SchemaString:
		return lo, hi, true, isPK, 6*maxColumnTextBytes + 2, true
	default:
		return 0, 0, false, false, 0, false
	}
}

func columnFieldPrefix(i int, name string) []byte {
	sep := byte(',')
	if i == 0 {
		sep = '{'
	}
	return append(appendJSONString([]byte{sep}, name), ':')
}

func (tc *tempCatalog) acquireColumns(schema *schemaMeta) *memoryColumns {
	if tc.recycled != nil && tc.recycled.schema == schema {
		d := tc.recycled
		tc.recycled = nil
		return d
	}
	return nil
}

func (d *memoryColumns) initField(i int, name string, prefix []byte, lo, hi int64, isText, isPK bool) {
	f := &d.fields[i]
	f.name, f.prefix, f.lo, f.hi = name, prefix, lo, hi
	if isPK {
		d.primary = i
		if isText {
			d.keys = &memoryTextKeys{maxBytes: tempMutationLimits().MaxKeyBytes}
		}
	} else if isText {
		f.text = &memoryDictionary{}
	}
}

func (d *memoryColumns) captureMarks(marks *[64]dictionaryMark) []dictionaryMark {
	for i := range d.fields {
		if dict := d.fields[i].text; dict != nil {
			marks[i] = dictionaryMark{uint16(len(dict.values)), uint32(len(dict.raw))}
		}
	}
	return marks[:len(d.fields)]
}

func (t *tempTable) newColumns(insert *sqlast.InsertStmt, order []uint32) *memoryColumns {
	schema := t.meta.Schema
	if schema == nil || len(schema.Fields) != len(order) || len(order) == 0 || len(order) > 64 ||
		store.SchemaType(schema.Root) != store.SchemaObject {
		return nil
	}
	d := &memoryColumns{schema: schema, fields: make([]memoryField, len(order)), primary: -1}
	maxDoc := 1
	for i, j := range order {
		path := insert.Columns[j]
		if len(path.Segments) != 1 || path.Segments[0].IsIndex {
			return nil
		}
		name := path.Segments[0].Key
		if strings.ContainsAny(name, "~/") || i > 0 && d.fields[i-1].name == name {
			return nil
		}
		var field *schemaFieldMeta
		for k := range schema.Fields {
			if schema.Fields[k].Path == "/"+name {
				field = &schema.Fields[k]
				break
			}
		}
		lo, hi, isText, isPK, extra, ok := classifyMemoryColumnField(field, name, t.meta.PrimaryKey)
		if !ok {
			return nil
		}
		// Use the schema's name. The INSERT parser arena may be recycled.
		prefix := columnFieldPrefix(i, name)
		d.initField(i, field.Path[1:], prefix, lo, hi, isText, isPK)
		maxDoc += len(prefix) + extra
	}
	if d.primary < 0 || maxDoc > tempMutationLimits().MaxDocumentBytes {
		return nil
	}
	return d
}

func columnInt(op *sqlast.Operand, args []any) (int64, bool) {
	if op.Kind == sqlast.OperandNumber {
		if op.Text == "-0" {
			return 0, false
		}
		n, err := strconv.ParseInt(op.Text, 10, 64)
		return n, err == nil
	}
	if op.Kind != sqlast.OperandParam {
		return 0, false
	}
	switch x := args[op.Ordinal].(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case *int64:
		if x != nil {
			return *x, true
		}
	case *int:
		if x != nil {
			return int64(*x), true
		}
	}
	return 0, false
}

func columnText(op *sqlast.Operand, args []any) (string, bool) {
	if op.Kind == sqlast.OperandString {
		return op.Text, true
	}
	if op.Kind != sqlast.OperandParam {
		return "", false
	}
	switch x := args[op.Ordinal].(type) {
	case string:
		return x, true
	case *string:
		if x != nil {
			return *x, true
		}
	case []byte:
		if x != nil {
			return byteview.String(x), true
		}
	case *[]byte:
		if x != nil && *x != nil {
			return byteview.String(*x), true
		}
	}
	return "", false
}

func (f *memoryField) encode(op *sqlast.Operand, args []any) (uint64, bool) {
	if f.text != nil {
		s, ok := columnText(op, args)
		if !ok || int64(len(s)) > f.hi || !utf8.ValidString(s) {
			return 0, false
		}
		return f.text.code(s)
	}
	n, ok := columnInt(op, args)
	return uint64(n<<1) ^ uint64(n>>63), ok && n >= f.lo && n <= f.hi
}

func (t *tempTable) allowsColumnWrite() bool {
	return !t.syntheticPK && len(t.primaries) <= 1 && t.materialization == nil &&
		len(t.meta.Checks)+len(t.meta.Triggers) == 0 && (len(t.meta.Indexes) == 0 || !t.asTableWrapper().hasUniqueIndexes()) &&
		len(t.meta.ForeignKeys) == 0 && len(t.fks) == 0 && t.incoming == 0
}

// Only the uncommitted suffix is written. A binding that needs SQL coercion,
// an out-of-order key or a full dictionary defers the entire statement to
// the ordinary writer, including its constraint and error ordering.
func (s *stmt) insertColumns(ctx context.Context, t *tempTable, args []any) (bool, error) {
	in := s.tree.Insert
	m := &t.rows
	if !t.allowsColumnWrite() || in.HasConflictAction() || in.Source != nil || in.Overriding != 0 || len(in.Rows) == 0 ||
		len(in.Columns) == 0 || len(in.Rows[0].Exprs) != 0 || (m.count != 0 && m.columns == nil) {
		return false, nil
	}
	order := s.mutation.InsertFlatFieldOrdinals()
	if len(order) != len(in.Columns) {
		return false, nil
	}
	d := m.columns
	if d == nil {
		d = s.conn.temps.acquireColumns(t.meta.Schema)
	}
	if d == nil {
		if d = t.newColumns(in, order); d == nil {
			return false, nil
		}
	} else {
		if len(order) != len(d.fields) || d.schema != t.meta.Schema {
			return false, nil
		}
		for i, j := range order {
			path := in.Columns[j]
			if len(path.Segments) != 1 || path.Segments[0].IsIndex || path.Segments[0].Key != d.fields[i].name {
				return false, nil
			}
		}
	}
	if d.keys != nil && !d.keys.reserve(m.count+len(in.Rows)) {
		return false, nil
	}
	first := m.first
	var marksBuf [64]dictionaryMark
	marks := d.captureMarks(&marksBuf)
	committed := false
	defer func() {
		if !committed && m.columns != nil {
			d.rewind(m.count, marks)
		}
	}()
	for i := range in.Rows {
		if i != 0 && i%256 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return false, err
			}
		}
		r := &in.Rows[i]
		if len(r.Exprs) != 0 || len(r.Values) != len(order) {
			return false, nil
		}
		key := &r.Values[order[d.primary]]
		at := m.count + i
		if d.keys != nil {
			text, ok := columnText(key, args)
			if !ok || int64(len(text)) > d.fields[d.primary].hi || !utf8.ValidString(text) || !d.keys.insert(text) {
				return false, nil
			}
		} else {
			id, ok := columnInt(key, args)
			if !ok || id < d.fields[d.primary].lo || id > d.fields[d.primary].hi || id <= -1e18 || id >= 1e18 {
				return false, nil
			}
			if at == 0 {
				first = id
			} else if !d.appendID(at, first, id) {
				return false, nil
			}
		}
		for j, slot := range order {
			if j == d.primary {
				continue
			}
			f := &d.fields[j]
			v, ok := f.encode(&r.Values[slot], args)
			if !ok {
				return false, nil
			}
			f.set(at, v)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return false, err
	}
	m.heap, m.unique = nil, nil
	m.columns, m.first, m.count = d, first, m.count+len(in.Rows)
	committed = true
	return true, nil
}

type dictionaryMark struct {
	values uint16
	raw    uint32
}

func (d *memoryColumns) rewind(count int, marks []dictionaryMark) {
	if d.keys != nil {
		d.keys.rewind(count)
	}
	for i := range d.fields {
		length := count
		if i == d.primary {
			length = max(0, count-d.gap)
			if length == 0 {
				d.gap = 0
			}
		}
		pages := (length + columnPageRows - 1) / columnPageRows
		f := &d.fields[i]
		if len(f.pages) > pages {
			clear(f.pages[pages:])
			f.pages = f.pages[:pages]
		}
		if dict := f.text; dict != nil {
			tail := dict.values[marks[i].values:]
			for _, cell := range tail {
				s, _ := cell.Text()
				dict.codes.DeleteString(s)
			}
			clear(tail)
			dict.values = dict.values[:marks[i].values]
			dict.raw = dict.raw[:marks[i].raw]
		}
	}
}

func (d *memoryColumns) index(name string) int {
	for i := range d.fields {
		if d.fields[i].name == name {
			return i
		}
	}
	return -1
}

func (m *memoryRows) supportsFastColumnExec() bool {
	return m != nil && m.columns != nil && m.count > 0
}

func (m *memoryRows) decodeInt64ColumnInto(col int, dst []int64) ([]int64, bool) {
	if m == nil || m.columns == nil {
		return dst, false
	}
	return m.columns.decodeInt64Into(col, m.first, m.count, dst)
}

func (m *memoryRows) columnPoint(where *sqlast.Expr, args []any) (int, bool) {
	if where == nil || where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq || where.Negated ||
		where.Subquery != nil || where.RightPath != nil {
		return 0, false
	}
	if k := m.columns.keys; k != nil {
		key, ok := columnText(&where.Value, args)
		if !ok || !utf8.ValidString(key) {
			return 0, false
		}
		return k.lookup(key), true
	}
	id, ok := columnInt(&where.Value, args)
	return m.columnRow(id), ok
}

// Accept only an exact primary-key equality, without a residual predicate,
// ordering, limit, RETURNING, generated values or unique index checks.
func (s *stmt) updateColumns(ctx context.Context, t *tempTable, args []any) (int64, bool, error) {
	u := s.tree.Update
	m := &t.rows
	d := m.columns
	if !t.allowsColumnWrite() || t.meta.Schema != d.schema || len(u.Assignments) != 1 || u.Limit != nil ||
		len(u.OrderBy) != 0 || u.Returning != nil || s.mutation.HasUpdateExpressions() {
		return 0, false, nil
	}
	a := &u.Assignments[0]
	if a.Expr != nil {
		return 0, false, nil
	}
	k := d.index(a.Column)
	if k < 0 || k == d.primary {
		return 0, false, nil
	}
	row, ok := m.columnPoint(u.Filter.Where, args)
	if !ok {
		return 0, false, nil
	}
	if row < 0 {
		// Even a miss must validate the SET arguments through the normal
		// binder, which may reject a malformed value independently of rows.
		return 0, false, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return 0, false, err
	}
	value, ok := d.fields[k].encode(&a.Value, args)
	if !ok {
		return 0, false, nil
	}
	m.heap, m.unique = nil, nil
	d.fields[k].set(row, value)
	return 1, true, nil
}

type columnProjection struct {
	schema  *schemaMeta
	slots   []int
	cells   []query.Cell
	result  query.Result
	scratch []byte
}

func (s *stmt) prepareColumnProjection(t *tempTable) *columnProjection {
	sel := s.tree.Select
	if !plainTableRead(sel) || sel.With != nil || sel.Set != nil || sel.Extensions != nil || sel.LockMode != 0 ||
		sel.Limit != nil || sel.Offset != nil || sel.Correlation != nil || len(sel.Columns) != len(s.query.Columns()) {
		return nil
	}
	d := t.rows.columns
	n := len(sel.Columns)
	var slots [64]int
	if n > len(slots) {
		return nil
	}
	for i, c := range sel.Columns {
		if len(c.Path.Segments) != 1 || c.Path.Segments[0].IsIndex {
			return nil
		}
		slot := d.index(c.Path.Segments[0].Key)
		if slot < 0 {
			return nil
		}
		slots[i] = slot
	}
	tc := s.conn.temps
	p := tc.spareProjection
	tc.spareProjection = nil
	if (p == nil || cap(p.slots) < n) && n <= 2 {
		// A point lookup needs one cell per projected column. Keep narrow
		// projections together, including enough room for both int64 spellings.
		p = new(smallColumnProjection).bind()
	} else if p == nil || cap(p.slots) < n {
		p = &columnProjection{slots: make([]int, n), cells: make([]query.Cell, n), scratch: make([]byte, 0, 20*n)}
		p.result.Columns = make([]query.ResultColumn, n)
	}
	p.schema = t.meta.Schema
	p.slots = p.slots[:n]
	copy(p.slots, slots[:n])
	p.result.Columns = p.result.Columns[:n]
	for i, header := range s.query.Columns() {
		p.result.Columns[i] = query.ResultColumn{Header: header, Cells: p.cells[i : i : i+1]}
	}
	return p
}

func (s *stmt) queryColumns(t *tempTable, args []any) (query.Cursor, bool, error) {
	m := &t.rows
	d := m.columns
	opts := &s.conn.exec.Options
	if d.schema != t.meta.Schema || opts.ResultBytes > 0 || opts.Cancel.Canceled() {
		return query.Cursor{}, false, nil
	}
	row, ok := m.columnPoint(s.tree.Select.Where, args)
	if !ok {
		return query.Cursor{}, false, nil
	}
	p := s.projection
	if p == nil || p.schema != t.meta.Schema {
		p = s.prepareColumnProjection(t)
		if p == nil {
			return query.Cursor{}, false, nil
		}
		s.projection = p
	}
	n := 0
	if row >= 0 {
		n = 1
	}
	p.result.RowCount = n
	scratch := p.scratch[:0]
	var textKey query.Cell
	for i, slot := range p.slots {
		col := &p.result.Columns[i]
		col.Cells = col.Cells[:n]
		if n == 0 {
			continue
		}
		f := &d.fields[slot]
		if f.text != nil {
			col.Cells[0] = f.text.values[f.code(row)]
			continue
		}
		if slot == d.primary && d.keys != nil {
			if textKey.Kind() != query.TypeString {
				start := len(scratch)
				scratch = d.keys.appendKey(scratch, row)
				var err error
				scratch, textKey, err = query.AppendTextCell(scratch, byteview.String(scratch[start:]))
				if err != nil {
					return query.Cursor{}, true, err
				}
			}
			col.Cells[0] = textKey
			continue
		}
		scratch, col.Cells[0] = query.AppendInt64Cell(scratch, d.integer(slot, row, m.first))
	}
	p.scratch = scratch[:0]
	cursor, err := query.NewResultCursor(&p.result)
	return cursor, true, err
}

type smallColumnProjection struct {
	columnProjection
	indexes [2]int
	values  [2]query.Cell
	columns [2]query.ResultColumn
	raw     [40]byte
}

func (small *smallColumnProjection) bind() *columnProjection {
	p := &small.columnProjection
	p.slots = small.indexes[:]
	p.cells = small.values[:]
	p.result.Columns = small.columns[:]
	p.scratch = small.raw[:0]
	return p
}
