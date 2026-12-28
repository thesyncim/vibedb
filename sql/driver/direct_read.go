package driver

import (
	"bytes"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// directRead answers a SELECT of columns by the integer primary key of a row
// table, one key or a range of them, with rows encoded for the wire straight
// from the stored columns.
type directRead struct {
	epoch *catalogLayoutEpoch // the tables that it was planned for
	table *durable.Table      // nil when the statement needs the executor

	key   string
	value sqlast.Operand // the key, unless there are bounds
	cols  []string

	computed *computedArgs // the parameters that the statement computes

	bounds []directBound // of a range of keys
	limit  *sqlast.Operand

	vals    []durable.PointFieldValue
	scratch *durable.PointFieldScratch
	doc     []byte // a row that has not reached the columns yet
	text    []byte

	span         *durable.FieldRangeScratch
	lower, upper []byte

	// The range being read.
	out     []byte
	start   int
	rows    int64
	oids    []int32
	formats []int16
}

// directBound is one side of a range of keys.
type directBound struct {
	op    sqlast.CmpOp
	value sqlast.Operand
}

const (
	// directRangeBytes is how much of a reply is worth holding back until the
	// rows turn out to be of one moment. The executor streams longer ones.
	directRangeBytes = 32 << 10
	// directRangeAttempts is how often a range is read again after a write
	// moved its rows.
	directRangeAttempts = 4
)

// directRead returns the plan of s for the current tables.
func (s *stmt) directRead() *directRead {
	db := s.conn.db
	if db.closedAtomic.Load() {
		return nil
	}
	epoch := db.layoutEpoch.Load()
	if epoch == nil {
		return nil
	}
	d := s.direct
	if d == nil || d.epoch != epoch {
		db.mu.RLock()
		prev := d
		d = &directRead{epoch: db.layoutEpoch.Load()}
		if t := db.tables.get(s.tree.Select.From[0].Name); t != nil {
			d.plan(s, t, prev)
		}
		db.mu.RUnlock()
		s.direct = d
	}
	if d.table == nil {
		return nil
	}
	return d
}

func (d *directRead) plan(s *stmt, t *table, prev *directRead) {
	meta, sel := t.meta, s.tree.Select
	if t.collection == nil || meta == nil || meta.Schema == nil || meta.Columnar || meta.isMaterializedView() ||
		meta.PrimaryKey == "" || len(meta.PrimaryKeys) != 0 {
		return
	}
	if from := &sel.From[0]; len(sel.From) != 1 || from.Query != nil || sel.With != nil || sel.Set != nil ||
		sel.Distinct || sel.DistinctGrouped || len(sel.GroupBy) != 0 || sel.Having != nil ||
		len(sel.Windows) != 0 || sel.Offset != nil || sel.LockMode != 0 || sel.Correlation != nil ||
		!strings.HasPrefix(meta.PrimaryKey, "/") {
		return
	}
	key := meta.PrimaryKey[1:]
	d.bounds = appendDirectBounds(d.bounds, sel.Where, key)
	switch {
	case len(d.bounds) == 0:
		return
	case d.bounds[0].op == sqlast.OpEq:
		if len(d.bounds) != 1 || len(sel.OrderBy) != 0 || sel.Limit != nil {
			return
		}
		d.value, d.bounds = d.bounds[0].value, nil
	case len(d.bounds) == 1 && sel.Limit == nil || len(sel.OrderBy) > 1:
		return
	case len(sel.OrderBy) == 1:
		term := &sel.OrderBy[0]
		if name, ok := directColumn(term.Path); !ok || name != key || term.Desc || term.Scalar != nil || term.Output != 0 {
			return
		}
	}
	d.limit = sel.Limit
	var names bytemap.Set
	useNamesSet := len(meta.Schema.Fields) > 16
	if useNamesSet {
		names.Reserve(len(meta.Schema.Fields))
	}
	all := make([]string, 0, len(meta.Schema.Fields))
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if strings.ContainsAny(name, "/~") {
			return
		}
		if name == key && store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaInteger {
			return
		}
		if useNamesSet {
			names.AddString(name)
		}
		all = append(all, name)
	}
	headers := s.query.Columns()
	var cols []string
	for _, c := range sel.Columns {
		if c.Window != nil || c.Scalar != nil || c.Agg != sqlast.AggNone || c.Path == nil {
			return
		}
		if len(c.Path.Segments) == 0 {
			if len(sel.Columns) != 1 || len(headers) != len(all) {
				return
			}
			for i, name := range all {
				if headers[i] != name {
					return
				}
			}
			cols = all
			break
		}
		name, ok := directColumn(c.Path)
		if !ok {
			return
		}
		if useNamesSet {
			if !names.HasString(name) {
				return
			}
		} else if !slices.Contains(all, name) {
			return
		}
		cols = append(cols, name)
	}
	if len(cols) == 0 || len(cols) > dirtyJSONMaxProjCols || len(cols) != len(headers) {
		return
	}
	d.key, d.cols, d.computed = key, cols, s.computed
	if d.bounds == nil {
		if prev != nil && cap(prev.vals) >= len(cols) {
			d.vals = prev.vals[:len(cols)]
		} else {
			d.vals = make([]durable.PointFieldValue, len(cols))
		}
		if prev != nil && prev.scratch != nil {
			d.scratch = prev.scratch
		} else {
			d.scratch = new(durable.PointFieldScratch)
		}
		d.scratch.KeepRaw = true
		if prev != nil {
			d.doc = prev.doc[:0]
			d.text = prev.text[:0]
		}
	} else {
		if prev != nil && prev.span != nil {
			d.span = prev.span
		} else {
			d.span = new(durable.FieldRangeScratch)
		}
		if prev != nil {
			d.lower = prev.lower[:0]
			d.upper = prev.upper[:0]
			d.text = prev.text[:0]
		}
	}
	d.table = t.collection
}

// appendDirectBounds adds the comparisons of key with a value that w is made
// of, or returns nothing when it has other parts.
func appendDirectBounds(dst []directBound, w *sqlast.Expr, key string) []directBound {
	if w == nil || w.Negated || w.Subquery != nil || w.ScalarLeft != nil || w.ScalarRight != nil ||
		w.Agg != sqlast.AggNone || w.RightPath != nil {
		return nil
	}
	if w.Kind == sqlast.ExprAnd {
		for _, kid := range w.Kids {
			if dst = appendDirectBounds(dst, kid, key); dst == nil {
				return nil
			}
		}
		for i := range dst {
			if dst[i].op == sqlast.OpEq {
				return nil
			}
		}
		return dst
	}
	if name, ok := directColumn(w.Path); !ok || name != key {
		return nil
	}
	switch {
	case w.Kind == sqlast.ExprBetween && len(w.List) == 2:
		return append(dst, directBound{sqlast.OpGe, w.List[0]}, directBound{sqlast.OpLe, w.List[1]})
	case w.Kind == sqlast.ExprCompare && w.Op != sqlast.OpNe:
		return append(dst, directBound{w.Op, w.Value})
	}
	return nil
}

func directColumn(path *sqlast.PathExpr) (string, bool) {
	if path == nil || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return "", false
	}
	return path.Segments[0].Key, true
}

// append adds the row of the key, or those of the range, to dst as a DataRow. ok is false, and dst as
// it was, when the executor must answer.
func (d *directRead) append(dst []byte, oids []int32, formats []int16, params [2]int64, paramCount int) (out []byte, rows int64, ok bool) {
	if d.bounds != nil {
		return d.appendRange(dst, oids, formats, params, paramCount)
	}
	n, ok := d.integer(d.value, params, paramCount)
	if !ok || len(oids) != len(d.cols) {
		return dst, 0, false
	}
	var number, keyBuf [48]byte
	key, ok := orderedkey.AppendNumber(keyBuf[:0], strconv.AppendInt(number[:0], n, 10), orderedkey.Ascending)
	if !ok {
		return dst, 0, false
	}
	_, found, supported, err := d.table.ProjectPointFields(key, d.key, d.cols, d.vals, d.scratch)
	if err != nil {
		return dst, 0, false
	}
	if !supported {
		return d.appendDocument(dst, key, oids, formats)
	}
	if !found {
		return dst, 0, true
	}
	out, start := pgv3enc.BeginDataRow(dst, uint16(len(oids)))
	for i := range d.vals {
		if out, ok = d.appendValue(out, &d.vals[i], oids[i], pgDirectFormatFor(formats, i)); !ok {
			return dst, 0, false
		}
	}
	if len(out)-start-1 > pgDirectMaxDataRowBytes {
		return dst, 0, false
	}
	return pgv3enc.FinishDataRow(out, start), 1, true
}

// integer returns the value of an operand.
func (d *directRead) integer(o sqlast.Operand, params [2]int64, paramCount int) (int64, bool) {
	if o.Kind == sqlast.OperandParam && o.Ordinal >= paramCount && d.computed != nil {
		return d.computed.integer(o.Ordinal-paramCount, params, paramCount)
	}
	return extractVRS1Int64OperandRaw(o, params, paramCount)
}

// appendRange is append for a range of keys.
func (d *directRead) appendRange(dst []byte, oids []int32, formats []int16, params [2]int64, paramCount int) (out []byte, rows int64, ok bool) {
	if len(oids) != len(d.cols) {
		return dst, 0, false
	}
	low, high, limit := int64(math.MinInt64), int64(math.MaxInt64), int64(-1)
	empty := false
	for i := range d.bounds {
		n, ok := d.integer(d.bounds[i].value, params, paramCount)
		if !ok {
			return dst, 0, false
		}
		switch d.bounds[i].op {
		case sqlast.OpGt:
			if empty = empty || n == math.MaxInt64; !empty {
				low = max(low, n+1)
			}
		case sqlast.OpGe:
			low = max(low, n)
		case sqlast.OpLt:
			if empty = empty || n == math.MinInt64; !empty {
				high = min(high, n-1)
			}
		case sqlast.OpLe:
			high = min(high, n)
		default:
			return dst, 0, false
		}
	}
	if d.limit != nil {
		if limit, ok = d.integer(*d.limit, params, paramCount); !ok || limit < 0 {
			return dst, 0, false
		}
	}
	if empty || low > high || limit == 0 {
		return dst, 0, true
	}
	var number [24]byte
	if d.lower, ok = orderedkey.AppendNumber(d.lower[:0], strconv.AppendInt(number[:0], low, 10), orderedkey.Ascending); !ok {
		return dst, 0, false
	}
	if d.upper, ok = orderedkey.AppendNumber(d.upper[:0], strconv.AppendInt(number[:0], high, 10), orderedkey.Ascending); !ok {
		return dst, 0, false
	}
	d.upper = append(d.upper, 0) // the next key there could be
	d.start, d.oids, d.formats = len(dst), oids, formats
	ok = false
	for range directRangeAttempts {
		d.out, d.rows = dst, 0
		if ok = d.table.ProjectRangeFields(
			d.lower, d.upper, int(min(limit, math.MaxInt)), d.cols, d.span, d,
		); ok || d.rows < 0 {
			break
		}
	}
	out, rows = d.out, d.rows
	d.out, d.oids, d.formats = nil, nil, nil
	if !ok {
		return dst, 0, false
	}
	return out, rows, true
}

// VisitFieldBlock implements [durable.FieldRangeVisitor].
func (d *directRead) VisitFieldBlock(block *durable.FieldBlock, first, last int) bool {
	for r := first; r < last; r++ {
		out, start := pgv3enc.BeginDataRow(d.out, uint16(len(d.oids)))
		for i := range d.oids {
			var ok bool
			if out, ok = d.appendValue(out, block.Value(i, r), d.oids[i], pgDirectFormatFor(d.formats, i)); !ok {
				return d.refuse()
			}
		}
		if len(out)-d.start > directRangeBytes {
			return d.refuse()
		}
		d.out = pgv3enc.FinishDataRow(out, start)
	}
	d.rows += int64(last - first)
	return true
}

// VisitFields implements [durable.FieldRangeVisitor].
func (d *directRead) VisitFields(fields []durable.PointFieldValue) bool {
	out, start := pgv3enc.BeginDataRow(d.out, uint16(len(d.oids)))
	for i := range fields {
		var ok bool
		if out, ok = d.appendValue(out, &fields[i], d.oids[i], pgDirectFormatFor(d.formats, i)); !ok {
			return d.refuse()
		}
	}
	if len(out)-d.start > directRangeBytes {
		return d.refuse()
	}
	d.out = pgv3enc.FinishDataRow(out, start)
	d.rows++
	return true
}

// refuse ends the read of a range that only the executor can answer.
func (d *directRead) refuse() bool {
	d.rows = -1
	return false
}

// appendDocument is append for a row written since its leaf was packed.
func (d *directRead) appendDocument(dst, key []byte, oids []int32, formats []int16) (out []byte, rows int64, ok bool) {
	doc, found, err := d.table.AppendDocument(d.doc[:0], key)
	if err != nil {
		return dst, 0, false
	}
	d.doc = doc
	if !found {
		return dst, 0, true
	}
	var spans [dirtyJSONMaxProjCols]dirtyJSONSpan
	if !scanFlatJSONSpans(doc, d.cols, spans[:len(d.cols)]) {
		return dst, 0, false
	}
	out, start := pgv3enc.BeginDataRow(dst, uint16(len(oids)))
	for i := range d.cols {
		v, ok := d.token(doc[spans[i].start:spans[i].end])
		if !ok {
			return dst, 0, false
		}
		if out, ok = d.appendValue(out, &v, oids[i], pgDirectFormatFor(formats, i)); !ok {
			return dst, 0, false
		}
	}
	if len(out)-start-1 > pgDirectMaxDataRowBytes {
		return dst, 0, false
	}
	return pgv3enc.FinishDataRow(out, start), 1, true
}

// token reads one JSON scalar, or nothing for a member that is not there.
func (d *directRead) token(tok []byte) (v durable.PointFieldValue, ok bool) {
	switch {
	case len(tok) == 0:
		return v, true
	case tok[0] == '"':
		v.Kind = durable.PointFieldString
		if len(tok) < 2 || tok[len(tok)-1] != '"' {
			return v, false
		}
		if v.Text = tok[1 : len(tok)-1]; bytes.IndexByte(v.Text, '\\') >= 0 {
			v.Kind, v.Raw = durable.PointFieldRaw, tok
		}
		return v, true
	case tok[0] == 'n':
		v.Kind = durable.PointFieldNull
		return v, true
	case tok[0] == 't', tok[0] == 'f':
		v.Kind, v.BoolVal = durable.PointFieldBool, tok[0] == 't'
		return v, true
	case tok[0] == '-', tok[0] >= '0' && tok[0] <= '9':
		if v.IntVal, ok = parseExactInt64JSON(tok); ok {
			v.Kind = durable.PointFieldInt64
			return v, true
		}
		v.Kind, v.Raw = durable.PointFieldRaw, tok
		return v, true
	}
	return v, false
}

func (d *directRead) appendValue(dst []byte, v *durable.PointFieldValue, oid int32, format int16) ([]byte, bool) {
	switch v.Kind {
	case durable.PointFieldMissing, durable.PointFieldNull:
		return pgv3enc.AppendNull(dst), true
	case durable.PointFieldInt64:
		if oid == pgDirectOIDFloat8 {
			return appendPGDirectFloat64(dst, float64(v.IntVal), oid, format)
		}
		return appendPGDirectInt64(dst, v.IntVal, oid, format)
	case durable.PointFieldBool:
		return appendPGDirectBool(dst, v.BoolVal, oid, format)
	case durable.PointFieldString:
		return appendPGDirectText(dst, v.Text, oid, format)
	case durable.PointFieldRaw:
		if len(v.Raw) != 0 && v.Raw[0] == '"' {
			var ok bool
			if d.text, ok = unescapeJSONStringBytes(d.text[:0], v.Raw); !ok || oid == pgDirectOIDJSON {
				return dst, false
			}
			return appendPGDirectText(dst, d.text, oid, format)
		}
		if oid != pgDirectOIDFloat8 || len(v.Raw) == 0 || v.Raw[0] != '-' && (v.Raw[0] < '0' || v.Raw[0] > '9') {
			return dst, false
		}
		f, ok := fastconv.ParseFloat64Fast(v.Raw)
		if !ok {
			var err error
			f, err = strconv.ParseFloat(string(v.Raw), 64)
			if err != nil {
				return dst, false
			}
		}
		return appendPGDirectFloat64(dst, f, oid, format)
	}
	return dst, false
}
