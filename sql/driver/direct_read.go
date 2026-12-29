package driver

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/fastconv"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// directRead answers a SELECT of columns by the integer primary key of a row
// table, one key or a range of them, with rows encoded for the wire straight
// from the stored columns.
type directRead struct {
	epoch    *catalogLayoutEpoch // the tables that it was planned for
	table    *durable.Table      // nil when the statement needs the executor
	countAll bool                // SELECT COUNT(*) without WHERE/GROUP/ORDER/LIMIT

	key           string
	value         sqlast.Operand // the key, unless there are bounds
	valueKind     uint8          // directValue* classification of value
	literalKeyLen uint8
	literalKey    [16]byte
	cols          []string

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

	col *directColumnarCache // non-nil for USING columnar (VCSB) tables
}

// directBound is one side of a range of keys.
type directBound struct {
	op    sqlast.CmpOp
	value sqlast.Operand
}

const (
	directValueGeneral uint8 = iota
	directValueParam0
	directValueParam1
	directValueLiteral

	// directRangeBytes is how much of a reply is worth holding back until the
	// rows turn out to be of one moment. The executor streams longer ones.
	directRangeBytes = 32 << 10
	// directRangeAttempts is how often a range is read again after a write
	// moved its rows.
	directRangeAttempts = 4
)

var directPow10 = [20]uint64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
}

func writeDirectInt64TextAt(buf []byte, pos int, v int64) int {
	out := buf[pos:]
	if uint64(v) < 10000 {
		if v < 10 {
			binary.BigEndian.PutUint32(out[0:4], 1)
			out[4] = byte('0' + v)
			return pos + 5
		}
		if v < 100 {
			r := v * 2
			binary.BigEndian.PutUint32(out[0:4], 2)
			out[4], out[5] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			return pos + 6
		}
		q := (uint32(v) * 5243) >> 19
		r := (uint32(v) - q*100) * 2
		if q < 10 {
			binary.BigEndian.PutUint32(out[0:4], 3)
			out[4], out[5], out[6] = byte('0'+q), fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			return pos + 7
		}
		p := q * 2
		binary.BigEndian.PutUint32(out[0:4], 4)
		out[4], out[5], out[6], out[7] = fastconv.DigitPairs[p], fastconv.DigitPairs[p+1], fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
		return pos + 8
	}
	if uint64(v) < 1_000_000 {
		hi := (uint64(v) * 429497) >> 32
		lo := uint32(uint64(v) - hi*10000)
		q := (lo * 5243) >> 19
		r := (lo - q*100) * 2
		p := q * 2
		if hi < 10 {
			binary.BigEndian.PutUint32(out[0:4], 5)
			out[4] = byte('0' + hi)
			out[5], out[6], out[7], out[8] = fastconv.DigitPairs[p], fastconv.DigitPairs[p+1], fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			return pos + 9
		}
		hp := hi * 2
		binary.BigEndian.PutUint32(out[0:4], 6)
		out[4], out[5] = fastconv.DigitPairs[hp], fastconv.DigitPairs[hp+1]
		out[6], out[7], out[8], out[9] = fastconv.DigitPairs[p], fastconv.DigitPairs[p+1], fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
		return pos + 10
	}
	u, sign := uint64(v), 0
	if v < 0 {
		u, sign = -u, 1
	}
	n := bits.Len64(u|1) * 1233 >> 12
	if u >= directPow10[n] {
		n++
	}
	n = max(n, 1) + sign
	digits := out[4 : 4+n]
	binary.BigEndian.PutUint32(out[0:4], uint32(n))
	if sign != 0 {
		digits[0] = '-'
	}
	i := len(digits)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		digits[i], digits[i+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
	}
	if u >= 10 {
		digits[i-2], digits[i-1] = fastconv.DigitPairs[u*2], fastconv.DigitPairs[u*2+1]
	} else {
		digits[i-1] = byte('0' + u)
	}
	return pos + 4 + n
}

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

func (d *directRead) validatePlanBase(s *stmt, t *table, allowDesc bool) (key string, cols []string, desc bool, ok bool) {
	meta, sel := t.meta, s.tree.Select
	if t.collection == nil || meta == nil || meta.isMaterializedView() {
		return "", nil, false, false
	}
	if from := &sel.From[0]; len(sel.From) != 1 || from.Query != nil || sel.With != nil || sel.Set != nil ||
		sel.Distinct || sel.DistinctGrouped || len(sel.GroupBy) != 0 || sel.Having != nil ||
		len(sel.Windows) != 0 || sel.Offset != nil || sel.FetchWithTies() || sel.LockMode != 0 || sel.Correlation != nil {
		return "", nil, false, false
	}
	if sel.Where == nil && len(sel.OrderBy) == 0 && sel.Limit == nil && len(sel.Columns) == 1 {
		if c := &sel.Columns[0]; c.Agg == sqlast.AggCount && !c.AggDistinct && c.AggFilter == nil &&
			c.Path == nil && c.Window == nil && c.Scalar == nil {
			d.countAll, d.table = true, t.collection
			return "", nil, false, false
		}
	}
	if meta.Schema == nil || meta.PrimaryKey == "" || len(meta.PrimaryKeys) != 0 || !strings.HasPrefix(meta.PrimaryKey, "/") {
		return "", nil, false, false
	}
	key = meta.PrimaryKey[1:]
	d.bounds = appendDirectBounds(d.bounds, sel.Where, key)
	switch {
	case len(d.bounds) == 0:
		return "", nil, false, false
	case d.bounds[0].op == sqlast.OpEq:
		if len(d.bounds) != 1 || len(sel.OrderBy) != 0 || sel.Limit != nil {
			return "", nil, false, false
		}
		d.value, d.bounds = d.bounds[0].value, nil
	case len(d.bounds) == 1 && sel.Limit == nil || len(sel.OrderBy) > 1:
		return "", nil, false, false
	case len(sel.OrderBy) == 1:
		term := &sel.OrderBy[0]
		if name, tok := directColumn(term.Path); !tok || name != key || (!allowDesc && term.Desc) || term.Scalar != nil || term.Output != 0 {
			return "", nil, false, false
		}
		desc = term.Desc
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
			return "", nil, false, false
		}
		if name == key && store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaInteger {
			return "", nil, false, false
		}
		if useNamesSet {
			names.AddString(name)
		}
		all = append(all, name)
	}
	headers := s.query.Columns()
	for _, c := range sel.Columns {
		if c.Window != nil || c.Scalar != nil || c.Agg != sqlast.AggNone || c.Path == nil {
			return "", nil, false, false
		}
		if len(c.Path.Segments) == 0 {
			if len(sel.Columns) != 1 || len(headers) != len(all) {
				return "", nil, false, false
			}
			for i, name := range all {
				if headers[i] != name {
					return "", nil, false, false
				}
			}
			cols = all
			break
		}
		name, tok := directColumn(c.Path)
		if !tok {
			return "", nil, false, false
		}
		if useNamesSet {
			if !names.HasString(name) {
				return "", nil, false, false
			}
		} else if !slices.Contains(all, name) {
			return "", nil, false, false
		}
		cols = append(cols, name)
	}
	if len(cols) == 0 || len(cols) > dirtyJSONMaxProjCols || len(cols) != len(headers) {
		return "", nil, false, false
	}
	return key, cols, desc, true
}

func (d *directRead) initPointValue(columnar bool) {
	switch {
	case d.computed == nil && d.value.Kind == sqlast.OperandParam && d.value.Ordinal == 0:
		d.valueKind = directValueParam0
	case d.computed == nil && d.value.Kind == sqlast.OperandParam && d.value.Ordinal == 1:
		d.valueKind = directValueParam1
	default:
		if lit, ok := extractInt64OperandRaw(d.value, [2]int64{}, 0); ok {
			if columnar {
				d.valueKind = directValueLiteral
				binary.LittleEndian.PutUint64(d.literalKey[:8], uint64(lit))
				d.literalKeyLen = 8
			} else if k := orderedkey.AppendInt64Ascending(d.literalKey[:0], lit); len(k) <= len(d.literalKey) {
				d.valueKind = directValueLiteral
				d.literalKeyLen = uint8(len(k))
			}
		}
	}
}

func (d *directRead) plan(s *stmt, t *table, prev *directRead) {
	if t.meta != nil && t.meta.Columnar {
		d.planColumnar(s, t, prev)
		return
	}
	key, cols, _, ok := d.validatePlanBase(s, t, false)
	if !ok {
		return
	}
	d.key, d.cols, d.computed = key, cols, s.computed
	if d.bounds == nil {
		d.initPointValue(false)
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
	if d.countAll {
		n := d.table.Len()
		if len(oids) != 1 || n > math.MaxInt64 {
			return dst, 0, false
		}
		out, start := pgv3enc.BeginDataRow(dst, 1)
		if out, ok = appendPGDirectInt64(out, int64(n), oids[0], pgDirectFormatFor(formats, 0)); !ok {
			return dst, 0, false
		}
		return pgv3enc.FinishDataRow(out, start), 1, true
	}
	if d.col != nil {
		if d.bounds != nil {
			return d.appendColumnarRange(dst, oids, formats, params, paramCount)
		}
		return d.appendColumnarPoint(dst, oids, formats, params, paramCount)
	}
	if d.bounds != nil {
		return d.appendRange(dst, oids, formats, params, paramCount)
	}
	width := len(oids)
	if width != len(d.cols) {
		return dst, 0, false
	}
	var keyBuf [16]byte
	var key []byte
	switch d.valueKind {
	case directValueParam0:
		if paramCount < 1 {
			return dst, 0, false
		}
		key = orderedkey.AppendInt64Ascending(keyBuf[:0], params[0])
	case directValueParam1:
		if paramCount < 2 {
			return dst, 0, false
		}
		key = orderedkey.AppendInt64Ascending(keyBuf[:0], params[1])
	case directValueLiteral:
		key = d.literalKey[:d.literalKeyLen]
	default:
		n, valid := d.integer(d.value, params, paramCount)
		if !valid {
			return dst, 0, false
		}
		key = orderedkey.AppendInt64Ascending(keyBuf[:0], n)
	}
	vals := d.vals[:width]
	_, found, supported, err := d.table.ProjectPointFields(key, d.key, d.cols, vals, d.scratch)
	if err != nil {
		return dst, 0, false
	}
	if !supported {
		return d.appendDocument(dst, key, oids, formats)
	}
	if !found {
		return dst, 0, true
	}
	if width <= 8 && len(formats) <= 1 {
		var fmtCode int16
		if len(formats) == 1 {
			fmtCode = formats[0]
		}
		start := len(dst)
		perCol := 24
		if fmtCode == 1 {
			perCol = 12
		}
		need := 7 + width*perCol
		if cap(dst)-start >= need {
			buf := dst[:start+need]
			buf[start] = 'D'
			binary.BigEndian.PutUint16(buf[start+5:start+7], uint16(width))
			pos := start + 7
			for i := range width {
				v := &vals[i]
				if v.Kind == durable.PointFieldInt64 && oids[i] == pgDirectOIDInt8 {
					if fmtCode == 0 {
						pos = writeDirectInt64TextAt(buf, pos, v.IntVal)
					} else {
						buf[pos], buf[pos+1], buf[pos+2], buf[pos+3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(v.IntVal))
						pos += 12
					}
					continue
				}
				out = buf[:pos]
				for j := i; j < width; j++ {
					if out, ok = d.appendValue(out, &vals[j], oids[j], fmtCode); !ok {
						return dst, 0, false
					}
				}
				if len(out)-start-1 > pgDirectMaxDataRowBytes {
					return dst, 0, false
				}
				return pgv3enc.FinishDataRow(out, start), 1, true
			}
			binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(pos-start-1))
			return buf[:pos], 1, true
		}
	}
	out, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range vals {
		if out, ok = d.appendValue(out, &vals[i], oids[i], pgDirectFormatFor(formats, i)); !ok {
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
	return extractInt64OperandRaw(o, params, paramCount)
}

func extractInt64OperandRaw(op sqlast.Operand, params [2]int64, paramCount int) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= paramCount {
			return 0, false
		}
		return params[op.Ordinal], true
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		return v, err == nil
	default:
		return 0, false
	}
}

// resolveBounds evaluates the planned PK range bounds and LIMIT.
func (d *directRead) resolveBounds(params [2]int64, paramCount int) (low, high, limit int64, empty, ok bool) {
	low, high, limit = math.MinInt64, math.MaxInt64, -1
	for i := range d.bounds {
		n, valid := d.integer(d.bounds[i].value, params, paramCount)
		if !valid {
			return 0, 0, 0, false, false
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
			return 0, 0, 0, false, false
		}
	}
	if d.limit != nil {
		var valid bool
		if limit, valid = d.integer(*d.limit, params, paramCount); !valid || limit < 0 {
			return 0, 0, 0, false, false
		}
	}
	return low, high, limit, empty, true
}

// appendRange is append for a range of keys.
func (d *directRead) appendRange(dst []byte, oids []int32, formats []int16, params [2]int64, paramCount int) (out []byte, rows int64, ok bool) {
	if len(oids) != len(d.cols) {
		return dst, 0, false
	}
	low, high, limit, empty, ok := d.resolveBounds(params, paramCount)
	if !ok {
		return dst, 0, false
	}
	if empty || low > high || limit == 0 {
		return dst, 0, true
	}
	d.lower = orderedkey.AppendInt64Ascending(d.lower[:0], low)
	d.upper = orderedkey.AppendInt64Ascending(d.upper[:0], high)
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
		if oid == pgDirectOIDInt8 && format == 0 && cap(dst)-len(dst) >= 24 {
			pos := len(dst)
			end := writeDirectInt64TextAt(dst[:cap(dst)], pos, v.IntVal)
			return dst[:end], true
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
