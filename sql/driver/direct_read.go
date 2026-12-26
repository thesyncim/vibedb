package driver

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// directRead answers a SELECT of columns by the integer primary key of a row
// table with rows encoded for the wire straight from the stored columns.
type directRead struct {
	epoch *catalogLayoutEpoch // the tables that it was planned for
	table *durable.Table      // nil when the statement needs the executor

	key   string
	value sqlast.Operand
	cols  []string

	vals    []durable.PointFieldValue
	scratch durable.PointFieldScratch
	doc     []byte // a row that has not reached the columns yet
	text    []byte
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
		d = &directRead{epoch: db.layoutEpoch.Load()}
		if t := db.tables[s.tree.Select.From[0].Name]; t != nil {
			d.plan(s, t)
		}
		db.mu.RUnlock()
		s.direct = d
	}
	if d.table == nil {
		return nil
	}
	return d
}

func (d *directRead) plan(s *stmt, t *table) {
	meta, sel := t.meta, s.tree.Select
	if t.collection == nil || meta == nil || meta.Schema == nil || meta.Columnar || meta.isMaterializedView() ||
		meta.PrimaryKey == "" || len(meta.PrimaryKeys) != 0 {
		return
	}
	if from := &sel.From[0]; len(sel.From) != 1 || from.Query != nil || sel.With != nil || sel.Set != nil ||
		sel.Distinct || sel.DistinctGrouped || len(sel.GroupBy) != 0 || sel.Having != nil ||
		len(sel.Windows) != 0 || len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.LockMode != 0 || sel.Correlation != nil {
		return
	}
	w := sel.Where
	if w == nil || w.Kind != sqlast.ExprCompare || w.Op != sqlast.OpEq || w.Negated || w.RightPath != nil ||
		w.Subquery != nil || w.ScalarLeft != nil || w.ScalarRight != nil || w.Agg != sqlast.AggNone {
		return
	}
	key, ok := directColumn(w.Path)
	if !ok || "/"+key != meta.PrimaryKey {
		return
	}
	names := make(map[string]bool, len(meta.Schema.Fields))
	var all []string
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if strings.ContainsAny(name, "/~") {
			return
		}
		if name == key && store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaInteger {
			return
		}
		names[name] = true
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
		if !ok || !names[name] {
			return
		}
		cols = append(cols, name)
	}
	if len(cols) == 0 || len(cols) > dirtyJSONMaxProjCols || len(cols) != len(headers) {
		return
	}
	d.key, d.value, d.cols = key, w.Value, cols
	d.vals = make([]durable.PointFieldValue, len(cols))
	d.table = t.collection
}

func directColumn(path *sqlast.PathExpr) (string, bool) {
	if path == nil || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return "", false
	}
	return path.Segments[0].Key, true
}

// append adds the row of the key to dst as a DataRow. ok is false, and dst as
// it was, when the executor must answer.
func (d *directRead) append(dst []byte, oids []int32, formats []int16, params [2]int64, paramCount int) (out []byte, rows int64, ok bool) {
	n, ok := extractVRS1Int64OperandRaw(d.value, params, paramCount)
	if !ok || len(oids) != len(d.cols) {
		return dst, 0, false
	}
	var number, keyBuf [48]byte
	key, ok := orderedkey.AppendNumber(keyBuf[:0], strconv.AppendInt(number[:0], n, 10), orderedkey.Ascending)
	if !ok {
		return dst, 0, false
	}
	_, found, supported, err := d.table.ProjectPointFields(key, d.key, d.cols, d.vals, &d.scratch)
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
		if out, ok = appendDirectValue(out, &d.vals[i], oids[i], pgDirectFormatFor(formats, i)); !ok {
			return dst, 0, false
		}
	}
	if len(out)-start-1 > pgDirectMaxDataRowBytes {
		return dst, 0, false
	}
	return pgv3enc.FinishDataRow(out, start), 1, true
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
	d.text = d.text[:0]
	out, start := pgv3enc.BeginDataRow(dst, uint16(len(oids)))
	for i := range d.cols {
		v, ok := d.token(doc[spans[i].start:spans[i].end])
		if !ok {
			return dst, 0, false
		}
		if out, ok = appendDirectValue(out, &v, oids[i], pgDirectFormatFor(formats, i)); !ok {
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
			d.text, ok = unescapeJSONStringBytes(d.text[:0], tok)
			v.Text = d.text
			return v, ok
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

func appendDirectValue(dst []byte, v *durable.PointFieldValue, oid int32, format int16) ([]byte, bool) {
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
		if oid != pgDirectOIDFloat8 || len(v.Raw) == 0 || v.Raw[0] != '-' && (v.Raw[0] < '0' || v.Raw[0] > '9') {
			return dst, false
		}
		f, err := strconv.ParseFloat(string(v.Raw), 64)
		if err != nil {
			return dst, false
		}
		return appendPGDirectFloat64(dst, f, oid, format)
	}
	return dst, false
}
