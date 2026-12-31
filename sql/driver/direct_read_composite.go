package driver

import (
	"bytes"
	"encoding/binary"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/fastconv"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// directPointPlan is a cached, zero-JSON, zero-per-row-RAM PGWire point-lookup
// plan for idle single-table SELECT statements with single or composite primary
// keys (up to compositePKMaxCols columns, including int/text/uuid/bool).
// It serves BOTH row-store (VCS1) and columnar (VCSB) tables directly into
// PostgreSQL v3 DataRow frames with 0 warm heap allocations.
type directPointPlan struct {
	epoch    *catalogLayoutEpoch
	table    *durable.Table
	columnar bool
	eligible bool
	comp     compositePKPlan
	projCols []string
	colPlan  columnarPointPlan
	vals     []durable.PointFieldValue
	projSc   *durable.PointFieldScratch
	text     []byte
}

func (s *stmt) bindDirectPointPlan(db *database) *directPointPlan {
	if db == nil || db.closedAtomic.Load() || s == nil || s.query == nil ||
		s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return nil
	}
	epoch := db.layoutEpoch.Load()
	if epoch == nil {
		return nil
	}
	dp := s.directPoint
	if dp == nil || dp.epoch != epoch {
		db.mu.RLock()
		prev := dp
		dp = &directPointPlan{epoch: db.layoutEpoch.Load()}
		sel := s.tree.Select
		if sel.Where != nil && len(sel.From) == 1 && sel.From[0].Query == nil && sel.From[0].Lateral == nil &&
			sel.With == nil && sel.Set == nil && !sel.Distinct && !sel.DistinctGrouped &&
			len(sel.GroupBy) == 0 && sel.Having == nil && len(sel.Windows) == 0 &&
			len(sel.OrderBy) == 0 && sel.Limit == nil && sel.Offset == nil &&
			!sel.FetchWithTies() && sel.LockMode == 0 && sel.Correlation == nil &&
			s.computed == nil {
			if t, ok := db.tables.find(s.query.Table()); ok && t != nil &&
				t.meta != nil && t.meta.Partitioning == nil &&
				!t.meta.isUnpopulatedMatView() && t.collection != nil {
				if comp, compOK := bindCompositePKPlan(s, t, sel.Where); compOK && comp.exactCanonical {
					headers := s.query.Columns()
					projCols, pOK := resolveDirectPointSelectCols(sel, t, headers)
					if pOK && len(projCols) > 0 && len(projCols) <= dirtyJSONMaxProjCols {
						dp.table = t.collection
						dp.columnar = t.isColumnar()
						dp.comp = comp
						dp.projCols = projCols
						if dp.columnar {
							if prev != nil && prev.columnar {
								dp.colPlan = prev.colPlan
							}
							if dp.colPlan.bind(t.columnarSchema, "", projCols) {
								dp.eligible = true
							}
						} else {
							if prev != nil && cap(prev.vals) >= len(projCols) {
								dp.vals = prev.vals[:len(projCols)]
							} else {
								dp.vals = make([]durable.PointFieldValue, len(projCols))
							}
							if prev != nil && prev.projSc != nil {
								dp.projSc = prev.projSc
							} else {
								dp.projSc = new(durable.PointFieldScratch)
							}
							dp.eligible = true
						}
					}
				}
			}
		}
		db.mu.RUnlock()
		s.directPoint = dp
	}
	if !dp.eligible {
		return nil
	}
	return dp
}

func resolveDirectPointSelectCols(sel *sqlast.SelectStmt, t *table, headers []string) ([]string, bool) {
	if t.isColumnar() {
		return resolveDirectSelectCols(sel, t.columnarSchema, headers)
	}
	if t.meta == nil || t.meta.Schema == nil {
		return nil, false
	}
	cols := make([]string, 0, len(headers))
	for _, c := range sel.Columns {
		if c.Window != nil || c.Scalar != nil || c.Agg != sqlast.AggNone || c.Path == nil {
			return nil, false
		}
		if len(c.Path.Segments) == 0 {
			if len(sel.Columns) != 1 || len(headers) != len(t.meta.Schema.Fields) {
				return nil, false
			}
			for i := range t.meta.Schema.Fields {
				f := &t.meta.Schema.Fields[i]
				if len(f.Path) < 2 || f.Path[0] != '/' {
					return nil, false
				}
				name := f.Path[1:]
				if headers[i] != name {
					return nil, false
				}
				cols = append(cols, name)
			}
			return cols, true
		}
		name, ok := directColumn(c.Path)
		if !ok {
			return nil, false
		}
		cols = append(cols, name)
	}
	if len(cols) != len(headers) || len(cols) == 0 {
		return nil, false
	}
	return cols, true
}

func (dp *directPointPlan) appendFromWireParams(
	dst []byte,
	oids []int32,
	formats []int16,
	params *[DirectWireMaxParams]DirectWireParam,
	paramCount int,
) ([]byte, int64, bool) {
	if len(oids) != len(dp.projCols) {
		return dst, 0, false
	}
	var keyBuf [512]byte
	key, isNull, ok := dp.comp.encodeFromWireParams(keyBuf[:0], params, paramCount)
	if !ok {
		return dst, 0, false
	}
	if isNull {
		return dst, 0, true
	}
	return dp.appendKey(dst, key, oids, formats)
}

func (dp *directPointPlan) appendFromArgs(
	dst []byte,
	oids []int32,
	formats []int16,
	args []any,
) ([]byte, int64, bool) {
	if len(oids) != len(dp.projCols) {
		return dst, 0, false
	}
	var keyBuf [512]byte
	key, isNull, ok := dp.comp.encodeFromArgs(keyBuf[:0], args, true)
	if !ok {
		return dst, 0, false
	}
	if isNull {
		return dst, 0, true
	}
	return dp.appendKey(dst, key, oids, formats)
}

func (dp *directPointPlan) appendKey(
	dst []byte,
	key []byte,
	oids []int32,
	formats []int16,
) ([]byte, int64, bool) {
	if dp.columnar {
		status, err := dp.colPlan.lookup(dp.table, key)
		if err != nil {
			return dst, 0, false
		}
		switch status {
		case durable.PointAbsent:
			return dst, 0, true
		case durable.PointHit:
			out, ok := appendColumnarBatchRowPGv3(dst, &dp.colPlan.batch, dp.colPlan.projPos, oids, formats)
			if !ok {
				return dst, 0, false
			}
			return out, 1, true
		default:
			return dst, 0, false
		}
	}
	vals := dp.vals[:len(dp.projCols)]
	_, status, err := dp.table.ProjectPointFieldsStatus(key, "", dp.projCols, vals, dp.projSc)
	if err != nil {
		return dst, 0, false
	}
	switch status {
	case durable.PointAbsent:
		return dst, 0, true
	case durable.PointHit:
		return dp.appendCompactPointRowPGv3(dst, vals, oids, formats)
	default:
		return dst, 0, false
	}
}

func (dp *directPointPlan) appendCompactPointRowPGv3(
	dst []byte,
	vals []durable.PointFieldValue,
	oids []int32,
	formats []int16,
) ([]byte, int64, bool) {
	return appendCompactPointRowPGv3WithBuf(dst, vals, oids, formats, &dp.text)
}

func appendCompactPointRowPGv3WithBuf(
	dst []byte,
	vals []durable.PointFieldValue,
	oids []int32,
	formats []int16,
	textBuf *[]byte,
) ([]byte, int64, bool) {
	width := len(oids)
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
				out := buf[:pos]
				for j := i; j < width; j++ {
					var ok bool
					if out, ok = appendCompactValueWithBuf(out, &vals[j], oids[j], fmtCode, textBuf); !ok {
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
	for i := range width {
		var ok bool
		if out, ok = appendCompactValueWithBuf(out, &vals[i], oids[i], pgDirectFormatFor(formats, i), textBuf); !ok {
			return dst, 0, false
		}
	}
	if len(out)-start-1 > pgDirectMaxDataRowBytes {
		return dst, 0, false
	}
	return pgv3enc.FinishDataRow(out, start), 1, true
}

func appendCompactValueWithBuf(dst []byte, v *durable.PointFieldValue, oid int32, format int16, textBuf *[]byte) ([]byte, bool) {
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
			if *textBuf, ok = unescapeJSONStringBytes((*textBuf)[:0], v.Raw); !ok || oid == pgDirectOIDJSON {
				return dst, false
			}
			return appendPGDirectText(dst, *textBuf, oid, format)
		}
		if oid != pgDirectOIDFloat8 || len(v.Raw) == 0 || v.Raw[0] != '-' && (v.Raw[0] < '0' || v.Raw[0] > '9') {
			return dst, false
		}
		f, ok := fastconv.ParseFloat64Fast(v.Raw)
		if !ok {
			var err error
			f, err = strconv.ParseFloat(byteview.String(v.Raw), 64)
			if err != nil {
				return dst, false
			}
		}
		return appendPGDirectFloat64(dst, f, oid, format)
	}
	return dst, false
}

// appendPGDirectUUID encodes a UUID text value into either text (format 0) or
// 16-byte binary (format 1) PGv3 DataRow cell bytes with 0 heap allocations.
func appendPGDirectUUID(dst, raw []byte, format int16) ([]byte, bool) {
	if format == 0 {
		return pgv3enc.AppendBytes(dst, raw), true
	}
	if format != 1 {
		return dst, false
	}
	var u [16]byte
	if !pginput.UUID(byteview.String(raw), &u) {
		return dst, false
	}
	return append(dst, 0, 0, 0, 16,
		u[0], u[1], u[2], u[3], u[4], u[5], u[6], u[7],
		u[8], u[9], u[10], u[11], u[12], u[13], u[14], u[15]), true
}

// unused guard to keep bytes imported cleanly if future helpers need it.
var _ = bytes.Equal
