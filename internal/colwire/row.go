package colwire

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/thesyncim/vibedb/query"
)

// appendRowBatch appends the row cursor is on as a batch of its own, the same
// bytes AppendColumn and AppendBatch produce. A point read is all fixed cost,
// so it skips the column builders. The encoder must hold no rows.
func (e *Encoder) appendRowBatch(dst []byte, cursor *query.Cursor) []byte {
	head := len(dst)
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0, 1)
	dst = binary.AppendUvarint(dst, uint64(len(e.cols)))
	for col := range e.cols {
		cell := &cursor.RunCells(col, 1)[0]
		at := len(dst)
		if dst = e.appendLoneCell(dst, cell); len(dst) == at {
			b := &e.cols[col]
			e.AppendCell(col, *cell)
			e.noSymbols = true
			dst = e.appendColumn(dst, b, 1)
			e.noSymbols = false
			b.reset()
		}
	}
	e.bound = batchOverhead(len(e.cols))
	body := dst[head+batchHeader:]
	binary.LittleEndian.PutUint32(dst[head:], uint32(len(body)))
	binary.LittleEndian.PutUint32(dst[head+4:], crc32.Checksum(body, castagnoli))
	return dst
}

// appendLoneCell appends cell as a column of one row. It returns dst as it
// was for a value that needs the column builder.
func (e *Encoder) appendLoneCell(dst []byte, cell *query.Cell) []byte {
	switch cell.Kind() {
	case query.TypeNull:
		return append(dst, nullAll)
	case query.TypeBool:
		v, _ := cell.Bool()
		return appendLoneInt(append(dst, 1<<kindBool<<2), boolInt(v))
	case query.TypeNumber:
		raw := cell.Payload()
		if v, ok := cell.Int64(); ok {
			if raw != nil && !canonicalInt(raw, v) {
				return dst
			}
			return appendLoneInt(append(dst, 1<<kindInt<<2), v)
		}
		if m, scale, ok := parseDecimal(raw); ok {
			return appendLoneInt(appendLoneInt(append(dst, 1<<kindDecimal<<2), int64(scale)), m)
		}
	case query.TypeString:
		raw := query.CleanStringSpelling(cell)
		if raw == nil {
			return dst
		}
		dst = appendLoneInt(append(dst, 1<<kindString<<2, strPlain), int64(len(raw)-2))
		return e.appendLoneText(dst, raw)
	default:
		raw := cell.Payload()
		if e.opts.Shred || len(raw) == 0 || raw[0] != '{' && raw[0] != '[' {
			return dst
		}
		dst = appendLoneInt(append(dst, 1<<kindJSON<<2, nodeText), int64(len(raw)))
		return e.appendLoneText(dst, raw)
	}
	return dst
}

// appendLoneText appends the text of a cell as a section. Like every cell's,
// it is not worth symbols; see [StreamWriter].
func (e *Encoder) appendLoneText(dst, raw []byte) []byte {
	e.noSymbols = true
	dst = e.appendSection(dst, raw, nil)
	e.noSymbols = false
	return dst
}

// appendLoneInt appends a vector of the one value v.
func appendLoneInt(dst []byte, v int64) []byte { return binary.AppendVarint(append(dst, 0), v) }

func boolInt(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

// decodeRow reads a batch of one row straight into cells, the reverse of
// appendRowBatch. It reports false, with nothing to undo but the arena, for
// any body it does not know, valid or not: decodeRowBatch then judges it.
func (d *Decoder) decodeRow(rows *Rows, body []byte) bool {
	// No value takes more than eight times its bytes to hold.
	if d.MaxBytes > 0 && len(body) > (d.MaxBytes-d.spent)/8 {
		return false
	}
	r := reader{b: body}
	if r.u8() != 1 || r.uvarint() != uint64(len(rows.cols)) {
		return false
	}
	arena := len(d.arena)
	for c := range rows.cols {
		if !d.decodeLoneCell(&r, &rows.cols[c][rows.n]) {
			d.arena = d.arena[:arena]
			return false
		}
	}
	if r.bad || r.off != len(body) {
		d.arena = d.arena[:arena]
		return false
	}
	d.spent += 8 * len(body)
	rows.n++
	return true
}

func (d *Decoder) decodeLoneCell(r *reader, cell *query.Cell) bool {
	switch r.u8() {
	case nullAll:
		*cell = query.NullCell()
		return !r.bad
	case 1 << kindInt << 2:
		v, ok := r.loneInt()
		*cell = query.Int64Cell(v)
		return ok
	case 1 << kindBool << 2:
		v, ok := r.loneInt()
		*cell = query.BoolCell(v == 1)
		return ok && uint64(v) <= 1
	case 1 << kindDecimal << 2:
		scale, ok := r.loneInt()
		m, okM := r.loneInt()
		if !ok || !okM || scale < 1 || scale > maxDecimalScale || m <= -(1<<53) || m >= 1<<53 {
			return false
		}
		d.reserve(maxDecimalScale + 3)
		*cell = d.decimalCell(m, int(scale))
		return true
	case 1 << kindString << 2:
		if r.u8() != strPlain {
			return false
		}
		n, ok := r.loneInt()
		if !ok || n < 0 || n > int64(len(r.b)) || r.u8() != sectionStored {
			return false
		}
		raw := r.bytes(int(n) + 2)
		if r.bad || raw[0] != '"' || raw[n+1] != '"' {
			return false
		}
		*cell = query.QuotedStringCell(raw)
		return true
	}
	return false
}

// loneInt reads a vector of one value in the form appendLoneInt writes.
func (r *reader) loneInt() (int64, bool) {
	if r.u8() != 0 {
		return 0, false
	}
	v := r.varint()
	return v, !r.bad
}
