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
			dst = e.appendColumn(dst, b, 1)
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
		return e.appendSection(dst, raw)
	default:
		raw := cell.Payload()
		if e.opts.Shred || len(raw) == 0 || raw[0] != '{' && raw[0] != '[' {
			return dst
		}
		dst = appendLoneInt(append(dst, 1<<kindJSON<<2, nodeText), int64(len(raw)))
		return e.appendSection(dst, raw)
	}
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
