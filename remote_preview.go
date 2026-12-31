package vibedb

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/query"
)

// A nonempty hello reply advertises preview support. Legacy clients ignore
// the reply and send unmodified opcodes, legacy servers send an empty reply.
// On opted-in requests the high nibble is one plus the number of previewed
// FETCH ALLs consumed since CALL. No extra frame is needed on early close.
const (
	remotePreview     = 1
	previewBudget     = 8 << 10
	maxRemotePreviews = 14
)

func (out packet) description(names []string, schema []query.OutputColumn) packet {
	out = out.uint(uint32(len(names)))
	for _, name := range names {
		out = out.text(name)
	}
	out = out.uint(uint32(len(schema)))
	for _, col := range schema {
		out = out.text(col.Header).uint(col.Ordinal)
		out = binary.LittleEndian.AppendUint16(out, uint16(col.Type))
		out = append(out, byte(col.Reduction), byte(col.Representation), byte(col.TimestampKind), boolByte(col.IsTimestamp))
	}
	return out
}

func (s *remoteServer) previews(out packet, count int) packet {
	limit := min(len(out)+previewBudget, remoteHeader+remoteLimit)
	for i := 0; i < min(count, maxRemotePreviews); i++ {
		names, schema, cells, ok := s.rows.BorrowResultSet(i)
		if !ok || len(names) == 0 {
			break
		}
		// Check metadata before appending. Stop at the first set that cannot
		// fit, leaving the ordinary FETCH path for it and subsequent sets.
		size := 16 + 4*len(names) + 14*len(schema) + 5*len(cells)
		for _, name := range names {
			size += len(name)
		}
		for _, col := range schema {
			size += len(col.Header)
		}
		if len(out)+size > limit {
			break
		}
		base := len(out)
		out = out.uint(0).description(names, schema).uint(uint32(len(cells) / len(names)))
		for _, cell := range cells {
			start := len(out)
			if start+4+len(cell.Payload()) > limit {
				return out[:base]
			}
			out = cell.AppendJSON(out.uint(0))
			if len(out) > limit {
				return out[:base]
			}
			binary.LittleEndian.PutUint32(out[start:], uint32(len(out)-start-4))
		}
		binary.LittleEndian.PutUint32(out[base:], uint32(len(out)-base-4))
		s.offered++
	}
	return out
}
