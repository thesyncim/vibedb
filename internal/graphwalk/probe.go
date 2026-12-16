package graphwalk

import (
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/replication"
)

// Probe reads one relation at a strong replicated read cut. Field ordinals
// are one-based in the canonical schema order, fenced by SchemaHash. Zero
// selects vertex membership or, without IDs, the vertex count. Nonzero
// Source projects Target for every exact match. IDs and results are packed
// little-endian uint32s.
type Probe struct {
	SchemaHash               uint64
	Relation, Source, Target uint16
	IDs                      []byte
	// Start is the inclusive primary key of the first unreturned edge of IDs[0].
	Start []byte
}

func (p Probe) Present() bool {
	return p.Relation != 0 || p.Source != 0 || p.Target != 0 || p.SchemaHash != 0 || len(p.Start) != 0 || len(p.IDs) != 0
}

func (p Probe) Valid() bool {
	if p.Relation == 0 || p.SchemaHash == 0 || len(p.IDs)%4 != 0 {
		return false
	}
	if p.Source == 0 {
		return p.Target == 0 && len(p.IDs) <= 8 && len(p.Start) == 0
	}
	return len(p.Start) <= replication.MaxMutationKeyBytes && p.Target != 0 && len(p.IDs) > 0 && len(p.IDs) <= 4*Batch
}

// Page returns either a complete result or a resume key plus the number
// of completed input IDs. A nonempty continuation always makes progress.
type Page struct {
	IDs, Next []byte
	Skip      uint16
}

// Finish appends a small trailer to the caller's packed ID buffer.
func (p Page) Finish() []byte {
	data := append(p.IDs, p.Next...)
	return binary.LittleEndian.AppendUint32(data, uint32(p.Skip)<<16|uint32(len(p.Next)))
}

var ErrPage = errors.New("vibedb: malformed graph page")

func DecodePage(data []byte) (Page, error) {
	if len(data) < 4 {
		return Page{}, ErrPage
	}
	end := len(data) - 4
	word := binary.LittleEndian.Uint32(data[end:])
	n, skip := int(uint16(word)), uint16(word>>16)
	if n > replication.MaxMutationKeyBytes || n > end || (end-n)%4 != 0 || skip >= Batch ||
		n == 0 && skip != 0 || n > 0 && n == end {
		return Page{}, ErrPage
	}
	return Page{IDs: data[: end-n : end-n], Next: data[end-n : end : end], Skip: skip}, nil
}
