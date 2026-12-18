package graphwalk

import (
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/replication"
)

// Projection selects edge rows and the fields to return to the gateway.
type Projection struct {
	Blocks               bool // groups of up to eight weights followed by IDs
	Weight, Filter, Edge uint16
	Predicate            []byte
	Value                []byte
}

func (p Projection) Width() int {
	n := 4
	if p.Weight != 0 {
		n += 8
	}
	if p.Edge != 0 {
		n += 8
	}
	return n
}

// Probe reads one relation at a strong replicated read cut. Field ordinals
// are one-based in the canonical schema order, fenced by SchemaHash. Zero
// selects vertex membership or, without IDs, the vertex count. Nonzero
// Source projects Target for every exact match. IDs and results are packed
// little-endian uint32s. Blocks packs up to eight weights before their ID records.
type Probe struct {
	Projection
	SchemaHash               uint64
	Relation, Source, Target uint16
	IDs                      []byte
	// Start is the inclusive primary key of the first unreturned edge of IDs[0].
	Start []byte
}

func (p Probe) Present() bool {
	return p.Blocks || p.Edge != 0 || len(p.Predicate) > 0 || p.Weight != 0 || p.Filter != 0 || len(p.Value) != 0 || p.Relation != 0 || p.Source != 0 || p.Target != 0 || p.SchemaHash != 0 || len(p.Start) != 0 || len(p.IDs) != 0
}

func (p Probe) Valid() bool {
	if p.Blocks && p.Weight == 0 {
		return false
	}
	if p.Relation == 0 || p.SchemaHash == 0 || len(p.IDs)%4 != 0 {
		return false
	}
	if p.Filter == 0 && len(p.Value) != 0 || p.Source == 0 && (p.Edge != 0 || len(p.Predicate) > 0 || p.Weight != 0 || p.Filter != 0) {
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

// AdjacencyFence identifies one incarnation of a source-partitioned
// adjacency index. A probe against an index relation carries it in place of
// a row schema hash, so a replaced or retired index can never serve a walk
// planned against an older one. The result is never zero.
func AdjacencyFence(indexID, incarnation uint64) uint64 {
	h := indexID*0x9e3779b97f4a7c15 ^ incarnation*0xc2b2ae3d27d4eb4f
	h ^= h >> 29
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 32
	return h | 1
}
