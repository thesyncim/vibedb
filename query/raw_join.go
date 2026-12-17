package query

import (
	"hash/maphash"

	"github.com/thesyncim/vibejson"
)

// RawJoinKeys provides SQL equality and its matching hash for validated
// scalar operands from transition rows. A caller owns its decoding scratch.
type RawJoinKeys struct {
	seed    maphash.Seed
	scratch []byte
}

// Hash reports whether the value participates in an inner join.
func (k *RawJoinKeys) Hash(raw vibejson.RawValue) (uint64, bool) {
	k.scratch = k.scratch[:0]
	cell := classifyRawInto(raw, &k.scratch)
	if cell.kind == kindNull {
		return 0, false
	}
	if k.seed == (maphash.Seed{}) {
		k.seed = maphash.MakeSeed()
	}
	return hashJoinValue(k.seed, cell), true
}

// Equal uses the same exact decimal and decoded text semantics as SQL.
func (k *RawJoinKeys) Equal(left, right vibejson.RawValue) bool {
	k.scratch = k.scratch[:0]
	a := classifyRawInto(left, &k.scratch)
	b := classifyRawInto(right, &k.scratch)
	return a.kind != kindNull && compareScalar(a, b) == 0
}

// Reset discards unusually large string decoding buffers.
func (k *RawJoinKeys) Reset() {
	if cap(k.scratch) > 64<<10 {
		k.scratch = nil
	}
}

// Compare orders non-null operands with the SQL join engine's ordering.
func (k *RawJoinKeys) Compare(left, right vibejson.RawValue) int {
	k.scratch = k.scratch[:0]
	a := classifyRawInto(left, &k.scratch)
	b := classifyRawInto(right, &k.scratch)
	return compareScalar(a, b)
}
