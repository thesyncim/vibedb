package corpus

import (
	"math"

	"github.com/thesyncim/vibedb/internal/filterset"
)

const invalidSpaceToken uint64 = math.MaxUint64

// FilterSet is a concrete flat uint64 bitset over dense 0-based uint32
// ordinals [0, MaxOrd()) with O(1) cached popcount and zero-allocation
// pushdown across dense, sparse, full-text, and ColBERT retrieval stages.
//
// Prefer Snapshot.NewFilterSet or Snapshot.NewFilterSetForDocIDs to construct a
// generation-bound FilterSet tied to a Snapshot's canonical ordinal space;
// passing a bound FilterSet to a different Snapshot fails closed with
// ErrFilterSetMismatch. Standalone FilterSets created via NewFilterSet or
// NewFullFilterSet carry no snapshot binding and require callers to supply
// ordinals valid for the target Snapshot's canonical ordinal space.
//
// A nil *FilterSet passed inside Query, DenseQuery, SparseQuery,
// TextSearchQuery, or ColBERTQuery means unfiltered (accept all documents).
// A non-nil empty FilterSet (Popcount() == 0) matches zero documents and
// short-circuits retrieval immediately with zero allocations.
//
// Once populated, a FilterSet is safe for concurrent read-only reuse across
// goroutines; callers must not mutate it concurrently with queries.
type FilterSet struct {
	fs         filterset.FilterSet
	spaceToken uint64
}

// NewFilterSet allocates an empty FilterSet covering dense ordinals [0, maxOrd).
func NewFilterSet(maxOrd uint32) *FilterSet {
	f := &FilterSet{}
	f.fs.Reset(maxOrd)
	return f
}

// NewFullFilterSet allocates a FilterSet with every ordinal in [0, maxOrd) set.
func NewFullFilterSet(maxOrd uint32) *FilterSet {
	f := NewFilterSet(maxOrd)
	f.fs.SetAll()
	return f
}

func (f *FilterSet) internal() *filterset.FilterSet {
	if f == nil {
		return nil
	}
	return &f.fs
}

// MaxOrd returns the exclusive upper bound on ordinals represented by f.
func (f *FilterSet) MaxOrd() uint32 { return f.internal().MaxOrd() }

// Popcount returns the cached number of set ordinals in O(1).
func (f *FilterSet) Popcount() int { return f.internal().Popcount() }

// IsEmpty reports whether f is nil or has zero set ordinals.
func (f *FilterSet) IsEmpty() bool { return f.internal().IsEmpty() }

// WordCount returns the number of backing uint64 bitset words.
func (f *FilterSet) WordCount() int { return f.internal().WordCount() }

// Word returns the wordIdx-th 64-ordinal bitmask word, or 0 if out of bounds.
func (f *FilterSet) Word(wordIdx int) uint64 { return f.internal().Word(wordIdx) }

// Has reports whether dense ordinal ord is set in f.
func (f *FilterSet) Has(ord uint32) bool { return f.internal().Has(ord) }

// Set sets ord in f, returning true if ord was newly set.
func (f *FilterSet) Set(ord uint32) bool { return f.internal().Set(ord) }

// Clear clears ord in f, returning true if ord was previously set.
func (f *FilterSet) Clear(ord uint32) bool { return f.internal().Clear(ord) }

// SetRange sets all ordinals in [lo, hi) clamped to [0, MaxOrd()).
func (f *FilterSet) SetRange(lo, hi uint32) { f.internal().SetRange(lo, hi) }

// ClearRange clears all ordinals in [lo, hi) clamped to [0, MaxOrd()).
func (f *FilterSet) ClearRange(lo, hi uint32) { f.internal().ClearRange(lo, hi) }

// SetAll sets every ordinal in [0, MaxOrd()) without reallocating.
func (f *FilterSet) SetAll() { f.internal().SetAll() }

// ClearAll clears every ordinal in f without changing MaxOrd or reallocating.
func (f *FilterSet) ClearAll() { f.internal().ClearAll() }

// Reset reconfigures f as an empty unbound set covering [0, maxOrd), reusing
// backing capacity when sufficient (0 allocs/op on warm reuse). To re-bind f
// to a Snapshot's ordinal space without allocating, use Snapshot.SetFilterSetDocIDs.
func (f *FilterSet) Reset(maxOrd uint32) {
	if f == nil {
		return
	}
	f.spaceToken = 0
	f.fs.Reset(maxOrd)
}

// NextSet returns the smallest set ordinal >= from, or (0, false) if none exists.
func (f *FilterSet) NextSet(from uint32) (uint32, bool) { return f.internal().NextSet(from) }

// Recount masks trailing bits beyond MaxOrd and refreshes the cached popcount.
func (f *FilterSet) Recount() int { return f.internal().Recount() }

// Clone returns an independent deep copy of f preserving any Snapshot binding.
func (f *FilterSet) Clone() *FilterSet {
	if f == nil {
		return nil
	}
	cp := &FilterSet{spaceToken: f.spaceToken}
	f.fs.CopyInto(&cp.fs)
	return cp
}

// CopyInto copies f (including any Snapshot binding) into dst without
// allocating when dst has capacity.
func (f *FilterSet) CopyInto(dst *FilterSet) {
	if dst == nil {
		return
	}
	if f == nil {
		dst.spaceToken = 0
		dst.fs.Reset(0)
		return
	}
	dst.spaceToken = f.spaceToken
	f.fs.CopyInto(&dst.fs)
}

// AppendOrdinals appends all set ordinals in strictly ascending order to dst.
func (f *FilterSet) AppendOrdinals(dst []uint32) []uint32 {
	return f.internal().AppendOrdinals(dst)
}

// Equal reports whether f and other contain the exact same set of ordinals.
func (f *FilterSet) Equal(other *FilterSet) bool {
	return f.internal().Equal(other.internal())
}

func mergeSpaceTokens(a, b *FilterSet) uint64 {
	var ta, tb uint64
	if a != nil {
		ta = a.spaceToken
	}
	if b != nil {
		tb = b.spaceToken
	}
	if ta == invalidSpaceToken || tb == invalidSpaceToken {
		return invalidSpaceToken
	}
	if ta == 0 {
		return tb
	}
	if tb == 0 || ta == tb {
		return ta
	}
	return invalidSpaceToken
}

// AndFilterSetsInto writes the intersection (a & b) into dst with 0 allocs/op
// on warm capacity. Safe when dst aliases a or b. Combining FilterSets bound to
// two different Snapshots marks dst mismatched so queries fail closed.
func AndFilterSetsInto(dst, a, b *FilterSet) {
	if dst == nil {
		return
	}
	tok := mergeSpaceTokens(a, b)
	filterset.AndInto(&dst.fs, a.internal(), b.internal())
	dst.spaceToken = tok
}

// OrFilterSetsInto writes the union (a | b) into dst with 0 allocs/op on warm
// capacity. Safe when dst aliases a or b. Combining FilterSets bound to two
// different Snapshots marks dst mismatched so queries fail closed.
func OrFilterSetsInto(dst, a, b *FilterSet) {
	if dst == nil {
		return
	}
	tok := mergeSpaceTokens(a, b)
	filterset.OrInto(&dst.fs, a.internal(), b.internal())
	dst.spaceToken = tok
}

// AndNotFilterSetsInto writes the difference (a &^ b) into dst with 0 allocs/op
// on warm capacity. Safe when dst aliases a or b. Combining FilterSets bound to
// two different Snapshots marks dst mismatched so queries fail closed.
func AndNotFilterSetsInto(dst, a, b *FilterSet) {
	if dst == nil {
		return
	}
	tok := mergeSpaceTokens(a, b)
	filterset.AndNotInto(&dst.fs, a.internal(), b.internal())
	dst.spaceToken = tok
}
