package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

// TopK executes zero-decode ORDER BY col ASC/DESC [NULLS FIRST|LAST] LIMIT k
// directly on the TableBSIIndex's compressed BSI1 slices without touching any
// .vjc data page. Allocates 0 B/op, 0 allocs/op warm.
func (idx *TableBSIIndex) TopK(
	dst []storeio.BSITopKEntry,
	col string,
	mask *storeio.RoaringView,
	k int,
	desc bool,
	nullsFirst bool,
	sc *storeio.BSITopKScratch,
) ([]storeio.BSITopKEntry, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return dst, err
	}
	return v.TopKInto(dst, mask, k, desc, nullsFirst, sc), nil
}

// CountDistinct executes zero-decode COUNT(DISTINCT col) directly over a
// TableDictBSIIndex without any hash table or string decoding. 0 B/0 allocs warm.
func (idx *TableDictBSIIndex) CountDistinct(
	col string,
	mask *storeio.RoaringView,
	sc *storeio.BSITopKScratch,
) (uint64, error) {
	v, err := idx.resolveCol(col)
	if err != nil {
		return 0, err
	}
	return v.CountDistinct(mask, sc), nil
}

// CompoundCountSum fuses VBD1 string predicates and BSI1 integer range
// predicates per 8 KiB chunk (skipping dead chunks early) and computes exact
// (matchCount, sum, sumNonNull, sumOK) with zero .vjc page reads and 0 allocs warm.
func CompoundCountSum(
	dictPreds []storeio.CompoundDictPred,
	intPreds []storeio.CompoundIntPred,
	agg *storeio.BSIView,
	sc *storeio.BSITopKScratch,
) (matchCount uint64, sum int64, sumNonNull, sumOK bool) {
	return storeio.CompoundCountSum(dictPreds, intPreds, agg, sc)
}

// CompoundCountDistinct fuses VBD1 string predicates and BSI1 integer range
// predicates per 8 KiB chunk and computes exact COUNT(DISTINCT target) with
// zero hash table and 0 B/0 allocs warm.
func CompoundCountDistinct(
	dictPreds []storeio.CompoundDictPred,
	intPreds []storeio.CompoundIntPred,
	target *storeio.DictBSIView,
	sc *storeio.BSITopKScratch,
) uint64 {
	return storeio.CompoundCountDistinct(dictPreds, intPreds, target, sc)
}
