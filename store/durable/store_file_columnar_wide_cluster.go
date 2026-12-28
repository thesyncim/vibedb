package durable

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/memlife"
)

func compareWideColRows(col *columnbatch.Column, a, b int) int {
	aNull := col.IsNull(a)
	bNull := col.IsNull(b)
	if aNull && bNull {
		return 0
	}
	if aNull {
		return -1
	}
	if bNull {
		return 1
	}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return cmp.Compare(col.I64[a], col.I64[b])
	case columnbatch.TypeFloat64:
		return cmp.Compare(col.F64[a], col.F64[b])
	case columnbatch.TypeBool:
		ab, bb := col.Bool(a), col.Bool(b)
		if ab == bb {
			return 0
		}
		if !ab {
			return -1
		}
		return 1
	case columnbatch.TypeBytes:
		return bytes.Compare(col.Bytes(a), col.Bytes(b))
	default:
		return 0
	}
}

type bytesRankScratch struct {
	dict          *bytemap.Table[uint32]
	distinctArena []byte
	distinctOff   []uint32
	perm          []uint32
	remap         []uint32
}

var bytesRankScratchPool = memlife.NewPool[bytesRankScratch](func() *bytesRankScratch {
	return &bytesRankScratch{
		dict:        bytemap.NewTable[uint32](64),
		distinctOff: make([]uint32, 0, 65),
	}
}, (*bytesRankScratch).reset)

func acquireBytesRankScratch() *bytesRankScratch {
	s := bytesRankScratchPool.Get()
	s.distinctOff = append(s.distinctOff, 0)
	return s
}

func (s *bytesRankScratch) reset() bool {
	const maxRanks = 16384
	if s.dict.Len() > maxRanks || s.dict.SlotCount() > 4*maxRanks || s.dict.ArenaBytes() > 1<<20 {
		return false
	}
	s.dict.Reset()
	s.distinctArena = memlife.ReuseBytes(s.distinctArena, 1<<20)
	s.distinctOff = memlife.ReuseCap(s.distinctOff, 2*maxRanks)
	s.perm = memlife.ReuseCap(s.perm, 2*maxRanks)
	s.remap = memlife.ReuseCap(s.remap, 2*maxRanks)
	return true
}

// encodeBytesColRanks assigns dense lexicographic integer ranks (0 = NULL,
// 1..K = sorted distinct values) to a low-cardinality TypeBytes column so
// clustering sort compares uint32 integers instead of calling bytes.Compare
// O(N log N) times. Returns (nil, 0, false) if distinct count exceeds maxCard.
func encodeBytesColRanks(col *columnbatch.Column, rows, maxCard int) ([]uint32, int, bool) {
	if col.Type != columnbatch.TypeBytes || rows == 0 {
		return nil, 0, false
	}
	s := acquireBytesRankScratch()
	defer bytesRankScratchPool.Put(s)
	rawIDs := make([]uint32, rows)
	for r := 0; r < rows; r++ {
		if col.IsNull(r) {
			rawIDs[r] = 0
			continue
		}
		b := col.Bytes(r)
		if id, ok := s.dict.Get(b); ok {
			rawIDs[r] = id
			continue
		}
		nDistinct := len(s.distinctOff) - 1
		if nDistinct >= maxCard || uint64(len(s.distinctArena))+uint64(len(b)) > math.MaxUint32 {
			return nil, 0, false
		}
		id := uint32(nDistinct + 1)
		s.dict.Put(b, id)
		s.distinctArena = append(s.distinctArena, b...)
		s.distinctOff = append(s.distinctOff, uint32(len(s.distinctArena)))
		rawIDs[r] = id
	}
	nDistinct := len(s.distinctOff) - 1
	if nDistinct == 0 {
		return rawIDs, 1, true
	}
	// Map original insertion IDs (1..K) to lexicographically sorted ranks (1..K).
	perm := slices.Grow(s.perm[:0], nDistinct)[:nDistinct]
	for i := range perm {
		perm[i] = uint32(i)
	}
	arena := s.distinctArena
	offs := s.distinctOff
	slices.SortFunc(perm, func(a, b uint32) int {
		return bytes.Compare(arena[offs[a]:offs[a+1]], arena[offs[b]:offs[b+1]])
	})
	remap := slices.Grow(s.remap[:0], nDistinct+1)[:nDistinct+1]
	remap[0] = 0
	for rankIdx, origIdx := range perm {
		remap[origIdx+1] = uint32(rankIdx + 1)
	}
	for r, id := range rawIDs {
		rawIDs[r] = remap[id]
	}
	s.perm = perm
	s.remap = remap
	return rawIDs, nDistinct + 1, true
}

func reorderWideColumn(dst, src *columnbatch.Column, order []int) error {
	rows := len(order)
	nWords := columnbatch.NullWords(rows)
	dst.Rows = rows
	dst.Nulls = make([]uint64, nWords)
	allNonNull := true
	for _, w := range src.Nulls {
		if w != 0 {
			allNonNull = false
			break
		}
	}
	if !allNonNull {
		for i, srcRow := range order {
			if src.IsNull(srcRow) {
				dst.Nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
		dst.RefreshNullState()
	}

	switch src.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		out := make([]int64, rows)
		s := src.I64
		if allNonNull {
			for i, srcRow := range order {
				out[i] = s[srcRow]
			}
		} else {
			for i, srcRow := range order {
				if (dst.Nulls[i>>6] & (uint64(1) << (uint(i) & 63))) == 0 {
					out[i] = s[srcRow]
				}
			}
		}
		dst.I64 = out
	case columnbatch.TypeFloat64:
		out := make([]float64, rows)
		s := src.F64
		if allNonNull {
			for i, srcRow := range order {
				out[i] = s[srcRow]
			}
		} else {
			for i, srcRow := range order {
				if (dst.Nulls[i>>6] & (uint64(1) << (uint(i) & 63))) == 0 {
					out[i] = s[srcRow]
				}
			}
		}
		dst.F64 = out
	case columnbatch.TypeBool:
		out := make([]uint64, nWords)
		for i, srcRow := range order {
			if (allNonNull || (dst.Nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0) && src.Bool(srcRow) {
				out[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
		dst.Bools = out
	case columnbatch.TypeBytes:
		refs := make([]uint64, rows)
		arena := make([]byte, 0, len(src.Arena))
		srcArena := src.Arena
		srcRefs := src.Refs
		if allNonNull {
			for i, srcRow := range order {
				off, length := columnbatch.UnpackRef(srcRefs[srcRow])
				dstOff := len(arena)
				arena = append(arena, srcArena[off:off+length]...)
				refs[i] = columnbatch.PackRef(dstOff, length)
			}
		} else {
			for i, srcRow := range order {
				if (dst.Nulls[i>>6] & (uint64(1) << (uint(i) & 63))) != 0 {
					continue
				}
				off, length := columnbatch.UnpackRef(srcRefs[srcRow])
				dstOff := len(arena)
				arena = append(arena, srcArena[off:off+length]...)
				refs[i] = columnbatch.PackRef(dstOff, length)
			}
		}
		dst.Refs = refs
		dst.Arena = arena
	default:
		// Fallback for dynamic or future column types.
		dst.Rows = 0
		dst.Nulls = dst.Nulls[:0]
		for _, srcRow := range order {
			if err := appendWideColValueFrom(dst, src, srcRow); err != nil {
				return err
			}
		}
	}
	return nil
}

func clusterSortWideBlock(
	wb *columnbatch.WideBatch,
	keys [][]byte,
	clusterByCols []int,
	blockBaseRow uint64,
) (*columnbatch.WideBatch, [][]byte, error) {
	if len(clusterByCols) == 0 {
		return wb, keys, nil
	}
	for _, ci := range clusterByCols {
		if ci < 0 || ci >= len(wb.Cols) {
			return nil, nil, fmt.Errorf("%w: clusterBy col %d out of range [0,%d)", columnbatch.ErrInvalidColumn, ci, len(wb.Cols))
		}
	}
	rows := wb.Rows
	const maxRankCard = 4096
	const maxBucketProduct = 16384

	// Pre-rank low-cardinality TypeBytes cluster_by columns so comparisons are
	// integer compares instead of O(N log N) bytes.Compare calls.
	ranks := make([][]uint32, len(clusterByCols))
	cards := make([]int, len(clusterByCols))
	prefixRanked := 0
	bucketCount := 1
	for k, ci := range clusterByCols {
		if wb.Cols[ci].Type != columnbatch.TypeBytes {
			continue
		}
		r, card, ok := encodeBytesColRanks(&wb.Cols[ci], rows, maxRankCard)
		if !ok {
			continue
		}
		ranks[k] = r
		// Only a contiguous prefix can use counting sort. Later ranked
		// columns still accelerate comparisons inside each bucket.
		if k == prefixRanked && bucketCount <= maxBucketProduct/card {
			cards[k] = card
			bucketCount *= card
			prefixRanked++
		}
	}

	var order []int
	compareTail := func(a, b, startK int) int {
		for k := startK; k < len(clusterByCols); k++ {
			if rk := ranks[k]; rk != nil {
				if c := cmp.Compare(rk[a], rk[b]); c != 0 {
					return c
				}
				continue
			}
			if c := compareWideColRows(&wb.Cols[clusterByCols[k]], a, b); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	}

	if prefixRanked > 0 && bucketCount > 1 && bucketCount <= maxBucketProduct {
		// Stable counting sort on composite low-cardinality prefix key, then sort
		// only within each small bucket (fast insertion sort for mostly-sorted ts!).
		counts := make([]int, bucketCount)
		bucketIDs := make([]uint32, rows)
		for i := 0; i < rows; i++ {
			b := 0
			for k := 0; k < prefixRanked; k++ {
				b = b*cards[k] + int(ranks[k][i])
			}
			bucketIDs[i] = uint32(b)
			counts[b]++
		}
		offsets := make([]int, bucketCount+1)
		for b := 0; b < bucketCount; b++ {
			offsets[b+1] = offsets[b] + counts[b]
		}
		cursor := counts
		copy(cursor, offsets[:bucketCount])
		order = make([]int, rows)
		for i := 0; i < rows; i++ {
			b := bucketIDs[i]
			pos := cursor[b]
			order[pos] = i
			cursor[b] = pos + 1
		}
		// Sort each bucket on remaining clusterByCols (often a single int64 ts).
		if prefixRanked < len(clusterByCols) {
			// Fast specialized path for single trailing non-null int64/decimal column.
			remColIdx := clusterByCols[prefixRanked]
			singleInt64 := prefixRanked+1 == len(clusterByCols) &&
				(wb.Cols[remColIdx].Type == columnbatch.TypeInt64 || wb.Cols[remColIdx].Type == columnbatch.TypeDecimal)
			var i64Vals []int64
			if singleInt64 {
				col := &wb.Cols[remColIdx]
				allNonNull := true
				for _, w := range col.Nulls {
					if w != 0 {
						allNonNull = false
						break
					}
				}
				if allNonNull {
					i64Vals = col.I64
				} else {
					singleInt64 = false
				}
			}
			for b := 0; b < bucketCount; b++ {
				lo, hi := offsets[b], offsets[b+1]
				if hi-lo <= 1 {
					continue
				}
				slice := order[lo:hi]
				if singleInt64 {
					// Quick ascending check: chronological inputs hit O(bucket) directly!
					sorted := true
					prev := i64Vals[slice[0]]
					for j := 1; j < len(slice); j++ {
						cur := i64Vals[slice[j]]
						if cur < prev {
							sorted = false
							break
						}
						prev = cur
					}
					if sorted {
						continue
					}
					if len(slice) <= 64 {
						for j := 1; j < len(slice); j++ {
							keyRow := slice[j]
							keyVal := i64Vals[keyRow]
							p := j - 1
							for p >= 0 && (i64Vals[slice[p]] > keyVal || (i64Vals[slice[p]] == keyVal && slice[p] > keyRow)) {
								slice[p+1] = slice[p]
								p--
							}
							slice[p+1] = keyRow
						}
						continue
					}
					slices.SortFunc(slice, func(a, b int) int {
						if c := cmp.Compare(i64Vals[a], i64Vals[b]); c != 0 {
							return c
						}
						return cmp.Compare(a, b)
					})
					continue
				}
				slices.SortFunc(slice, func(a, b int) int {
					return compareTail(a, b, prefixRanked)
				})
			}
		}
	} else {
		order = make([]int, rows)
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int {
			return compareTail(a, b, 0)
		})
	}

	specs := make([]columnbatch.ColSpec, len(wb.Cols))
	for i := range wb.Cols {
		specs[i] = columnbatch.ColSpec{Name: wb.Cols[i].Name, Type: wb.Cols[i].Type, Scale: wb.Cols[i].Scale}
	}
	var sorted columnbatch.WideBatch
	sorted.ResetSchema(specs...)
	sorted.Rows = rows
	for ci := range wb.Cols {
		if err := reorderWideColumn(&sorted.Cols[ci], &wb.Cols[ci], order); err != nil {
			return nil, nil, err
		}
	}
	// Assign strictly ascending 8-byte BE physical keys for the clustered block.
	newKeys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)
	for i := 0; i < rows; i++ {
		off := i * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], blockBaseRow+uint64(i))
		newKeys[i] = keyArena[off : off+8 : off+8]
	}
	return &sorted, newKeys, nil
}
