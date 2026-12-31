package durable

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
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

// wideClusterScratch owns its permutation, integer ranks and reordering
// buffers. Sorted column names and byte arenas borrow from the input until detach.
type wideClusterScratch struct {
	sorted               columnbatch.WideBatch
	ranker               bytesRankScratch
	ranks                [][]uint32
	cards, order, counts []int
	bucketIDs            []uint32
}

func (s *wideClusterScratch) detach() {
	for i := range s.sorted.Cols {
		s.sorted.Cols[i].Name = ""
		s.sorted.Cols[i].Arena = nil
	}
	s.sorted.Cols = s.sorted.Cols[:0]
	s.sorted.Rows = 0
}

// Limit retained column capacity across all current and previous schemas.
func trimWideBatch(batch *columnbatch.WideBatch) {
	budget := int64(2 * storeio.ColumnarWideMaxStripeBytes)
	all := batch.Cols[:cap(batch.Cols)]
	for i := range all {
		col := &all[i]
		n := estimateColumnBytes(col)
		if n > budget {
			*col = columnbatch.Column{}
			continue
		}
		budget -= n
		col.Reset()
		col.Name = ""
	}
	batch.Cols = all[:0]
	batch.Rows = 0
}

func (s *wideClusterScratch) resetBounded() {
	trimWideBatch(&s.sorted)
	// Budget is measured in uint32 elements (4 bytes each).
	budget := (storeio.ColumnarWideMaxStripeBytes / 4) / 4
	ranks := s.ranks[:cap(s.ranks)]
	for i := range ranks {
		ranks[i] = memlife.ReuseCap(ranks[i], budget)
		budget -= cap(ranks[i])
	}
	s.ranks = memlife.ReuseCap(ranks, 2*columnbatch.MaxBatchCols)
	s.cards = memlife.ReuseCap(s.cards, 2*columnbatch.MaxBatchCols)
	s.order = memlife.ReuseCap(s.order, 2*storeio.ColumnarWideLeafMaxRows)
	s.counts = memlife.ReuseCap(s.counts, 2*maxBucketProduct)
	s.bucketIDs = memlife.ReuseCap(s.bucketIDs, 2*storeio.ColumnarWideLeafMaxRows)
}

const (
	maxRankCard      = 4096
	maxBucketProduct = 16384
	maxRankArena     = 1 << 20
)

type bytesRankScratch struct {
	dict                 bytemap.Table[uint32]
	samples, perm, remap []uint32
}

// encode assigns dense lexicographic ranks. Each distinct value is copied
// only into the dictionary. Sorting compares source rows via their indices.
// Excessive cardinality or bytes fall back to direct comparisons.
func (s *bytesRankScratch) encode(dst []uint32, col *columnbatch.Column, rows int) ([]uint32, int) {
	defer s.dict.Reset()
	s.samples = s.samples[:0]
	ids := slices.Grow(dst[:0], rows)[:rows]
	for i := range ids {
		if col.IsNull(i) {
			ids[i] = 0
			continue
		}
		b := col.Bytes(i)
		if len(b) > maxRankArena-s.dict.ArenaBytes() {
			return ids[:0], 0
		}
		id, inserted := s.dict.GetOrPut(b, uint32(len(s.samples)+1))
		if inserted {
			if len(s.samples) == maxRankCard {
				return ids[:0], 0
			}
			s.samples = append(s.samples, uint32(i))
		}
		ids[i] = id
	}

	n := len(s.samples)
	s.perm = slices.Grow(s.perm[:0], n)[:n]
	for i := range s.perm {
		s.perm[i] = uint32(i)
	}
	slices.SortFunc(s.perm, func(a, b uint32) int {
		return bytes.Compare(col.Bytes(int(s.samples[a])), col.Bytes(int(s.samples[b])))
	})
	s.remap = slices.Grow(s.remap[:0], n+1)[:n+1]
	s.remap[0] = 0
	for rank, id := range s.perm {
		s.remap[id+1] = uint32(rank + 1)
	}
	for i, id := range ids {
		ids[i] = s.remap[id]
	}
	return ids, n + 1
}

func reorderFixedSlice[T any](dst, src []T, order []int, nulls []uint64, allNonNull bool) []T {
	out := slices.Grow(dst[:0], len(order))[:len(order)]
	if allNonNull {
		for i, srcRow := range order {
			out[i] = src[srcRow]
		}
		return out
	}
	var zero T
	for i, srcRow := range order {
		if (nulls[i>>6] & (uint64(1) << (uint(i) & 63))) == 0 {
			out[i] = src[srcRow]
		} else {
			out[i] = zero
		}
	}
	return out
}

func reorderWideColumn(dst, src *columnbatch.Column, order []int) error {
	rows := len(order)
	nWords := columnbatch.NullWords(rows)
	dst.Rows = rows
	dst.Nulls = slices.Grow(dst.Nulls[:0], nWords)[:nWords]
	clear(dst.Nulls)
	allNonNull := !src.HasNulls()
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
		dst.I64 = reorderFixedSlice(dst.I64, src.I64, order, dst.Nulls, allNonNull)
	case columnbatch.TypeFloat64:
		dst.F64 = reorderFixedSlice(dst.F64, src.F64, order, dst.Nulls, allNonNull)
	case columnbatch.TypeBool:
		out := slices.Grow(dst.Bools[:0], nWords)[:nWords]
		clear(out)
		for i, srcRow := range order {
			if (allNonNull || (dst.Nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0) && src.Bool(srcRow) {
				out[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
		dst.Bools = out
	case columnbatch.TypeBytes:
		// The stripe encoder gathers live values. Reorder only references
		// here, including when many rows share one large input cell.
		dst.Refs = reorderFixedSlice(dst.Refs, src.Refs, order, dst.Nulls, allNonNull)
		dst.Arena = src.Arena[:len(src.Arena):len(src.Arena)]
	case columnbatch.TypeDynamic:
		dst.Kinds = reorderFixedSlice(dst.Kinds, src.Kinds, order, dst.Nulls, allNonNull)
		dst.Words = reorderFixedSlice(dst.Words, src.Words, order, dst.Nulls, allNonNull)
		dst.Arena = src.Arena[:len(src.Arena):len(src.Arena)]
	default:
		return columnbatch.ErrInvalidColumn
	}
	return nil
}

func (s *wideClusterScratch) cluster(wb *columnbatch.WideBatch, clusterByCols []int) (*columnbatch.WideBatch, error) {
	for _, ci := range clusterByCols {
		if ci < 0 || ci >= len(wb.Cols) {
			return nil, columnbatch.ErrInvalidColumn
		}
	}
	// Sorted ingest and resealing need neither a permutation nor a copy of
	// every column. Stop at the first inversion on unsorted input.
	if wideClusterOrdered(wb, clusterByCols) {
		return wb, nil
	}
	prefix, count := s.rankBytes(wb, clusterByCols)
	rows := wb.Rows
	s.order = slices.Grow(s.order[:0], rows)[:rows]
	order := s.order
	if count > 1 {
		s.groupPrefix(prefix, count)
	} else {
		for i := range order {
			order[i] = i
		}
	}
	if prefix < len(clusterByCols) {
		s.sortTail(wb, clusterByCols, prefix, count)
	}

	sorted := &s.sorted
	sorted.Cols = slices.Grow(sorted.Cols[:0], len(wb.Cols))[:len(wb.Cols)]
	sorted.Rows = rows
	for ci := range wb.Cols {
		col := &wb.Cols[ci]
		sorted.Cols[ci].Init(columnbatch.ColSpec{Name: col.Name, Type: col.Type, Scale: col.Scale})
		if err := reorderWideColumn(&sorted.Cols[ci], &wb.Cols[ci], order); err != nil {
			return nil, err
		}
	}
	return sorted, nil
}

// rankBytes replaces repeated byte comparisons with integer comparisons.
// Its return values describe the leading columns suitable for counting sort.
func (s *wideClusterScratch) rankBytes(wb *columnbatch.WideBatch, clusterByCols []int) (prefixRanked, bucketCount int) {
	rows := wb.Rows
	width := len(clusterByCols)
	s.ranks = slices.Grow(s.ranks[:0], width)[:width]
	s.cards = slices.Grow(s.cards[:0], width)[:width]
	ranks, cards := s.ranks, s.cards
	remaining := storeio.ColumnarWideMaxStripeBytes / 4
	bucketCount = 1
	for k, ci := range clusterByCols {
		ranks[k] = ranks[k][:0]
		if wb.Cols[ci].Type != columnbatch.TypeBytes || remaining < rows {
			continue
		}
		remaining -= rows
		var card int
		ranks[k], card = s.ranker.encode(ranks[k], &wb.Cols[ci], rows)
		if card == 0 {
			continue
		}
		// Only a contiguous prefix can use counting sort. Later ranked
		// columns still accelerate comparisons inside each bucket.
		if k == prefixRanked && bucketCount <= maxBucketProduct/card {
			cards[k] = card
			bucketCount *= card
			prefixRanked++
		}
	}

	return prefixRanked, bucketCount
}

// groupPrefix stably partitions the permutation by its ranked prefix.
func (s *wideClusterScratch) groupPrefix(prefixRanked, bucketCount int) {
	order := s.order
	rows := len(order)
	s.counts = slices.Grow(s.counts[:0], bucketCount+1)[:bucketCount+1]
	clear(s.counts)
	counts := s.counts[1:]
	s.bucketIDs = slices.Grow(s.bucketIDs[:0], rows)[:rows]
	bucketIDs := s.bucketIDs
	for i := 0; i < rows; i++ {
		b := 0
		for k := 0; k < prefixRanked; k++ {
			b = b*s.cards[k] + int(s.ranks[k][i])
		}
		bucketIDs[i] = uint32(b)
		counts[b]++
	}
	// Turn counts into start cursors, then advance them in stable
	// row order. The final cursors are bucket ends with a leading 0.
	sum := 0
	for b, n := range counts {
		counts[b] = sum
		sum += n
	}
	for i, b := range bucketIDs {
		order[counts[b]] = i
		counts[b]++
	}
}

func (s *wideClusterScratch) sortTail(wb *columnbatch.WideBatch, columns []int, prefix, buckets int) {
	var chronological []int64
	if prefix+1 == len(columns) {
		c := &wb.Cols[columns[prefix]]
		if (c.Type == columnbatch.TypeInt64 || c.Type == columnbatch.TypeDecimal) && !c.HasNulls() {
			chronological = c.I64
		}
	}
	compare := func(a, b int) int {
		if chronological != nil {
			if c := cmp.Compare(chronological[a], chronological[b]); c != 0 {
				return c
			}
			return cmp.Compare(a, b)
		}
		for k := prefix; k < len(columns); k++ {
			if ranks := s.ranks[k]; len(ranks) != 0 {
				if c := cmp.Compare(ranks[a], ranks[b]); c != 0 {
					return c
				}
			} else if c := compareWideColRows(&wb.Cols[columns[k]], a, b); c != 0 {
				return c
			}
		}
		// Break ties by source row to preserve input order.
		return cmp.Compare(a, b)
	}
	for i := range buckets {
		rows := s.order
		if buckets > 1 {
			rows = rows[s.counts[i]:s.counts[i+1]]
		}
		if len(rows) < 2 {
			continue
		}
		// Stable partitioning often leaves a timestamp suffix already sorted.
		if chronological != nil {
			j := 1
			for j < len(rows) && chronological[rows[j-1]] <= chronological[rows[j]] {
				j++
			}
			if j == len(rows) {
				continue
			}
		}
		slices.SortFunc(rows, compare)
	}
}

func wideClusterOrdered(wb *columnbatch.WideBatch, cols []int) bool {
	for i := 1; i < wb.Rows; i++ {
		for _, idx := range cols {
			cmp := compareWideColRows(&wb.Cols[idx], i-1, i)
			if cmp > 0 {
				return false
			}
			if cmp < 0 {
				break
			}
		}
	}
	return true
}
