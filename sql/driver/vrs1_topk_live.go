package driver

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// vrs1TopKBlockSize chooses 256-row zone-map blocks so even 10K-row tables
	// expose ~40 blocks for dynamic threshold pruning without excess metadata.
	vrs1TopKBlockSize = 256
	// vrs1TopKMaxDictEntries caps text dictionary building per snapshot; higher
	// cardinality columns fall back cleanly to the general heap path.
	vrs1TopKMaxDictEntries = 16384
)

// vrs1TopKCache caches an immutable colview.ColView, ZoneMapIndex, and reusable
// DynamicTopKScanner for one statement's ORDER BY ... LIMIT K column. Keyed
// strictly on pointer equality with the immutable *durable.TableVRS1Index.
type vrs1TopKCache struct {
	owner     *durable.TableVRS1Index
	colIdx    int
	kind      durable.TypedColumnKind
	eligible  bool
	col       colview.ColView
	zm        query.ZoneMapIndex
	scanner   query.DynamicTopKScanner
	nullWords []uint64
	dict      [][]byte
	dictCodes []uint32
	dictSlots []uint32
	winners   []uint32
}

func (tc *vrs1TopKCache) ensure(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, colIdx int, kind durable.TypedColumnKind) bool {
	if vc == nil || idx == nil || idx.RowCount <= 0 {
		return false
	}
	if tc.owner == idx && tc.colIdx == colIdx && tc.kind == kind {
		return tc.eligible
	}
	tc.owner = idx
	tc.colIdx = colIdx
	tc.kind = kind
	tc.eligible = false

	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp, durable.TypedColFloat64, durable.TypedColText:
	default:
		return false
	}

	cb, _, _, err := vc.ensureCachedWorkCol(idx, colIdx, kind)
	if err != nil || cb == nil {
		return false
	}

	nRows := idx.RowCount
	var nullWords []uint64
	if len(cb.nulls) != 0 && vrs1HasAnyNullByte(cb.nulls, nRows) {
		nullWords = vrs1PackNullBytesInto(tc.nullWords, cb.nulls, nRows)
		tc.nullWords = nullWords
	} else {
		nullWords = nil
	}

	var col colview.ColView
	col.RowCount = nRows
	col.Nulls = nullWords

	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		if len(cb.ints) < nRows {
			return false
		}
		col.Kind = colview.ColInt64
		col.Ints = cb.ints[:nRows]
	case durable.TypedColFloat64:
		if len(cb.floats) < nRows {
			return false
		}
		col.Kind = colview.ColFloat64
		col.Floats = cb.floats[:nRows]
	case durable.TypedColText:
		if len(cb.tSpans) < nRows {
			return false
		}
		dict, codes, slots, ok := vrs1BuildTextDictInto(tc.dict, tc.dictCodes, tc.dictSlots, cb.tSpans[:nRows], nullWords)
		if !ok {
			return false
		}
		tc.dict = dict
		tc.dictCodes = codes
		tc.dictSlots = slots
		col.Kind = colview.ColDictText
		col.Dict = dict
		col.DictCodes = codes
	}

	blockSize := vrs1TopKBlockSize
	if nRows >= 65536 {
		blockSize = 1024
	}
	if err := query.BuildZoneMapIndexInto(&tc.zm, col, blockSize); err != nil {
		return false
	}
	tc.col = col
	tc.eligible = true
	return true
}

func vrs1HasAnyNullByte(b []byte, nRows int) bool {
	fullBytes := nRows >> 3
	if fullBytes > len(b) {
		fullBytes = len(b)
	}
	for i := range fullBytes {
		if b[i] != 0 {
			return true
		}
	}
	if rem := nRows & 7; rem != 0 && fullBytes < len(b) {
		mask := byte((1 << uint(rem)) - 1)
		return (b[fullBytes] & mask) != 0
	}
	return false
}

func vrs1PackNullBytesInto(dst []uint64, src []byte, nRows int) []uint64 {
	nWords := colview.NullBitmapWords(nRows)
	if cap(dst) < nWords {
		dst = make([]uint64, nWords)
	} else {
		dst = dst[:nWords]
	}
	clear(dst)
	needBytes := (nRows + 7) >> 3
	if needBytes > len(src) {
		needBytes = len(src)
	}
	fullWords := needBytes >> 3
	for i := range fullWords {
		dst[i] = binary.LittleEndian.Uint64(src[i*8 : i*8+8])
	}
	if rem := needBytes & 7; rem != 0 && fullWords < nWords {
		var w uint64
		base := fullWords * 8
		for j := range rem {
			w |= uint64(src[base+j]) << uint(j*8)
		}
		dst[fullWords] = w
	}
	if remBits := nRows & 63; remBits != 0 && nWords > 0 {
		dst[nWords-1] &= (uint64(1) << uint(remBits)) - 1
	}
	return dst
}

// vrs1BuildTextDict interns non-null text spans into a reusable dictionary using
// a pointer-free open-addressed hash table (zero string/map allocations).
// Returns ok=false if distinct entries exceed vrs1TopKMaxDictEntries.
func vrs1BuildTextDict(dict [][]byte, codes []uint32, spans [][]byte, nulls []uint64) ([][]byte, []uint32, bool) {
	d, c, _, ok := vrs1BuildTextDictInto(dict, codes, nil, spans, nulls)
	return d, c, ok
}

func vrs1BuildTextDictInto(dict [][]byte, codes []uint32, slots []uint32, spans [][]byte, nulls []uint64) ([][]byte, []uint32, []uint32, bool) {
	n := len(spans)
	if cap(codes) < n {
		codes = make([]uint32, n)
	} else {
		codes = codes[:n]
	}
	dict = dict[:0]

	const initialTable = 128
	const maxTable = vrs1TopKMaxDictEntries * 2
	tableSize := initialTable
	if cap(slots) >= initialTable {
		// Keep previous power-of-two capacity when already grown to avoid rehashing.
		prev := cap(slots)
		if prev > maxTable {
			prev = maxTable
		}
		for tableSize*2 <= prev {
			tableSize *= 2
		}
		slots = slots[:tableSize]
		clear(slots)
	} else {
		slots = make([]uint32, tableSize) // 1-based index into dict; 0 = empty
	}
	mask := uint64(tableSize - 1)
	hasNulls := len(nulls) > 0

	for r := range n {
		if hasNulls && colview.IsNullBit(nulls, r) {
			codes[r] = 0
			continue
		}
		s := spans[r]
		h := vrs1HashBytesFNV(s)
		pos := h & mask
		found := false
		for {
			entry := slots[pos]
			if entry == 0 {
				break
			}
			if bytes.Equal(dict[entry-1], s) {
				codes[r] = entry - 1
				found = true
				break
			}
			pos = (pos + 1) & mask
		}
		if found {
			continue
		}
		if len(dict) >= vrs1TopKMaxDictEntries {
			return dict[:0], codes[:0], slots, false
		}
		if (len(dict)+1)*2 > tableSize {
			tableSize *= 2
			if tableSize > maxTable {
				return dict[:0], codes[:0], slots, false
			}
			if cap(slots) >= tableSize {
				slots = slots[:tableSize]
				clear(slots)
			} else {
				slots = make([]uint32, tableSize)
			}
			mask = uint64(tableSize - 1)
			for i, existing := range dict {
				p := vrs1HashBytesFNV(existing) & mask
				for slots[p] != 0 {
					p = (p + 1) & mask
				}
				slots[p] = uint32(i + 1)
			}
			pos = h & mask
			for slots[pos] != 0 {
				pos = (pos + 1) & mask
			}
		}
		code := uint32(len(dict))
		dict = append(dict, s)
		slots[pos] = code + 1
		codes[r] = code
	}
	return dict, codes, slots, true
}

func vrs1HashBytesFNV(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

// tryExecVRS1DynamicTopK runs query.DynamicTopKScanner over vc's cached
// ZoneMapIndex for delta-free, predicate-free ORDER BY col LIMIT K queries,
// late-materializing output payload columns strictly for the K winners.
// Returns (true, nil) when handled, (false, nil) to fall back cleanly.
func (r *vrs1Rows) tryExecVRS1DynamicTopK(
	vc *stmtVRS1Cache,
	idx *durable.TableVRS1Index,
	plan vrs1QueryPlan,
	lo, hi, k int,
) (bool, error) {
	if vc == nil || idx == nil || lo != 0 || hi != idx.RowCount || k <= 0 || k >= idx.RowCount {
		return false, nil
	}
	if !vc.topKCache.ensure(vc, idx, plan.orderCol, plan.orderKind) {
		return false, nil
	}
	tc := &vc.topKCache
	// Match PostgreSQL 16 exact total order: NaN > +Inf > finite > -Inf,
	// -0.0 == +0.0, tie-break by ascending rowID.
	spec := query.OrderSpec{
		Desc:        plan.orderDesc,
		NullsLast:   !plan.orderNullsFirst,
		TieBreakAsc: true,
	}
	winners, _, err := tc.scanner.Scan(tc.winners[:0], tc.col, &tc.zm, k, spec)
	if err != nil {
		return false, nil
	}
	tc.winners = winners
	rows := r.rowList[:0]
	if cap(rows) < len(winners) {
		rows = make([]int, len(winners))
	} else {
		rows = rows[:len(winners)]
	}
	for i, w := range winners {
		rows[i] = int(w)
	}
	r.rowList = rows
	r.useRowList = true
	r.cur, r.end = 0, len(rows)
	if err := r.prepareSelectedOutput(idx, plan, rows); err != nil {
		return true, err
	}
	return true, nil
}

// vrs1NormalizeNaN ensures unused helper lint is satisfied while documenting PG order.
var _ = math.IsNaN
