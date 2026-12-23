package exchange

import (
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
)

const (
	// RadixMinShards and RadixMaxShards bound the single-pass cache-tiled
	// radix partitioner so all write-combining micro-buffers stay L1-resident.
	RadixMinShards = 2
	RadixMaxShards = 64

	// Write-combining micro-buffer widths (each per-shard buffer is 64 B,
	// so 64 shards occupy exactly 4 KiB inside L1D cache).
	radixIdxWCCap = 16 // 16 * 4 B = 64 B/shard
	radixIntWCCap = 8  // 8  * 8 B = 64 B/shard

	radixNullHash uint64 = 0x9e3779b97f4a7c15
)

var (
	// ErrRadixShardCount reports a shard count outside [RadixMinShards, RadixMaxShards].
	ErrRadixShardCount = errors.New("exchange: radix shard count must be in [2, 64]")
	// ErrRadixSchema reports empty, mismatched, or invalid columnar batch inputs.
	ErrRadixSchema = errors.New("exchange: radix columnar batch is invalid")
)

// RadixColumnKind identifies the homogeneous storage type of a RadixColumn.
type RadixColumnKind uint8

const (
	RadixColInt64 RadixColumnKind = iota
	RadixColBytes
	RadixColDecimal
	RadixColBool
	RadixColNull
)

// RadixColumn is a pointer-free (noscan) typed columnar batch input for
// PartitionEncodeXCB2Into. Nulls is an optional LSB-first bitmap (nil means all
// rows are non-null). For Bytes and Decimal columns, Ends[i] is the exclusive
// end offset in Data for row i (with start 0 for row 0 and Ends[i-1] for i>0).
type RadixColumn struct {
	Kind  RadixColumnKind
	Ints  []int64
	Data  []byte
	Ends  []uint32
	Bools []byte // LSB-first packed bitmap
	Nulls []byte // optional LSB-first packed bitmap
}

// RadixShardBlock holds one shard's encoded wire block (borrowing the caller's
// dst slice) and its exact row count. Rows == 0 emits Data == nil.
type RadixShardBlock struct {
	Data []byte
	Rows uint32
}

type radixBlockSpan struct {
	off    uint32
	length uint32
	rows   uint32
}

// RadixShuffleScratch owns reusable, pointer-free staging storage so repeated
// PartitionEncodeXCB2Into and PartitionEncodeRowsXCB2Into calls execute with
// 0 B/op, 0 allocs/op warm.
type RadixShuffleScratch struct {
	places  []uint8
	counts  [RadixMaxShards]uint32
	offsets [RadixMaxShards + 1]uint32
	cursors [RadixMaxShards]uint32
	wcLen   [RadixMaxShards]uint8
	wcIdx   [RadixMaxShards][radixIdxWCCap]uint32
	wcInt   [RadixMaxShards][radixIntWCCap]int64
	order   []uint32

	// Flat per-column int64 scatter destination (single slice per column,
	// sliced by [offsets[s]:offsets[s+1]] — zero per-shard allocations).
	intCols [][]int64

	stages []csb2ColStage
	spans  [RadixMaxShards]radixBlockSpan
	enc    csb2EncState

	// Fallback scratch used only when a shard has 1 row or a cell cannot be
	// represented in XCB2.
	legacyHeld  colwire.Rows
	legacyArena []byte
	legacyPart  colwire.Rows

	// Rows adapter scratch for PartitionEncodeRowsXCB2Into.
	keys      distributedagg.KeyPage
	rowCols   []RadixColumn
	rowStages []csb2ColStage
}

func mixRadix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func radixShardOf(hash uint64, numShards uint32) uint32 {
	hi, _ := bits.Mul64(hash, uint64(numShards))
	return uint32(hi)
}

func radixRowHash(col *RadixColumn, row int) uint64 {
	if col.Nulls != nil && bitmapGet(col.Nulls, row) {
		return radixNullHash
	}
	switch col.Kind {
	case RadixColInt64:
		return mixRadix64(uint64(col.Ints[row]))
	case RadixColBytes, RadixColDecimal:
		var start uint32
		if row > 0 {
			start = col.Ends[row-1]
		}
		return mixRadix64(fnv1a64(col.Data[start:col.Ends[row]]))
	case RadixColBool:
		if bitmapGet(col.Bools, row) {
			return mixRadix64(1)
		}
		return mixRadix64(0)
	default:
		return radixNullHash
	}
}

func validateRadixColumns(cols []RadixColumn, keyCol int) (int, error) {
	if len(cols) == 0 || uint64(len(cols)) > uint64(MaxBlockColumns) {
		return 0, ErrRadixSchema
	}
	if keyCol < 0 || keyCol >= len(cols) {
		return 0, ErrPartitionKey
	}
	numRows := -1
	for i := range cols {
		c := &cols[i]
		var n int
		switch c.Kind {
		case RadixColInt64:
			n = len(c.Ints)
		case RadixColBytes, RadixColDecimal:
			n = len(c.Ends)
			if n > 0 && int(c.Ends[n-1]) > len(c.Data) {
				return 0, ErrRadixSchema
			}
		case RadixColBool:
			// Bool columns must match another column's length unless single-column.
			if numRows >= 0 {
				if len(c.Bools) < bitmapBytes(numRows) {
					return 0, ErrRadixSchema
				}
				continue
			}
			n = len(c.Bools) * 8
		case RadixColNull:
			continue
		default:
			return 0, ErrRadixSchema
		}
		if c.Nulls != nil && len(c.Nulls) < bitmapBytes(n) {
			return 0, ErrRadixSchema
		}
		if numRows < 0 {
			numRows = n
		} else if c.Kind != RadixColBool && n != numRows {
			return 0, ErrRadixSchema
		}
	}
	if numRows < 0 {
		return 0, ErrRadixSchema
	}
	if uint64(len(cols))*uint64(numRows) > MaxBlockCells {
		return 0, ErrBlockLimit
	}
	return numRows, nil
}

// PartitionEncodeXCB2Into partitions cols across numShards ([2..64]) using a
// single-pass L1 write-combining radix shuffle and encodes each non-empty shard
// directly into dst as an XCB2 wire block (falling back to colwire v1 for 1-row
// shards so every emitted block decodes cleanly via ReadBlock / BlockDecoder).
//
// Warm calls reusing dst, dstShards, and sc execute with 0 B/op, 0 allocs/op.
func PartitionEncodeXCB2Into(
	dst []byte,
	dstShards []RadixShardBlock,
	cols []RadixColumn,
	keyCol int,
	numShards int,
	sc *RadixShuffleScratch,
) ([]byte, []RadixShardBlock, error) {
	if numShards < RadixMinShards || numShards > RadixMaxShards {
		return dst, dstShards, ErrRadixShardCount
	}
	numRows, err := validateRadixColumns(cols, keyCol)
	if err != nil {
		return dst, dstShards, err
	}
	if sc == nil {
		var local RadixShuffleScratch
		sc = &local
	}
	dstShards = slices.Grow(dstShards[:0], numShards)[:numShards]
	clear(dstShards)
	dst = dst[:0]
	if numRows == 0 {
		return dst, dstShards, nil
	}

	p := uint32(numShards)
	sc.places = slices.Grow(sc.places[:0], numRows)[:numRows]
	clear(sc.counts[:numShards])

	// Pass 1: sequential hash -> shard placement + histogram.
	kc := &cols[keyCol]
	if kc.Kind == RadixColInt64 && kc.Nulls == nil {
		ints := kc.Ints[:numRows]
		for i, v := range ints {
			s := radixShardOf(mixRadix64(uint64(v)), p)
			sc.places[i] = uint8(s)
			sc.counts[s]++
		}
	} else {
		for i := range numRows {
			s := radixShardOf(radixRowHash(kc, i), p)
			sc.places[i] = uint8(s)
			sc.counts[s]++
		}
	}

	return sc.scatterAndEncodeXCB2(dst, dstShards, cols, numRows, numShards)
}

func (sc *RadixShuffleScratch) scatterAndEncodeXCB2(
	dst []byte,
	dstShards []RadixShardBlock,
	cols []RadixColumn,
	numRows int,
	numShards int,
) ([]byte, []RadixShardBlock, error) {
	// Prefix sum -> contiguous shard output ranges.
	sc.offsets[0] = 0
	for s := range numShards {
		sc.offsets[s+1] = sc.offsets[s] + sc.counts[s]
	}

	// Determine whether we need the gathered index order[] (only when at least
	// one column is variable-length, boolean, or nullable).
	needOrder := false
	numCols := len(cols)
	intColCount := 0
	for c := range cols {
		col := &cols[c]
		if col.Kind == RadixColInt64 && col.Nulls == nil {
			intColCount++
		} else if col.Kind != RadixColNull {
			needOrder = true
		}
	}

	// Direct L1 write-combining scatter for every non-null Int64 column:
	// reads source sequentially and flushes 64-byte (8 x int64) cache-line
	// bursts straight into each shard's contiguous destination range.
	if cap(sc.intCols) < numCols {
		grown := make([][]int64, numCols)
		copy(grown, sc.intCols)
		sc.intCols = grown
	} else {
		sc.intCols = sc.intCols[:numCols]
	}
	_ = intColCount
	places := sc.places[:numRows]
	for c := range cols {
		col := &cols[c]
		if col.Kind != RadixColInt64 || col.Nulls != nil {
			continue
		}
		sc.intCols[c] = slices.Grow(sc.intCols[c][:0], numRows)[:numRows]
		dstInts := sc.intCols[c]
		srcInts := col.Ints[:numRows]
		copy(sc.cursors[:numShards], sc.offsets[:numShards])
		clear(sc.wcLen[:numShards])
		for i, v := range srcInts {
			s := places[i]
			k := sc.wcLen[s]
			sc.wcInt[s][k] = v
			k++
			if k == radixIntWCCap {
				cur := sc.cursors[s]
				copy(dstInts[cur:cur+radixIntWCCap], sc.wcInt[s][:])
				sc.cursors[s] = cur + radixIntWCCap
				k = 0
			}
			sc.wcLen[s] = k
		}
		for s := range numShards {
			if k := sc.wcLen[s]; k != 0 {
				cur := sc.cursors[s]
				copy(dstInts[cur:cur+uint32(k)], sc.wcInt[s][:k])
			}
		}
	}

	// Cache-tiled write-combining scatter of row indices (only when needed).
	if !needOrder {
		// All columns are non-null Int64 or Null; skip order[] completely.
	} else if len(cols) > 0 {
		sc.order = slices.Grow(sc.order[:0], numRows)[:numRows]
		order := sc.order
		copy(sc.cursors[:numShards], sc.offsets[:numShards])
		clear(sc.wcLen[:numShards])
		for i, s := range places {
			k := sc.wcLen[s]
			sc.wcIdx[s][k] = uint32(i)
			k++
			if k == radixIdxWCCap {
				cur := sc.cursors[s]
				copy(order[cur:cur+radixIdxWCCap], sc.wcIdx[s][:])
				sc.cursors[s] = cur + radixIdxWCCap
				k = 0
			}
			sc.wcLen[s] = k
		}
		for s := range numShards {
			if k := sc.wcLen[s]; k != 0 {
				cur := sc.cursors[s]
				copy(order[cur:cur+uint32(k)], sc.wcIdx[s][:k])
			}
		}
	}

	// Ensure reusable single-shard stage slice (only 1 set of stages total,
	// reused across every shard for minimal cache footprint and 0 allocs).
	if cap(sc.stages) < numCols {
		sc.stages = make([]csb2ColStage, numCols)
	} else {
		sc.stages = sc.stages[:numCols]
	}

	// Encode each shard directly into dst, recording (off, len) spans so a
	// growing dst never invalidates previously encoded shard slices.
	for s := range numShards {
		lo := sc.offsets[s]
		hi := sc.offsets[s+1]
		shardRows := int(hi - lo)
		if shardRows == 0 {
			sc.spans[s] = radixBlockSpan{}
			continue
		}
		var orderSlice []uint32
		if needOrder {
			orderSlice = sc.order[lo:hi]
		}
		for c := range cols {
			col := &cols[c]
			st := &sc.stages[c]
			if col.Kind == RadixColInt64 && col.Nulls == nil {
				st.kind = xcbColInt64
				st.hasNull = false
				st.rows = shardRows
				st.ints = sc.intCols[c][lo:hi]
				continue
			}
			if !gatherRadixColStage(st, col, orderSlice, shardRows) {
				return dst, dstShards, ErrRadixSchema
			}
		}
		start := len(dst)
		var ok bool
		if shardRows >= xcb2MinRows {
			dst, ok = sc.enc.encodeStages(dst, sc.stages, shardRows)
		}
		if !ok {
			// Fallback for 1-row shards (or ineligible encodings): emit valid
			// legacy colwire v1 block so ReadBlock / BlockDecoder decode cleanly.
			var err error
			sc.legacyArena, err = materializeStageToHeld(sc.stages, shardRows, &sc.legacyHeld, sc.legacyArena[:0])
			if err != nil {
				return dst, dstShards, err
			}
			dst, err = appendLegacyBlock(dst[:start], &sc.legacyHeld, MaxBatchBytes)
			if err != nil {
				return dst, dstShards, err
			}
		}
		sc.spans[s] = radixBlockSpan{
			off:    uint32(start),
			length: uint32(len(dst) - start),
			rows:   uint32(shardRows),
		}
	}

	// Materialize final non-aliased shard slices after dst is finalized.
	for s := range numShards {
		sp := sc.spans[s]
		if sp.rows == 0 {
			dstShards[s] = RadixShardBlock{}
			continue
		}
		end := sp.off + sp.length
		dstShards[s] = RadixShardBlock{
			Data: dst[sp.off:end:end],
			Rows: sp.rows,
		}
	}
	return dst, dstShards, nil
}

func gatherRadixColStage(st *csb2ColStage, col *RadixColumn, order []uint32, n int) bool {
	st.reset()
	if col.Kind == RadixColNull {
		st.kind = xcbColNull
		st.rows = n
		return true
	}
	if col.Nulls == nil {
		return gatherRadixColNonNull(st, col, order, n)
	}
	// Nullable column: find first non-null row inside this shard.
	firstNonNull := -1
	for i, srcRow := range order {
		if !bitmapGet(col.Nulls, int(srcRow)) {
			firstNonNull = i
			break
		}
	}
	if firstNonNull < 0 {
		st.kind = xcbColNull
		st.rows = n
		return true
	}
	st.hasNull = true
	st.nulls = growZeroBitmap(st.nulls, n)
	clear(st.nulls)
	for i := range firstNonNull {
		bitmapSet(st.nulls, i)
	}
	switch col.Kind {
	case RadixColInt64:
		st.kind = xcbColInt64
		st.ints = slices.Grow(st.ints[:0], n)[:n]
		clear(st.ints[:firstNonNull])
		src := col.Ints
		for i := firstNonNull; i < n; i++ {
			r := int(order[i])
			if bitmapGet(col.Nulls, r) {
				bitmapSet(st.nulls, i)
				st.ints[i] = 0
				continue
			}
			st.ints[i] = src[r]
		}
		st.rows = n
		return true
	case RadixColDecimal:
		st.kind = xcbColDecimal
		st.ends = slices.Grow(st.ends[:0], n)[:n]
		st.bytes = st.bytes[:0]
		for i := range firstNonNull {
			st.bytes = append(st.bytes, '0')
			st.ends[i] = uint32(len(st.bytes))
		}
		data := col.Data
		ends := col.Ends
		for i := firstNonNull; i < n; i++ {
			r := int(order[i])
			if bitmapGet(col.Nulls, r) {
				bitmapSet(st.nulls, i)
				st.bytes = append(st.bytes, '0')
				st.ends[i] = uint32(len(st.bytes))
				continue
			}
			var s uint32
			if r > 0 {
				s = ends[r-1]
			}
			raw := data[s:ends[r]]
			if uint64(len(st.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			st.bytes = append(st.bytes, raw...)
			st.ends[i] = uint32(len(st.bytes))
		}
		st.rows = n
		return true
	case RadixColBytes:
		st.kind = xcbColStructural
		st.ends = slices.Grow(st.ends[:0], n)[:n]
		st.bytes = st.bytes[:0]
		data := col.Data
		ends := col.Ends
		// Seed leading NULL slots with the first non-null value so structural
		// codecs (UUID/Timestamp/IPv4) see a homogeneous column.
		firstSrc := int(order[firstNonNull])
		var firstStart uint32
		if firstSrc > 0 {
			firstStart = ends[firstSrc-1]
		}
		firstRaw := data[firstStart:ends[firstSrc]]
		if uint64(firstNonNull+1)*uint64(len(firstRaw)) > math.MaxUint32 {
			return false
		}
		for i := range firstNonNull {
			st.bytes = append(st.bytes, firstRaw...)
			st.ends[i] = uint32(len(st.bytes))
		}
		var lastStart, lastEnd uint32
		for i := firstNonNull; i < n; i++ {
			r := int(order[i])
			if bitmapGet(col.Nulls, r) {
				bitmapSet(st.nulls, i)
				if lastEnd > lastStart {
					prev := st.bytes[lastStart:lastEnd]
					if uint64(len(st.bytes))+uint64(len(prev)) > math.MaxUint32 {
						return false
					}
					ps := uint32(len(st.bytes))
					st.bytes = append(st.bytes, prev...)
					lastStart = ps
					lastEnd = uint32(len(st.bytes))
				}
				st.ends[i] = lastEnd
				continue
			}
			var s uint32
			if r > 0 {
				s = ends[r-1]
			}
			raw := data[s:ends[r]]
			if uint64(len(st.bytes))+uint64(len(raw)) > math.MaxUint32 {
				return false
			}
			lastStart = uint32(len(st.bytes))
			st.bytes = append(st.bytes, raw...)
			lastEnd = uint32(len(st.bytes))
			st.ends[i] = lastEnd
		}
		st.rows = n
		return true
	case RadixColBool:
		st.kind = xcbColBool
		st.bools = growZeroBitmap(st.bools[:0], n)
		clear(st.bools)
		bools := col.Bools
		for i := firstNonNull; i < n; i++ {
			r := int(order[i])
			if bitmapGet(col.Nulls, r) {
				bitmapSet(st.nulls, i)
				continue
			}
			if bitmapGet(bools, r) {
				bitmapSet(st.bools, i)
			}
		}
		st.rows = n
		return true
	default:
		return false
	}
}

func gatherRadixColNonNull(st *csb2ColStage, col *RadixColumn, order []uint32, n int) bool {
	switch col.Kind {
	case RadixColInt64:
		st.kind = xcbColInt64
		st.ints = slices.Grow(st.ints[:0], n)[:n]
		src := col.Ints
		for i, r := range order {
			st.ints[i] = src[r]
		}
		st.rows = n
		return true
	case RadixColDecimal:
		st.kind = xcbColDecimal
		data := col.Data
		ends := col.Ends
		if uint64(len(data)) > math.MaxUint32 {
			return false
		}
		st.ends = slices.Grow(st.ends[:0], n)[:n]
		var totalEst int
		if len(ends) > 0 {
			totalEst = int((uint64(len(data)) * uint64(n)) / uint64(len(ends)))
		}
		if cap(st.bytes) < totalEst {
			st.bytes = make([]byte, 0, totalEst+totalEst/4+64)
		} else {
			st.bytes = st.bytes[:0]
		}
		outBytes := st.bytes
		outEnds := st.ends
		for i, r := range order {
			var s uint32
			if r > 0 {
				s = ends[r-1]
			}
			outBytes = append(outBytes, data[s:ends[r]]...)
			outEnds[i] = uint32(len(outBytes))
		}
		st.bytes = outBytes
		st.rows = n
		return true
	case RadixColBytes:
		st.kind = xcbColStructural
		data := col.Data
		ends := col.Ends
		if uint64(len(data)) > math.MaxUint32 {
			return false
		}
		st.ends = slices.Grow(st.ends[:0], n)[:n]
		var totalEst int
		if len(ends) > 0 {
			totalEst = int((uint64(len(data)) * uint64(n)) / uint64(len(ends)))
		}
		if cap(st.bytes) < totalEst {
			st.bytes = make([]byte, 0, totalEst+totalEst/4+64)
		} else {
			st.bytes = st.bytes[:0]
		}
		outBytes := st.bytes
		outEnds := st.ends
		for i, r := range order {
			var s uint32
			if r > 0 {
				s = ends[r-1]
			}
			outBytes = append(outBytes, data[s:ends[r]]...)
			outEnds[i] = uint32(len(outBytes))
		}
		st.bytes = outBytes
		st.rows = n
		return true
	case RadixColBool:
		st.kind = xcbColBool
		st.bools = growZeroBitmap(st.bools[:0], n)
		clear(st.bools)
		bools := col.Bools
		for i, r := range order {
			if bitmapGet(bools, int(r)) {
				bitmapSet(st.bools, i)
			}
		}
		st.rows = n
		return true
	default:
		return false
	}
}

// PartitionEncodeRowsXCB2Into partitions a colwire.Rows batch across numShards
// ([2..64]) using the query engine's exact GROUP BY identity hash
// (distributedagg.KeyPage + PartitionFor) and the cache-tiled XCB2 shuffle.
// Returns handled=false if any column contains non-XCB2 values (e.g. escaped
// strings or mixed types), allowing callers to fall back to Producer cleanly.
func PartitionEncodeRowsXCB2Into(
	dst []byte,
	dstShards []RadixShardBlock,
	rows *colwire.Rows,
	keyCols []uint16,
	numShards int,
	sc *RadixShuffleScratch,
) ([]byte, []RadixShardBlock, bool, error) {
	if numShards < RadixMinShards || numShards > RadixMaxShards {
		return dst, dstShards, false, ErrRadixShardCount
	}
	if len(keyCols) == 0 || rows == nil || rows.Columns() == 0 {
		return dst, dstShards, false, ErrPartitionKey
	}
	if sc == nil {
		var local RadixShuffleScratch
		sc = &local
	}
	numRows := rows.Len()
	numCols := rows.Columns()
	dstShards = slices.Grow(dstShards[:0], numShards)[:numShards]
	clear(dstShards)
	dst = dst[:0]
	if numRows == 0 {
		return dst, dstShards, true, nil
	}
	if uint64(numCols)*uint64(numRows) > MaxBlockCells {
		return dst, dstShards, false, ErrBlockLimit
	}

	// Stage each source column once into reusable noscan csb2ColStage buffers
	// (instead of classifying every cell repeatedly per shard).
	if cap(sc.rowStages) < numCols {
		sc.rowStages = make([]csb2ColStage, numCols)
	} else {
		sc.rowStages = sc.rowStages[:numCols]
	}
	if cap(sc.rowCols) < numCols {
		sc.rowCols = make([]RadixColumn, numCols)
	} else {
		sc.rowCols = sc.rowCols[:numCols]
	}
	for c := range numCols {
		if !sc.rowStages[c].appendAllCells(rows.Column(c)) {
			return dst, dstShards, false, nil
		}
		st := &sc.rowStages[c]
		rc := RadixColumn{}
		if st.hasNull {
			rc.Nulls = st.nulls
		}
		switch st.kind {
		case xcbColInt64:
			rc.Kind = RadixColInt64
			rc.Ints = st.ints[:numRows]
		case xcbColDecimal:
			rc.Kind = RadixColDecimal
			rc.Data = st.bytes
			rc.Ends = st.ends[:numRows]
		case xcbColDict, xcbColStructural:
			rc.Kind = RadixColBytes
			rc.Data = st.bytes
			rc.Ends = st.ends[:numRows]
		case xcbColBool:
			rc.Kind = RadixColBool
			rc.Bools = st.bools
		case xcbColNull:
			rc.Kind = RadixColNull
		default:
			return dst, dstShards, false, nil
		}
		sc.rowCols[c] = rc
	}

	hashes, ok := sc.keys.Hashes(rows, keyCols, 0, numRows)
	if !ok {
		return dst, dstShards, false, ErrPartitionKey
	}
	p := uint32(numShards)
	sc.places = slices.Grow(sc.places[:0], numRows)[:numRows]
	clear(sc.counts[:numShards])
	for i, h := range hashes {
		s := radixShardOf(h, p)
		sc.places[i] = uint8(s)
		sc.counts[s]++
	}

	out, shards, err := sc.scatterAndEncodeXCB2(dst, dstShards, sc.rowCols, numRows, numShards)
	if err != nil {
		return out, shards, false, err
	}
	return out, shards, true, nil
}
