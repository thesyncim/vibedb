package columnbatch

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"
)

// CompressedOpScratch owns reusable, pointer-free scratch buffers for
// zero-decompress operators so steady-state execution achieves 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type CompressedOpScratch struct {
	i64       []int64
	f64       []float64
	u32       []uint32
	u32b      []uint32
	u32c      []uint32
	dictOffs  []uint32
	dictOffsB []uint32
	hashTab   []uint64
	matchBits [MaxDictHashEntries / 64]uint64
	// Time bucket aggregation state.
	bucketKeys []int64
	bucketCnts []uint64
	bucketTab  []uint64
	// Join state (CSR build-side row index).
	joinCounts  []uint32
	joinOffsets []uint32
	joinCursor  []uint32
	joinRows    []uint32
	codeMap     EncodedDictCodeMap
	// Group-by state indexed directly by integer dictionary code.
	grpCounts []uint64
	grpSeen   []uint8
	grpSumI64 []int64
	grpMinI64 []int64
	grpMaxI64 []int64
	grpSumF64 []float64
	grpMinF64 []float64
	grpMaxF64 []float64
	// Reusable template decode scratch (no per-call heap allocations).
	tmpBytes  []byte
	tplIds    []uint32
	tplCursor [tplMaxTemplates]int
	tplIntBuf [tplMaxTemplates][]int64
	tplStrOff [tplMaxTemplates][]uint32
	// Scratch for FSST/LIKE literal parsing.
	kmpLPS []int
}

func (sc *CompressedOpScratch) ensureI64(n int) []int64 {
	if cap(sc.i64) < n {
		sc.i64 = make([]int64, n)
	} else {
		sc.i64 = sc.i64[:n]
	}
	return sc.i64
}

func (sc *CompressedOpScratch) ensureF64(n int) []float64 {
	if cap(sc.f64) < n {
		sc.f64 = make([]float64, n)
	} else {
		sc.f64 = sc.f64[:n]
	}
	return sc.f64
}

func (sc *CompressedOpScratch) ensureU32(n int) []uint32 {
	if cap(sc.u32) < n {
		sc.u32 = make([]uint32, n)
	} else {
		sc.u32 = sc.u32[:n]
	}
	return sc.u32
}

func (sc *CompressedOpScratch) ensureU32b(n int) []uint32 {
	if cap(sc.u32b) < n {
		sc.u32b = make([]uint32, n)
	} else {
		sc.u32b = sc.u32b[:n]
	}
	return sc.u32b
}

func (sc *CompressedOpScratch) ensureU32c(n int) []uint32 {
	if cap(sc.u32c) < n {
		sc.u32c = make([]uint32, n)
	} else {
		sc.u32c = sc.u32c[:n]
	}
	return sc.u32c
}

func (sc *CompressedOpScratch) ensureHashTab(minSlots int) []uint64 {
	size := 16
	for size < minSlots {
		size <<= 1
	}
	if cap(sc.hashTab) < size {
		sc.hashTab = make([]uint64, size)
	} else {
		sc.hashTab = sc.hashTab[:size]
		clear(sc.hashTab)
	}
	return sc.hashTab
}

// stripeColInfo locates a single column inside a validated standard or wide VCSB stripe.
type stripeColInfo struct {
	rows     int
	colType  ColType
	enc      Encoding
	colFlags uint8
	scale    int8
	hasNulls bool
	allNull  bool
	nullData []byte // raw LE uint64 words when hasNulls && !allNull
	data     []byte // encoding payload after optional null bitset
}

func (ci *stripeColInfo) isNull(row int) bool {
	if ci.allNull {
		return true
	}
	if !ci.hasNulls {
		return false
	}
	w := row >> 6
	word := binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
	return (word>>(uint(row)&63))&1 != 0
}

func (ci *stripeColInfo) nullWord(blockIdx, blockRows int) uint64 {
	if ci.allNull {
		if blockRows >= 64 {
			return ^uint64(0)
		}
		return (uint64(1) << uint(blockRows)) - 1
	}
	if !ci.hasNulls {
		return 0
	}
	word := binary.LittleEndian.Uint64(ci.nullData[blockIdx*8 : blockIdx*8+8])
	if blockRows < 64 {
		word &= (uint64(1) << uint(blockRows)) - 1
	}
	return word
}

// locateStripeCol validates the VCSB header, CRC32C, and column framing, returning
// the parsed metadata and payload slice for colIdx without heap allocations.
func locateStripeCol(src []byte, colIdx int) (stripeColInfo, error) {
	var ci stripeColInfo
	if colIdx < 0 {
		return ci, ErrBoundsExceeded
	}
	if len(src) < stripeHeaderSize {
		return ci, ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return ci, ErrBadMagic
	}
	if src[4] != StripeVersion {
		return ci, ErrBadVersion
	}
	flags := src[5]
	if flags != 0 && flags != stripeFlagWide {
		return ci, ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	maxRows := uint32(MaxBatchRows)
	if flags == stripeFlagWide {
		maxRows = MaxWideStripeRows
	}
	if int(colsU16) > MaxBatchCols || rowsU32 > maxRows {
		return ci, ErrBoundsExceeded
	}
	if colIdx >= int(colsU16) {
		return ci, ErrBoundsExceeded
	}
	if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
		return ci, ErrBadCRC
	}

	numCols := int(colsU16)
	rows := int(rowsU32)
	pos := stripeHeaderSize
	var found bool
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return ci, ErrCorruptStream
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return ci, ErrCorruptStream
		}
		pos += nameLen
		colType := ColType(src[pos])
		enc := Encoding(src[pos+1])
		colFlags := src[pos+2]
		scale := int8(src[pos+3])
		payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		pos += 8
		if !colType.Valid() {
			return ci, ErrInvalidColumn
		}
		if !enc.valid() {
			return ci, ErrInvalidEncoding
		}
		if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
			return ci, ErrBadFlags
		}
		if uint64(payloadLenU32) > uint64(len(src)-pos) {
			return ci, ErrCorruptStream
		}
		payload := src[pos : pos+int(payloadLenU32)]
		pos += int(payloadLenU32)

		if i == colIdx {
			found = true
			ci.rows = rows
			ci.colType = colType
			ci.enc = enc
			ci.colFlags = colFlags
			ci.scale = scale
			if rows > 0 {
				switch colFlags {
				case colFlagAllValid:
					ci.data = payload
				case colFlagAllNull:
					ci.hasNulls = true
					ci.allNull = true
					ci.data = payload
				case 0:
					nw := NullWords(rows)
					nb := nw * 8
					if len(payload) < nb {
						return ci, ErrCorruptStream
					}
					ci.hasNulls = true
					ci.nullData = payload[:nb]
					ci.data = payload[nb:]
				}
			} else {
				ci.data = payload
			}
		}
	}
	if pos != len(src) || !found {
		return ci, ErrCorruptStream
	}
	return ci, nil
}

func emitAllNonNull(ci *stripeColInfo, dst []uint32) []uint32 {
	if ci.allNull || ci.rows == 0 {
		return dst
	}
	if !ci.hasNulls {
		for i := 0; i < ci.rows; i++ {
			dst = append(dst, uint32(i))
		}
		return dst
	}
	nw := NullWords(ci.rows)
	for w := 0; w < nw; w++ {
		blockRows := ci.rows - (w << 6)
		if blockRows > 64 {
			blockRows = 64
		}
		valid := ^ci.nullWord(w, blockRows)
		if blockRows < 64 {
			valid &= (uint64(1) << uint(blockRows)) - 1
		}
		base := uint32(w << 6)
		for valid != 0 {
			bit := bits.TrailingZeros64(valid)
			dst = append(dst, base+uint32(bit))
			valid &= valid - 1
		}
	}
	return dst
}

// ---------- 1. EncDoD zero-decompress range filter & time-bucket aggregation ----------

// FilterEncodedInt64Range evaluates lo <= col <= hi (respecting hasLo/hasHi)
// directly on encoded int64/decimal stripes. On EncDoD, mini-blocks are pruned
// in O(1) via their [minVal, maxVal] header; contained mini-blocks emit all
// non-null rows without decoding; only straddling boundary mini-blocks decode.
func FilterEncodedInt64Range(
	stripe []byte,
	colIdx int,
	lo, hi int64,
	hasLo, hasHi bool,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeInt64 && ci.colType != TypeDecimal {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if hasLo && hasHi && lo > hi {
		return dst, true, nil
	}
	if !hasLo && !hasHi {
		return emitAllNonNull(&ci, dst), true, nil
	}

	switch ci.enc {
	case EncConst:
		if len(ci.data) != 8 {
			return dst, false, ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(ci.data))
		if (!hasLo || v >= lo) && (!hasHi || v <= hi) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncDoD:
		numBlocks, blocksStart, err := validateDoDHeader(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		var tmp [dodMiniBlockRows]int64
		for b := 0; b < numBlocks; b++ {
			blockData, err := dodBlockSlice(ci.data, numBlocks, blocksStart, b)
			if err != nil {
				return dst, false, err
			}
			rowStart := b << 6
			blockRows := ci.rows - rowStart
			if blockRows > dodMiniBlockRows {
				blockRows = dodMiniBlockRows
			}
			nullWord := ci.nullWord(b, blockRows)
			validMask := ^uint64(0)
			if blockRows < 64 {
				validMask = (uint64(1) << uint(blockRows)) - 1
			}
			validMask &^= nullWord
			if validMask == 0 {
				continue
			}

			minVal := int64(binary.LittleEndian.Uint64(blockData[16:24]))
			maxVal := int64(binary.LittleEndian.Uint64(blockData[24:32]))
			if minVal > maxVal {
				return dst, false, ErrCorruptStream
			}

			// O(1) disjoint skip.
			if (hasLo && maxVal < lo) || (hasHi && minVal > hi) {
				continue
			}
			// O(1) full-block emit without bit-decoding.
			if (!hasLo || minVal >= lo) && (!hasHi || maxVal <= hi) {
				base := uint32(rowStart)
				for validMask != 0 {
					bit := bits.TrailingZeros64(validMask)
					dst = append(dst, base+uint32(bit))
					validMask &= validMask - 1
				}
				continue
			}
			// Straddling boundary mini-block: decode only this 64-row block.
			if _, _, err := decodeDoDBlock(blockData, blockRows, nullWord, tmp[:blockRows]); err != nil {
				return dst, false, err
			}
			base := uint32(rowStart)
			for validMask != 0 {
				bit := bits.TrailingZeros64(validMask)
				v := tmp[bit]
				if (!hasLo || v >= lo) && (!hasHi || v <= hi) {
					dst = append(dst, base+uint32(bit))
				}
				validMask &= validMask - 1
			}
		}
		return dst, true, nil

	case EncDictHash:
		v, err := parseDictHashInt64Meta(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		// Binary search [codeLo, codeHi] in O(log |D|).
		codeLo := 0
		if hasLo {
			l, r := 0, v.dictCount
			for l < r {
				mid := l + (r-l)/2
				if v.valueAt(mid) < lo {
					l = mid + 1
				} else {
					r = mid
				}
			}
			codeLo = l
		}
		codeHi := v.dictCount - 1
		if hasHi {
			l, r := 0, v.dictCount
			for l < r {
				mid := l + (r-l)/2
				if v.valueAt(mid) <= hi {
					l = mid + 1
				} else {
					r = mid
				}
			}
			codeHi = l - 1
		}
		if codeLo > codeHi {
			return dst, true, nil
		}
		if codeLo == 0 && codeHi == v.dictCount-1 {
			return emitAllNonNull(&ci, dst), true, nil
		}
		var codes []uint32
		if sc != nil {
			codes = sc.ensureU32(ci.rows)
		} else {
			codes = make([]uint32, ci.rows)
		}
		unpackUint32(codes, v.packed, v.bw)
		loU := uint32(codeLo)
		hiU := uint32(codeHi)
		for i := 0; i < ci.rows; i++ {
			if ci.isNull(i) {
				continue
			}
			c := codes[i]
			if c >= uint32(v.dictCount) {
				return dst, false, ErrCorruptStream
			}
			if c >= loU && c <= hiU {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncRLE:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		runs := int(binary.LittleEndian.Uint32(ci.data[0:4]))
		if runs <= 0 || runs > ci.rows || len(ci.data) != 4+runs*10 {
			return dst, false, ErrCorruptStream
		}
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(ci.data[off : off+2]))
			v := int64(binary.LittleEndian.Uint64(ci.data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > ci.rows {
				return dst, false, ErrCorruptStream
			}
			if (!hasLo || v >= lo) && (!hasHi || v <= hi) {
				end := row + runLen
				for i := row; i < end; i++ {
					if !ci.isNull(i) {
						dst = append(dst, uint32(i))
					}
				}
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// TimeBucketCount holds an aggregated count for a floor-divided time bucket.
type TimeBucketCount struct {
	Bucket int64
	Count  uint64
}

func floorDivInt64(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && (r < 0) != (b < 0) {
		q--
	}
	return q
}

func addBucketCount(sc *CompressedOpScratch, bucket int64, delta uint64) {
	if delta == 0 {
		return
	}
	// Small bucket counts: linear scan is faster and 0 allocs.
	if len(sc.bucketKeys) < 64 {
		for i, k := range sc.bucketKeys {
			if k == bucket {
				sc.bucketCnts[i] += delta
				return
			}
		}
		sc.bucketKeys = append(sc.bucketKeys, bucket)
		sc.bucketCnts = append(sc.bucketCnts, delta)
		return
	}
	// Rebuild hash table once when crossing 64 buckets.
	if len(sc.bucketTab) == 0 {
		sz := 256
		sc.bucketTab = make([]uint64, sz)
		mask := uint64(sz - 1)
		for i, k := range sc.bucketKeys {
			h := CanonicalHash64Int64(k) & mask
			for sc.bucketTab[h] != 0 {
				h = (h + 1) & mask
			}
			sc.bucketTab[h] = uint64(i + 1)
		}
	}
	if (len(sc.bucketKeys)+1)*2 > len(sc.bucketTab) {
		sz := len(sc.bucketTab) * 2
		tab := make([]uint64, sz)
		mask := uint64(sz - 1)
		for i, k := range sc.bucketKeys {
			h := CanonicalHash64Int64(k) & mask
			for tab[h] != 0 {
				h = (h + 1) & mask
			}
			tab[h] = uint64(i + 1)
		}
		sc.bucketTab = tab
	}
	mask := uint64(len(sc.bucketTab) - 1)
	h := CanonicalHash64Int64(bucket) & mask
	for {
		slot := sc.bucketTab[h]
		if slot == 0 {
			idx := len(sc.bucketKeys)
			sc.bucketKeys = append(sc.bucketKeys, bucket)
			sc.bucketCnts = append(sc.bucketCnts, delta)
			sc.bucketTab[h] = uint64(idx + 1)
			return
		}
		idx := int(slot - 1)
		if sc.bucketKeys[idx] == bucket {
			sc.bucketCnts[idx] += delta
			return
		}
		h = (h + 1) & mask
	}
}

func sortBuckets(dst []TimeBucketCount) {
	// Insertion sort for small slices, heapsort for large (0 allocs).
	n := len(dst)
	if n <= 32 {
		for i := 1; i < n; i++ {
			k := dst[i]
			j := i - 1
			for j >= 0 && dst[j].Bucket > k.Bucket {
				dst[j+1] = dst[j]
				j--
			}
			dst[j+1] = k
		}
		return
	}
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := 2*root + 1
			if child >= hi {
				break
			}
			if child+1 < hi && dst[child].Bucket < dst[child+1].Bucket {
				child++
			}
			if dst[root].Bucket >= dst[child].Bucket {
				break
			}
			dst[root], dst[child] = dst[child], dst[root]
			root = child
		}
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		dst[0], dst[end] = dst[end], dst[0]
		siftDown(0, end)
	}
}

// AggregateEncodedTimeBuckets aggregates non-null timestamp counts into
// floor-divided buckets of size bucketWidth directly on encoded stripes.
// On EncDoD, when floorDiv(minVal, bucketWidth) == floorDiv(maxVal, bucketWidth),
// the mini-block's non-null count is added in O(1) without decoding timestamps!
func AggregateEncodedTimeBuckets(
	stripe []byte,
	colIdx int,
	bucketWidth int64,
	dst []TimeBucketCount,
	sc *CompressedOpScratch,
) ([]TimeBucketCount, bool, error) {
	dst = dst[:0]
	if bucketWidth <= 0 {
		return dst, false, ErrInvalidBatch
	}
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeInt64 && ci.colType != TypeDecimal {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	sc.bucketKeys = sc.bucketKeys[:0]
	sc.bucketCnts = sc.bucketCnts[:0]
	if len(sc.bucketTab) > 0 {
		clear(sc.bucketTab)
	}

	switch ci.enc {
	case EncConst:
		if len(ci.data) != 8 {
			return dst, false, ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(ci.data))
		var cnt uint64
		if !ci.hasNulls {
			cnt = uint64(ci.rows)
		} else {
			nw := NullWords(ci.rows)
			for w := 0; w < nw; w++ {
				br := ci.rows - (w << 6)
				if br > 64 {
					br = 64
				}
				cnt += uint64(br - bits.OnesCount64(ci.nullWord(w, br)))
			}
		}
		if cnt > 0 {
			dst = append(dst, TimeBucketCount{Bucket: floorDivInt64(v, bucketWidth), Count: cnt})
		}
		return dst, true, nil

	case EncDoD:
		numBlocks, blocksStart, err := validateDoDHeader(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		var tmp [dodMiniBlockRows]int64
		for b := 0; b < numBlocks; b++ {
			blockData, err := dodBlockSlice(ci.data, numBlocks, blocksStart, b)
			if err != nil {
				return dst, false, err
			}
			rowStart := b << 6
			blockRows := ci.rows - rowStart
			if blockRows > dodMiniBlockRows {
				blockRows = dodMiniBlockRows
			}
			nullWord := ci.nullWord(b, blockRows)
			validMask := ^uint64(0)
			if blockRows < 64 {
				validMask = (uint64(1) << uint(blockRows)) - 1
			}
			validMask &^= nullWord
			if validMask == 0 {
				continue
			}

			minVal := int64(binary.LittleEndian.Uint64(blockData[16:24]))
			maxVal := int64(binary.LittleEndian.Uint64(blockData[24:32]))
			if minVal > maxVal {
				return dst, false, ErrCorruptStream
			}
			bMin := floorDivInt64(minVal, bucketWidth)
			bMax := floorDivInt64(maxVal, bucketWidth)
			if bMin == bMax {
				// Entire mini-block maps to a single bucket: O(1) without decoding!
				addBucketCount(sc, bMin, uint64(bits.OnesCount64(validMask)))
				continue
			}
			if _, _, err := decodeDoDBlock(blockData, blockRows, nullWord, tmp[:blockRows]); err != nil {
				return dst, false, err
			}
			for validMask != 0 {
				bit := bits.TrailingZeros64(validMask)
				addBucketCount(sc, floorDivInt64(tmp[bit], bucketWidth), 1)
				validMask &= validMask - 1
			}
		}

	case EncRLE:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		runs := int(binary.LittleEndian.Uint32(ci.data[0:4]))
		if runs <= 0 || runs > ci.rows || len(ci.data) != 4+runs*10 {
			return dst, false, ErrCorruptStream
		}
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(ci.data[off : off+2]))
			v := int64(binary.LittleEndian.Uint64(ci.data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > ci.rows {
				return dst, false, ErrCorruptStream
			}
			var cnt uint64
			if !ci.hasNulls {
				cnt = uint64(runLen)
			} else {
				for i := row; i < row+runLen; i++ {
					if !ci.isNull(i) {
						cnt++
					}
				}
			}
			addBucketCount(sc, floorDivInt64(v, bucketWidth), cnt)
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}

	case EncDeltaFOR:
		vals := sc.ensureI64(ci.rows)
		var col Column
		col.I64 = vals
		if err := decodeInt64Column(nil, &col, EncDeltaFOR, ci.rows, ci.data); err != nil {
			return dst, false, err
		}
		for i := 0; i < ci.rows; i++ {
			if !ci.isNull(i) {
				addBucketCount(sc, floorDivInt64(vals[i], bucketWidth), 1)
			}
		}

	default:
		return dst, false, nil
	}

	for i := range sc.bucketKeys {
		dst = append(dst, TimeBucketCount{Bucket: sc.bucketKeys[i], Count: sc.bucketCnts[i]})
	}
	sortBuckets(dst)
	return dst, true, nil
}

// ---------- 2. EncALP zero-decompress float64 range filter ----------

// FilterEncodedFloat64Range evaluates lo <= col <= hi directly on encoded float64
// stripes. On EncALP, float bounds are mapped conservatively to integer mantissa
// bounds; exceptions are checked strictly with exact float64 comparison.
func FilterEncodedFloat64Range(
	stripe []byte,
	colIdx int,
	lo, hi float64,
	hasLo, hasHi bool,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeFloat64 {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if (hasLo && math.IsNaN(lo)) || (hasHi && math.IsNaN(hi)) {
		return dst, true, nil
	}
	if hasLo && hasHi && lo > hi {
		return dst, true, nil
	}
	if hasLo && math.IsInf(lo, 1) {
		return dst, true, nil
	}
	if hasHi && math.IsInf(hi, -1) {
		return dst, true, nil
	}

	matchF64 := func(v float64) bool {
		if math.IsNaN(v) {
			return false
		}
		return (!hasLo || v >= lo) && (!hasHi || v <= hi)
	}

	switch ci.enc {
	case EncConst:
		if len(ci.data) != 8 {
			return dst, false, ErrCorruptStream
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(ci.data))
		if matchF64(v) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncALP:
		m, err := parseALPMeta(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		// Map float bounds [lo, hi] to tight, conservative mantissa bounds [mLo, mHi].
		var mLo, mHi int64
		mHasLo := hasLo && !math.IsInf(lo, -1)
		mHasHi := hasHi && !math.IsInf(hi, 1)
		emptyNormal := false
		if mHasLo {
			scaled := lo * alpPow10[m.exp] / alpPow10[m.fac]
			if scaled > float64(alpMaxSafeMantissa) {
				emptyNormal = true
			} else if scaled < float64(alpMinSafeMantissa) {
				mHasLo = false
			} else {
				cand := int64(math.Ceil(scaled)) - 1
				if cand < alpMinSafeMantissa {
					cand = alpMinSafeMantissa
				}
				for cand <= alpMaxSafeMantissa && alpDequantize(cand, m.exp, m.fac) < lo {
					cand++
				}
				mLo = cand
			}
		}
		if mHasHi && !emptyNormal {
			scaled := hi * alpPow10[m.exp] / alpPow10[m.fac]
			if scaled < float64(alpMinSafeMantissa) {
				emptyNormal = true
			} else if scaled > float64(alpMaxSafeMantissa) {
				mHasHi = false
			} else {
				cand := int64(math.Floor(scaled)) + 1
				if cand > alpMaxSafeMantissa {
					cand = alpMaxSafeMantissa
				}
				for cand >= alpMinSafeMantissa && alpDequantize(cand, m.exp, m.fac) > hi {
					cand--
				}
				mHi = cand
			}
		}
		if mHasLo && mHasHi && mLo > mHi {
			emptyNormal = true
		}

		// Determine if all non-exception rows can be pruned or emitted directly.
		disjointNormal := emptyNormal || (mHasLo && m.maxM < mLo) || (mHasHi && m.minM > mHi)
		fullNormal := !disjointNormal && (!mHasLo || m.minM >= mLo) && (!mHasHi || m.maxM <= mHi)

		// Helper to merge-walk rows + ascending exception list in O(rows) with 0 allocs.
		excPos := 0
		nextExc := uint32(math.MaxUint32)
		if m.excCount > 0 {
			nextExc = binary.LittleEndian.Uint32(m.excIdx[0:4])
		}
		var mantissas []int64
		if !disjointNormal && !fullNormal {
			if sc != nil {
				mantissas = sc.ensureI64(ci.rows)
			} else {
				mantissas = make([]int64, ci.rows)
			}
			m.unpackMantissas(mantissas)
		}

		if disjointNormal {
			// Skip ALL normal rows in O(1); inspect only exceptions!
			for k := 0; k < m.excCount; k++ {
				idx := binary.LittleEndian.Uint32(m.excIdx[k*4 : k*4+4])
				if ci.isNull(int(idx)) {
					continue
				}
				v := math.Float64frombits(binary.LittleEndian.Uint64(m.excBits[k*8 : k*8+8]))
				if matchF64(v) {
					dst = append(dst, idx)
				}
			}
			return dst, true, nil
		}

		for i := 0; i < ci.rows; i++ {
			ui := uint32(i)
			isExc := ui == nextExc
			if isExc {
				excIdx := excPos
				excPos++
				if excPos < m.excCount {
					nextExc = binary.LittleEndian.Uint32(m.excIdx[excPos*4 : excPos*4+4])
				} else {
					nextExc = math.MaxUint32
				}
				if ci.isNull(i) {
					continue
				}
				v := math.Float64frombits(binary.LittleEndian.Uint64(m.excBits[excIdx*8 : excIdx*8+8]))
				if matchF64(v) {
					dst = append(dst, ui)
				}
				continue
			}
			if ci.isNull(i) {
				continue
			}
			if fullNormal {
				dst = append(dst, ui)
			} else {
				mv := mantissas[i]
				if (!mHasLo || mv >= mLo) && (!mHasHi || mv <= mHi) {
					dst = append(dst, ui)
				}
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// ---------- 3. EncDictHash zero-decompress join, filter, and group-by ----------

// EncodedDictCodeMap stores the exact dictionary-to-dictionary code mapping
// between two EncDictHash columns computed solely via CanonicalHash64 anchors
// with exact value verification on hash match (zero false positives).
type EncodedDictCodeMap struct {
	ProbeToBuild []int32  // len = ProbeCount; matching build code or -1
	ProbeMatched []uint64 // bitset len = NullWords(ProbeCount)
	BuildCount   int
	ProbeCount   int
	MatchedCount int
}

// BuildEncodedDictCodeMap matches |D_build| vs |D_probe| via precomputed
// CanonicalHash64 values and verifies exact equality on hash match.
func BuildEncodedDictCodeMap(
	buildStripe []byte, buildCol int,
	probeStripe []byte, probeCol int,
	dst *EncodedDictCodeMap,
	sc *CompressedOpScratch,
) (bool, error) {
	if dst == nil {
		return false, ErrInvalidBatch
	}
	bci, err := locateStripeCol(buildStripe, buildCol)
	if err != nil {
		return false, err
	}
	pci, err := locateStripeCol(probeStripe, probeCol)
	if err != nil {
		return false, err
	}
	if bci.enc != EncDictHash || pci.enc != EncDictHash || bci.colType != pci.colType {
		return false, nil
	}
	if bci.rows == 0 || pci.rows == 0 || bci.allNull || pci.allNull {
		dst.BuildCount = 0
		dst.ProbeCount = 0
		dst.MatchedCount = 0
		dst.ProbeToBuild = dst.ProbeToBuild[:0]
		dst.ProbeMatched = dst.ProbeMatched[:0]
		return true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}

	switch bci.colType {
	case TypeBytes:
		bv, bOffs, err := parseDictHashBytesMeta(bci.data, bci.rows, sc.dictOffs)
		sc.dictOffs = bOffs
		if err != nil {
			return false, err
		}
		pv, pOffs, err := parseDictHashBytesMeta(pci.data, pci.rows, sc.dictOffsB)
		sc.dictOffsB = pOffs
		if err != nil {
			return false, err
		}
		tab := sc.ensureHashTab(bv.dictCount * 2)
		mask := uint64(len(tab) - 1)
		for d := 0; d < bv.dictCount; d++ {
			pos := bv.hashAt(d) & mask
			for tab[pos] != 0 {
				pos = (pos + 1) & mask
			}
			tab[pos] = uint64(d + 1)
		}
		dst.reset(bv.dictCount, pv.dictCount)
		matched := 0
		for p := 0; p < pv.dictCount; p++ {
			ph := pv.hashAt(p)
			pBytes := pv.entryAt(p)
			pos := ph & mask
			for {
				slot := tab[pos]
				if slot == 0 {
					break
				}
				bd := int(slot - 1)
				if bv.hashAt(bd) == ph && bytes.Equal(bv.entryAt(bd), pBytes) {
					dst.ProbeToBuild[p] = int32(bd)
					dst.ProbeMatched[p>>6] |= uint64(1) << (uint(p) & 63)
					matched++
					break
				}
				pos = (pos + 1) & mask
			}
		}
		dst.MatchedCount = matched
		return true, nil

	case TypeInt64, TypeDecimal:
		bv, err := parseDictHashInt64Meta(bci.data, bci.rows)
		if err != nil {
			return false, err
		}
		pv, err := parseDictHashInt64Meta(pci.data, pci.rows)
		if err != nil {
			return false, err
		}
		tab := sc.ensureHashTab(bv.dictCount * 2)
		mask := uint64(len(tab) - 1)
		for d := 0; d < bv.dictCount; d++ {
			pos := bv.hashAt(d) & mask
			for tab[pos] != 0 {
				pos = (pos + 1) & mask
			}
			tab[pos] = uint64(d + 1)
		}
		dst.reset(bv.dictCount, pv.dictCount)
		matched := 0
		for p := 0; p < pv.dictCount; p++ {
			ph := pv.hashAt(p)
			pvVal := pv.valueAt(p)
			pos := ph & mask
			for {
				slot := tab[pos]
				if slot == 0 {
					break
				}
				bd := int(slot - 1)
				if bv.hashAt(bd) == ph && bv.valueAt(bd) == pvVal {
					dst.ProbeToBuild[p] = int32(bd)
					dst.ProbeMatched[p>>6] |= uint64(1) << (uint(p) & 63)
					matched++
					break
				}
				pos = (pos + 1) & mask
			}
		}
		dst.MatchedCount = matched
		return true, nil

	default:
		return false, nil
	}
}

func (m *EncodedDictCodeMap) reset(buildCount, probeCount int) {
	m.BuildCount = buildCount
	m.ProbeCount = probeCount
	m.MatchedCount = 0
	if cap(m.ProbeToBuild) < probeCount {
		m.ProbeToBuild = make([]int32, probeCount)
	} else {
		m.ProbeToBuild = m.ProbeToBuild[:probeCount]
	}
	for i := range m.ProbeToBuild {
		m.ProbeToBuild[i] = -1
	}
	nw := NullWords(probeCount)
	if cap(m.ProbeMatched) < nw {
		m.ProbeMatched = make([]uint64, nw)
	} else {
		m.ProbeMatched = m.ProbeMatched[:nw]
		clear(m.ProbeMatched)
	}
}

// JoinMode identifies the join semantics of JoinEncodedDictStripes.
type JoinMode uint8

const (
	JoinInner JoinMode = iota
	JoinSemi
	JoinAnti
)

// JoinPair holds a matching (BuildRow, ProbeRow) pair (BuildRow is 0 for Semi/Anti).
type JoinPair struct {
	BuildRow uint32
	ProbeRow uint32
}

// JoinEncodedDictStripes executes Inner, Semi, or Anti equi-JOIN directly on
// bit-packed EncDictHash integer codes using a precomputed or auto-built
// EncodedDictCodeMap — zero string decoding and zero row-level hashing.
// NULL rows never match in Inner/Semi and are excluded from Anti.
func JoinEncodedDictStripes(
	buildStripe []byte, buildCol int,
	probeStripe []byte, probeCol int,
	mode JoinMode,
	codeMap *EncodedDictCodeMap,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	dst = dst[:0]
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	if codeMap == nil {
		ok, err := BuildEncodedDictCodeMap(buildStripe, buildCol, probeStripe, probeCol, &sc.codeMap, sc)
		if err != nil || !ok {
			return dst, ok, err
		}
		codeMap = &sc.codeMap
	}

	bci, err := locateStripeCol(buildStripe, buildCol)
	if err != nil {
		return dst, false, err
	}
	pci, err := locateStripeCol(probeStripe, probeCol)
	if err != nil {
		return dst, false, err
	}
	if bci.enc != EncDictHash || pci.enc != EncDictHash || bci.colType != pci.colType {
		return dst, false, nil
	}
	if pci.rows == 0 || pci.allNull {
		return dst, true, nil
	}

	// Unpack probe codes only (no dictionary entry decoding!).
	var pCount, pBW int
	var pPacked []byte
	switch pci.colType {
	case TypeBytes:
		pv, pOffs, err := parseDictHashBytesMeta(pci.data, pci.rows, sc.dictOffsB)
		sc.dictOffsB = pOffs
		if err != nil {
			return dst, false, err
		}
		pCount, pBW, pPacked = pv.dictCount, pv.bw, pv.packed
	case TypeInt64, TypeDecimal:
		pv, err := parseDictHashInt64Meta(pci.data, pci.rows)
		if err != nil {
			return dst, false, err
		}
		pCount, pBW, pPacked = pv.dictCount, pv.bw, pv.packed
	default:
		return dst, false, nil
	}
	if pCount != codeMap.ProbeCount {
		return dst, false, ErrInvalidBatch
	}
	pCodes := sc.ensureU32b(pci.rows)
	unpackUint32(pCodes, pPacked, pBW)

	switch mode {
	case JoinSemi:
		if codeMap.MatchedCount == 0 {
			return dst, true, nil
		}
		for pr := 0; pr < pci.rows; pr++ {
			if pci.isNull(pr) {
				continue
			}
			pc := pCodes[pr]
			if pc >= uint32(pCount) {
				return dst, false, ErrCorruptStream
			}
			if (codeMap.ProbeMatched[pc>>6]>>(pc&63))&1 != 0 {
				dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
			}
		}
		return dst, true, nil

	case JoinAnti:
		for pr := 0; pr < pci.rows; pr++ {
			if pci.isNull(pr) {
				continue
			}
			pc := pCodes[pr]
			if pc >= uint32(pCount) {
				return dst, false, ErrCorruptStream
			}
			if (codeMap.ProbeMatched[pc>>6]>>(pc&63))&1 == 0 {
				dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
			}
		}
		return dst, true, nil

	case JoinInner:
		if bci.rows == 0 || bci.allNull || codeMap.MatchedCount == 0 {
			return dst, true, nil
		}
		var bCount, bBW int
		var bPacked []byte
		switch bci.colType {
		case TypeBytes:
			bv, bOffs, err := parseDictHashBytesMeta(bci.data, bci.rows, sc.dictOffs)
			sc.dictOffs = bOffs
			if err != nil {
				return dst, false, err
			}
			bCount, bBW, bPacked = bv.dictCount, bv.bw, bv.packed
		case TypeInt64, TypeDecimal:
			bv, err := parseDictHashInt64Meta(bci.data, bci.rows)
			if err != nil {
				return dst, false, err
			}
			bCount, bBW, bPacked = bv.dictCount, bv.bw, bv.packed
		}
		if bCount != codeMap.BuildCount {
			return dst, false, ErrInvalidBatch
		}
		bCodes := sc.ensureU32(bci.rows)
		unpackUint32(bCodes, bPacked, bBW)

		// Build CSR posting list of build row indices per build dict code (0 allocs warm).
		if cap(sc.joinCounts) < bCount {
			sc.joinCounts = make([]uint32, bCount)
		} else {
			sc.joinCounts = sc.joinCounts[:bCount]
			clear(sc.joinCounts)
		}
		for br := 0; br < bci.rows; br++ {
			if bci.isNull(br) {
				continue
			}
			bc := bCodes[br]
			if bc >= uint32(bCount) {
				return dst, false, ErrCorruptStream
			}
			sc.joinCounts[bc]++
		}
		if cap(sc.joinOffsets) < bCount+1 {
			sc.joinOffsets = make([]uint32, bCount+1)
		} else {
			sc.joinOffsets = sc.joinOffsets[:bCount+1]
		}
		if cap(sc.joinCursor) < bCount {
			sc.joinCursor = make([]uint32, bCount)
		} else {
			sc.joinCursor = sc.joinCursor[:bCount]
		}
		var sum uint32
		for d := 0; d < bCount; d++ {
			sc.joinOffsets[d] = sum
			sc.joinCursor[d] = sum
			sum += sc.joinCounts[d]
		}
		sc.joinOffsets[bCount] = sum
		if cap(sc.joinRows) < int(sum) {
			sc.joinRows = make([]uint32, int(sum))
		} else {
			sc.joinRows = sc.joinRows[:int(sum)]
		}
		for br := 0; br < bci.rows; br++ {
			if bci.isNull(br) {
				continue
			}
			bc := bCodes[br]
			pos := sc.joinCursor[bc]
			sc.joinRows[pos] = uint32(br)
			sc.joinCursor[bc] = pos + 1
		}

		// Probe directly by integer code mapping.
		for pr := 0; pr < pci.rows; pr++ {
			if pci.isNull(pr) {
				continue
			}
			pc := pCodes[pr]
			if pc >= uint32(pCount) {
				return dst, false, ErrCorruptStream
			}
			bc := codeMap.ProbeToBuild[pc]
			if bc < 0 {
				continue
			}
			start := sc.joinOffsets[bc]
			end := sc.joinOffsets[bc+1]
			for k := start; k < end; k++ {
				dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: uint32(pr)})
			}
		}
		return dst, true, nil

	default:
		return dst, false, ErrInvalidBatch
	}
}

// FilterEncodedDictEq finds all non-null rows equal to needle in an EncDictHash TypeBytes column
// using O(log |D|) binary search on the sorted dictionary + code scan.
func FilterEncodedDictEq(
	stripe []byte, colIdx int, needle []byte, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeBytes || ci.enc != EncDictHash {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	v, offs, err := parseDictHashBytesMeta(ci.data, ci.rows, sc.dictOffs)
	sc.dictOffs = offs
	if err != nil {
		return dst, false, err
	}
	idx := v.lowerBound(needle)
	if idx >= v.dictCount || !bytes.Equal(v.entryAt(idx), needle) {
		return dst, true, nil
	}
	target := uint32(idx)
	codes := sc.ensureU32(ci.rows)
	unpackUint32(codes, v.packed, v.bw)
	for i := 0; i < ci.rows; i++ {
		if ci.isNull(i) {
			continue
		}
		c := codes[i]
		if c >= uint32(v.dictCount) {
			return dst, false, ErrCorruptStream
		}
		if c == target {
			dst = append(dst, uint32(i))
		}
	}
	return dst, true, nil
}

// FilterEncodedDictRange finds all non-null rows with lo <= val <= hi (respecting hasLo/hasHi)
// in an EncDictHash TypeBytes column via O(log |D|) sorted dictionary pruning.
func FilterEncodedDictRange(
	stripe []byte, colIdx int, lo, hi []byte, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeBytes || ci.enc != EncDictHash {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull {
		return dst, true, nil
	}
	if hasLo && hasHi && bytes.Compare(lo, hi) > 0 {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	v, offs, err := parseDictHashBytesMeta(ci.data, ci.rows, sc.dictOffs)
	sc.dictOffs = offs
	if err != nil {
		return dst, false, err
	}
	codeLo := 0
	if hasLo {
		codeLo = v.lowerBound(lo)
	}
	codeHi := v.dictCount - 1
	if hasHi {
		codeHi = v.upperBound(hi) - 1
	}
	if codeLo > codeHi {
		return dst, true, nil
	}
	if codeLo == 0 && codeHi == v.dictCount-1 {
		return emitAllNonNull(&ci, dst), true, nil
	}
	loU := uint32(codeLo)
	hiU := uint32(codeHi)
	codes := sc.ensureU32(ci.rows)
	unpackUint32(codes, v.packed, v.bw)
	for i := 0; i < ci.rows; i++ {
		if ci.isNull(i) {
			continue
		}
		c := codes[i]
		if c >= uint32(v.dictCount) {
			return dst, false, ErrCorruptStream
		}
		if c >= loU && c <= hiU {
			dst = append(dst, uint32(i))
		}
	}
	return dst, true, nil
}

// FilterEncodedDictLike evaluates SQL LIKE directly on EncDictHash dictionary entries
// once per unique value. Fails safe (handled=false) on non-ASCII case-insensitive edge cases.
func FilterEncodedDictLike(
	stripe []byte, colIdx int, pattern string, caseInsensitive bool, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeBytes || ci.enc != EncDictHash {
		return dst, false, nil
	}
	if caseInsensitive && !isASCIIString(pattern) {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	v, offs, err := parseDictHashBytesMeta(ci.data, ci.rows, sc.dictOffs)
	sc.dictOffs = offs
	if err != nil {
		return dst, false, err
	}
	words := NullWords(v.dictCount)
	clear(sc.matchBits[:words])
	matchCount := 0
	for d := 0; d < v.dictCount; d++ {
		entry := v.entryAt(d)
		if caseInsensitive && !isASCIIBytes(entry) {
			return dst, false, nil
		}
		if matchLikeBytes(entry, pattern, caseInsensitive) {
			sc.matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
			matchCount++
		}
	}
	if matchCount == 0 {
		return dst, true, nil
	}
	if matchCount == v.dictCount {
		return emitAllNonNull(&ci, dst), true, nil
	}
	codes := sc.ensureU32(ci.rows)
	unpackUint32(codes, v.packed, v.bw)
	for i := 0; i < ci.rows; i++ {
		if ci.isNull(i) {
			continue
		}
		c := codes[i]
		if c >= uint32(v.dictCount) {
			return dst, false, ErrCorruptStream
		}
		if (sc.matchBits[c>>6]>>(c&63))&1 != 0 {
			dst = append(dst, uint32(i))
		}
	}
	return dst, true, nil
}

// DictAggOp selects the aggregate computed by GroupByEncodedDict.
type DictAggOp uint8

const (
	DictAggCount DictAggOp = iota
	DictAggSumInt64
	DictAggMinInt64
	DictAggMaxInt64
	DictAggSumFloat64
	DictAggMinFloat64
	DictAggMaxFloat64
)

// DictGroupAgg holds the per-group aggregate indexed by an EncDictHash code.
type DictGroupAgg struct {
	Code     uint32
	Count    uint64
	IntVal   int64
	FloatVal float64
}

// GroupByEncodedDict performs COUNT/SUM/MIN/MAX directly indexed by EncDictHash
// integer code without decoding group-key strings.
func GroupByEncodedDict(
	stripe []byte,
	groupCol int,
	aggCol int,
	aggOp DictAggOp,
	dst []DictGroupAgg,
	sc *CompressedOpScratch,
) ([]DictGroupAgg, bool, error) {
	dst = dst[:0]
	gci, err := locateStripeCol(stripe, groupCol)
	if err != nil {
		return dst, false, err
	}
	if gci.enc != EncDictHash || (gci.colType != TypeBytes && gci.colType != TypeInt64 && gci.colType != TypeDecimal) {
		return dst, false, nil
	}
	if gci.rows == 0 || gci.allNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}

	var dictCount, bw int
	var packed []byte
	if gci.colType == TypeBytes {
		v, offs, err := parseDictHashBytesMeta(gci.data, gci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		dictCount, bw, packed = v.dictCount, v.bw, v.packed
	} else {
		v, err := parseDictHashInt64Meta(gci.data, gci.rows)
		if err != nil {
			return dst, false, err
		}
		dictCount, bw, packed = v.dictCount, v.bw, v.packed
	}

	codes := sc.ensureU32(gci.rows)
	unpackUint32(codes, packed, bw)

	if cap(sc.grpCounts) < dictCount {
		sc.grpCounts = make([]uint64, dictCount)
		sc.grpSeen = make([]uint8, dictCount)
	} else {
		sc.grpCounts = sc.grpCounts[:dictCount]
		sc.grpSeen = sc.grpSeen[:dictCount]
		clear(sc.grpCounts)
		clear(sc.grpSeen)
	}

	switch aggOp {
	case DictAggCount:
		var aci stripeColInfo
		checkAggNull := false
		if aggCol >= 0 {
			aci, err = locateStripeCol(stripe, aggCol)
			if err != nil {
				return dst, false, err
			}
			checkAggNull = aci.hasNulls
			if aci.allNull {
				return dst, true, nil
			}
		}
		for i := 0; i < gci.rows; i++ {
			if gci.isNull(i) || (checkAggNull && aci.isNull(i)) {
				continue
			}
			c := codes[i]
			if c >= uint32(dictCount) {
				return dst, false, ErrCorruptStream
			}
			sc.grpCounts[c]++
			sc.grpSeen[c] = 1
		}
		for d := 0; d < dictCount; d++ {
			if sc.grpSeen[d] != 0 {
				dst = append(dst, DictGroupAgg{Code: uint32(d), Count: sc.grpCounts[d]})
			}
		}
		return dst, true, nil

	case DictAggSumInt64, DictAggMinInt64, DictAggMaxInt64:
		aci, err := locateStripeCol(stripe, aggCol)
		if err != nil {
			return dst, false, err
		}
		if aci.colType != TypeInt64 && aci.colType != TypeDecimal {
			return dst, false, nil
		}
		if aci.allNull {
			return dst, true, nil
		}
		vals := sc.ensureI64(aci.rows)
		var ac Column
		ac.I64 = vals
		ac.Type = aci.colType
		ac.Rows = aci.rows
		if err := decodeInt64Column(nil, &ac, aci.enc, aci.rows, aci.data); err != nil {
			return dst, false, err
		}
		if cap(sc.grpSumI64) < dictCount {
			sc.grpSumI64 = make([]int64, dictCount)
			sc.grpMinI64 = make([]int64, dictCount)
			sc.grpMaxI64 = make([]int64, dictCount)
		} else {
			sc.grpSumI64 = sc.grpSumI64[:dictCount]
			sc.grpMinI64 = sc.grpMinI64[:dictCount]
			sc.grpMaxI64 = sc.grpMaxI64[:dictCount]
			clear(sc.grpSumI64)
		}
		for i := 0; i < gci.rows; i++ {
			if gci.isNull(i) || aci.isNull(i) {
				continue
			}
			c := codes[i]
			if c >= uint32(dictCount) {
				return dst, false, ErrCorruptStream
			}
			v := vals[i]
			sc.grpCounts[c]++
			if sc.grpSeen[c] == 0 {
				sc.grpSeen[c] = 1
				sc.grpSumI64[c] = v
				sc.grpMinI64[c] = v
				sc.grpMaxI64[c] = v
			} else {
				sc.grpSumI64[c] += v
				if v < sc.grpMinI64[c] {
					sc.grpMinI64[c] = v
				}
				if v > sc.grpMaxI64[c] {
					sc.grpMaxI64[c] = v
				}
			}
		}
		for d := 0; d < dictCount; d++ {
			if sc.grpSeen[d] == 0 {
				continue
			}
			var iv int64
			switch aggOp {
			case DictAggSumInt64:
				iv = sc.grpSumI64[d]
			case DictAggMinInt64:
				iv = sc.grpMinI64[d]
			case DictAggMaxInt64:
				iv = sc.grpMaxI64[d]
			}
			dst = append(dst, DictGroupAgg{Code: uint32(d), Count: sc.grpCounts[d], IntVal: iv})
		}
		return dst, true, nil

	case DictAggSumFloat64, DictAggMinFloat64, DictAggMaxFloat64:
		aci, err := locateStripeCol(stripe, aggCol)
		if err != nil {
			return dst, false, err
		}
		if aci.colType != TypeFloat64 {
			return dst, false, nil
		}
		if aci.allNull {
			return dst, true, nil
		}
		vals := sc.ensureF64(aci.rows)
		var ac Column
		ac.F64 = vals
		ac.Type = TypeFloat64
		ac.Rows = aci.rows
		var tmpBatch Batch
		tmpBatch.auxI64 = sc.i64
		err = decodeFloat64Column(&tmpBatch, &ac, aci.enc, aci.rows, aci.data)
		sc.i64 = tmpBatch.auxI64
		if err != nil {
			return dst, false, err
		}
		if cap(sc.grpSumF64) < dictCount {
			sc.grpSumF64 = make([]float64, dictCount)
			sc.grpMinF64 = make([]float64, dictCount)
			sc.grpMaxF64 = make([]float64, dictCount)
		} else {
			sc.grpSumF64 = sc.grpSumF64[:dictCount]
			sc.grpMinF64 = sc.grpMinF64[:dictCount]
			sc.grpMaxF64 = sc.grpMaxF64[:dictCount]
			clear(sc.grpSumF64)
		}
		for i := 0; i < gci.rows; i++ {
			if gci.isNull(i) || aci.isNull(i) {
				continue
			}
			c := codes[i]
			if c >= uint32(dictCount) {
				return dst, false, ErrCorruptStream
			}
			v := vals[i]
			sc.grpCounts[c]++
			if sc.grpSeen[c] == 0 {
				sc.grpSeen[c] = 1
				sc.grpSumF64[c] = v
				sc.grpMinF64[c] = v
				sc.grpMaxF64[c] = v
			} else {
				sc.grpSumF64[c] += v
				if v < sc.grpMinF64[c] {
					sc.grpMinF64[c] = v
				}
				if v > sc.grpMaxF64[c] {
					sc.grpMaxF64[c] = v
				}
			}
		}
		for d := 0; d < dictCount; d++ {
			if sc.grpSeen[d] == 0 {
				continue
			}
			var fv float64
			switch aggOp {
			case DictAggSumFloat64:
				fv = sc.grpSumF64[d]
			case DictAggMinFloat64:
				fv = sc.grpMinF64[d]
			case DictAggMaxFloat64:
				fv = sc.grpMaxF64[d]
			}
			dst = append(dst, DictGroupAgg{Code: uint32(d), Count: sc.grpCounts[d], FloatVal: fv})
		}
		return dst, true, nil

	default:
		return dst, false, ErrInvalidBatch
	}
}

// ---------- 4. EncFSST + EncTemplate + EncDictHash zero-decompress text match ----------

// MatchEncodedTextEq matches exact equality on EncDictHash, EncConst, EncRLE,
// EncFSST, and EncTemplate TypeBytes columns without decompressing non-matching rows.
func MatchEncodedTextEq(
	stripe []byte,
	colIdx int,
	needle []byte,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesPayloadEq(&ci, ci.enc, ci.data, ci.rows, needle, dst, sc)
}

func matchBytesPayloadEq(ci *stripeColInfo, enc Encoding, data []byte, rows int, needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	switch enc {
	case EncConst:
		if len(data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(data[0:4])
		if uint64(l) != uint64(len(data)-4) {
			return dst, false, ErrCorruptStream
		}
		if bytes.Equal(data[4:], needle) {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncDictHash:
		v, offs, err := parseDictHashBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		idx := v.lowerBound(needle)
		if idx >= v.dictCount || !bytes.Equal(v.entryAt(idx), needle) {
			return dst, true, nil
		}
		target := uint32(idx)
		codes := sc.ensureU32(rows)
		unpackUint32(codes, v.packed, v.bw)
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			c := codes[i]
			if c >= uint32(v.dictCount) {
				return dst, false, ErrCorruptStream
			}
			if c == target {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncFSST:
		v, err := parseFSSTMeta(data, rows)
		if err != nil {
			return dst, false, err
		}
		// Direct byte-cursor state machine over FSST code stream:
		// exits immediately on first mismatched symbol without decompressing rows!
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			codes := v.rowCodes(i)
			m := 0
			matched := true
			for p := 0; p < len(codes); p++ {
				c := codes[p]
				if c == fsstEscape {
					p++
					if p >= len(codes) {
						return dst, false, ErrCorruptStream
					}
					if m >= len(needle) || needle[m] != codes[p] {
						matched = false
						break
					}
					m++
					continue
				}
				if int(c) >= v.symCount {
					return dst, false, ErrCorruptStream
				}
				sb := v.symBytes(c)
				if m+len(sb) > len(needle) || !bytes.Equal(sb, needle[m:m+len(sb)]) {
					matched = false
					break
				}
				m += len(sb)
			}
			if matched && m == len(needle) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncTemplate:
		var hasNulls bool
		var nulls []uint64
		if ci != nil && ci.hasNulls && !ci.allNull {
			hasNulls = true
			nw := NullWords(rows)
			nulls = make([]uint64, nw)
			for w := 0; w < nw; w++ {
				nulls[w] = binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
			}
		}
		v, err := parseTemplateMeta(data, rows, hasNulls, nulls)
		if err != nil {
			return dst, false, err
		}
		ids := sc.ensureU32(rows)
		unpackUint32(ids, v.idsPacked, v.idBW)

		// Template-level static framing pruning BEFORE touching any slot sub-stripes!
		var tplPossible [tplMaxTemplates]bool
		var slotVals [tplMaxTemplates][tplMaxSlots][]byte
		anyPossible := v.residualRows > 0
		for t := 0; t < v.numTemplates; t++ {
			td := &v.tpls[t]
			var tp tplPattern
			tp.numSlots = td.numSlots
			for p := 0; p <= td.numSlots; p++ {
				tp.parts[p] = td.parts[p]
			}
			if tp.match(needle, slotVals[t][:td.numSlots]) {
				tplPossible[t] = true
				anyPossible = true
			}
		}
		if !anyPossible {
			return dst, true, nil
		}

		// Build per-template row bitsets only for surviving templates.
		var tplMatched [tplMaxTemplates][]bool
		for t := 0; t < v.numTemplates; t++ {
			if !tplPossible[t] {
				continue
			}
			td := &v.tpls[t]
			// Check each slot sub-stripe directly against expected slot value.
			matchVec := make([]bool, td.rows)
			for k := range matchVec {
				matchVec[k] = true
			}
			for s := 0; s < td.numSlots; s++ {
				sm := &td.slots[s]
				want := slotVals[t][s]
				if sm.kind == tplSlotInt64 {
					wantInt, ok := isCanonicalNonNegInt64(want)
					if !ok {
						clear(matchVec)
						break
					}
					var scCol Column
					scCol.Type = TypeInt64
					scCol.Rows = td.rows
					var tmpBatch Batch
					if err := decodeInt64Column(&tmpBatch, &scCol, sm.enc, td.rows, sm.data); err != nil {
						return dst, false, err
					}
					for k := 0; k < td.rows; k++ {
						if matchVec[k] && scCol.I64[k] != wantInt {
							matchVec[k] = false
						}
					}
				} else {
					subDst, ok, err := matchBytesPayloadEq(nil, sm.enc, sm.data, td.rows, want, nil, sc)
					if err != nil {
						return dst, false, err
					}
					if ok {
						hit := make([]bool, td.rows)
						for _, idx := range subDst {
							hit[idx] = true
						}
						for k := 0; k < td.rows; k++ {
							matchVec[k] = matchVec[k] && hit[k]
						}
					} else {
						var scCol Column
						scCol.Type = TypeBytes
						scCol.Rows = td.rows
						var tmpBatch Batch
						if err := decodeColumn(&tmpBatch, &scCol, sm.enc, colFlagAllValid, td.rows, sm.data); err != nil {
							return dst, false, err
						}
						for k := 0; k < td.rows; k++ {
							if matchVec[k] && !bytes.Equal(scCol.Bytes(k), want) {
								matchVec[k] = false
							}
						}
					}
				}
			}
			tplMatched[t] = matchVec
		}

		var resHit []bool
		if v.residualRows > 0 {
			resHit = make([]bool, v.residualRows)
			subDst, ok, err := matchBytesPayloadEq(nil, v.resEnc, v.resData, v.residualRows, needle, nil, sc)
			if err != nil {
				return dst, false, err
			}
			if ok {
				for _, idx := range subDst {
					resHit[idx] = true
				}
			} else {
				var rc Column
				rc.Type = TypeBytes
				rc.Rows = v.residualRows
				var tmpBatch Batch
				if err := decodeColumn(&tmpBatch, &rc, v.resEnc, colFlagAllValid, v.residualRows, v.resData); err != nil {
					return dst, false, err
				}
				for k := 0; k < v.residualRows; k++ {
					if bytes.Equal(rc.Bytes(k), needle) {
						resHit[k] = true
					}
				}
			}
		}

		// Map template/residual hits back to original row indices.
		var cur [tplMaxTemplates]int
		resCur := 0
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			id := int(ids[i])
			if id < v.numTemplates {
				idx := cur[id]
				cur[id]++
				if tplPossible[id] && tplMatched[id][idx] {
					dst = append(dst, uint32(i))
				}
			} else if id == v.numTemplates && v.residualRows > 0 {
				if resHit[resCur] {
					dst = append(dst, uint32(i))
				}
				resCur++
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// MatchEncodedTextLike evaluates SQL LIKE ('%' multi-char, '_' single-char wildcard)
// directly on EncDictHash, EncConst, EncFSST, and EncTemplate columns.
// Fails safe (handled=false) on non-ASCII Unicode case-folding edge cases.
func MatchEncodedTextLike(
	stripe []byte,
	colIdx int,
	pattern string,
	caseInsensitive bool,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	if caseInsensitive && !isASCIIString(pattern) {
		return dst, false, nil
	}
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesPayloadLike(&ci, ci.enc, ci.data, ci.rows, pattern, caseInsensitive, dst, sc)
}

func matchBytesPayloadLike(ci *stripeColInfo, enc Encoding, data []byte, rows int, pattern string, caseInsensitive bool, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	switch enc {
	case EncConst:
		if len(data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(data[0:4])
		if uint64(l) != uint64(len(data)-4) {
			return dst, false, ErrCorruptStream
		}
		val := data[4:]
		if caseInsensitive && !isASCIIBytes(val) {
			return dst, false, nil
		}
		if matchLikeBytes(val, pattern, caseInsensitive) {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncDictHash:
		v, offs, err := parseDictHashBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		words := NullWords(v.dictCount)
		clear(sc.matchBits[:words])
		matchCount := 0
		for d := 0; d < v.dictCount; d++ {
			entry := v.entryAt(d)
			if caseInsensitive && !isASCIIBytes(entry) {
				return dst, false, nil
			}
			if matchLikeBytes(entry, pattern, caseInsensitive) {
				sc.matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
			}
		}
		if matchCount == 0 {
			return dst, true, nil
		}
		if matchCount == v.dictCount {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
			return dst, true, nil
		}
		codes := sc.ensureU32(rows)
		unpackUint32(codes, v.packed, v.bw)
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			c := codes[i]
			if c >= uint32(v.dictCount) {
				return dst, false, ErrCorruptStream
			}
			if (sc.matchBits[c>>6]>>(c&63))&1 != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncFSST:
		v, err := parseFSSTMeta(data, rows)
		if err != nil {
			return dst, false, err
		}
		// Check for non-ASCII symbol bytes when caseInsensitive (fail safe to decode).
		if caseInsensitive {
			for c := 0; c < v.symCount; c++ {
				if !isASCIIBytes(v.symBytes(uint8(c))) {
					return dst, false, nil
				}
			}
		}
		// Fast path 1: pure prefix pattern "lit%" (no '_' and no inner '%').
		if lit, ok := asPurePrefixPattern(pattern); ok {
			for i := 0; i < rows; i++ {
				if ci != nil && ci.isNull(i) {
					continue
				}
				if fsstRowHasPrefix(&v, i, lit, caseInsensitive) {
					dst = append(dst, uint32(i))
				}
			}
			return dst, true, nil
		}
		// Fast path 2: pure substring pattern "%lit%" (no '_' and no inner '%').
		if lit, ok := asPureSubstringPattern(pattern); ok {
			if len(lit) == 0 {
				if ci != nil {
					return emitAllNonNull(ci, dst), true, nil
				}
				for i := 0; i < rows; i++ {
					dst = append(dst, uint32(i))
				}
				return dst, true, nil
			}
			// Build KMP failure table in sc.kmpLPS (0 allocs warm).
			lps := buildKMPLPS(sc, lit, caseInsensitive)
			// Precompute per-symbol flag: does symbol contain lit[0]?
			var symHasFirst [fsstMaxSymbols]bool
			firstByte := lit[0]
			if caseInsensitive {
				firstByte = toLowerASCII(firstByte)
			}
			for c := 0; c < v.symCount; c++ {
				sb := v.symBytes(uint8(c))
				for _, b := range sb {
					if caseInsensitive {
						b = toLowerASCII(b)
					}
					if b == firstByte {
						symHasFirst[c] = true
						break
					}
				}
			}
			for i := 0; i < rows; i++ {
				if ci != nil && ci.isNull(i) {
					continue
				}
				if caseInsensitive {
					// Check escaped literal bytes for non-ASCII safety.
					codes := v.rowCodes(i)
					nonASCII := false
					for p := 0; p < len(codes); p++ {
						if codes[p] == fsstEscape {
							p++
							if p < len(codes) && codes[p] >= 0x80 {
								nonASCII = true
								break
							}
						}
					}
					if nonASCII {
						return dst, false, nil
					}
				}
				if fsstRowContainsKMP(&v, i, lit, lps, &symHasFirst, caseInsensitive) {
					dst = append(dst, uint32(i))
				}
			}
			return dst, true, nil
		}
		// General LIKE pattern over FSST: decode each row into reusable scratch buffer (0 allocs warm).
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			rowBuf, err := v.decodeRowInto(sc.tmpBytes[:0], i)
			sc.tmpBytes = rowBuf
			if err != nil {
				return dst, false, err
			}
			if caseInsensitive && !isASCIIBytes(rowBuf) {
				return dst, false, nil
			}
			if matchLikeBytes(rowBuf, pattern, caseInsensitive) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncTemplate:
		var hasNulls bool
		var nulls []uint64
		if ci != nil && ci.hasNulls && !ci.allNull {
			hasNulls = true
			nw := NullWords(rows)
			nulls = make([]uint64, nw)
			for w := 0; w < nw; w++ {
				nulls[w] = binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
			}
		}
		v, err := parseTemplateMeta(data, rows, hasNulls, nulls)
		if err != nil {
			return dst, false, err
		}
		ids := sc.ensureU32(rows)
		unpackUint32(ids, v.idsPacked, v.idBW)

		// Template-level static pruning & guaranteed full-template hits!
		const (
			tplSkip   uint8 = 0
			tplHitAll uint8 = 1
			tplCheck  uint8 = 2
		)
		var tplState [tplMaxTemplates]uint8
		for t := 0; t < v.numTemplates; t++ {
			td := &v.tpls[t]
			// Check pure substring "%lit%": if lit is inside ANY static part -> HIT ALL rows!
			if lit, ok := asPureSubstringPattern(pattern); ok {
				foundStatic := len(lit) == 0
				if !foundStatic {
					for p := 0; p <= td.numSlots; p++ {
						if bytesContainsFold(td.parts[p], lit, caseInsensitive) {
							foundStatic = true
							break
						}
					}
				}
				if foundStatic {
					tplState[t] = tplHitAll
					continue
				}
			}
			// Check pure prefix "lit%": compare against static prefix td.parts[0].
			if lit, ok := asPurePrefixPattern(pattern); ok {
				p0 := td.parts[0]
				if len(lit) <= len(p0) {
					if bytesHasPrefixFold(p0, lit, caseInsensitive) {
						tplState[t] = tplHitAll
					} else {
						tplState[t] = tplSkip
					}
					continue
				}
				if !bytesHasPrefixFold(lit, p0, caseInsensitive) {
					tplState[t] = tplSkip
					continue
				}
			}
			tplState[t] = tplCheck
		}

		// Fast check if every template is resolved at template level with no residual.
		needDecode := v.residualRows > 0
		for t := 0; t < v.numTemplates; t++ {
			if tplState[t] == tplCheck {
				needDecode = true
				break
			}
		}
		if !needDecode {
			for i := 0; i < rows; i++ {
				if ci != nil && ci.isNull(i) {
					continue
				}
				id := int(ids[i])
				if id < v.numTemplates && tplState[id] == tplHitAll {
					dst = append(dst, uint32(i))
				}
			}
			return dst, true, nil
		}

		// Decode only templates marked tplCheck.
		var tplCols [tplMaxTemplates][tplMaxSlots]Column
		var tmpBatch Batch
		for t := 0; t < v.numTemplates; t++ {
			if tplState[t] != tplCheck {
				continue
			}
			td := &v.tpls[t]
			for s := 0; s < td.numSlots; s++ {
				sm := &td.slots[s]
				ct := TypeBytes
				if sm.kind == tplSlotInt64 {
					ct = TypeInt64
				}
				col, err := decodeSubStripeColumn(&tmpBatch, ct, sm.enc, td.rows, sm.data)
				if err != nil {
					return dst, false, err
				}
				tplCols[t][s] = col
			}
		}

		var resHit []bool
		if v.residualRows > 0 {
			resHit = make([]bool, v.residualRows)
			subDst, ok, err := matchBytesPayloadLike(nil, v.resEnc, v.resData, v.residualRows, pattern, caseInsensitive, nil, sc)
			if err != nil {
				return dst, false, err
			}
			if ok {
				for _, idx := range subDst {
					resHit[idx] = true
				}
			} else {
				var rc Column
				rc.Type = TypeBytes
				rc.Rows = v.residualRows
				if err := decodeColumn(&tmpBatch, &rc, v.resEnc, colFlagAllValid, v.residualRows, v.resData); err != nil {
					return dst, false, err
				}
				for k := 0; k < v.residualRows; k++ {
					rb := rc.Bytes(k)
					if caseInsensitive && !isASCIIBytes(rb) {
						return dst, false, nil
					}
					if matchLikeBytes(rb, pattern, caseInsensitive) {
						resHit[k] = true
					}
				}
			}
		}

		var cur [tplMaxTemplates]int
		resCur := 0
		var numBuf [24]byte
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			id := int(ids[i])
			if id < v.numTemplates {
				idx := cur[id]
				cur[id]++
				switch tplState[id] {
				case tplSkip:
					continue
				case tplHitAll:
					dst = append(dst, uint32(i))
				case tplCheck:
					td := &v.tpls[id]
					rowBuf := sc.tmpBytes[:0]
					for s := 0; s < td.numSlots; s++ {
						rowBuf = append(rowBuf, td.parts[s]...)
						if td.slots[s].kind == tplSlotInt64 {
							rowBuf = append(rowBuf, strconv.AppendInt(numBuf[:0], tplCols[id][s].I64[idx], 10)...)
						} else {
							rowBuf = append(rowBuf, tplCols[id][s].Bytes(idx)...)
						}
					}
					rowBuf = append(rowBuf, td.parts[td.numSlots]...)
					sc.tmpBytes = rowBuf
					if caseInsensitive && !isASCIIBytes(rowBuf) {
						return dst, false, nil
					}
					if matchLikeBytes(rowBuf, pattern, caseInsensitive) {
						dst = append(dst, uint32(i))
					}
				}
			} else if id == v.numTemplates && v.residualRows > 0 {
				if resHit[resCur] {
					dst = append(dst, uint32(i))
				}
				resCur++
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// ---------- ASCII / LIKE / FSST stream helpers ----------

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func isASCIIBytes(b []byte) bool {
	for _, c := range b {
		if c >= 0x80 {
			return false
		}
	}
	return true
}

func toLowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func byteEqFold(a, b byte, caseInsensitive bool) bool {
	if caseInsensitive {
		return toLowerASCII(a) == toLowerASCII(b)
	}
	return a == b
}

func bytesHasPrefixFold(s, pfx []byte, caseInsensitive bool) bool {
	if len(s) < len(pfx) {
		return false
	}
	if !caseInsensitive {
		return bytes.HasPrefix(s, pfx)
	}
	for i := 0; i < len(pfx); i++ {
		if toLowerASCII(s[i]) != toLowerASCII(pfx[i]) {
			return false
		}
	}
	return true
}

func bytesContainsFold(s, sub []byte, caseInsensitive bool) bool {
	if len(sub) == 0 {
		return true
	}
	if !caseInsensitive {
		return bytes.Contains(s, sub)
	}
	limit := len(s) - len(sub)
	for i := 0; i <= limit; i++ {
		ok := true
		for j := 0; j < len(sub); j++ {
			if toLowerASCII(s[i+j]) != toLowerASCII(sub[j]) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func asPurePrefixPattern(p string) ([]byte, bool) {
	if len(p) == 0 || p[len(p)-1] != '%' {
		return nil, false
	}
	for i := 0; i < len(p)-1; i++ {
		if p[i] == '%' || p[i] == '_' {
			return nil, false
		}
	}
	return []byte(p[:len(p)-1]), true
}

func asPureSubstringPattern(p string) ([]byte, bool) {
	if len(p) < 2 || p[0] != '%' || p[len(p)-1] != '%' {
		return nil, false
	}
	for i := 1; i < len(p)-1; i++ {
		if p[i] == '%' || p[i] == '_' {
			return nil, false
		}
	}
	return []byte(p[1 : len(p)-1]), true
}

func buildKMPLPS(sc *CompressedOpScratch, pat []byte, caseInsensitive bool) []int {
	m := len(pat)
	if cap(sc.kmpLPS) < m {
		sc.kmpLPS = make([]int, m)
	} else {
		sc.kmpLPS = sc.kmpLPS[:m]
	}
	lps := sc.kmpLPS
	lps[0] = 0
	length := 0
	for i := 1; i < m; {
		if byteEqFold(pat[i], pat[length], caseInsensitive) {
			length++
			lps[i] = length
			i++
		} else if length != 0 {
			length = lps[length-1]
		} else {
			lps[i] = 0
			i++
		}
	}
	return lps
}

func fsstRowHasPrefix(v *fsstView, row int, prefix []byte, caseInsensitive bool) bool {
	if len(prefix) == 0 {
		return true
	}
	codes := v.rowCodes(row)
	m := 0
	for p := 0; p < len(codes); p++ {
		c := codes[p]
		if c == fsstEscape {
			p++
			if p >= len(codes) {
				return false
			}
			if !byteEqFold(codes[p], prefix[m], caseInsensitive) {
				return false
			}
			m++
			if m == len(prefix) {
				return true
			}
			continue
		}
		if int(c) >= v.symCount {
			return false
		}
		sb := v.symBytes(c)
		for _, b := range sb {
			if !byteEqFold(b, prefix[m], caseInsensitive) {
				return false
			}
			m++
			if m == len(prefix) {
				return true
			}
		}
	}
	return m == len(prefix)
}

func fsstRowContainsKMP(v *fsstView, row int, pat []byte, lps []int, symHasFirst *[fsstMaxSymbols]bool, caseInsensitive bool) bool {
	codes := v.rowCodes(row)
	q := 0
	m := len(pat)
	for p := 0; p < len(codes); p++ {
		c := codes[p]
		if c == fsstEscape {
			p++
			if p >= len(codes) {
				return false
			}
			b := codes[p]
			for q > 0 && !byteEqFold(b, pat[q], caseInsensitive) {
				q = lps[q-1]
			}
			if byteEqFold(b, pat[q], caseInsensitive) {
				q++
				if q == m {
					return true
				}
			}
			continue
		}
		if int(c) >= v.symCount {
			return false
		}
		// Zero-decompress symbol-level skip: when q == 0 and symbol doesn't contain pat[0],
		// skip the entire multi-byte symbol in a single branch!
		if q == 0 && !symHasFirst[c] {
			continue
		}
		sb := v.symBytes(c)
		for _, b := range sb {
			for q > 0 && !byteEqFold(b, pat[q], caseInsensitive) {
				q = lps[q-1]
			}
			if byteEqFold(b, pat[q], caseInsensitive) {
				q++
				if q == m {
					return true
				}
			}
		}
	}
	return false
}

// matchLikeBytes implements zero-allocation SQL LIKE matching ('%' and '_').
func matchLikeBytes(s []byte, pat string, caseInsensitive bool) bool {
	si, pi := 0, 0
	starPI, starSI := -1, 0
	for si < len(s) {
		if pi < len(pat) && (pat[pi] == '_' || byteEqFold(s[si], pat[pi], caseInsensitive)) {
			si++
			pi++
		} else if pi < len(pat) && pat[pi] == '%' {
			starPI = pi
			starSI = si
			pi++
		} else if starPI != -1 {
			pi = starPI + 1
			starSI++
			si = starSI
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}
