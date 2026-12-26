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
	matchBits [MaxDictEntries / 64]uint64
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
	// Reusable wide-stripe chunk decode scratch.
	wideBatch Batch
	wideCol   Column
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
	if src[5] != 0 {
		return ci, ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	if int(colsU16) > MaxBatchCols || rowsU32 > MaxWideStripeRows {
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

func emitNonNullRange(ci *stripeColInfo, start, end int, dst []uint32) []uint32 {
	if start >= end || (ci != nil && ci.allNull) {
		return dst
	}
	if ci == nil || !ci.hasNulls {
		for i := start; i < end; i++ {
			dst = append(dst, uint32(i))
		}
		return dst
	}
	pos := start
	for pos < end {
		w := pos >> 6
		lo := uint(pos & 63)
		rem := 64 - int(lo)
		take := end - pos
		if take > rem {
			take = rem
		}
		nullW := binary.LittleEndian.Uint64(ci.nullData[w*8:w*8+8]) >> lo
		valid := ^nullW
		if take < 64 {
			valid &= (uint64(1) << uint(take)) - 1
		}
		base := uint32(pos)
		for valid != 0 {
			bit := bits.TrailingZeros64(valid)
			dst = append(dst, base+uint32(bit))
			valid &= valid - 1
		}
		pos += take
	}
	return dst
}

func nonNullInRange(ci *stripeColInfo, start, end int) uint64 {
	if start >= end || (ci != nil && ci.allNull) {
		return 0
	}
	if ci == nil || !ci.hasNulls {
		return uint64(end - start)
	}
	var nulls uint64
	pos := start
	for pos < end {
		w := pos >> 6
		lo := uint(pos & 63)
		rem := 64 - int(lo)
		take := end - pos
		if take > rem {
			take = rem
		}
		nullW := binary.LittleEndian.Uint64(ci.nullData[w*8:w*8+8]) >> lo
		if take < 64 {
			nullW &= (uint64(1) << uint(take)) - 1
		}
		nulls += uint64(bits.OnesCount64(nullW))
		pos += take
	}
	return uint64(end-start) - nulls
}

func emitAllNonNull(ci *stripeColInfo, dst []uint32) []uint32 {
	if ci.allNull || ci.rows == 0 {
		return dst
	}
	return emitNonNullRange(ci, 0, ci.rows, dst)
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

	case EncDict:
		v, err := parseDictInt64Meta(ci.data, ci.rows)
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
		if swarDst, handled, err := swarFilterPacked(&ci, v.packed, ci.rows, v.bw, uint32(codeLo), uint32(codeHi), uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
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

	case EncDeltaFOR:
		if len(ci.data) < 10 || ci.data[0] != 0 {
			return dst, false, nil
		}
		bw := int(ci.data[1])
		if bw > 64 {
			return dst, false, ErrCorruptStream
		}
		base := int64(binary.LittleEndian.Uint64(ci.data[2:10]))
		packed := ci.data[10:]
		if len(packed) != packedByteLen(ci.rows, bw) {
			return dst, false, ErrCorruptStream
		}
		if bw != 0 && bw != 1 && bw != 2 && bw != 4 && bw != 8 {
			if sc == nil {
				sc = &CompressedOpScratch{}
			}
			vals := sc.ensureI64(ci.rows)
			unpackFORInt64(vals, packed, base, bw)
			for i := 0; i < ci.rows; i++ {
				if ci.isNull(i) {
					continue
				}
				v := vals[i]
				if (!hasLo || v >= lo) && (!hasHi || v <= hi) {
					dst = append(dst, uint32(i))
				}
			}
			return dst, true, nil
		}
		maxU := uint64((1 << uint(bw)) - 1)
		uLo := uint64(0)
		if hasLo {
			if lo > base {
				diff := uint64(lo) - uint64(base)
				if diff > maxU {
					return dst, true, nil
				}
				uLo = diff
			}
		}
		uHi := maxU
		if hasHi {
			if hi < base {
				return dst, true, nil
			}
			diff := uint64(hi) - uint64(base)
			if diff < uHi {
				uHi = diff
			}
		}
		if uLo > uHi {
			return dst, true, nil
		}
		if uLo == 0 && uHi == maxU {
			return emitAllNonNull(&ci, dst), true, nil
		}
		swarDst, handled, err := swarFilterPacked(&ci, packed, ci.rows, bw, uint32(uLo), uint32(uHi), uint32(maxU), dst)
		return swarDst, handled, err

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
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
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
			cnt := nonNullInRange(&ci, row, row+runLen)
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
			v := math.Float64frombits(binary.LittleEndian.Uint64(ci.data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > ci.rows {
				return dst, false, ErrCorruptStream
			}
			if matchF64(v) {
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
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

// ---------- 3. EncDict / EncRLE / EncConst zero-decompress join, filter, and group-by ----------

// parseRLEBytesMeta validates a TypeBytes EncRLE payload and populates offsetsBuf.
// Returns (dictCount, lengths, arena, offsets, runs, runData, err).
func parseRLEBytesMeta(data []byte, rows int, offsetsBuf []uint32) (dictCount int, lengths, arena []byte, offsets []uint32, runs int, runData []byte, err error) {
	if rows <= 0 || len(data) < 8 {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
	dictArenaLenU32 := binary.LittleEndian.Uint32(data[4:8])
	if dictCountU32 == 0 || dictCountU32 > uint32(rows) || dictCountU32 > maxDictEntries || uint64(dictArenaLenU32) > stripeMaxArenaSize {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	dictCount = int(dictCountU32)
	dictArenaLen := int(dictArenaLenU32)
	lensBytes := uint64(dictCount) * 4
	headerAndArena := uint64(8) + lensBytes + uint64(dictArenaLen) + 4
	if headerAndArena > uint64(len(data)) {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	lengths = data[8 : 8+int(lensBytes)]
	arenaStart := 8 + int(lensBytes)
	arena = data[arenaStart : arenaStart+dictArenaLen]
	if cap(offsetsBuf) < dictCount {
		offsetsBuf = make([]uint32, dictCount)
	} else {
		offsetsBuf = offsetsBuf[:dictCount]
	}
	arenaOff := 0
	for d := 0; d < dictCount; d++ {
		lU32 := binary.LittleEndian.Uint32(lengths[d*4 : d*4+4])
		if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(dictArenaLen) {
			return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
		}
		offsetsBuf[d] = uint32(arenaOff)
		arenaOff += int(lU32)
	}
	if arenaOff != dictArenaLen {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	rPos := arenaStart + dictArenaLen
	runsU32 := binary.LittleEndian.Uint32(data[rPos : rPos+4])
	rPos += 4
	if runsU32 == 0 || runsU32 > uint32(rows) || uint64(len(data)-rPos) != uint64(runsU32)*4 {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	return dictCount, lengths, arena, offsetsBuf, int(runsU32), data[rPos:], nil
}

func rleBytesEntryAt(lengths, arena []byte, offsets []uint32, d int) []byte {
	off := int(offsets[d])
	l := int(binary.LittleEndian.Uint32(lengths[d*4 : d*4+4]))
	return arena[off : off+l]
}

// dictLikeView unifies EncDict, EncRLE, and EncConst for zero-decompress equi-joins.
type dictLikeView struct {
	enc        Encoding
	colType    ColType
	dictCount  int
	bytesView  dictBytesView
	i64View    dictInt64View
	rleLens    []byte
	rleArena   []byte
	rleOffsets []uint32
	rleRuns    int
	rleData    []byte
	constBytes []byte
	constI64   int64
}

func parseDictLikeMeta(ci *stripeColInfo, offsBuf []uint32) (dictLikeView, []uint32, bool, error) {
	var dv dictLikeView
	dv.enc = ci.enc
	dv.colType = ci.colType
	switch ci.enc {
	case EncDict:
		switch ci.colType {
		case TypeBytes:
			v, newOffs, err := parseDictBytesMeta(ci.data, ci.rows, offsBuf)
			if err != nil {
				return dv, newOffs, false, err
			}
			dv.bytesView = v
			dv.dictCount = v.dictCount
			return dv, newOffs, true, nil
		case TypeInt64, TypeDecimal:
			v, err := parseDictInt64Meta(ci.data, ci.rows)
			if err != nil {
				return dv, offsBuf, false, err
			}
			dv.i64View = v
			dv.dictCount = v.dictCount
			return dv, offsBuf, true, nil
		}
	case EncRLE:
		if ci.colType == TypeBytes {
			dc, lens, arena, newOffs, runs, rData, err := parseRLEBytesMeta(ci.data, ci.rows, offsBuf)
			if err != nil {
				return dv, newOffs, false, err
			}
			dv.dictCount = dc
			dv.rleLens = lens
			dv.rleArena = arena
			dv.rleOffsets = newOffs
			dv.rleRuns = runs
			dv.rleData = rData
			return dv, newOffs, true, nil
		}
	case EncConst:
		switch ci.colType {
		case TypeBytes:
			if len(ci.data) < 4 {
				return dv, offsBuf, false, ErrCorruptStream
			}
			l := binary.LittleEndian.Uint32(ci.data[0:4])
			if uint64(l) != uint64(len(ci.data)-4) {
				return dv, offsBuf, false, ErrCorruptStream
			}
			dv.constBytes = ci.data[4:]
			dv.dictCount = 1
			return dv, offsBuf, true, nil
		case TypeInt64, TypeDecimal:
			if len(ci.data) != 8 {
				return dv, offsBuf, false, ErrCorruptStream
			}
			dv.constI64 = int64(binary.LittleEndian.Uint64(ci.data))
			dv.dictCount = 1
			return dv, offsBuf, true, nil
		}
	}
	return dv, offsBuf, false, nil
}

func (dv *dictLikeView) hashAt(d int) uint64 {
	if dv.colType == TypeBytes {
		switch dv.enc {
		case EncDict:
			return dv.bytesView.hashAt(d)
		case EncRLE:
			return CanonicalHash64(rleBytesEntryAt(dv.rleLens, dv.rleArena, dv.rleOffsets, d))
		default:
			return CanonicalHash64(dv.constBytes)
		}
	}
	if dv.enc == EncDict {
		return dv.i64View.hashAt(d)
	}
	return CanonicalHash64Int64(dv.constI64)
}

func (dv *dictLikeView) bytesAt(d int) []byte {
	switch dv.enc {
	case EncDict:
		return dv.bytesView.entryAt(d)
	case EncRLE:
		return rleBytesEntryAt(dv.rleLens, dv.rleArena, dv.rleOffsets, d)
	default:
		return dv.constBytes
	}
}

func (dv *dictLikeView) int64At(d int) int64 {
	if dv.enc == EncDict {
		return dv.i64View.valueAt(d)
	}
	return dv.constI64
}

// EncodedDictCodeMap stores the exact dictionary-to-dictionary code mapping
// between two EncDict/EncRLE/EncConst columns computed solely via CanonicalHash64
// anchors with exact value verification on hash match (zero false positives).
type EncodedDictCodeMap struct {
	ProbeToBuild []int32  // len = ProbeCount; matching build code or -1
	ProbeMatched []uint64 // bitset len = NullWords(ProbeCount)
	BuildCount   int
	ProbeCount   int
	MatchedCount int
}

// BuildEncodedDictCodeMap matches |D_build| vs |D_probe| via CanonicalHash64
// values and verifies exact equality on hash match across all combinations of
// EncDict, EncRLE, and EncConst.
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
	if bci.colType != pci.colType {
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

	bv, bOffs, okB, err := parseDictLikeMeta(&bci, sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil || !okB {
		return okB, err
	}
	pv, pOffs, okP, err := parseDictLikeMeta(&pci, sc.dictOffsB)
	sc.dictOffsB = pOffs
	if err != nil || !okP {
		return okP, err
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
	if bv.colType == TypeBytes {
		for p := 0; p < pv.dictCount; p++ {
			ph := pv.hashAt(p)
			pBytes := pv.bytesAt(p)
			pos := ph & mask
			for {
				slot := tab[pos]
				if slot == 0 {
					break
				}
				bd := int(slot - 1)
				if bv.hashAt(bd) == ph && bytes.Equal(bv.bytesAt(bd), pBytes) {
					dst.ProbeToBuild[p] = int32(bd)
					dst.ProbeMatched[p>>6] |= uint64(1) << (uint(p) & 63)
					matched++
					break
				}
				pos = (pos + 1) & mask
			}
		}
	} else {
		for p := 0; p < pv.dictCount; p++ {
			ph := pv.hashAt(p)
			pvVal := pv.int64At(p)
			pos := ph & mask
			for {
				slot := tab[pos]
				if slot == 0 {
					break
				}
				bd := int(slot - 1)
				if bv.hashAt(bd) == ph && bv.int64At(bd) == pvVal {
					dst.ProbeToBuild[p] = int32(bd)
					dst.ProbeMatched[p>>6] |= uint64(1) << (uint(p) & 63)
					matched++
					break
				}
				pos = (pos + 1) & mask
			}
		}
	}
	dst.MatchedCount = matched
	return true, nil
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
// EncDict integer codes, EncRLE runs (O(runs)), or EncConst stripes (O(1)) —
// zero string decoding and zero row-level hashing.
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
	if bci.colType != pci.colType {
		return dst, false, nil
	}
	if pci.rows == 0 || pci.allNull {
		return dst, true, nil
	}

	pv, pOffs, okP, err := parseDictLikeMeta(&pci, sc.dictOffsB)
	sc.dictOffsB = pOffs
	if err != nil || !okP {
		return dst, okP, err
	}
	if pv.dictCount != codeMap.ProbeCount {
		return dst, false, ErrInvalidBatch
	}

	emitProbeRowRange := func(start, end int) {
		if !pci.hasNulls {
			for pr := start; pr < end; pr++ {
				dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
			}
			return
		}
		for pr := start; pr < end; pr++ {
			if !pci.isNull(pr) {
				dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
			}
		}
	}

	if mode == JoinSemi || mode == JoinAnti {
		wantMatch := mode == JoinSemi
		if wantMatch && codeMap.MatchedCount == 0 {
			return dst, true, nil
		}
		if !wantMatch && codeMap.MatchedCount == pv.dictCount {
			return dst, true, nil
		}
		switch pv.enc {
		case EncConst:
			matched := (codeMap.ProbeMatched[0] & 1) != 0
			if matched == wantMatch {
				emitProbeRowRange(0, pci.rows)
			}
			return dst, true, nil
		case EncRLE:
			row := 0
			off := 0
			for r := 0; r < pv.rleRuns; r++ {
				runLen := int(binary.LittleEndian.Uint16(pv.rleData[off : off+2]))
				pc := uint32(binary.LittleEndian.Uint16(pv.rleData[off+2 : off+4]))
				off += 4
				if runLen == 0 || row+runLen > pci.rows || pc >= uint32(pv.dictCount) {
					return dst, false, ErrCorruptStream
				}
				matched := (codeMap.ProbeMatched[pc>>6]>>(pc&63))&1 != 0
				if matched == wantMatch {
					emitProbeRowRange(row, row+runLen)
				}
				row += runLen
			}
			if row != pci.rows {
				return dst, false, ErrCorruptStream
			}
			return dst, true, nil
		default: // EncDict
			var pBW int
			var pPacked []byte
			if pv.colType == TypeBytes {
				pBW, pPacked = pv.bytesView.bw, pv.bytesView.packed
			} else {
				pBW, pPacked = pv.i64View.bw, pv.i64View.packed
			}
			pCodes := sc.ensureU32b(pci.rows)
			unpackUint32(pCodes, pPacked, pBW)
			for pr := 0; pr < pci.rows; pr++ {
				if pci.isNull(pr) {
					continue
				}
				pc := pCodes[pr]
				if pc >= uint32(pv.dictCount) {
					return dst, false, ErrCorruptStream
				}
				matched := (codeMap.ProbeMatched[pc>>6]>>(pc&63))&1 != 0
				if matched == wantMatch {
					dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
				}
			}
			return dst, true, nil
		}
	}

	if mode != JoinInner {
		return dst, false, ErrInvalidBatch
	}
	if bci.rows == 0 || bci.allNull || codeMap.MatchedCount == 0 {
		return dst, true, nil
	}
	bv, bOffs, okB, err := parseDictLikeMeta(&bci, sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil || !okB {
		return dst, okB, err
	}
	if bv.dictCount != codeMap.BuildCount {
		return dst, false, ErrInvalidBatch
	}

	bCount := bv.dictCount
	// Build CSR posting list of build row indices per build dict code (0 allocs warm).
	if cap(sc.joinCounts) < bCount {
		sc.joinCounts = make([]uint32, bCount)
	} else {
		sc.joinCounts = sc.joinCounts[:bCount]
		clear(sc.joinCounts)
	}

	var bCodes []uint32
	switch bv.enc {
	case EncConst:
		sc.joinCounts[0] = uint32(nonNullInRange(&bci, 0, bci.rows))
	case EncRLE:
		row := 0
		off := 0
		for r := 0; r < bv.rleRuns; r++ {
			runLen := int(binary.LittleEndian.Uint16(bv.rleData[off : off+2]))
			bc := uint32(binary.LittleEndian.Uint16(bv.rleData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > bci.rows || bc >= uint32(bCount) {
				return dst, false, ErrCorruptStream
			}
			sc.joinCounts[bc] += uint32(nonNullInRange(&bci, row, row+runLen))
			row += runLen
		}
		if row != bci.rows {
			return dst, false, ErrCorruptStream
		}
	default: // EncDict
		var bBW int
		var bPacked []byte
		if bv.colType == TypeBytes {
			bBW, bPacked = bv.bytesView.bw, bv.bytesView.packed
		} else {
			bBW, bPacked = bv.i64View.bw, bv.i64View.packed
		}
		bCodes = sc.ensureU32(bci.rows)
		unpackUint32(bCodes, bPacked, bBW)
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
	switch bv.enc {
	case EncConst:
		pos := sc.joinCursor[0]
		for br := 0; br < bci.rows; br++ {
			if !bci.isNull(br) {
				sc.joinRows[pos] = uint32(br)
				pos++
			}
		}
		sc.joinCursor[0] = pos
	case EncRLE:
		row := 0
		off := 0
		for r := 0; r < bv.rleRuns; r++ {
			runLen := int(binary.LittleEndian.Uint16(bv.rleData[off : off+2]))
			bc := uint32(binary.LittleEndian.Uint16(bv.rleData[off+2 : off+4]))
			off += 4
			pos := sc.joinCursor[bc]
			end := row + runLen
			if !bci.hasNulls {
				for br := row; br < end; br++ {
					sc.joinRows[pos] = uint32(br)
					pos++
				}
			} else {
				for br := row; br < end; br++ {
					if !bci.isNull(br) {
						sc.joinRows[pos] = uint32(br)
						pos++
					}
				}
			}
			sc.joinCursor[bc] = pos
			row = end
		}
	default: // EncDict
		for br := 0; br < bci.rows; br++ {
			if bci.isNull(br) {
				continue
			}
			bc := bCodes[br]
			pos := sc.joinCursor[bc]
			sc.joinRows[pos] = uint32(br)
			sc.joinCursor[bc] = pos + 1
		}
	}

	// Probe directly by integer code mapping (O(1) Const, O(runs) RLE, packed Dict).
	switch pv.enc {
	case EncConst:
		bc := codeMap.ProbeToBuild[0]
		if bc < 0 {
			return dst, true, nil
		}
		start := sc.joinOffsets[bc]
		end := sc.joinOffsets[bc+1]
		for pr := 0; pr < pci.rows; pr++ {
			if pci.isNull(pr) {
				continue
			}
			for k := start; k < end; k++ {
				dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: uint32(pr)})
			}
		}
		return dst, true, nil

	case EncRLE:
		row := 0
		off := 0
		for r := 0; r < pv.rleRuns; r++ {
			runLen := int(binary.LittleEndian.Uint16(pv.rleData[off : off+2]))
			pc := uint32(binary.LittleEndian.Uint16(pv.rleData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > pci.rows || pc >= uint32(pv.dictCount) {
				return dst, false, ErrCorruptStream
			}
			bc := codeMap.ProbeToBuild[pc]
			if bc >= 0 {
				start := sc.joinOffsets[bc]
				end := sc.joinOffsets[bc+1]
				rEnd := row + runLen
				for pr := row; pr < rEnd; pr++ {
					if pci.isNull(pr) {
						continue
					}
					for k := start; k < end; k++ {
						dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: uint32(pr)})
					}
				}
			}
			row += runLen
		}
		if row != pci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	default: // EncDict
		var pBW int
		var pPacked []byte
		if pv.colType == TypeBytes {
			pBW, pPacked = pv.bytesView.bw, pv.bytesView.packed
		} else {
			pBW, pPacked = pv.i64View.bw, pv.i64View.packed
		}
		pCodes := sc.ensureU32b(pci.rows)
		unpackUint32(pCodes, pPacked, pBW)
		for pr := 0; pr < pci.rows; pr++ {
			if pci.isNull(pr) {
				continue
			}
			pc := pCodes[pr]
			if pc >= uint32(pv.dictCount) {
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
	}
}

// FilterEncodedDictEq finds all non-null rows equal to needle in an EncDict,
// EncRLE, or EncConst TypeBytes column using O(1) Const, O(runs) RLE, or SWAR
// 64-bit word-parallel code filtering on EncDict.
func FilterEncodedDictEq(
	stripe []byte, colIdx int, needle []byte, dst []uint32, sc *CompressedOpScratch,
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
	switch ci.enc {
	case EncConst:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(ci.data[0:4])
		if uint64(l) != uint64(len(ci.data)-4) {
			return dst, false, ErrCorruptStream
		}
		if bytes.Equal(ci.data[4:], needle) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(ci.data, ci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		target := -1
		for d := 0; d < dc; d++ {
			if bytes.Equal(rleBytesEntryAt(lens, arena, offs, d), needle) {
				target = d
				break
			}
		}
		if target < 0 {
			return dst, true, nil
		}
		tU := uint32(target)
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > ci.rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if code == tU {
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(ci.data, ci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		idx := v.lowerBound(needle)
		if idx >= v.dictCount || !bytes.Equal(v.entryAt(idx), needle) {
			return dst, true, nil
		}
		target := uint32(idx)
		if swarDst, handled, err := swarFilterPacked(&ci, v.packed, ci.rows, v.bw, target, target, uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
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
			if c == target {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// FilterEncodedDictRange finds all non-null rows with lo <= val <= hi (respecting hasLo/hasHi)
// in an EncDict, EncRLE, or EncConst TypeBytes column.
func FilterEncodedDictRange(
	stripe []byte, colIdx int, lo, hi []byte, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch,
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
	if hasLo && hasHi && bytes.Compare(lo, hi) > 0 {
		return dst, true, nil
	}
	if !hasLo && !hasHi {
		return emitAllNonNull(&ci, dst), true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	switch ci.enc {
	case EncConst:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(ci.data[0:4])
		if uint64(l) != uint64(len(ci.data)-4) {
			return dst, false, ErrCorruptStream
		}
		val := ci.data[4:]
		if (!hasLo || bytes.Compare(val, lo) >= 0) && (!hasHi || bytes.Compare(val, hi) <= 0) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(ci.data, ci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		words := NullWords(dc)
		clear(sc.matchBits[:words])
		matchCount := 0
		for d := 0; d < dc; d++ {
			e := rleBytesEntryAt(lens, arena, offs, d)
			if (!hasLo || bytes.Compare(e, lo) >= 0) && (!hasHi || bytes.Compare(e, hi) <= 0) {
				sc.matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
			}
		}
		if matchCount == 0 {
			return dst, true, nil
		}
		if matchCount == dc {
			return emitAllNonNull(&ci, dst), true, nil
		}
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > ci.rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if (sc.matchBits[code>>6]>>(code&63))&1 != 0 {
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(ci.data, ci.rows, sc.dictOffs)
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
		if swarDst, handled, err := swarFilterPacked(&ci, v.packed, ci.rows, v.bw, loU, hiU, uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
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
			if c >= loU && c <= hiU {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// FilterEncodedDictLike evaluates SQL LIKE directly on EncDict, EncRLE, or EncConst
// dictionary entries once per unique value. Fails safe (handled=false) on non-ASCII
// case-insensitive edge cases.
func FilterEncodedDictLike(
	stripe []byte, colIdx int, pattern string, caseInsensitive bool, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if caseInsensitive && !isASCIIString(pattern) {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	switch ci.enc {
	case EncConst:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(ci.data[0:4])
		if uint64(l) != uint64(len(ci.data)-4) {
			return dst, false, ErrCorruptStream
		}
		val := ci.data[4:]
		if caseInsensitive && !isASCIIBytes(val) {
			return dst, false, nil
		}
		if matchLikeBytes(val, pattern, caseInsensitive) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(ci.data, ci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		words := NullWords(dc)
		clear(sc.matchBits[:words])
		matchCount := 0
		for d := 0; d < dc; d++ {
			entry := rleBytesEntryAt(lens, arena, offs, d)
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
		if matchCount == dc {
			return emitAllNonNull(&ci, dst), true, nil
		}
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > ci.rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if (sc.matchBits[code>>6]>>(code&63))&1 != 0 {
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(ci.data, ci.rows, sc.dictOffs)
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

	default:
		return dst, false, nil
	}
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

// DictGroupAgg holds the per-group aggregate indexed by an EncDict/EncRLE/EncConst code.
type DictGroupAgg struct {
	Code     uint32
	Count    uint64
	IntVal   int64
	FloatVal float64
}

// GroupByEncodedDict performs COUNT/SUM/MIN/MAX directly indexed by EncDict
// integer code, EncRLE runs (O(runs) for COUNT!), or EncConst (O(1)!) without
// decoding group-key strings.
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
	if gci.colType != TypeBytes && gci.colType != TypeInt64 && gci.colType != TypeDecimal {
		return dst, false, nil
	}
	if gci.enc != EncDict && gci.enc != EncConst && !(gci.enc == EncRLE && gci.colType == TypeBytes) {
		return dst, false, nil
	}
	if gci.rows == 0 || gci.allNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}

	var dictCount int
	var rleRuns int
	var rleData []byte
	var codes []uint32

	switch gci.enc {
	case EncConst:
		dictCount = 1
	case EncRLE:
		dc, _, _, offs, runs, rData, err := parseRLEBytesMeta(gci.data, gci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		dictCount = dc
		rleRuns = runs
		rleData = rData
	case EncDict:
		var bw int
		var packed []byte
		if gci.colType == TypeBytes {
			v, offs, err := parseDictBytesMeta(gci.data, gci.rows, sc.dictOffs)
			sc.dictOffs = offs
			if err != nil {
				return dst, false, err
			}
			dictCount, bw, packed = v.dictCount, v.bw, v.packed
		} else {
			v, err := parseDictInt64Meta(gci.data, gci.rows)
			if err != nil {
				return dst, false, err
			}
			dictCount, bw, packed = v.dictCount, v.bw, v.packed
		}
		codes = sc.ensureU32(gci.rows)
		unpackUint32(codes, packed, bw)
	}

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
		switch gci.enc {
		case EncConst:
			if !checkAggNull {
				cnt := nonNullInRange(&gci, 0, gci.rows)
				if cnt > 0 {
					dst = append(dst, DictGroupAgg{Code: 0, Count: cnt})
				}
				return dst, true, nil
			}
			var cnt uint64
			for i := 0; i < gci.rows; i++ {
				if !gci.isNull(i) && !aci.isNull(i) {
					cnt++
				}
			}
			if cnt > 0 {
				dst = append(dst, DictGroupAgg{Code: 0, Count: cnt})
			}
			return dst, true, nil

		case EncRLE:
			row := 0
			off := 0
			for r := 0; r < rleRuns; r++ {
				runLen := int(binary.LittleEndian.Uint16(rleData[off : off+2]))
				c := uint32(binary.LittleEndian.Uint16(rleData[off+2 : off+4]))
				off += 4
				if runLen == 0 || row+runLen > gci.rows || c >= uint32(dictCount) {
					return dst, false, ErrCorruptStream
				}
				var cnt uint64
				if !checkAggNull {
					cnt = nonNullInRange(&gci, row, row+runLen)
				} else {
					for i := row; i < row+runLen; i++ {
						if !gci.isNull(i) && !aci.isNull(i) {
							cnt++
						}
					}
				}
				if cnt > 0 {
					sc.grpCounts[c] += cnt
					sc.grpSeen[c] = 1
				}
				row += runLen
			}
			if row != gci.rows {
				return dst, false, ErrCorruptStream
			}

		default: // EncDict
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
		// O(1) / O(runs) fast path when agg column is EncConst and no row-level null mixing.
		if aci.enc == EncConst && !aci.hasNulls && (gci.enc == EncConst || gci.enc == EncRLE) {
			if len(aci.data) != 8 {
				return dst, false, ErrCorruptStream
			}
			v := int64(binary.LittleEndian.Uint64(aci.data))
			if gci.enc == EncConst {
				cnt := nonNullInRange(&gci, 0, gci.rows)
				if cnt > 0 {
					var iv int64
					if aggOp == DictAggSumInt64 {
						iv = v * int64(cnt)
					} else {
						iv = v
					}
					dst = append(dst, DictGroupAgg{Code: 0, Count: cnt, IntVal: iv})
				}
				return dst, true, nil
			}
			row := 0
			off := 0
			for r := 0; r < rleRuns; r++ {
				runLen := int(binary.LittleEndian.Uint16(rleData[off : off+2]))
				c := uint32(binary.LittleEndian.Uint16(rleData[off+2 : off+4]))
				off += 4
				if runLen == 0 || row+runLen > gci.rows || c >= uint32(dictCount) {
					return dst, false, ErrCorruptStream
				}
				cnt := nonNullInRange(&gci, row, row+runLen)
				if cnt > 0 {
					sc.grpCounts[c] += cnt
					sc.grpSumI64[c] += v * int64(cnt)
					if sc.grpSeen[c] == 0 {
						sc.grpSeen[c] = 1
						sc.grpMinI64[c] = v
						sc.grpMaxI64[c] = v
					} else {
						if v < sc.grpMinI64[c] {
							sc.grpMinI64[c] = v
						}
						if v > sc.grpMaxI64[c] {
							sc.grpMaxI64[c] = v
						}
					}
				}
				row += runLen
			}
			if row != gci.rows {
				return dst, false, ErrCorruptStream
			}
		} else {
			vals := sc.ensureI64(aci.rows)
			var ac Column
			ac.I64 = vals
			ac.Type = aci.colType
			ac.Rows = aci.rows
			if err := decodeInt64Column(nil, &ac, aci.enc, aci.rows, aci.data); err != nil {
				return dst, false, err
			}
			accumI64 := func(c uint32, v int64) {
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
			switch gci.enc {
			case EncConst:
				for i := 0; i < gci.rows; i++ {
					if gci.isNull(i) || aci.isNull(i) {
						continue
					}
					accumI64(0, vals[i])
				}
			case EncRLE:
				row := 0
				off := 0
				for r := 0; r < rleRuns; r++ {
					runLen := int(binary.LittleEndian.Uint16(rleData[off : off+2]))
					c := uint32(binary.LittleEndian.Uint16(rleData[off+2 : off+4]))
					off += 4
					if runLen == 0 || row+runLen > gci.rows || c >= uint32(dictCount) {
						return dst, false, ErrCorruptStream
					}
					end := row + runLen
					for i := row; i < end; i++ {
						if gci.isNull(i) || aci.isNull(i) {
							continue
						}
						accumI64(c, vals[i])
					}
					row = end
				}
				if row != gci.rows {
					return dst, false, ErrCorruptStream
				}
			default: // EncDict
				for i := 0; i < gci.rows; i++ {
					if gci.isNull(i) || aci.isNull(i) {
						continue
					}
					c := codes[i]
					if c >= uint32(dictCount) {
						return dst, false, ErrCorruptStream
					}
					accumI64(c, vals[i])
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
		accumF64 := func(c uint32, v float64) {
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
		switch gci.enc {
		case EncConst:
			for i := 0; i < gci.rows; i++ {
				if gci.isNull(i) || aci.isNull(i) {
					continue
				}
				accumF64(0, vals[i])
			}
		case EncRLE:
			row := 0
			off := 0
			for r := 0; r < rleRuns; r++ {
				runLen := int(binary.LittleEndian.Uint16(rleData[off : off+2]))
				c := uint32(binary.LittleEndian.Uint16(rleData[off+2 : off+4]))
				off += 4
				if runLen == 0 || row+runLen > gci.rows || c >= uint32(dictCount) {
					return dst, false, ErrCorruptStream
				}
				end := row + runLen
				for i := row; i < end; i++ {
					if gci.isNull(i) || aci.isNull(i) {
						continue
					}
					accumF64(c, vals[i])
				}
				row = end
			}
			if row != gci.rows {
				return dst, false, ErrCorruptStream
			}
		default: // EncDict
			for i := 0; i < gci.rows; i++ {
				if gci.isNull(i) || aci.isNull(i) {
					continue
				}
				c := codes[i]
				if c >= uint32(dictCount) {
					return dst, false, ErrCorruptStream
				}
				accumF64(c, vals[i])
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

// ---------- 4. EncFSST + EncTemplate + EncDict + EncRLE zero-decompress text match ----------

// MatchEncodedTextEq matches exact equality on EncDict, EncConst, EncRLE,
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

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		target := -1
		for d := 0; d < dc; d++ {
			if bytes.Equal(rleBytesEntryAt(lens, arena, offs, d), needle) {
				target = d
				break
			}
		}
		if target < 0 {
			return dst, true, nil
		}
		tU := uint32(target)
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if code == tU {
				dst = emitNonNullRange(ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		idx := v.lowerBound(needle)
		if idx >= v.dictCount || !bytes.Equal(v.entryAt(idx), needle) {
			return dst, true, nil
		}
		target := uint32(idx)
		if swarDst, handled, err := swarFilterPacked(ci, v.packed, rows, v.bw, target, target, uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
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

// MatchEncodedTextLike evaluates SQL LIKE ('%', '_', and '\' escapes) directly
// on EncDict, EncConst, EncRLE, EncFSST (with inline 256-bit trigram mini-block
// blooms), and EncTemplate columns. Fails safe (handled=false) on non-ASCII
// Unicode case-folding edge cases.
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

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		words := NullWords(dc)
		clear(sc.matchBits[:words])
		matchCount := 0
		for d := 0; d < dc; d++ {
			entry := rleBytesEntryAt(lens, arena, offs, d)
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
		if matchCount == dc {
			if ci != nil {
				return emitAllNonNull(ci, dst), true, nil
			}
			for i := 0; i < rows; i++ {
				dst = append(dst, uint32(i))
			}
			return dst, true, nil
		}
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if (sc.matchBits[code>>6]>>(code&63))&1 != 0 {
				dst = emitNonNullRange(ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(data, rows, sc.dictOffs)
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
		qBloom, hasQBloom := extractLikeTrigramBloom(pattern)

		// Precompute whether the symbol table contains any non-ASCII byte (checked only if a block survives!).
		symNonASCII := false
		if caseInsensitive {
			for c := 0; c < v.symCount; c++ {
				if !isASCIIBytes(v.symBytes(uint8(c))) {
					symNonASCII = true
					break
				}
			}
		}

		// Fast path 1: pure prefix pattern "lit%" (no '_', inner '%', or '\').
		if lit, ok := asPurePrefixPattern(pattern); ok {
			for b := 0; b < v.numBlocks; b++ {
				hasFold := caseInsensitive && v.blockHasFoldToASCII(b)
				if !hasFold && hasQBloom && !v.blockMatchesBloom(b, &qBloom) {
					continue
				}
				if hasFold {
					return dst, false, nil
				}
				rowStart := b << 6
				rowEnd := rowStart + fsstMiniBlockRows
				if rowEnd > rows {
					rowEnd = rows
				}
				for i := rowStart; i < rowEnd; i++ {
					if ci != nil && ci.isNull(i) {
						continue
					}
					if symNonASCII {
						return dst, false, nil
					}
					if fsstRowHasPrefix(&v, i, lit, caseInsensitive) {
						dst = append(dst, uint32(i))
					}
				}
			}
			return dst, true, nil
		}

		// Fast path 2: pure substring pattern "%lit%" (no '_', inner '%', or '\').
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
			lps := buildKMPLPS(sc, lit, caseInsensitive)
			var symHasFirst [fsstMaxSymbols]bool
			firstByte := lit[0]
			if caseInsensitive {
				firstByte = toLowerASCII(firstByte)
			}
			for c := 0; c < v.symCount; c++ {
				sb := v.symBytes(uint8(c))
				for _, by := range sb {
					if caseInsensitive {
						by = toLowerASCII(by)
					}
					if by == firstByte {
						symHasFirst[c] = true
						break
					}
				}
			}
			for b := 0; b < v.numBlocks; b++ {
				hasFold := caseInsensitive && v.blockHasFoldToASCII(b)
				if !hasFold && hasQBloom && !v.blockMatchesBloom(b, &qBloom) {
					continue
				}
				if hasFold {
					return dst, false, nil
				}
				if caseInsensitive && symNonASCII {
					return dst, false, nil
				}
				rowStart := b << 6
				rowEnd := rowStart + fsstMiniBlockRows
				if rowEnd > rows {
					rowEnd = rows
				}
				for i := rowStart; i < rowEnd; i++ {
					if ci != nil && ci.isNull(i) {
						continue
					}
					if caseInsensitive {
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
			}
			return dst, true, nil
		}

		// General LIKE pattern (including '_', inner '%', and '\' escapes):
		// test 256-bit mini-block trigram bloom FIRST, then SIMD-reject rows via
		// the longest contiguous unescaped literal run before invoking matchLikeBytes.
		longLit, hasLongLit := longestUnescapedLiteralRun(pattern)
		for b := 0; b < v.numBlocks; b++ {
			hasFold := caseInsensitive && v.blockHasFoldToASCII(b)
			if !hasFold && hasQBloom && !v.blockMatchesBloom(b, &qBloom) {
				continue
			}
			if hasFold {
				return dst, false, nil
			}
			rowStart := b << 6
			rowEnd := rowStart + fsstMiniBlockRows
			if rowEnd > rows {
				rowEnd = rows
			}
			for i := rowStart; i < rowEnd; i++ {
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
				if hasLongLit && !bytesContainsFoldString(rowBuf, longLit, caseInsensitive) {
					continue
				}
				if matchLikeBytes(rowBuf, pattern, caseInsensitive) {
					dst = append(dst, uint32(i))
				}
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
				// If lit cannot straddle any static part boundary, check whether any
				// variable slot can possibly match lit (using EncFSST blooms, EncConst,
				// EncDict/EncRLE, or digit check for tplSlotInt64) before decoding slots!
				if tplLitContainedInSingleSlot(td, lit, caseInsensitive) {
					anySlotPossible := false
					for s := 0; s < td.numSlots; s++ {
						sm := &td.slots[s]
						if sm.kind == tplSlotInt64 {
							if isAllASCIIDigits(lit) {
								anySlotPossible = true
								break
							}
							continue
						}
						if tplBytesSlotCanMatchSubstring(sm.enc, sm.data, td.rows, lit, pattern, caseInsensitive) {
							anySlotPossible = true
							break
						}
					}
					if !anySlotPossible {
						tplState[t] = tplSkip
						continue
					}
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

func longestUnescapedLiteralRun(p string) (string, bool) {
	bestStart, bestLen := 0, 0
	curStart := 0
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '%' || c == '_' || c == '\\' {
			if l := i - curStart; l > bestLen {
				bestStart = curStart
				bestLen = l
			}
			if c == '\\' && i+1 < len(p) {
				i++
			}
			curStart = i + 1
		}
	}
	if l := len(p) - curStart; l > bestLen {
		bestStart = curStart
		bestLen = l
	}
	if bestLen == 0 {
		return "", false
	}
	return p[bestStart : bestStart+bestLen], true
}

func bytesContainsFoldString(s []byte, sub string, caseInsensitive bool) bool {
	if len(sub) == 0 {
		return true
	}
	limit := len(s) - len(sub)
	if !caseInsensitive {
		first := sub[0]
		for i := 0; i <= limit; i++ {
			if s[i] != first {
				continue
			}
			ok := true
			for j := 1; j < len(sub); j++ {
				if s[i+j] != sub[j] {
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
	first := toLowerASCII(sub[0])
	for i := 0; i <= limit; i++ {
		if toLowerASCII(s[i]) != first {
			continue
		}
		ok := true
		for j := 1; j < len(sub); j++ {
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
		if p[i] == '%' || p[i] == '_' || p[i] == '\\' {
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
		if p[i] == '%' || p[i] == '_' || p[i] == '\\' {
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

// tplLitContainedInSingleSlot reports whether a pure substring literal lit
// (already proven not to occur inside any static part of td) cannot possibly
// cross any static-part boundary, guaranteeing any match lies strictly inside
// a single variable slot.
func tplLitContainedInSingleSlot(td *tplDef, lit []byte, caseInsensitive bool) bool {
	if len(lit) == 0 {
		return false
	}
	for p := 0; p <= td.numSlots; p++ {
		part := td.parts[p]
		if len(part) == 0 {
			continue
		}
		if bytesContainsFold(lit, part, caseInsensitive) {
			return false
		}
		maxOvl := len(part)
		if len(lit)-1 < maxOvl {
			maxOvl = len(lit) - 1
		}
		if p < td.numSlots {
			// Check non-empty suffix of part == prefix of lit.
			for k := 1; k <= maxOvl; k++ {
				if bytesHasPrefixFold(lit, part[len(part)-k:], caseInsensitive) {
					return false
				}
			}
		}
		if p > 0 {
			// Check non-empty prefix of part == suffix of lit.
			for k := 1; k <= maxOvl; k++ {
				if bytesHasPrefixFold(lit[len(lit)-k:], part[:k], caseInsensitive) {
					return false
				}
			}
		}
	}
	return true
}

func isAllASCIIDigits(b []byte) bool {
	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}
	return len(b) > 0
}

func tplBytesSlotCanMatchSubstring(enc Encoding, data []byte, rows int, lit []byte, pattern string, caseInsensitive bool) bool {
	switch enc {
	case EncConst:
		if len(data) < 4 {
			return true
		}
		val := data[4:]
		if caseInsensitive && !isASCIIBytes(val) {
			return true
		}
		return bytesContainsFold(val, lit, caseInsensitive)
	case EncFSST:
		fv, err := parseFSSTMeta(data, rows)
		if err != nil {
			return true
		}
		qBloom, hasQBloom := extractLikeTrigramBloom(pattern)
		if !hasQBloom {
			return true
		}
		for b := 0; b < fv.numBlocks; b++ {
			if caseInsensitive && fv.blockHasFoldToASCII(b) {
				return true
			}
			if fv.blockMatchesBloom(b, &qBloom) {
				return true
			}
		}
		return false
	default:
		return true
	}
}

// matchLikeBytes implements zero-allocation SQL LIKE matching ('%', '_', and '\' escapes).
func matchLikeBytes(s []byte, pat string, caseInsensitive bool) bool {
	si, pi := 0, 0
	starPI, starSI := -1, 0
	for si < len(s) {
		if pi < len(pat) {
			if pat[pi] == '%' {
				starPI = pi
				starSI = si
				pi++
				continue
			}
			if pat[pi] == '\\' && pi+1 < len(pat) {
				if byteEqFold(s[si], pat[pi+1], caseInsensitive) {
					si++
					pi += 2
					continue
				}
			} else if pat[pi] == '_' || byteEqFold(s[si], pat[pi], caseInsensitive) {
				si++
				pi++
				continue
			}
		}
		if starPI != -1 {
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

// ---------- 4. Zero-alloc wide-stripe chunk decode & compressed time-bucket + dict GROUP BY ----------

func stringEqualsBytes(s string, b []byte) bool {
	if len(s) != len(b) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] != b[i] {
			return false
		}
	}
	return true
}

// DecodeWideStripeChunkWithScratchInto decodes rows [rowStart, rowStart+rowCount)
// for cols (nil for all) from a standard or wide VCSB stripe into dst, reusing
// sc.wideBatch and sc.wideCol so steady-state chunk decodes achieve 0 B/op, 0 allocs/op.
func DecodeWideStripeChunkWithScratchInto(
	dst *Batch,
	src []byte,
	rowStart, rowCount int,
	cols []int,
	sc *CompressedOpScratch,
) error {
	if sc == nil {
		return DecodeWideStripeChunkInto(dst, src, rowStart, rowCount, cols)
	}
	if dst == nil {
		return ErrInvalidBatch
	}
	if rowStart < 0 || rowCount < 0 || rowCount > MaxBatchRows {
		return ErrBoundsExceeded
	}
	numCols, numRows, err := validateStripeHeaderAndCols(src, true)
	if err != nil {
		return err
	}
	if rowStart+rowCount > numRows {
		return ErrBoundsExceeded
	}
	var stackCols [64]int
	if cols == nil {
		if numCols <= len(stackCols) {
			cols = stackCols[:numCols]
		} else {
			cols = make([]int, numCols)
		}
		for i := range cols {
			cols[i] = i
		}
	}
	for _, idx := range cols {
		if idx < 0 || idx >= numCols {
			return ErrBoundsExceeded
		}
	}
	if numRows <= MaxBatchRows && rowStart == 0 && rowCount == numRows {
		return DecodeBatchProjectedTrustedCRCInto(dst, src, cols)
	}

	var stackSpans [64]stripeColSpan
	var spans []stripeColSpan
	if numCols <= len(stackSpans) {
		spans = stackSpans[:numCols]
	} else {
		spans = make([]stripeColSpan, numCols)
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		nameStart := pos + 2
		nameEnd := nameStart + nameLen
		colType := ColType(src[nameEnd])
		enc := Encoding(src[nameEnd+1])
		colFlags := src[nameEnd+2]
		scale := int8(src[nameEnd+3])
		payloadLen := int(binary.LittleEndian.Uint32(src[nameEnd+4 : nameEnd+8]))
		payloadStart := nameEnd + 8
		payloadEnd := payloadStart + payloadLen
		spans[i] = stripeColSpan{
			nameStart: nameStart, nameEnd: nameEnd,
			colType: colType, enc: enc, colFlags: colFlags, scale: scale,
			payloadStart: payloadStart, payloadEnd: payloadEnd,
		}
		pos = payloadEnd
	}

	outCols := len(cols)
	dst.Rows = rowCount
	dst.ClearSel()
	if cap(dst.Cols) >= outCols {
		dst.Cols = dst.Cols[:outCols]
	} else {
		dst.Cols = make([]Column, outCols)
	}
	fullBatch := &sc.wideBatch
	fullCol := &sc.wideCol
	for outIdx, srcIdx := range cols {
		sp := &spans[srcIdx]
		col := &dst.Cols[outIdx]
		nameBytes := src[sp.nameStart:sp.nameEnd]
		if len(col.Name) != len(nameBytes) || !stringEqualsBytes(col.Name, nameBytes) {
			col.Name = string(nameBytes)
		}
		col.Type = sp.colType
		col.Scale = sp.scale
		col.Reset()
		if rowCount == 0 {
			continue
		}
		fullCol.Type = sp.colType
		fullCol.Scale = sp.scale
		fullCol.Rows = numRows
		fullCol.Reset()
		if err := decodeColumn(fullBatch, fullCol, sp.enc, sp.colFlags, numRows, src[sp.payloadStart:sp.payloadEnd]); err != nil {
			dst.Reset()
			return err
		}
		fullCol.Rows = numRows
		if !fullCol.HasNulls() && (fullCol.Type == TypeInt64 || fullCol.Type == TypeDecimal || fullCol.Type == TypeFloat64) {
			if rowStart+rowCount > fullCol.Rows {
				dst.Reset()
				return ErrInvalidColumn
			}
			switch fullCol.Type {
			case TypeInt64, TypeDecimal:
				col.I64 = append(col.I64[:0], fullCol.I64[rowStart:rowStart+rowCount]...)
			case TypeFloat64:
				col.F64 = append(col.F64[:0], fullCol.F64[rowStart:rowStart+rowCount]...)
			}
			col.resizeNulls(rowCount)
			clear(col.Nulls)
			col.Rows = rowCount
			continue
		}
		if err := col.copyRange(fullCol, rowStart, rowStart+rowCount); err != nil {
			dst.Reset()
			return err
		}
		col.Rows = rowCount
	}
	return nil
}

// TimeBucketAggOp selects an aggregate computed by AggregateEncodedTimeBucketDict.
type TimeBucketAggOp uint8

const (
	TimeBucketAggCountStar TimeBucketAggOp = iota
	TimeBucketAggCountCol
	TimeBucketAggSum
	TimeBucketAggMin
	TimeBucketAggMax
	TimeBucketAggAvg
)

// TimeBucketAggSpec describes one aggregate column computed per (bucket, groupCode).
type TimeBucketAggSpec struct {
	Col int
	Op  TimeBucketAggOp
}

// TimeBucketAggState holds one aggregate accumulator for a (bucket, groupCode) group.
type TimeBucketAggState struct {
	ColType    ColType
	Scale      int8
	HasExtreme bool
	Count      int64
	SumI64     int64
	SumF64     float64
	MinI64     int64
	MaxI64     int64
	MinF64     float64
	MaxF64     float64
	Overflow   bool
}

// TimeBucketDictKey identifies one (bucket, groupCode) group inside a single stripe.
type TimeBucketDictKey struct {
	Bucket     int64
	GroupCode  uint32 // compact index into GroupBytesOff/Len or GroupI64 when !GroupNull && HasGroupCol
	BucketNull bool
	GroupNull  bool
}

// TimeBucketDictResult stores a single stripe's grouped aggregates plus only the
// distinct group dictionary values referenced by Keys (copied once per block).
type TimeBucketDictResult struct {
	HasGroupCol   bool
	GroupType     ColType
	GroupScale    int8
	Keys          []TimeBucketDictKey
	Aggs          []TimeBucketAggState // len == len(Keys) * len(specs)
	GroupBytesOff []uint32
	GroupBytesLen []uint32
	GroupArena    []byte
	GroupI64      []int64
	// Reusable internal scratch:
	tab            []uint32
	seenCode       []uint32 // maps original dict code -> compact code+1
	aggCols        []stripeColInfo
	aggI64Bufs     [][]int64
	aggF64Bufs     [][]float64
	aggConstI      []int64
	aggConstF      []float64
	aggMode        []uint8 // 0=none/allNull, 1=constI64, 2=constF64, 3=i64Buf, 4=f64Buf, 5=nullCheckOnly
	hasCachedBk    bool
	cachedBk       int64
	cachedBkNull   bool
	cachedGen      uint32
	cachedCodeGen  [65]uint32
	cachedCodeSlot [65]uint32
}

func (r *TimeBucketDictResult) reset() {
	r.HasGroupCol = false
	r.GroupType = TypeDynamic
	r.GroupScale = 0
	r.Keys = r.Keys[:0]
	r.Aggs = r.Aggs[:0]
	r.GroupBytesOff = r.GroupBytesOff[:0]
	r.GroupBytesLen = r.GroupBytesLen[:0]
	r.GroupArena = r.GroupArena[:0]
	r.GroupI64 = r.GroupI64[:0]
	if len(r.tab) > 0 {
		clear(r.tab)
	}
	if len(r.seenCode) > 0 {
		clear(r.seenCode)
	}
	r.hasCachedBk = false
	r.cachedGen++
	if r.cachedGen == 0 {
		clear(r.cachedCodeGen[:])
		r.cachedGen = 1
	}
}

func checkedAddInt64TB(a, b int64) (int64, bool) {
	sum := a + b
	if (b > 0 && sum < a) || (b < 0 && sum > a) {
		return 0, false
	}
	return sum, true
}

func (r *TimeBucketDictResult) findOrInsert(bucket int64, bucketNull bool, gCode uint32, gNull bool, nSpecs int) int {
	// Single-bucket direct array cache (handles up to 64 dict codes + NULL with 0 hashing!).
	if r.hasCachedBk && r.cachedBk == bucket && r.cachedBkNull == bucketNull {
		var ci int
		if gNull {
			ci = 64
		} else if gCode < 64 {
			ci = int(gCode)
		} else {
			ci = -1
		}
		if ci >= 0 && r.cachedCodeGen[ci] == r.cachedGen {
			return int(r.cachedCodeSlot[ci])
		}
	}

	keys := r.Keys
	tab := r.tab
	if len(tab) == 0 {
		tab = make([]uint32, 64)
		r.tab = tab
	} else if (len(keys)+1)*2 > len(tab) {
		newCap := len(tab) * 2
		tab = make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range keys {
			k := &keys[i]
			h := hashTBKey(k.Bucket, k.BucketNull, k.GroupCode, k.GroupNull) & mask
			for tab[h] != 0 {
				h = (h + 1) & mask
			}
			tab[h] = uint32(i + 1)
		}
		r.tab = tab
	}
	mask := uint64(len(tab) - 1)
	h := hashTBKey(bucket, bucketNull, gCode, gNull) & mask
	var idx int
	for {
		entry := tab[h]
		if entry == 0 {
			idx = len(keys)
			keys = append(keys, TimeBucketDictKey{
				Bucket:     bucket,
				GroupCode:  gCode,
				BucketNull: bucketNull,
				GroupNull:  gNull,
			})
			r.Keys = keys
			base := len(r.Aggs)
			need := base + nSpecs
			if cap(r.Aggs) >= need {
				r.Aggs = r.Aggs[:need]
				clear(r.Aggs[base:need])
			} else {
				newCap := max(cap(r.Aggs)*2, need, 64)
				grown := make([]TimeBucketAggState, need, newCap)
				copy(grown, r.Aggs)
				r.Aggs = grown
			}
			tab[h] = uint32(idx + 1)
			break
		}
		cand := int(entry - 1)
		k := &keys[cand]
		if k.Bucket == bucket && k.BucketNull == bucketNull && k.GroupCode == gCode && k.GroupNull == gNull {
			idx = cand
			break
		}
		h = (h + 1) & mask
	}

	if !r.hasCachedBk || r.cachedBk != bucket || r.cachedBkNull != bucketNull {
		r.hasCachedBk = true
		r.cachedBk = bucket
		r.cachedBkNull = bucketNull
		r.cachedGen++
		if r.cachedGen == 0 {
			clear(r.cachedCodeGen[:])
			r.cachedGen = 1
		}
	}
	var ci int
	if gNull {
		ci = 64
	} else if gCode < 64 {
		ci = int(gCode)
	} else {
		ci = -1
	}
	if ci >= 0 {
		r.cachedCodeGen[ci] = r.cachedGen
		r.cachedCodeSlot[ci] = uint32(idx)
	}
	return idx
}

func hashTBKey(bucket int64, bucketNull bool, gCode uint32, gNull bool) uint64 {
	var h uint64
	if bucketNull {
		h = 0x9e3779b97f4a7c15
	} else {
		h = uint64(bucket) * 0x9e3779b97f4a7c15
	}
	var g uint64
	if gNull {
		g = 0xbf58476d1ce4e5b9
	} else {
		g = (uint64(gCode) + 1) * 0x517cc1b727220a95
	}
	h ^= g
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func locateStripeColsMulti(src []byte, colIdxs []int, dst []stripeColInfo) error {
	if len(src) < stripeHeaderSize {
		return ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return ErrBadMagic
	}
	if src[4] != StripeVersion {
		return ErrBadVersion
	}
	if src[5] != 0 {
		return ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])
	if int(colsU16) > MaxBatchCols || rowsU32 > MaxWideStripeRows {
		return ErrBoundsExceeded
	}
	if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
		return ErrBadCRC
	}
	numCols := int(colsU16)
	rows := int(rowsU32)
	for _, ci := range colIdxs {
		if ci < 0 || ci >= numCols {
			return ErrBoundsExceeded
		}
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return ErrCorruptStream
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return ErrCorruptStream
		}
		pos += nameLen
		colType := ColType(src[pos])
		enc := Encoding(src[pos+1])
		colFlags := src[pos+2]
		scale := int8(src[pos+3])
		payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		pos += 8
		if !colType.Valid() {
			return ErrInvalidColumn
		}
		if !enc.valid() {
			return ErrInvalidEncoding
		}
		if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
			return ErrBadFlags
		}
		if uint64(payloadLenU32) > uint64(len(src)-pos) {
			return ErrCorruptStream
		}
		payload := src[pos : pos+int(payloadLenU32)]
		pos += int(payloadLenU32)
		for k, target := range colIdxs {
			if target == i {
				ci := stripeColInfo{
					rows:     rows,
					colType:  colType,
					enc:      enc,
					colFlags: colFlags,
					scale:    scale,
				}
				if rows > 0 {
					switch colFlags {
					case colFlagAllValid:
						ci.data = payload
					case colFlagAllNull:
						ci.hasNulls = true
						ci.allNull = true
						ci.data = payload
					case 0:
						nb := NullWords(rows) * 8
						if len(payload) < nb {
							return ErrCorruptStream
						}
						ci.hasNulls = true
						ci.nullData = payload[:nb]
						ci.data = payload[nb:]
					}
				} else {
					ci.data = payload
				}
				dst[k] = ci
			}
		}
	}
	if pos != len(src) {
		return ErrCorruptStream
	}
	return nil
}

// AggregateEncodedTimeBucketDict aggregates GROUP BY (tsCol / bucketWidth)[*bucketWidth]
// (exact SQL truncation-toward-zero for positive bucketWidth) and optional groupCol
// (EncDict, EncRLE, EncConst, or EncAllNull) directly on compressed stripes.
//
// On EncDoD timestamps, any 64-row mini-block where minVal/bucketWidth == maxVal/bucketWidth
// skips delta-of-delta decoding completely. When groupCol is dict/RLE/const encoded,
// aggregation indexes directly by integer code and copies only referenced dictionary
// entries once per block.
//
// Returns (true, nil) when handled, (false, nil) to decline for fallback.
func AggregateEncodedTimeBucketDict(
	stripe []byte,
	tsCol int,
	bucketWidth int64,
	multiplyBack bool,
	groupCol int,
	aggSpecs []TimeBucketAggSpec,
	sel []uint32,
	hasSel bool,
	dst *TimeBucketDictResult,
	sc *CompressedOpScratch,
) (bool, error) {
	if bucketWidth <= 0 || dst == nil {
		return false, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	dst.reset()
	nSpecs := len(aggSpecs)

	// Locate all required columns with ONE header + CRC32C pass.
	var stackIdxs [16]int
	var stackInfos [16]stripeColInfo
	needCols := 1
	if groupCol >= 0 {
		needCols++
	}
	needCols += nSpecs
	var colIdxs []int
	var colInfos []stripeColInfo
	if needCols <= len(stackIdxs) {
		colIdxs = stackIdxs[:needCols]
		colInfos = stackInfos[:needCols]
	} else {
		colIdxs = make([]int, needCols)
		colInfos = make([]stripeColInfo, needCols)
	}
	colIdxs[0] = tsCol
	gSlot := -1
	pos := 1
	if groupCol >= 0 {
		gSlot = pos
		colIdxs[pos] = groupCol
		pos++
	}
	aggInfoBase := pos
	for i := 0; i < nSpecs; i++ {
		if aggSpecs[i].Op == TimeBucketAggCountStar {
			colIdxs[pos] = tsCol // dummy valid col index
		} else {
			colIdxs[pos] = aggSpecs[i].Col
		}
		pos++
	}
	if err := locateStripeColsMulti(stripe, colIdxs, colInfos); err != nil {
		return false, err
	}

	tci := &colInfos[0]
	if tci.colType != TypeInt64 {
		return false, nil
	}
	rows := tci.rows
	if rows == 0 || (hasSel && len(sel) == 0) {
		return true, nil
	}
	switch tci.enc {
	case EncDoD, EncRLE, EncConst, EncDeltaFOR, EncAllNull, EncRaw:
	default:
		return false, nil
	}

	// Prepare optional group column metadata & integer code array (zero string decoding!).
	hasGroup := groupCol >= 0
	var gci stripeColInfo
	var dv dictLikeView
	var gCodes []uint32
	gAllNull := false
	gConst := false
	if hasGroup {
		gci = colInfos[gSlot]
		dst.HasGroupCol = true
		dst.GroupType = gci.colType
		dst.GroupScale = gci.scale
		if gci.allNull || gci.enc == EncAllNull {
			gAllNull = true
		} else {
			var ok bool
			var err error
			dv, sc.dictOffs, ok, err = parseDictLikeMeta(&gci, sc.dictOffs)
			if err != nil {
				return false, err
			}
			if !ok {
				return false, nil
			}
			switch gci.enc {
			case EncConst:
				gConst = true
			case EncDict:
				var bw int
				var packed []byte
				if gci.colType == TypeBytes {
					bw, packed = dv.bytesView.bw, dv.bytesView.packed
				} else {
					bw, packed = dv.i64View.bw, dv.i64View.packed
				}
				gCodes = sc.ensureU32(rows)
				unpackUint32(gCodes, packed, bw)
			case EncRLE:
				gCodes = sc.ensureU32(rows)
				row := 0
				off := 0
				for r := 0; r < dv.rleRuns; r++ {
					runLen := int(binary.LittleEndian.Uint16(dv.rleData[off : off+2]))
					code := uint32(binary.LittleEndian.Uint16(dv.rleData[off+2 : off+4]))
					off += 4
					if runLen == 0 || row+runLen > rows || code >= uint32(dv.dictCount) {
						return false, ErrCorruptStream
					}
					for i := row; i < row+runLen; i++ {
						gCodes[i] = code
					}
					row += runLen
				}
				if row != rows {
					return false, ErrCorruptStream
				}
			}
		}
	}

	// Prepare aggregate columns (decode numeric buffers once using reusable scratch).
	if cap(dst.aggCols) < nSpecs {
		dst.aggCols = make([]stripeColInfo, nSpecs)
		dst.aggI64Bufs = make([][]int64, nSpecs)
		dst.aggF64Bufs = make([][]float64, nSpecs)
		dst.aggConstI = make([]int64, nSpecs)
		dst.aggConstF = make([]float64, nSpecs)
		dst.aggMode = make([]uint8, nSpecs)
	} else {
		dst.aggCols = dst.aggCols[:nSpecs]
		dst.aggI64Bufs = dst.aggI64Bufs[:nSpecs]
		dst.aggF64Bufs = dst.aggF64Bufs[:nSpecs]
		dst.aggConstI = dst.aggConstI[:nSpecs]
		dst.aggConstF = dst.aggConstF[:nSpecs]
		dst.aggMode = dst.aggMode[:nSpecs]
	}
	allCountStar := true
	for i := 0; i < nSpecs; i++ {
		op := aggSpecs[i].Op
		if op == TimeBucketAggCountStar {
			dst.aggMode[i] = 0
			continue
		}
		allCountStar = false
		aci := colInfos[aggInfoBase+i]
		dst.aggCols[i] = aci
		if op == TimeBucketAggCountCol {
			if aci.allNull || aci.enc == EncAllNull {
				dst.aggMode[i] = 0
			} else {
				dst.aggMode[i] = 5
			}
			continue
		}
		if aci.allNull || aci.enc == EncAllNull {
			dst.aggMode[i] = 0
			continue
		}
		switch aci.colType {
		case TypeInt64, TypeDecimal:
			if aci.enc == EncConst {
				if len(aci.data) != 8 {
					return false, ErrCorruptStream
				}
				dst.aggConstI[i] = int64(binary.LittleEndian.Uint64(aci.data))
				dst.aggMode[i] = 1
			} else {
				buf := dst.aggI64Bufs[i]
				if cap(buf) < rows {
					buf = make([]int64, rows)
				} else {
					buf = buf[:rows]
				}
				sc.wideCol.Reset()
				sc.wideCol.Type = aci.colType
				sc.wideCol.Scale = aci.scale
				sc.wideCol.I64 = buf
				if err := decodeInt64Column(&sc.wideBatch, &sc.wideCol, aci.enc, rows, aci.data); err != nil {
					return false, err
				}
				dst.aggI64Bufs[i] = sc.wideCol.I64
				dst.aggMode[i] = 3
			}
		case TypeFloat64:
			if aci.enc == EncConst {
				if len(aci.data) != 8 {
					return false, ErrCorruptStream
				}
				v := math.Float64frombits(binary.LittleEndian.Uint64(aci.data))
				if math.IsNaN(v) && (op == TimeBucketAggMin || op == TimeBucketAggMax) {
					return false, nil
				}
				dst.aggConstF[i] = v
				dst.aggMode[i] = 2
			} else {
				buf := dst.aggF64Bufs[i]
				if cap(buf) < rows {
					buf = make([]float64, rows)
				} else {
					buf = buf[:rows]
				}
				sc.wideCol.Reset()
				sc.wideCol.Type = TypeFloat64
				sc.wideCol.F64 = buf
				if err := decodeFloat64Column(&sc.wideBatch, &sc.wideCol, aci.enc, rows, aci.data); err != nil {
					return false, err
				}
				dst.aggF64Bufs[i] = sc.wideCol.F64
				dst.aggMode[i] = 4
			}
		default:
			return false, nil
		}
	}

	// Row accumulation helper.
	declined := false
	addRow := func(bucket int64, bucketNull bool, row int) {
		var gCode uint32
		gNull := false
		if hasGroup {
			if gAllNull || (gci.hasNulls && gci.isNull(row)) {
				gNull = true
			} else if !gConst {
				gCode = gCodes[row]
			}
		}
		gIdx := dst.findOrInsert(bucket, bucketNull, gCode, gNull, nSpecs)
		aggs := dst.Aggs[gIdx*nSpecs:]
		for i := 0; i < nSpecs; i++ {
			st := &aggs[i]
			op := aggSpecs[i].Op
			if op == TimeBucketAggCountStar {
				st.Count++
				continue
			}
			mode := dst.aggMode[i]
			if mode == 0 {
				continue
			}
			aci := &dst.aggCols[i]
			if aci.hasNulls && aci.isNull(row) {
				continue
			}
			if mode == 5 {
				st.Count++
				continue
			}
			switch mode {
			case 1, 3:
				var v int64
				if mode == 1 {
					v = dst.aggConstI[i]
				} else {
					v = dst.aggI64Bufs[i][row]
				}
				st.ColType = aci.colType
				st.Scale = aci.scale
				switch op {
				case TimeBucketAggSum, TimeBucketAggAvg:
					sum, ok := checkedAddInt64TB(st.SumI64, v)
					if !ok {
						st.Overflow = true
						declined = true
						return
					}
					st.SumI64 = sum
					st.Count++
				case TimeBucketAggMin, TimeBucketAggMax:
					if !st.HasExtreme {
						st.MinI64 = v
						st.MaxI64 = v
						st.HasExtreme = true
					} else if v < st.MinI64 {
						st.MinI64 = v
					} else if v > st.MaxI64 {
						st.MaxI64 = v
					}
					st.Count++
				}
			case 2, 4:
				var v float64
				if mode == 2 {
					v = dst.aggConstF[i]
				} else {
					v = dst.aggF64Bufs[i][row]
				}
				if math.IsNaN(v) && (op == TimeBucketAggMin || op == TimeBucketAggMax) {
					declined = true
					return
				}
				st.ColType = TypeFloat64
				switch op {
				case TimeBucketAggSum, TimeBucketAggAvg:
					st.SumF64 += v
					st.Count++
				case TimeBucketAggMin, TimeBucketAggMax:
					if !st.HasExtreme {
						st.MinF64 = v
						st.MaxF64 = v
						st.HasExtreme = true
					} else if v < st.MinF64 {
						st.MinF64 = v
					} else if v > st.MaxF64 {
						st.MaxF64 = v
					}
					st.Count++
				}
			}
		}
	}

	// Fast bulk count-star addition for a whole mini-block or run when no group column (or const group).
	addBulkCountStar := func(bucket int64, bucketNull bool, cnt int64) {
		if cnt <= 0 {
			return
		}
		gNull := hasGroup && gAllNull
		gIdx := dst.findOrInsert(bucket, bucketNull, 0, gNull, nSpecs)
		aggs := dst.Aggs[gIdx*nSpecs:]
		for i := 0; i < nSpecs; i++ {
			aggs[i].Count += cnt
		}
	}
	canBulkCount := allCountStar && (!hasGroup || gAllNull || (gConst && !gci.hasNulls))

	switch tci.enc {
	case EncAllNull:
		if canBulkCount {
			if hasSel {
				addBulkCountStar(0, true, int64(len(sel)))
			} else {
				addBulkCountStar(0, true, int64(rows))
			}
		} else if hasSel {
			for _, r := range sel {
				addRow(0, true, int(r))
				if declined {
					return false, nil
				}
			}
		} else {
			for r := 0; r < rows; r++ {
				addRow(0, true, r)
				if declined {
					return false, nil
				}
			}
		}

	case EncConst:
		if len(tci.data) != 8 {
			return false, ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(tci.data))
		bk := v / bucketWidth
		if multiplyBack {
			bk *= bucketWidth
		}
		if canBulkCount && !tci.hasNulls {
			if hasSel {
				addBulkCountStar(bk, false, int64(len(sel)))
			} else {
				addBulkCountStar(bk, false, int64(rows))
			}
		} else if hasSel {
			for _, r := range sel {
				ri := int(r)
				if tci.hasNulls && tci.isNull(ri) {
					addRow(0, true, ri)
				} else {
					addRow(bk, false, ri)
				}
				if declined {
					return false, nil
				}
			}
		} else {
			for r := 0; r < rows; r++ {
				if tci.hasNulls && tci.isNull(r) {
					addRow(0, true, r)
				} else {
					addRow(bk, false, r)
				}
				if declined {
					return false, nil
				}
			}
		}

	case EncDoD:
		numBlocks, blocksStart, err := validateDoDHeader(tci.data, rows)
		if err != nil {
			return false, err
		}
		var tmp [dodMiniBlockRows]int64
		selPos := 0
		selLen := len(sel)
		for b := 0; b < numBlocks; b++ {
			rowStart := b << 6
			blockRows := rows - rowStart
			if blockRows > dodMiniBlockRows {
				blockRows = dodMiniBlockRows
			}
			rowEnd := rowStart + blockRows
			selMask := ^uint64(0)
			if blockRows < 64 {
				selMask = (uint64(1) << uint(blockRows)) - 1
			}
			if hasSel {
				selMask = 0
				for selPos < selLen && int(sel[selPos]) < rowEnd {
					r := int(sel[selPos])
					if r >= rowStart {
						selMask |= uint64(1) << uint(r-rowStart)
					}
					selPos++
				}
				if selMask == 0 {
					continue
				}
			}
			blockData, err := dodBlockSlice(tci.data, numBlocks, blocksStart, b)
			if err != nil {
				return false, err
			}
			nullWord := tci.nullWord(b, blockRows)
			nullMask := selMask & nullWord
			validMask := selMask &^ nullWord
			if nullMask != 0 {
				if canBulkCount {
					addBulkCountStar(0, true, int64(bits.OnesCount64(nullMask)))
				} else {
					m := nullMask
					for m != 0 {
						bit := bits.TrailingZeros64(m)
						addRow(0, true, rowStart+bit)
						if declined {
							return false, nil
						}
						m &= m - 1
					}
				}
			}
			if validMask == 0 {
				continue
			}
			minVal := int64(binary.LittleEndian.Uint64(blockData[16:24]))
			maxVal := int64(binary.LittleEndian.Uint64(blockData[24:32]))
			if minVal > maxVal {
				return false, ErrCorruptStream
			}
			// For positive bucketWidth, Go's truncation-toward-zero division is
			// monotonic over ALL int64 (including negative timestamps).
			bMin := minVal / bucketWidth
			bMax := maxVal / bucketWidth
			if bMin == bMax {
				bk := bMin
				if multiplyBack {
					bk *= bucketWidth
				}
				if canBulkCount {
					addBulkCountStar(bk, false, int64(bits.OnesCount64(validMask)))
					continue
				}
				for validMask != 0 {
					bit := bits.TrailingZeros64(validMask)
					addRow(bk, false, rowStart+bit)
					if declined {
						return false, nil
					}
					validMask &= validMask - 1
				}
				continue
			}
			// Straddling mini-block: decode only this 64-row block.
			if _, _, err := decodeDoDBlock(blockData, blockRows, nullWord, tmp[:blockRows]); err != nil {
				return false, err
			}
			for validMask != 0 {
				bit := bits.TrailingZeros64(validMask)
				bk := tmp[bit] / bucketWidth
				if multiplyBack {
					bk *= bucketWidth
				}
				addRow(bk, false, rowStart+bit)
				if declined {
					return false, nil
				}
				validMask &= validMask - 1
			}
		}

	default: // EncRLE, EncDeltaFOR, EncRaw
		vals := sc.ensureI64(rows)
		sc.wideCol.Reset()
		sc.wideCol.Type = TypeInt64
		sc.wideCol.I64 = vals
		if err := decodeInt64Column(&sc.wideBatch, &sc.wideCol, tci.enc, rows, tci.data); err != nil {
			return false, err
		}
		if hasSel {
			for _, r := range sel {
				ri := int(r)
				if tci.hasNulls && tci.isNull(ri) {
					addRow(0, true, ri)
				} else {
					bk := vals[ri] / bucketWidth
					if multiplyBack {
						bk *= bucketWidth
					}
					addRow(bk, false, ri)
				}
				if declined {
					return false, nil
				}
			}
		} else {
			for r := 0; r < rows; r++ {
				if tci.hasNulls && tci.isNull(r) {
					addRow(0, true, r)
				} else {
					bk := vals[r] / bucketWidth
					if multiplyBack {
						bk *= bucketWidth
					}
					addRow(bk, false, r)
				}
				if declined {
					return false, nil
				}
			}
		}
	}

	// Copy ONLY referenced distinct group dictionary entries once per block.
	if hasGroup && !gAllNull && len(dst.Keys) > 0 {
		if cap(dst.seenCode) < dv.dictCount {
			dst.seenCode = make([]uint32, dv.dictCount)
		} else {
			dst.seenCode = dst.seenCode[:dv.dictCount]
			clear(dst.seenCode)
		}
		compactCount := uint32(0)
		for i := range dst.Keys {
			k := &dst.Keys[i]
			if k.GroupNull {
				continue
			}
			orig := k.GroupCode
			if orig >= uint32(dv.dictCount) {
				return false, ErrCorruptStream
			}
			mapped := dst.seenCode[orig]
			if mapped == 0 {
				compactCount++
				mapped = compactCount
				dst.seenCode[orig] = mapped
				if gci.colType == TypeBytes {
					b := dv.bytesAt(int(orig))
					dst.GroupBytesOff = append(dst.GroupBytesOff, uint32(len(dst.GroupArena)))
					dst.GroupBytesLen = append(dst.GroupBytesLen, uint32(len(b)))
					dst.GroupArena = append(dst.GroupArena, b...)
				} else {
					dst.GroupI64 = append(dst.GroupI64, dv.int64At(int(orig)))
				}
			}
			k.GroupCode = mapped - 1
		}
	}
	return true, nil
}
