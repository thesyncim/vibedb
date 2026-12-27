package storeio

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func (v *VPK1View) isValid(cm *vpk1ColMeta, row int) bool {
	if cm.flags&vpk1ColFlagAllValid != 0 {
		return true
	}
	return v.payload[int(cm.nullOff)+(row>>3)]&(byte(1)<<uint(row&7)) != 0
}

// GetInt64 decodes one int64 cell directly with 0 B/0 allocs.
func (v *VPK1View) GetInt64(col, row int) (int64, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return 0, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Int64 || !v.isValid(cm, row) {
		return 0, false
	}
	p := v.payload[cm.bodyOff:]
	switch cm.enc {
	case vpk1IntConst:
		return cm.baseInt, true
	case vpk1IntU8:
		return cm.baseInt + int64(p[row]), true
	case vpk1IntU16:
		return cm.baseInt + int64(binary.LittleEndian.Uint16(p[row*2:])), true
	case vpk1IntU32:
		return cm.baseInt + int64(binary.LittleEndian.Uint32(p[row*4:])), true
	case vpk1IntBWV1:
		return cm.bwv1.DecodeInt64At(row), true
	case vpk1IntDoubleDelta:
		u, ok := decodeDoubleDeltaAt(v.payload[cm.bodyOff:cm.dataEnd], row)
		return int64(u), ok
	default:
		return cm.baseInt + int64(binary.LittleEndian.Uint64(p[row*8:])), true
	}
}

// DecodeInt64ColumnInto decodes an entire dense VPK1Int64 column into dst
// (reusing capacity and sc), reusing the unified DoubleDelta+FOR decoder when
// encoded as vpk1IntDoubleDelta. Zero allocs warm.
func (v *VPK1View) DecodeInt64ColumnInto(col int, dst []int64, sc *CascadeScratch) ([]int64, error) {
	if col < 0 || col >= v.colCount {
		return dst[:0], ErrVPK1InvalidInput
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Int64 || cm.flags&vpk1ColFlagAllValid == 0 {
		return dst[:0], ErrVPK1InvalidInput
	}
	n := v.rows
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
	if n == 0 {
		return dst, nil
	}
	if cm.enc == vpk1IntDoubleDelta {
		if sc == nil {
			var local CascadeScratch
			sc = &local
		}
		u := slices.Grow(sc.u64Buf[:0], n)[:n]
		if err := decodeU64Body(u, v.payload[cm.bodyOff:cm.dataEnd], CascadeCodecDoubleDelta, sc); err != nil {
			return dst[:0], err
		}
		sc.u64Buf = u
		for i, x := range u {
			dst[i] = int64(x)
		}
		return dst, nil
	}
	for i := range n {
		dst[i], _ = v.GetInt64(col, i)
	}
	return dst, nil
}

func alpDecodeScalar(q int64, exp, fac uint8) float64 {
	switch {
	case exp == 0 && fac == 0:
		return float64(q)
	case fac == 0:
		return float64(q) / alpPow10[exp]
	case exp == 0:
		return float64(q) * alpPow10[fac]
	default:
		return float64(q) * alpPow10[fac] / alpPow10[exp]
	}
}

// GetFloat64 decodes one float64 cell directly with 0 B/0 allocs.
func (v *VPK1View) GetFloat64(col, row int) (float64, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return 0, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Float64 || !v.isValid(cm, row) {
		return 0, false
	}
	p := v.payload[cm.bodyOff:]
	switch cm.enc {
	case vpk1FloatConst:
		return math.Float64frombits(binary.LittleEndian.Uint64(p)), true
	case vpk1FloatGorilla:
		u, ok := decodeGorillaAt(v.payload[cm.bodyOff:cm.dataEnd], row)
		return math.Float64frombits(u), ok
	case vpk1FloatALP:
		av := &cm.alp
		if av.mode == ALPModeFloat64Raw {
			return math.Float64frombits(binary.LittleEndian.Uint64(av.raw[row*8:])), true
		}
		if excIdx := av.findExcIndex(uint32(row)); excIdx >= 0 {
			return math.Float64frombits(binary.LittleEndian.Uint64(av.excBits[excIdx*8:])), true
		}
		w := int(av.width)
		if av.mode == ALPModeFloat64FOR {
			grp := row &^ 7
			lane := row & 7
			var buf [8]int64
			n := min(8, av.rows-grp)
			at := (grp >> 3) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], av.packed[at:at+bn], av.base, w)
			return alpDecodeScalar(buf[lane], av.exp, av.fac), true
		}
		// ALPModeFloat64Delta: accumulate deltas in stack chunks with 0 allocs.
		val := av.base
		var buf [64]int64
		for start := 0; start < row; start += len(buf) {
			n := min(len(buf), row-start)
			at := (start / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], av.packed[at:at+bn], av.dBase, w)
			for i := range n {
				val += buf[i]
			}
		}
		return alpDecodeScalar(val, av.exp, av.fac), true
	default:
		return math.Float64frombits(binary.LittleEndian.Uint64(p[row*8:])), true
	}
}

// DecodeFloat64ColumnInto decodes an entire dense VPK1Float64 column into dst
// (reusing capacity and sc) with SIMD ALP decoding when encoded as vpk1FloatALP.
func (v *VPK1View) DecodeFloat64ColumnInto(col int, dst []float64, sc *ALPScratch) ([]float64, error) {
	if col < 0 || col >= v.colCount {
		return dst[:0], ErrVPK1InvalidInput
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Float64 || cm.flags&vpk1ColFlagAllValid == 0 {
		return dst[:0], ErrVPK1InvalidInput
	}
	if cm.enc == vpk1FloatALP {
		return cm.alp.DecodeALPFloat64Into(dst, sc)
	}
	if cm.enc == vpk1FloatGorilla {
		n := v.rows
		if cap(dst) < n {
			dst = make([]float64, n)
		} else {
			dst = dst[:n]
		}
		if n == 0 {
			return dst, nil
		}
		if err := decodeGorillaFloat64Into(dst, v.payload[cm.bodyOff:cm.dataEnd], n); err != nil {
			return dst[:0], err
		}
		return dst, nil
	}
	n := v.rows
	if cap(dst) < n {
		dst = make([]float64, n)
	} else {
		dst = dst[:n]
	}
	if n == 0 {
		return dst, nil
	}
	p := v.payload[cm.bodyOff:]
	if cm.enc == vpk1FloatConst {
		val := math.Float64frombits(binary.LittleEndian.Uint64(p))
		for i := range dst {
			dst[i] = val
		}
		return dst, nil
	}
	for i := range dst {
		dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(p[i*8:]))
	}
	return dst, nil
}

// CountFloat64Range counts non-null float64 values in [lo, hi] (respecting
// inclusive bounds). Uses compressed-integer ALP filtering when available.
func (v *VPK1View) CountFloat64Range(col int, lo, hi float64, loIncl, hiIncl bool) (int, error) {
	if col < 0 || col >= v.colCount {
		return 0, ErrVPK1InvalidInput
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Float64 {
		return 0, ErrVPK1InvalidInput
	}
	if cm.enc == vpk1FloatALP {
		return cm.alp.CountALPFloat64Range(lo, hi, loIncl, hiIncl)
	}
	if v.rows == 0 || cm.nonNullCount == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return 0, nil
	}
	matched := 0
	for r := range v.rows {
		if x, ok := v.GetFloat64(col, r); ok && alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
			matched++
		}
	}
	return matched, nil
}

// FilterFloat64RangeInto appends ascending row indices whose float64 value
// falls in [lo, hi]. Uses compressed-integer ALP filtering when available.
func (v *VPK1View) FilterFloat64RangeInto(col int, dst []uint32, lo, hi float64, loIncl, hiIncl bool) ([]uint32, error) {
	dst = dst[:0]
	if col < 0 || col >= v.colCount {
		return dst, ErrVPK1InvalidInput
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Float64 {
		return dst, ErrVPK1InvalidInput
	}
	if cm.enc == vpk1FloatALP {
		return cm.alp.FilterALPFloat64RangeInto(dst, lo, hi, loIncl, hiIncl)
	}
	if v.rows == 0 || cm.nonNullCount == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return dst, nil
	}
	for r := range v.rows {
		if x, ok := v.GetFloat64(col, r); ok && alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
			dst = append(dst, uint32(r))
		}
	}
	return dst, nil
}

// CountInt64BWV1 evaluates a signed int64 predicate directly over inline BWV1
// MSB-first byte banks, returning (matches, bytesRead, true) when col uses BWV1.
func (v *VPK1View) CountInt64BWV1(col int, op BWV1Op, lo, hi int64) (matches int, bytesRead int, ok bool) {
	if col < 0 || col >= v.colCount {
		return 0, 0, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Int64 || cm.enc != vpk1IntBWV1 {
		return 0, 0, false
	}
	m, br := cm.bwv1.CountInt64(op, lo, hi)
	return m, br, true
}

// FilterInt64BWV1Into appends ascending matching row indices into dst[:0] using
// inline BWV1 MSB-first early-stop SIMD scans when col uses BWV1.
func (v *VPK1View) FilterInt64BWV1Into(col int, op BWV1Op, lo, hi int64, dst []uint32) ([]uint32, int, bool) {
	if col < 0 || col >= v.colCount {
		return dst[:0], 0, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Int64 || cm.enc != vpk1IntBWV1 {
		return dst[:0], 0, false
	}
	out, br := cm.bwv1.FilterInt64Into(dst, op, lo, hi)
	return out, br, true
}

// GetBool decodes one boolean cell directly with 0 B/0 allocs.
func (v *VPK1View) GetBool(col, row int) (bool, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return false, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Bool || !v.isValid(cm, row) {
		return false, false
	}
	return v.payload[int(cm.bodyOff)+(row>>3)]&(byte(1)<<uint(row&7)) != 0, true
}

// GetStringInto appends one UTF-8 string cell directly into dst with 0 B/0 allocs
// warm (using the lock-free FSST decoder cache for FSST columns).
func (v *VPK1View) GetStringInto(col, row int, dst []byte) ([]byte, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return dst, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1String || !v.isValid(cm, row) {
		return dst, false
	}
	switch cm.enc {
	case vpk1StrRaw:
		s := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+row*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+(row+1)*4:])
		b := v.payload[int(cm.rawBytesOff)+int(s) : int(cm.rawBytesOff)+int(e)]
		return append(dst, b...), true
	case vpk1StrDict8:
		code := int(v.payload[int(cm.codesOff)+row])
		if code >= int(cm.dictCount) {
			return dst, false
		}
		s := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+code*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+(code+1)*4:])
		b := v.payload[int(cm.dictBytesOff)+int(s) : int(cm.dictBytesOff)+int(e)]
		return append(dst, b...), true
	case vpk1StrDict16:
		code := int(binary.LittleEndian.Uint16(v.payload[int(cm.codesOff)+row*2:]))
		if code >= int(cm.dictCount) {
			return dst, false
		}
		s := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+code*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+(code+1)*4:])
		b := v.payload[int(cm.dictBytesOff)+int(s) : int(cm.dictBytesOff)+int(e)]
		return append(dst, b...), true
	case vpk1StrSharedFSST:
		if v.tableDict == nil || v.tableDict.id != cm.dictID {
			return dst, false
		}
		s, e, err := cm.sharedOff.rowSpan(row, len(cm.sharedData))
		if err != nil {
			return dst, false
		}
		return fsstDecodeWithTables(dst, cm.sharedData[s:e], &v.tableDict.dec.syms, &v.tableDict.dec.lens), true
	case vpk1StrFSST:
		src := v.payload[cm.bodyOff:cm.dataEnd]
		dec, offsets, data, cachedOK, err := lookupOrCacheFSSTDecoder(src[structuralHdrLen:], v.rows)
		if cachedOK && err == nil {
			s, e, err2 := offsets.rowSpan(row, len(data))
			if err2 == nil {
				return fsstDecodeWithTables(dst, data[s:e], &dec.syms, &dec.lens), true
			}
		}
		var sc StructuralColumn
		if err := openStructuralColumnInto(&sc, src, false); err != nil {
			return dst, false
		}
		out, err := sc.DecodeRow(dst, row)
		if err != nil {
			return dst, false
		}
		return out, true
	default:
		return dst, false
	}
}

// LookupInt64PK performs a zero-alloc learned VKL1-style interpolated lookup
// over the sorted int64 PK column using embedded anchors with binary fallback.
func (v *VPK1View) LookupInt64PK(pk int64) (int, bool) {
	if !v.hasPK || v.rows == 0 {
		return 0, false
	}
	cm := &v.cols[0]
	if pk < cm.minInt || pk > cm.maxInt {
		return 0, false
	}
	// Fast O(1) learned prediction using embedded anchors (first/last linear model).
	lo, hi := 0, v.rows-1
	if v.anchorCount > 1 {
		span := uint64(cm.maxInt) - uint64(cm.minInt)
		if span > 0 {
			rel := uint64(pk) - uint64(cm.minInt)
			// Safe approximate anchor index using floating slope.
			aGuess := int(float64(rel) / float64(span) * float64(v.anchorCount-1))
			if aGuess < 0 {
				aGuess = 0
			} else if aGuess >= v.anchorCount {
				aGuess = v.anchorCount - 1
			}
			aKey := int64(binary.LittleEndian.Uint64(v.payload[v.anchorOff+aGuess*vpk1AnchorBytes:]))
			aRow := int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+aGuess*vpk1AnchorBytes+8:]))
			if aRow < 0 || aRow >= v.rows {
				return 0, false
			}
			if aKey == pk {
				return aRow, true
			}
			if aKey < pk {
				lo = aRow + 1
				if aGuess+1 < v.anchorCount {
					hi = int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+(aGuess+1)*vpk1AnchorBytes+8:])) - 1
				}
			} else {
				hi = aRow - 1
				if aGuess > 0 {
					lo = int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+(aGuess-1)*vpk1AnchorBytes+8:])) + 1
				}
			}
		}
	}
	// If anchor prediction missed exact bucket (skewed data), widen to full leaf safely.
	if lo <= hi && lo >= 0 && hi < v.rows {
		if row, ok := v.binarySearchPK(pk, lo, hi); ok {
			return row, true
		}
		loVal, _ := v.GetInt64(0, lo)
		hiVal, _ := v.GetInt64(0, hi)
		if pk >= loVal && pk <= hiVal {
			return 0, false
		}
	}
	return v.binarySearchPK(pk, 0, v.rows-1)
}

func (v *VPK1View) binarySearchPK(pk int64, lo, hi int) (int, bool) {
	p := v.payload[v.cols[0].bodyOff:]
	base := v.cols[0].baseInt
	switch v.cols[0].enc {
	case vpk1IntU8:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(p[mid])
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	case vpk1IntU16:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(binary.LittleEndian.Uint16(p[mid*2:]))
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	case vpk1IntU32:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(binary.LittleEndian.Uint32(p[mid*4:]))
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	default:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val, ok := v.GetInt64(0, mid)
			if !ok {
				return 0, false
			}
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	}
	return 0, false
}

// RangeScanInt64 appends all row indices whose col value lies in [lo, hi],
// using the inline zone map to skip non-matching leaves in O(1).
func (v *VPK1View) RangeScanInt64(col int, lo, hi int64, dst []uint32) []uint32 {
	if col < 0 || col >= v.colCount || lo > hi || v.rows == 0 {
		return dst
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Int64 || cm.nonNullCount == 0 || cm.maxInt < lo || cm.minInt > hi {
		return dst
	}
	allValid := cm.flags&vpk1ColFlagAllValid != 0
	if allValid && cm.minInt >= lo && cm.maxInt <= hi {
		for r := range v.rows {
			dst = append(dst, uint32(r))
		}
		return dst
	}
	for r := range v.rows {
		val, ok := v.GetInt64(col, r)
		if ok && val >= lo && val <= hi {
			dst = append(dst, uint32(r))
		}
	}
	return dst
}

// FilterSumInt64 computes COUNT and SUM(sumCol) for rows where filterCol is in
// [lo, hi] using inline zone-map pruning/bulk-accept and branchless aligned loops.
func (v *VPK1View) FilterSumInt64(filterCol int, lo, hi int64, sumCol int) (count int64, sum int64) {
	if filterCol < 0 || filterCol >= v.colCount || sumCol < 0 || sumCol >= v.colCount || lo > hi || v.rows == 0 {
		return 0, 0
	}
	fc := &v.cols[filterCol]
	sc := &v.cols[sumCol]
	if fc.kind != VPK1Int64 || sc.kind != VPK1Int64 || fc.nonNullCount == 0 || fc.maxInt < lo || fc.minInt > hi {
		return 0, 0
	}
	fAll := fc.flags&vpk1ColFlagAllValid != 0
	sAll := sc.flags&vpk1ColFlagAllValid != 0
	if fAll && sAll && fc.minInt >= lo && fc.maxInt <= hi {
		return int64(v.rows), sc.sumInt
	}
	if fAll && sAll && fc.enc == vpk1IntU8 && sc.enc == vpk1IntU16 {
		if hi < fc.baseInt {
			return 0, 0
		}
		var loU uint8
		if lo > fc.baseInt {
			loDiff := uint64(lo) - uint64(fc.baseInt)
			if loDiff > 255 {
				return 0, 0
			}
			loU = uint8(loDiff)
		}
		hiU := uint8(255)
		if hiDiff := uint64(hi) - uint64(fc.baseInt); hiDiff < 255 {
			hiU = uint8(hiDiff)
		}
		if loU > hiU {
			return 0, 0
		}
		spanU := hiU - loU
		fp := v.payload[fc.bodyOff : int(fc.bodyOff)+v.rows]
		sp := v.payload[sc.bodyOff : int(sc.bodyOff)+v.rows*2]
		_ = fp[v.rows-1]
		_ = sp[v.rows*2-1]
		var c, dsum int64
		for r := range v.rows {
			var m int64
			if fp[r]-loU <= spanU {
				m = 1
			}
			c += m
			dsum += int64(binary.LittleEndian.Uint16(sp[r*2:])) & -m
		}
		return c, dsum + c*sc.baseInt
	}
	for r := range v.rows {
		fv, ok := v.GetInt64(filterCol, r)
		if !ok || fv < lo || fv > hi {
			continue
		}
		sv, ok2 := v.GetInt64(sumCol, r)
		if ok2 {
			count++
			sum += sv
		}
	}
	return count, sum
}
