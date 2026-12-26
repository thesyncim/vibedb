package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"
)

const (
	alpMaxExp          = 18
	alpMaxSafeMantissa = int64(9_007_199_254_740_991) // 2^53 - 1, exact in IEEE 754 float64
	alpMinSafeMantissa = -alpMaxSafeMantissa
	alpMaxExcRatioNum  = 1
	alpMaxExcRatioDen  = 4 // bail out if > 25% exceptions
	alpHeaderBaseLen   = 1 + 1 + 1 + 1 + 8 + 8
)

var alpPow10 = [alpMaxExp + 1]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
}

func alpQuantize(v float64, e, f uint8) (int64, bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	scaled := v * alpPow10[e] / alpPow10[f]
	if math.IsNaN(scaled) || math.IsInf(scaled, 0) {
		return 0, false
	}
	r := math.RoundToEven(scaled)
	if r < float64(alpMinSafeMantissa) || r > float64(alpMaxSafeMantissa) {
		return 0, false
	}
	m := int64(r)
	reconstructed := alpDequantize(m, e, f)
	if math.Float64bits(reconstructed) != math.Float64bits(v) {
		return 0, false
	}
	return m, true
}

func alpDequantize(m int64, e, f uint8) float64 {
	return float64(m) * alpPow10[f] / alpPow10[e]
}

// tryEncodeALP attempts Adaptive Lossless Floating-Point encoding for TypeFloat64.
// Guarantees 100% bit-exact math.Float64bits round-trip via raw uint64 exceptions.
// Returns (encoded, true) when strictly smaller than sizeLimit.
func (e *StripeEncoder) tryEncodeALP(col *Column, rows int, sizeLimit int) ([]byte, bool) {
	if rows < 8 || len(col.F64) < rows {
		return nil, false
	}
	vals := col.F64[:rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Sample up to 32 non-null values evenly.
	var samples [32]float64
	nSamp := 0
	step := rows / 32
	if step < 1 {
		step = 1
	} else if step > 1 {
		step |= 1 // avoid aliasing with power-of-two periodic decimal fractions
	}
	for i := 0; i < rows && nSamp < len(samples); i += step {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		samples[nSamp] = vals[i]
		nSamp++
	}
	if nSamp == 0 {
		return nil, false
	}

	// Candidate (e, f) pairs: common decimal scales (e, 0) and scaled integer powers (0, f).
	type efPair struct{ exp, fac uint8 }
	candidates := [...]efPair{
		{0, 0}, {1, 0}, {2, 0}, {3, 0}, {4, 0}, {5, 0}, {6, 0},
		{7, 0}, {8, 0}, {9, 0}, {10, 0}, {12, 0}, {15, 0},
		{0, 1}, {0, 2}, {0, 3}, {0, 4}, {0, 6},
	}

	bestE, bestF := uint8(0), uint8(0)
	bestHits := -1
	bestSpan := uint64(math.MaxUint64)
	for _, cand := range candidates {
		hits := 0
		var sMin, sMax int64
		for k := 0; k < nSamp; k++ {
			m, ok := alpQuantize(samples[k], cand.exp, cand.fac)
			if !ok {
				continue
			}
			if hits == 0 {
				sMin, sMax = m, m
			} else {
				if m < sMin {
					sMin = m
				}
				if m > sMax {
					sMax = m
				}
			}
			hits++
		}
		if hits == 0 {
			continue
		}
		span := uint64(sMax) - uint64(sMin)
		if hits > bestHits || (hits == bestHits && span < bestSpan) {
			bestHits = hits
			bestSpan = span
			bestE = cand.exp
			bestF = cand.fac
		}
	}
	if bestHits*alpMaxExcRatioDen < nSamp*(alpMaxExcRatioDen-alpMaxExcRatioNum) {
		return nil, false
	}

	// Ensure reusable scratch slices.
	if cap(e.alpMantissas) < rows {
		e.alpMantissas = make([]int64, rows)
	} else {
		e.alpMantissas = e.alpMantissas[:rows]
	}
	mantissas := e.alpMantissas
	excIdx := e.alpExcIdx[:0]
	excBits := e.alpExcBits[:0]

	maxExc := (rows * alpMaxExcRatioNum) / alpMaxExcRatioDen
	var firstValidM int64
	firstValidSet := false
	var minM, maxM int64
	prevM := int64(0)
	nonExcCount := 0

	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			mantissas[i] = prevM
			continue
		}
		v := vals[i]
		m, ok := alpQuantize(v, bestE, bestF)
		if !ok {
			if len(excIdx) >= maxExc {
				e.alpExcIdx = excIdx[:0]
				e.alpExcBits = excBits[:0]
				return nil, false
			}
			excIdx = append(excIdx, uint32(i))
			excBits = append(excBits, math.Float64bits(v))
			mantissas[i] = prevM
			continue
		}
		if !firstValidSet {
			firstValidM = m
			minM = m
			maxM = m
			firstValidSet = true
		} else {
			if m < minM {
				minM = m
			}
			if m > maxM {
				maxM = m
			}
		}
		mantissas[i] = m
		prevM = m
		nonExcCount++
	}
	if nonExcCount == 0 {
		e.alpExcIdx = excIdx[:0]
		e.alpExcBits = excBits[:0]
		return nil, false
	}

	// Backfill leading NULL/exception slots before the first valid mantissa
	// so they don't inject a bogus 0 into the FOR/DeltaFOR range.
	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			mantissas[i] = firstValidM
			continue
		}
		if _, ok := alpQuantize(vals[i], bestE, bestF); !ok {
			mantissas[i] = firstValidM
			continue
		}
		break
	}

	// Compute FOR and DeltaFOR sizes over mantissas.
	forBW := bits.Len64(uint64(maxM) - uint64(minM))
	forPackedLen := packedByteLen(rows, forBW)

	d0 := int64(uint64(mantissas[1]) - uint64(mantissas[0]))
	minD, maxD := d0, d0
	prev := mantissas[1]
	for i := 2; i < rows; i++ {
		d := int64(uint64(mantissas[i]) - uint64(prev))
		if d < minD {
			minD = d
		} else if d > maxD {
			maxD = d
		}
		prev = mantissas[i]
	}
	deltaBW := bits.Len64(uint64(maxD) - uint64(minD))
	deltaPackedLen := packedByteLen(rows-1, deltaBW)

	mode := uint8(0)
	bw := forBW
	hdrLen := alpHeaderBaseLen
	packedLen := forPackedLen
	if 16+deltaPackedLen < forPackedLen {
		mode = 1
		bw = deltaBW
		hdrLen += 16 // base (m[0]) + minDelta
		packedLen = deltaPackedLen
	}

	excBytes := 4 + len(excIdx)*12
	totalSize := hdrLen + packedLen + excBytes
	if totalSize >= sizeLimit {
		e.alpExcIdx = excIdx[:0]
		e.alpExcBits = excBits[:0]
		return nil, false
	}

	buf := e.alpScratch[:0]
	if cap(buf) < totalSize {
		buf = make([]byte, 0, totalSize)
	}
	buf = append(buf, bestE, bestF, mode, uint8(bw))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(minM))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(maxM))
	var noneCol Column
	if mode == 0 {
		buf = packFORInt64(buf, &noneCol, mantissas, mantissas[0], minM, bw)
	} else {
		buf = binary.LittleEndian.AppendUint64(buf, uint64(mantissas[0]))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(minD))
		buf = packDeltaInt64(buf, &noneCol, mantissas, mantissas[0], minD, bw)
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(excIdx)))
	for _, idx := range excIdx {
		buf = binary.LittleEndian.AppendUint32(buf, idx)
	}
	for _, bitsVal := range excBits {
		buf = binary.LittleEndian.AppendUint64(buf, bitsVal)
	}

	e.alpExcIdx = excIdx
	e.alpExcBits = excBits
	e.alpScratch = buf
	return e.alpScratch, true
}

type alpMeta struct {
	exp      uint8
	fac      uint8
	mode     uint8
	bw       int
	minM     int64
	maxM     int64
	base     int64
	minDelta int64
	packed   []byte
	excCount int
	excIdx   []byte
	excBits  []byte
}

func parseALPMeta(data []byte, rows int) (alpMeta, error) {
	if rows <= 0 || len(data) < alpHeaderBaseLen+4 {
		return alpMeta{}, ErrCorruptStream
	}
	var m alpMeta
	m.exp = data[0]
	m.fac = data[1]
	m.mode = data[2]
	m.bw = int(data[3])
	if m.exp > alpMaxExp || m.fac > alpMaxExp || m.bw > 64 {
		return alpMeta{}, ErrCorruptStream
	}
	m.minM = int64(binary.LittleEndian.Uint64(data[4:12]))
	m.maxM = int64(binary.LittleEndian.Uint64(data[12:20]))
	if m.minM > m.maxM || m.minM < alpMinSafeMantissa || m.maxM > alpMaxSafeMantissa {
		return alpMeta{}, ErrCorruptStream
	}
	off := alpHeaderBaseLen
	var packedLen int
	switch m.mode {
	case 0: // FOR
		packedLen = packedByteLen(rows, m.bw)
	case 1: // DeltaFOR
		if len(data) < off+16+4 {
			return alpMeta{}, ErrCorruptStream
		}
		m.base = int64(binary.LittleEndian.Uint64(data[off : off+8]))
		m.minDelta = int64(binary.LittleEndian.Uint64(data[off+8 : off+16]))
		off += 16
		packedLen = packedByteLen(rows-1, m.bw)
	default:
		return alpMeta{}, ErrCorruptStream
	}
	if uint64(off)+uint64(packedLen)+4 > uint64(len(data)) {
		return alpMeta{}, ErrCorruptStream
	}
	m.packed = data[off : off+packedLen]
	off += packedLen

	excU32 := binary.LittleEndian.Uint32(data[off : off+4])
	off += 4
	if excU32 > uint32(rows) {
		return alpMeta{}, ErrCorruptStream
	}
	m.excCount = int(excU32)
	excTotalBytes := uint64(m.excCount) * 12
	if uint64(off)+excTotalBytes != uint64(len(data)) {
		return alpMeta{}, ErrCorruptStream
	}
	m.excIdx = data[off : off+m.excCount*4]
	m.excBits = data[off+m.excCount*4:]

	// Validate strictly ascending exception indices within [0, rows).
	for k := 0; k < m.excCount; k++ {
		idx := binary.LittleEndian.Uint32(m.excIdx[k*4 : k*4+4])
		if idx >= uint32(rows) {
			return alpMeta{}, ErrCorruptStream
		}
		if k > 0 {
			prev := binary.LittleEndian.Uint32(m.excIdx[(k-1)*4 : (k-1)*4+4])
			if idx <= prev {
				return alpMeta{}, ErrCorruptStream
			}
		}
	}
	return m, nil
}

func (m *alpMeta) unpackMantissas(dst []int64) {
	if m.mode == 0 {
		unpackFORInt64(dst, m.packed, m.minM, m.bw)
	} else {
		unpackDeltaInt64(dst, m.packed, m.base, m.minDelta, m.bw)
	}
}

func decodeALPColumn(batch *Batch, col *Column, rows int, data []byte) error {
	m, err := parseALPMeta(data, rows)
	if err != nil {
		return err
	}
	var mantissas []int64
	if batch != nil {
		if cap(batch.auxI64) < rows {
			batch.auxI64 = make([]int64, rows)
		} else {
			batch.auxI64 = batch.auxI64[:rows]
		}
		mantissas = batch.auxI64
	} else {
		mantissas = make([]int64, rows)
	}
	m.unpackMantissas(mantissas)

	col.resizeF64(rows)
	dst := col.F64
	scale := alpPow10[m.exp]
	fac := alpPow10[m.fac]
	for i := 0; i < rows; i++ {
		dst[i] = float64(mantissas[i]) * fac / scale
	}
	for k := 0; k < m.excCount; k++ {
		idx := binary.LittleEndian.Uint32(m.excIdx[k*4 : k*4+4])
		bitsVal := binary.LittleEndian.Uint64(m.excBits[k*8 : k*8+8])
		dst[idx] = math.Float64frombits(bitsVal)
	}
	return nil
}

func decodeALPRow(batch *Batch, col *Column, rows, rowIdx int, data []byte) error {
	m, err := parseALPMeta(data, rows)
	if err != nil {
		return err
	}
	// Binary search exception list first (O(log excCount)).
	lo, hi := 0, m.excCount
	target := uint32(rowIdx)
	for lo < hi {
		mid := lo + (hi-lo)/2
		idx := binary.LittleEndian.Uint32(m.excIdx[mid*4 : mid*4+4])
		if idx < target {
			lo = mid + 1
		} else if idx > target {
			hi = mid
		} else {
			bitsVal := binary.LittleEndian.Uint64(m.excBits[mid*8 : mid*8+8])
			col.resizeF64(1)
			col.F64[0] = math.Float64frombits(bitsVal)
			col.Rows = 1
			return nil
		}
	}

	col.resizeF64(1)
	if m.mode == 0 {
		u := unpackBitWidthAt(m.packed, rowIdx, m.bw)
		col.F64[0] = alpDequantize(int64(uint64(m.minM)+u), m.exp, m.fac)
		col.Rows = 1
		return nil
	}
	var mantissas []int64
	if batch != nil {
		if cap(batch.auxI64) < rows {
			batch.auxI64 = make([]int64, rows)
		} else {
			batch.auxI64 = batch.auxI64[:rows]
		}
		mantissas = batch.auxI64
	} else {
		mantissas = make([]int64, rows)
	}
	m.unpackMantissas(mantissas)
	col.F64[0] = alpDequantize(mantissas[rowIdx], m.exp, m.fac)
	col.Rows = 1
	return nil
}

// decodeALPSelectedRows decodes ONLY the strictly ascending row indices in sel
// from an EncALP payload into col (setting col.Rows = len(sel)).
// For mode 0 (FOR), each row is unpacked in O(1) bit extraction; for mode 1
// (DeltaFOR), a streaming integer prefix sum stops at sel[len(sel)-1] with
// zero full-column float64 conversions or allocations.
func decodeALPSelectedRows(col *Column, rows int, sel []uint32, nullData []byte, hasNulls bool, data []byte) error {
	m, err := parseALPMeta(data, rows)
	if err != nil {
		return err
	}
	n := len(sel)
	col.resizeF64(n)
	col.resizeNulls(n)
	clear(col.Nulls)
	col.hasNulls = false
	dst := col.F64
	if n == 0 {
		col.Rows = 0
		return nil
	}

	excCount := m.excCount
	excPos := 0
	nextExc := uint32(0)
	hasExc := false
	if excCount > 0 {
		nextExc = binary.LittleEndian.Uint32(m.excIdx[0:4])
		hasExc = true
	}
	scale := alpPow10[m.exp]
	fac := alpPow10[m.fac]

	if m.mode == 0 {
		for i, rU32 := range sel {
			r := int(rU32)
			if r >= rows {
				return ErrBoundsExceeded
			}
			if hasNulls {
				w := binary.LittleEndian.Uint64(nullData[(r>>6)*8 : (r>>6)*8+8])
				if (w>>uint(r&63))&1 != 0 {
					col.Nulls[i>>6] |= uint64(1) << uint(i&63)
					col.hasNulls = true
					dst[i] = 0
					continue
				}
			}
			if hasExc {
				// Use two-pointer advance when excPos is close; binary search skips large gaps.
				for excPos < excCount && nextExc < rU32 {
					excPos++
					if excPos < excCount {
						nextExc = binary.LittleEndian.Uint32(m.excIdx[excPos*4 : excPos*4+4])
					}
				}
				if excPos < excCount && nextExc == rU32 {
					bitsVal := binary.LittleEndian.Uint64(m.excBits[excPos*8 : excPos*8+8])
					dst[i] = math.Float64frombits(bitsVal)
					excPos++
					if excPos < excCount {
						nextExc = binary.LittleEndian.Uint32(m.excIdx[excPos*4 : excPos*4+4])
					}
					continue
				}
			}
			u := unpackBitWidthAt(m.packed, r, m.bw)
			dst[i] = float64(int64(uint64(m.minM)+u)) * fac / scale
		}
		col.Rows = n
		return nil
	}

	// mode == 1 (DeltaFOR): stream integer prefix sum up to sel[n-1], converting
	// ONLY selected non-null, non-exception mantissas to float64.
	curRow := 0
	curM := m.base
	bw := m.bw
	minDelta := uint64(m.minDelta)
	packed := m.packed
	for i, rU32 := range sel {
		r := int(rU32)
		if r >= rows {
			return ErrBoundsExceeded
		}
		if r < curRow {
			return ErrBoundsExceeded
		}
		for curRow < r {
			u := unpackBitWidthAt(packed, curRow, bw)
			curM = int64(uint64(curM) + minDelta + u)
			curRow++
		}
		if hasNulls {
			w := binary.LittleEndian.Uint64(nullData[(r>>6)*8 : (r>>6)*8+8])
			if (w>>uint(r&63))&1 != 0 {
				col.Nulls[i>>6] |= uint64(1) << uint(i&63)
				col.hasNulls = true
				dst[i] = 0
				continue
			}
		}
		if hasExc {
			for excPos < excCount && nextExc < rU32 {
				excPos++
				if excPos < excCount {
					nextExc = binary.LittleEndian.Uint32(m.excIdx[excPos*4 : excPos*4+4])
				}
			}
			if excPos < excCount && nextExc == rU32 {
				bitsVal := binary.LittleEndian.Uint64(m.excBits[excPos*8 : excPos*8+8])
				dst[i] = math.Float64frombits(bitsVal)
				excPos++
				if excPos < excCount {
					nextExc = binary.LittleEndian.Uint32(m.excIdx[excPos*4 : excPos*4+4])
				}
				continue
			}
		}
		dst[i] = float64(curM) * fac / scale
	}
	col.Rows = n
	return nil
}
