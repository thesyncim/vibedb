package replication

import (
	"encoding/binary"
	"math/bits"
	"slices"
)

// encodeUint64Stream chooses the smallest encoding among Const, Delta+FOR,
// direct FOR, RLE, and Raw in O(n) with 0 heap allocations warm.
func encodeUint64Stream(dst []byte, vals []uint64, signedHint bool, scratch *VCRScratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	// Fast check: all equal -> Const (9 bytes total!).
	first := vals[0]
	allSame := true
	uMin, uMax := first, first
	sMin, sMax := int64(first), int64(first)
	runs := 1
	prev := first

	var minDelta, maxDelta int64
	if n > 1 {
		d0 := int64(vals[1] - first)
		minDelta, maxDelta = d0, d0
	}
	for i := 1; i < n; i++ {
		v := vals[i]
		if v != prev {
			allSame = false
			runs++
		}
		if v < uMin {
			uMin = v
		}
		if v > uMax {
			uMax = v
		}
		sv := int64(v)
		if sv < sMin {
			sMin = sv
		}
		if sv > sMax {
			sMax = sv
		}
		d := int64(v - prev)
		if d < minDelta {
			minDelta = d
		}
		if d > maxDelta {
			maxDelta = d
		}
		prev = v
	}

	if allSame {
		dst = append(dst, vcrIntEncConst)
		return binary.LittleEndian.AppendUint64(dst, first)
	}

	rawSize := 1 + n*8

	// Compute FOR range (use signed min when signedHint helps negative spans).
	forBase := uMin
	forRange := uMax - uMin
	if signedHint {
		sRange := uint64(sMax) - uint64(sMin)
		if sRange < forRange {
			forBase = uint64(sMin)
			forRange = sRange
		}
	}
	forWidth := bitWidth64(forRange)
	forSize := 1 + 8 + 1 + packedBytes(n, forWidth)

	// Compute Delta+FOR range (wrapping int64 delta handles MinInt64..MaxInt64 losslessly).
	deltaBase := uint64(minDelta)
	deltaRange := uint64(maxDelta) - uint64(minDelta)
	deltaWidth := bitWidth64(deltaRange)
	deltaSize := 1 + 8 + 8 + 1 + packedBytes(n-1, deltaWidth)

	// Compute RLE size: mode(1) + runCount(4) + runs * (val(8) + len(4)).
	rleSize := 1 + 4 + runs*12

	// Select smallest candidate.
	bestMode := vcrIntEncRaw
	bestSize := rawSize
	if deltaSize < bestSize {
		bestMode = vcrIntEncDeltaFOR
		bestSize = deltaSize
	}
	if forSize < bestSize {
		bestMode = vcrIntEncFOR
		bestSize = forSize
	}
	if rleSize < bestSize {
		bestMode = vcrIntEncRLE
	}

	switch bestMode {
	case vcrIntEncDeltaFOR:
		dst = append(dst, vcrIntEncDeltaFOR)
		dst = binary.LittleEndian.AppendUint64(dst, first)
		dst = binary.LittleEndian.AppendUint64(dst, deltaBase)
		dst = append(dst, uint8(deltaWidth))
		if deltaWidth == 0 {
			return dst
		}
		pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
		for i := 1; i < n; i++ {
			pack[i-1] = (vals[i] - vals[i-1]) - deltaBase
		}
		scratch.packBuf = pack
		return appendBitpacked(dst, pack, deltaWidth)

	case vcrIntEncFOR:
		dst = append(dst, vcrIntEncFOR)
		dst = binary.LittleEndian.AppendUint64(dst, forBase)
		dst = append(dst, uint8(forWidth))
		if forWidth == 0 {
			return dst
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		for i := range n {
			pack[i] = vals[i] - forBase
		}
		scratch.packBuf = pack
		return appendBitpacked(dst, pack, forWidth)

	case vcrIntEncRLE:
		dst = append(dst, vcrIntEncRLE)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		cur := vals[0]
		cnt := uint32(1)
		for i := 1; i < n; i++ {
			if vals[i] == cur {
				cnt++
				continue
			}
			dst = binary.LittleEndian.AppendUint64(dst, cur)
			dst = binary.LittleEndian.AppendUint32(dst, cnt)
			cur = vals[i]
			cnt = 1
		}
		dst = binary.LittleEndian.AppendUint64(dst, cur)
		return binary.LittleEndian.AppendUint32(dst, cnt)

	default:
		dst = append(dst, vcrIntEncRaw)
		start := len(dst)
		dst = extendZeroed(dst, n*8)
		buf := dst[start:]
		for i := range n {
			binary.LittleEndian.PutUint64(buf[i*8:], vals[i])
		}
		return dst
	}
}

func decodeUint64Stream(dst []uint64, src []byte, _ bool, scratch *VCRScratch) error {
	n := len(dst)
	if n == 0 {
		if len(src) != 0 {
			return ErrVCR1Corrupt
		}
		return nil
	}
	if len(src) < 1 {
		return ErrVCR1Corrupt
	}
	mode := src[0]
	body := src[1:]
	switch mode {
	case vcrIntEncConst:
		if len(body) != 8 {
			return ErrVCR1Corrupt
		}
		fillUint64(dst, binary.LittleEndian.Uint64(body))
		return nil

	case vcrIntEncDeltaFOR:
		if len(body) < 17 {
			return ErrVCR1Corrupt
		}
		first := binary.LittleEndian.Uint64(body[0:8])
		base := binary.LittleEndian.Uint64(body[8:16])
		width := int(body[16])
		if width > 64 {
			return ErrVCR1Corrupt
		}
		packed := body[17:]
		dst[0] = first
		if width == 0 {
			if len(packed) != 0 {
				return ErrVCR1Corrupt
			}
			cur := first
			for i := 1; i < n; i++ {
				cur += base
				dst[i] = cur
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
		if err := unpackBitpacked(pack, packed, width); err != nil {
			return err
		}
		scratch.packBuf = pack
		cur := first
		for i := 1; i < n; i++ {
			cur += base + pack[i-1]
			dst[i] = cur
		}
		return nil

	case vcrIntEncFOR:
		if len(body) < 9 {
			return ErrVCR1Corrupt
		}
		base := binary.LittleEndian.Uint64(body[0:8])
		width := int(body[8])
		if width > 64 {
			return ErrVCR1Corrupt
		}
		packed := body[9:]
		if width == 0 {
			if len(packed) != 0 {
				return ErrVCR1Corrupt
			}
			fillUint64(dst, base)
			return nil
		}
		if err := unpackBitpacked(dst, packed, width); err != nil {
			return err
		}
		for i := range n {
			dst[i] += base
		}
		return nil

	case vcrIntEncRLE:
		if len(body) < 4 {
			return ErrVCR1Corrupt
		}
		runCount := binary.LittleEndian.Uint32(body[0:4])
		if uint64(runCount) > uint64(n) || uint64(len(body)-4) != uint64(runCount)*12 {
			return ErrVCR1Corrupt
		}
		pos := 4
		out := 0
		for range runCount {
			val := binary.LittleEndian.Uint64(body[pos : pos+8])
			cnt := binary.LittleEndian.Uint32(body[pos+8 : pos+12])
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) {
				return ErrVCR1Corrupt
			}
			end := out + int(cnt)
			fillUint64(dst[out:end], val)
			out = end
			pos += 12
		}
		if out != n {
			return ErrVCR1Corrupt
		}
		return nil

	case vcrIntEncRaw:
		if uint64(len(body)) != uint64(n)*8 {
			return ErrVCR1Corrupt
		}
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(body[i*8:])
		}
		return nil

	default:
		return ErrVCR1Corrupt
	}
}

func fillUint64(dst []uint64, v uint64) {
	for i := range dst {
		dst[i] = v
	}
}

func bitWidth64(maxVal uint64) int { return bits.Len64(maxVal) }

func packedBytes(n, width int) int {
	if n <= 0 || width <= 0 {
		return 0
	}
	return int((uint64(n)*uint64(width) + 7) >> 3)
}

// appendBitpacked writes n values using width bits each (LSB-first) with fast
// byte-aligned loops for 8/16/32/64-bit widths. Zero unsafe.
func appendBitpacked(dst []byte, vals []uint64, width int) []byte {
	n := len(vals)
	if n == 0 || width == 0 {
		return dst
	}
	totalBytes := packedBytes(n, width)
	start := len(dst)
	dst = extendZeroed(dst, totalBytes)
	buf := dst[start:]
	switch width {
	case 8:
		for i := range n {
			buf[i] = byte(vals[i])
		}
	case 16:
		for i := range n {
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(vals[i]))
		}
	case 32:
		for i := range n {
			binary.LittleEndian.PutUint32(buf[i*4:], uint32(vals[i]))
		}
	case 64:
		for i := range n {
			binary.LittleEndian.PutUint64(buf[i*8:], vals[i])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		var acc uint64
		accBits := 0
		pos := 0
		for i := range n {
			v := vals[i] & mask
			rem := 64 - accBits
			acc |= v << uint(accBits)
			if width > rem {
				binary.LittleEndian.PutUint64(buf[pos:], acc)
				pos += 8
				acc = v >> uint(rem)
				accBits = width - rem
			} else {
				accBits += width
				for accBits >= 8 {
					buf[pos] = byte(acc)
					pos++
					acc >>= 8
					accBits -= 8
				}
			}
		}
		for accBits > 0 {
			buf[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	return dst
}

// unpackBitpacked reads n values packed at width bits each (LSB-first) and
// rejects truncated buffers, extra bytes, or non-zero unused tail bits.
func unpackBitpacked(dst []uint64, src []byte, width int) error {
	n := len(dst)
	if width <= 0 || width > 64 {
		return ErrVCR1Corrupt
	}
	wantBytes := uint64(packedBytes(n, width))
	if uint64(len(src)) != wantBytes {
		return ErrVCR1Corrupt
	}
	if n == 0 {
		return nil
	}
	switch width {
	case 8:
		for i := range n {
			dst[i] = uint64(src[i])
		}
	case 16:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint16(src[i*2:]))
		}
	case 32:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint32(src[i*4:]))
		}
	case 64:
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		var acc uint64
		accBits := 0
		pos := 0
		for i := range n {
			if accBits < width {
				for accBits <= 56 && pos < len(src) {
					acc |= uint64(src[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
			if accBits < width {
				// Boundary split across 9th byte (only possible when width > 56).
				val := acc
				have := accBits
				acc = 0
				accBits = 0
				for have < width {
					if pos >= len(src) {
						return ErrVCR1Corrupt
					}
					b := uint64(src[pos])
					pos++
					need := width - have
					if need >= 8 {
						val |= b << uint(have)
						have += 8
					} else {
						val |= (b & ((1 << uint(need)) - 1)) << uint(have)
						acc = b >> uint(need)
						accBits = 8 - need
						have = width
					}
				}
				dst[i] = val
				continue
			}
			dst[i] = acc & mask
			acc >>= uint(width)
			accBits -= width
		}
		if pos != len(src) || acc != 0 {
			return ErrVCR1Corrupt
		}
	}
	return nil
}
