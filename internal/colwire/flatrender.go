package colwire

import (
	"github.com/thesyncim/vibekit/fastconv"
	"slices"

	"github.com/thesyncim/vibedb/query"
)

type flatStep struct {
	mode    uint8
	fragLen uint8
	frag    [32]byte
	view    *View
	// For renderPlain, tracks previous string's end offset in view.strs.data.
	prevEnd int
}

func maxStringEndLen(ends []int64) int64 {
	maxLen := int64(0)
	prev := int64(0)
	for _, e := range ends {
		if l := e + 1 - prev; l > maxLen {
			maxLen = l
		}
		prev = e
	}
	return maxLen
}

func compileFlatSteps(j *JSONColumn, n int, stepBuf []flatStep, tail *[32]byte, plainRowMax bool) (nsteps, tailLen int, staticBytes, varBytes int64, ok bool) {
	if n == 0 || j.n != n || j.text.n != 0 || len(j.used) != 1 {
		return 0, 0, 0, 0, false
	}
	var pendingBuf [64]byte
	pending := pendingBuf[:0]

	emitStep := func(mode uint8, col *View, varAdd int64) bool {
		if len(pending) > 32 || nsteps >= len(stepBuf) {
			return false
		}
		st := &stepBuf[nsteps]
		st.mode = mode
		st.fragLen = uint8(len(pending))
		copy(st.frag[:], pending)
		st.view = col
		st.prevEnd = 0
		nsteps++
		staticBytes += int64(len(pending))
		pending = pending[:0]
		varBytes += varAdd
		return true
	}

	var flatten func(jc *JSONColumn, depth int) bool
	flatten = func(jc *JSONColumn, depth int) bool {
		if depth >= maxShredDepth || jc.n != n || jc.text.n != 0 || len(jc.used) != 1 {
			return false
		}
		for _, id := range jc.ids[:n] {
			if id != 2 {
				return false
			}
		}
		s := &jc.shapes[jc.used[0]]
		if len(s.keys) == 0 {
			pending = append(pending, '{', '}')
			return true
		}
		at := int32(0)
		for i, end := range s.ends {
			frag := s.frags[at:end]
			at = end
			col := &jc.cols[s.cols[i]]
			if col.rows != n {
				return false
			}
			pending = append(pending, frag...)
			switch col.render {
			case renderJSON:
				if !flatten(col.json, depth+1) {
					return false
				}
			case renderBool:
				if !emitStep(renderBool, col, flatVarBytes(5, n, plainRowMax)) {
					return false
				}
			case renderInt:
				if !emitStep(renderInt, col, flatVarBytes(20, n, plainRowMax)) {
					return false
				}
			case renderDecimal:
				if !emitStep(renderDecimal, col, flatVarBytes(42, n, plainRowMax)) {
					return false
				}
			case renderFixed:
				if !emitStep(renderFixed, col, flatVarBytes(int64(col.strs.stride+1), n, plainRowMax)) {
					return false
				}
			case renderDict:
				if !emitStep(renderDict, col, flatVarBytes(maxStringEndLen(col.strs.ends), n, plainRowMax)) {
					return false
				}
			case renderPlain:
				add := maxStringEndLen(col.strs.ends)
				if !plainRowMax {
					add = int64(len(col.strs.data)) + int64(n)
				}
				if !emitStep(renderPlain, col, add) {
					return false
				}
			default:
				return false
			}
		}
		pending = append(pending, '}')
		return true
	}

	if !flatten(j, 0) || nsteps == 0 || len(pending) > 32 {
		return 0, 0, 0, 0, false
	}
	tailLen = len(pending)
	copy(tail[:], pending)
	staticBytes += int64(tailLen)
	return nsteps, tailLen, staticBytes, varBytes, true
}

func flatVarBytes(perRow int64, n int, plainRowMax bool) int64 {
	if plainRowMax {
		return perRow
	}
	return int64(n) * perRow
}

func renderFlatValue(dst []byte, mode uint8, v *View, idx, plainStart int) int {
	switch mode {
	case renderBool:
		if v.bools[idx] != 0 {
			*(*[4]byte)(dst[:4]) = [4]byte{'t', 'r', 'u', 'e'}
			return 4
		}
		*(*[5]byte)(dst[:5]) = [5]byte{'f', 'a', 'l', 's', 'e'}
		return 5
	case renderInt:
		return putInt(dst, v.ints[idx])
	case renderDecimal:
		return putDecimal(dst, v.mantissas[idx], int(v.scales[idx]))
	case renderFixed:
		stride := v.strs.stride
		s := idx * stride
		w := stride + 1
		if w <= 32 && s+32 <= len(v.strs.data) {
			*(*[32]byte)(dst[:32]) = *(*[32]byte)(v.strs.data[s:])
		} else if w <= 64 && s+64 <= len(v.strs.data) {
			*(*[64]byte)(dst[:64]) = *(*[64]byte)(v.strs.data[s:])
		} else {
			copy(dst, v.strs.data[s:s+w])
		}
		return w
	case renderDict:
		code := int(v.strs.codes[idx])
		s := 0
		if code > 0 {
			s = int(v.strs.ends[code-1])
		}
		return copySrcFast(dst, v.strs.data, s, int(v.strs.ends[code])+1)
	case renderPlain:
		return copySrcFast(dst, v.strs.data, plainStart, int(v.strs.ends[idx])+1)
	}
	return 0
}

func renderFlatRow(buf []byte, steps []flatStep, tail *[32]byte, tailLen, i int) int {
	pos := 0
	for k := range steps {
		st := &steps[k]
		*(*[32]byte)(buf[pos : pos+32]) = st.frag
		pos += int(st.fragLen)
		v := st.view
		switch st.mode {
		case renderBool:
			if v.bools[i] != 0 {
				*(*[4]byte)(buf[pos : pos+4]) = [4]byte{'t', 'r', 'u', 'e'}
				pos += 4
			} else {
				*(*[5]byte)(buf[pos : pos+5]) = [5]byte{'f', 'a', 'l', 's', 'e'}
				pos += 5
			}
		case renderInt:
			pos += putInt(buf[pos:], v.ints[i])
		case renderDecimal:
			pos += putDecimal(buf[pos:], v.mantissas[i], int(v.scales[i]))
		case renderFixed:
			stride := v.strs.stride
			s := i * stride
			w := stride + 1
			if w <= 32 && s+32 <= len(v.strs.data) {
				*(*[32]byte)(buf[pos : pos+32]) = *(*[32]byte)(v.strs.data[s:])
			} else if w <= 64 && s+64 <= len(v.strs.data) {
				*(*[64]byte)(buf[pos : pos+64]) = *(*[64]byte)(v.strs.data[s:])
			} else {
				copy(buf[pos:], v.strs.data[s:s+w])
			}
			pos += w
		case renderDict:
			code := int(v.strs.codes[i])
			s := 0
			if code > 0 {
				s = int(v.strs.ends[code-1])
			}
			pos += copySrcFast(buf[pos:], v.strs.data, s, int(v.strs.ends[code])+1)
		case renderPlain:
			e := int(v.strs.ends[i])
			pos += copySrcFast(buf[pos:], v.strs.data, st.prevEnd, e+1)
			st.prevEnd = e
		}
	}
	*(*[32]byte)(buf[pos : pos+32]) = *tail
	return pos + tailLen
}

// flatRender renders a column of JSON objects that all share one shape
// (including nested single-shape objects) into a single pre-sized buffer.
// It returns false if the column has multiple shapes, arrays, nulls, mixed
// kinds, or could exceed limit.
func (d *Decoder) flatRender(j *JSONColumn, out []query.Cell, limit int) bool {
	n := len(out)
	var stepBuf [16]flatStep
	var tail [32]byte
	nsteps, tailLen, staticBytes, varBytes, ok := compileFlatSteps(j, n, stepBuf[:], &tail, false)
	if !ok {
		return false
	}
	steps := stepBuf[:nsteps]
	// Extra 64 bytes slack allows safe inline fixed-width word copies at buf end.
	maxTotal := staticBytes*int64(n) + varBytes
	if maxTotal < 0 || maxTotal > int64(limit-len(d.text)) || maxTotal > int64(maxInt-64) {
		return false
	}
	base := len(d.text)
	alloc := int(maxTotal) + 64
	d.text = slices.Grow(d.text, alloc)
	buf := d.text[base : base+alloc]
	pos := 0
	for i := range n {
		start := pos
		pos += renderFlatRow(buf[pos:], steps, &tail, tailLen, i)
		out[i] = query.JSONValueCell(buf[start:pos:pos])
	}
	d.text = d.text[:base+pos]
	d.spent += pos
	return true
}

// copySrcFast copies src[s:e] into dst (which has >= e-s+64 bytes free).
func copySrcFast(dst, src []byte, s, e int) int {
	n := e - s
	if n <= 16 && s+16 <= len(src) {
		*(*[16]byte)(dst[:16]) = *(*[16]byte)(src[s:])
		return n
	}
	if n <= 32 && s+32 <= len(src) {
		*(*[32]byte)(dst[:32]) = *(*[32]byte)(src[s:])
		return n
	}
	if n <= 64 && s+64 <= len(src) {
		*(*[64]byte)(dst[:64]) = *(*[64]byte)(src[s:])
		return n
	}
	return copy(dst, src[s:e])
}

func putInt(dst []byte, v int64) int {
	off := 0
	u := uint64(v)
	if v < 0 {
		dst[0] = '-'
		off = 1
		u = -u
	}
	if u < 10000 {
		if u < 10 {
			dst[off] = byte('0' + u)
			return off + 1
		}
		if u < 100 {
			p := u * 2
			dst[off], dst[off+1] = fastconv.DigitPairs[p], fastconv.DigitPairs[p+1]
			return off + 2
		}
		if u < 1000 {
			h, r := u/100, u%100*2
			dst[off] = byte('0' + h)
			dst[off+1], dst[off+2] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			return off + 3
		}
		hi, lo := u/100*2, u%100*2
		dst[off], dst[off+1] = fastconv.DigitPairs[hi], fastconv.DigitPairs[hi+1]
		dst[off+2], dst[off+3] = fastconv.DigitPairs[lo], fastconv.DigitPairs[lo+1]
		return off + 4
	}
	return off + putDigits(dst[off:], u, decimalDigits(u))
}

func putDecimal(dst []byte, m int64, scale int) int {
	off := 0
	u := uint64(m)
	if m < 0 {
		dst[0] = '-'
		off = 1
		u = -u
	}
	switch scale {
	case 2:
		whole, frac := u/100, u%100
		if whole < 1000 {
			if whole < 10 {
				dst[off] = byte('0' + whole)
				off++
			} else if whole < 100 {
				p := whole * 2
				dst[off], dst[off+1] = fastconv.DigitPairs[p], fastconv.DigitPairs[p+1]
				off += 2
			} else {
				h, r := whole/100, whole%100*2
				dst[off] = byte('0' + h)
				dst[off+1], dst[off+2] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
				off += 3
			}
		} else {
			n := decimalDigits(whole)
			putDigits(dst[off:], whole, n)
			off += n
		}
		p := frac * 2
		dst[off], dst[off+1], dst[off+2] = '.', fastconv.DigitPairs[p], fastconv.DigitPairs[p+1]
		return off + 3
	case 4:
		whole, frac := u/10000, u%10000
		if whole < 100 {
			if whole < 10 {
				dst[off] = byte('0' + whole)
				off++
			} else {
				p := whole * 2
				dst[off], dst[off+1] = fastconv.DigitPairs[p], fastconv.DigitPairs[p+1]
				off += 2
			}
		} else {
			n := decimalDigits(whole)
			putDigits(dst[off:], whole, n)
			off += n
		}
		hi, lo := frac/100*2, frac%100*2
		dst[off] = '.'
		dst[off+1], dst[off+2] = fastconv.DigitPairs[hi], fastconv.DigitPairs[hi+1]
		dst[off+3], dst[off+4] = fastconv.DigitPairs[lo], fastconv.DigitPairs[lo+1]
		return off + 5
	}
	unit := pow10u64[min(scale, len(pow10u64)-1)]
	whole := u / unit
	n := decimalDigits(whole)
	putDigits(dst[off:], whole, n)
	off += n
	dst[off] = '.'
	off++
	return off + putDigits(dst[off:], u-whole*unit, scale)
}

func putDigits(dst []byte, u uint64, n int) int {
	to := dst[:n]
	for len(to) >= 2 {
		pair := u % 100 * 2
		u /= 100
		to[len(to)-2], to[len(to)-1] = fastconv.DigitPairs[pair], fastconv.DigitPairs[pair+1]
		to = to[:len(to)-2]
	}
	if len(to) != 0 {
		to[0] = byte('0' + u%10)
	}
	return n
}
