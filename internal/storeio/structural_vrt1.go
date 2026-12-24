package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
)

const (
	vrt1PlaneConst  uint8 = 0
	vrt1PlaneLinear uint8 = 1
	vrt1PlaneRLE    uint8 = 2
	vrt1PlaneRaw    uint8 = 3
	vrt1PlaneDict16 uint8 = 4

	vrt1FlagHasTail  uint8 = 1 << 0
	vrt1FlagTailFSST uint8 = 1 << 1
)

// structuralVRT1Meta holds parsed, validated metadata for O(1) random-access
// row decoding over a StructuralVRT1 byte-transposed binary tuple column.
type structuralVRT1Meta struct {
	flags    uint8
	minLen   int
	descOff  int // offset into body of planeKind[0..minLen-1]
	dataOff  int // offset into body of plane payloads
	tailOff  int // offset into body of tail section (valid when hasTail)
	tailFSST bool
	tailRaw  rawOffsetIndex
	tailData []byte
	fsst     fsstDecoder
	// planeOffsets maps byte plane j -> byte offset within body.
	// Populated lazily or inline (capped by max fixed prefix width).
	planeOffsets [256]uint32
	extraOffsets []uint32
}

func (m *structuralVRT1Meta) planeOffset(j int) int {
	if j < len(m.planeOffsets) {
		return int(m.planeOffsets[j])
	}
	return int(m.extraOffsets[j-len(m.planeOffsets)])
}

func (m *structuralVRT1Meta) setPlaneOffset(j int, off uint32) {
	if j < len(m.planeOffsets) {
		m.planeOffsets[j] = off
		return
	}
	m.extraOffsets[j-len(m.planeOffsets)] = off
}

func vrt1DictBits(k int) int {
	switch {
	case k <= 2:
		return 1
	case k <= 4:
		return 2
	default:
		return 4
	}
}

func vrt1DictPackedBytes(rows, bits int) int {
	return (rows*bits + 7) >> 3
}

// isVRT1Rows reports whether every row in rows starts with the VRT1 magic and
// shares a valid non-empty binary tuple header.
func isVRT1Rows(rows [][]byte) bool {
	if len(rows) < 4 || len(rows[0]) < vrt1TupleHeaderBytes {
		return false
	}
	hdr0 := rows[0][:vrt1TupleHeaderBytes]
	if hdr0[0] != 'V' || hdr0[1] != 'R' || hdr0[2] != 'T' || hdr0[3] != '1' || hdr0[4] != 1 {
		return false
	}
	for i := 1; i < len(rows); i++ {
		r := rows[i]
		if len(r) < vrt1TupleHeaderBytes || !bytes.Equal(r[:vrt1TupleHeaderBytes], hdr0) {
			return false
		}
	}
	return true
}

// tryEncodeStructuralVRT1 compresses a stream of VRT1 binary tuples using
// byte-plane transposition (const / linear-step / dict16-bitpack / RLE / raw)
// over the shared fixed prefix length and FSST (or raw) over any variable-length
// tail. Returns (encoding, true) only when strictly smaller than limit.
func (s *compactStreamScratch) tryEncodeStructuralVRT1(values [][]byte, limit int) (compactStreamEncoding, bool) {
	if !isVRT1Rows(values) {
		return compactStreamEncoding{}, false
	}
	n := len(values)
	if n > structuralMaxRows || limit <= compactStreamHeader+structuralHdrLen+4 {
		return compactStreamEncoding{}, false
	}
	minLen := len(values[0])
	maxLen := minLen
	for i := 1; i < n; i++ {
		l := len(values[i])
		if l < minLen {
			minLen = l
		}
		if l > maxLen {
			maxLen = l
		}
	}
	if minLen > math.MaxUint16 {
		return compactStreamEncoding{}, false
	}
	hasTail := maxLen > minLen
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	sc := s.structural
	dst := s.structuralBuf[:0]
	dst = append(dst, structuralMagic0, structuralMagic1, structuralVersion, byte(StructuralVRT1))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	flagsPos := len(dst)
	flags := uint8(0)
	if hasTail {
		flags |= vrt1FlagHasTail
	}
	dst = append(dst, flags)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(minLen))

	descPos := len(dst)
	dst = slices.Grow(dst, minLen)[:descPos+minLen]
	maxPayload := limit - compactStreamHeader

	// Reuse sc.rawBuf as column-plane scratch.
	sc.rawBuf = slices.Grow(sc.rawBuf[:0], n)[:n]
	col := sc.rawBuf

	for j := range minLen {
		allConst := true
		b0 := values[0][j]
		for i := 1; i < n; i++ {
			b := values[i][j]
			col[i] = b
			if b != b0 {
				allConst = false
			}
		}
		col[0] = b0
		if allConst {
			dst[descPos+j] = vrt1PlaneConst
			dst = append(dst, b0)
			if len(dst) >= maxPayload {
				return compactStreamEncoding{}, false
			}
			continue
		}

		// Check linear arithmetic progression mod 256: col[i] == b0 + byte(i)*step.
		step := col[1] - b0
		isLinear := true
		for i := 2; i < n; i++ {
			if col[i] != b0+byte(i)*step {
				isLinear = false
				break
			}
		}
		if isLinear {
			dst[descPos+j] = vrt1PlaneLinear
			dst = append(dst, b0, step)
			if len(dst) >= maxPayload {
				return compactStreamEncoding{}, false
			}
			continue
		}

		// Check small byte dictionary (2..16 distinct values -> 1/2/4-bit pack).
		var dict [16]byte
		dictLen := 0
		smallDict := true
		for i := range n {
			b := col[i]
			found := false
			for d := range dictLen {
				if dict[d] == b {
					found = true
					break
				}
			}
			if !found {
				if dictLen == 16 {
					smallDict = false
					break
				}
				dict[dictLen] = b
				dictLen++
			}
		}
		bestKind := vrt1PlaneRaw
		bestCost := n
		var rleRuns int
		if smallDict && dictLen >= 2 {
			bits := vrt1DictBits(dictLen)
			cost := 1 + dictLen + vrt1DictPackedBytes(n, bits)
			if cost < bestCost {
				bestCost = cost
				bestKind = vrt1PlaneDict16
			}
		}
		// Check byte RLE (max run length 255 per entry).
		rleRuns = 1
		cur := col[0]
		curLen := 1
		for i := 1; i < n; i++ {
			if col[i] == cur && curLen < 255 {
				curLen++
			} else {
				rleRuns++
				cur = col[i]
				curLen = 1
			}
		}
		if rleRuns <= math.MaxUint16 {
			if cost := 2 + rleRuns*2; cost < bestCost {
				bestCost = cost
				bestKind = vrt1PlaneRLE
			}
		}

		dst[descPos+j] = bestKind
		switch bestKind {
		case vrt1PlaneDict16:
			bits := vrt1DictBits(dictLen)
			packedLen := vrt1DictPackedBytes(n, bits)
			dst = append(dst, byte(dictLen))
			dst = append(dst, dict[:dictLen]...)
			pStart := len(dst)
			dst = slices.Grow(dst, packedLen)[:pStart+packedLen]
			clear(dst[pStart : pStart+packedLen])
			mask := byte((1 << bits) - 1)
			perByte := 8 / bits
			for i := range n {
				b := col[i]
				var code byte
				for d := range dictLen {
					if dict[d] == b {
						code = byte(d)
						break
					}
				}
				byteIdx := i / perByte
				shift := uint((i % perByte) * bits)
				dst[pStart+byteIdx] |= (code & mask) << shift
			}
		case vrt1PlaneRLE:
			dst = binary.LittleEndian.AppendUint16(dst, uint16(rleRuns))
			cur = col[0]
			curLen = 1
			for i := 1; i < n; i++ {
				if col[i] == cur && curLen < 255 {
					curLen++
				} else {
					dst = append(dst, cur, byte(curLen))
					cur = col[i]
					curLen = 1
				}
			}
			dst = append(dst, cur, byte(curLen))
		default:
			dst = append(dst, col...)
		}
		if len(dst) >= maxPayload {
			return compactStreamEncoding{}, false
		}
	}

	if hasTail {
		s.structuralRows = slices.Grow(s.structuralRows[:0], n)[:n]
		tailRows := s.structuralRows
		rawTailTotal := 0
		for i := range n {
			tailRows[i] = values[i][minLen:]
			rawTailTotal += len(tailRows[i])
		}
		tailStart := len(dst)
		// Try FSST on variable tails if total tail bytes warrant a symbol table.
		usedFSST := false
		if rawTailTotal >= 64 && !s.skipFSST {
			sc.fsst.sample = buildFSSTSampleInto(sc.fsst.sample[:0], tailRows)
			tbl := trainFSSTInto(sc.fsst.sample, &sc.fsst)
			if tbl.count > 0 {
				cand := sc.candBuf[:0]
				cand = append(cand, byte(tbl.count))
				cand = append(cand, tbl.lens[:tbl.count]...)
				var symBuf [8]byte
				for code := range tbl.count {
					binary.LittleEndian.PutUint64(symBuf[:], tbl.vals[code])
					cand = append(cand, symBuf[:tbl.lens[code]]...)
				}
				encData := sc.fsst.compBuf[:0]
				sc.fsst.compLens = slices.Grow(sc.fsst.compLens[:0], n)[:n]
				for i := range n {
					before := len(encData)
					encData = tbl.encodeRow(encData, tailRows[i])
					sc.fsst.compLens[i] = len(encData) - before
				}
				sc.fsst.compBuf = encData
				cand = encodeRawOffsetsFromLens(cand, sc.fsst.compLens)
				cand = append(cand, encData...)
				sc.candBuf = cand
				// Compare against raw offset-indexed tail.
				rawCost := vrt1OffsetIndexBytes(n, rawTailTotal) + rawTailTotal
				if len(cand) < rawCost && tailStart+len(cand) < maxPayload {
					dst = append(dst, cand...)
					flags |= vrt1FlagTailFSST
					dst[flagsPos] = flags
					usedFSST = true
				}
			}
		}
		if !usedFSST {
			dst = encodeRawOffsets(dst, tailRows)
			for i := range n {
				dst = append(dst, tailRows[i]...)
			}
		}
	}

	if len(dst) >= maxPayload || len(dst) > int(^uint16(0)) {
		return compactStreamEncoding{}, false
	}
	s.structuralBuf = dst
	return compactStreamEncoding{
		kind:  compactStreamStructural,
		count: n,
		data:  dst,
	}, true
}

func vrt1OffsetIndexBytes(n, _ int) int {
	blocks := (n + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
	return 1 + blocks*4 + n
}

func parseVRT1Offsets(body []byte, n int) (idx rawOffsetIndex, rest []byte, err error) {
	if len(body) < 1 {
		return rawOffsetIndex{}, nil, ErrStructuralCorrupt
	}
	w := body[0]
	if w != 1 && w != 2 && w != 4 {
		return rawOffsetIndex{}, nil, ErrStructuralCorrupt
	}
	blocks := (n + structuralOffsetBlockRows - 1) / structuralOffsetBlockRows
	blockBytes := blocks * 4
	lensBytes := n * int(w)
	need := 1 + blockBytes + lensBytes
	if len(body) < need {
		return rawOffsetIndex{}, nil, ErrStructuralCorrupt
	}
	return rawOffsetIndex{
		lenWidth: w,
		rows:     n,
		bases:    body[1 : 1+blockBytes],
		lens:     body[1+blockBytes : need],
	}, body[need:], nil
}

func (c *StructuralColumn) parseVRT1(body []byte, validate bool) error {
	if len(body) < 3 {
		return ErrStructuralCorrupt
	}
	flags := body[0]
	if flags&^(vrt1FlagHasTail|vrt1FlagTailFSST) != 0 {
		return ErrStructuralCorrupt
	}
	minLen := int(binary.LittleEndian.Uint16(body[1:3]))
	if flags&vrt1FlagTailFSST != 0 && flags&vrt1FlagHasTail == 0 {
		return ErrStructuralCorrupt
	}
	descOff := 3
	if len(body) < descOff+minLen {
		return ErrStructuralCorrupt
	}
	m := &c.vrt
	m.flags = flags
	m.minLen = minLen
	m.descOff = descOff
	if minLen > len(m.planeOffsets) {
		m.extraOffsets = make([]uint32, minLen-len(m.planeOffsets))
	} else {
		m.extraOffsets = nil
	}
	pos := descOff + minLen
	m.dataOff = pos
	n := c.rows
	for j := range minLen {
		m.setPlaneOffset(j, uint32(pos))
		kind := body[descOff+j]
		switch kind {
		case vrt1PlaneConst:
			if pos+1 > len(body) {
				return ErrStructuralCorrupt
			}
			pos++
		case vrt1PlaneLinear:
			if pos+2 > len(body) {
				return ErrStructuralCorrupt
			}
			pos += 2
		case vrt1PlaneRaw:
			if pos+n > len(body) {
				return ErrStructuralCorrupt
			}
			pos += n
		case vrt1PlaneDict16:
			if pos+1 > len(body) {
				return ErrStructuralCorrupt
			}
			k := int(body[pos])
			if k < 2 || k > 16 {
				return ErrStructuralCorrupt
			}
			bits := vrt1DictBits(k)
			need := 1 + k + vrt1DictPackedBytes(n, bits)
			if pos+need > len(body) {
				return ErrStructuralCorrupt
			}
			if validate {
				dictEnd := pos + 1 + k
				perByte := 8 / bits
				mask := byte((1 << bits) - 1)
				for i := range n {
					code := (body[dictEnd+i/perByte] >> uint((i%perByte)*bits)) & mask
					if int(code) >= k {
						return ErrStructuralCorrupt
					}
				}
			}
			pos += need
		case vrt1PlaneRLE:
			if pos+2 > len(body) {
				return ErrStructuralCorrupt
			}
			runs := int(binary.LittleEndian.Uint16(body[pos : pos+2]))
			need := 2 + runs*2
			if runs == 0 || pos+need > len(body) {
				return ErrStructuralCorrupt
			}
			if validate {
				total := 0
				for r := range runs {
					rl := int(body[pos+2+r*2+1])
					if rl == 0 {
						return ErrStructuralCorrupt
					}
					total += rl
				}
				if total != n {
					return ErrStructuralCorrupt
				}
			}
			pos += need
		default:
			return ErrStructuralCorrupt
		}
	}
	if flags&vrt1FlagHasTail == 0 {
		if pos != len(body) {
			return ErrStructuralCorrupt
		}
		m.tailOff = pos
		m.tailFSST = false
		return nil
	}
	m.tailOff = pos
	tailBody := body[pos:]
	if flags&vrt1FlagTailFSST != 0 {
		m.tailFSST = true
		if len(tailBody) < 1 {
			return ErrStructuralCorrupt
		}
		symCnt := int(tailBody[0])
		if symCnt == 0 || symCnt > fsstMaxSymbols || len(tailBody) < 1+symCnt {
			return ErrStructuralCorrupt
		}
		lens := tailBody[1 : 1+symCnt]
		symBytes := 0
		for i := range symCnt {
			l := lens[i]
			if l == 0 || l > fsstMaxSymLen {
				return ErrStructuralCorrupt
			}
			symBytes += int(l)
		}
		if len(tailBody) < 1+symCnt+symBytes {
			return ErrStructuralCorrupt
		}
		dec := &m.fsst
		dec.symCnt = symCnt
		off := 1 + symCnt
		for code := range symCnt {
			l := lens[code]
			var v uint64
			for b := range l {
				v |= uint64(tailBody[off+int(b)]) << (uint(b) * 8)
			}
			dec.syms[code] = v
			dec.lens[code] = l
			off += int(l)
		}
		for code := symCnt; code < 256; code++ {
			dec.syms[code] = 0
			dec.lens[code] = 0
		}
		var err error
		var data []byte
		dec.offsets, data, err = parseVRT1Offsets(tailBody[off:], n)
		if err != nil {
			return err
		}
		if validate {
			total, ok := dec.offsets.totalBytes()
			if !ok || total != len(data) {
				return ErrStructuralCorrupt
			}
		}
		dec.data = data
		return nil
	}
	m.tailFSST = false
	var err error
	m.tailRaw, m.tailData, err = parseVRT1Offsets(tailBody, n)
	if err != nil {
		return err
	}
	if validate {
		total, ok := m.tailRaw.totalBytes()
		if !ok || total != len(m.tailData) {
			return ErrStructuralCorrupt
		}
	}
	return nil
}

func (o rawOffsetIndex) totalBytes() (int, bool) {
	if o.rows == 0 {
		return 0, true
	}
	lastBlock := (o.rows - 1) / structuralOffsetBlockRows
	start := int(binary.LittleEndian.Uint32(o.bases[lastBlock*4:]))
	firstRow := lastBlock * structuralOffsetBlockRows
	for r := firstRow; r < o.rows; r++ {
		start += o.rowLen(r)
	}
	return start, start >= 0
}

func (o rawOffsetIndex) rowLen(r int) int {
	switch o.lenWidth {
	case 1:
		return int(o.lens[r])
	case 2:
		return int(binary.LittleEndian.Uint16(o.lens[r*2:]))
	default:
		return int(binary.LittleEndian.Uint32(o.lens[r*4:]))
	}
}

func (o rawOffsetIndex) rowBounds(r int) (int, int, bool) {
	if r < 0 || r >= o.rows {
		return 0, 0, false
	}
	block := r / structuralOffsetBlockRows
	start := int(binary.LittleEndian.Uint32(o.bases[block*4:]))
	firstRow := block * structuralOffsetBlockRows
	for i := firstRow; i < r; i++ {
		start += o.rowLen(i)
	}
	return start, start + o.rowLen(r), true
}

func (c *StructuralColumn) vrt1RowLen(row int) (int, bool) {
	m := &c.vrt
	n := m.minLen
	if m.flags&vrt1FlagHasTail == 0 {
		return n, true
	}
	if m.tailFSST {
		s, e, ok := m.fsst.offsets.rowBounds(row)
		if !ok || e > len(m.fsst.data) {
			return 0, false
		}
		return n + m.fsst.decodedLen(m.fsst.data[s:e]), true
	}
	s, e, ok := m.tailRaw.rowBounds(row)
	if !ok || e > len(m.tailData) {
		return 0, false
	}
	return n + (e - s), true
}

func (c *StructuralColumn) decodeVRT1Row(dst []byte, row int) ([]byte, error) {
	body := c.raw[structuralHdrLen:]
	m := &c.vrt
	minLen := m.minLen
	start := len(dst)
	dst = slices.Grow(dst, minLen)[:start+minLen]
	out := dst[start : start+minLen]
	desc := body[m.descOff : m.descOff+minLen]
	for j := range minLen {
		off := m.planeOffset(j)
		switch desc[j] {
		case vrt1PlaneConst:
			out[j] = body[off]
		case vrt1PlaneLinear:
			out[j] = body[off] + byte(row)*body[off+1]
		case vrt1PlaneRaw:
			out[j] = body[off+row]
		case vrt1PlaneDict16:
			k := int(body[off])
			bits := vrt1DictBits(k)
			perByte := 8 / bits
			mask := byte((1 << bits) - 1)
			code := (body[off+1+k+row/perByte] >> uint((row%perByte)*bits)) & mask
			if int(code) >= k {
				return dst[:start], ErrStructuralCorrupt
			}
			out[j] = body[off+1+int(code)]
		case vrt1PlaneRLE:
			runs := int(binary.LittleEndian.Uint16(body[off : off+2]))
			rem := row
			p := off + 2
			decoded := false
			for range runs {
				rl := int(body[p+1])
				if rem < rl {
					out[j] = body[p]
					decoded = true
					break
				}
				rem -= rl
				p += 2
			}
			if !decoded {
				return dst[:start], ErrStructuralCorrupt
			}
		default:
			return dst[:start], ErrStructuralCorrupt
		}
	}
	if m.flags&vrt1FlagHasTail == 0 {
		return dst, nil
	}
	if m.tailFSST {
		s, e, ok := m.fsst.offsets.rowBounds(row)
		if !ok || e > len(m.fsst.data) {
			return dst[:start], ErrStructuralCorrupt
		}
		return fsstDecodeWithTables(dst, m.fsst.data[s:e], &m.fsst.syms, &m.fsst.lens), nil
	}
	s, e, ok := m.tailRaw.rowBounds(row)
	if !ok || e > len(m.tailData) {
		return dst[:start], ErrStructuralCorrupt
	}
	return append(dst, m.tailData[s:e]...), nil
}

// VRT1FixedInt64PlaneSpec identifies one fixed 8-byte little-endian int64 or
// timestamp column and its null-bitmap coordinate inside a VRT1 binary tuple.
type VRT1FixedInt64PlaneSpec struct {
	ByteOffset int   // absolute byte offset of the 8-byte LE int64 inside a VRT1 tuple
	NullByte   int   // absolute byte offset of the null-bitmap byte inside a VRT1 tuple
	NullBit    uint8 // bit mask within NullByte (1 << (colIdx & 7))
}

// VRT1PlaneStreamScratch holds reusable buffers for zero-allocation streaming
// of fixed int64 columns straight out of compressed StructuralVRT1 leaves.
type VRT1PlaneStreamScratch struct {
	col        StructuralColumn
	ints       [][]int64
	nulls      [][]bool
	nullBuf    []byte
	colSlices  [][]int64
	nullSlices [][]bool
	specs      []VRT1FixedInt64PlaneSpec
}

// decodeVRT1BytePlane decodes byte plane j across all n rows into dst (len n).
func (c *StructuralColumn) decodeVRT1BytePlane(j int, dst []byte) error {
	body := c.raw[structuralHdrLen:]
	m := &c.vrt
	if j < 0 || j >= m.minLen {
		return ErrStructuralCorrupt
	}
	off := m.planeOffset(j)
	n := c.rows
	switch body[m.descOff+j] {
	case vrt1PlaneConst:
		b := body[off]
		for i := range n {
			dst[i] = b
		}
	case vrt1PlaneLinear:
		b0 := body[off]
		step := body[off+1]
		for i := range n {
			dst[i] = b0 + byte(i)*step
		}
	case vrt1PlaneRaw:
		copy(dst[:n], body[off:off+n])
	case vrt1PlaneDict16:
		k := int(body[off])
		if k < 2 || k > 16 {
			return ErrStructuralCorrupt
		}
		bits := vrt1DictBits(k)
		perByte := 8 / bits
		mask := byte((1 << bits) - 1)
		dict := body[off+1 : off+1+k]
		packed := body[off+1+k:]
		for i := range n {
			code := (packed[i/perByte] >> uint((i%perByte)*bits)) & mask
			if int(code) >= k {
				return ErrStructuralCorrupt
			}
			dst[i] = dict[code]
		}
	case vrt1PlaneRLE:
		runs := int(binary.LittleEndian.Uint16(body[off : off+2]))
		p := off + 2
		pos := 0
		for range runs {
			val := body[p]
			rl := int(body[p+1])
			if pos+rl > n {
				return ErrStructuralCorrupt
			}
			for r := range rl {
				dst[pos+r] = val
			}
			pos += rl
			p += 2
		}
		if pos != n {
			return ErrStructuralCorrupt
		}
	default:
		return ErrStructuralCorrupt
	}
	return nil
}

// DecodeStructuralVRT1FixedInt64Planes decodes ONLY the requested fixed 8-byte
// int64 byte planes and their null-bitmap byte planes directly from a
// StructuralVRT1 column into caller-owned slices. Unprojected columns, varlen
// offset tables, and FSST text tails are never touched. Constant zero byte
// planes are skipped in 0 ns.
func (c *StructuralColumn) DecodeStructuralVRT1FixedInt64Planes(
	specs []VRT1FixedInt64PlaneSpec,
	outInts [][]int64,
	outNulls [][]bool,
	nullScratch []byte,
) (rows int, nullBuf []byte, err error) {
	if c == nil || c.kind != StructuralVRT1 {
		return 0, nullScratch, ErrStructuralWrongKind
	}
	n := c.rows
	if len(outInts) < len(specs) || len(outNulls) < len(specs) {
		return 0, nullScratch, ErrStructuralCorrupt
	}
	body := c.raw[structuralHdrLen:]
	m := &c.vrt
	desc := body[m.descOff : m.descOff+m.minLen]

	// Cache last decoded null-bitmap byte plane so adjacent columns sharing
	// the same bitmap byte only touch it once (and const==0 takes 0 ns).
	cachedNullByte := -1
	nullAllZero := false
	nullBuf = slices.Grow(nullScratch[:0], n)[:n]

	for si, sp := range specs {
		if sp.ByteOffset < 0 || sp.ByteOffset+8 > m.minLen || sp.NullByte < 0 || sp.NullByte >= m.minLen {
			return 0, nullBuf, ErrStructuralCorrupt
		}
		// Decode null flag plane only when needed.
		dstNull := outNulls[si]
		if len(dstNull) < n {
			return 0, nullBuf, ErrStructuralCorrupt
		}
		if sp.NullByte != cachedNullByte {
			cachedNullByte = sp.NullByte
			if desc[sp.NullByte] == vrt1PlaneConst && body[m.planeOffset(sp.NullByte)] == 0 {
				nullAllZero = true
			} else {
				nullAllZero = false
				if err := c.decodeVRT1BytePlane(sp.NullByte, nullBuf); err != nil {
					return 0, nullBuf, err
				}
			}
		}
		if nullAllZero {
			clear(dstNull[:n])
		} else {
			bit := sp.NullBit
			for r := range n {
				dstNull[r] = (nullBuf[r] & bit) != 0
			}
		}

		// Accumulate only non-zero byte lanes directly into dstInts[si].
		dstInt := outInts[si]
		if len(dstInt) < n {
			return 0, nullBuf, ErrStructuralCorrupt
		}
		clear(dstInt[:n])
		for lane := range 8 {
			j := sp.ByteOffset + lane
			off := m.planeOffset(j)
			shift := uint(lane * 8)
			switch desc[j] {
			case vrt1PlaneConst:
				b := body[off]
				if b == 0 {
					continue // zero high byte: 0 ns
				}
				v := int64(uint64(b) << shift)
				for r := range n {
					dstInt[r] |= v
				}
			case vrt1PlaneLinear:
				b0 := body[off]
				step := body[off+1]
				for r := range n {
					dstInt[r] |= int64(uint64(b0+byte(r)*step) << shift)
				}
			case vrt1PlaneRaw:
				raw := body[off : off+n]
				for r := range n {
					dstInt[r] |= int64(uint64(raw[r]) << shift)
				}
			case vrt1PlaneDict16:
				k := int(body[off])
				if k < 2 || k > 16 {
					return 0, nullBuf, ErrStructuralCorrupt
				}
				bits := vrt1DictBits(k)
				perByte := 8 / bits
				mask := byte((1 << bits) - 1)
				dict := body[off+1 : off+1+k]
				packed := body[off+1+k:]
				for r := range n {
					code := (packed[r/perByte] >> uint((r%perByte)*bits)) & mask
					if int(code) >= k {
						return 0, nullBuf, ErrStructuralCorrupt
					}
					dstInt[r] |= int64(uint64(dict[code]) << shift)
				}
			case vrt1PlaneRLE:
				runs := int(binary.LittleEndian.Uint16(body[off : off+2]))
				p := off + 2
				pos := 0
				for range runs {
					val := body[p]
					rl := int(body[p+1])
					if pos+rl > n {
						return 0, nullBuf, ErrStructuralCorrupt
					}
					if val != 0 {
						v := int64(uint64(val) << shift)
						for r := range rl {
							dstInt[pos+r] |= v
						}
					}
					pos += rl
					p += 2
				}
				if pos != n {
					return 0, nullBuf, ErrStructuralCorrupt
				}
			default:
				return 0, nullBuf, ErrStructuralCorrupt
			}
		}
	}
	return n, nullBuf, nil
}

// StructuralVRT1Stream returns the raw StructuralVRT1 byte stream when v is a
// pure single-shape inline StructuralVRT1 leaf with no overflow rows.
func (v *CompactPrimaryStripeView) StructuralVRT1Stream() ([]byte, bool) {
	if v == nil || v.shapeCount != 1 || len(v.overflow) != 0 || v.rows == 0 {
		return nil, false
	}
	he, ok := v.shapeEntry(0)
	if !ok || he.rows != v.rows || he.template.holes != 1 || len(he.template.static) != 0 {
		return nil, false
	}
	st, adm := admittedCompactStreamWithDict(he.streamRaw, v.dict)
	if !adm || st.kind != compactStreamStructural || st.count != v.rows {
		return nil, false
	}
	if len(st.data) < structuralHdrLen ||
		st.data[0] != structuralMagic0 || st.data[1] != structuralMagic1 ||
		st.data[2] != structuralVersion || StructuralKind(st.data[3]) != StructuralVRT1 {
		return nil, false
	}
	return st.data, true
}

// VisitVRT1FixedInt64Planes streams requested fixed 8-byte int64 columns
// across all leaves of c directly from compressed StructuralVRT1 byte planes
// with zero row reconstruction, zero FSST decompression, and zero warm allocs.
// Returns handled=false immediately (without emitting partial data if the
// first leaf declines) when any leaf is not a pure StructuralVRT1 leaf.
func (c *PrimaryGraphCursor) VisitVRT1FixedInt64Planes(
	specs []VRT1FixedInt64PlaneSpec,
	sc *VRT1PlaneStreamScratch,
	visit func(rows int, cols [][]int64, nulls [][]bool) error,
) (scanned int, handled bool, err error) {
	ncols := len(specs)
	if ncols == 0 || sc == nil || visit == nil {
		return 0, false, nil
	}
	if cap(sc.ints) < ncols {
		sc.ints = make([][]int64, ncols)
		sc.nulls = make([][]bool, ncols)
		sc.colSlices = make([][]int64, ncols)
		sc.nullSlices = make([][]bool, ncols)
	}
	sc.ints = sc.ints[:ncols]
	sc.nulls = sc.nulls[:ncols]
	sc.colSlices = sc.colSlices[:ncols]
	sc.nullSlices = sc.nullSlices[:ncols]

	for !c.done {
		stream, ok := c.leaf.StructuralVRT1Stream()
		if !ok {
			c.Close()
			return scanned, false, nil
		}
		if err := openStructuralColumnInto(&sc.col, stream, false); err != nil {
			c.Close()
			return scanned, false, nil
		}
		n := sc.col.rows
		for i := range ncols {
			if cap(sc.ints[i]) < n {
				sc.ints[i] = make([]int64, n)
			}
			sc.ints[i] = sc.ints[i][:n]
			sc.colSlices[i] = sc.ints[i]
			if cap(sc.nulls[i]) < n {
				sc.nulls[i] = make([]bool, n)
			}
			sc.nulls[i] = sc.nulls[i][:n]
			sc.nullSlices[i] = sc.nulls[i]
		}
		got, nb, derr := sc.col.DecodeStructuralVRT1FixedInt64Planes(specs, sc.colSlices, sc.nullSlices, sc.nullBuf)
		sc.nullBuf = nb
		if derr != nil {
			c.Close()
			return scanned, false, nil
		}
		if c.row == 0 && len(c.upper) == 0 {
			if err := visit(got, sc.colSlices, sc.nullSlices); err != nil {
				c.Close()
				return scanned, true, err
			}
			scanned += got
		} else {
			// Bounded sub-range of leaf.
			end := got
			if len(c.upper) != 0 {
				var uerr error
				if end, uerr = c.upperRankFromCurrent(c.upper); uerr != nil {
					c.Close()
					return scanned, true, uerr
				}
			}
			if end > c.row {
				for i := range ncols {
					sc.colSlices[i] = sc.ints[i][c.row:end]
					sc.nullSlices[i] = sc.nulls[i][c.row:end]
				}
				if err := visit(end-c.row, sc.colSlices, sc.nullSlices); err != nil {
					c.Close()
					return scanned, true, err
				}
				scanned += end - c.row
			}
			if end < got {
				c.Close()
				return scanned, true, nil
			}
		}
		if err := c.advanceLeaf(); err != nil {
			c.Close()
			return scanned, true, err
		}
	}
	return scanned, true, nil
}
