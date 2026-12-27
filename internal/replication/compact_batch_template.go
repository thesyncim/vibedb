package replication

import (
	"bytes"
	"encoding/binary"
)

// Classification rules out encodings as values arrive for each hole.
const (
	holeNonInteger uint8 = 1 << iota
	holeNoDictionary
	holeVaries
	holeShortPrefix
)

type rmbDictBuild struct {
	entries []rmbBytesSpan
	arena   []byte
	seen    [128]int16 // open-address table into entries+1 (0 empty), <=50% load
	kind    uint8
	flags   uint8
	seenInt bool
	count   uint32
	prevInt int64 // base during classification, then last emitted integer
	lcp     []byte
	first   []byte
}

// collectTemplates returns whether one template covers all value rows
// and whether enough rows matched to try template encoding.
func (e *CompactBatchEncoder) collectTemplates(muts []Mutation) (single, ok bool) {
	n := len(muts)
	e.staticArena = e.staticArena[:0]
	e.holePos = e.holePos[:0]
	e.templates = e.templates[:0]
	e.rowTmpl = resizeScratch(e.rowTmpl, n)
	e.rowHoleOff = resizeScratch(e.rowHoleOff, n)
	e.rowHoles = e.rowHoles[:0]

	valRows := 0
	tmplRows := 0
	lastTid := -1
	for i := range muts {
		m := &muts[i]
		if !m.Kind.StoresRow() {
			e.rowTmpl[i] = rmbRawSentinel
			e.rowHoleOff[i] = 0
			continue
		}
		valRows++
		val := m.Value
		if len(val) < 2 || val[0] != '{' || len(val) > rmbMaxStaticLen*2 {
			e.rowTmpl[i] = rmbRawSentinel
			continue
		}
		// Fast path: match directly against lastTid's static bytes without
		// rebuilding e.tmplStatic.
		if lastTid >= 0 {
			td := &e.templates[lastTid]
			static := e.staticArena[td.staticOff : td.staticOff+td.staticLen]
			if e.matchTemplateFast(val, static, e.holePos[td.holeStart:td.holeStart+td.holeCount]) {
				nHoles := int(td.holeCount)
				e.rowTmpl[i] = uint8(lastTid)
				e.rowHoleOff[i] = uint32(len(e.rowHoles))
				e.rowHoles = append(e.rowHoles, e.auxHoles[:nHoles]...)
				tmplRows++
				continue
			}
		}
		static, nHoles, ok := e.extractTemplate(val)
		if !ok {
			e.rowTmpl[i] = rmbRawSentinel
			continue
		}
		// Find matching template or add a new one.
		tid := -1
		for t := range e.templates {
			td := &e.templates[t]
			if int(td.holeCount) != nHoles || int(td.staticLen) != len(static) {
				continue
			}
			if !bytes.Equal(e.staticArena[td.staticOff:td.staticOff+td.staticLen], static) {
				continue
			}
			matchPos := true
			for h := range nHoles {
				if e.holePos[int(td.holeStart)+h] != e.tmplHolePos[h] {
					matchPos = false
					break
				}
			}
			if matchPos {
				tid = t
				break
			}
		}
		if tid < 0 {
			if len(e.templates) >= rmbMaxTemplates {
				e.rowTmpl[i] = rmbRawSentinel
				continue
			}
			tid = len(e.templates)
			sOff := uint32(len(e.staticArena))
			e.staticArena = append(e.staticArena, static...)
			hStart := uint16(len(e.holePos))
			e.holePos = append(e.holePos, e.tmplHolePos[:nHoles]...)
			e.templates = append(e.templates, rmbTemplateDef{
				staticOff: sOff,
				staticLen: uint32(len(static)),
				holeStart: hStart,
				holeCount: uint16(nHoles),
			})
		}
		lastTid = tid
		e.rowTmpl[i] = uint8(tid)
		e.rowHoleOff[i] = uint32(len(e.rowHoles))
		e.rowHoles = append(e.rowHoles, e.auxHoles[:nHoles]...)
		tmplRows++
	}
	return len(e.templates) == 1 && tmplRows == valRows, tmplRows > 0 && tmplRows*2 >= valRows
}

func (e *CompactBatchEncoder) classifyHoles(muts []Mutation) {
	e.holeWork = resizeScratch(e.holeWork, len(e.holePos))
	for i := range e.holeWork {
		hw := &e.holeWork[i]
		hw.entries = hw.entries[:0]
		hw.arena = hw.arena[:0]
		clear(hw.seen[:])
		hw.flags = 0
		hw.count = 0
		hw.seenInt = false
		hw.first = nil
		hw.lcp = nil
	}
	e.holeInts = resizeScratch(e.holeInts, len(e.rowHoles))
	e.holeCodes = resizeScratch(e.holeCodes, len(e.rowHoles))

	for i := range muts {
		tid := e.rowTmpl[i]
		if tid == rmbRawSentinel {
			continue
		}
		td := &e.templates[tid]
		val := muts[i].Value
		hOff := int(e.rowHoleOff[i])
		hStart := int(td.holeStart)
		hc := int(td.holeCount)
		rowHoles := e.rowHoles[hOff : hOff+hc]
		holeInts := e.holeInts[hOff : hOff+hc]
		holeCodes := e.holeCodes[hOff : hOff+hc]
		holeWork := e.holeWork[hStart : hStart+hc]
		for h := range hc {
			sp := rowHoles[h]
			tok := val[sp.off : sp.off+sp.len]
			hw := &holeWork[h]
			if hw.count == 0 {
				hw.first = tok
				hw.lcp = tok
				flags := uint8(0)
				if len(tok) < 4 {
					flags |= holeShortPrefix
				}
				if iv, ok := parseCanonicalIntStrict(tok); ok {
					hw.prevInt = iv
					holeInts[h] = iv
				} else {
					flags |= holeNonInteger
				}
				if len(tok) > rmbMaxDictEntry {
					flags |= holeNoDictionary
				} else if code, ok := hw.upsertDict(tok); ok {
					holeCodes[h] = uint8(code)
				} else {
					flags |= holeNoDictionary
				}
				hw.flags = flags
				hw.count = 1
				continue
			}
			flags := hw.flags
			// Fast path for constant columns: skip int parse, LCP, and dict hash/probe.
			if flags&holeVaries == 0 {
				if equalBytesInline(hw.first, tok) {
					if flags&holeNonInteger == 0 {
						holeInts[h] = hw.prevInt
					}
					if flags&holeNoDictionary == 0 {
						holeCodes[h] = 0
					}
					hw.count++
					continue
				}
				flags |= holeVaries
			}
			if flags&holeNonInteger == 0 {
				if iv, ok := parseCanonicalIntStrict(tok); ok {
					holeInts[h] = iv
				} else {
					flags |= holeNonInteger
					// Lazily compute LCP over prior rows only when a hole flips int -> non-int.
					if flags&holeShortPrefix == 0 {
						hw.lcp = e.recomputeHoleLCP(muts, i, tid, h, hw.lcp)
						if len(hw.lcp) < 4 {
							flags |= holeShortPrefix
						}
					}
				}
			} else if flags&holeShortPrefix == 0 {
				hw.lcp = commonPrefix(hw.lcp, tok)
				if len(hw.lcp) < 4 {
					flags |= holeShortPrefix
				}
			}
			// Skip dict hash inserts for integer holes once >8 distinct values.
			if flags&holeNoDictionary == 0 {
				if (flags&holeNonInteger == 0 && len(hw.entries) > 8) || len(tok) > rmbMaxDictEntry {
					flags |= holeNoDictionary
				} else if code, ok := hw.upsertDict(tok); ok {
					holeCodes[h] = uint8(code)
				} else {
					flags |= holeNoDictionary
				}
			}
			hw.flags = flags
			hw.count++
		}
	}

	for i := range e.holeWork {
		hw := &e.holeWork[i]
		hw.kind = hw.encoding()
	}
}

func (hw *rmbDictBuild) encoding() uint8 {
	count := int(hw.count)
	if count == 0 {
		return rmbHoleRaw
	}
	if hw.flags&holeVaries == 0 {
		return rmbHoleConst
	}
	dict := hw.flags&holeNoDictionary == 0
	if hw.flags&holeNonInteger == 0 {
		// Prefer a small dictionary only when it beats roughly two bytes per delta.
		if dict && len(hw.entries) <= 8 && len(hw.arena) <= count {
			return rmbHoleDict
		}
		return rmbHoleIntDelta
	}
	if dict {
		dictCost := 1 + len(hw.entries) + len(hw.arena) + count
		rawEst := count * (1 + max(1, len(hw.arena)/max(1, len(hw.entries))))
		if dictCost < rawEst {
			return rmbHoleDict
		}
	}
	if hw.flags&holeShortPrefix == 0 && len(hw.lcp) >= 4 {
		return rmbHoleStrPrefix
	}
	return rmbHoleRaw
}

func (e *CompactBatchEncoder) appendTemplateValues(dst []byte, muts []Mutation, allSingle bool) ([]byte, int) {
	// Emit templates + hole specs.
	dst = append(dst, uint8(len(e.templates)))
	for t := range e.templates {
		td := &e.templates[t]
		dst = appendUvarintFast(dst, uint64(td.staticLen))
		dst = append(dst, e.staticArena[td.staticOff:td.staticOff+td.staticLen]...)
		dst = binary.LittleEndian.AppendUint16(dst, td.holeCount)
		for h := range int(td.holeCount) {
			idx := int(td.holeStart) + h
			dst = binary.LittleEndian.AppendUint16(dst, e.holePos[idx])
		}
		for h := range int(td.holeCount) {
			idx := int(td.holeStart) + h
			hw := &e.holeWork[idx]
			dst = append(dst, hw.kind)
			switch hw.kind {
			case rmbHoleConst:
				dst = appendUvarintBytes(dst, hw.first)
			case rmbHoleDict:
				dst = append(dst, uint8(len(hw.entries)))
				for _, es := range hw.entries {
					dst = appendUvarintBytes(dst, hw.arena[es.off:es.off+es.len])
				}
			case rmbHoleIntDelta:
				dst = binary.LittleEndian.AppendUint64(dst, uint64(hw.prevInt))
			case rmbHoleStrPrefix:
				dst = appendUvarintBytes(dst, hw.lcp)
			}
		}
	}

	// One template covering every value row needs no per-row identifiers.
	if allSingle {
		dst = append(dst, 0)
	} else {
		dst = append(dst, 1)
	}

	rawValBytes := 0
	for i := range muts {
		m := &muts[i]
		if !m.Kind.StoresRow() {
			continue
		}
		rawValBytes += uvarintLen(uint64(len(m.Value))) + len(m.Value)
		tid := e.rowTmpl[i]
		if !allSingle {
			dst = append(dst, tid)
		}
		if tid == rmbRawSentinel {
			dst = appendUvarintBytes(dst, m.Value)
			continue
		}
		td := &e.templates[tid]
		val := m.Value
		hOff := int(e.rowHoleOff[i])
		hStart := int(td.holeStart)
		hc := int(td.holeCount)
		for h := range hc {
			idx := hStart + h
			slotIdx := hOff + h
			hw := &e.holeWork[idx]
			switch hw.kind {
			case rmbHoleConst:
				// Constant values are stored in the descriptor.
			case rmbHoleDict:
				dst = append(dst, e.holeCodes[slotIdx])
			case rmbHoleIntDelta:
				iv := e.holeInts[slotIdx]
				if hw.seenInt {
					dst = appendUvarintFast(dst, zigzagEncode(iv-hw.prevInt))
					hw.prevInt = iv
				} else {
					// The first integer was written in the descriptor.
					hw.seenInt = true
				}
			case rmbHoleStrPrefix:
				sp := e.rowHoles[slotIdx]
				dst = appendUvarintBytes(dst, val[sp.off+uint32(len(hw.lcp)):sp.off+sp.len])
			default:
				sp := e.rowHoles[slotIdx]
				dst = appendUvarintBytes(dst, val[sp.off:sp.off+sp.len])
			}
		}
	}

	return dst, rawValBytes
}

func (hw *rmbDictBuild) upsertDict(tok []byte) (int, bool) {
	h := rmbFastHash(tok) & 127
	for range 128 {
		slot := hw.seen[h]
		if slot == 0 {
			if len(hw.entries) >= rmbMaxDictSize {
				return -1, false
			}
			off := uint32(len(hw.arena))
			hw.arena = append(hw.arena, tok...)
			id := len(hw.entries)
			hw.entries = append(hw.entries, rmbBytesSpan{off: off, len: uint32(len(tok))})
			hw.seen[h] = int16(id + 1)
			return id, true
		}
		sp := hw.entries[slot-1]
		if int(sp.len) == len(tok) && equalBytesInline(hw.arena[sp.off:sp.off+sp.len], tok) {
			return int(slot - 1), true
		}
		h = (h + 1) & 127
	}
	return -1, false
}

func (e *CompactBatchEncoder) recomputeHoleLCP(muts []Mutation, upToRow int, tid uint8, holeIdx int, lcp []byte) []byte {
	for j := 0; j <= upToRow && len(lcp) >= 4; j++ {
		if e.rowTmpl[j] != tid {
			continue
		}
		sp := e.rowHoles[int(e.rowHoleOff[j])+holeIdx]
		lcp = commonPrefix(lcp, muts[j].Value[sp.off:sp.off+sp.len])
	}
	return lcp
}

// matchTemplateFast checks whether val matches an existing template's static
// bytes and hole positions in one pass, populating e.auxHoles directly.
func (e *CompactBatchEncoder) matchTemplateFast(val, static []byte, holePos []uint16) bool {
	valLen := len(val)
	if valLen < len(static) {
		return false
	}
	vi := 0
	si := uint16(0)
	for h, hp := range holePos {
		segLen := int(hp - si)
		if vi+segLen > valLen {
			return false
		}
		if segLen > 0 {
			if !equalBytesInline(val[vi:vi+segLen], static[si:hp]) {
				return false
			}
			vi += segLen
			si = hp
		}
		var end int
		c := val[vi]
		if c == '"' {
			end = scanJSONStringEnd(val, vi)
		} else if c >= '0' && c <= '9' {
			end = vi + 1
			for end < valLen && val[end] >= '0' && val[end] <= '9' {
				end++
			}
			if end < valLen {
				d := val[end]
				if d == '.' || d == 'e' || d == 'E' || d == '+' || d == '-' {
					end = scanJSONNumberTail(val, end)
				}
			}
		} else {
			end = scanJSONValueSlow(val, vi)
		}
		if end < 0 {
			return false
		}
		e.auxHoles[h] = rmbBytesSpan{off: uint32(vi), len: uint32(end - vi)}
		vi = end
	}
	tailLen := len(static) - int(si)
	if vi+tailLen != valLen {
		return false
	}
	return equalBytesInline(val[vi:], static[si:])
}

func rmbFastHash(b []byte) uint32 {
	const prime = uint64(0x9e3779b97f4a7c15)
	n := len(b)
	var x uint64
	if n >= 8 {
		x = binary.LittleEndian.Uint64(b[:8]) ^ binary.LittleEndian.Uint64(b[n-8:])
	} else if n >= 4 {
		x = uint64(binary.LittleEndian.Uint32(b[:4])) | (uint64(binary.LittleEndian.Uint32(b[n-4:])) << 32)
	} else if n > 0 {
		x = uint64(b[0]) | (uint64(b[n>>1]) << 8) | (uint64(b[n-1]) << 16)
	}
	h := (x ^ (uint64(n) * prime)) * prime
	return uint32(h ^ (h >> 32))
}

func equalBytesInline(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	if a[0] != b[0] {
		return false
	}
	return bytes.Equal(a, b)
}

// extractTemplate splits a JSON object into static punctuation/keys and scalar
// hole spans in one allocation-free pass. Preserves exact byte-for-byte spelling.
func (e *CompactBatchEncoder) extractTemplate(src []byte) (static []byte, holes int, ok bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return nil, 0, false
	}
	st := e.tmplStatic[:0]
	nHoles := 0
	// Parse recursively with small explicit stack (supports nested objects).
	i := 0
	var stack [8]uint8 // 0=object
	depth := 0
	expectVal := false
	for i < len(src) {
		c := src[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			st = append(st, c)
			i++
			continue
		}
		if !expectVal {
			switch c {
			case '{':
				if depth >= len(stack) {
					return nil, 0, false
				}
				stack[depth] = 0
				depth++
				st = append(st, c)
				i++
			case '}':
				if depth == 0 {
					return nil, 0, false
				}
				depth--
				st = append(st, c)
				i++
			case '"':
				// Object key string: copy verbatim into static template.
				end := scanJSONStringEnd(src, i)
				if end < 0 {
					return nil, 0, false
				}
				st = append(st, src[i:end]...)
				i = end
			case ':':
				st = append(st, c)
				i++
				expectVal = true
			case ',':
				st = append(st, c)
				i++
			default:
				return nil, 0, false
			}
			continue
		}
		// expectVal == true
		if c == '{' {
			if depth >= len(stack) {
				return nil, 0, false
			}
			stack[depth] = 0
			depth++
			st = append(st, c)
			i++
			expectVal = false
			continue
		}
		// Scalar or array token -> record as hole!
		end := scanJSONValue(src, i)
		if end < 0 || nHoles >= rmbMaxHoles || len(st) > rmbMaxStaticLen {
			return nil, 0, false
		}
		e.tmplHolePos[nHoles] = uint16(len(st))
		e.auxHoles[nHoles] = rmbBytesSpan{off: uint32(i), len: uint32(end - i)}
		nHoles++
		i = end
		expectVal = false
	}
	if depth != 0 || expectVal || nHoles == 0 || len(st) > rmbMaxStaticLen {
		return nil, 0, false
	}
	e.tmplStatic = st
	return st, nHoles, true
}
