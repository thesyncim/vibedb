package storeio

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibejson/x/byteview"
)

type maskProjectMember struct {
	keyStart  uint32
	keyEnd    uint32
	valStart  uint32
	valEnd    uint32
	holeStart uint16
	holeEnd   uint16
	isDirect  bool
}

type maskShapeTemplate struct {
	static      []byte
	ends        []byte
	holes       int
	memberCount int
	keyArena    []byte
	members     []maskProjectMember

	// Cached top-level field-to-hole mapping for repeated point queries.
	whereKey    string
	whereMember int
	projValid   bool
	projCount   int
	projKeys    [maxCompactPointCols]string
	projMembers [maxCompactPointCols]int
	maxHole     int
	needed      [maxCompactPointCols]uint8
	subValid    bool
	subCount    int
	subSpecs    [maxMaskSubfields]MaskSubfieldSpec
	subKind     [maxCompactPointCols]uint8
	subConst    [maxCompactPointCols]CompactPointValue
	subHole     [maxCompactPointCols]uint16
	valid       bool
}

func (sc *MaskProjectScratch) resolveShapeTemplate(entry *compactPrimaryShapeView, projKeys []string) int {
	tpl := &entry.template
	idx := -1
	for i := range sc.cache {
		c := &sc.cache[i]
		if c.valid && c.holes == tpl.holes &&
			bytes.Equal(c.static, tpl.static) &&
			bytes.Equal(c.ends, tpl.ends) {
			idx = i
			break
		}
	}
	if idx < 0 {
		idx = sc.cacheNext
		sc.cacheNext = (sc.cacheNext + 1) % maxMaskCachedShapes
		if !parseMaskTemplate(&sc.cache[idx], tpl) {
			sc.cache[idx].valid = false
			return -1
		}
	}
	c := &sc.cache[idx]
	subMatch := c.subValid && c.subCount == len(sc.subfields)
	if subMatch {
		for i, sf := range sc.subfields {
			if c.subSpecs[i] != sf {
				subMatch = false
				break
			}
		}
	}
	if subMatch && c.projValid && c.projCount == len(projKeys) {
		match := true
		for i, k := range projKeys {
			if c.projKeys[i] != k {
				match = false
				break
			}
		}
		if match {
			return idx
		}
	}
	maxHole := -1
	clear(c.needed[:min(c.holes, len(c.needed))])
	clear(c.subKind[:min(len(projKeys), len(c.subKind))])
	for i, pk := range projKeys {
		mi := -1
		subKey := ""
		for _, sf := range sc.subfields {
			if sf.ColIdx == i {
				subKey = sf.SubKey
				break
			}
		}
		for m := 0; m < c.memberCount; m++ {
			k := byteview.String(c.keyArena[c.members[m].keyStart:c.members[m].keyEnd])
			if k == pk {
				mi = m
				mem := &c.members[m]
				if subKey != "" && !mem.isDirect {
					sk, cv, sh := resolveTemplateSubfield(c.static, c.ends, mem, subKey)
					if sk != maskSubNone {
						c.subKind[i] = sk
						c.subConst[i] = cv
						c.subHole[i] = sh
						if sk == maskSubDirectHole {
							hi := int(sh)
							if hi < len(c.needed) {
								c.needed[hi] = 1
							}
							if hi > maxHole {
								maxHole = hi
							}
						}
						break
					}
				}
				for h := int(mem.holeStart); h < int(mem.holeEnd); h++ {
					if h < len(c.needed) {
						c.needed[h] = 1
					}
				}
				if int(mem.holeEnd)-1 > maxHole {
					maxHole = int(mem.holeEnd) - 1
				}
				break
			}
		}
		c.projMembers[i] = mi
		c.projKeys[i] = pk
	}
	c.projCount = len(projKeys)
	c.subCount = len(sc.subfields)
	copy(c.subSpecs[:], sc.subfields)
	c.subValid = true
	c.maxHole = maxHole
	c.projValid = true
	return idx
}

// resolveTemplateSubfield looks up top-level member subKey inside a nested
// JSON object template span static[m.valStart:m.valEnd) over holes
// [m.holeStart, m.holeEnd). Returns maskSubNone on any non-object, escape,
// duplicate key, or dynamic/nested value so callers fall back to raw JSON.
func resolveTemplateSubfield(static, ends []byte, m *maskProjectMember, subKey string) (uint8, CompactPointValue, uint16) {
	pos := skipMaskWS(static, int(m.valStart))
	end := int(m.valEnd)
	if pos >= end || static[pos] != '{' {
		return maskSubNone, CompactPointValue{}, 0
	}
	pos++
	h := int(m.holeStart)
	hEnd := int(m.holeEnd)
	found := false
	foundKind := maskSubNone
	var foundConst CompactPointValue
	var foundHole uint16
	for {
		pos = skipMaskWS(static, pos)
		if pos >= end {
			return maskSubNone, CompactPointValue{}, 0
		}
		if static[pos] == '}' {
			if h != hEnd {
				return maskSubNone, CompactPointValue{}, 0
			}
			after := skipMaskWS(static, pos+1)
			if after != end {
				return maskSubNone, CompactPointValue{}, 0
			}
			if !found {
				return maskSubMissing, CompactPointValue{}, 0
			}
			return foundKind, foundConst, foundHole
		}
		if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
			return maskSubNone, CompactPointValue{}, 0
		}
		if static[pos] != '"' {
			return maskSubNone, CompactPointValue{}, 0
		}
		kStart := pos + 1
		pos++
		for pos < end {
			if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
				return maskSubNone, CompactPointValue{}, 0
			}
			ch := static[pos]
			if ch == '\\' || ch < 0x20 {
				return maskSubNone, CompactPointValue{}, 0
			}
			if ch == '"' {
				break
			}
			pos++
		}
		if pos >= end || static[pos] != '"' {
			return maskSubNone, CompactPointValue{}, 0
		}
		keyMatch := byteview.String(static[kStart:pos]) == subKey
		pos++
		pos = skipMaskWS(static, pos)
		if pos >= end || static[pos] != ':' {
			return maskSubNone, CompactPointValue{}, 0
		}
		pos++
		vStart := pos
		vHoleStart := h
		if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
			afterWS := skipMaskWS(static, pos)
			if afterWS >= end || (static[afterWS] != ',' && static[afterWS] != '}') {
				return maskSubNone, CompactPointValue{}, 0
			}
			h++
			pos = afterWS
			if keyMatch {
				if found {
					return maskSubNone, CompactPointValue{}, 0
				}
				found = true
				foundKind = maskSubDirectHole
				foundHole = uint16(vHoleStart)
			}
		} else {
			depth := 0
			for pos < end {
				for h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
					if depth == 0 {
						return maskSubNone, CompactPointValue{}, 0
					}
					h++
				}
				if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) < pos {
					return maskSubNone, CompactPointValue{}, 0
				}
				ch := static[pos]
				switch ch {
				case '"':
					pos++
					for pos < end {
						if h < hEnd && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
							return maskSubNone, CompactPointValue{}, 0
						}
						sc := static[pos]
						if sc == '\\' {
							pos += 2
							continue
						}
						if sc == '"' {
							pos++
							break
						}
						pos++
					}
					continue
				case '{', '[':
					depth++
					pos++
					continue
				case '}', ']':
					if depth == 0 {
						goto subValDone
					}
					depth--
					pos++
					continue
				case ',':
					if depth == 0 {
						goto subValDone
					}
					pos++
					continue
				default:
					pos++
				}
			}
		subValDone:
			if depth != 0 || pos >= end {
				return maskSubNone, CompactPointValue{}, 0
			}
			if keyMatch {
				if found || h != vHoleStart {
					return maskSubNone, CompactPointValue{}, 0
				}
				valRaw := static[skipMaskWS(static, vStart):pos]
				for len(valRaw) > 0 && isMaskWS(valRaw[len(valRaw)-1]) {
					valRaw = valRaw[:len(valRaw)-1]
				}
				parsed, ok := parseCompactPointRaw(valRaw)
				if !ok {
					return maskSubNone, CompactPointValue{}, 0
				}
				found = true
				foundKind = maskSubConst
				foundConst = parsed
			}
		}
		if static[pos] == ',' {
			pos++
			continue
		}
		if static[pos] == '}' {
			if h != hEnd {
				return maskSubNone, CompactPointValue{}, 0
			}
			after := skipMaskWS(static, pos+1)
			if after != end {
				return maskSubNone, CompactPointValue{}, 0
			}
			if !found {
				return maskSubMissing, CompactPointValue{}, 0
			}
			return foundKind, foundConst, foundHole
		}
		return maskSubNone, CompactPointValue{}, 0
	}
}

func compactStreamEncodedLen(src []byte) (int, bool) {
	if len(src) < compactStreamHeader {
		return 0, false
	}
	dictCount := int(binary.LittleEndian.Uint16(src[2:]))
	dictBytes := int(binary.LittleEndian.Uint16(src[8:]))
	dataBytes := int(binary.LittleEndian.Uint16(src[10:]))
	total64 := uint64(compactStreamHeader) + uint64(2*dictCount) +
		uint64(dictBytes) + uint64(dataBytes)
	if total64 > uint64(len(src)) {
		return 0, false
	}
	return int(total64), true
}

// parseMaskTemplate parses the top-level JSON object members of a compact
// template purely from static + hole-end offsets without allocating a
// vibejson.Index. Rejects escaped keys, duplicate keys, holes inside strings
// or keys, or non-object roots.
func parseMaskTemplate(dst *maskShapeTemplate, tpl *compactPrimaryTemplateView) bool {
	dst.valid = false
	dst.projValid = false
	if tpl.holes < 0 || len(tpl.static) == 0 || len(tpl.ends) < (tpl.holes+1)*4 {
		return false
	}
	static := tpl.static
	ends := tpl.ends
	holes := tpl.holes

	pos := skipMaskWS(static, 0)
	if pos >= len(static) || static[pos] != '{' {
		return false
	}
	pos++
	h := 0
	dst.keyArena = dst.keyArena[:0]
	dst.members = dst.members[:0]

	for {
		pos = skipMaskWS(static, pos)
		if pos >= len(static) {
			return false
		}
		if static[pos] == '}' {
			if h != holes {
				return false
			}
			break
		}
		if len(dst.members) >= maxMaskProjectMembers {
			return false
		}
		// Reject holes positioned before or inside the member key.
		if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
			return false
		}
		if static[pos] != '"' {
			return false
		}
		keyStart := pos + 1
		pos++
		for pos < len(static) {
			if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
				return false
			}
			ch := static[pos]
			if ch == '\\' || ch < 0x20 {
				return false
			}
			if ch == '"' {
				break
			}
			pos++
		}
		if pos >= len(static) || static[pos] != '"' {
			return false
		}
		keyEnd := pos
		pos++
		pos = skipMaskWS(static, pos)
		if pos >= len(static) || static[pos] != ':' {
			return false
		}
		pos++
		// Advance hole pointer check: hole may sit immediately after ':'.
		valStart := uint32(pos)
		holeStart := h

		// Direct single-hole value: ends[h] == pos (immediately after ':').
		isDirect := false
		var valEnd uint32
		if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
			afterWS := skipMaskWS(static, pos)
			if afterWS < len(static) && (static[afterWS] == ',' || static[afterWS] == '}') {
				isDirect = true
				valEnd = uint32(pos)
				h++
				pos = afterWS
			} else {
				return false
			}
		} else {
			// Static literal or nested object/array value.
			depth := 0
			for pos < len(static) {
				// Holes inside nested values must be at value positions.
				for h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) == pos {
					if depth == 0 {
						return false
					}
					h++
				}
				if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) < pos {
					return false
				}
				ch := static[pos]
				switch ch {
				case '"':
					pos++
					for pos < len(static) {
						if h < holes && int(binary.LittleEndian.Uint32(ends[h*4:])) <= pos {
							return false
						}
						sc := static[pos]
						if sc == '\\' {
							pos += 2
							continue
						}
						if sc == '"' {
							pos++
							break
						}
						pos++
					}
					continue
				case '{', '[':
					depth++
					pos++
					continue
				case '}', ']':
					if depth == 0 {
						goto memberDone
					}
					depth--
					pos++
					continue
				case ',':
					if depth == 0 {
						goto memberDone
					}
					pos++
					continue
				default:
					pos++
				}
			}
		memberDone:
			if depth != 0 || pos >= len(static) || (static[pos] != ',' && static[pos] != '}') {
				return false
			}
			endTrim := pos
			for endTrim > int(valStart) && isMaskWS(static[endTrim-1]) {
				endTrim--
			}
			if endTrim == int(valStart) && h == holeStart {
				return false
			}
			valEnd = uint32(endTrim)
		}

		// Reject duplicate top-level keys to keep member mapping exact.
		kBytes := static[keyStart:keyEnd]
		for prev := range dst.members {
			if bytes.Equal(dst.keyArena[dst.members[prev].keyStart:dst.members[prev].keyEnd], kBytes) {
				return false
			}
		}
		ks := uint32(len(dst.keyArena))
		dst.keyArena = append(dst.keyArena, kBytes...)
		ke := uint32(len(dst.keyArena))
		dst.members = append(dst.members, maskProjectMember{
			keyStart:  ks,
			keyEnd:    ke,
			valStart:  valStart,
			valEnd:    valEnd,
			holeStart: uint16(holeStart),
			holeEnd:   uint16(h),
			isDirect:  isDirect,
		})

		if static[pos] == ',' {
			pos++
			continue
		}
		if static[pos] == '}' {
			if h != holes {
				return false
			}
			break
		}
		return false
	}

	dst.static = append(dst.static[:0], static...)
	dst.ends = append(dst.ends[:0], ends...)
	dst.holes = holes
	dst.memberCount = len(dst.members)
	dst.valid = true
	return true
}

func skipMaskWS(b []byte, i int) int {
	for i < len(b) && isMaskWS(b[i]) {
		i++
	}
	return i
}

func isMaskWS(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}
