package durable

import (
	"bytes"
	"math/bits"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/thesyncim/vibejson"
)

// ExactExtractScratch holds reusable zero-copy extraction state for one goroutine.
type ExactExtractScratch struct {
	vals        [MaxExactTrieCols]vibejson.RawValue
	presentMask uint64
	keyBuf      []byte
}

// RawValue returns the borrowed zero-copy JSON slice extracted for leaf column col.
func (s *ExactExtractScratch) RawValue(col int) vibejson.RawValue {
	return s.vals[col]
}

// PresentMask returns the 64-bit mask of leaf columns present in the last document.
func (s *ExactExtractScratch) PresentMask() uint64 {
	return s.presentMask
}

// ExtractFieldsInto extracts all unique indexed leaf JSON values in a single
// recursive trie pass over raw (supporting top-level and nested paths, RFC 6901
// escapes, JSON-escaped object keys, and canonical array indices).
// Warm calls execute with 0 B/op, 0 allocs/op.
func (p *ExactIndexPlan) ExtractFieldsInto(raw []byte, sc *ExactExtractScratch) (uint64, error) {
	if p == nil || sc == nil {
		return 0, ErrExactPlanInvalidSpec
	}
	sc.presentMask = 0
	if p.colCount == 0 {
		return 0, nil
	}
	pos := skipJSONWS(raw, 0)
	if pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	switch raw[pos] {
	case '{':
		end, err := p.extractObject(raw, pos, 0, 0, sc)
		if err != nil {
			return 0, err
		}
		if skipJSONWS(raw, end) != len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
	case '[':
		end, err := p.extractArray(raw, pos, 0, 0, sc)
		if err != nil {
			return 0, err
		}
		if skipJSONWS(raw, end) != len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
	default:
		// Validate single scalar/malformed root cleanly.
		end, err := skipJSONValue(raw, pos, 0)
		if err != nil || skipJSONWS(raw, end) != len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
	}
	return sc.presentMask, nil
}

func (p *ExactIndexPlan) extractObject(raw []byte, pos int, nodeIdx int32, depth int, sc *ExactExtractScratch) (int, error) {
	if depth >= MaxExactTrieDepth {
		return 0, ErrExactPlanMalformedJSON
	}
	node := &p.trieNodes[nodeIdx]
	pos++ // skip '{'
	pos = skipJSONWS(raw, pos)
	if pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	if raw[pos] == '}' {
		return pos + 1, nil
	}
	for {
		if pos >= len(raw) || raw[pos] != '"' {
			return 0, ErrExactPlanMalformedJSON
		}
		keyBytes, nextPos, err := readJSONKey(raw, pos, &sc.keyBuf)
		if err != nil {
			return 0, err
		}
		pos = skipJSONWS(raw, nextPos)
		if pos >= len(raw) || raw[pos] != ':' {
			return 0, ErrExactPlanMalformedJSON
		}
		pos = skipJSONWS(raw, pos+1)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}

		// Match keyBytes against current trie node's static outgoing edges.
		childIdx := int32(-1)
		if node.lenMask&exactTokLenBit(len(keyBytes)) != 0 {
			if node.hashMask != 0 {
				slot := exactHashBytes(keyBytes) & node.hashMask
				for {
					entry := p.edgeHash[node.hashOff+slot]
					if entry == 0 {
						break
					}
					e := &p.trieEdges[entry-1]
					tok := p.tokenArena[e.tokOff : e.tokOff+e.tokLen]
					if bytes.Equal(tok, keyBytes) {
						childIdx = e.child
						break
					}
					slot = (slot + 1) & node.hashMask
				}
			} else {
				endEdge := node.edgeStart + node.edgeCount
				for ei := node.edgeStart; ei < endEdge; ei++ {
					e := &p.trieEdges[ei]
					tok := p.tokenArena[e.tokOff : e.tokOff+e.tokLen]
					if bytes.Equal(tok, keyBytes) {
						childIdx = e.child
						break
					}
				}
			}
		}

		if childIdx < 0 {
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
		} else {
			child := &p.trieNodes[childIdx]
			vStart := pos
			if child.edgeCount > 0 && raw[pos] == '{' {
				pos, err = p.extractObject(raw, pos, childIdx, depth+1, sc)
			} else if child.edgeCount > 0 && raw[pos] == '[' {
				pos, err = p.extractArray(raw, pos, childIdx, depth+1, sc)
			} else {
				pos, err = skipJSONValue(raw, pos, depth+1)
			}
			if err != nil {
				return 0, err
			}
			if child.leafCol >= 0 {
				col := uint(child.leafCol)
				sc.vals[col] = vibejson.RawValue{Src: raw[vStart:pos]}
				sc.presentMask |= uint64(1) << col
			}
		}

		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == ',' {
			pos = skipJSONWS(raw, pos+1)
			continue
		}
		if raw[pos] == '}' {
			return pos + 1, nil
		}
		return 0, ErrExactPlanMalformedJSON
	}
}

func (p *ExactIndexPlan) extractArray(raw []byte, pos int, nodeIdx int32, depth int, sc *ExactExtractScratch) (int, error) {
	if depth >= MaxExactTrieDepth {
		return 0, ErrExactPlanMalformedJSON
	}
	node := &p.trieNodes[nodeIdx]
	pos++ // skip '['
	pos = skipJSONWS(raw, pos)
	if pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	if raw[pos] == ']' {
		return pos + 1, nil
	}
	arrIdx := int32(0)
	endEdge := node.edgeStart + node.edgeCount
	for {
		childIdx := int32(-1)
		for ei := node.edgeStart; ei < endEdge; ei++ {
			if p.trieEdges[ei].arrayIdx == arrIdx {
				childIdx = p.trieEdges[ei].child
				break
			}
		}
		var err error
		if childIdx < 0 {
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
		} else {
			child := &p.trieNodes[childIdx]
			vStart := pos
			if child.edgeCount > 0 && raw[pos] == '{' {
				pos, err = p.extractObject(raw, pos, childIdx, depth+1, sc)
			} else if child.edgeCount > 0 && raw[pos] == '[' {
				pos, err = p.extractArray(raw, pos, childIdx, depth+1, sc)
			} else {
				pos, err = skipJSONValue(raw, pos, depth+1)
			}
			if err != nil {
				return 0, err
			}
			if child.leafCol >= 0 {
				col := uint(child.leafCol)
				sc.vals[col] = vibejson.RawValue{Src: raw[vStart:pos]}
				sc.presentMask |= uint64(1) << col
			}
		}
		arrIdx++
		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == ',' {
			pos = skipJSONWS(raw, pos+1)
			continue
		}
		if raw[pos] == ']' {
			return pos + 1, nil
		}
		return 0, ErrExactPlanMalformedJSON
	}
}

// ComputeChangedMask compares extracted old and new fields and returns the
// 64-bit mask of columns whose presence or raw JSON bytes changed.
func (p *ExactIndexPlan) ComputeChangedMask(oldSc, newSc *ExactExtractScratch) uint64 {
	changed := oldSc.presentMask ^ newSc.presentMask
	both := oldSc.presentMask & newSc.presentMask
	for both != 0 {
		c := bits.TrailingZeros64(both)
		if !bytes.Equal(oldSc.vals[c].Bytes(), newSc.vals[c].Bytes()) {
			changed |= uint64(1) << uint(c)
		}
		both &= both - 1
	}
	return changed
}

// --- Zero-alloc pure-Go JSON scanning helpers (fail-closed) ---

func skipJSONWS(raw []byte, pos int) int {
	if pos < len(raw) && raw[pos] > ' ' {
		return pos
	}
	for pos < len(raw) {
		switch raw[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}
	return pos
}

func readJSONKey(raw []byte, pos int, keyBuf *[]byte) ([]byte, int, error) {
	if end, ok := scanPlainASCIIStringSWAR(raw, pos); ok {
		return raw[pos+1 : end-1], end, nil
	}
	pos++ // skip opening '"'
	start := pos
	escaped := false
	for pos < len(raw) {
		c := raw[pos]
		if c == '"' {
			if !escaped {
				return raw[start:pos], pos + 1, nil
			}
			out, err := unescapeJSONString(raw[start:pos], keyBuf)
			return out, pos + 1, err
		}
		if c == '\\' {
			escaped = true
			pos += 2
			continue
		}
		if c < 0x20 {
			return nil, 0, ErrExactPlanMalformedJSON
		}
		pos++
	}
	return nil, 0, ErrExactPlanMalformedJSON
}

func unescapeJSONString(src []byte, dst *[]byte) ([]byte, error) {
	out := (*dst)[:0]
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c != '\\' {
			if c < 0x20 {
				return nil, ErrExactPlanMalformedJSON
			}
			out = append(out, c)
			continue
		}
		i++
		if i >= len(src) {
			return nil, ErrExactPlanMalformedJSON
		}
		switch src[i] {
		case '"', '\\', '/':
			out = append(out, src[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+4 >= len(src) {
				return nil, ErrExactPlanMalformedJSON
			}
			r1, ok := exactParseHex4(src[i+1 : i+5])
			if !ok {
				return nil, ErrExactPlanMalformedJSON
			}
			i += 4
			if utf16.IsSurrogate(rune(r1)) {
				if r1 >= 0xdc00 || i+6 >= len(src) || src[i+1] != '\\' || src[i+2] != 'u' {
					return nil, ErrExactPlanMalformedJSON
				}
				r2, ok := exactParseHex4(src[i+3 : i+7])
				if !ok || r2 < 0xdc00 || r2 > 0xdfff {
					return nil, ErrExactPlanMalformedJSON
				}
				i += 6
				out = utf8.AppendRune(out, utf16.DecodeRune(rune(r1), rune(r2)))
			} else {
				out = utf8.AppendRune(out, rune(r1))
			}
		default:
			return nil, ErrExactPlanMalformedJSON
		}
	}
	*dst = out
	return out, nil
}

func exactParseHex4(b []byte) (uint16, bool) {
	var v uint16
	for i := range 4 {
		c := b[i]
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			v |= uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= uint16(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

func skipJSONString(raw []byte, pos int) (int, error) {
	if end, ok := scanPlainASCIIStringSWAR(raw, pos); ok {
		return end, nil
	}
	pos++ // skip opening '"'
	for pos < len(raw) {
		c := raw[pos]
		if c == '"' {
			return pos + 1, nil
		}
		if c == '\\' {
			pos += 2
			continue
		}
		if c < 0x20 {
			return 0, ErrExactPlanMalformedJSON
		}
		pos++
	}
	return 0, ErrExactPlanMalformedJSON
}

func skipJSONValue(raw []byte, pos, depth int) (int, error) {
	if depth >= MaxExactTrieDepth || pos >= len(raw) {
		return 0, ErrExactPlanMalformedJSON
	}
	switch raw[pos] {
	case '"':
		return skipJSONString(raw, pos)
	case '{':
		pos++
		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == '}' {
			return pos + 1, nil
		}
		for {
			if pos >= len(raw) || raw[pos] != '"' {
				return 0, ErrExactPlanMalformedJSON
			}
			var err error
			pos, err = skipJSONString(raw, pos)
			if err != nil {
				return 0, err
			}
			pos = skipJSONWS(raw, pos)
			if pos >= len(raw) || raw[pos] != ':' {
				return 0, ErrExactPlanMalformedJSON
			}
			pos = skipJSONWS(raw, pos+1)
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
			pos = skipJSONWS(raw, pos)
			if pos >= len(raw) {
				return 0, ErrExactPlanMalformedJSON
			}
			if raw[pos] == ',' {
				pos = skipJSONWS(raw, pos+1)
				continue
			}
			if raw[pos] == '}' {
				return pos + 1, nil
			}
			return 0, ErrExactPlanMalformedJSON
		}
	case '[':
		pos++
		pos = skipJSONWS(raw, pos)
		if pos >= len(raw) {
			return 0, ErrExactPlanMalformedJSON
		}
		if raw[pos] == ']' {
			return pos + 1, nil
		}
		for {
			var err error
			pos, err = skipJSONValue(raw, pos, depth+1)
			if err != nil {
				return 0, err
			}
			pos = skipJSONWS(raw, pos)
			if pos >= len(raw) {
				return 0, ErrExactPlanMalformedJSON
			}
			if raw[pos] == ',' {
				pos = skipJSONWS(raw, pos+1)
				continue
			}
			if raw[pos] == ']' {
				return pos + 1, nil
			}
			return 0, ErrExactPlanMalformedJSON
		}
	case 't':
		if pos+4 <= len(raw) && string(raw[pos:pos+4]) == "true" {
			return pos + 4, nil
		}
		return 0, ErrExactPlanMalformedJSON
	case 'f':
		if pos+5 <= len(raw) && string(raw[pos:pos+5]) == "false" {
			return pos + 5, nil
		}
		return 0, ErrExactPlanMalformedJSON
	case 'n':
		if pos+4 <= len(raw) && string(raw[pos:pos+4]) == "null" {
			return pos + 4, nil
		}
		return 0, ErrExactPlanMalformedJSON
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		if raw[pos] == '-' {
			pos++
		}
		for pos < len(raw) && raw[pos] >= '0' && raw[pos] <= '9' {
			pos++
		}
		if pos < len(raw) {
			switch raw[pos] {
			case '-', '+', '.', 'e', 'E':
				for pos < len(raw) {
					switch raw[pos] {
					case '-', '+', '.', 'e', 'E', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
						pos++
					default:
						return pos, nil
					}
				}
			}
		}
		return pos, nil
	default:
		return 0, ErrExactPlanMalformedJSON
	}
}
