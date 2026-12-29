package durable

import (
	"bytes"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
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

func (p *ExactIndexPlan) extractChildValue(raw []byte, pos int, childIdx int32, depth int, sc *ExactExtractScratch) (int, error) {
	if childIdx < 0 {
		return skipJSONValue(raw, pos, depth+1)
	}
	child := &p.trieNodes[childIdx]
	vStart := pos
	var err error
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
	return pos, nil
}

func (p *ExactIndexPlan) extractObject(raw []byte, pos int, nodeIdx int32, depth int, sc *ExactExtractScratch) (int, error) {
	if depth >= MaxExactTrieDepth {
		return 0, ErrExactPlanMalformedJSON
	}
	node := &p.trieNodes[nodeIdx]
	pos = skipJSONWS(raw, pos+1)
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
		childIdx := int32(-1)
		if node.lenMask&exactTokLenBit(len(keyBytes)) != 0 {
			if node.hashMask != 0 {
				slot := exactHash(keyBytes) & node.hashMask
				for {
					entry := p.edgeHash[node.hashOff+slot]
					if entry == 0 {
						break
					}
					e := &p.trieEdges[entry-1]
					if bytes.Equal(p.tokenArena[e.tokOff:e.tokOff+e.tokLen], keyBytes) {
						childIdx = e.child
						break
					}
					slot = (slot + 1) & node.hashMask
				}
			} else {
				for ei := node.edgeStart; ei < node.edgeStart+node.edgeCount; ei++ {
					e := &p.trieEdges[ei]
					if bytes.Equal(p.tokenArena[e.tokOff:e.tokOff+e.tokLen], keyBytes) {
						childIdx = e.child
						break
					}
				}
			}
		}
		pos, err = p.extractChildValue(raw, pos, childIdx, depth, sc)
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
}

func (p *ExactIndexPlan) extractArray(raw []byte, pos int, nodeIdx int32, depth int, sc *ExactExtractScratch) (int, error) {
	if depth >= MaxExactTrieDepth {
		return 0, ErrExactPlanMalformedJSON
	}
	node := &p.trieNodes[nodeIdx]
	pos = skipJSONWS(raw, pos+1)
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
		pos, err = p.extractChildValue(raw, pos, childIdx, depth, sc)
		if err != nil {
			return 0, err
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
	return storeio.SkipJSONWS(raw, pos)
}

func readJSONKey(raw []byte, pos int, keyBuf *[]byte) ([]byte, int, error) {
	if end, ok := storeio.ScanPlainASCIIString(raw, pos); ok {
		return raw[pos+1 : end-1], end, nil
	}
	end, hasEsc, ok := storeio.ScanJSONString(raw, pos, len(raw), true)
	if !ok {
		return nil, 0, ErrExactPlanMalformedJSON
	}
	inner := raw[pos+1 : end-1]
	if !hasEsc {
		return inner, end, nil
	}
	out, ok := storeio.UnescapeJSONStringInto(inner, (*keyBuf)[:0], true)
	if !ok {
		return nil, 0, ErrExactPlanMalformedJSON
	}
	*keyBuf = out
	return out, end, nil
}

func skipJSONString(raw []byte, pos int) (int, error) {
	if end, ok := storeio.ScanPlainASCIIString(raw, pos); ok {
		return end, nil
	}
	end, _, ok := storeio.ScanJSONString(raw, pos, len(raw), true)
	if !ok {
		return 0, ErrExactPlanMalformedJSON
	}
	return end, nil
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
