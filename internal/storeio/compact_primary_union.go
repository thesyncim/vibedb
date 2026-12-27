package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
)

const (
	compactPrimaryHasUnion   = 1 << 2
	compactShapeUnion        = 1
	compactShapeUnionDictTpl = 3

	unionMaskRaw        = 0
	unionMaskDict       = 1
	unionMaskAllPresent = 2
	unionFlagHasKV      = 0x80
	unionKVThreshold    = 4

	compactUnionMaxCols = 4096
)

func parseASCIIUint(b []byte) (int, bool) {
	if len(b) == 0 {
		return 0, false
	}
	n := 0
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := int(c - '0')
		if n > (math.MaxInt-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

type compactPrimaryUnionView struct {
	rows         int
	cols         int
	maskMode     uint8
	hasKV        bool
	varCols      int
	varMaskBytes int
	dictCount    int
	dictWidth    int
	keyData      []byte
	always       []byte
	dictTable    []byte
	maskCodes    []byte // raw masks when maskMode==unionMaskRaw; packed codes when unionMaskDict
	streamRaw    []byte
}

func (v *CompactPrimaryStripeView) isUnionShape(shape int) bool {
	if v == nil || !v.hasUnion || shape < 0 || shape >= v.shapeCount {
		return false
	}
	start := uint32(0)
	if shape != 0 {
		start = binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:])
	}
	end := binary.LittleEndian.Uint32(v.shapeDir[shape*4:])
	if end <= start || uint64(end) > uint64(len(v.shapeData)) || end-start < compactPrimaryShapeHeader {
		return false
	}
	return v.shapeData[start+6] == compactShapeUnion || v.shapeData[start+6] == compactShapeUnionDictTpl
}

func (v *CompactPrimaryStripeView) unionShapeEntry(shape int) (compactPrimaryUnionView, bool) {
	if v == nil || !v.hasUnion || shape < 0 || shape >= v.shapeCount {
		return compactPrimaryUnionView{}, false
	}
	start := uint32(0)
	if shape != 0 {
		start = binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:])
	}
	end := binary.LittleEndian.Uint32(v.shapeDir[shape*4:])
	if end <= start || uint64(end) > uint64(len(v.shapeData)) {
		return compactPrimaryUnionView{}, false
	}
	raw := v.shapeData[start:end]
	if len(raw) < compactPrimaryShapeHeader || (raw[6] != compactShapeUnion && raw[6] != compactShapeUnionDictTpl) {
		return compactPrimaryUnionView{}, false
	}
	rows := int(binary.LittleEndian.Uint32(raw))
	cols := int(binary.LittleEndian.Uint16(raw[4:]))
	maskMode := raw[7] & 0x7f
	hasKV := raw[7]&unionFlagHasKV != 0
	templateBytes := int(binary.LittleEndian.Uint32(raw[8:]))
	streamBytes := int(binary.LittleEndian.Uint32(raw[12:]))
	if rows < 1 || cols > compactUnionMaxCols || maskMode > unionMaskAllPresent ||
		uint64(compactPrimaryShapeHeader)+uint64(templateBytes)+uint64(streamBytes) != uint64(len(raw)) {
		return compactPrimaryUnionView{}, false
	}
	tmpl := raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+templateBytes]
	allMaskBytes := (cols + 7) / 8
	var keyData, always, rest []byte
	if raw[6] == compactShapeUnionDictTpl {
		if !v.hasTableDict || v.dict == nil || len(tmpl) < 2 {
			return compactPrimaryUnionView{}, false
		}
		tplID := binary.LittleEndian.Uint16(tmpl[:2])
		shared, ok := v.dict.Template(tplID)
		if !ok || len(shared) < 4 {
			return compactPrimaryUnionView{}, false
		}
		keyLen := int(binary.LittleEndian.Uint32(shared))
		if keyLen < 0 || 4+keyLen+allMaskBytes != len(shared) {
			return compactPrimaryUnionView{}, false
		}
		keyData = shared[4 : 4+keyLen]
		always = shared[4+keyLen:]
		rest = tmpl[2:]
	} else {
		if templateBytes < 4 {
			return compactPrimaryUnionView{}, false
		}
		keyLen := int(binary.LittleEndian.Uint32(tmpl))
		if keyLen < 0 || 4+keyLen > len(tmpl) {
			return compactPrimaryUnionView{}, false
		}
		keyData = tmpl[4 : 4+keyLen]
		rest = tmpl[4+keyLen:]
		if len(rest) < allMaskBytes {
			return compactPrimaryUnionView{}, false
		}
		always = rest[:allMaskBytes]
		rest = rest[allMaskBytes:]
	}
	if cols&7 != 0 && always[len(always)-1]>>uint(cols&7) != 0 {
		return compactPrimaryUnionView{}, false
	}
	alwaysCount := 0
	for _, b := range always {
		alwaysCount += bits.OnesCount8(b)
	}
	varCols := cols - alwaysCount
	varMaskBytes := (varCols + 7) / 8
	u := compactPrimaryUnionView{
		rows:         rows,
		cols:         cols,
		maskMode:     maskMode,
		hasKV:        hasKV,
		varCols:      varCols,
		varMaskBytes: varMaskBytes,
		keyData:      keyData,
		always:       always,
		streamRaw:    raw[compactPrimaryShapeHeader+templateBytes:],
	}
	switch maskMode {
	case unionMaskAllPresent:
		if varCols != 0 || len(rest) != 0 {
			return compactPrimaryUnionView{}, false
		}
	case unionMaskRaw:
		want := rows * varMaskBytes
		if varCols == 0 || len(rest) != want {
			return compactPrimaryUnionView{}, false
		}
		u.maskCodes = rest
	case unionMaskDict:
		if varCols == 0 || len(rest) < 2 {
			return compactPrimaryUnionView{}, false
		}
		dictCount := int(binary.LittleEndian.Uint16(rest))
		if dictCount < 2 || dictCount > rows {
			return compactPrimaryUnionView{}, false
		}
		dictWidth := bits.Len(uint(dictCount - 1))
		dictBytes := dictCount * varMaskBytes
		codeBytes := (rows*dictWidth + 7) / 8
		if 2+dictBytes+codeBytes != len(rest) {
			return compactPrimaryUnionView{}, false
		}
		u.dictCount = dictCount
		u.dictWidth = dictWidth
		u.dictTable = rest[2 : 2+dictBytes]
		u.maskCodes = rest[2+dictBytes:]
	default:
		return compactPrimaryUnionView{}, false
	}
	return u, true
}

func (u *compactPrimaryUnionView) rowMask(row int) []byte {
	switch u.maskMode {
	case unionMaskRaw:
		off := row * u.varMaskBytes
		return u.maskCodes[off : off+u.varMaskBytes]
	case unionMaskDict:
		code := int(compactReadBits(u.maskCodes, row*u.dictWidth, u.dictWidth))
		off := code * u.varMaskBytes
		return u.dictTable[off : off+u.varMaskBytes]
	default:
		return nil
	}
}

func (u *compactPrimaryUnionView) colAlways(col int) bool {
	return u.always[col>>3]&(byte(1)<<uint(col&7)) != 0
}

func (u *compactPrimaryUnionView) bitAt(mask []byte, varIdx int) bool {
	return mask[varIdx>>3]&(byte(1)<<uint(varIdx&7)) != 0
}

func (u *compactPrimaryUnionView) nextKey(keyCursor int) (quoted []byte, next int, ok bool) {
	length, n, valid := readCompactUvarint(u.keyData[keyCursor:])
	if !valid || n <= 0 || n > len(u.keyData)-keyCursor || length > uint64(len(u.keyData)-keyCursor-n) {
		return nil, 0, false
	}
	start := keyCursor + n
	end := start + int(length)
	quoted = u.keyData[start:end]
	if len(quoted) < 2 || quoted[0] != '"' || quoted[len(quoted)-1] != '"' {
		return nil, 0, false
	}
	return quoted, end, true
}

func (v *CompactPrimaryStripeView) validateUnionShape(shape, expectedRows int) error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact union stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	u, ok := v.unionShapeEntry(shape)
	if !ok || u.rows != expectedRows {
		return corrupt("header")
	}
	// Validate keys: strictly sorted in unquoted UTF-8 order, valid JSON strings.
	var prevUnquoted []byte
	var prevBuf, curBuf [256]byte
	keyCursor := 0
	for col := range u.cols {
		quoted, next, valid := u.nextKey(keyCursor)
		if !valid {
			return corrupt("key")
		}
		keyCursor = next
		unquoted, valid := unquoteUnionKey(quoted, curBuf[:0])
		if !valid {
			return corrupt("key escape")
		}
		if col > 0 && bytes.Compare(prevUnquoted, unquoted) >= 0 {
			return corrupt("key order")
		}
		if len(unquoted) <= len(prevBuf) {
			prevUnquoted = prevBuf[:copy(prevBuf[:], unquoted)]
		} else {
			prevUnquoted = bytes.Clone(unquoted)
		}
	}
	if keyCursor != len(u.keyData) {
		return corrupt("key length")
	}
	// Validate masks and trailing zero bits.
	tailShift := uint(u.varCols & 7)
	switch u.maskMode {
	case unionMaskRaw:
		if tailShift != 0 {
			for r := range u.rows {
				if u.maskCodes[r*u.varMaskBytes+u.varMaskBytes-1]>>tailShift != 0 {
					return corrupt("raw mask tail")
				}
			}
		}
	case unionMaskDict:
		if tailShift != 0 {
			for d := range u.dictCount {
				if u.dictTable[d*u.varMaskBytes+u.varMaskBytes-1]>>tailShift != 0 {
					return corrupt("dict mask tail")
				}
			}
		}
		for r := range u.rows {
			if code := int(compactReadBits(u.maskCodes, r*u.dictWidth, u.dictWidth)); code >= u.dictCount {
				return corrupt("dict mask code")
			}
		}
		if usedBits := u.rows * u.dictWidth; usedBits&7 != 0 {
			if u.maskCodes[len(u.maskCodes)-1]>>uint(usedBits&7) != 0 {
				return corrupt("dict code tail")
			}
		}
	}
	// Validate each column stream's count matches its exact presence popcount.
	streamRaw := u.streamRaw
	varIdx := 0
	for col := range u.cols {
		pop := u.rows
		if !u.colAlways(col) {
			pop = 0
			for r := range u.rows {
				if u.bitAt(u.rowMask(r), varIdx) {
					pop++
				}
			}
			varIdx++
		}
		if pop < 1 || pop > u.rows {
			return corrupt("column popcount")
		}
		stream, err := openCompactStreamWithDict(streamRaw, v.dict)
		if err != nil || stream.count != pop || stream.kind == compactStreamRankAffine ||
			(stream.kind == compactStreamStructural && v.payload[11]&compactPrimaryHasStructural == 0) ||
			(stream.kind == compactStreamDictFSST && v.payload[11]&compactPrimaryHasTableDict == 0) {
			return corrupt("column stream")
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	if varIdx != u.varCols {
		return corrupt("stream length")
	}
	if !u.hasKV {
		if len(streamRaw) != 0 {
			return corrupt("stream length")
		}
		return nil
	}
	kv, ok := openUnionKVWithDict(streamRaw, u.rows, v.dict)
	if !ok {
		return corrupt("kv bag")
	}
	if v.payload[11]&compactPrimaryHasStructural == 0 &&
		(kv.counts.kind == compactStreamStructural || kv.keys.kind == compactStreamStructural || kv.vals.kind == compactStreamStructural) {
		return corrupt("kv structural header flag")
	}
	if v.payload[11]&compactPrimaryHasTableDict == 0 &&
		(kv.counts.kind == compactStreamDictFSST || kv.keys.kind == compactStreamDictFSST || kv.vals.kind == compactStreamDictFSST) {
		return corrupt("kv table dict header flag")
	}
	// Verify per-row KV counts sum to kvTotal and keys inside each row are
	// valid JSON strings strictly sorted in unquoted UTF-8 order.
	var countBuf [32]byte
	var keyBuf, unqBuf [256]byte
	pos := 0
	for r := range u.rows {
		cntBytes, valid := kv.counts.appendValue(countBuf[:0], r)
		if !valid {
			return corrupt("kv count")
		}
		cnt, ok := parseASCIIUint(cntBytes)
		if !ok || cnt < 0 || pos+cnt > kv.total {
			return corrupt("kv count bounds")
		}
		var prevUnq []byte
		for j := range cnt {
			kq, valid := kv.keys.appendValue(keyBuf[:0], pos+j)
			if !valid {
				return corrupt("kv key")
			}
			ku, valid := unquoteUnionKey(kq, unqBuf[:0])
			if !valid {
				return corrupt("kv key escape")
			}
			if j > 0 && bytes.Compare(prevUnq, ku) >= 0 {
				return corrupt("kv key order")
			}
			if len(ku) <= len(prevBuf) {
				prevUnq = prevBuf[:copy(prevBuf[:], ku)]
			} else {
				prevUnq = bytes.Clone(ku)
			}
		}
		pos += cnt
	}
	if pos != kv.total {
		return corrupt("kv total mismatch")
	}
	return nil
}

type unionKVView struct {
	total  int
	counts compactStreamView
	keys   compactStreamView
	vals   compactStreamView
}

func openUnionKVWithDict(raw []byte, rows int, dict *TableDict) (unionKVView, bool) {
	if len(raw) < 4 {
		return unionKVView{}, false
	}
	total := int(binary.LittleEndian.Uint32(raw))
	if total < unionKVThreshold {
		return unionKVView{}, false
	}
	rest := raw[4:]
	counts, ok := admittedCompactStreamWithDict(rest, dict)
	if !ok || counts.count != rows || counts.kind == compactStreamRankAffine {
		return unionKVView{}, false
	}
	rest = rest[counts.encoded:]
	keys, ok := admittedCompactStreamWithDict(rest, dict)
	if !ok || keys.count != total || keys.kind == compactStreamRankAffine {
		return unionKVView{}, false
	}
	rest = rest[keys.encoded:]
	vals, ok := admittedCompactStreamWithDict(rest, dict)
	if !ok || vals.count != total || vals.kind == compactStreamRankAffine {
		return unionKVView{}, false
	}
	if len(rest[vals.encoded:]) != 0 {
		return unionKVView{}, false
	}
	return unionKVView{total: total, counts: counts, keys: keys, vals: vals}, true
}

func (kv *unionKVView) rowRange(row int) (start, count int, ok bool) {
	var buf [32]byte
	for r := range row {
		b, valid := kv.counts.appendValue(buf[:0], r)
		if !valid {
			return 0, 0, false
		}
		c, ok := parseASCIIUint(b)
		if !ok || c < 0 {
			return 0, 0, false
		}
		start += c
	}
	b, valid := kv.counts.appendValue(buf[:0], row)
	if !valid {
		return 0, 0, false
	}
	count, ok = parseASCIIUint(b)
	if !ok || count < 0 || start+count > kv.total {
		return 0, 0, false
	}
	return start, count, true
}

func (v *CompactPrimaryStripeView) appendValueUnion(dst []byte, shape, ordinal int) ([]byte, bool) {
	u, ok := v.unionShapeEntry(shape)
	if !ok || ordinal < 0 || ordinal >= u.rows {
		return dst, false
	}
	if u.hasKV {
		return v.appendValueUnionKV(dst, &u, ordinal)
	}
	start := len(dst)
	dst = append(dst, '{')
	mask := u.rowMask(ordinal)
	keyCursor := 0
	streamRaw := u.streamRaw
	varIdx := 0
	wrote := 0
	for col := range u.cols {
		quoted, nextKey, valid := u.nextKey(keyCursor)
		if !valid {
			return dst[:start], false
		}
		keyCursor = nextKey
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		streamRaw = streamRaw[stream.encoded:]
		always := u.colAlways(col)
		present := always
		if !always {
			present = u.bitAt(mask, varIdx)
		}
		if present {
			denseOrd := ordinal
			if !always {
				denseOrd = u.denseOrdinal(ordinal, varIdx)
			}
			if wrote > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, quoted...)
			dst = append(dst, ':')
			dst, ok = stream.appendValue(dst, denseOrd)
			if !ok {
				return dst[:start], false
			}
			wrote++
		}
		if !always {
			varIdx++
		}
	}
	return append(dst, '}'), true
}

func (v *CompactPrimaryStripeView) appendValueUnionKV(dst []byte, u *compactPrimaryUnionView, ordinal int) ([]byte, bool) {
	start := len(dst)
	// Skip dense streams to reach the KV bag trailer.
	kvRaw := u.streamRaw
	for range u.cols {
		stream, admitted := admittedCompactStreamWithDict(kvRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		kvRaw = kvRaw[stream.encoded:]
	}
	kv, ok := openUnionKVWithDict(kvRaw, u.rows, v.dict)
	if !ok {
		return dst[:start], false
	}
	kvStart, kvCount, ok := kv.rowRange(ordinal)
	if !ok {
		return dst[:start], false
	}
	var kvKeyBuf, kvUnqBuf, colUnqBuf [256]byte
	kvAt := 0
	var kvQuoted, kvUnq []byte
	loadKV := func() bool {
		if kvAt >= kvCount {
			kvQuoted, kvUnq = nil, nil
			return true
		}
		var valid bool
		kvQuoted, valid = kv.keys.appendValue(kvKeyBuf[:0], kvStart+kvAt)
		if !valid {
			return false
		}
		kvUnq, valid = unquoteUnionKey(kvQuoted, kvUnqBuf[:0])
		return valid
	}
	if !loadKV() {
		return dst[:start], false
	}
	dst = append(dst, '{')
	mask := u.rowMask(ordinal)
	keyCursor := 0
	streamRaw := u.streamRaw
	varIdx := 0
	wrote := 0
	for col := range u.cols {
		quoted, nextKey, valid := u.nextKey(keyCursor)
		if !valid {
			return dst[:start], false
		}
		keyCursor = nextKey
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		streamRaw = streamRaw[stream.encoded:]
		always := u.colAlways(col)
		present := always
		if !always {
			present = u.bitAt(mask, varIdx)
		}
		if present {
			colUnq, valid := unquoteUnionKey(quoted, colUnqBuf[:0])
			if !valid {
				return dst[:start], false
			}
			for kvAt < kvCount && bytes.Compare(kvUnq, colUnq) < 0 {
				if wrote > 0 {
					dst = append(dst, ',')
				}
				dst = append(dst, kvQuoted...)
				dst = append(dst, ':')
				dst, valid = kv.vals.appendValue(dst, kvStart+kvAt)
				if !valid {
					return dst[:start], false
				}
				wrote++
				kvAt++
				if !loadKV() {
					return dst[:start], false
				}
			}
			denseOrd := ordinal
			if !always {
				denseOrd = u.denseOrdinal(ordinal, varIdx)
			}
			if wrote > 0 {
				dst = append(dst, ',')
			}
			dst = append(dst, quoted...)
			dst = append(dst, ':')
			dst, valid = stream.appendValue(dst, denseOrd)
			if !valid {
				return dst[:start], false
			}
			wrote++
		}
		if !always {
			varIdx++
		}
	}
	for kvAt < kvCount {
		var valid bool
		if wrote > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, kvQuoted...)
		dst = append(dst, ':')
		dst, valid = kv.vals.appendValue(dst, kvStart+kvAt)
		if !valid {
			return dst[:start], false
		}
		wrote++
		kvAt++
		if !loadKV() {
			return dst[:start], false
		}
	}
	return append(dst, '}'), true
}

func (v *CompactPrimaryStripeView) valueLengthUnion(shape, ordinal int) (int, bool) {
	u, ok := v.unionShapeEntry(shape)
	if !ok || ordinal < 0 || ordinal >= u.rows {
		return 0, false
	}
	mask := u.rowMask(ordinal)
	keyCursor := 0
	streamRaw := u.streamRaw
	varIdx := 0
	length := 2 // '{' and '}'
	wrote := 0
	for col := range u.cols {
		quoted, nextKey, valid := u.nextKey(keyCursor)
		if !valid {
			return 0, false
		}
		keyCursor = nextKey
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return 0, false
		}
		streamRaw = streamRaw[stream.encoded:]
		always := u.colAlways(col)
		present := always
		if !always {
			present = u.bitAt(mask, varIdx)
		}
		if present {
			denseOrd := ordinal
			if !always {
				denseOrd = u.denseOrdinal(ordinal, varIdx)
			}
			if wrote > 0 {
				length++
			}
			length += len(quoted) + 1
			valLen, _, valid := compactProjectionValueLen(stream, denseOrd)
			if !valid {
				return 0, false
			}
			length += valLen
			wrote++
		}
		if !always {
			varIdx++
		}
	}
	if u.hasKV {
		kv, valid := openUnionKVWithDict(streamRaw, u.rows, v.dict)
		if !valid {
			return 0, false
		}
		kvStart, kvCount, valid := kv.rowRange(ordinal)
		if !valid {
			return 0, false
		}
		for j := range kvCount {
			if wrote > 0 {
				length++
			}
			kl, _, okK := compactProjectionValueLen(kv.keys, kvStart+j)
			vl, _, okV := compactProjectionValueLen(kv.vals, kvStart+j)
			if !okK || !okV {
				return 0, false
			}
			length += kl + 1 + vl
			wrote++
		}
	}
	return length, true
}

func (u *compactPrimaryUnionView) denseOrdinal(row, varIdx int) int {
	byteOff := varIdx >> 3
	bit := byte(1) << uint(varIdx&7)
	count := 0
	if u.maskMode == unionMaskRaw {
		stride := u.varMaskBytes
		off := byteOff
		for range row {
			if u.maskCodes[off]&bit != 0 {
				count++
			}
			off += stride
		}
		return count
	}
	for r := range row {
		if u.rowMask(r)[byteOff]&bit != 0 {
			count++
		}
	}
	return count
}
