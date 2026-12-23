package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"unicode/utf8"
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

type unionMember struct {
	keyStart, keyEnd uint32
	valStart, valEnd uint32
}

type unionKeyEntry struct {
	quoted   []byte
	unquoted []byte
}

type unionKeySpan struct {
	qStart, qEnd uint32
	uStart, uEnd uint32
}

type compactPrimaryUnionScratch struct {
	payload      []byte
	eligible     []bool
	shapeRemap   []int32
	shapeCounts  []int
	counts       []uint16
	shapeEnds    []uint16
	shapeOrder   []uint16
	shapeCodes   []byte
	overflow     []byte
	members      []unionMember
	rowMemStart  []uint32
	rowMemEnd    []uint32
	keyHeap      []byte
	keySpans     []unionKeySpan
	keyBuckets   []int32
	keys         []unionKeyEntry
	unquotedHeap []byte
	order        []int
	oldToNew     []uint16
	unionRows    []int
	denseMap     []int
	rowCols      []uint16 // column id for each member in union rows
	colPop       []int
	varIndex     []int // col -> variable bit index (-1 if always present)
	always       []byte
	rawMasks     []byte
	dictMasks    []byte
	dictBuckets  []int32
	dictCodes    []byte
	dictCodeList []uint16
	denseValues  [][]byte
	colOffsets   []int
	cursor       []int
	kvCountsRaw  [][]byte
	kvKeysRaw    [][]byte
	kvValsRaw    [][]byte
	kvCountArena []byte
	kvCountEnds  []uint32
	colStreamOff []int
	keyBlock     []byte
}

func hashUnionBytes(b []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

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

func resetUnionBuckets(buf []int32, entries int) []int32 {
	size := 16
	target := entries*2 + 16
	for size < target {
		size <<= 1
	}
	buf = slices.Grow(buf[:0], size)[:size]
	for i := range buf {
		buf[i] = -1
	}
	return buf
}

func (u *compactPrimaryUnionScratch) lookupKey(unquoted []byte) int {
	mask := uint64(len(u.keyBuckets) - 1)
	idx := hashUnionBytes(unquoted) & mask
	for {
		slot := u.keyBuckets[idx]
		if slot < 0 {
			return -1
		}
		ks := u.keySpans[slot]
		if bytes.Equal(u.unquotedHeap[ks.uStart:ks.uEnd], unquoted) {
			return int(slot)
		}
		idx = (idx + 1) & mask
	}
}

func (u *compactPrimaryUnionScratch) insertKey(quoted, unquoted []byte) int {
	if len(u.keySpans)*2+1 >= len(u.keyBuckets) {
		newSize := len(u.keyBuckets) * 2
		if newSize < 64 {
			newSize = 64
		}
		u.keyBuckets = resetUnionBuckets(u.keyBuckets, newSize/2)
		mask := uint64(len(u.keyBuckets) - 1)
		for i, ks := range u.keySpans {
			idx := hashUnionBytes(u.unquotedHeap[ks.uStart:ks.uEnd]) & mask
			for u.keyBuckets[idx] >= 0 {
				idx = (idx + 1) & mask
			}
			u.keyBuckets[idx] = int32(i)
		}
	}
	mask := uint64(len(u.keyBuckets) - 1)
	idx := hashUnionBytes(unquoted) & mask
	for {
		slot := u.keyBuckets[idx]
		if slot < 0 {
			qStart := uint32(len(u.keyHeap))
			u.keyHeap = append(u.keyHeap, quoted...)
			uStart := uint32(len(u.unquotedHeap))
			u.unquotedHeap = append(u.unquotedHeap, unquoted...)
			id := len(u.keySpans)
			u.keySpans = append(u.keySpans, unionKeySpan{
				qStart: qStart, qEnd: uint32(len(u.keyHeap)),
				uStart: uStart, uEnd: uint32(len(u.unquotedHeap)),
			})
			u.keyBuckets[idx] = int32(id)
			return id
		}
		ks := u.keySpans[slot]
		if bytes.Equal(u.unquotedHeap[ks.uStart:ks.uEnd], unquoted) {
			return int(slot)
		}
		idx = (idx + 1) & mask
	}
}

func (u *compactPrimaryUnionScratch) findOrInsertDictMask(m []byte, varMaskBytes int) uint16 {
	mask := uint64(len(u.dictBuckets) - 1)
	idx := hashUnionBytes(m) & mask
	for {
		slot := u.dictBuckets[idx]
		if slot < 0 {
			code := len(u.dictMasks) / varMaskBytes
			u.dictMasks = append(u.dictMasks, m...)
			u.dictBuckets[idx] = int32(code)
			return uint16(code)
		}
		off := int(slot) * varMaskBytes
		if bytes.Equal(u.dictMasks[off:off+varMaskBytes], m) {
			return uint16(slot)
		}
		idx = (idx + 1) & mask
	}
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
		compactPrimaryShapeHeader+templateBytes+streamBytes != len(raw) {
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

// unquoteUnionKey returns the unquoted UTF-8 bytes of a canonical JSON string.
// For clean keys without backslashes it borrows quoted[1:len-1] directly.
func unquoteUnionKey(quoted, dst []byte) ([]byte, bool) {
	if len(quoted) < 2 || quoted[0] != '"' || quoted[len(quoted)-1] != '"' {
		return nil, false
	}
	inner := quoted[1 : len(quoted)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return inner, utf8.Valid(inner)
	}
	out := dst
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c != '\\' {
			out = append(out, c)
			continue
		}
		i++
		if i >= len(inner) {
			return nil, false
		}
		switch inner[i] {
		case '"', '\\', '/':
			out = append(out, inner[i])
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
			if i+4 >= len(inner) {
				return nil, false
			}
			r1, ok := parseHex4(inner[i+1 : i+5])
			if !ok {
				return nil, false
			}
			i += 4
			if r1 >= 0xD800 && r1 <= 0xDBFF {
				if i+6 >= len(inner) || inner[i+1] != '\\' || inner[i+2] != 'u' {
					return nil, false
				}
				r2, ok := parseHex4(inner[i+3 : i+7])
				if !ok || r2 < 0xDC00 || r2 > 0xDFFF {
					return nil, false
				}
				i += 6
				r1 = 0x10000 + ((r1 - 0xD800) << 10) + (r2 - 0xDC00)
			} else if r1 >= 0xDC00 && r1 <= 0xDFFF {
				return nil, false
			}
			out = utf8.AppendRune(out, r1)
		default:
			return nil, false
		}
	}
	if !utf8.Valid(out[len(dst):]) {
		return nil, false
	}
	return out, true
}

func parseHex4(b []byte) (rune, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v rune
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			v |= rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= rune(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

// scanCanonicalObjectMembers parses top-level "key":value pairs of a canonical
// JSON object without allocating. Keys must be strictly sorted in unquoted
// UTF-8 order. Returns ok=false for non-objects or malformed input.
func scanCanonicalObjectMembers(src []byte, out []unionMember) ([]unionMember, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return out, false
	}
	if len(src) == 2 {
		return out, true
	}
	pos := 1
	end := len(src) - 1
	for {
		if pos >= end || src[pos] != '"' {
			return out, false
		}
		keyStart := pos
		pos = skipJSONString(src, pos, end)
		if pos < 0 || pos >= end || src[pos] != ':' {
			return out, false
		}
		keyEnd := pos
		pos++
		valStart := pos
		pos = skipCanonicalJSONValue(src, pos, end)
		if pos < 0 {
			return out, false
		}
		valEnd := pos
		out = append(out, unionMember{
			keyStart: uint32(keyStart), keyEnd: uint32(keyEnd),
			valStart: uint32(valStart), valEnd: uint32(valEnd),
		})
		if pos == end {
			return out, true
		}
		if src[pos] != ',' {
			return out, false
		}
		pos++
	}
}

func skipJSONString(src []byte, pos, end int) int {
	pos++ // skip opening '"'
	for pos < end {
		c := src[pos]
		if c == '"' {
			return pos + 1
		}
		if c == '\\' {
			pos += 2
			continue
		}
		pos++
	}
	return -1
}

func skipCanonicalJSONValue(src []byte, pos, end int) int {
	if pos >= end {
		return -1
	}
	switch src[pos] {
	case '"':
		return skipJSONString(src, pos, end)
	case '{', '[':
		depth := 1
		pos++
		for pos < end {
			switch src[pos] {
			case '"':
				pos = skipJSONString(src, pos, end)
				if pos < 0 {
					return -1
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return pos + 1
				}
			}
			pos++
		}
		return -1
	default:
		for pos < end && src[pos] != ',' && src[pos] != '}' && src[pos] != ']' {
			pos++
		}
		if pos > end {
			return -1
		}
		return pos
	}
}

// tryBuildUnionStripePayload attempts to merge overlapping top-level JSON
// object shapes into one sparse union shape with dense-only columns and a
// compact presence bitmask. Returns ok=true only when the resulting payload is
// strictly smaller than standardPayload.
func tryBuildUnionStripePayload(
	rowCount, shapeCount, stdShapeCount int,
	hasOverflow bool,
	builder *UnifiedPrimaryLeafBuilder,
	standardPayload []byte,
	dict *TableDict,
) ([]byte, bool, error) {
	scratch := &builder.compact
	prevDict := scratch.stream.tableDict
	scratch.stream.tableDict = dict
	defer func() { scratch.stream.tableDict = prevDict }()
	u := &scratch.union
	u.eligible = slices.Grow(u.eligible[:0], shapeCount)[:shapeCount]
	clear(u.eligible)

	eligibleRows := 0
	eligibleShapes := 0
	singletonShapes := 0
	u.shapeCounts = slices.Grow(u.shapeCounts[:0], shapeCount)[:shapeCount]
	clear(u.shapeCounts)
	shapeCounts := u.shapeCounts
	for row := range rowCount {
		if builder.rows[row].length == math.MaxInt32 {
			// Merge rows store value spans rather than whole canonical documents.
			return standardPayload, false, nil
		}
		if s := int(builder.rows[row].shape); s >= 0 && s < shapeCount {
			shapeCounts[s]++
		}
	}
	for s := range shapeCount {
		plan := &builder.shapes[s]
		// Check first row of shape to see if it's a top-level canonical JSON object.
		firstRow := plan.firstRow
		if firstRow < 0 || firstRow >= rowCount {
			continue
		}
		if _, ov := builder.overflowAt(firstRow); ov {
			continue
		}
		canonical := builder.canonicalOf(firstRow)
		if len(canonical) >= 2 && canonical[0] == '{' && canonical[len(canonical)-1] == '}' {
			u.eligible[s] = true
			eligibleShapes++
			if shapeCounts[s] == 1 {
				singletonShapes++
			}
		}
	}
	// Keep standard VCS1 for dense multi-shape leaves (zero allocs, rank-affine,
	// scalar patches, and direct projection); engage union templates when a leaf
	// has genuine shape sparsity (>= 4 singleton object shapes).
	if eligibleShapes < 2 || singletonShapes < 4 {
		return standardPayload, false, nil
	}

	// Scan all eligible rows' top-level members once.
	u.members = u.members[:0]
	u.rowMemStart = slices.Grow(u.rowMemStart[:0], rowCount)[:rowCount]
	u.rowMemEnd = slices.Grow(u.rowMemEnd[:0], rowCount)[:rowCount]
	u.unquotedHeap = u.unquotedHeap[:0]
	u.keyHeap = u.keyHeap[:0]
	u.keys = u.keys[:0]

	var keyBuf [256]byte
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape < 0 || !u.eligible[shape] {
			continue
		}
		canonical := builder.canonicalOf(row)
		mStart := len(u.members)
		var ok bool
		u.members, ok = scanCanonicalObjectMembers(canonical, u.members)
		if !ok {
			u.eligible[shape] = false
			eligibleShapes--
			if eligibleShapes < 2 {
				return standardPayload, false, nil
			}
			continue
		}
		u.rowMemStart[row] = uint32(mStart)
		u.rowMemEnd[row] = uint32(len(u.members))
		eligibleRows++
	}
	if eligibleRows < 2 || eligibleShapes < 2 {
		return standardPayload, false, nil
	}
	// Recount eligibleRows in case a later row disqualified its shape.
	eligibleRows = 0
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape >= 0 && u.eligible[shape] {
			eligibleRows++
		}
	}
	if eligibleRows < 2 {
		return standardPayload, false, nil
	}

	// Collect unique union keys in canonical unquoted UTF-8 order using
	// scratch-backed indices and an open-addressed hash table (zero allocs).
	u.keySpans = u.keySpans[:0]
	u.keyBuckets = resetUnionBuckets(u.keyBuckets, 32)
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape < 0 || !u.eligible[shape] {
			continue
		}
		canonical := builder.canonicalOf(row)
		mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
		for m := mStart; m < mEnd; m++ {
			quoted := canonical[u.members[m].keyStart:u.members[m].keyEnd]
			unquoted, valid := unquoteUnionKey(quoted, keyBuf[:0])
			if !valid {
				return standardPayload, false, nil
			}
			u.insertKey(quoted, unquoted)
		}
	}
	cols := len(u.keySpans)
	if cols > compactUnionMaxCols {
		return standardPayload, false, nil
	}
	// Sort union keys by unquoted UTF-8 byte order.
	u.order = slices.Grow(u.order[:0], cols)[:cols]
	order := u.order
	for i := range cols {
		order[i] = i
	}
	keySpans := u.keySpans
	slices.SortFunc(order, func(a, b int) int {
		return bytes.Compare(
			u.unquotedHeap[keySpans[a].uStart:keySpans[a].uEnd],
			u.unquotedHeap[keySpans[b].uStart:keySpans[b].uEnd],
		)
	})
	u.oldToNew = slices.Grow(u.oldToNew[:0], cols)[:cols]
	oldToNew := u.oldToNew
	u.keys = slices.Grow(u.keys[:0], cols)[:cols]
	for newCol, oldCol := range order {
		oldToNew[oldCol] = uint16(newCol)
		ks := keySpans[oldCol]
		u.keys[newCol] = unionKeyEntry{
			quoted:   u.keyHeap[ks.qStart:ks.qEnd],
			unquoted: u.unquotedHeap[ks.uStart:ks.uEnd],
		}
	}

	// Build output shape remap: all eligible object shapes collapse into one
	// union shape at index unionOutShape.
	u.shapeRemap = slices.Grow(u.shapeRemap[:0], shapeCount)[:shapeCount]
	unionOutShape := -1
	outShapeCount := 0
	for s := range shapeCount {
		if u.eligible[s] {
			if unionOutShape < 0 {
				unionOutShape = outShapeCount
				outShapeCount++
			}
			u.shapeRemap[s] = int32(unionOutShape)
		} else {
			u.shapeRemap[s] = int32(outShapeCount)
			outShapeCount++
		}
	}

	// Assign union row ordinals and map every member to its sorted column index.
	u.rowCols = slices.Grow(u.rowCols[:0], len(u.members))[:len(u.members)]
	u.colPop = slices.Grow(u.colPop[:0], cols)[:cols]
	clear(u.colPop)
	u.unionRows = slices.Grow(u.unionRows[:0], eligibleRows)[:0]
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape < 0 || !u.eligible[shape] {
			continue
		}
		u.unionRows = append(u.unionRows, row)
		canonical := builder.canonicalOf(row)
		mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
		prevCol := -1
		for m := mStart; m < mEnd; m++ {
			quoted := canonical[u.members[m].keyStart:u.members[m].keyEnd]
			unquoted, _ := unquoteUnionKey(quoted, keyBuf[:0])
			col := int(oldToNew[u.lookupKey(unquoted)])
			if col <= prevCol {
				// Input row was not sorted in unquoted UTF-8 order; decline.
				return standardPayload, false, nil
			}
			prevCol = col
			u.rowCols[m] = uint16(col)
			u.colPop[col]++
		}
	}
	unionRows := u.unionRows
	nUnion := len(unionRows)

	// Separate singleton columns (pop == 1) into a sparse KV bag when there
	// are enough of them to avoid per-key headers, presence bits, and 12-byte
	// stream headers (e.g. dynamic data_keys corpora).
	singletonCols := 0
	for col := range cols {
		if u.colPop[col] == 1 {
			singletonCols++
		}
	}
	hasKV := singletonCols >= unionKVThreshold
	denseCols := cols
	u.denseMap = slices.Grow(u.denseMap[:0], cols)[:cols]
	denseMap := u.denseMap
	if hasKV {
		denseCols = 0
		for col := range cols {
			if u.colPop[col] == 1 {
				denseMap[col] = -1
			} else {
				denseMap[col] = denseCols
				denseCols++
			}
		}
	} else {
		for col := range cols {
			denseMap[col] = col
		}
	}

	// Build always-present bitmap and variable-bit index map for dense columns.
	allMaskBytes := (denseCols + 7) / 8
	u.always = slices.Grow(u.always[:0], allMaskBytes)[:allMaskBytes]
	clear(u.always)
	u.varIndex = slices.Grow(u.varIndex[:0], denseCols)[:denseCols]
	varCols := 0
	for col := range cols {
		dc := denseMap[col]
		if dc < 0 {
			continue
		}
		if u.colPop[col] == nUnion {
			u.always[dc>>3] |= byte(1) << uint(dc&7)
			u.varIndex[dc] = -1
		} else {
			u.varIndex[dc] = varCols
			varCols++
		}
	}
	varMaskBytes := (varCols + 7) / 8

	// Build raw presence bitmasks and check if dictionary mode is smaller.
	maskMode := uint8(unionMaskAllPresent)
	var maskPayload []byte
	var dictCount int
	if varCols > 0 {
		rawBytes := nUnion * varMaskBytes
		u.rawMasks = slices.Grow(u.rawMasks[:0], rawBytes)[:rawBytes]
		clear(u.rawMasks)
		for ord, row := range unionRows {
			base := ord * varMaskBytes
			mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
			for m := mStart; m < mEnd; m++ {
				dc := denseMap[u.rowCols[m]]
				if dc < 0 {
					continue
				}
				if vIdx := u.varIndex[dc]; vIdx >= 0 {
					u.rawMasks[base+(vIdx>>3)] |= byte(1) << uint(vIdx&7)
				}
			}
		}
		maskMode = unionMaskRaw
		maskPayload = u.rawMasks
		// Try dictionary encoding for the row presence masks.
		if varMaskBytes > 0 {
			u.dictBuckets = resetUnionBuckets(u.dictBuckets, nUnion)
			u.dictMasks = u.dictMasks[:0]
			u.dictCodeList = slices.Grow(u.dictCodeList[:0], nUnion)[:nUnion]
			for ord := range nUnion {
				m := u.rawMasks[ord*varMaskBytes : (ord+1)*varMaskBytes]
				u.dictCodeList[ord] = u.findOrInsertDictMask(m, varMaskBytes)
			}
			dictCount = len(u.dictMasks) / varMaskBytes
			if dictCount >= 2 && dictCount < nUnion {
				dictWidth := bits.Len(uint(dictCount - 1))
				codeBytes := (nUnion*dictWidth + 7) / 8
				totalDict := 2 + len(u.dictMasks) + codeBytes
				if totalDict < rawBytes {
					maskMode = unionMaskDict
					u.dictCodes = slices.Grow(u.dictCodes[:0], totalDict)[:totalDict]
					clear(u.dictCodes)
					binary.LittleEndian.PutUint16(u.dictCodes, uint16(dictCount))
					copy(u.dictCodes[2:], u.dictMasks)
					codeDst := u.dictCodes[2+len(u.dictMasks):]
					for ord, code := range u.dictCodeList {
						compactPutBits(codeDst, ord*dictWidth, dictWidth, uint64(code))
					}
					maskPayload = u.dictCodes
				}
			}
		}
	}

	// Build key block for dense columns: uvarint(len(quoted)) + quoted.
	u.keyBlock = u.keyBlock[:0]
	for col := range cols {
		if denseMap[col] < 0 {
			continue
		}
		u.keyBlock = binary.AppendUvarint(u.keyBlock, uint64(len(u.keys[col].quoted)))
		u.keyBlock = append(u.keyBlock, u.keys[col].quoted...)
	}

	// Compute shapeCodes and rankTable for the remapped output shapes.
	shapeWidth := 0
	if hasOverflow {
		shapeWidth = bits.Len(uint(outShapeCount))
	} else if outShapeCount != 0 {
		shapeWidth = bits.Len(uint(outShapeCount - 1))
	}
	shapeCodeBytes := (rowCount*shapeWidth + 7) / 8
	restarts := (rowCount + compactStreamRestart - 1) / compactStreamRestart
	rankBytes := restarts * outShapeCount * 2

	u.counts = slices.Grow(u.counts[:0], outShapeCount)[:outShapeCount]
	clear(u.counts)
	u.shapeCodes = slices.Grow(u.shapeCodes[:0], shapeCodeBytes)[:shapeCodeBytes]
	clear(u.shapeCodes)
	for row := range rowCount {
		s := int(builder.rows[row].shape)
		if s < 0 {
			compactPutBits(u.shapeCodes, row*shapeWidth, shapeWidth, uint64(outShapeCount))
			continue
		}
		out := int(u.shapeRemap[s])
		compactPutBits(u.shapeCodes, row*shapeWidth, shapeWidth, uint64(out))
		u.counts[out]++
	}
	u.shapeEnds = slices.Grow(u.shapeEnds[:0], outShapeCount)[:outShapeCount]
	rowsWithShape := uint16(0)
	for s := range outShapeCount {
		rowsWithShape += u.counts[s]
		u.shapeEnds[s] = rowsWithShape
	}
	u.shapeOrder = slices.Grow(u.shapeOrder[:0], int(rowsWithShape))[:rowsWithShape]
	for s := range outShapeCount {
		if s == 0 {
			u.counts[s] = 0
		} else {
			u.counts[s] = u.shapeEnds[s-1]
		}
	}
	for row := range rowCount {
		s := int(builder.rows[row].shape)
		if s >= 0 {
			out := int(u.shapeRemap[s])
			u.shapeOrder[u.counts[out]] = uint16(row)
			u.counts[out]++
		}
	}

	// Build candidate union payload reusing standard key/slot/overflow/summary/stamp sections.
	stdHeaderSize := compactPrimaryHeaderBytes + 4*stdShapeCount
	stdKeyBytes := int(binary.LittleEndian.Uint32(standardPayload[12:]))
	stdSlotBytes := int(binary.LittleEndian.Uint32(standardPayload[28:]))
	stdShapeCodeBytes := int(binary.LittleEndian.Uint32(standardPayload[16:]))
	stdRankBytes := int(binary.LittleEndian.Uint32(standardPayload[20:]))
	stdShapeBytes := int(binary.LittleEndian.Uint32(standardPayload[24:]))
	stdSummaryCount := int(binary.LittleEndian.Uint16(standardPayload[32:]))
	stdSummaryBytes := int(binary.LittleEndian.Uint32(standardPayload[36:]))
	stdFlags := standardPayload[11]
	stdOverflowStart := stdHeaderSize + stdKeyBytes + stdSlotBytes
	stdOverflowBytes := 0
	if hasOverflow {
		bmBytes := (rowCount + 7) / 8
		bm := standardPayload[stdOverflowStart : stdOverflowStart+bmBytes]
		ovCount := 0
		for _, b := range bm {
			ovCount += bits.OnesCount8(b)
		}
		stdOverflowBytes = bmBytes + ovCount*PageRefSize
	}
	stdKeys := standardPayload[stdHeaderSize : stdHeaderSize+stdKeyBytes]
	stdSlots := standardPayload[stdHeaderSize+stdKeyBytes : stdOverflowStart]
	stdOverflow := standardPayload[stdOverflowStart : stdOverflowStart+stdOverflowBytes]
	stdSummaryStart := stdOverflowStart + stdOverflowBytes + stdShapeCodeBytes + stdRankBytes + stdShapeBytes
	stdTail := standardPayload[stdSummaryStart:] // summary + stamps

	headerBytes := compactPrimaryHeaderBytes + 4*outShapeCount
	u.payload = slices.Grow(u.payload[:0], headerBytes+len(standardPayload))[:headerBytes]
	clear(u.payload)
	payload := u.payload
	copy(payload, compactPrimaryMagic)
	binary.LittleEndian.PutUint32(payload[4:], uint32(rowCount))
	binary.LittleEndian.PutUint16(payload[8:], uint16(outShapeCount))
	payload[10] = byte(shapeWidth)
	payload[11] = (stdFlags &^ (compactPrimaryHasStructural | compactPrimaryHasTableDict)) | compactPrimaryHasUnion
	binary.LittleEndian.PutUint32(payload[12:], uint32(stdKeyBytes))
	binary.LittleEndian.PutUint32(payload[16:], uint32(shapeCodeBytes))
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))
	binary.LittleEndian.PutUint32(payload[28:], uint32(stdSlotBytes))
	binary.LittleEndian.PutUint16(payload[32:], uint16(stdSummaryCount))
	binary.LittleEndian.PutUint32(payload[36:], uint32(stdSummaryBytes))

	payload = append(payload, stdKeys...)
	payload = append(payload, stdSlots...)
	payload = append(payload, stdOverflow...)
	payload = append(payload, u.shapeCodes...)

	clear(u.counts)
	for block := range restarts {
		for s := range outShapeCount {
			var enc [2]byte
			binary.LittleEndian.PutUint16(enc[:], u.counts[s])
			payload = append(payload, enc[:]...)
		}
		first := block * compactStreamRestart
		last := min(first+compactStreamRestart, rowCount)
		for row := first; row < last; row++ {
			s := int(compactReadBits(u.shapeCodes, row*shapeWidth, shapeWidth))
			if s < outShapeCount {
				u.counts[s]++
			}
		}
	}

	// Build dense-only value arrays for each union column in a single pass.
	// Store flat slices per column by counting then filling.
	shapeDataStart := len(payload)
	hasStructural := false
	hasTableDict := false
	var err error
	for out := range outShapeCount {
		if out == unionOutShape {
			entryStart := len(payload)
			var zeroHdr [compactPrimaryShapeHeader]byte
			payload = append(payload, zeroHdr[:]...)
			binary.LittleEndian.PutUint32(payload[entryStart:], uint32(nUnion))
			binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(denseCols))
			payload[entryStart+6] = compactShapeUnion
			modeByte := maskMode
			if hasKV {
				modeByte |= unionFlagHasKV
			}
			payload[entryStart+7] = modeByte

			tmplStart := len(payload)
			var kLenBuf [4]byte
			binary.LittleEndian.PutUint32(kLenBuf[:], uint32(len(u.keyBlock)))
			payload = append(payload, kLenBuf[:]...)
			payload = append(payload, u.keyBlock...)
			payload = append(payload, u.always...)
			if dict != nil {
				if tplID, ok := dict.LookupTemplate(payload[tmplStart:]); ok {
					payload = payload[:tmplStart]
					payload[entryStart+6] = compactShapeUnionDictTpl
					payload = binary.LittleEndian.AppendUint16(payload, tplID)
					hasTableDict = true
				}
			}
			payload = append(payload, maskPayload...)
			binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(len(payload)-tmplStart))

			streamsStart := len(payload)
			// Pre-index member offsets per dense column for O(totalMembers) encoding.
			u.colOffsets = slices.Grow(u.colOffsets[:0], denseCols+1)[:denseCols+1]
			colOffsets := u.colOffsets
			colOffsets[0] = 0
			for col := range cols {
				if dc := denseMap[col]; dc >= 0 {
					colOffsets[dc+1] = colOffsets[dc] + u.colPop[col]
				}
			}
			totalVals := colOffsets[denseCols]
			u.denseValues = slices.Grow(u.denseValues[:0], totalVals)[:totalVals]
			u.cursor = slices.Grow(u.cursor[:0], denseCols)[:denseCols]
			cursor := u.cursor
			copy(cursor, colOffsets[:denseCols])
			if hasKV {
				u.kvCountsRaw = slices.Grow(u.kvCountsRaw[:0], nUnion)[:nUnion]
				u.kvKeysRaw = slices.Grow(u.kvKeysRaw[:0], singletonCols)[:0]
				u.kvValsRaw = slices.Grow(u.kvValsRaw[:0], singletonCols)[:0]
				u.kvCountArena = slices.Grow(u.kvCountArena[:0], nUnion*2)[:0]
				u.kvCountEnds = slices.Grow(u.kvCountEnds[:0], nUnion)[:0]
			}
			for _, row := range unionRows {
				canonical := builder.canonicalOf(row)
				mStart, mEnd := u.rowMemStart[row], u.rowMemEnd[row]
				rowKVCnt := 0
				for m := mStart; m < mEnd; m++ {
					col := u.rowCols[m]
					val := canonical[u.members[m].valStart:u.members[m].valEnd]
					if dc := denseMap[col]; dc >= 0 {
						u.denseValues[cursor[dc]] = val
						cursor[dc]++
					} else {
						u.kvKeysRaw = append(u.kvKeysRaw, canonical[u.members[m].keyStart:u.members[m].keyEnd])
						u.kvValsRaw = append(u.kvValsRaw, val)
						rowKVCnt++
					}
				}
				if hasKV {
					u.kvCountArena = strconv.AppendInt(u.kvCountArena, int64(rowKVCnt), 10)
					u.kvCountEnds = append(u.kvCountEnds, uint32(len(u.kvCountArena)))
				}
			}
			if hasKV {
				prevEnd := uint32(0)
				for ord, end := range u.kvCountEnds {
					u.kvCountsRaw[ord] = u.kvCountArena[prevEnd:end]
					prevEnd = end
				}
			}
			for dc := range denseCols {
				vals := u.denseValues[colOffsets[dc]:colOffsets[dc+1]]
				stream := scratch.stream.encode(vals)
				hasStructural = hasStructural || stream.kind == compactStreamStructural
				hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
				payload, err = stream.appendBinary(payload)
				if err == ErrCommonPrimaryLeafFull {
					return standardPayload, false, nil
				}
				if err != nil {
					return standardPayload, false, err
				}
				if len(payload)+len(stdTail) >= len(standardPayload) {
					u.payload = payload
					return standardPayload, false, nil
				}
			}
			if hasKV {
				var kvTotalBuf [4]byte
				binary.LittleEndian.PutUint32(kvTotalBuf[:], uint32(len(u.kvKeysRaw)))
				payload = append(payload, kvTotalBuf[:]...)
				for _, kvVals := range [3][][]byte{u.kvCountsRaw, u.kvKeysRaw, u.kvValsRaw} {
					stream := scratch.stream.encode(kvVals)
					hasStructural = hasStructural || stream.kind == compactStreamStructural
					hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
					payload, err = stream.appendBinary(payload)
					if err == ErrCommonPrimaryLeafFull {
						return standardPayload, false, nil
					}
					if err != nil {
						return standardPayload, false, err
					}
				}
			}
			binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
			binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+out*4:], uint32(len(payload)-shapeDataStart))
			continue
		}
		// Copy existing non-object shape directly from shapeRemap source.
		srcShape := -1
		for s := range shapeCount {
			if !u.eligible[s] && int(u.shapeRemap[s]) == out {
				srcShape = s
				break
			}
		}
		if srcShape < 0 {
			return standardPayload, false, fmt.Errorf("%w: union remap source", ErrInvalidWrite)
		}
		shapeStart := uint16(0)
		if out != 0 {
			shapeStart = u.shapeEnds[out-1]
		}
		shapeRows := u.shapeOrder[shapeStart:u.shapeEnds[out]]
		entryStart := len(payload)
		var zeroHdr [compactPrimaryShapeHeader]byte
		payload = append(payload, zeroHdr[:]...)
		plan := &builder.shapes[srcShape]
		binary.LittleEndian.PutUint32(payload[entryStart:], uint32(len(shapeRows)))
		binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(plan.holes))
		templateStart := len(payload)
		payload = appendCompactPrimaryTemplate(payload, builder, plan)
		if dict != nil {
			if tplID, ok := dict.LookupTemplate(payload[templateStart:]); ok {
				payload = payload[:templateStart]
				payload[entryStart+6] = compactShapeDictTpl
				payload = binary.LittleEndian.AppendUint16(payload, tplID)
				hasTableDict = true
			}
		}
		binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(len(payload)-templateStart))
		streamsStart := len(payload)
		scratch.streamValues = slices.Grow(scratch.streamValues[:0], len(shapeRows))[:len(shapeRows)]
		for hole := range plan.holes {
			values := scratch.streamValues
			for ordinal, encodedRow := range shapeRows {
				rowIndex := int(encodedRow)
				r := &builder.rows[rowIndex]
				span := builder.spans[int(r.spanStart)+hole]
				canonical := builder.canonicalOf(rowIndex)
				values[ordinal] = canonical[span.Start:span.End]
			}
			stream := scratch.stream.encodeShape(values, shapeRows, rowCount)
			hasStructural = hasStructural || stream.kind == compactStreamStructural
			hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
			payload, err = stream.appendBinary(payload)
			if err == ErrCommonPrimaryLeafFull {
				return standardPayload, false, nil
			}
			if err != nil {
				return standardPayload, false, err
			}
		}
		binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
		binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+out*4:], uint32(len(payload)-shapeDataStart))
	}
	if hasStructural {
		payload[11] |= compactPrimaryHasStructural
	}
	if hasTableDict {
		payload[11] |= compactPrimaryHasTableDict
	}
	binary.LittleEndian.PutUint32(payload[24:], uint32(len(payload)-shapeDataStart))
	payload = append(payload, stdTail...)
	u.payload = payload
	if len(payload) >= len(standardPayload) {
		return standardPayload, false, nil
	}
	return payload, true, nil
}

// loadUnion projects top-level scalar columns directly from a single-shape
// sparse union stripe without reconstructing JSON rows or decoding unused
// columns. Absent fields are represented by a zero bit in ColumnBlock.Present,
// distinct from a stored JSON null (bit 1 with value "null").
func (w *ColumnBlockWorkspace) loadUnion(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, start, end int,
) bool {
	u, ok := leaf.unionShapeEntry(0)
	if !ok || end > u.rows {
		return false
	}
	fields, rows := len(resolvers), end-start
	w.blocks = columnGrow(w.blocks, fields)
	if cap(w.columns) < fields {
		next := make([]columnBlockScratch, fields)
		copy(next, w.columns[:cap(w.columns)])
		w.columns = next
	}
	w.columns = w.columns[:fields]
	words := (rows + 63) / 64

	for i := range fields {
		if len(resolvers[i].segments) != 1 {
			return false
		}
		target := resolvers[i].segment(0)
		// Locate target column in sorted union keys and its stream offset.
		foundCol := -1
		foundVarIdx := -1
		foundAlways := false
		var foundStream compactStreamView
		keyCursor := 0
		streamRaw := u.streamRaw
		varIdx := 0
		for col := range u.cols {
			quoted, nextKey, valid := u.nextKey(keyCursor)
			if !valid {
				return false
			}
			keyCursor = nextKey
			unquoted, valid := unquoteUnionKey(quoted, w.keys[:0])
			if !valid {
				return false
			}
			always := u.colAlways(col)
			stream, admitted := admittedCompactStreamWithDict(streamRaw, leaf.dict)
			if !admitted {
				return false
			}
			streamRaw = streamRaw[stream.encoded:]
			if bytes.Equal(unquoted, target) {
				foundCol = col
				foundAlways = always
				foundVarIdx = varIdx
				foundStream = stream
				break
			}
			if !always {
				varIdx++
			}
		}
		if foundCol < 0 {
			if !u.hasKV {
				w.blocks[i] = ColumnBlock{Kind: ColumnBlockMissing}
				continue
			}
			// Search the sparse KV bag trailer directly (no JSON reconstruction).
			kv, valid := openUnionKVWithDict(streamRaw, u.rows, leaf.dict)
			if !valid {
				return false
			}
			dst := &w.columns[i]
			nulls := columnGrow(dst.nulls, words)
			clear(nulls)
			dst.data = dst.data[:0]
			dst.spans = columnGrow(dst.spans, rows)[:0]
			denseCount := 0
			var cBuf [32]byte
			var kBuf [256]byte
			pos := 0
			for r := range start {
				cb, valid := kv.counts.appendValue(cBuf[:0], r)
				if !valid {
					return false
				}
				c, ok := parseASCIIUint(cb)
				if !ok || c < 0 {
					return false
				}
				pos += c
			}
			for r := range rows {
				cb, valid := kv.counts.appendValue(cBuf[:0], start+r)
				if !valid {
					return false
				}
				c, ok := parseASCIIUint(cb)
				if !ok || c < 0 {
					return false
				}
				found := false
				for j := range c {
					kq, valid := kv.keys.appendValue(kBuf[:0], pos+j)
					if !valid {
						return false
					}
					ku, valid := unquoteUnionKey(kq, w.keys[:0])
					if !valid {
						return false
					}
					if bytes.Equal(ku, target) {
						vStart := len(dst.data)
						dst.data, valid = kv.vals.appendValue(dst.data, pos+j)
						if !valid {
							return false
						}
						dst.spans = append(dst.spans, ColumnSpan{Start: uint32(vStart), End: uint32(len(dst.data))})
						denseCount++
						found = true
						break
					}
				}
				if !found {
					nulls[r>>6] |= uint64(1) << uint(r&63)
				}
				pos += c
			}
			dst.nulls = nulls
			if denseCount == 0 {
				w.blocks[i] = ColumnBlock{Kind: ColumnBlockMissing}
				continue
			}
			if denseCount == rows {
				nulls = nil
			}
			w.blocks[i] = ColumnBlock{
				Kind:  ColumnBlockJSON,
				Nulls: nulls,
				Count: denseCount,
				Data:  dst.data,
				Spans: dst.spans,
			}
			continue
		}
		dst := &w.columns[i]
		var nulls []uint64
		denseCount := rows
		firstDense := start
		if !foundAlways {
			nulls = columnGrow(dst.nulls, words)
			clear(nulls)
			firstDense = u.denseOrdinal(start, foundVarIdx)
			byteOff := foundVarIdx >> 3
			bit := byte(1) << uint(foundVarIdx&7)
			denseCount = 0
			for r := range rows {
				if u.rowMask(start + r)[byteOff]&bit != 0 {
					denseCount++
				} else {
					nulls[r>>6] |= uint64(1) << uint(r&63)
				}
			}
			dst.nulls = nulls
			if denseCount == 0 {
				w.blocks[i] = ColumnBlock{Kind: ColumnBlockMissing}
				continue
			}
			if denseCount == rows {
				nulls = nil
			}
		}
		// Decode the denseCount values directly from the column stream.
		dst.data = dst.data[:0]
		dst.spans = columnGrow(dst.spans, denseCount)[:0]
		var state compactStreamSequentialState
		for d := range denseCount {
			vStart := len(dst.data)
			var ok bool
			dst.data, ok = state.appendValue(dst.data, &foundStream, firstDense+d)
			if !ok {
				return false
			}
			dst.spans = append(dst.spans, ColumnSpan{Start: uint32(vStart), End: uint32(len(dst.data))})
		}
		w.blocks[i] = ColumnBlock{
			Kind:  ColumnBlockJSON,
			Nulls: nulls,
			Count: denseCount,
			Data:  dst.data,
			Spans: dst.spans,
		}
	}
	return true
}

// prepareUnionProjectionShape resolves requested RFC 6901 paths against a
// union shape's dense columns without reconstructing JSON rows.
// stream.hole encodes: UnifiedHoleAbsent (missing across all union rows),
// UnifiedHoleContainer (unsupported / KV-bag fallback), 0 (always-present
// dense column), or varIdx+1 (variable dense column with presence bit varIdx).
func (v *CompactPrimaryStripeView) prepareUnionProjectionShape(
	shape int,
	resolvers []UnifiedHoleResolver,
	meta *UnifiedProjectionShapeWorkspace,
	streams []UnifiedProjectionStreamWorkspace,
	keyScratch []byte,
) bool {
	u, ok := v.unionShapeEntry(shape)
	if !ok || u.rows < 0 || len(resolvers) == 0 || len(streams) < len(resolvers) {
		meta.unsupported = true
		return false
	}
	meta.rows = u.rows
	meta.start = 0
	meta.unsupported = false
	meta.union = true
	meta.raw = false
	for field := range resolvers {
		if len(resolvers[field].segments) == 0 {
			meta.unsupported = true
			return false
		}
		streams[field].hole = UnifiedHoleAbsent
		streams[field].view = compactStreamView{}
		streams[field].state = compactProjectionSequentialState{next: -1}
	}
	keyCursor := 0
	streamRaw := u.streamRaw
	varIdx := 0
	for col := range u.cols {
		quoted, nextKey, valid := u.nextKey(keyCursor)
		if !valid {
			meta.unsupported = true
			return false
		}
		keyCursor = nextKey
		always := u.colAlways(col)
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			meta.unsupported = true
			return false
		}
		streamRaw = streamRaw[stream.encoded:]
		unquoted, valid := unquoteUnionKey(quoted, keyScratch[:0])
		if !valid {
			meta.unsupported = true
			return false
		}
		for field := range resolvers {
			if bytes.Equal(unquoted, resolvers[field].segment(0)) {
				if always {
					streams[field].hole = 0
				} else {
					streams[field].hole = varIdx + 1
				}
				streams[field].view = stream
			}
		}
		if !always {
			varIdx++
		}
	}
	if u.hasKV {
		for field := range resolvers {
			if streams[field].hole == UnifiedHoleAbsent {
				streams[field].hole = UnifiedHoleContainer
			}
		}
	}
	return true
}

func findCanonicalObjectMember(src, target []byte) (val []byte, found, valid bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return nil, false, false
	}
	if len(src) == 2 {
		return nil, false, true
	}
	var keyBuf [256]byte
	pos := 1
	end := len(src) - 1
	for {
		if pos >= end || src[pos] != '"' {
			return nil, false, false
		}
		keyStart := pos
		pos = skipJSONString(src, pos, end)
		if pos < 0 || pos >= end || src[pos] != ':' {
			return nil, false, false
		}
		keyEnd := pos
		pos++
		valStart := pos
		pos = skipCanonicalJSONValue(src, pos, end)
		if pos < 0 {
			return nil, false, false
		}
		valEnd := pos
		unquoted, ok := unquoteUnionKey(src[keyStart:keyEnd], keyBuf[:0])
		if !ok {
			return nil, false, false
		}
		if bytes.Equal(unquoted, target) {
			val = src[valStart:valEnd]
			found = true
		}
		if pos == end {
			return val, found, true
		}
		if src[pos] != ',' {
			return nil, false, false
		}
		pos++
	}
}

func (v *CompactPrimaryStripeView) compactProjectionUnionFieldAt(
	shape, rowOrdinal int,
	resolver *UnifiedHoleResolver,
	stream *UnifiedProjectionStreamWorkspace,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if stream.hole == UnifiedHoleAbsent {
		*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
		return valueScratch, true
	}
	if stream.hole == UnifiedHoleContainer || stream.hole < 0 {
		return valueScratch, false
	}
	u, ok := v.unionShapeEntry(shape)
	if !ok || rowOrdinal < 0 || rowOrdinal >= u.rows {
		return valueScratch, false
	}
	denseOrd := rowOrdinal
	if stream.hole > 0 {
		varIdx := stream.hole - 1
		if varIdx >= u.varCols {
			return valueScratch, false
		}
		if !u.bitAt(u.rowMask(rowOrdinal), varIdx) {
			*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
			return valueScratch, true
		}
		denseOrd = u.denseOrdinal(rowOrdinal, varIdx)
	}
	start := len(valueScratch)
	if len(resolver.segments) == 1 {
		var fieldOK bool
		valueScratch, fieldOK = compactProjectionFieldAt(
			&stream.view, denseOrd, valueScratch, field, &stream.state,
		)
		if !fieldOK {
			return valueScratch[:start], false
		}
		if (field.Kind == UnifiedProjectionFieldJSON || field.Kind == UnifiedProjectionFieldBorrowedJSON) &&
			len(field.JSON) > 0 && (field.JSON[0] == '{' || field.JSON[0] == '[') {
			return valueScratch[:start], false
		}
		return valueScratch, true
	}
	required, peak, bounded := compactProjectionValueLen(stream.view, denseOrd)
	if !bounded {
		return valueScratch, false
	}
	var rawBuf [1024]byte
	if peak > len(rawBuf) {
		return valueScratch, false
	}
	cur, rendered := stream.view.appendValue(rawBuf[:0], denseOrd)
	if !rendered || len(cur) != required {
		return valueScratch, false
	}
	return resolveCanonicalObjectSegments(cur, resolver, 1, valueScratch, field)
}

func compactProjectionRawFieldAt(
	rowOrdinal int,
	resolver *UnifiedHoleResolver,
	stream *UnifiedProjectionStreamWorkspace,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if stream.hole == UnifiedHoleContainer || stream.hole < 0 {
		return valueScratch, false
	}
	required, peak, bounded := compactProjectionValueLen(stream.view, rowOrdinal)
	if !bounded {
		return valueScratch, false
	}
	var rawBuf [1024]byte
	if peak > len(rawBuf) {
		return valueScratch, false
	}
	cur, rendered := stream.view.appendValue(rawBuf[:0], rowOrdinal)
	if !rendered || len(cur) != required {
		return valueScratch, false
	}
	return resolveCanonicalObjectSegments(cur, resolver, 0, valueScratch, field)
}

func resolveCanonicalObjectSegments(
	cur []byte,
	resolver *UnifiedHoleResolver,
	firstSeg int,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	start := len(valueScratch)
	for segIdx := firstSeg; segIdx < len(resolver.segments); segIdx++ {
		if len(cur) < 2 || cur[0] != '{' || cur[len(cur)-1] != '}' {
			*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
			return valueScratch, true
		}
		var found, valid bool
		cur, found, valid = findCanonicalObjectMember(cur, resolver.segment(segIdx))
		if !valid {
			return valueScratch, false
		}
		if !found {
			*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
			return valueScratch, true
		}
	}
	if len(cur) > 0 && (cur[0] == '{' || cur[0] == '[') {
		return valueScratch, false
	}
	if len(cur) > cap(valueScratch)-start {
		return valueScratch, false
	}
	valueScratch = append(valueScratch, cur...)
	*field = UnifiedProjectionField{
		JSON: valueScratch[start:],
		Kind: UnifiedProjectionFieldJSON,
	}
	return valueScratch, true
}
