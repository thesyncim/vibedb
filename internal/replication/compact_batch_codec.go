package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// RMB1 (Replicated Mutation Batch v1) is a self-describing, fail-closed,
// CRC32C-checked replication and WAL batch codec. It eliminates repeated JSON
// structure, key prefixes, constants, low-cardinality strings, and integer
// deltas without heavy per-batch dictionary training, and exposes an O(1)-RAM
// streaming follower apply cursor (CompactBatchCursor) that decodes one row at
// a time with zero heap allocations warm.
//
// Frame layout (little-endian):
//
//	header  = magic("RMB1", 4B) | version(u8=1) | mode(u8) | flags(u8) |
//	          reserved(u8=0) | rows(u32) | body_len(u32)
//	body    = mode-specific payload (body_len bytes)
//	trailer = crc32c(u32 over header + body, Castagnoli)
const (
	rmbMagic0       = 'R'
	rmbMagic1       = 'M'
	rmbMagic2       = 'B'
	rmbMagic3       = '1'
	rmbVersion      = 1
	rmbHdrLen       = 16
	rmbCRCLen       = 4
	rmbMaxTemplates = 16
	rmbMaxHoles     = 64
	rmbMaxDictSize  = 64
	rmbMaxDictEntry = 64
	rmbMaxStaticLen = 8192

	rmbModeRaw      uint8 = 0
	rmbModeTemplate uint8 = 1

	rmbFlagHasAux uint8 = 1 << 0

	rmbAuxTimes     uint8 = 1 << 0
	rmbAuxCompare   uint8 = 1 << 1
	rmbAuxReturnDoc uint8 = 1 << 2
	rmbAuxMask      uint8 = rmbAuxTimes | rmbAuxCompare | rmbAuxReturnDoc

	rmbKeyRaw       uint8 = 0
	rmbKeyPrefix    uint8 = 1
	rmbKeyPrefixInt uint8 = 2

	rmbMetaConst uint8 = 0
	rmbMetaPer   uint8 = 1

	rmbHoleRaw       uint8 = 0
	rmbHoleConst     uint8 = 1
	rmbHoleDict      uint8 = 2
	rmbHoleIntDelta  uint8 = 3
	rmbHoleStrPrefix uint8 = 4

	rmbRawSentinel uint8 = 0xFF

	// VCR1 mutation-batch envelope tags stored in VCRBatchView.LSNs (constant across rows).
	vcrBatchTagMask    uint64 = 0xff << 56
	vcrBatchMagicTag   uint64 = 0x56 << 56 // 'V'
	vcrBatchKeyModeBit uint64 = 1 << 48    // 0 = raw key col, 1 = prefix + uint suffix in PKs
	vcrBatchValModeBit uint64 = 1 << 40    // 0 = raw value col, 1 = transposed JSON columns
	vcrBatchReservedM  uint64 = 0x00fe_feff_ffff_ff00
	vcrBatchPadMask    uint64 = 0xff
	vcrMaxJSONFields          = 64
)

// ErrCompactBatchCorrupt reports a malformed, truncated, or CRC-mismatched RMB1 frame.
var ErrCompactBatchCorrupt = errors.New("replication: corrupt RMB1 batch")

type rmbTemplateDef struct {
	staticOff uint32
	staticLen uint32
	holeStart uint16
	holeCount uint16
}

type rmbHoleSpec struct {
	kind      uint8
	dictCount uint8
	base      int64
	constOff  uint32
	constLen  uint32
	dictStart uint16 // index into dictEntries
	prevInt   int64  // cursor running state
}

type rmbBytesSpan struct {
	off uint32
	len uint32
}

type rmbDictBuild struct {
	holeIdx int
	entries []rmbBytesSpan
	arena   []byte
	seen    [128]int16 // open-address table into entries+1 (0 empty), <=50% load
	ok      bool
	kind    uint8
	st      uint8  // bit 0 = not allInt, bit 1 = not dictable, bit 2 = not allSame, bit 3 = lcp < 4
	count   uint32 // rows seen for this hole
	base    int64
	prev    int64
	lcp     []byte
	allSame bool
	first   []byte
}

// CompactBatchEncoder compresses a slice of Mutations into RMB1 format reusing
// internal scratch buffers so warm encodes perform zero heap allocations.
type CompactBatchEncoder struct {
	// MaxRows bounds encoded rows (defaults to MaxMutations when zero).
	MaxRows int

	bodyBuf     []byte
	rawBuf      []byte
	tmplBuf     []byte
	staticArena []byte
	holePos     []uint16
	templates   []rmbTemplateDef
	rowTmpl     []uint8
	rowHoles    []rmbBytesSpan // flat: row * rmbMaxHoles or indexed via rowHoleStart
	holeInts    []int64        // cached parsed int64 parallel to rowHoles
	holeCodes   []uint8        // cached dict slot code parallel to rowHoles
	rowHoleOff  []uint32
	holeWork    []rmbDictBuild
	dictArena   []byte
	dictSpans   []rmbBytesSpan
	keyNums     []int64
	tmplHolePos [rmbMaxHoles]uint16
	auxHoles    [rmbMaxHoles]rmbBytesSpan
	tmplStatic  []byte
	auxBuf      []byte
	cmdBuf      []byte
	cmdSpans    []rmbBytesSpan

	// Reusable VCR1 columnar encoder scratch (zero allocs warm).
	vcrBatch      VCRBatchView
	vcrScratch    VCRScratch
	vcrBuf        []byte
	vcrSchema     []VCRColumnSchema
	vcrSegBuf     []byte
	vcrSegSpans   []rmbBytesSpan
	vcrRowSpans   []rmbBytesSpan
	vcrFieldSpans []rmbBytesSpan
	vcrFieldIsInt []bool
	vcrPackedSegs []byte
	vcrRowHasVal  []bool
}

// EncodeInto compresses muts into dst[:...] as an RMB1 frame and returns the
// updated dst and chosen mode (rmbModeRaw or rmbModeTemplate). Zero allocs warm.
func (e *CompactBatchEncoder) EncodeInto(dst []byte, muts []Mutation) ([]byte, error) {
	maxRows := e.MaxRows
	if maxRows <= 0 {
		maxRows = MaxMutations
	}
	n := len(muts)
	if n > maxRows || uint64(n) > math.MaxUint32 {
		return dst, ErrCompactBatchCorrupt
	}
	for i := range muts {
		m := &muts[i]
		if len(m.Key) > MaxMutationKeyBytes || len(m.Value) > MaxMutationValueBytes {
			return dst, ErrCompactBatchCorrupt
		}
		if m.Kind == 0 || m.Kind > MutationCheckAbsent {
			return dst, ErrCompactBatchCorrupt
		}
	}

	hasAux := false
	for i := range muts {
		if muts[i].Times != nil || muts[i].Kind.carriesCompare() || muts[i].ReturnDoc {
			hasAux = true
			break
		}
	}
	var flags uint8
	if hasAux {
		flags = rmbFlagHasAux
	}

	start := len(dst)
	if n == 0 {
		return finalizeRMBFrame(dst, start, rmbModeRaw, flags, 0, nil), nil
	}

	// Try streaming structural JSON template mode first for batches with >= 2
	// rows; only fall back to encodeRawBody when template mode does not apply.
	var rmbEnd int
	if n >= 2 {
		if body, mode, ok := e.tryEncodeTemplateBody(muts, hasAux); ok {
			dst = finalizeRMBFrame(dst, start, mode, flags, n, body)
			rmbEnd = len(dst)
		}
	}
	if rmbEnd == 0 {
		// Build raw fallback (guaranteed valid for any payload).
		e.rawBuf = e.encodeRawBody(e.rawBuf[:0], muts, hasAux)
		dst = finalizeRMBFrame(dst, start, rmbModeRaw, flags, n, e.rawBuf)
		rmbEnd = len(dst)
	}

	// For eligible multi-row batches without aux metadata, try VCR1 columnar
	// delta encoding and emit it whenever strictly smaller than RMB1.
	if n >= 2 && !hasAux {
		if vcrFrame, ok := e.tryEncodeVCR1(muts); ok && len(vcrFrame) < rmbEnd-start {
			return append(dst[:start], vcrFrame...), nil
		}
	}
	return dst, nil
}

// EncodeVCR1MutationsInto encodes an eligible multi-row mutation batch directly
// as a VCR1 columnar delta-encoded frame (magic "VCR1", CRC32C-checked).
// Returns ok=false for single-row, empty, aux-carrying, or unsupported-kind
// batches so callers can fall back to EncodeInto (RMB1). Zero allocs warm.
func (e *CompactBatchEncoder) EncodeVCR1MutationsInto(dst []byte, muts []Mutation) ([]byte, bool, error) {
	maxRows := e.MaxRows
	if maxRows <= 0 {
		maxRows = MaxMutations
	}
	n := len(muts)
	if n > maxRows || uint64(n) > math.MaxUint32 {
		return dst, false, ErrCompactBatchCorrupt
	}
	for i := range muts {
		m := &muts[i]
		if len(m.Key) > MaxMutationKeyBytes || len(m.Value) > MaxMutationValueBytes {
			return dst, false, ErrCompactBatchCorrupt
		}
		if m.Kind == 0 || m.Kind > MutationCheckAbsent {
			return dst, false, ErrCompactBatchCorrupt
		}
		if m.Times != nil || m.Kind.carriesCompare() || m.ReturnDoc {
			return dst, false, nil
		}
	}
	if n < 2 {
		return dst, false, nil
	}
	vcrFrame, ok := e.tryEncodeVCR1(muts)
	if !ok {
		return dst, false, nil
	}
	return append(dst, vcrFrame...), true, nil
}

func mutationKindToVCROp(kind MutationKind) (VCROp, bool) {
	switch kind {
	case MutationPut:
		return VCROpInsert, true
	case MutationPutAbsent:
		return VCROpUpdate, true
	case MutationDelete:
		return VCROpDelete, true
	default:
		return 0, false
	}
}

func vcrOpToMutationKind(op VCROp) (MutationKind, bool) {
	switch op {
	case VCROpInsert:
		return MutationPut, true
	case VCROpUpdate:
		return MutationPutAbsent, true
	case VCROpDelete:
		return MutationDelete, true
	default:
		return 0, false
	}
}

func (e *CompactBatchEncoder) tryEncodeVCR1(muts []Mutation) ([]byte, bool) {
	n := len(muts)
	if n < 2 || uint64(n) > uint64(vcrMaxRows) {
		return nil, false
	}
	for i := range muts {
		if _, ok := mutationKindToVCROp(muts[i].Kind); !ok {
			return nil, false
		}
	}

	// Detect shared prefix + fixed/decimal uint suffix across all keys.
	var keyPrefix []byte
	var keyPad uint8
	keyPrefixOK := len(muts[0].Key) > 0
	if keyPrefixOK {
		k0 := muts[0].Key
		split := len(k0)
		for split > 0 && k0[split-1] >= '0' && k0[split-1] <= '9' {
			split--
		}
		if split == len(k0) || split == 0 {
			keyPrefixOK = false
		} else {
			keyPrefix = k0[:split]
			keyPad = uint8(len(k0) - split)
			e.keyNums = rmbGrowI64(e.keyNums, n)
			if v, ok := parseKeySuffixUint(k0[split:], keyPad); !ok {
				keyPrefixOK = false
			} else {
				e.keyNums[0] = v
			}
		}
	}
	if keyPrefixOK {
		pLen := len(keyPrefix)
		for i := 1; i < n; i++ {
			ki := muts[i].Key
			if len(ki) <= pLen || !equalBytesInline(ki[:pLen], keyPrefix) {
				keyPrefixOK = false
				break
			}
			v, ok := parseKeySuffixUint(ki[pLen:], keyPad)
			if !ok {
				keyPrefixOK = false
				break
			}
			e.keyNums[i] = v
		}
	}

	// Try transposing homogeneous flat JSON object values into typed VCR1 columns.
	jsonOK := false
	numFields := 0
	firstValIdx := -1
	e.vcrRowHasVal = slices.Grow(e.vcrRowHasVal[:0], n)[:n]
	for i := range muts {
		hasV := len(muts[i].Value) > 0
		e.vcrRowHasVal[i] = hasV
		if hasV && firstValIdx < 0 {
			firstValIdx = i
		}
	}
	if firstValIdx >= 0 {
		e.vcrSegBuf = e.vcrSegBuf[:0]
		e.vcrSegSpans = e.vcrSegSpans[:0]
		e.vcrFieldSpans = e.vcrFieldSpans[:0]
		var ok bool
		e.vcrSegBuf, e.vcrSegSpans, e.vcrFieldSpans, ok = extractVCRJSONFirstRow(
			muts[firstValIdx].Value, e.vcrSegBuf, e.vcrSegSpans, e.vcrFieldSpans,
		)
		if ok {
			numFields = len(e.vcrFieldSpans)
			e.vcrRowSpans = slices.Grow(e.vcrRowSpans[:0], n*numFields)[:n*numFields]
			e.vcrFieldIsInt = slices.Grow(e.vcrFieldIsInt[:0], numFields)[:numFields]
			for f := range numFields {
				sp := e.vcrFieldSpans[f]
				tok := muts[firstValIdx].Value[sp.off : sp.off+sp.len]
				e.vcrRowSpans[firstValIdx*numFields+f] = sp
				_, isInt := parseCanonicalIntStrict(tok)
				e.vcrFieldIsInt[f] = isInt
			}
			jsonOK = true
			for i := firstValIdx + 1; i < n; i++ {
				if !e.vcrRowHasVal[i] {
					continue
				}
				rowSpans := e.vcrRowSpans[i*numFields : (i+1)*numFields]
				if !matchVCRJSONRow(muts[i].Value, e.vcrSegBuf, e.vcrSegSpans, rowSpans) {
					jsonOK = false
					break
				}
				for f := range numFields {
					if !e.vcrFieldIsInt[f] {
						continue
					}
					sp := rowSpans[f]
					tok := muts[i].Value[sp.off : sp.off+sp.len]
					if _, isInt := parseCanonicalIntStrict(tok); !isInt {
						e.vcrFieldIsInt[f] = false
					}
				}
			}
		}
	}

	// Pack static JSON literal segments once if using JSON columnar mode.
	var tag uint64 = vcrBatchMagicTag
	if keyPrefixOK {
		tag |= vcrBatchKeyModeBit | uint64(keyPad)
	}
	if jsonOK {
		tag |= vcrBatchValModeBit
		segCount := len(e.vcrSegSpans)
		if len(e.vcrSegBuf) > rmbMaxStaticLen || segCount > vcrMaxJSONFields+1 {
			jsonOK = false
			tag &^= vcrBatchValModeBit
		} else {
			e.vcrPackedSegs = e.vcrPackedSegs[:0]
			e.vcrPackedSegs = binary.LittleEndian.AppendUint16(e.vcrPackedSegs, uint16(segCount))
			for _, sp := range e.vcrSegSpans {
				if sp.len > math.MaxUint16 {
					jsonOK = false
					tag &^= vcrBatchValModeBit
					break
				}
				e.vcrPackedSegs = binary.LittleEndian.AppendUint16(e.vcrPackedSegs, uint16(sp.len))
				e.vcrPackedSegs = append(e.vcrPackedSegs, e.vcrSegBuf[sp.off:sp.off+sp.len]...)
			}
		}
	}

	// Populate reusable VCRBatchView.
	if jsonOK {
		e.vcrSchema = slices.Grow(e.vcrSchema[:0], 2+numFields)[:2+numFields]
		e.vcrSchema[0] = VCRColumnSchema{Kind: VCRColString} // key or key prefix
		e.vcrSchema[1] = VCRColumnSchema{Kind: VCRColString} // packed JSON skeleton
		for f := range numFields {
			if e.vcrFieldIsInt[f] {
				e.vcrSchema[2+f] = VCRColumnSchema{Kind: VCRColInt64}
			} else {
				e.vcrSchema[2+f] = VCRColumnSchema{Kind: VCRColString}
			}
		}
	} else {
		e.vcrSchema = slices.Grow(e.vcrSchema[:0], 2)[:2]
		e.vcrSchema[0] = VCRColumnSchema{Kind: VCRColString} // key or key prefix
		e.vcrSchema[1] = VCRColumnSchema{Kind: VCRColString} // raw value bytes
	}

	batch := &e.vcrBatch
	batch.Reset(n, e.vcrSchema)
	for i := range n {
		op, _ := mutationKindToVCROp(muts[i].Kind)
		batch.Ops[i] = op
		batch.LSNs[i] = tag
		if keyPrefixOK {
			batch.PKs[i] = uint64(e.keyNums[i])
			batch.Columns[0].Strs[i] = keyPrefix
		} else {
			batch.PKs[i] = uint64(i)
			batch.Columns[0].Strs[i] = muts[i].Key
		}
		if jsonOK {
			batch.Columns[1].Strs[i] = e.vcrPackedSegs
			if !e.vcrRowHasVal[i] {
				for f := range numFields {
					cv := &batch.Columns[2+f]
					cv.HasNulls = true
					cv.SetNull(i, true)
				}
				continue
			}
			val := muts[i].Value
			rowSpans := e.vcrRowSpans[i*numFields : (i+1)*numFields]
			for f := range numFields {
				sp := rowSpans[f]
				tok := val[sp.off : sp.off+sp.len]
				if e.vcrFieldIsInt[f] {
					iv, _ := parseCanonicalIntStrict(tok)
					batch.Columns[2+f].Ints[i] = iv
				} else {
					batch.Columns[2+f].Strs[i] = tok
				}
			}
		} else {
			batch.Columns[1].Strs[i] = muts[i].Value
		}
	}

	var err error
	e.vcrBuf, err = EncodeVCR1Into(e.vcrBuf[:0], batch, &e.vcrScratch)
	if err != nil {
		return nil, false
	}
	return e.vcrBuf, true
}

func extractVCRJSONFirstRow(
	val []byte,
	segBuf []byte,
	segSpans []rmbBytesSpan,
	fieldSpans []rmbBytesSpan,
) ([]byte, []rmbBytesSpan, []rmbBytesSpan, bool) {
	if len(val) < 4 || val[0] != '{' || val[len(val)-1] != '}' {
		return segBuf, segSpans, fieldSpans, false
	}
	pos := 1
	segStart := 0
	for {
		if pos >= len(val) || val[pos] != '"' {
			return segBuf, segSpans, fieldSpans, false
		}
		keyEnd := scanJSONString(val, pos)
		if keyEnd < 0 || keyEnd >= len(val) || val[keyEnd] != ':' {
			return segBuf, segSpans, fieldSpans, false
		}
		valStart := keyEnd + 1
		valEnd := scanJSONValue(val, valStart)
		if valEnd < 0 || valEnd >= len(val) {
			return segBuf, segSpans, fieldSpans, false
		}
		if len(fieldSpans) >= vcrMaxJSONFields {
			return segBuf, segSpans, fieldSpans, false
		}
		segOff := uint32(len(segBuf))
		segBuf = append(segBuf, val[segStart:valStart]...)
		segSpans = append(segSpans, rmbBytesSpan{off: segOff, len: uint32(valStart - segStart)})
		fieldSpans = append(fieldSpans, rmbBytesSpan{off: uint32(valStart), len: uint32(valEnd - valStart)})

		segStart = valEnd
		pos = valEnd
		if val[pos] == ',' {
			pos++
			continue
		}
		if val[pos] == '}' && pos == len(val)-1 {
			segOff = uint32(len(segBuf))
			segBuf = append(segBuf, '}')
			segSpans = append(segSpans, rmbBytesSpan{off: segOff, len: 1})
			return segBuf, segSpans, fieldSpans, len(fieldSpans) > 0
		}
		return segBuf, segSpans, fieldSpans, false
	}
}

func matchVCRJSONRow(val []byte, segBuf []byte, segSpans []rmbBytesSpan, outFields []rmbBytesSpan) bool {
	if len(segSpans) < 2 {
		return false
	}
	numFields := len(segSpans) - 1
	pos := 0
	for f := range numFields {
		sp := segSpans[f]
		seg := segBuf[sp.off : sp.off+sp.len]
		if pos+len(seg) > len(val) || !equalBytesInline(val[pos:pos+len(seg)], seg) {
			return false
		}
		pos += len(seg)
		valEnd := scanJSONValue(val, pos)
		if valEnd < 0 || valEnd > len(val) {
			return false
		}
		outFields[f] = rmbBytesSpan{off: uint32(pos), len: uint32(valEnd - pos)}
		pos = valEnd
	}
	last := segSpans[numFields]
	tail := segBuf[last.off : last.off+last.len]
	return pos+len(tail) == len(val) && equalBytesInline(val[pos:], tail)
}

func finalizeRMBFrame(dst []byte, start int, mode, flags uint8, rows int, body []byte) []byte {
	dst = dst[:start]
	dst = slices.Grow(dst, rmbHdrLen+len(body)+rmbCRCLen)
	dst = append(dst, rmbMagic0, rmbMagic1, rmbMagic2, rmbMagic3, rmbVersion, mode, flags, 0)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rows))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(body)))
	dst = append(dst, body...)
	sum := crc32.Checksum(dst[start:start+rmbHdrLen+len(body)], castagnoliTable)
	dst = binary.LittleEndian.AppendUint32(dst, sum)
	return dst
}

func (e *CompactBatchEncoder) encodeKeys(dst []byte, muts []Mutation) []byte {
	n := len(muts)
	// Measure raw key cost.
	rawCost := 1
	for i := range muts {
		rawCost += uvarintLen(uint64(len(muts[i].Key))) + len(muts[i].Key)
	}
	if n < 2 {
		dst = append(dst, rmbKeyRaw)
		for i := range muts {
			dst = appendUvarintBytes(dst, muts[i].Key)
		}
		return dst
	}
	// Compute longest common prefix across all keys.
	lcp := muts[0].Key
	for i := 1; i < n && len(lcp) > 0; i++ {
		lcp = commonPrefix(lcp, muts[i].Key)
	}
	if len(lcp) == 0 {
		dst = append(dst, rmbKeyRaw)
		for i := range muts {
			dst = appendUvarintBytes(dst, muts[i].Key)
		}
		return dst
	}

	// Check prefix + fixed-width decimal numeric suffix (e.g. "ord_00001").
	suf0 := muts[0].Key[len(lcp):]
	if len(suf0) > 0 && len(suf0) <= 18 {
		padWidth := uint8(0)
		if len(suf0) > 1 && suf0[0] == '0' {
			padWidth = uint8(len(suf0))
		}
		e.keyNums = rmbGrowI64(e.keyNums, n)
		allNum := true
		for i := range muts {
			s := muts[i].Key[len(lcp):]
			v, ok := parseKeySuffixUint(s, padWidth)
			if !ok {
				allNum = false
				break
			}
			e.keyNums[i] = v
		}
		if allNum {
			// Cost: mode(1)+lcpLen+lcp+pad(1)+base(8)+deltas.
			numCost := 1 + uvarintLen(uint64(len(lcp))) + len(lcp) + 1 + 8
			prev := e.keyNums[0]
			for i := 1; i < n; i++ {
				numCost += uvarintLen(zigzagEncode(e.keyNums[i] - prev))
				prev = e.keyNums[i]
			}
			if numCost < rawCost {
				dst = append(dst, rmbKeyPrefixInt)
				dst = appendUvarintBytes(dst, lcp)
				dst = append(dst, padWidth)
				dst = binary.LittleEndian.AppendUint64(dst, uint64(e.keyNums[0]))
				prev = e.keyNums[0]
				for i := 1; i < n; i++ {
					dst = binary.AppendUvarint(dst, zigzagEncode(e.keyNums[i]-prev))
					prev = e.keyNums[i]
				}
				return dst
			}
		}
	}

	// Check plain common prefix + suffix.
	prefCost := 1 + uvarintLen(uint64(len(lcp))) + len(lcp)
	for i := range muts {
		prefCost += uvarintLen(uint64(len(muts[i].Key)-len(lcp))) + (len(muts[i].Key) - len(lcp))
	}
	if prefCost < rawCost {
		dst = append(dst, rmbKeyPrefix)
		dst = appendUvarintBytes(dst, lcp)
		for i := range muts {
			dst = appendUvarintBytes(dst, muts[i].Key[len(lcp):])
		}
		return dst
	}
	dst = append(dst, rmbKeyRaw)
	for i := range muts {
		dst = appendUvarintBytes(dst, muts[i].Key)
	}
	return dst
}

func parseKeySuffixUint(s []byte, padWidth uint8) (int64, bool) {
	if len(s) == 0 || len(s) > 18 {
		return 0, false
	}
	if padWidth > 0 {
		if len(s) != int(padWidth) {
			return 0, false
		}
	} else if len(s) > 1 && s[0] == '0' {
		return 0, false
	}
	var v int64
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + int64(c-'0')
	}
	return v, true
}

func formatKeySuffixUint(dst []byte, v int64, padWidth uint8) []byte {
	var buf [20]byte
	u := uint64(v)
	pos := len(buf)
	if u == 0 {
		pos--
		buf[pos] = '0'
	} else {
		for u > 0 {
			pos--
			buf[pos] = byte('0' + u%10)
			u /= 10
		}
	}
	for len(buf)-pos < int(padWidth) {
		pos--
		buf[pos] = '0'
	}
	return append(dst, buf[pos:]...)
}

func encodeMeta(dst []byte, muts []Mutation) []byte {
	first := muts[0].Kind
	allSame := true
	for i := 1; i < len(muts); i++ {
		if muts[i].Kind != first {
			allSame = false
			break
		}
	}
	if allSame {
		return append(dst, rmbMetaConst, byte(first))
	}
	dst = append(dst, rmbMetaPer)
	for i := range muts {
		dst = append(dst, byte(muts[i].Kind))
	}
	return dst
}

func encodeAux(dst []byte, muts []Mutation) []byte {
	for i := range muts {
		m := &muts[i]
		var f uint8
		if m.Times != nil {
			f |= rmbAuxTimes
		}
		if m.Kind.carriesCompare() {
			f |= rmbAuxCompare
		}
		if m.ReturnDoc {
			f |= rmbAuxReturnDoc
		}
		dst = append(dst, f)
		if m.Times != nil {
			dst = append(dst, m.Times[:]...)
		}
		if m.Kind.carriesCompare() {
			dst = binary.LittleEndian.AppendUint64(dst, m.ExpectedValueLength)
			dst = append(dst, m.ExpectedValueDigest[:]...)
		}
	}
	return dst
}

func (e *CompactBatchEncoder) encodeRawBody(dst []byte, muts []Mutation, hasAux bool) []byte {
	dst = e.encodeKeys(dst, muts)
	dst = encodeMeta(dst, muts)
	if hasAux {
		dst = encodeAux(dst, muts)
	}
	for i := range muts {
		if muts[i].Kind.StoresRow() {
			dst = appendUvarintBytes(dst, muts[i].Value)
		}
	}
	return dst
}

func (e *CompactBatchEncoder) tryEncodeTemplateBody(muts []Mutation, hasAux bool) ([]byte, uint8, bool) {
	n := len(muts)
	e.staticArena = e.staticArena[:0]
	e.holePos = e.holePos[:0]
	e.templates = e.templates[:0]
	e.rowTmpl = rmbGrowU8(e.rowTmpl, n)
	e.rowHoleOff = rmbGrowU32(e.rowHoleOff, n)
	e.rowHoles = e.rowHoles[:0]

	// Check fast single-byte uvarint prefix first in encode/decode hot loops.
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
	if len(e.templates) == 0 || tmplRows == 0 || tmplRows*2 < valRows {
		return nil, rmbModeRaw, false
	}

	// Count total holes across templates and classify each hole's codec in one pass.
	totalHoles := len(e.holePos)
	if cap(e.holeWork) < totalHoles {
		e.holeWork = make([]rmbDictBuild, totalHoles)
	} else {
		e.holeWork = e.holeWork[:totalHoles]
	}
	for t := range e.templates {
		td := &e.templates[t]
		for h := range int(td.holeCount) {
			idx := int(td.holeStart) + h
			hw := &e.holeWork[idx]
			hw.holeIdx = idx
			hw.entries = hw.entries[:0]
			hw.arena = hw.arena[:0]
			clear(hw.seen[:])
			hw.ok = true
			hw.kind = rmbHoleRaw
			hw.st = 0
			hw.count = 0
			hw.allSame = true
			hw.first = nil
			hw.lcp = nil
		}
	}

	// Single classification pass over all templated rows.
	return e.finishTemplateBody(muts, hasAux, valRows, tmplRows, totalHoles)
}

func (e *CompactBatchEncoder) finishTemplateBody(muts []Mutation, hasAux bool, valRows, tmplRows, totalHoles int) ([]byte, uint8, bool) {
	// Zero-alloc per-hole stats live inline on e.holeWork[idx].{count,st}.
	totalRowHoles := len(e.rowHoles)
	e.holeInts = rmbGrowI64(e.holeInts[:0], totalRowHoles)
	e.holeCodes = rmbGrowU8(e.holeCodes[:0], totalRowHoles)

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
				st := uint8(0)
				if len(tok) < 4 {
					st |= 8
				}
				if iv, ok := parseCanonicalIntStrict(tok); ok {
					hw.base = iv
					hw.prev = iv
					holeInts[h] = iv
				} else {
					st |= 1
				}
				if len(tok) > rmbMaxDictEntry {
					st |= 2
				} else if code, ok := hw.upsertDict(tok); ok {
					holeCodes[h] = uint8(code)
				} else {
					st |= 2
				}
				hw.st = st
				hw.count = 1
				continue
			}
			st := hw.st
			// Fast path for constant columns: skip int parse, LCP, and dict hash/probe.
			if st&4 == 0 {
				if equalBytesInline(hw.first, tok) {
					if st&1 == 0 {
						holeInts[h] = hw.base
					}
					if st&2 == 0 {
						holeCodes[h] = 0
					}
					hw.count++
					continue
				}
				st |= 4
			}
			if st&1 == 0 {
				if iv, ok := parseCanonicalIntStrict(tok); ok {
					holeInts[h] = iv
				} else {
					st |= 1
					// Lazily compute LCP over prior rows only when a hole flips int -> non-int.
					if st&8 == 0 {
						hw.lcp = e.recomputeHoleLCP(muts, i, tid, h, hw.lcp)
						if len(hw.lcp) < 4 {
							st |= 8
						}
					}
				}
			} else if st&8 == 0 {
				hw.lcp = commonPrefix(hw.lcp, tok)
				if len(hw.lcp) < 4 {
					st |= 8
				}
			}
			// Skip dict hash inserts for integer holes once >8 distinct values.
			if st&2 == 0 {
				if (st&1 == 0 && len(hw.entries) > 8) || len(tok) > rmbMaxDictEntry {
					st |= 2
				} else if code, ok := hw.upsertDict(tok); ok {
					holeCodes[h] = uint8(code)
				} else {
					st |= 2
				}
			}
			hw.st = st
			hw.count++
		}
	}

	// Pick smallest codec per hole.
	for t := range e.templates {
		td := &e.templates[t]
		for h := range int(td.holeCount) {
			idx := int(td.holeStart) + h
			hw := &e.holeWork[idx]
			c := int(hw.count)
			st := hw.st
			if c == 0 {
				hw.kind = rmbHoleRaw
				continue
			}
			if st&4 == 0 {
				hw.kind = rmbHoleConst
				continue
			}
			if st&1 == 0 {
				// Integer delta beats dict when cardinality is high; check dict cost vs ~2B/row.
				if st&2 == 0 && len(hw.entries) <= 8 && len(hw.arena) <= c {
					hw.kind = rmbHoleDict
				} else {
					hw.kind = rmbHoleIntDelta
				}
				continue
			}
			if st&2 == 0 {
				dictCost := 1 + len(hw.entries) + len(hw.arena) + c
				rawEst := c * (1 + max(1, len(hw.arena)/max(1, len(hw.entries))))
				if dictCost < rawEst {
					hw.kind = rmbHoleDict
					continue
				}
			}
			// Check common prefix saving (>= 4 bytes shared saves space over raw).
			if st&8 == 0 && len(hw.lcp) >= 4 {
				hw.kind = rmbHoleStrPrefix
				continue
			}
			hw.kind = rmbHoleRaw
		}
	}

	// Emit shared prefix (keys + meta + aux) once into e.bodyBuf.
	dst := e.bodyBuf[:0]
	dst = e.encodeKeys(dst, muts)
	dst = encodeMeta(dst, muts)
	if hasAux {
		dst = encodeAux(dst, muts)
	}
	prefixEnd := len(dst)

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
				dst = binary.LittleEndian.AppendUint64(dst, uint64(hw.base))
			case rmbHoleStrPrefix:
				dst = appendUvarintBytes(dst, hw.lcp)
			}
		}
	}

	// Emit template-ID mode: 0 = single template covers ALL value rows (0 B/row!), 1 = per-row tmplID.
	allSingle := len(e.templates) == 1 && tmplRows == valRows
	if allSingle {
		dst = append(dst, 0)
	} else {
		dst = append(dst, 1)
	}

	// Reset running delta state before row-major emit.
	for idx := range totalHoles {
		e.holeWork[idx].prev = e.holeWork[idx].base
	}
	seenInt := e.auxBuf[:0]
	if cap(seenInt) < totalHoles {
		seenInt = make([]byte, totalHoles)
	} else {
		seenInt = seenInt[:totalHoles]
		clear(seenInt)
	}
	e.auxBuf = seenInt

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
				// 0 bytes!
			case rmbHoleDict:
				dst = append(dst, e.holeCodes[slotIdx])
			case rmbHoleIntDelta:
				iv := e.holeInts[slotIdx]
				if seenInt[idx] == 0 {
					seenInt[idx] = 1
					hw.prev = iv
					// First value stored in header as hw.base -> 0 bytes!
				} else {
					dst = appendUvarintFast(dst, zigzagEncode(iv-hw.prev))
					hw.prev = iv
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

	if len(dst)-prefixEnd < rawValBytes {
		e.bodyBuf = dst
		return dst, rmbModeTemplate, true
	}
	// Template section did not beat raw values; keep shared prefix and emit raw values.
	dst = dst[:prefixEnd]
	for i := range muts {
		if muts[i].Kind.StoresRow() {
			dst = appendUvarintBytes(dst, muts[i].Value)
		}
	}
	e.bodyBuf = dst
	return dst, rmbModeRaw, true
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

func scanJSONNumberTail(src []byte, i int) int {
	n := len(src)
	for i < n {
		d := src[i]
		if (d >= '0' && d <= '9') || d == '.' || d == 'e' || d == 'E' || d == '+' || d == '-' {
			i++
			continue
		}
		break
	}
	return i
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
				end := scanJSONString(src, i)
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

func scanJSONString(src []byte, start int) int {
	return scanJSONStringEnd(src, start)
}

func scanJSONStringEndScalar(src []byte, start int) int {
	if start >= len(src) || src[start] != '"' {
		return -1
	}
	return scanJSONStringTailScalar(src, start+1)
}

func scanJSONStringTailScalar(src []byte, i int) int {
	n := len(src)
	for i < n {
		c := src[i]
		if c == '"' {
			return i + 1
		}
		if c == '\\' {
			i += 2
			if i > n {
				return -1
			}
			continue
		}
		i++
	}
	return -1
}

func scanJSONValue(src []byte, start int) int {
	n := len(src)
	if start >= n {
		return -1
	}
	c := src[start]
	if c == '"' {
		return scanJSONStringEnd(src, start)
	}
	if c >= '0' && c <= '9' {
		return scanJSONNumberTail(src, start+1)
	}
	return scanJSONValueSlow(src, start)
}

func scanJSONValueSlow(src []byte, start int) int {
	n := len(src)
	if start >= n {
		return -1
	}
	switch src[start] {
	case '-':
		return scanJSONNumberTail(src, start+1)
	case '[':
		depth := 0
		i := start
		for i < n {
			ch := src[i]
			if ch == '"' {
				e := scanJSONStringEnd(src, i)
				if e < 0 {
					return -1
				}
				i = e
				continue
			}
			if ch == '[' {
				depth++
			} else if ch == ']' {
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return -1
	case 't':
		if start+4 <= n && binary.LittleEndian.Uint32(src[start:start+4]) == 0x65757274 { // "true"
			return start + 4
		}
		return -1
	case 'f':
		if start+5 <= n && binary.LittleEndian.Uint32(src[start:start+4]) == 0x736c6166 && src[start+4] == 'e' { // "false"
			return start + 5
		}
		return -1
	case 'n':
		if start+4 <= n && binary.LittleEndian.Uint32(src[start:start+4]) == 0x6c6c756e { // "null"
			return start + 4
		}
		return -1
	default:
		return -1
	}
}

func parseCanonicalIntStrict(b []byte) (int64, bool) {
	n := len(b)
	if n == 0 || n > 18 || b[0] < '0' || b[0] > '9' || (n > 1 && b[0] == '0') {
		return parseCanonicalIntSlow(b)
	}
	u := int64(b[0] - '0')
	for i := 1; i < n; i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		u = u*10 + int64(c-'0')
	}
	return u, true
}

func parseCanonicalIntSlow(b []byte) (int64, bool) {
	n := len(b)
	if n == 0 || n > 20 {
		return 0, false
	}
	c0 := b[0]
	neg := false
	i := 0
	if c0 == '-' {
		neg = true
		i = 1
		if i >= n {
			return 0, false
		}
	}
	if n-i > 1 && b[i] == '0' {
		return 0, false
	}
	var u uint64
	const maxPos = uint64(1)<<63 - 1
	const maxNeg = uint64(1) << 63
	for ; i < n; i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if neg {
			if u > (maxNeg-d)/10 {
				return 0, false
			}
		} else {
			if u > (maxPos-d)/10 {
				return 0, false
			}
		}
		u = u*10 + d
	}
	if neg {
		if u == 0 {
			return 0, false // preserve "-0"
		}
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	return int64(u), true
}

func appendSignedInt(dst []byte, v int64) []byte {
	var buf [24]byte
	neg := v < 0
	u := uint64(v)
	if neg {
		u = 0 - u
	}
	pos := len(buf)
	if u == 0 {
		pos--
		buf[pos] = '0'
	} else {
		for u > 0 {
			pos--
			buf[pos] = byte('0' + u%10)
			u /= 10
		}
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return append(dst, buf[pos:]...)
}

// --- O(1)-RAM Streaming Follower Apply Decoder ---

// CompactBatchCursor streams mutations one row at a time directly out of an
// RMB1 wire/WAL buffer with O(1) bounded scratch memory and zero heap
// allocations warm.
type CompactBatchCursor struct {
	// MaxRows bounds decoded rows (defaults to MaxMutations when zero).
	MaxRows int

	body        []byte
	mode        uint8
	flags       uint8
	rows        int
	rowIdx      int
	allSingle   bool
	keyMode     uint8
	keyPrefix   []byte
	keyPadWidth uint8
	keyPrev     int64
	keyPos      int
	metaMode    uint8
	metaConst   MutationKind
	metaPos     int
	auxPos      int
	valPos      int
	holeSeen    [rmbMaxTemplates * rmbMaxHoles]bool
	tmplCount   int
	templates   [rmbMaxTemplates]rmbTemplateDef
	holePos     [rmbMaxTemplates * rmbMaxHoles]uint16
	holes       [rmbMaxTemplates * rmbMaxHoles]rmbHoleSpec
	staticBuf   []byte // slices into body
	dictEntries []rmbBytesSpan

	// VCR1 auto-dispatch state (zero allocs warm).
	isVCR1     bool
	vcrBatch   VCRBatchView
	vcrScratch VCRScratch
	vcrKeyMode bool
	vcrKeyPad  uint8
	vcrValJSON bool
	vcrSegs    []rmbBytesSpan
	vcrSegData []byte
}

// Open validates the RMB1 or VCR1 header, Castagnoli CRC32C, key/meta/aux
// headers, and descriptors, positioning the cursor at row 0. Returns the
// trailing bytes after the frame. Fails closed on any corruption or truncation.
func (c *CompactBatchCursor) Open(src []byte) ([]byte, error) {
	maxRows := c.MaxRows
	if maxRows <= 0 {
		maxRows = MaxMutations
	}
	if len(src) >= 4 && src[0] == vcrMagic0 && src[1] == vcrMagic1 && src[2] == vcrMagic2 && src[3] == vcrMagic3 {
		return c.openVCR1(src, maxRows)
	}
	c.isVCR1 = false
	if len(src) < rmbHdrLen+rmbCRCLen ||
		src[0] != rmbMagic0 || src[1] != rmbMagic1 || src[2] != rmbMagic2 || src[3] != rmbMagic3 ||
		src[4] != rmbVersion || src[7] != 0 {
		return nil, ErrCompactBatchCorrupt
	}
	mode := src[5]
	flags := src[6]
	if (mode != rmbModeRaw && mode != rmbModeTemplate) || flags&^rmbFlagHasAux != 0 {
		return nil, ErrCompactBatchCorrupt
	}
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	bodyLenU := binary.LittleEndian.Uint32(src[12:16])
	if uint64(rowsU) > uint64(maxRows) {
		return nil, ErrCompactBatchCorrupt
	}
	total := uint64(rmbHdrLen) + uint64(bodyLenU) + rmbCRCLen
	if total > uint64(len(src)) {
		return nil, ErrCompactBatchCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[rmbHdrLen+int(bodyLenU) : int(total)])
	gotCRC := crc32.Checksum(src[:rmbHdrLen+int(bodyLenU)], castagnoliTable)
	if gotCRC != wantCRC {
		return nil, ErrCompactBatchCorrupt
	}

	body := src[rmbHdrLen : rmbHdrLen+int(bodyLenU) : rmbHdrLen+int(bodyLenU)]
	c.body = body
	c.mode = mode
	c.flags = flags
	c.rows = int(rowsU)
	c.rowIdx = 0
	c.tmplCount = 0
	c.dictEntries = c.dictEntries[:0]
	c.allSingle = false

	if c.rows == 0 {
		if len(body) != 0 {
			return nil, ErrCompactBatchCorrupt
		}
		return src[int(total):], nil
	}

	pos := 0
	// Parse key header (and validate/skip key payloads to find meta offset).
	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	c.keyMode = body[pos]
	pos++
	switch c.keyMode {
	case rmbKeyRaw:
		c.keyPos = pos
		for range c.rows {
			_, next, ok := readUvarintBytes(body, pos)
			if !ok {
				return nil, ErrCompactBatchCorrupt
			}
			pos = next
		}
	case rmbKeyPrefix:
		pref, next, ok := readUvarintBytes(body, pos)
		if !ok {
			return nil, ErrCompactBatchCorrupt
		}
		c.keyPrefix = pref
		pos = next
		c.keyPos = pos
		for range c.rows {
			_, next, ok = readUvarintBytes(body, pos)
			if !ok {
				return nil, ErrCompactBatchCorrupt
			}
			pos = next
		}
	case rmbKeyPrefixInt:
		pref, next, ok := readUvarintBytes(body, pos)
		if !ok || next+9 > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		c.keyPrefix = pref
		c.keyPadWidth = body[next]
		c.keyPrev = int64(binary.LittleEndian.Uint64(body[next+1 : next+9]))
		pos = next + 9
		c.keyPos = pos
		for i := 1; i < c.rows; i++ {
			_, n := binary.Uvarint(body[pos:])
			if n <= 0 {
				return nil, ErrCompactBatchCorrupt
			}
			pos += n
		}
	default:
		return nil, ErrCompactBatchCorrupt
	}

	// Parse meta section.
	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	c.metaMode = body[pos]
	pos++
	switch c.metaMode {
	case rmbMetaConst:
		if pos >= len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		k := MutationKind(body[pos])
		if k == 0 || k > MutationCheckAbsent {
			return nil, ErrCompactBatchCorrupt
		}
		c.metaConst = k
		pos++
	case rmbMetaPer:
		if pos+c.rows > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		c.metaPos = pos
		for i := range c.rows {
			k := MutationKind(body[pos+i])
			if k == 0 || k > MutationCheckAbsent {
				return nil, ErrCompactBatchCorrupt
			}
		}
		pos += c.rows
	default:
		return nil, ErrCompactBatchCorrupt
	}

	// Locate aux section if present.
	if flags&rmbFlagHasAux != 0 {
		c.auxPos = pos
		for range c.rows {
			if pos >= len(body) {
				return nil, ErrCompactBatchCorrupt
			}
			af := body[pos]
			pos++
			if af&^rmbAuxMask != 0 {
				return nil, ErrCompactBatchCorrupt
			}
			if af&rmbAuxTimes != 0 {
				if pos+hlc.StatementTimesBytes > len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				pos += hlc.StatementTimesBytes
			}
			if af&rmbAuxCompare != 0 {
				if pos+MutationDigestCompareBytes > len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				pos += MutationDigestCompareBytes
			}
		}
	}

	if mode == rmbModeRaw {
		c.valPos = pos
		return src[int(total):], nil
	}

	// Parse template descriptors.
	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	tc := int(body[pos])
	pos++
	if tc == 0 || tc > rmbMaxTemplates {
		return nil, ErrCompactBatchCorrupt
	}
	c.tmplCount = tc
	holeBase := 0
	for t := range tc {
		sLen, n := binary.Uvarint(body[pos:])
		if n <= 0 || sLen > rmbMaxStaticLen || sLen > uint64(len(body)-pos-n) {
			return nil, ErrCompactBatchCorrupt
		}
		pos += n
		sOff := uint32(pos)
		pos += int(sLen)
		if pos+2 > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		hc := int(binary.LittleEndian.Uint16(body[pos : pos+2]))
		pos += 2
		if hc == 0 || hc > rmbMaxHoles || holeBase+hc > len(c.holePos) {
			return nil, ErrCompactBatchCorrupt
		}
		if pos+hc*2 > len(body) {
			return nil, ErrCompactBatchCorrupt
		}
		var prevPos uint16
		for h := range hc {
			hp := binary.LittleEndian.Uint16(body[pos : pos+2])
			pos += 2
			if uint64(hp) > sLen || (h > 0 && hp < prevPos) {
				return nil, ErrCompactBatchCorrupt
			}
			prevPos = hp
			c.holePos[holeBase+h] = hp
		}
		for h := range hc {
			if pos >= len(body) {
				return nil, ErrCompactBatchCorrupt
			}
			idx := holeBase + h
			hk := body[pos]
			pos++
			hs := rmbHoleSpec{kind: hk}
			c.holeSeen[idx] = false
			switch hk {
			case rmbHoleRaw:
			case rmbHoleConst:
				cb, next, ok := readUvarintBytes(body, pos)
				if !ok {
					return nil, ErrCompactBatchCorrupt
				}
				hs.constOff = uint32(next - len(cb))
				hs.constLen = uint32(len(cb))
				pos = next
			case rmbHoleDict:
				if pos >= len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				dc := int(body[pos])
				pos++
				if dc == 0 || dc > rmbMaxDictSize {
					return nil, ErrCompactBatchCorrupt
				}
				hs.dictCount = uint8(dc)
				hs.dictStart = uint16(len(c.dictEntries))
				for range dc {
					eb, next, ok := readUvarintBytes(body, pos)
					if !ok {
						return nil, ErrCompactBatchCorrupt
					}
					c.dictEntries = append(c.dictEntries, rmbBytesSpan{off: uint32(next - len(eb)), len: uint32(len(eb))})
					pos = next
				}
			case rmbHoleIntDelta:
				if pos+8 > len(body) {
					return nil, ErrCompactBatchCorrupt
				}
				hs.base = int64(binary.LittleEndian.Uint64(body[pos : pos+8]))
				hs.prevInt = hs.base
				pos += 8
			case rmbHoleStrPrefix:
				pb, next, ok := readUvarintBytes(body, pos)
				if !ok {
					return nil, ErrCompactBatchCorrupt
				}
				hs.constOff = uint32(next - len(pb))
				hs.constLen = uint32(len(pb))
				pos = next
			default:
				return nil, ErrCompactBatchCorrupt
			}
			c.holes[idx] = hs
		}
		c.templates[t] = rmbTemplateDef{
			staticOff: sOff,
			staticLen: uint32(sLen),
			holeStart: uint16(holeBase),
			holeCount: uint16(hc),
		}
		holeBase += hc
	}

	if pos >= len(body) {
		return nil, ErrCompactBatchCorrupt
	}
	tmMode := body[pos]
	pos++
	if tmMode > 1 || (tmMode == 0 && tc != 1) {
		return nil, ErrCompactBatchCorrupt
	}
	c.allSingle = tmMode == 0
	c.valPos = pos
	return src[int(total):], nil
}

func (c *CompactBatchCursor) openVCR1(src []byte, maxRows int) ([]byte, error) {
	c.isVCR1 = false
	c.rows = 0
	c.rowIdx = 0
	if len(src) < vcrHeaderLen+vcrTrailerLen {
		return nil, errors.Join(ErrCompactBatchCorrupt, ErrVCR1Corrupt)
	}
	totalLen := binary.LittleEndian.Uint32(src[36:40])
	if uint64(totalLen) < uint64(vcrHeaderLen+vcrTrailerLen) || uint64(totalLen) > uint64(len(src)) {
		return nil, errors.Join(ErrCompactBatchCorrupt, ErrVCR1Corrupt)
	}
	frame := src[:totalLen]
	if err := DecodeVCR1ViewInto(&c.vcrBatch, frame, &c.vcrScratch); err != nil {
		return nil, errors.Join(ErrCompactBatchCorrupt, err)
	}
	n := int(c.vcrBatch.Rows)
	if n > maxRows || c.vcrBatch.Cols < 2 || n == 0 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	tag := c.vcrBatch.LSNs[0]
	if tag&vcrBatchTagMask != vcrBatchMagicTag || tag&vcrBatchReservedM != 0 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	for r := 1; r < n; r++ {
		if c.vcrBatch.LSNs[r] != tag {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
	}
	keyPrefix := tag&vcrBatchKeyModeBit != 0
	valJSON := tag&vcrBatchValModeBit != 0
	keyPad := uint8(tag & vcrBatchPadMask)
	if !keyPrefix && keyPad != 0 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	if keyPrefix && keyPad > 20 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	if c.vcrBatch.Columns[0].Kind != VCRColString || c.vcrBatch.Columns[1].Kind != VCRColString {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	if keyPrefix {
		for r := range n {
			if c.vcrBatch.PKs[r] > math.MaxInt64 {
				c.vcrBatch.Rows = 0
				return nil, ErrCompactBatchCorrupt
			}
		}
	}
	if valJSON {
		if c.vcrBatch.Cols < 3 || c.vcrBatch.Columns[1].IsNull(0) {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		segData := c.vcrBatch.Columns[1].Strs[0]
		if len(segData) < 2 || len(segData) > rmbMaxStaticLen {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		segCount := int(binary.LittleEndian.Uint16(segData[0:2]))
		wantSegs := int(c.vcrBatch.Cols) - 1
		if segCount != wantSegs || segCount < 2 {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		c.vcrSegs = slices.Grow(c.vcrSegs[:0], segCount)[:segCount]
		pos := 2
		for s := range segCount {
			if pos+2 > len(segData) {
				c.vcrBatch.Rows = 0
				return nil, ErrCompactBatchCorrupt
			}
			ln := int(binary.LittleEndian.Uint16(segData[pos : pos+2]))
			pos += 2
			if pos+ln > len(segData) {
				c.vcrBatch.Rows = 0
				return nil, ErrCompactBatchCorrupt
			}
			c.vcrSegs[s] = rmbBytesSpan{off: uint32(pos), len: uint32(ln)}
			pos += ln
		}
		if pos != len(segData) {
			c.vcrBatch.Rows = 0
			return nil, ErrCompactBatchCorrupt
		}
		c.vcrSegData = segData
	} else if c.vcrBatch.Cols != 2 {
		c.vcrBatch.Rows = 0
		return nil, ErrCompactBatchCorrupt
	}
	c.isVCR1 = true
	c.vcrKeyMode = keyPrefix
	c.vcrKeyPad = keyPad
	c.vcrValJSON = valJSON
	c.rows = n
	c.rowIdx = 0
	return src[totalLen:], nil
}

// Rows returns the total number of mutations in the opened batch.
func (c *CompactBatchCursor) Rows() int { return c.rows }

// NextMutationInto decodes the next mutation as a MutationView directly into
// caller-owned keyDst, valDst, and timesDst with O(1) RAM and zero heap
// allocations warm. Returns ok=false once all rows have been streamed.
func (c *CompactBatchCursor) NextMutationInto(keyDst, valDst []byte, timesDst *hlc.StatementTimes) (
	view MutationView, ok bool, err error,
) {
	kind, key, val, hasTimes, expLen, expDigest, returnDoc, hasMore, decErr := c.nextRowInto(keyDst, valDst, timesDst)
	if decErr != nil || !hasMore {
		return MutationView{}, false, decErr
	}
	view = MutationView{
		Kind:                kind,
		Key:                 key,
		Value:               val,
		ReturnDoc:           returnDoc,
		ExpectedValueLength: expLen,
		ExpectedValueDigest: expDigest,
	}
	if hasTimes && timesDst != nil {
		view.Times = timesDst
	}
	return view, true, nil
}

// NextRowInto decodes the next mutation directly into caller-owned keyDst and
// valDst with O(1) RAM and zero heap allocations warm. Returns hasMore=false
// once all rows have been streamed.
func (c *CompactBatchCursor) NextRowInto(keyDst, valDst []byte, timesDst *hlc.StatementTimes) (
	kind MutationKind,
	key, val []byte,
	hasTimes bool,
	expLen uint64,
	expDigest Digest,
	ok bool,
	err error,
) {
	kind, key, val, hasTimes, expLen, expDigest, _, ok, err = c.nextRowInto(keyDst, valDst, timesDst)
	return kind, key, val, hasTimes, expLen, expDigest, ok, err
}

func (c *CompactBatchCursor) nextRowInto(keyDst, valDst []byte, timesDst *hlc.StatementTimes) (
	kind MutationKind,
	key, val []byte,
	hasTimes bool,
	expLen uint64,
	expDigest Digest,
	returnDoc bool,
	ok bool,
	err error,
) {
	if c.isVCR1 {
		if c.rowIdx >= c.rows {
			return 0, nil, nil, false, 0, Digest{}, false, false, nil
		}
		r := c.rowIdx
		c.rowIdx = r + 1
		kind, validKind := vcrOpToMutationKind(c.vcrBatch.Ops[r])
		if !validKind {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		if c.vcrKeyMode {
			key = append(keyDst[:0], c.vcrBatch.Columns[0].Strs[r]...)
			key = formatKeySuffixUint(key, int64(c.vcrBatch.PKs[r]), c.vcrKeyPad)
		} else {
			key = append(keyDst[:0], c.vcrBatch.Columns[0].Strs[r]...)
		}
		if !c.vcrValJSON {
			val = append(valDst[:0], c.vcrBatch.Columns[1].Strs[r]...)
		} else if c.vcrBatch.Columns[2].IsNull(r) {
			val = valDst[:0]
		} else {
			numFields := int(c.vcrBatch.Cols) - 2
			val = valDst[:0]
			seg0 := c.vcrSegs[0]
			val = append(val, c.vcrSegData[seg0.off:seg0.off+seg0.len]...)
			for f := range numFields {
				cv := &c.vcrBatch.Columns[2+f]
				if cv.Kind == VCRColInt64 {
					val = appendSignedInt(val, cv.Ints[r])
				} else {
					val = append(val, cv.Strs[r]...)
				}
				seg := c.vcrSegs[f+1]
				val = append(val, c.vcrSegData[seg.off:seg.off+seg.len]...)
			}
		}
		return kind, key, val, false, 0, Digest{}, false, true, nil
	}
	body := c.body
	bodyLen := len(body)
	if c.rowIdx >= c.rows {
		if c.valPos != bodyLen {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		return 0, nil, nil, false, 0, Digest{}, false, false, nil
	}
	row := c.rowIdx
	c.rowIdx++

	// 1. Decode key.
	key = keyDst[:0]
	switch c.keyMode {
	case rmbKeyRaw:
		kb, next, valid := readUvarintBytes(body, c.keyPos)
		if !valid {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		key = append(key, kb...)
		c.keyPos = next
	case rmbKeyPrefix:
		sb, next, valid := readUvarintBytes(body, c.keyPos)
		if !valid {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		key = append(key, c.keyPrefix...)
		key = append(key, sb...)
		c.keyPos = next
	case rmbKeyPrefixInt:
		var num int64
		if row == 0 {
			num = c.keyPrev
		} else {
			u, n := binary.Uvarint(body[c.keyPos:])
			if n <= 0 {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			c.keyPos += n
			num = c.keyPrev + zigzagDecode(u)
			c.keyPrev = num
		}
		key = append(key, c.keyPrefix...)
		key = formatKeySuffixUint(key, num, c.keyPadWidth)
	}
	if len(key) > MaxMutationKeyBytes {
		return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
	}

	// 2. Decode kind.
	if c.metaMode == rmbMetaConst {
		kind = c.metaConst
	} else {
		kind = MutationKind(body[c.metaPos+row])
	}

	// 3. Decode optional aux.
	if c.flags&rmbFlagHasAux != 0 {
		af := body[c.auxPos]
		c.auxPos++
		if af&rmbAuxTimes != 0 {
			if timesDst != nil {
				copy(timesDst[:], body[c.auxPos:c.auxPos+hlc.StatementTimesBytes])
			}
			c.auxPos += hlc.StatementTimesBytes
			hasTimes = true
		}
		if af&rmbAuxCompare != 0 {
			expLen = binary.LittleEndian.Uint64(body[c.auxPos : c.auxPos+8])
			copy(expDigest[:], body[c.auxPos+8:c.auxPos+MutationDigestCompareBytes])
			c.auxPos += MutationDigestCompareBytes
		}
		returnDoc = af&rmbAuxReturnDoc != 0
	}

	// 4. Decode value.
	val = valDst[:0]
	if !kind.StoresRow() {
		return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
	}
	if c.mode == rmbModeRaw {
		vb, next, valid := readUvarintBytes(body, c.valPos)
		if !valid || len(vb) > MaxMutationValueBytes {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		val = append(val, vb...)
		c.valPos = next
		return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
	}

	var tid uint8
	valPos := c.valPos
	if c.allSingle {
		tid = 0
	} else {
		if valPos >= bodyLen {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		tid = body[valPos]
		valPos++
	}
	if tid == rmbRawSentinel {
		vb, next, valid := readUvarintBytes(body, valPos)
		if !valid || len(vb) > MaxMutationValueBytes {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
		val = append(val, vb...)
		c.valPos = next
		return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
	}
	if int(tid) >= c.tmplCount {
		return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
	}
	td := &c.templates[tid]
	static := body[td.staticOff : td.staticOff+td.staticLen]
	staticAt := uint16(0)
	hBase := int(td.holeStart)
	hc := int(td.holeCount)
	for h := range hc {
		idx := hBase + h
		hp := c.holePos[idx]
		val = append(val, static[staticAt:hp]...)
		staticAt = hp
		hs := &c.holes[idx]
		switch hs.kind {
		case rmbHoleConst:
			val = append(val, body[hs.constOff:hs.constOff+hs.constLen]...)
		case rmbHoleDict:
			if valPos >= bodyLen {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			code := int(body[valPos])
			valPos++
			if code >= int(hs.dictCount) {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			sp := c.dictEntries[int(hs.dictStart)+code]
			val = append(val, body[sp.off:sp.off+sp.len]...)
		case rmbHoleIntDelta:
			var iv int64
			if !c.holeSeen[idx] {
				c.holeSeen[idx] = true
				iv = hs.base
			} else {
				u, n := binary.Uvarint(body[valPos:])
				if n <= 0 {
					return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
				}
				valPos += n
				iv = hs.prevInt + zigzagDecode(u)
				hs.prevInt = iv
			}
			val = appendSignedInt(val, iv)
		case rmbHoleStrPrefix:
			tb, next, valid := readUvarintBytes(body, valPos)
			if !valid {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			val = append(val, body[hs.constOff:hs.constOff+hs.constLen]...)
			val = append(val, tb...)
			valPos = next
		default:
			vb, next, valid := readUvarintBytes(body, valPos)
			if !valid {
				return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
			}
			val = append(val, vb...)
			valPos = next
		}
		if len(val) > MaxMutationValueBytes {
			return 0, nil, nil, false, 0, Digest{}, false, false, ErrCompactBatchCorrupt
		}
	}
	val = append(val, static[staticAt:]...)
	c.valPos = valPos
	return kind, key, val, hasTimes, expLen, expDigest, returnDoc, true, nil
}

type compactBatchCursorScratch struct {
	cursor         CompactBatchCursor
	key            [MaxMutationKeyBytes]byte
	val            []byte
	times          hlc.StatementTimes
	hash           hash.Hash
	framing        [8]byte
	relationHeader [relationBatchHeaderBytes]byte
	mutationHeader [mutationHeaderBytes]byte
	compare        [mutationDigestCompareBytes]byte
	digest         [sha256.Size]byte
}

var compactBatchCursorScratchPool = sync.Pool{
	New: func() any {
		return &compactBatchCursorScratch{val: make([]byte, 0, 1024)}
	},
}

// AcquireCompactBatchCursor borrows a reusable CompactBatchCursor for O(1)-RAM
// streaming validation or inspection. Call ReleaseCompactBatchCursor when done.
func AcquireCompactBatchCursor() *CompactBatchCursor {
	return compactBatchCursorPool.Get().(*CompactBatchCursor)
}

// ReleaseCompactBatchCursor returns a cursor previously obtained from
// AcquireCompactBatchCursor.
func ReleaseCompactBatchCursor(c *CompactBatchCursor) {
	if c == nil {
		return
	}
	c.body = nil
	c.keyPrefix = nil
	c.staticBuf = nil
	c.dictEntries = c.dictEntries[:0]
	c.isVCR1 = false
	c.vcrBatch.Rows = 0
	c.vcrSegData = nil
	compactBatchCursorPool.Put(c)
}

var compactBatchCursorPool = sync.Pool{
	New: func() any { return new(CompactBatchCursor) },
}

// --- Shared helpers ---

func commonPrefix(a, b []byte) []byte {
	n := min(len(a), len(b))
	i := 0
	for n-i >= 8 {
		va := binary.LittleEndian.Uint64(a[i : i+8])
		vb := binary.LittleEndian.Uint64(b[i : i+8])
		if diff := va ^ vb; diff != 0 {
			return a[:i+bits.TrailingZeros64(diff)/8]
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return a[:i]
}

func zigzagEncode(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

func zigzagDecode(u uint64) int64 {
	return int64(u>>1) ^ -int64(u&1)
}

func uvarintLen(u uint64) int {
	return (bits.Len64(u|1) + 6) / 7
}

func appendUvarintFast(dst []byte, u uint64) []byte {
	if u < 0x80 {
		return append(dst, byte(u))
	}
	if u < 0x4000 {
		return append(dst, byte(u)|0x80, byte(u>>7))
	}
	return binary.AppendUvarint(dst, u)
}

func readUvarintBytes(src []byte, pos int) ([]byte, int, bool) {
	if pos >= len(src) {
		return nil, 0, false
	}
	b0 := src[pos]
	if b0 < 0x80 {
		l := int(b0)
		start := pos + 1
		end := start + l
		if end > len(src) {
			return nil, 0, false
		}
		return src[start:end], end, true
	}
	l, n := binary.Uvarint(src[pos:])
	if n <= 0 || l > uint64(len(src)-pos-n) {
		return nil, 0, false
	}
	start := pos + n
	end := start + int(l)
	return src[start:end], end, true
}

func appendUvarintBytes(dst, b []byte) []byte {
	if len(b) < 0x80 {
		dst = append(dst, byte(len(b)))
		return append(dst, b...)
	}
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func rmbGrowI64(s []int64, n int) []int64 {
	if cap(s) < n {
		return make([]int64, n)
	}
	return s[:n]
}

func rmbGrowU8(s []uint8, n int) []uint8 {
	if cap(s) < n {
		return make([]uint8, n)
	}
	return s[:n]
}

func rmbGrowU32(s []uint32, n int) []uint32 {
	if cap(s) < n {
		return make([]uint32, n)
	}
	return s[:n]
}
