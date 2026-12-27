package replication

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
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

type rmbBytesSpan struct {
	off uint32
	len uint32
}

// CompactBatchEncoder reuses scratch buffers for RMB1 and VCR1 mutation
// frames so warm encodes perform zero heap allocations.
type CompactBatchEncoder struct {
	// MaxRows bounds encoded rows (defaults to MaxMutations when zero).
	MaxRows int

	bodyBuf     []byte
	staticArena []byte
	holePos     []uint16
	templates   []rmbTemplateDef
	rowTmpl     []uint8
	rowHoles    []rmbBytesSpan // flat spans indexed by rowHoleOff
	holeInts    []int64        // cached parsed int64 parallel to rowHoles
	holeCodes   []uint8        // cached dict slot code parallel to rowHoles
	rowHoleOff  []uint32
	holeWork    []rmbDictBuild
	keyNums     []int64
	tmplHolePos [rmbMaxHoles]uint16
	auxHoles    [rmbMaxHoles]rmbBytesSpan
	tmplStatic  []byte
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

func compactRowLimit(limit int) int {
	if limit <= 0 {
		return MaxMutations
	}
	return limit
}

func validCompactMutation(m *Mutation) bool {
	return len(m.Key) <= MaxMutationKeyBytes && len(m.Value) <= MaxMutationValueBytes &&
		m.Kind != 0 && m.Kind <= MutationCheckAbsent
}

func hasCompactAux(m *Mutation) bool {
	return m.Times != nil || m.Kind.carriesCompare() || m.ReturnDoc
}

// EncodeInto appends an RMB1 frame, choosing VCR1 only when it is strictly
// smaller and can represent every mutation without auxiliary metadata.
func (e *CompactBatchEncoder) EncodeInto(dst []byte, muts []Mutation) ([]byte, error) {
	n := len(muts)
	if n > compactRowLimit(e.MaxRows) || uint64(n) > math.MaxUint32 {
		return dst, ErrCompactBatchCorrupt
	}
	if n == 0 {
		return appendRMBFrame(dst, rmbModeRaw, 0, 0, nil), nil
	}

	hasAux := false
	for i := range muts {
		if !validCompactMutation(&muts[i]) {
			return dst, ErrCompactBatchCorrupt
		}
		hasAux = hasAux || hasCompactAux(&muts[i])
	}

	body, mode := e.encodeRMBBody(muts, hasAux)
	e.bodyBuf = body
	var flags uint8
	if hasAux {
		flags = rmbFlagHasAux
	} else if n >= 2 {
		// Compare complete frame sizes before copying or checksumming RMB1.
		if frame, ok := e.tryEncodeVCR1(muts); ok && len(frame) < rmbHdrLen+len(body)+rmbCRCLen {
			return append(dst, frame...), nil
		}
	}
	return appendRMBFrame(dst, mode, flags, n, body), nil
}

func appendRMBFrame(dst []byte, mode, flags uint8, rows int, body []byte) []byte {
	start := len(dst)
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
	if n < 2 {
		return appendRawKeys(dst, muts)
	}
	// Compute longest common prefix across all keys.
	lcp := muts[0].Key
	for i := 1; i < n && len(lcp) > 0; i++ {
		lcp = commonPrefix(lcp, muts[i].Key)
	}
	if len(lcp) == 0 {
		return appendRawKeys(dst, muts)
	}

	// Measure raw key cost.
	rawCost := 1
	for i := range muts {
		rawCost += uvarintLen(uint64(len(muts[i].Key))) + len(muts[i].Key)
	}

	// Check prefix + fixed-width decimal numeric suffix (e.g. "ord_00001").
	suf0 := muts[0].Key[len(lcp):]
	if len(suf0) > 0 && len(suf0) <= 18 {
		padWidth := uint8(0)
		if len(suf0) > 1 && suf0[0] == '0' {
			padWidth = uint8(len(suf0))
		}
		e.keyNums = resizeScratch(e.keyNums, n)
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
	return appendRawKeys(dst, muts)
}

func appendRawKeys(dst []byte, muts []Mutation) []byte {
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

// encodeRMBBody shares the key, metadata, and optional auxiliary streams
// between both modes. Keep the candidate's capacity on a raw fallback.
func (e *CompactBatchEncoder) encodeRMBBody(muts []Mutation, hasAux bool) ([]byte, uint8) {
	dst := e.encodeKeys(e.bodyBuf[:0], muts)
	dst = encodeMeta(dst, muts)
	if hasAux {
		dst = encodeAux(dst, muts)
	}
	if len(muts) >= 2 {
		if single, ok := e.collectTemplates(muts); ok {
			e.classifyHoles(muts)
			candidate, rawSize := e.appendTemplateValues(dst, muts, single)
			if len(candidate)-len(dst) < rawSize {
				return candidate, rmbModeTemplate
			}
			dst = candidate[:len(dst)]
		}
	}
	for i := range muts {
		if muts[i].Kind.StoresRow() {
			dst = appendUvarintBytes(dst, muts[i].Value)
		}
	}
	return dst, rmbModeRaw
}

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

// resizeScratch discards stale contents when growth is necessary.
func resizeScratch[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}
