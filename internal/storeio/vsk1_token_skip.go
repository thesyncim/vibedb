package storeio

import (
	"encoding/binary"
	"math"
	"slices"
	"unicode"
	"unicode/utf8"
)

const (
	vsk1TTMagic0    = 'V'
	vsk1TTMagic1    = 'T'
	vsk1TTMagic2    = 'T'
	vsk1TTMagic3    = '1'
	vsk1TTVersion   = 1
	vsk1TTHdrLen    = 32
	vsk1TTCRCOffset = 28

	// VSK1TokenMinLen is the minimum ASCII alphanumeric/underscore token length
	// indexed by VSK1FilterTokenFuse8.
	VSK1TokenMinLen = 2

	// Standalone VTT1 token+trigram filter trailer flags.
	VSK1TTFlagHasToken       uint8 = 1 << 0
	VSK1TTFlagHasTrigram     uint8 = 1 << 1
	VSK1TTFlagHasFoldToASCII uint8 = 1 << 2
	VSK1TTFlagAllNull        uint8 = 1 << 3

	vsk1TTAllFlags = VSK1TTFlagHasToken | VSK1TTFlagHasTrigram | VSK1TTFlagHasFoldToASCII | VSK1TTFlagAllNull

	vsk1FNVOffset64 uint64 = 14695981039346656037
	vsk1FNVPrime64  uint64 = 1099511628211
)

// VSK1TokenScratch holds reusable build buffers for zero-alloc-warm extraction
// and Binary-Fuse3 construction of token and trigram skip filters.
type VSK1TokenScratch struct {
	tokHashes []uint64
	triHashes []uint64
	t2count   []uint8
	t2hash    []uint64
	queue     []uint32
	order     []vsk1BuildEntry
	fp        []uint8
}

// Reset clears the scratch lengths while retaining capacity for warm reuse.
func (s *VSK1TokenScratch) Reset() {
	if s == nil {
		return
	}
	s.tokHashes = s.tokHashes[:0]
	s.triHashes = s.triHashes[:0]
	s.queue = s.queue[:0]
	s.order = s.order[:0]
	s.fp = s.fp[:0]
}

func vsk1FoldASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func vsk1IsTokenByteLower(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}

func vsk1NonASCIIFoldsToASCII(r rune) bool {
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		if f < 0x80 {
			return true
		}
	}
	return false
}

func vsk1TextHasFoldToASCII(s []byte) bool {
	for i := 0; i < len(s); {
		if s[i] < 0x80 {
			i++
			continue
		}
		r, n := utf8.DecodeRune(s[i:])
		i += n
		if r >= 0x80 && vsk1NonASCIIFoldsToASCII(r) {
			return true
		}
	}
	return false
}

func vsk1HashTokenLower(b []byte) (uint64, bool) {
	if len(b) < VSK1TokenMinLen {
		return 0, false
	}
	h := vsk1FNVOffset64
	for _, c := range b {
		lc := vsk1FoldASCII(c)
		if !vsk1IsTokenByteLower(lc) {
			return 0, false
		}
		h ^= uint64(lc)
		h *= vsk1FNVPrime64
	}
	return vsk1Mix64(h), true
}

func vsk1HashTrigramLower(b0, b1, b2 byte) uint64 {
	x := uint64(vsk1FoldASCII(b0)) |
		uint64(vsk1FoldASCII(b1))<<8 |
		uint64(vsk1FoldASCII(b2))<<16
	return vsk1Mix64(x ^ 0x9e3779b97f4a7c15)
}

func vsk1AppendValueTokenHashes(dst []uint64, s []byte) []uint64 {
	i := 0
	for i < len(s) {
		lc := vsk1FoldASCII(s[i])
		if !vsk1IsTokenByteLower(lc) {
			i++
			continue
		}
		start := i
		h := vsk1FNVOffset64
		for i < len(s) {
			c := vsk1FoldASCII(s[i])
			if !vsk1IsTokenByteLower(c) {
				break
			}
			h ^= uint64(c)
			h *= vsk1FNVPrime64
			i++
		}
		if i-start >= VSK1TokenMinLen {
			dst = append(dst, vsk1Mix64(h))
		}
	}
	return dst
}

func vsk1AppendValueTrigramHashes(dst []uint64, s []byte) []uint64 {
	for i := 0; i+2 < len(s); i++ {
		dst = append(dst, vsk1HashTrigramLower(s[i], s[i+1], s[i+2]))
	}
	return dst
}

func vsk1BuildFuse8Filter(
	hashes []uint64,
	seedBase uint32,
	sc *VSK1TokenScratch,
) (fp []uint8, segLen uint32, segCount uint16, seed uint32, ok bool) {
	fp, segLen, segCount, seed, _, ok = vsk1BuildFuse8FilterDistinct(hashes, seedBase, sc)
	return fp, segLen, segCount, seed, ok
}

func vsk1BuildFuse8FilterDistinct(
	hashes []uint64,
	seedBase uint32,
	sc *VSK1TokenScratch,
) (fp []uint8, segLen uint32, segCount uint16, seed uint32, distinct int, ok bool) {
	hashes = vsk1DedupHashes(hashes)
	if len(hashes) == 0 {
		return nil, 0, 0, 0, 0, false
	}
	distinct = len(hashes)
	segLen, segCount = vsk1FuseParams(distinct)
	order, seed, ok := vsk1PeelBuildInto(hashes, segLen, segCount, seedBase, sc)
	if !ok {
		if segCount == 3 {
			segLen += max(uint32(4), segLen/8)
			order, seed, ok = vsk1PeelBuildInto(hashes, segLen, segCount, seedBase^0x27d4eb2d, sc)
		} else if segCount < vsk1MaxSegCount {
			segCount++
			order, seed, ok = vsk1PeelBuildInto(hashes, segLen, segCount, seedBase^0x27d4eb2d, sc)
		}
		if !ok {
			return nil, 0, 0, 0, distinct, false
		}
	}
	capacity := int(segCount) * int(segLen)
	if sc != nil {
		if cap(sc.fp) < capacity {
			sc.fp = make([]uint8, capacity)
		}
		fp = sc.fp[:capacity]
		clear(fp)
	} else {
		fp = make([]uint8, capacity)
	}
	for i := len(order) - 1; i >= 0; i-- {
		ent := order[i]
		h0, h1, h2 := vsk1FuseSlots(ent.key, seed, segLen, segCount)
		fp[ent.slot] = vsk1Fingerprint8(ent.key) ^ fp[h0] ^ fp[h1] ^ fp[h2]
	}
	return fp, segLen, segCount, seed, distinct, true
}

func vsk1ProbeFuse8(fb []byte, segLen uint32, segCount uint16, seed uint32, h uint64) bool {
	if len(fb) == 0 || segLen == 0 || segCount < 3 {
		return true
	}
	h0, h1, h2 := vsk1FuseSlots(h, seed, segLen, segCount)
	got := fb[h0] ^ fb[h1] ^ fb[h2]
	return got == vsk1Fingerprint8(h)
}

func vsk1ExtractTokensInto(values [][]byte, sc *VSK1TokenScratch) (hashes []uint64, hasFoldToASCII bool) {
	if sc != nil {
		hashes = sc.tokHashes[:0]
	}
	for _, s := range values {
		if !hasFoldToASCII && vsk1TextHasFoldToASCII(s) {
			hasFoldToASCII = true
		}
		hashes = vsk1AppendValueTokenHashes(hashes, s)
	}
	if sc != nil {
		sc.tokHashes = hashes
	}
	return hashes, hasFoldToASCII
}

func vsk1ExtractTrigramsInto(values [][]byte, sc *VSK1TokenScratch) (hashes []uint64, hasFoldToASCII bool) {
	if sc != nil {
		hashes = sc.triHashes[:0]
	}
	for _, s := range values {
		if !hasFoldToASCII && vsk1TextHasFoldToASCII(s) {
			hasFoldToASCII = true
		}
		hashes = vsk1AppendValueTrigramHashes(hashes, s)
	}
	if sc != nil {
		sc.triHashes = hashes
	}
	return hashes, hasFoldToASCII
}

// AddLeafTokens builds an 8-bit Binary-Fuse3/XOR token filter over ASCII-lowercased
// [a-z0-9_]+ tokens (min len 2) extracted from values and installs it on (leafID, colID).
// AddLeaf must have been called for leafID first. Use separate colID slots if storing
// both token and trigram filters in the same VSK1 sidecar, or use
// EncodeTokenTrigramFilterInto for combined single-trailer storage.
func (b *VSK1Builder) AddLeafTokens(leafID, colID int, values [][]byte, scratch *VSK1TokenScratch) error {
	if b == nil || leafID < 0 || leafID >= len(b.leaves) || colID < 0 || colID >= b.cfg.NumCols {
		return ErrVSK1Corrupt
	}
	if len(values) == 0 {
		return nil
	}
	hashes, hasFold := vsk1ExtractTokensInto(values, scratch)
	descIdx := leafID*b.cfg.NumCols + colID
	desc := &b.descs[descIdx]
	desc.flags |= VSK1ColIsStringHash
	desc.flags &^= VSK1ColAllNull
	if hasFold {
		desc.flags |= VSK1ColHasFoldToASCII
	}
	if len(hashes) == 0 {
		desc.kind = VSK1FilterNone
		desc.distinct = 0
		desc.filterOff = 0
		desc.segLen = 0
		desc.segCount = 0
		desc.seed = 0
		return nil
	}
	seedBase := b.cfg.Seed ^ (uint32(leafID) * 0x9e3779b1) ^ (uint32(colID) * 0x85ebca6b) ^ 0x544f4b4e
	fp, segLen, segCount, seed, distinct, ok := vsk1BuildFuse8FilterDistinct(hashes, seedBase, scratch)
	if !ok {
		desc.kind = VSK1FilterNone
		desc.filterOff = 0
		desc.segLen = 0
		desc.segCount = 0
		desc.seed = 0
		return nil
	}
	if uint64(len(b.filters)) > math.MaxUint32 {
		return ErrVSK1Corrupt
	}
	desc.kind = VSK1FilterTokenFuse8
	desc.distinct = uint32(distinct)
	desc.filterOff = uint32(len(b.filters))
	desc.segLen = segLen
	desc.segCount = segCount
	desc.seed = seed
	b.filters = append(b.filters, fp...)
	return nil
}

// AddLeafTrigrams builds an 8-bit Binary-Fuse3/XOR trigram filter over ASCII-lowercased
// 3-byte trigrams extracted from values and installs it on (leafID, colID).
// AddLeaf must have been called for leafID first. Use separate colID slots if storing
// both token and trigram filters in the same VSK1 sidecar, or use
// EncodeTokenTrigramFilterInto for combined single-trailer storage.
func (b *VSK1Builder) AddLeafTrigrams(leafID, colID int, values [][]byte, scratch *VSK1TokenScratch) error {
	if b == nil || leafID < 0 || leafID >= len(b.leaves) || colID < 0 || colID >= b.cfg.NumCols {
		return ErrVSK1Corrupt
	}
	if len(values) == 0 {
		return nil
	}
	hashes, hasFold := vsk1ExtractTrigramsInto(values, scratch)
	descIdx := leafID*b.cfg.NumCols + colID
	desc := &b.descs[descIdx]
	desc.flags |= VSK1ColIsStringHash
	desc.flags &^= VSK1ColAllNull
	if hasFold {
		desc.flags |= VSK1ColHasFoldToASCII
	}
	if len(hashes) == 0 {
		desc.kind = VSK1FilterNone
		desc.distinct = 0
		desc.filterOff = 0
		desc.segLen = 0
		desc.segCount = 0
		desc.seed = 0
		return nil
	}
	seedBase := b.cfg.Seed ^ (uint32(leafID) * 0x9e3779b1) ^ (uint32(colID) * 0x85ebca6b) ^ 0x54524947
	fp, segLen, segCount, seed, distinct, ok := vsk1BuildFuse8FilterDistinct(hashes, seedBase, scratch)
	if !ok {
		desc.kind = VSK1FilterNone
		desc.filterOff = 0
		desc.segLen = 0
		desc.segCount = 0
		desc.seed = 0
		return nil
	}
	if uint64(len(b.filters)) > math.MaxUint32 {
		return ErrVSK1Corrupt
	}
	desc.kind = VSK1FilterTrigramFuse8
	desc.distinct = uint32(distinct)
	desc.filterOff = uint32(len(b.filters))
	desc.segLen = segLen
	desc.segCount = segCount
	desc.seed = seed
	b.filters = append(b.filters, fp...)
	return nil
}

// FilterKind returns the VSK1FilterKind stored for (leafID, colID).
func (v *VSK1View) FilterKind(leafID, colID int) VSK1FilterKind {
	if v == nil || leafID < 0 || leafID >= v.numLeaves || colID < 0 || colID >= v.numCols {
		return VSK1FilterNone
	}
	return VSK1FilterKind(v.rawDescs[v.descOffset(leafID, colID)+34])
}

// HasFoldToASCII reports whether any text value indexed for (leafID, colID)
// contained a non-ASCII rune that folds to ASCII under unicode.SimpleFold.
func (v *VSK1View) HasFoldToASCII(leafID, colID int) bool {
	if v == nil || leafID < 0 || leafID >= v.numLeaves || colID < 0 || colID >= v.numCols {
		return true
	}
	return v.rawDescs[v.descOffset(leafID, colID)+35]&VSK1ColHasFoldToASCII != 0
}

func vsk1FuseSlice(fb []byte, filterOff uint32, segLen uint32, segCount uint16) []byte {
	need := int(segLen) * int(segCount)
	start := int(filterOff)
	return fb[start : start+need]
}

// MayContainAllTokens reports whether every checkable ASCII token in tokens may
// appear in (leafID, colID). Guaranteed zero false negatives and 0 allocs warm.
func (v *VSK1View) MayContainAllTokens(leafID, colID int, tokens [][]byte) bool {
	if v == nil || leafID < 0 || leafID >= v.numLeaves || colID < 0 || colID >= v.numCols {
		return true
	}
	off := v.descOffset(leafID, colID)
	flags := v.rawDescs[off+35]
	if flags&VSK1ColAllNull != 0 {
		return len(tokens) == 0
	}
	if VSK1FilterKind(v.rawDescs[off+34]) != VSK1FilterTokenFuse8 {
		return true
	}
	seed := binary.LittleEndian.Uint32(v.rawDescs[off+20 : off+24])
	filterOff := binary.LittleEndian.Uint32(v.rawDescs[off+24 : off+28])
	segLen := binary.LittleEndian.Uint32(v.rawDescs[off+28 : off+32])
	segCount := binary.LittleEndian.Uint16(v.rawDescs[off+32 : off+34])
	return vsk1ProbeAllTokens(
		vsk1FuseSlice(v.rawFilters, filterOff, segLen, segCount),
		segLen, segCount, seed,
		flags&VSK1ColHasFoldToASCII != 0,
		tokens,
	)
}

// MayContainAllTrigrams reports whether all required 3-byte trigrams of needle
// may appear in (leafID, colID). Fails closed on invalid UTF-8 and on
// non-ASCII case-fold edge cases (e.g. Kelvin sign U+212A, long s U+017F).
// Guaranteed zero false negatives and 0 allocs warm.
func (v *VSK1View) MayContainAllTrigrams(leafID, colID int, needle []byte, caseInsensitive bool) bool {
	if v == nil || leafID < 0 || leafID >= v.numLeaves || colID < 0 || colID >= v.numCols {
		return true
	}
	off := v.descOffset(leafID, colID)
	flags := v.rawDescs[off+35]
	if flags&VSK1ColAllNull != 0 {
		return false
	}
	if VSK1FilterKind(v.rawDescs[off+34]) != VSK1FilterTrigramFuse8 {
		return true
	}
	seed := binary.LittleEndian.Uint32(v.rawDescs[off+20 : off+24])
	filterOff := binary.LittleEndian.Uint32(v.rawDescs[off+24 : off+28])
	segLen := binary.LittleEndian.Uint32(v.rawDescs[off+28 : off+32])
	segCount := binary.LittleEndian.Uint16(v.rawDescs[off+32 : off+34])
	return vsk1ProbeAllTrigrams(
		vsk1FuseSlice(v.rawFilters, filterOff, segLen, segCount),
		segLen, segCount, seed,
		flags&VSK1ColHasFoldToASCII != 0,
		needle, caseInsensitive,
	)
}

// MayContainLikePattern reports whether any text value in (leafID, colID) may
// satisfy SQL LIKE/ILIKE pattern (supporting '%', '_', and '\' escapes).
// Probes required trigrams for VSK1FilterTrigramFuse8 and provably bounded
// whole-word tokens for VSK1FilterTokenFuse8. Guaranteed zero false negatives
// and 0 allocs warm.
func (v *VSK1View) MayContainLikePattern(leafID, colID int, pattern []byte, caseInsensitive bool) bool {
	if v == nil || leafID < 0 || leafID >= v.numLeaves || colID < 0 || colID >= v.numCols {
		return true
	}
	off := v.descOffset(leafID, colID)
	flags := v.rawDescs[off+35]
	if flags&VSK1ColAllNull != 0 {
		return false
	}
	kind := VSK1FilterKind(v.rawDescs[off+34])
	if kind != VSK1FilterTrigramFuse8 && kind != VSK1FilterTokenFuse8 {
		return true
	}
	seed := binary.LittleEndian.Uint32(v.rawDescs[off+20 : off+24])
	filterOff := binary.LittleEndian.Uint32(v.rawDescs[off+24 : off+28])
	segLen := binary.LittleEndian.Uint32(v.rawDescs[off+28 : off+32])
	segCount := binary.LittleEndian.Uint16(v.rawDescs[off+32 : off+34])
	fb := vsk1FuseSlice(v.rawFilters, filterOff, segLen, segCount)
	hasFold := flags&VSK1ColHasFoldToASCII != 0
	if kind == VSK1FilterTrigramFuse8 {
		return vsk1ProbeLikeTrigrams(fb, segLen, segCount, seed, hasFold, pattern, caseInsensitive)
	}
	return vsk1ProbeLikeTokens(fb, segLen, segCount, seed, hasFold, pattern, caseInsensitive)
}

func vsk1ProbeAllTokens(
	fb []byte, segLen uint32, segCount uint16, seed uint32,
	hasFoldToASCII bool, tokens [][]byte,
) bool {
	if len(tokens) == 0 || len(fb) == 0 {
		return true
	}
	for _, tok := range tokens {
		if len(tok) < VSK1TokenMinLen {
			continue
		}
		if hasFoldToASCII && vsk1SliceHasKOrS(tok) {
			continue
		}
		h, ok := vsk1HashTokenLower(tok)
		if !ok {
			continue
		}
		if !vsk1ProbeFuse8(fb, segLen, segCount, seed, h) {
			return false
		}
	}
	return true
}

func vsk1SliceHasKOrS(b []byte) bool {
	for _, c := range b {
		lc := vsk1FoldASCII(c)
		if lc == 'k' || lc == 's' {
			return true
		}
	}
	return false
}

func vsk1ProbeAllTrigrams(
	fb []byte, segLen uint32, segCount uint16, seed uint32,
	hasFoldToASCII bool, needle []byte, caseInsensitive bool,
) bool {
	if len(needle) < 3 || len(fb) == 0 {
		return true
	}
	if !utf8.Valid(needle) {
		return true
	}
	if caseInsensitive && hasFoldToASCII {
		return true
	}
	var w0, w1, w2 byte
	runLen := 0
	var enc [utf8.UTFMax]byte
	for i := 0; i < len(needle); {
		b := needle[i]
		if b < 0x80 {
			i++
			w0, w1, w2 = w1, w2, b
			runLen++
			if runLen >= 3 && !vsk1ProbeFuse8(fb, segLen, segCount, seed, vsk1HashTrigramLower(w0, w1, w2)) {
				return false
			}
			continue
		}
		r, n := utf8.DecodeRune(needle[i:])
		i += n
		if r == utf8.RuneError || caseInsensitive {
			runLen = 0
			continue
		}
		m := utf8.EncodeRune(enc[:], r)
		for j := range m {
			w0, w1, w2 = w1, w2, enc[j]
			runLen++
			if runLen >= 3 && !vsk1ProbeFuse8(fb, segLen, segCount, seed, vsk1HashTrigramLower(w0, w1, w2)) {
				return false
			}
		}
	}
	return true
}

func vsk1LikeNextToken(pattern []byte, pos int) (kind byte, r rune, next int, ok bool) {
	if pos >= len(pattern) {
		return 0, 0, pos, false
	}
	ru, n := utf8.DecodeRune(pattern[pos:])
	if ru == '%' || ru == '_' {
		return byte(ru), 0, pos + n, true
	}
	if ru == '\\' {
		if pos+n >= len(pattern) {
			return 0, 0, pos, false
		}
		lit, m := utf8.DecodeRune(pattern[pos+n:])
		return 'c', lit, pos + n + m, true
	}
	return 'c', ru, pos + n, true
}

func vsk1LikeValidUTF8(pattern []byte) bool {
	if !utf8.Valid(pattern) {
		return false
	}
	for i := 0; i < len(pattern); {
		_, _, next, ok := vsk1LikeNextToken(pattern, i)
		if !ok {
			return false
		}
		i = next
	}
	return true
}

func vsk1ProbeLikeTrigrams(
	fb []byte, segLen uint32, segCount uint16, seed uint32,
	hasFoldToASCII bool, pattern []byte, caseInsensitive bool,
) bool {
	if len(pattern) < 3 || len(fb) == 0 {
		return true
	}
	if !vsk1LikeValidUTF8(pattern) {
		return true
	}
	if caseInsensitive && hasFoldToASCII {
		return true
	}
	var w0, w1, w2 byte
	runLen := 0
	var enc [utf8.UTFMax]byte
	for i := 0; i < len(pattern); {
		kind, r, next, ok := vsk1LikeNextToken(pattern, i)
		if !ok {
			return true
		}
		i = next
		if kind != 'c' || r == utf8.RuneError || (caseInsensitive && r >= 0x80) {
			runLen = 0
			continue
		}
		if r < 0x80 {
			w0, w1, w2 = w1, w2, byte(r)
			runLen++
			if runLen >= 3 && !vsk1ProbeFuse8(fb, segLen, segCount, seed, vsk1HashTrigramLower(w0, w1, w2)) {
				return false
			}
			continue
		}
		m := utf8.EncodeRune(enc[:], r)
		for j := range m {
			w0, w1, w2 = w1, w2, enc[j]
			runLen++
			if runLen >= 3 && !vsk1ProbeFuse8(fb, segLen, segCount, seed, vsk1HashTrigramLower(w0, w1, w2)) {
				return false
			}
		}
	}
	return true
}

// vsk1ProbeLikeTokens extracts only whole-word tokens provably bounded on BOTH
// sides by start/end of pattern or a literal non-token character (never '%', '_',
// U+FFFD, or non-ASCII in case-insensitive mode). Zero allocations.
func vsk1ProbeLikeTokens(
	fb []byte, segLen uint32, segCount uint16, seed uint32,
	hasFoldToASCII bool, pattern []byte, caseInsensitive bool,
) bool {
	if len(pattern) < VSK1TokenMinLen || len(fb) == 0 {
		return true
	}
	if !vsk1LikeValidUTF8(pattern) {
		return true
	}
	if caseInsensitive && hasFoldToASCII {
		return true
	}
	leftBounded := true
	tokLen := 0
	tokHash := vsk1FNVOffset64
	for i := 0; i < len(pattern); {
		kind, r, next, ok := vsk1LikeNextToken(pattern, i)
		if !ok {
			return true
		}
		i = next
		if kind == 'c' && r != utf8.RuneError && !(caseInsensitive && r >= 0x80) {
			if r < 0x80 {
				lc := vsk1FoldASCII(byte(r))
				if vsk1IsTokenByteLower(lc) {
					tokHash ^= uint64(lc)
					tokHash *= vsk1FNVPrime64
					tokLen++
					continue
				}
			}
			// Literal non-token rune closes any left-bounded token on the right.
			if leftBounded && tokLen >= VSK1TokenMinLen {
				if !vsk1ProbeFuse8(fb, segLen, segCount, seed, vsk1Mix64(tokHash)) {
					return false
				}
			}
			leftBounded = true
			tokLen = 0
			tokHash = vsk1FNVOffset64
			continue
		}
		// Wildcard ('%', '_'), U+FFFD, or non-ASCII under ILIKE: cannot bound either side.
		leftBounded = false
		tokLen = 0
		tokHash = vsk1FNVOffset64
	}
	if leftBounded && tokLen >= VSK1TokenMinLen {
		if !vsk1ProbeFuse8(fb, segLen, segCount, seed, vsk1Mix64(tokHash)) {
			return false
		}
	}
	return true
}

// VSK1TokenTrigramView is a zero-copy, zero-unsafe, immutable view over a
// CRC32C-verified standalone VTT1 token+trigram filter trailer. It can be
// embedded directly inside wide columnar block trailers.
type VSK1TokenTrigramView struct {
	flags       uint8
	tokSegLen   uint32
	tokSegCount uint16
	tokSeed     uint32
	triSegLen   uint32
	triSegCount uint16
	triSeed     uint32
	tokBytes    []byte
	triBytes    []byte
	totalBytes  int
}

// HasTokens reports whether a VSK1FilterTokenFuse8 filter is present.
func (v VSK1TokenTrigramView) HasTokens() bool { return v.flags&VSK1TTFlagHasToken != 0 }

// HasTrigrams reports whether a VSK1FilterTrigramFuse8 filter is present.
func (v VSK1TokenTrigramView) HasTrigrams() bool { return v.flags&VSK1TTFlagHasTrigram != 0 }

// HasFoldToASCII reports whether any indexed text contained a non-ASCII rune
// that folds to ASCII under unicode.SimpleFold.
func (v VSK1TokenTrigramView) HasFoldToASCII() bool { return v.flags&VSK1TTFlagHasFoldToASCII != 0 }

// AllNull reports whether the indexed column block contained only NULL values.
func (v VSK1TokenTrigramView) AllNull() bool { return v.flags&VSK1TTFlagAllNull != 0 }

// Bytes returns the serialized trailer byte length.
func (v VSK1TokenTrigramView) Bytes() int { return v.totalBytes }

// TokenFilterBytes returns the token filter payload byte length.
func (v VSK1TokenTrigramView) TokenFilterBytes() int { return len(v.tokBytes) }

// TrigramFilterBytes returns the trigram filter payload byte length.
func (v VSK1TokenTrigramView) TrigramFilterBytes() int { return len(v.triBytes) }

// EncodeTokenTrigramFilterInto appends a CRC32C-protected standalone VTT1
// token+trigram skip filter trailer for values to dst using scratch for
// zero-alloc warm construction.
func EncodeTokenTrigramFilterInto(
	dst []byte,
	values [][]byte,
	wantTokens, wantTrigrams bool,
	scratch *VSK1TokenScratch,
) ([]byte, error) {
	var flags uint8
	var tokSegLen uint32
	var tokSegCount uint16
	var tokSeed uint32
	var triSegLen uint32
	var triSegCount uint16
	var triSeed uint32

	hasFold := false
	start := len(dst)
	dst = slices.Grow(dst, vsk1TTHdrLen)[:start+vsk1TTHdrLen]
	if wantTokens && len(values) > 0 {
		hashes, fold := vsk1ExtractTokensInto(values, scratch)
		if fold {
			hasFold = true
		}
		if len(hashes) > 0 {
			if fp, sl, sc, sd, ok := vsk1BuildFuse8Filter(hashes, 0x544f4b4e, scratch); ok {
				flags |= VSK1TTFlagHasToken
				tokSegLen = sl
				tokSegCount = sc
				tokSeed = sd
				dst = append(dst, fp...)
			}
		}
	}
	if wantTrigrams && len(values) > 0 {
		hashes, fold := vsk1ExtractTrigramsInto(values, scratch)
		if fold {
			hasFold = true
		}
		if len(hashes) > 0 {
			if fp, sl, sc, sd, ok := vsk1BuildFuse8Filter(hashes, 0x54524947, scratch); ok {
				flags |= VSK1TTFlagHasTrigram
				triSegLen = sl
				triSegCount = sc
				triSeed = sd
				dst = append(dst, fp...)
			}
		}
	}
	if hasFold {
		flags |= VSK1TTFlagHasFoldToASCII
	}

	hdr := dst[start : start+vsk1TTHdrLen]
	hdr[0] = vsk1TTMagic0
	hdr[1] = vsk1TTMagic1
	hdr[2] = vsk1TTMagic2
	hdr[3] = vsk1TTMagic3
	hdr[4] = vsk1TTVersion
	hdr[5] = flags
	hdr[6] = 0
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], tokSegLen)
	binary.LittleEndian.PutUint16(hdr[12:14], tokSegCount)
	binary.LittleEndian.PutUint16(hdr[14:16], triSegCount)
	binary.LittleEndian.PutUint32(hdr[16:20], tokSeed)
	binary.LittleEndian.PutUint32(hdr[20:24], triSegLen)
	binary.LittleEndian.PutUint32(hdr[24:28], triSeed)

	sum := vsk1CRC32(hdr[:vsk1TTCRCOffset], dst[start+vsk1TTHdrLen:])
	binary.LittleEndian.PutUint32(hdr[vsk1TTCRCOffset:vsk1TTHdrLen], sum)
	return dst, nil
}

// DecodeTokenTrigramFilter strictly validates a VTT1 standalone token+trigram
// trailer (magic, version, reserved bytes, flags, geometry, overflow-safe slice
// bounds, and Castagnoli CRC32C) and returns a zero-copy immutable view.
func DecodeTokenTrigramFilter(src []byte) (VSK1TokenTrigramView, error) {
	if len(src) < vsk1TTHdrLen ||
		src[0] != vsk1TTMagic0 || src[1] != vsk1TTMagic1 || src[2] != vsk1TTMagic2 || src[3] != vsk1TTMagic3 ||
		src[4] != vsk1TTVersion {
		return VSK1TokenTrigramView{}, ErrVSK1Corrupt
	}
	flags := src[5]
	if flags&^vsk1TTAllFlags != 0 || src[6] != 0 || src[7] != 0 {
		return VSK1TokenTrigramView{}, ErrVSK1Corrupt
	}
	tokSegLen := uint64(binary.LittleEndian.Uint32(src[8:12]))
	tokSegCount := uint64(binary.LittleEndian.Uint16(src[12:14]))
	triSegCount := uint64(binary.LittleEndian.Uint16(src[14:16]))
	tokSeed := binary.LittleEndian.Uint32(src[16:20])
	triSegLen := uint64(binary.LittleEndian.Uint32(src[20:24]))
	triSeed := binary.LittleEndian.Uint32(src[24:28])
	wantCRC := binary.LittleEndian.Uint32(src[vsk1TTCRCOffset:vsk1TTHdrLen])

	var tokLen, triLen uint64
	if flags&VSK1TTFlagHasToken != 0 {
		if tokSegLen == 0 || tokSegCount < 3 || (tokSegCount > 3 && tokSegLen&(tokSegLen-1) != 0) {
			return VSK1TokenTrigramView{}, ErrVSK1Corrupt
		}
		if tokSegLen > math.MaxUint64/tokSegCount {
			return VSK1TokenTrigramView{}, ErrVSK1Corrupt
		}
		tokLen = tokSegLen * tokSegCount
	} else if tokSegLen != 0 || tokSegCount != 0 || tokSeed != 0 {
		return VSK1TokenTrigramView{}, ErrVSK1Corrupt
	}

	if flags&VSK1TTFlagHasTrigram != 0 {
		if triSegLen == 0 || triSegCount < 3 || (triSegCount > 3 && triSegLen&(triSegLen-1) != 0) {
			return VSK1TokenTrigramView{}, ErrVSK1Corrupt
		}
		if triSegLen > math.MaxUint64/triSegCount {
			return VSK1TokenTrigramView{}, ErrVSK1Corrupt
		}
		triLen = triSegLen * triSegCount
	} else if triSegLen != 0 || triSegCount != 0 || triSeed != 0 {
		return VSK1TokenTrigramView{}, ErrVSK1Corrupt
	}

	rem := uint64(len(src) - vsk1TTHdrLen)
	if tokLen > rem || triLen != rem-tokLen {
		return VSK1TokenTrigramView{}, ErrVSK1Corrupt
	}
	payload := src[vsk1TTHdrLen:]
	if vsk1CRC32(src[:vsk1TTCRCOffset], payload) != wantCRC {
		return VSK1TokenTrigramView{}, ErrVSK1Corrupt
	}
	return VSK1TokenTrigramView{
		flags:       flags,
		tokSegLen:   uint32(tokSegLen),
		tokSegCount: uint16(tokSegCount),
		tokSeed:     tokSeed,
		triSegLen:   uint32(triSegLen),
		triSegCount: uint16(triSegCount),
		triSeed:     triSeed,
		tokBytes:    payload[:tokLen],
		triBytes:    payload[tokLen:],
		totalBytes:  len(src),
	}, nil
}

// TokenTrigramMayContainTokens reports whether every checkable ASCII token in
// tokens may appear in the block summarized by view. Zero allocations warm.
func TokenTrigramMayContainTokens(view VSK1TokenTrigramView, tokens [][]byte) bool {
	if view.flags&VSK1TTFlagAllNull != 0 {
		return len(tokens) == 0
	}
	if view.flags&VSK1TTFlagHasToken == 0 {
		return true
	}
	return vsk1ProbeAllTokens(
		view.tokBytes, view.tokSegLen, view.tokSegCount, view.tokSeed,
		view.flags&VSK1TTFlagHasFoldToASCII != 0,
		tokens,
	)
}

// TokenTrigramMayContainTrigrams reports whether all required 3-byte trigrams
// of needle may appear in the block summarized by view. Zero allocations warm.
func TokenTrigramMayContainTrigrams(view VSK1TokenTrigramView, needle []byte, caseInsensitive bool) bool {
	if view.flags&VSK1TTFlagAllNull != 0 {
		return false
	}
	if view.flags&VSK1TTFlagHasTrigram == 0 {
		return true
	}
	return vsk1ProbeAllTrigrams(
		view.triBytes, view.triSegLen, view.triSegCount, view.triSeed,
		view.flags&VSK1TTFlagHasFoldToASCII != 0,
		needle, caseInsensitive,
	)
}

// TokenTrigramMayContainLike reports whether any text value in the block
// summarized by view may satisfy SQL LIKE/ILIKE pattern. Probes both the
// trigram filter (required trigrams) and the token filter (provably bounded
// whole-word tokens) when present. Zero allocations warm.
func TokenTrigramMayContainLike(view VSK1TokenTrigramView, pattern []byte, caseInsensitive bool) bool {
	if view.flags&VSK1TTFlagAllNull != 0 {
		return false
	}
	hasFold := view.flags&VSK1TTFlagHasFoldToASCII != 0
	if view.flags&VSK1TTFlagHasTrigram != 0 {
		if !vsk1ProbeLikeTrigrams(view.triBytes, view.triSegLen, view.triSegCount, view.triSeed, hasFold, pattern, caseInsensitive) {
			return false
		}
	}
	if view.flags&VSK1TTFlagHasToken != 0 {
		if !vsk1ProbeLikeTokens(view.tokBytes, view.tokSegLen, view.tokSegCount, view.tokSeed, hasFold, pattern, caseInsensitive) {
			return false
		}
	}
	return true
}

// MayContainAllTokens is a method wrapper around TokenTrigramMayContainTokens.
func (v VSK1TokenTrigramView) MayContainAllTokens(tokens [][]byte) bool {
	return TokenTrigramMayContainTokens(v, tokens)
}

// MayContainAllTrigrams is a method wrapper around TokenTrigramMayContainTrigrams.
func (v VSK1TokenTrigramView) MayContainAllTrigrams(needle []byte, caseInsensitive bool) bool {
	return TokenTrigramMayContainTrigrams(v, needle, caseInsensitive)
}

// MayContainLikePattern is a method wrapper around TokenTrigramMayContainLike.
func (v VSK1TokenTrigramView) MayContainLikePattern(pattern []byte, caseInsensitive bool) bool {
	return TokenTrigramMayContainLike(v, pattern, caseInsensitive)
}
