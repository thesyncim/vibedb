package delta

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

func sectionSlice(data []byte, desc SectionDesc) []byte {
	if desc.Length == 0 {
		return nil
	}
	start := int(desc.Offset)
	end := int(desc.Offset + desc.Length)
	return data[start:end:end]
}

func (s *Segment) parseSection1(sec []byte) error {
	if len(sec) == 0 {
		return nil
	}
	if uint64(len(sec)) < shadowSubHeaderSize {
		return fmt.Errorf("%w: section 1 length %d smaller than sub-header %d", ErrCorruptDelta, len(sec), shadowSubHeaderSize)
	}
	shadowBaseCount := binary.LittleEndian.Uint32(sec[0:4])
	extTombCount := binary.LittleEndian.Uint32(sec[4:8])
	baseWord := binary.LittleEndian.Uint32(sec[8:12])
	bitsetWords := binary.LittleEndian.Uint32(sec[12:16])
	if !corpusio.IsAllZero(sec[16:32]) {
		return fmt.Errorf("%w: section 1 non-zero reserved sub-header bytes", ErrCorruptDelta)
	}
	if uint64(shadowBaseCount)+uint64(extTombCount) != uint64(s.header.TombstoneCount) {
		return fmt.Errorf("%w: section 1 counts (%d + %d) != header tombstone_count %d",
			ErrCorruptDelta, shadowBaseCount, extTombCount, s.header.TombstoneCount)
	}
	if uint64(bitsetWords) > maxDenseBitsetWords {
		return fmt.Errorf("%w: section 1 bitset words %d exceeds cap %d", ErrCorruptDelta, bitsetWords, maxDenseBitsetWords)
	}

	ordBytes, ok := corpusio.CheckedMulAdd64(0, uint64(shadowBaseCount), 4)
	if !ok {
		return fmt.Errorf("%w: section 1 ordinal table size overflow", ErrCorruptDelta)
	}
	ordBytesAligned, ok := align8(ordBytes)
	if !ok {
		return fmt.Errorf("%w: section 1 ordinal alignment overflow", ErrCorruptDelta)
	}
	afterOrds, carry := bits.Add64(shadowSubHeaderSize, ordBytesAligned, 0)
	if carry != 0 {
		return fmt.Errorf("%w: section 1 offset overflow", ErrCorruptDelta)
	}
	afterBitset, ok := corpusio.CheckedMulAdd64(afterOrds, uint64(bitsetWords), 8)
	if !ok {
		return fmt.Errorf("%w: section 1 bitset size overflow", ErrCorruptDelta)
	}
	expectedLen, ok := corpusio.CheckedMulAdd64(afterBitset, uint64(extTombCount), 8)
	if !ok || expectedLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 1 length %d != expected %d", ErrCorruptDelta, len(sec), expectedLen)
	}

	ordEnd := int(shadowSubHeaderSize + ordBytes)
	if ordBytesAligned > ordBytes && !corpusio.IsAllZero(sec[ordEnd:int(afterOrds)]) {
		return fmt.Errorf("%w: section 1 non-zero ordinal alignment padding", ErrCorruptDelta)
	}

	ordsSlice := sec[int(shadowSubHeaderSize):ordEnd:ordEnd]
	bitsetSlice := sec[int(afterOrds):int(afterBitset):int(afterBitset)]
	extSlice := sec[int(afterBitset):int(expectedLen):int(expectedLen)]

	// Validate strictly increasing base ordinals and bitset exact equivalence.
	if shadowBaseCount == 0 {
		if baseWord != 0 || bitsetWords != 0 {
			return fmt.Errorf("%w: section 1 non-zero bitset metadata with zero base ordinals", ErrCorruptDelta)
		}
	} else {
		firstOrd := binary.LittleEndian.Uint32(ordsSlice[0:4])
		prevOrd := firstOrd
		for i := uint32(1); i < shadowBaseCount; i++ {
			off := int(i) * 4
			cur := binary.LittleEndian.Uint32(ordsSlice[off : off+4])
			if cur <= prevOrd {
				return fmt.Errorf("%w: section 1 base ordinals not strictly increasing at %d (%d <= %d)", ErrCorruptDelta, i, cur, prevOrd)
			}
			prevOrd = cur
		}
		minW := firstOrd >> 6
		maxW := prevOrd >> 6
		spanWords := uint64(maxW) - uint64(minW) + 1
		if spanWords <= maxDenseBitsetWords {
			if baseWord != minW || uint64(bitsetWords) != spanWords {
				return fmt.Errorf("%w: section 1 bitset range [%d, +%d) != canonical [%d, +%d)",
					ErrCorruptDelta, baseWord, bitsetWords, minW, spanWords)
			}
			// Verify every ordinal bit is set and total popcount == shadowBaseCount.
			for i := uint32(0); i < shadowBaseCount; i++ {
				ord := binary.LittleEndian.Uint32(ordsSlice[int(i)*4 : int(i)*4+4])
				wIdx := int((ord >> 6) - baseWord)
				word := binary.LittleEndian.Uint64(bitsetSlice[wIdx*8 : wIdx*8+8])
				if word&(uint64(1)<<(ord&63)) == 0 {
					return fmt.Errorf("%w: section 1 bitset missing bit for ordinal %d", ErrCorruptDelta, ord)
				}
			}
			var pop uint64
			for w := uint32(0); w < bitsetWords; w++ {
				pop += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(bitsetSlice[int(w)*8 : int(w)*8+8])))
			}
			if pop != uint64(shadowBaseCount) {
				return fmt.Errorf("%w: section 1 bitset popcount %d != shadow base count %d", ErrCorruptDelta, pop, shadowBaseCount)
			}
		} else {
			if baseWord != 0 || bitsetWords != 0 {
				return fmt.Errorf("%w: section 1 unexpected bitset for sparse span %d", ErrCorruptDelta, spanWords)
			}
		}
	}

	// Validate strictly increasing tombstoned external IDs.
	for i := uint32(1); i < extTombCount; i++ {
		prev := binary.LittleEndian.Uint64(extSlice[int(i-1)*8 : int(i-1)*8+8])
		cur := binary.LittleEndian.Uint64(extSlice[int(i)*8 : int(i)*8+8])
		if cur <= prev {
			return fmt.Errorf("%w: section 1 tombstoned external IDs not strictly increasing at %d", ErrCorruptDelta, i)
		}
	}

	s.shadowBaseCount = shadowBaseCount
	s.extTombstoneCount = extTombCount
	s.bitsetBaseWord = baseWord
	s.bitsetWordCount = bitsetWords
	s.shadowOrdsBytes = ordsSlice
	s.bitsetBytes = bitsetSlice
	s.extTombBytes = extSlice
	return nil
}

func (s *Segment) parseSection2(sec []byte) (uint32, error) {
	if len(sec) == 0 {
		return 0, nil
	}
	if uint64(len(sec)) < docsSubHeaderSize {
		return 0, fmt.Errorf("%w: section 2 length %d smaller than sub-header %d", ErrCorruptDelta, len(sec), docsSubHeaderSize)
	}
	docCount := binary.LittleEndian.Uint32(sec[0:4])
	recSize := binary.LittleEndian.Uint32(sec[4:8])
	payloadLen := binary.LittleEndian.Uint64(sec[8:16])
	if !corpusio.IsAllZero(sec[16:32]) {
		return 0, fmt.Errorf("%w: section 2 non-zero reserved sub-header bytes", ErrCorruptDelta)
	}
	if docCount != s.header.DocCount {
		return 0, fmt.Errorf("%w: section 2 doc_count %d != header doc_count %d", ErrCorruptDelta, docCount, s.header.DocCount)
	}
	if recSize != DeltaDocRecordSize {
		return 0, fmt.Errorf("%w: section 2 record_size %d != %d", ErrCorruptDelta, recSize, DeltaDocRecordSize)
	}

	afterDocs, ok := corpusio.CheckedMulAdd64(docsSubHeaderSize, uint64(docCount), uint64(DeltaDocRecordSize))
	if !ok {
		return 0, fmt.Errorf("%w: section 2 doc table size overflow", ErrCorruptDelta)
	}
	afterExt, ok := corpusio.CheckedMulAdd64(afterDocs, uint64(docCount), extIndexEntrySize)
	if !ok {
		return 0, fmt.Errorf("%w: section 2 ext index size overflow", ErrCorruptDelta)
	}
	expectedLen, carry := bits.Add64(afterExt, payloadLen, 0)
	if carry != 0 || expectedLen != uint64(len(sec)) {
		return 0, fmt.Errorf("%w: section 2 length %d != expected %d", ErrCorruptDelta, len(sec), expectedLen)
	}

	docTable := sec[int(docsSubHeaderSize):int(afterDocs):int(afterDocs)]
	extIndex := sec[int(afterDocs):int(afterExt):int(afterExt)]
	payloadBlob := sec[int(afterExt):int(expectedLen):int(expectedLen)]

	var totalTokens uint64
	var payloadCursor uint64
	var vecDocs uint32
	globalOrds := make([]uint32, docCount)
	for i := uint32(0); i < docCount; i++ {
		off := int(i) * int(DeltaDocRecordSize)
		d, reserved := decodeDeltaDocRaw(docTable[off : off+int(DeltaDocRecordSize)])
		if reserved != 0 {
			return 0, fmt.Errorf("%w: section 2 doc %d has non-zero reserved field", ErrCorruptDelta, i)
		}
		if d.GlobalOrdinal < s.header.MinOrdinal {
			return 0, fmt.Errorf("%w: section 2 doc %d global_ordinal %d < min_ordinal %d",
				ErrCorruptDelta, i, d.GlobalOrdinal, s.header.MinOrdinal)
		}
		if s.isShadowedPinned(d.GlobalOrdinal) {
			return 0, fmt.Errorf("%w: section 2 doc %d global_ordinal %d collides with section 1 shadowed base ordinal",
				ErrCorruptDelta, i, d.GlobalOrdinal)
		}
		if s.isExternalIDShadowedPinned(d.ExternalID) {
			return 0, fmt.Errorf("%w: section 2 doc %d external_id 0x%016x is simultaneously tombstoned in section 1",
				ErrCorruptDelta, i, d.ExternalID)
		}
		globalOrds[i] = d.GlobalOrdinal
		var tokCarry uint64
		totalTokens, tokCarry = bits.Add64(totalTokens, uint64(d.TokenCount), 0)
		if tokCarry != 0 {
			return 0, fmt.Errorf("%w: section 2 token count overflow", ErrCorruptDelta)
		}
		if d.PayloadLen == 0 {
			if d.PayloadOffset != 0 {
				return 0, fmt.Errorf("%w: section 2 doc %d empty payload has non-zero offset %d", ErrCorruptDelta, i, d.PayloadOffset)
			}
		} else {
			if d.PayloadOffset != payloadCursor {
				return 0, fmt.Errorf("%w: section 2 doc %d payload offset %d != canonical %d", ErrCorruptDelta, i, d.PayloadOffset, payloadCursor)
			}
			end, c := bits.Add64(d.PayloadOffset, uint64(d.PayloadLen), 0)
			if c != 0 || end > payloadLen {
				return 0, fmt.Errorf("%w: section 2 doc %d payload range exceeds payload blob", ErrCorruptDelta, i)
			}
			payloadCursor = end
		}
		if d.VectorIndex < -1 {
			return 0, fmt.Errorf("%w: section 2 doc %d invalid vector_index %d", ErrCorruptDelta, i, d.VectorIndex)
		}
		if d.VectorIndex >= 0 {
			if s.header.QuantKind == QuantNone || uint32(d.VectorIndex) >= s.header.VectorCount {
				return 0, fmt.Errorf("%w: section 2 doc %d vector_index %d out of range [0, %d)",
					ErrCorruptDelta, i, d.VectorIndex, s.header.VectorCount)
			}
			vecDocs++
		}
	}
	slices.Sort(globalOrds)
	for i := 1; i < len(globalOrds); i++ {
		if globalOrds[i] == globalOrds[i-1] {
			return 0, fmt.Errorf("%w: section 2 duplicate global_ordinal %d", ErrCorruptDelta, globalOrds[i])
		}
	}
	if payloadCursor != payloadLen {
		return 0, fmt.Errorf("%w: section 2 payload blob has trailing unreferenced bytes (%d != %d)", ErrCorruptDelta, payloadCursor, payloadLen)
	}
	if totalTokens != s.header.TotalTokens {
		return 0, fmt.Errorf("%w: section 2 total tokens %d != header total_tokens %d", ErrCorruptDelta, totalTokens, s.header.TotalTokens)
	}
	if vecDocs != s.header.VectorCount {
		return 0, fmt.Errorf("%w: section 2 docs with vectors %d != header vector_count %d", ErrCorruptDelta, vecDocs, s.header.VectorCount)
	}

	// Validate ExtIndex: strictly ascending ExternalID, exact bijection onto 0..docCount-1.
	seenWords := make([]uint64, int((uint64(docCount)+63)>>6))
	var prevExt uint64
	for i := uint32(0); i < docCount; i++ {
		off := int(i) * int(extIndexEntrySize)
		extID := binary.LittleEndian.Uint64(extIndex[off : off+8])
		localOrd := binary.LittleEndian.Uint32(extIndex[off+8 : off+12])
		res := binary.LittleEndian.Uint32(extIndex[off+12 : off+16])
		if res != 0 {
			return 0, fmt.Errorf("%w: section 2 ext index entry %d non-zero reserved field", ErrCorruptDelta, i)
		}
		if i > 0 && extID <= prevExt {
			return 0, fmt.Errorf("%w: section 2 ext index not strictly increasing at %d", ErrCorruptDelta, i)
		}
		prevExt = extID
		if localOrd >= docCount {
			return 0, fmt.Errorf("%w: section 2 ext index entry %d localOrd %d >= docCount %d", ErrCorruptDelta, i, localOrd, docCount)
		}
		wIdx := int(localOrd >> 6)
		bit := uint64(1) << (localOrd & 63)
		if seenWords[wIdx]&bit != 0 {
			return 0, fmt.Errorf("%w: section 2 ext index duplicate localOrd %d", ErrCorruptDelta, localOrd)
		}
		seenWords[wIdx] |= bit
		docExtID := binary.LittleEndian.Uint64(docTable[int(localOrd)*int(DeltaDocRecordSize) : int(localOrd)*int(DeltaDocRecordSize)+8])
		if docExtID != extID {
			return 0, fmt.Errorf("%w: section 2 ext index mismatch for localOrd %d", ErrCorruptDelta, localOrd)
		}
	}

	s.docTableBytes = docTable
	s.extIndexBytes = extIndex
	s.payloadBytes = payloadBlob
	return vecDocs, nil
}

func (s *Segment) parseSection3(sec []byte) error {
	if len(sec) == 0 {
		return nil
	}
	if uint64(len(sec)) < postingsSubHeaderSize {
		return fmt.Errorf("%w: section 3 length %d smaller than sub-header %d", ErrCorruptDelta, len(sec), postingsSubHeaderSize)
	}
	termCount := binary.LittleEndian.Uint32(sec[0:4])
	entrySize := binary.LittleEndian.Uint32(sec[4:8])
	termBytesLen := binary.LittleEndian.Uint64(sec[8:16])
	postBytesLen := binary.LittleEndian.Uint64(sec[16:24])
	if !corpusio.IsAllZero(sec[24:32]) {
		return fmt.Errorf("%w: section 3 non-zero reserved sub-header bytes", ErrCorruptDelta)
	}
	if termCount == 0 {
		return fmt.Errorf("%w: section 3 present with zero term_count", ErrCorruptDelta)
	}
	if entrySize != termDictEntrySize {
		return fmt.Errorf("%w: section 3 entry_size %d != %d", ErrCorruptDelta, entrySize, termDictEntrySize)
	}
	if termBytesLen > math.MaxUint32 {
		return fmt.Errorf("%w: section 3 term_bytes_len %d exceeds uint32", ErrCorruptDelta, termBytesLen)
	}

	afterDict, ok := corpusio.CheckedMulAdd64(postingsSubHeaderSize, uint64(termCount), uint64(termDictEntrySize))
	if !ok {
		return fmt.Errorf("%w: section 3 dictionary size overflow", ErrCorruptDelta)
	}
	afterTerms, carry := bits.Add64(afterDict, termBytesLen, 0)
	if carry != 0 {
		return fmt.Errorf("%w: section 3 term blob offset overflow", ErrCorruptDelta)
	}
	expectedLen, carry := bits.Add64(afterTerms, postBytesLen, 0)
	if carry != 0 || expectedLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 3 length %d != expected %d", ErrCorruptDelta, len(sec), expectedLen)
	}

	dictSlice := sec[int(postingsSubHeaderSize):int(afterDict):int(afterDict)]
	termBlob := sec[int(afterDict):int(afterTerms):int(afterTerms)]
	postBlob := sec[int(afterTerms):int(expectedLen):int(expectedLen)]

	var termCursor uint64
	var postCursor uint64
	var prevTerm []byte
	docCount := s.header.DocCount

	for i := uint32(0); i < termCount; i++ {
		off := int(i) * int(termDictEntrySize)
		tOff := binary.LittleEndian.Uint32(dictSlice[off : off+4])
		tLen := binary.LittleEndian.Uint32(dictSlice[off+4 : off+8])
		df := binary.LittleEndian.Uint32(dictSlice[off+8 : off+12])
		pLen := binary.LittleEndian.Uint32(dictSlice[off+12 : off+16])
		pOff := binary.LittleEndian.Uint64(dictSlice[off+16 : off+24])

		if tLen == 0 {
			return fmt.Errorf("%w: section 3 term %d has zero length", ErrCorruptDelta, i)
		}
		if uint64(tOff) != termCursor {
			return fmt.Errorf("%w: section 3 term %d offset %d != canonical %d", ErrCorruptDelta, i, tOff, termCursor)
		}
		tEnd, c := bits.Add64(uint64(tOff), uint64(tLen), 0)
		if c != 0 || tEnd > termBytesLen {
			return fmt.Errorf("%w: section 3 term %d exceeds term blob", ErrCorruptDelta, i)
		}
		termCursor = tEnd
		term := termBlob[int(tOff):int(tEnd)]
		if !utf8.Valid(term) {
			return fmt.Errorf("%w: section 3 term %d contains invalid UTF-8", ErrCorruptDelta, i)
		}
		if i > 0 && bytes.Compare(term, prevTerm) <= 0 {
			return fmt.Errorf("%w: section 3 terms not strictly sorted at %d", ErrCorruptDelta, i)
		}
		prevTerm = term

		if df == 0 || df > docCount {
			return fmt.Errorf("%w: section 3 term %d df %d outside [1, %d]", ErrCorruptDelta, i, df, docCount)
		}
		if pLen == 0 {
			return fmt.Errorf("%w: section 3 term %d posting_len is zero", ErrCorruptDelta, i)
		}
		if pOff != postCursor {
			return fmt.Errorf("%w: section 3 term %d posting offset %d != canonical %d", ErrCorruptDelta, i, pOff, postCursor)
		}
		pEnd, c := bits.Add64(pOff, uint64(pLen), 0)
		if c != 0 || pEnd > postBytesLen {
			return fmt.Errorf("%w: section 3 term %d posting range exceeds postings blob", ErrCorruptDelta, i)
		}
		postCursor = pEnd

		if err := validatePostingList(postBlob[int(pOff):int(pEnd)], df, docCount); err != nil {
			return fmt.Errorf("%w: section 3 term %d: %w", ErrCorruptDelta, i, err)
		}
	}
	if termCursor != termBytesLen {
		return fmt.Errorf("%w: section 3 term blob trailing bytes (%d != %d)", ErrCorruptDelta, termCursor, termBytesLen)
	}
	if postCursor != postBytesLen {
		return fmt.Errorf("%w: section 3 postings blob trailing bytes (%d != %d)", ErrCorruptDelta, postCursor, postBytesLen)
	}

	s.termCount = termCount
	s.termDictBytes = dictSlice
	s.termBlobBytes = termBlob
	s.postBlobBytes = postBlob
	return nil
}

func validatePostingList(raw []byte, df, docCount uint32) error {
	pos := 0
	var prev uint32
	for i := uint32(0); i < df; i++ {
		deltaOrd, n, ok := decodeCanonicalUvarint(raw[pos:])
		if !ok {
			return fmt.Errorf("corrupt localOrd varint at posting %d", i)
		}
		pos += n
		var localOrd uint64
		if i == 0 {
			localOrd = deltaOrd
		} else {
			if deltaOrd > math.MaxUint32 {
				return fmt.Errorf("localOrd delta overflow at posting %d", i)
			}
			localOrd = uint64(prev) + 1 + deltaOrd
		}
		if localOrd >= uint64(docCount) {
			return fmt.Errorf("localOrd %d >= docCount %d at posting %d", localOrd, docCount, i)
		}
		prev = uint32(localOrd)

		tfMinus1, n, ok := decodeCanonicalUvarint(raw[pos:])
		if !ok {
			return fmt.Errorf("corrupt tf varint at posting %d", i)
		}
		pos += n
		if tfMinus1 >= math.MaxUint32 {
			return fmt.Errorf("tf overflow at posting %d", i)
		}
	}
	if pos != len(raw) {
		return fmt.Errorf("posting list consumed %d of %d bytes", pos, len(raw))
	}
	return nil
}

func (s *Segment) parseSection4(sec []byte, vecDocCount uint32) error {
	if len(sec) == 0 {
		s.vecInfo = VectorBlockInfo{
			VectorCount: 0,
			VectorDim:   s.header.VectorDim,
			QuantKind:   s.header.QuantKind,
		}
		return nil
	}
	if uint64(len(sec)) < vectorsSubHeaderSize {
		return fmt.Errorf("%w: section 4 length %d smaller than sub-header %d", ErrCorruptDelta, len(sec), vectorsSubHeaderSize)
	}
	vecCount := binary.LittleEndian.Uint32(sec[0:4])
	dim := binary.LittleEndian.Uint16(sec[4:6])
	qKind := QuantKind(sec[6])
	res0 := sec[7]
	globalMin := math.Float32frombits(binary.LittleEndian.Uint32(sec[8:12]))
	globalScale := math.Float32frombits(binary.LittleEndian.Uint32(sec[12:16]))
	strideBytes := binary.LittleEndian.Uint32(sec[16:20])
	metaStrideBytes := binary.LittleEndian.Uint32(sec[20:24])
	if res0 != 0 || !corpusio.IsAllZero(sec[24:32]) {
		return fmt.Errorf("%w: section 4 non-zero reserved sub-header bytes", ErrCorruptDelta)
	}
	if vecCount != s.header.VectorCount || vecCount != vecDocCount {
		return fmt.Errorf("%w: section 4 vector_count %d inconsistent with header %d / docs %d",
			ErrCorruptDelta, vecCount, s.header.VectorCount, vecDocCount)
	}
	if vecCount > math.MaxInt32 {
		return fmt.Errorf("%w: section 4 vector_count %d exceeds int32", ErrCorruptDelta, vecCount)
	}
	if dim != s.header.VectorDim || qKind != s.header.QuantKind || qKind == QuantNone || dim == 0 {
		return fmt.Errorf("%w: section 4 vector config mismatch (dim=%d quant=%d)", ErrCorruptDelta, dim, qKind)
	}
	if !isFiniteFloat32(globalMin) || !isFiniteFloat32(globalScale) || globalScale < 0 ||
		isNegZeroFloat32(globalMin) || isNegZeroFloat32(globalScale) {
		return fmt.Errorf("%w: section 4 invalid global quantization params", ErrCorruptDelta)
	}

	switch qKind {
	case QuantFloat32:
		if strideBytes != uint32(dim)*4 || metaStrideBytes != 0 {
			return fmt.Errorf("%w: section 4 invalid float32 stride %d / meta %d", ErrCorruptDelta, strideBytes, metaStrideBytes)
		}
		if globalMin != 0 || globalScale != 0 {
			return fmt.Errorf("%w: section 4 non-zero global quantization params for QuantFloat32", ErrCorruptDelta)
		}
	case QuantSQ8:
		if strideBytes != uint32(dim) || metaStrideBytes != sq8MetaEntrySize {
			return fmt.Errorf("%w: section 4 invalid sq8 stride %d / meta %d", ErrCorruptDelta, strideBytes, metaStrideBytes)
		}
	default:
		return fmt.Errorf("%w: section 4 unsupported quant kind %d", ErrCorruptDelta, qKind)
	}

	mapBytes, ok := corpusio.CheckedMulAdd64(0, uint64(vecCount), 4)
	if !ok {
		return fmt.Errorf("%w: section 4 vector map size overflow", ErrCorruptDelta)
	}
	mapBytesAligned, ok := align8(mapBytes)
	if !ok {
		return fmt.Errorf("%w: section 4 vector map alignment overflow", ErrCorruptDelta)
	}
	afterMap, carry := bits.Add64(vectorsSubHeaderSize, mapBytesAligned, 0)
	if carry != 0 {
		return fmt.Errorf("%w: section 4 offset overflow", ErrCorruptDelta)
	}
	afterMeta, ok := corpusio.CheckedMulAdd64(afterMap, uint64(vecCount), uint64(metaStrideBytes))
	if !ok {
		return fmt.Errorf("%w: section 4 meta table size overflow", ErrCorruptDelta)
	}
	expectedLen, ok := corpusio.CheckedMulAdd64(afterMeta, uint64(vecCount), uint64(strideBytes))
	if !ok || expectedLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 4 length %d != expected %d", ErrCorruptDelta, len(sec), expectedLen)
	}

	mapEnd := int(vectorsSubHeaderSize + mapBytes)
	if mapBytesAligned > mapBytes && !corpusio.IsAllZero(sec[mapEnd:int(afterMap)]) {
		return fmt.Errorf("%w: section 4 non-zero vector map alignment padding", ErrCorruptDelta)
	}

	vecToLocal := sec[int(vectorsSubHeaderSize):mapEnd:mapEnd]
	metaSlice := sec[int(afterMap):int(afterMeta):int(afterMeta)]
	dataSlice := sec[int(afterMeta):int(expectedLen):int(expectedLen)]

	// Verify exact bijection between vecIdx and DocTable[localOrd].VectorIndex.
	docCount := s.header.DocCount
	for v := uint32(0); v < vecCount; v++ {
		localOrd := binary.LittleEndian.Uint32(vecToLocal[int(v)*4 : int(v)*4+4])
		if localOrd >= docCount {
			return fmt.Errorf("%w: section 4 vec %d owner localOrd %d >= docCount %d", ErrCorruptDelta, v, localOrd, docCount)
		}
		docOff := int(localOrd) * int(DeltaDocRecordSize)
		docVecIdx := int32(binary.LittleEndian.Uint32(s.docTableBytes[docOff+32 : docOff+36]))
		if docVecIdx != int32(v) {
			return fmt.Errorf("%w: section 4 vec %d owner localOrd %d has VectorIndex %d", ErrCorruptDelta, v, localOrd, docVecIdx)
		}
	}

	// Validate finite float values.
	switch qKind {
	case QuantFloat32:
		totalFloats := len(dataSlice) / 4
		for i := 0; i < totalFloats; i++ {
			v := math.Float32frombits(binary.LittleEndian.Uint32(dataSlice[i*4 : i*4+4]))
			if !isFiniteFloat32(v) {
				return fmt.Errorf("%w: section 4 non-finite float32 at coordinate %d", ErrCorruptDelta, i)
			}
		}
	case QuantSQ8:
		dimInt := int(dim)
		for v := uint32(0); v < vecCount; v++ {
			off := int(v) * int(sq8MetaEntrySize)
			minVal := math.Float32frombits(binary.LittleEndian.Uint32(metaSlice[off : off+4]))
			scale := math.Float32frombits(binary.LittleEndian.Uint32(metaSlice[off+4 : off+8]))
			if !isFiniteFloat32(minVal) || !isFiniteFloat32(scale) || scale < 0 ||
				isNegZeroFloat32(minVal) || isNegZeroFloat32(scale) {
				return fmt.Errorf("%w: section 4 invalid SQ8 meta for vector %d", ErrCorruptDelta, v)
			}
			if !isFiniteFloat32(float32(float64(minVal) + float64(scale)*255.0)) {
				return fmt.Errorf("%w: section 4 SQ8 vector %d dequantization upper bound overflows float32", ErrCorruptDelta, v)
			}
			if scale == 0 {
				dOff := int(v) * dimInt
				if !corpusio.IsAllZero(dataSlice[dOff : dOff+dimInt]) {
					return fmt.Errorf("%w: section 4 SQ8 vector %d has non-zero codes with zero scale", ErrCorruptDelta, v)
				}
			}
		}
	}

	s.vecInfo = VectorBlockInfo{
		VectorCount:     vecCount,
		VectorDim:       dim,
		QuantKind:       qKind,
		GlobalMin:       globalMin,
		GlobalScale:     globalScale,
		StrideBytes:     strideBytes,
		MetaStrideBytes: metaStrideBytes,
	}
	s.vecToLocalRaw = vecToLocal
	s.vecSQ8MetaRaw = metaSlice
	s.vecDataRaw = dataSlice
	return nil
}

func (s *Segment) parseSection5(sec []byte) error {
	if len(sec) == 0 {
		return nil
	}
	if uint64(len(sec)) < shadowedDFSubHeaderSize {
		return fmt.Errorf("%w: section 5 length %d smaller than sub-header %d", ErrCorruptDelta, len(sec), shadowedDFSubHeaderSize)
	}
	termCount := binary.LittleEndian.Uint32(sec[0:4])
	entrySize := binary.LittleEndian.Uint32(sec[4:8])
	termBytesLen := binary.LittleEndian.Uint64(sec[8:16])
	if !corpusio.IsAllZero(sec[16:32]) {
		return fmt.Errorf("%w: section 5 non-zero reserved sub-header bytes", ErrCorruptDelta)
	}
	if termCount == 0 {
		return fmt.Errorf("%w: section 5 present with zero term_count", ErrCorruptDelta)
	}
	maxPossibleDF := uint64(s.shadowBaseCount) + uint64(s.extTombstoneCount) + uint64(s.header.DocCount)
	if maxPossibleDF == 0 {
		return fmt.Errorf("%w: section 5 present with zero shadowed base ordinals, tombstones, or docs", ErrCorruptDelta)
	}
	if entrySize != shadowedDFEntrySize {
		return fmt.Errorf("%w: section 5 entry_size %d != %d", ErrCorruptDelta, entrySize, shadowedDFEntrySize)
	}
	if termBytesLen > math.MaxUint32 {
		return fmt.Errorf("%w: section 5 term_bytes_len %d exceeds uint32", ErrCorruptDelta, termBytesLen)
	}

	afterTable, ok := corpusio.CheckedMulAdd64(shadowedDFSubHeaderSize, uint64(termCount), uint64(shadowedDFEntrySize))
	if !ok {
		return fmt.Errorf("%w: section 5 table size overflow", ErrCorruptDelta)
	}
	expectedLen, carry := bits.Add64(afterTable, termBytesLen, 0)
	if carry != 0 || expectedLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 5 length %d != expected %d", ErrCorruptDelta, len(sec), expectedLen)
	}

	table := sec[int(shadowedDFSubHeaderSize):int(afterTable):int(afterTable)]
	termBlob := sec[int(afterTable):int(expectedLen):int(expectedLen)]

	var termCursor uint64
	var prevTerm []byte
	for i := uint32(0); i < termCount; i++ {
		off := int(i) * int(shadowedDFEntrySize)
		tOff := binary.LittleEndian.Uint32(table[off : off+4])
		tLen := binary.LittleEndian.Uint32(table[off+4 : off+8])
		df := binary.LittleEndian.Uint32(table[off+8 : off+12])
		if tLen == 0 {
			return fmt.Errorf("%w: section 5 entry %d has zero term length", ErrCorruptDelta, i)
		}
		if uint64(tOff) != termCursor {
			return fmt.Errorf("%w: section 5 entry %d term offset %d != canonical %d", ErrCorruptDelta, i, tOff, termCursor)
		}
		tEnd, c := bits.Add64(uint64(tOff), uint64(tLen), 0)
		if c != 0 || tEnd > termBytesLen {
			return fmt.Errorf("%w: section 5 entry %d exceeds term blob", ErrCorruptDelta, i)
		}
		termCursor = tEnd
		term := termBlob[int(tOff):int(tEnd)]
		if !utf8.Valid(term) {
			return fmt.Errorf("%w: section 5 entry %d invalid UTF-8", ErrCorruptDelta, i)
		}
		if i > 0 && bytes.Compare(term, prevTerm) <= 0 {
			return fmt.Errorf("%w: section 5 terms not strictly sorted at %d", ErrCorruptDelta, i)
		}
		prevTerm = term
		if df == 0 || uint64(df) > maxPossibleDF {
			return fmt.Errorf("%w: section 5 entry %d shadowed DF %d outside [1, %d]", ErrCorruptDelta, i, df, maxPossibleDF)
		}
	}
	if termCursor != termBytesLen {
		return fmt.Errorf("%w: section 5 term blob trailing bytes (%d != %d)", ErrCorruptDelta, termCursor, termBytesLen)
	}

	s.shadowedDFCount = termCount
	s.shadowedDFTable = table
	s.shadowedDFTerms = termBlob
	return nil
}
