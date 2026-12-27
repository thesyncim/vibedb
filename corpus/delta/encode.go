package delta

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

func uvarintLen(x uint64) uint64 {
	if x < 0x80 {
		return 1
	}
	return uint64((bits.Len64(x) + 6) / 7)
}

func (b *Builder) encodeWithLimit(maxBytes uint64) ([]byte, DeltaSummary, error) {
	// Plan Section 1: Shadow Bitmap.
	nBase := len(b.shadowBaseSet)
	nExt := len(b.tombstoneExtSet)
	var (
		sec1Len        uint64
		sec1BaseWord   uint32
		sec1BitsetW    uint32
		baseOrds       []uint32
		extIDs         []uint64
		sec1OrdAligned uint64
	)
	if nBase > 0 || nExt > 0 {
		if nBase > 0 {
			baseOrds = make([]uint32, 0, nBase)
			for ord := range b.shadowBaseSet {
				baseOrds = append(baseOrds, ord)
			}
			slices.Sort(baseOrds)
			minW := baseOrds[0] >> 6
			maxW := baseOrds[len(baseOrds)-1] >> 6
			spanWords := uint64(maxW) - uint64(minW) + 1
			if spanWords <= maxDenseBitsetWords {
				sec1BaseWord = minW
				sec1BitsetW = uint32(spanWords)
			}
		}
		if nExt > 0 {
			extIDs = make([]uint64, 0, nExt)
			for id := range b.tombstoneExtSet {
				extIDs = append(extIDs, id)
			}
			slices.Sort(extIDs)
		}
		ordBytes, ok := corpusio.CheckedMulAdd64(0, uint64(nBase), 4)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 1 ordinal table size overflow", ErrTooLarge)
		}
		sec1OrdAligned, ok = align8(ordBytes)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 1 ordinal alignment overflow", ErrTooLarge)
		}
		sec1Len, ok = corpusio.CheckedMulAdd64(shadowSubHeaderSize+sec1OrdAligned, uint64(sec1BitsetW), 8)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 1 bitset size overflow", ErrTooLarge)
		}
		sec1Len, ok = corpusio.CheckedMulAdd64(sec1Len, uint64(nExt), 8)
		if !ok || sec1Len > maxBytes {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 1 size %d exceeds platform limit", ErrTooLarge, sec1Len)
		}
	}
	tombstoneTotal := uint64(nBase) + uint64(nExt)
	if tombstoneTotal > math.MaxUint32 {
		return nil, DeltaSummary{}, fmt.Errorf("%w: total tombstone count exceeds uint32", ErrTooLarge)
	}

	// Plan Section 2: Delta Document Table.
	nDocs := len(b.docs)
	var (
		sec2Len uint64
		minOrd  = b.cfg.MinOrdinal
	)
	if nDocs > 0 {
		if minOrd == 0 {
			minOrd = b.docs[0].globalOrdinal
			for i := 1; i < nDocs; i++ {
				if b.docs[i].globalOrdinal < minOrd {
					minOrd = b.docs[i].globalOrdinal
				}
			}
		}
		var ok bool
		sec2Len, ok = corpusio.CheckedMulAdd64(docsSubHeaderSize, uint64(nDocs), uint64(DeltaDocRecordSize))
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 2 doc table size overflow", ErrTooLarge)
		}
		sec2Len, ok = corpusio.CheckedMulAdd64(sec2Len, uint64(nDocs), extIndexEntrySize)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 2 ext index size overflow", ErrTooLarge)
		}
		var carry uint64
		sec2Len, carry = bits.Add64(sec2Len, uint64(len(b.payloadBlob)), 0)
		if carry != 0 || sec2Len > maxBytes {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 2 size %d exceeds platform limit", ErrTooLarge, sec2Len)
		}
	}

	// Plan Section 3: Inverted Term Postings (exact pre-sized single-pass write).
	type termSortEntry struct {
		term   []byte
		termID uint32
	}
	nTerms := b.postings.Len()
	var (
		sec3Len      uint64
		termBytesLen uint64
		postBytesLen uint64
		sortedTerms  []termSortEntry
	)
	if nTerms > 0 {
		if uint64(nTerms) > math.MaxUint32 {
			return nil, DeltaSummary{}, fmt.Errorf("%w: term count exceeds uint32", ErrTooLarge)
		}
		sortedTerms = make([]termSortEntry, 0, nTerms)
		b.postings.Iterate(func(term []byte, termID uint32) bool {
			sortedTerms = append(sortedTerms, termSortEntry{term: term, termID: termID})
			termBytesLen += uint64(len(term))
			return true
		})
		if termBytesLen > math.MaxUint32 {
			return nil, DeltaSummary{}, fmt.Errorf("%w: total term bytes %d exceeds uint32", ErrTooLarge, termBytesLen)
		}
		slices.SortFunc(sortedTerms, func(a, c termSortEntry) int {
			return bytes.Compare(a.term, c.term)
		})
		for _, te := range sortedTerms {
			pt := b.postingTerms[te.termID]
			var pLen uint64
			var prev uint32
			first := true
			for idx := pt.head; idx >= 0; idx = b.postingNodes[idx].next {
				p := b.postingNodes[idx]
				var deltaOrd uint64
				if first {
					deltaOrd = uint64(p.localOrd)
					first = false
				} else {
					deltaOrd = uint64(p.localOrd - prev - 1)
				}
				prev = p.localOrd
				pLen += uvarintLen(deltaOrd) + uvarintLen(uint64(p.tf-1))
			}
			if pLen > math.MaxUint32 {
				return nil, DeltaSummary{}, fmt.Errorf("%w: posting list length %d exceeds uint32", ErrTooLarge, pLen)
			}
			postBytesLen += pLen
		}
		var ok bool
		sec3Len, ok = corpusio.CheckedMulAdd64(postingsSubHeaderSize, uint64(nTerms), uint64(termDictEntrySize))
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 3 dictionary size overflow", ErrTooLarge)
		}
		var carry uint64
		sec3Len, carry = bits.Add64(sec3Len, termBytesLen, 0)
		if carry != 0 {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 3 term blob size overflow", ErrTooLarge)
		}
		sec3Len, carry = bits.Add64(sec3Len, postBytesLen, 0)
		if carry != 0 || sec3Len > maxBytes {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 3 size %d exceeds platform limit", ErrTooLarge, sec3Len)
		}
	}

	// Plan Section 4: Compact Vector Block.
	nVecs := len(b.vecToLocal)
	var (
		sec4Len        uint64
		vecStrideBytes uint32
		vecMetaStride  uint32
		vecGlobalMin   float32
		vecGlobalScale float32
		vecMapAligned  uint64
	)
	if nVecs > 0 {
		dim := b.cfg.VectorDim
		switch b.cfg.QuantKind {
		case QuantFloat32:
			vecStrideBytes = uint32(dim) * 4
			vecMetaStride = 0
		case QuantSQ8:
			vecStrideBytes = uint32(dim)
			vecMetaStride = sq8MetaEntrySize
			if b.hasVecBounds {
				vecGlobalMin = normalizeFloat32Zero(float32(b.vecGlobalMin))
				span := b.vecGlobalMax - b.vecGlobalMin
				if span > 0 {
					vecGlobalScale = normalizeFloat32Zero(float32(span / 255.0))
				}
			}
		default:
			return nil, DeltaSummary{}, fmt.Errorf("%w: unexpected quant kind %d", ErrInvalidConfig, b.cfg.QuantKind)
		}
		mapBytes, ok := corpusio.CheckedMulAdd64(0, uint64(nVecs), 4)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 4 vector map size overflow", ErrTooLarge)
		}
		vecMapAligned, ok = align8(mapBytes)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 4 vector map alignment overflow", ErrTooLarge)
		}
		sec4Len, ok = corpusio.CheckedMulAdd64(vectorsSubHeaderSize+vecMapAligned, uint64(nVecs), uint64(vecMetaStride))
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 4 meta table size overflow", ErrTooLarge)
		}
		sec4Len, ok = corpusio.CheckedMulAdd64(sec4Len, uint64(nVecs), uint64(vecStrideBytes))
		if !ok || sec4Len > maxBytes {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 4 size %d exceeds platform limit", ErrTooLarge, sec4Len)
		}
	}

	// Plan Section 5: Shadowed Term-DF Adjustments.
	type shadowedEntry struct {
		term []byte
		df   uint32
	}
	nShadTerms := b.shadowedTermDF.Len()
	var (
		sec5Len         uint64
		shadTermBytes   uint64
		sortedShadTerms []shadowedEntry
	)
	if nShadTerms > 0 {
		maxPossible := uint64(nBase) + uint64(nExt) + uint64(nDocs)
		if maxPossible == 0 {
			return nil, DeltaSummary{}, fmt.Errorf("%w: shadowed term DF entries require at least one shadowed base ordinal, tombstone, or document", ErrInvalidInput)
		}
		if uint64(nShadTerms) > math.MaxUint32 {
			return nil, DeltaSummary{}, fmt.Errorf("%w: shadowed term DF count exceeds uint32", ErrTooLarge)
		}
		sortedShadTerms = make([]shadowedEntry, 0, nShadTerms)
		var boundErr error
		b.shadowedTermDF.Iterate(func(term []byte, df uint32) bool {
			if uint64(df) > maxPossible {
				boundErr = fmt.Errorf("%w: shadowed term DF %d for %q exceeds max bound %d", ErrInvalidInput, df, term, maxPossible)
				return false
			}
			sortedShadTerms = append(sortedShadTerms, shadowedEntry{term: term, df: df})
			shadTermBytes += uint64(len(term))
			return true
		})
		if boundErr != nil {
			return nil, DeltaSummary{}, boundErr
		}
		if shadTermBytes > math.MaxUint32 {
			return nil, DeltaSummary{}, fmt.Errorf("%w: shadowed term bytes %d exceeds uint32", ErrTooLarge, shadTermBytes)
		}
		slices.SortFunc(sortedShadTerms, func(a, c shadowedEntry) int {
			return bytes.Compare(a.term, c.term)
		})
		var ok bool
		sec5Len, ok = corpusio.CheckedMulAdd64(shadowedDFSubHeaderSize, uint64(nShadTerms), uint64(shadowedDFEntrySize))
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 5 table size overflow", ErrTooLarge)
		}
		var carry uint64
		sec5Len, carry = bits.Add64(sec5Len, shadTermBytes, 0)
		if carry != 0 || sec5Len > maxBytes {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section 5 size %d exceeds platform limit", ErrTooLarge, sec5Len)
		}
	}

	secLens := [SectionCount]uint64{sec1Len, sec2Len, sec3Len, sec4Len, sec5Len}
	var hdr Header
	hdr.Magic = magicBytes
	hdr.Version = FormatVersion
	hdr.BaseGen = b.baseGen
	hdr.DeltaSeq = b.deltaSeq
	hdr.MinOrdinal = minOrd
	hdr.DocCount = uint32(nDocs)
	hdr.TombstoneCount = uint32(tombstoneTotal)
	hdr.VectorCount = uint32(nVecs)
	hdr.VectorDim = b.cfg.VectorDim
	hdr.QuantKind = b.cfg.QuantKind
	hdr.SourceTagLen = uint8(len(b.cfg.SourceTag))
	copy(hdr.SourceTagBytes[:], b.cfg.SourceTag)
	hdr.TotalTokens = b.totalTokens

	cursor := HeaderSize
	for i := 0; i < SectionCount; i++ {
		if secLens[i] == 0 {
			continue
		}
		aligned, ok := align64(cursor)
		if !ok {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section %d alignment overflow", ErrTooLarge, i)
		}
		end, carry := bits.Add64(aligned, secLens[i], 0)
		if carry != 0 || end > maxBytes {
			return nil, DeltaSummary{}, fmt.Errorf("%w: section %d exceeds platform size limit", ErrTooLarge, i)
		}
		hdr.Sections[i] = SectionDesc{
			Offset: aligned,
			Length: secLens[i],
		}
		hdr.Flags |= uint32(1) << i
		cursor = end
	}

	totalSize, ok := align64(cursor)
	if !ok || totalSize > maxBytes {
		return nil, DeltaSummary{}, fmt.Errorf("%w: total file size %d exceeds platform limit %d", ErrTooLarge, totalSize, maxBytes)
	}
	hdr.FileSize = totalSize

	// Single allocation for the entire VDELTA01 image; encode every section directly into out.
	out := make([]byte, int(totalSize))

	// Encode Section 1.
	if sec1Len > 0 {
		buf := out[int(hdr.Sections[SectionShadowBitmap].Offset) : int(hdr.Sections[SectionShadowBitmap].Offset)+int(sec1Len)]
		binary.LittleEndian.PutUint32(buf[0:4], uint32(nBase))
		binary.LittleEndian.PutUint32(buf[4:8], uint32(nExt))
		binary.LittleEndian.PutUint32(buf[8:12], sec1BaseWord)
		binary.LittleEndian.PutUint32(buf[12:16], sec1BitsetW)
		pos := int(shadowSubHeaderSize)
		for _, ord := range baseOrds {
			binary.LittleEndian.PutUint32(buf[pos:pos+4], ord)
			pos += 4
		}
		pos = int(shadowSubHeaderSize + sec1OrdAligned)
		if sec1BitsetW > 0 {
			bitsetSlice := buf[pos : pos+int(sec1BitsetW)*8]
			for _, ord := range baseOrds {
				wIdx := int((ord >> 6) - sec1BaseWord)
				off := wIdx * 8
				word := binary.LittleEndian.Uint64(bitsetSlice[off : off+8])
				word |= uint64(1) << (ord & 63)
				binary.LittleEndian.PutUint64(bitsetSlice[off:off+8], word)
			}
			pos += int(sec1BitsetW) * 8
		}
		for _, id := range extIDs {
			binary.LittleEndian.PutUint64(buf[pos:pos+8], id)
			pos += 8
		}
	}

	// Encode Section 2.
	if sec2Len > 0 {
		buf := out[int(hdr.Sections[SectionDocs].Offset) : int(hdr.Sections[SectionDocs].Offset)+int(sec2Len)]
		type extPair struct {
			extID    uint64
			localOrd uint32
		}
		extPairs := make([]extPair, nDocs)
		for i, d := range b.docs {
			extPairs[i] = extPair{extID: d.externalID, localOrd: uint32(i)}
		}
		slices.SortFunc(extPairs, func(a, c extPair) int {
			if a.extID < c.extID {
				return -1
			}
			if a.extID > c.extID {
				return 1
			}
			return 0
		})
		binary.LittleEndian.PutUint32(buf[0:4], uint32(nDocs))
		binary.LittleEndian.PutUint32(buf[4:8], DeltaDocRecordSize)
		binary.LittleEndian.PutUint64(buf[8:16], uint64(len(b.payloadBlob)))
		pos := int(docsSubHeaderSize)
		for _, d := range b.docs {
			encodeDeltaDocRaw(buf[pos:pos+int(DeltaDocRecordSize)], DeltaDoc{
				ExternalID:    d.externalID,
				GlobalOrdinal: d.globalOrdinal,
				Flags:         d.flags,
				TokenCount:    d.tokenCount,
				PayloadOffset: d.payloadOffset,
				PayloadLen:    d.payloadLen,
				VectorIndex:   d.vectorIndex,
			})
			pos += int(DeltaDocRecordSize)
		}
		for _, ep := range extPairs {
			binary.LittleEndian.PutUint64(buf[pos:pos+8], ep.extID)
			binary.LittleEndian.PutUint32(buf[pos+8:pos+12], ep.localOrd)
			binary.LittleEndian.PutUint32(buf[pos+12:pos+16], 0)
			pos += int(extIndexEntrySize)
		}
		copy(buf[pos:], b.payloadBlob)
	}

	// Encode Section 3 directly into dict, termBlob, and postBlob regions.
	if sec3Len > 0 {
		buf := out[int(hdr.Sections[SectionPostings].Offset) : int(hdr.Sections[SectionPostings].Offset)+int(sec3Len)]
		binary.LittleEndian.PutUint32(buf[0:4], uint32(nTerms))
		binary.LittleEndian.PutUint32(buf[4:8], termDictEntrySize)
		binary.LittleEndian.PutUint64(buf[8:16], termBytesLen)
		binary.LittleEndian.PutUint64(buf[16:24], postBytesLen)

		dictOff := int(postingsSubHeaderSize)
		termBase := dictOff + nTerms*int(termDictEntrySize)
		postBase := termBase + int(termBytesLen)
		tCursor := 0
		pCursor := 0
		var varintBuf [binary.MaxVarintLen64]byte

		for _, te := range sortedTerms {
			pt := b.postingTerms[te.termID]
			tOff := uint32(tCursor)
			tLen := len(te.term)
			copy(buf[termBase+tCursor:termBase+tCursor+tLen], te.term)
			tCursor += tLen

			pStart := pCursor
			var prev uint32
			first := true
			for idx := pt.head; idx >= 0; idx = b.postingNodes[idx].next {
				p := b.postingNodes[idx]
				var deltaOrd uint64
				if first {
					deltaOrd = uint64(p.localOrd)
					first = false
				} else {
					deltaOrd = uint64(p.localOrd - prev - 1)
				}
				prev = p.localOrd
				if deltaOrd < 0x80 {
					buf[postBase+pCursor] = byte(deltaOrd)
					pCursor++
				} else {
					n := binary.PutUvarint(varintBuf[:], deltaOrd)
					copy(buf[postBase+pCursor:postBase+pCursor+n], varintBuf[:n])
					pCursor += n
				}
				tfM1 := uint64(p.tf - 1)
				if tfM1 < 0x80 {
					buf[postBase+pCursor] = byte(tfM1)
					pCursor++
				} else {
					n := binary.PutUvarint(varintBuf[:], tfM1)
					copy(buf[postBase+pCursor:postBase+pCursor+n], varintBuf[:n])
					pCursor += n
				}
			}
			pLen := uint32(pCursor - pStart)
			binary.LittleEndian.PutUint32(buf[dictOff:dictOff+4], tOff)
			binary.LittleEndian.PutUint32(buf[dictOff+4:dictOff+8], uint32(tLen))
			binary.LittleEndian.PutUint32(buf[dictOff+8:dictOff+12], pt.count)
			binary.LittleEndian.PutUint32(buf[dictOff+12:dictOff+16], pLen)
			binary.LittleEndian.PutUint64(buf[dictOff+16:dictOff+24], uint64(pStart))
			dictOff += int(termDictEntrySize)
		}
	}

	// Encode Section 4.
	if sec4Len > 0 {
		buf := out[int(hdr.Sections[SectionVectors].Offset) : int(hdr.Sections[SectionVectors].Offset)+int(sec4Len)]
		binary.LittleEndian.PutUint32(buf[0:4], uint32(nVecs))
		binary.LittleEndian.PutUint16(buf[4:6], b.cfg.VectorDim)
		buf[6] = uint8(b.cfg.QuantKind)
		buf[7] = 0
		binary.LittleEndian.PutUint32(buf[8:12], math.Float32bits(vecGlobalMin))
		binary.LittleEndian.PutUint32(buf[12:16], math.Float32bits(vecGlobalScale))
		binary.LittleEndian.PutUint32(buf[16:20], vecStrideBytes)
		binary.LittleEndian.PutUint32(buf[20:24], vecMetaStride)
		pos := int(vectorsSubHeaderSize)
		for _, localOrd := range b.vecToLocal {
			binary.LittleEndian.PutUint32(buf[pos:pos+4], localOrd)
			pos += 4
		}
		pos = int(vectorsSubHeaderSize + vecMapAligned)
		switch b.cfg.QuantKind {
		case QuantFloat32:
			for _, v := range b.vecF32Data {
				binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(v))
				pos += 4
			}
		case QuantSQ8:
			for _, m := range b.vecSQ8Meta {
				binary.LittleEndian.PutUint32(buf[pos:pos+4], math.Float32bits(m.minVal))
				binary.LittleEndian.PutUint32(buf[pos+4:pos+8], math.Float32bits(m.scale))
				pos += int(sq8MetaEntrySize)
			}
			copy(buf[pos:], b.vecSQ8Data)
		}
	}

	// Encode Section 5.
	if sec5Len > 0 {
		buf := out[int(hdr.Sections[SectionShadowedDF].Offset) : int(hdr.Sections[SectionShadowedDF].Offset)+int(sec5Len)]
		binary.LittleEndian.PutUint32(buf[0:4], uint32(nShadTerms))
		binary.LittleEndian.PutUint32(buf[4:8], shadowedDFEntrySize)
		binary.LittleEndian.PutUint64(buf[8:16], shadTermBytes)
		pos := int(shadowedDFSubHeaderSize)
		blobPos := pos + nShadTerms*int(shadowedDFEntrySize)
		var termOff uint32
		for _, te := range sortedShadTerms {
			tLen := uint32(len(te.term))
			binary.LittleEndian.PutUint32(buf[pos:pos+4], termOff)
			binary.LittleEndian.PutUint32(buf[pos+4:pos+8], tLen)
			binary.LittleEndian.PutUint32(buf[pos+8:pos+12], te.df)
			pos += int(shadowedDFEntrySize)
			copy(buf[blobPos+int(termOff):blobPos+int(termOff)+int(tLen)], te.term)
			termOff += tLen
		}
	}

	hdr.BodyXXH64 = computeBodyXXH64(out[HeaderSize:])
	encodeHeaderUnchecked(out[:HeaderSize], hdr)
	hdr.HeaderXXH64 = computeHeaderXXH64(out[:HeaderSize])
	binary.LittleEndian.PutUint64(out[headerHashOff:headerHashEnd], hdr.HeaderXXH64)

	sum256 := sha256.Sum256(out)
	var hexBuf [64]byte
	hex.Encode(hexBuf[:], sum256[:])
	summary := DeltaSummary{
		BaseGen:                   hdr.BaseGen,
		DeltaSeq:                  hdr.DeltaSeq,
		SourceTag:                 b.cfg.SourceTag,
		MinOrdinal:                hdr.MinOrdinal,
		DocCount:                  hdr.DocCount,
		TombstoneCount:            hdr.TombstoneCount,
		ShadowedBaseCount:         uint32(nBase),
		TombstonedExternalIDCount: uint32(nExt),
		TermCount:                 uint32(nTerms),
		ShadowedTermDFCount:       uint32(nShadTerms),
		VectorCount:               hdr.VectorCount,
		VectorDim:                 hdr.VectorDim,
		QuantKind:                 hdr.QuantKind,
		TotalTokens:               hdr.TotalTokens,
		SizeBytes:                 int64(totalSize),
		SHA256:                    string(hexBuf[:]),
		HeaderXXH64:               hdr.HeaderXXH64,
		BodyXXH64:                 hdr.BodyXXH64,
	}
	return out, summary, nil
}
