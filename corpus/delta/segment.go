package delta

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// OpenOption configures Open, OpenBytes, OpenStack, and OpenStackBytes.
type OpenOption func(*openConfig)

type openConfig struct {
	checkBaseGen         bool
	expectedBaseGen      uint64
	checkSourceTag       bool
	expectedSourceTag    string
	allowMixedSourceTags bool
	panicOnFault         bool
}

func defaultOpenConfig() openConfig {
	return openConfig{
		panicOnFault: true,
	}
}

// WithExpectedBaseGen requires every opened segment to have Header().BaseGen == gen,
// failing closed with ErrBaseGenMismatch otherwise.
func WithExpectedBaseGen(gen uint64) OpenOption {
	return func(c *openConfig) {
		c.checkBaseGen = true
		c.expectedBaseGen = gen
	}
}

// WithExpectedSourceTag requires every opened segment to have Header().SourceTag() == tag,
// failing closed with ErrSourceTagMismatch otherwise.
func WithExpectedSourceTag(tag string) OpenOption {
	return func(c *openConfig) {
		c.checkSourceTag = true
		c.expectedSourceTag = tag
	}
}

// WithPanicOnFault controls whether Open and VerifyIntegrity execute under a
// region-scoped debug.SetPanicOnFault guard converting in-region OS memory
// faults into ErrFault (default true).
func WithPanicOnFault(enable bool) OpenOption {
	return func(c *openConfig) {
		c.panicOnFault = enable
	}
}

// WithAllowMixedSourceTags permits OpenStack and OpenStackBytes to stack
// segments with differing Header().SourceTag() values (default false, which
// enforces identical SourceTag across all segments in a stack).
func WithAllowMixedSourceTags(allow bool) OpenOption {
	return func(c *openConfig) {
		c.allowMixedSourceTags = allow
	}
}

// Segment provides concurrent, zero-allocation read-only access to a validated
// memory-mapped (or in-memory) VDELTA01 immutable delta segment.
//
// Concurrency and lifetime:
//   - Every read method pins the underlying storeio.MmapRegion via a lock-free
//     atomic reference count, so concurrent Close drains in-flight readers
//     before unmapping and post-close reads fail closed safely.
//   - Zero-copy slice helpers (DocPayloadSlice, VectorRawBytes, VectorSQ8,
//     TermEntry, ShadowedTermDFEntry) return 3-index read-only subslices
//     (cap == len) valid only while Segment remains open. Callers that may
//     close Segment concurrently must use copying variants (DocPayloadInto,
//     VectorFloat32Into) or iterate inside ForEach* / WithFaultGuard.
type Segment struct {
	region       *storeio.MmapRegion
	raw          []byte
	header       Header
	sourceTag    string
	panicOnFault bool

	// Section 1: Shadow Bitmap.
	shadowBaseCount   uint32
	extTombstoneCount uint32
	bitsetBaseWord    uint32
	bitsetWordCount   uint32
	shadowOrdsBytes   []byte
	bitsetBytes       []byte
	extTombBytes      []byte

	// Section 2: Delta Document Table.
	docTableBytes []byte
	extIndexBytes []byte
	payloadBytes  []byte

	// Section 3: Inverted Term Postings.
	termCount     uint32
	termDictBytes []byte
	termBlobBytes []byte
	postBlobBytes []byte

	// Section 4: Compact Vector Block.
	vecInfo       VectorBlockInfo
	vecToLocalRaw []byte
	vecSQ8MetaRaw []byte
	vecDataRaw    []byte

	// Section 5: Shadowed Term-DF Adjustments.
	shadowedDFCount uint32
	shadowedDFTable []byte
	shadowedDFTerms []byte
}

// Open memory-maps path read-only and strictly validates the VDELTA01 header,
// HeaderXXH64, BodyXXH64, section alignment/bounds, and every section's
// internal invariants. Fails closed with ErrCorruptDelta on any corruption.
func Open(path string, opts ...OpenOption) (*Segment, error) {
	region, err := storeio.OpenMmapReadOnly(path)
	if err != nil {
		return nil, mapStoreIOErr(err)
	}
	return openRegion(region, opts...)
}

// OpenBytes opens a VDELTA01 image backed by an immutable in-memory byte slice.
// The caller must keep data immutable for the lifetime of the returned Segment.
func OpenBytes(data []byte, opts ...OpenOption) (*Segment, error) {
	if uint64(len(data)) < HeaderSize {
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptDelta, len(data), HeaderSize)
	}
	region, err := storeio.NewReadOnlyRegionFromBytes(data)
	if err != nil {
		return nil, mapStoreIOErr(err)
	}
	return openRegion(region, opts...)
}

func openRegion(region *storeio.MmapRegion, opts ...OpenOption) (*Segment, error) {
	if region == nil || region.Closed() {
		return nil, ErrClosed
	}
	if uint64(region.Size()) < HeaderSize {
		_ = region.Close()
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptDelta, region.Size(), HeaderSize)
	}
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var out *Segment
	validate := func() error {
		data := region.Bytes()
		actualSize := uint64(len(data))
		if actualSize < HeaderSize {
			return fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptDelta, actualSize, HeaderSize)
		}

		hdr, err := decodeHeaderWithLimit(data[:HeaderSize], uint64(math.MaxInt))
		if err != nil {
			return err
		}
		if hdr.FileSize != actualSize {
			return fmt.Errorf("%w: header file_size %d != actual file size %d", ErrCorruptDelta, hdr.FileSize, actualSize)
		}

		if actualSize > HeaderSize {
			_ = region.MadviseSequential()
		}
		gotBodyHash := computeBodyXXH64(data[HeaderSize:actualSize])
		if gotBodyHash != hdr.BodyXXH64 {
			return fmt.Errorf("%w: %w: body xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptDelta, ErrChecksumMismatch, gotBodyHash, hdr.BodyXXH64)
		}

		// Verify all inter-section and trailing 64-byte alignment padding is zero.
		cursor := HeaderSize
		for i := 0; i < SectionCount; i++ {
			sec := hdr.Sections[i]
			if sec.Length == 0 {
				continue
			}
			if sec.Offset > cursor {
				if !isAllZero(data[int(cursor):int(sec.Offset)]) {
					return fmt.Errorf("%w: non-zero padding before section %d", ErrCorruptDelta, i)
				}
			}
			cursor = sec.Offset + sec.Length
		}
		if actualSize > cursor {
			if !isAllZero(data[int(cursor):int(actualSize)]) {
				return fmt.Errorf("%w: non-zero trailing file padding", ErrCorruptDelta)
			}
		}

		if cfg.checkBaseGen && hdr.BaseGen != cfg.expectedBaseGen {
			return fmt.Errorf("%w: got %d, want %d", ErrBaseGenMismatch, hdr.BaseGen, cfg.expectedBaseGen)
		}
		sourceTag := hdr.SourceTag()
		if cfg.checkSourceTag && sourceTag != cfg.expectedSourceTag {
			return fmt.Errorf("%w: got %q, want %q", ErrSourceTagMismatch, sourceTag, cfg.expectedSourceTag)
		}

		seg := &Segment{
			region:       region,
			raw:          data[:actualSize:actualSize],
			header:       hdr,
			sourceTag:    sourceTag,
			panicOnFault: cfg.panicOnFault,
		}

		// Validate Section 1: Shadow Bitmap.
		if err := seg.parseSection1(sectionSlice(data, hdr.Sections[SectionShadowBitmap])); err != nil {
			return err
		}
		// Validate Section 2: Delta Document Table.
		vecDocCount, err := seg.parseSection2(sectionSlice(data, hdr.Sections[SectionDocs]))
		if err != nil {
			return err
		}
		// Validate Section 3: Inverted Term Postings.
		if err := seg.parseSection3(sectionSlice(data, hdr.Sections[SectionPostings])); err != nil {
			return err
		}
		// Validate Section 4: Compact Vector Block.
		if err := seg.parseSection4(sectionSlice(data, hdr.Sections[SectionVectors]), vecDocCount); err != nil {
			return err
		}
		// Validate Section 5: Shadowed Term-DF Adjustments.
		if err := seg.parseSection5(sectionSlice(data, hdr.Sections[SectionShadowedDF])); err != nil {
			return err
		}

		out = seg
		return nil
	}

	var err error
	if cfg.panicOnFault {
		err = mapStoreIOErr(storeio.WithPanicOnFaultRegion(region, validate))
	} else {
		err = func() error {
			if !region.Pin() {
				return ErrClosed
			}
			defer region.Unpin()
			return validate()
		}()
	}
	if err != nil {
		_ = region.Close()
		return nil, err
	}
	if out.header.FileSize > HeaderSize {
		_ = region.MadviseRandom()
	}
	return out, nil
}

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
	if !isAllZero(sec[16:32]) {
		return fmt.Errorf("%w: section 1 non-zero reserved sub-header bytes", ErrCorruptDelta)
	}
	if uint64(shadowBaseCount)+uint64(extTombCount) != uint64(s.header.TombstoneCount) {
		return fmt.Errorf("%w: section 1 counts (%d + %d) != header tombstone_count %d",
			ErrCorruptDelta, shadowBaseCount, extTombCount, s.header.TombstoneCount)
	}
	if uint64(bitsetWords) > maxDenseBitsetWords {
		return fmt.Errorf("%w: section 1 bitset words %d exceeds cap %d", ErrCorruptDelta, bitsetWords, maxDenseBitsetWords)
	}

	ordBytes, ok := checkedMulAdd64(0, uint64(shadowBaseCount), 4)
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
	afterBitset, ok := checkedMulAdd64(afterOrds, uint64(bitsetWords), 8)
	if !ok {
		return fmt.Errorf("%w: section 1 bitset size overflow", ErrCorruptDelta)
	}
	expectedLen, ok := checkedMulAdd64(afterBitset, uint64(extTombCount), 8)
	if !ok || expectedLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 1 length %d != expected %d", ErrCorruptDelta, len(sec), expectedLen)
	}

	ordEnd := int(shadowSubHeaderSize + ordBytes)
	if ordBytesAligned > ordBytes && !isAllZero(sec[ordEnd:int(afterOrds)]) {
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
	if !isAllZero(sec[16:32]) {
		return 0, fmt.Errorf("%w: section 2 non-zero reserved sub-header bytes", ErrCorruptDelta)
	}
	if docCount != s.header.DocCount {
		return 0, fmt.Errorf("%w: section 2 doc_count %d != header doc_count %d", ErrCorruptDelta, docCount, s.header.DocCount)
	}
	if recSize != DeltaDocRecordSize {
		return 0, fmt.Errorf("%w: section 2 record_size %d != %d", ErrCorruptDelta, recSize, DeltaDocRecordSize)
	}

	afterDocs, ok := checkedMulAdd64(docsSubHeaderSize, uint64(docCount), uint64(DeltaDocRecordSize))
	if !ok {
		return 0, fmt.Errorf("%w: section 2 doc table size overflow", ErrCorruptDelta)
	}
	afterExt, ok := checkedMulAdd64(afterDocs, uint64(docCount), extIndexEntrySize)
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
	if !isAllZero(sec[24:32]) {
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

	afterDict, ok := checkedMulAdd64(postingsSubHeaderSize, uint64(termCount), uint64(termDictEntrySize))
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
	if res0 != 0 || !isAllZero(sec[24:32]) {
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

	mapBytes, ok := checkedMulAdd64(0, uint64(vecCount), 4)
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
	afterMeta, ok := checkedMulAdd64(afterMap, uint64(vecCount), uint64(metaStrideBytes))
	if !ok {
		return fmt.Errorf("%w: section 4 meta table size overflow", ErrCorruptDelta)
	}
	expectedLen, ok := checkedMulAdd64(afterMeta, uint64(vecCount), uint64(strideBytes))
	if !ok || expectedLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 4 length %d != expected %d", ErrCorruptDelta, len(sec), expectedLen)
	}

	mapEnd := int(vectorsSubHeaderSize + mapBytes)
	if mapBytesAligned > mapBytes && !isAllZero(sec[mapEnd:int(afterMap)]) {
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
				if !isAllZero(dataSlice[dOff : dOff+dimInt]) {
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
	if !isAllZero(sec[16:32]) {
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

	afterTable, ok := checkedMulAdd64(shadowedDFSubHeaderSize, uint64(termCount), uint64(shadowedDFEntrySize))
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

// Close marks s closed, waits for any in-flight pinned readers to finish, and
// unmaps the backing region. Close is idempotent and concurrency-safe.
func (s *Segment) Close() error {
	if s == nil || s.region == nil {
		return nil
	}
	return s.region.Close()
}

// Closed reports whether s is nil or has been closed.
func (s *Segment) Closed() bool {
	return s == nil || s.region == nil || s.region.Closed()
}

// Header returns a copy of the validated VDELTA01 header.
func (s *Segment) Header() Header {
	if s == nil {
		return Header{}
	}
	return s.header
}

// BaseGen returns the base corpus generation recorded in the header.
func (s *Segment) BaseGen() uint64 {
	if s == nil {
		return 0
	}
	return s.header.BaseGen
}

// DeltaSeq returns the delta sequence number recorded in the header.
func (s *Segment) DeltaSeq() uint64 {
	if s == nil {
		return 0
	}
	return s.header.DeltaSeq
}

// SourceTag returns the logical source tag recorded in the header.
func (s *Segment) SourceTag() string {
	if s == nil {
		return ""
	}
	return s.sourceTag
}

// MinOrdinal returns the minimum global ordinal recorded in the header.
func (s *Segment) MinOrdinal() uint32 {
	if s == nil {
		return 0
	}
	return s.header.MinOrdinal
}

// DocCount returns the number of documents in Section 2.
func (s *Segment) DocCount() uint32 {
	if s == nil {
		return 0
	}
	return s.header.DocCount
}

// TombstoneCount returns the total number of tombstones in Section 1.
func (s *Segment) TombstoneCount() uint32 {
	if s == nil {
		return 0
	}
	return s.header.TombstoneCount
}

// ShadowedBaseCount returns the number of shadowed base ordinals in Section 1.
func (s *Segment) ShadowedBaseCount() uint32 {
	if s == nil {
		return 0
	}
	return s.shadowBaseCount
}

// TombstonedExternalIDCount returns the number of tombstoned external IDs in Section 1.
func (s *Segment) TombstonedExternalIDCount() uint32 {
	if s == nil {
		return 0
	}
	return s.extTombstoneCount
}

// TotalTokens returns the sum of TokenCount across all documents in Section 2.
func (s *Segment) TotalTokens() uint64 {
	if s == nil {
		return 0
	}
	return s.header.TotalTokens
}

// TermCount returns the number of unique terms in Section 3.
func (s *Segment) TermCount() uint32 {
	if s == nil {
		return 0
	}
	return s.termCount
}

// ShadowedTermDFCount returns the number of unique terms in Section 5.
func (s *Segment) ShadowedTermDFCount() uint32 {
	if s == nil {
		return 0
	}
	return s.shadowedDFCount
}

// VectorCount returns the number of vectors in Section 4.
func (s *Segment) VectorCount() uint32 {
	if s == nil {
		return 0
	}
	return s.header.VectorCount
}

// VectorBlockInfo returns Section 4's vector geometry and quantization header.
func (s *Segment) VectorBlockInfo() VectorBlockInfo {
	if s == nil {
		return VectorBlockInfo{}
	}
	return s.vecInfo
}

// VerifyIntegrity recomputes HeaderXXH64 and BodyXXH64 over the mapped file
// under the configured fault guard.
func (s *Segment) VerifyIntegrity() error {
	return s.runGuarded(func() error {
		gotHdr := computeHeaderXXH64(s.raw[:HeaderSize])
		if gotHdr != s.header.HeaderXXH64 {
			return fmt.Errorf("%w: %w: header xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptDelta, ErrChecksumMismatch, gotHdr, s.header.HeaderXXH64)
		}
		gotBody := computeBodyXXH64(s.raw[HeaderSize:])
		if gotBody != s.header.BodyXXH64 {
			return fmt.Errorf("%w: %w: body xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptDelta, ErrChecksumMismatch, gotBody, s.header.BodyXXH64)
		}
		return nil
	})
}

// WithFaultGuard pins s and executes fn under a region-scoped
// debug.SetPanicOnFault(true) guard, converting any memory fault strictly
// inside s's mapped range into ErrFault. Callers must not call Close
// synchronously inside fn.
func (s *Segment) WithFaultGuard(fn func() error) error {
	if s == nil || s.region == nil {
		return ErrClosed
	}
	if fn == nil {
		if s.region.Closed() {
			return ErrClosed
		}
		return nil
	}
	return mapStoreIOErr(storeio.WithPanicOnFaultRegion(s.region, fn))
}

func (s *Segment) runGuarded(fn func() error) error {
	if s == nil || s.region == nil {
		return ErrClosed
	}
	if s.panicOnFault {
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(s.region, fn))
	}
	if !s.region.Pin() {
		return ErrClosed
	}
	defer s.region.Unpin()
	return fn()
}

// IsShadowed reports whether baseOrdinal is shadowed in Section 1.
// Runs in O(1) with 0 allocs/op using the inline packed bitset (falling back to
// O(log N) 0-alloc binary search only for extreme sparse spans > 67M ordinals).
func (s *Segment) IsShadowed(baseOrdinal uint32) bool {
	if s == nil || s.region == nil || s.shadowBaseCount == 0 {
		return false
	}
	if !s.region.Pin() {
		return false
	}
	defer s.region.Unpin()
	return s.isShadowedPinned(baseOrdinal)
}

func (s *Segment) isShadowedPinned(baseOrdinal uint32) bool {
	if s.bitsetWordCount > 0 {
		w := baseOrdinal >> 6
		if w < s.bitsetBaseWord {
			return false
		}
		idx := w - s.bitsetBaseWord
		if idx >= s.bitsetWordCount {
			return false
		}
		off := int(idx) * 8
		word := binary.LittleEndian.Uint64(s.bitsetBytes[off : off+8])
		return (word & (uint64(1) << (baseOrdinal & 63))) != 0
	}
	// Sparse fallback: binary search on sorted uint32 ordinals.
	lo, hi := uint32(0), s.shadowBaseCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * 4
		v := binary.LittleEndian.Uint32(s.shadowOrdsBytes[off : off+4])
		if v < baseOrdinal {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= s.shadowBaseCount {
		return false
	}
	off := int(lo) * 4
	return binary.LittleEndian.Uint32(s.shadowOrdsBytes[off:off+4]) == baseOrdinal
}

// IsExternalIDShadowed reports whether extHash appears in Section 1's sorted
// TombstonedExternalIDs table. Zero allocations.
func (s *Segment) IsExternalIDShadowed(extHash uint64) bool {
	if s == nil || s.region == nil || s.extTombstoneCount == 0 {
		return false
	}
	if !s.region.Pin() {
		return false
	}
	defer s.region.Unpin()
	return s.isExternalIDShadowedPinned(extHash)
}

func (s *Segment) isExternalIDShadowedPinned(extHash uint64) bool {
	lo, hi := uint32(0), s.extTombstoneCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * 8
		v := binary.LittleEndian.Uint64(s.extTombBytes[off : off+8])
		if v < extHash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= s.extTombstoneCount {
		return false
	}
	off := int(lo) * 8
	return binary.LittleEndian.Uint64(s.extTombBytes[off:off+8]) == extHash
}

// ShadowedBaseOrdinalAt returns the idx-th sorted shadowed base ordinal. Zero allocations.
func (s *Segment) ShadowedBaseOrdinalAt(idx uint32) (uint32, bool) {
	if s == nil || s.region == nil || idx >= s.shadowBaseCount {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	off := int(idx) * 4
	return binary.LittleEndian.Uint32(s.shadowOrdsBytes[off : off+4]), true
}

// TombstonedExternalIDAt returns the idx-th sorted tombstoned external ID. Zero allocations.
func (s *Segment) TombstonedExternalIDAt(idx uint32) (uint64, bool) {
	if s == nil || s.region == nil || idx >= s.extTombstoneCount {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	off := int(idx) * 8
	return binary.LittleEndian.Uint64(s.extTombBytes[off : off+8]), true
}

// ForEachShadowedBaseOrdinal iterates all shadowed base ordinals in strictly
// increasing order until exhausted or fn returns false. Callers must not
// invoke Close synchronously inside fn (doing so deadlocks waiting for the
// active reader pin to drain). Zero allocations.
func (s *Segment) ForEachShadowedBaseOrdinal(fn func(baseOrd uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.shadowBaseCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.shadowBaseCount; i++ {
		off := int(i) * 4
		if !fn(binary.LittleEndian.Uint32(s.shadowOrdsBytes[off : off+4])) {
			return
		}
	}
}

// ForEachTombstonedExternalID iterates all tombstoned external IDs in strictly
// increasing order until exhausted or fn returns false. Callers must not
// invoke Close synchronously inside fn (doing so deadlocks waiting for the
// active reader pin to drain). Zero allocations.
func (s *Segment) ForEachTombstonedExternalID(fn func(extHash uint64) bool) {
	if fn == nil || s == nil || s.region == nil || s.extTombstoneCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.extTombstoneCount; i++ {
		off := int(i) * 8
		if !fn(binary.LittleEndian.Uint64(s.extTombBytes[off : off+8])) {
			return
		}
	}
}

// Doc returns the DeltaDoc record at localOrd in [0, DocCount()). Zero allocations.
func (s *Segment) Doc(localOrd uint32) (DeltaDoc, bool) {
	if s == nil || s.region == nil || localOrd >= s.header.DocCount {
		return DeltaDoc{}, false
	}
	if !s.region.Pin() {
		return DeltaDoc{}, false
	}
	defer s.region.Unpin()
	return s.docPinned(localOrd), true
}

func (s *Segment) docPinned(localOrd uint32) DeltaDoc {
	off := int(localOrd) * int(DeltaDocRecordSize)
	d, _ := decodeDeltaDocRaw(s.docTableBytes[off : off+int(DeltaDocRecordSize)])
	return d
}

// LookupExternalID binary-searches Section 2's ExternalID index and returns the
// matching dense localOrd. Zero allocations.
func (s *Segment) LookupExternalID(extHash uint64) (localOrd uint32, found bool) {
	if s == nil || s.region == nil || s.header.DocCount == 0 {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	return s.lookupExternalIDPinned(extHash)
}

func (s *Segment) lookupExternalIDPinned(extHash uint64) (uint32, bool) {
	n := s.header.DocCount
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(extIndexEntrySize)
		v := binary.LittleEndian.Uint64(s.extIndexBytes[off : off+8])
		if v < extHash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, false
	}
	off := int(lo) * int(extIndexEntrySize)
	if binary.LittleEndian.Uint64(s.extIndexBytes[off:off+8]) != extHash {
		return 0, false
	}
	return binary.LittleEndian.Uint32(s.extIndexBytes[off+8 : off+12]), true
}

// DocPayloadInto copies the opaque payload bytes of localOrd into dst (reusing
// dst's backing array with 0 allocs/op whenever cap(dst) >= PayloadLen) and
// returns the populated slice. Returns (nil, false) if s is closed or localOrd
// is out of bounds.
func (s *Segment) DocPayloadInto(localOrd uint32, dst []byte) ([]byte, bool) {
	if s == nil || s.region == nil || localOrd >= s.header.DocCount {
		return nil, false
	}
	if !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	return s.docPayloadIntoPinned(localOrd, dst), true
}

func (s *Segment) docPayloadIntoPinned(localOrd uint32, dst []byte) []byte {
	off := int(localOrd) * int(DeltaDocRecordSize)
	pLen := int(binary.LittleEndian.Uint32(s.docTableBytes[off+20 : off+24]))
	if pLen == 0 {
		return dst[:0]
	}
	pOff := int(binary.LittleEndian.Uint64(s.docTableBytes[off+24 : off+32]))
	var out []byte
	if cap(dst) >= pLen {
		out = dst[:pLen]
	} else {
		out = make([]byte, pLen)
	}
	copy(out, s.payloadBytes[pOff:pOff+pLen])
	return out
}

// DocPayloadSlice returns a zero-copy, read-only 3-index subslice (cap == len)
// of localOrd's opaque payload bytes. Valid only while s remains open. Zero allocations.
func (s *Segment) DocPayloadSlice(localOrd uint32) ([]byte, bool) {
	if s == nil || s.region == nil || localOrd >= s.header.DocCount {
		return nil, false
	}
	if !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	return s.docPayloadSlicePinned(localOrd), true
}

func (s *Segment) docPayloadSlicePinned(localOrd uint32) []byte {
	off := int(localOrd) * int(DeltaDocRecordSize)
	pLen := int(binary.LittleEndian.Uint32(s.docTableBytes[off+20 : off+24]))
	if pLen == 0 {
		return nil
	}
	pOff := int(binary.LittleEndian.Uint64(s.docTableBytes[off+24 : off+32]))
	pEnd := pOff + pLen
	return s.payloadBytes[pOff:pEnd:pEnd]
}

// TermDF returns the document frequency of term in this delta segment (0 if
// absent or closed). Runs in O(log TermCount) with 0 allocs/op.
func (s *Segment) TermDF(term string) uint32 {
	if s == nil || s.region == nil || s.termCount == 0 || term == "" {
		return 0
	}
	if !s.region.Pin() {
		return 0
	}
	defer s.region.Unpin()
	return s.termDFPinned(term)
}

func (s *Segment) findTermIdxPinned(term string) (uint32, bool) {
	n := s.termCount
	if n == 0 || term == "" {
		return 0, false
	}
	dict := s.termDictBytes
	blob := s.termBlobBytes
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(termDictEntrySize)
		tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
		if compareBytesString(blob[tOff:tOff+tLen], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, false
	}
	off := int(lo) * int(termDictEntrySize)
	tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
	if compareBytesString(blob[tOff:tOff+tLen], term) != 0 {
		return 0, false
	}
	return lo, true
}

func (s *Segment) findTermIdxPinnedBytes(term []byte) (uint32, bool) {
	n := s.termCount
	if n == 0 || len(term) == 0 {
		return 0, false
	}
	dict := s.termDictBytes
	blob := s.termBlobBytes
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(termDictEntrySize)
		tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
		if bytes.Compare(blob[tOff:tOff+tLen], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, false
	}
	off := int(lo) * int(termDictEntrySize)
	tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
	if !bytes.Equal(blob[tOff:tOff+tLen], term) {
		return 0, false
	}
	return lo, true
}

func (s *Segment) termDFPinned(term string) uint32 {
	idx, ok := s.findTermIdxPinned(term)
	if !ok {
		return 0
	}
	off := int(idx) * int(termDictEntrySize)
	return binary.LittleEndian.Uint32(s.termDictBytes[off+8 : off+12])
}

func (s *Segment) termDFPinnedBytes(term []byte) uint32 {
	idx, ok := s.findTermIdxPinnedBytes(term)
	if !ok {
		return 0
	}
	off := int(idx) * int(termDictEntrySize)
	return binary.LittleEndian.Uint32(s.termDictBytes[off+8 : off+12])
}

func (s *Segment) postingSlicePinned(term string) (raw []byte, df uint32, found bool) {
	idx, ok := s.findTermIdxPinned(term)
	if !ok {
		return nil, 0, false
	}
	return s.postingSliceByIdxPinned(idx)
}

func (s *Segment) postingSliceByIdxPinned(idx uint32) (raw []byte, df uint32, found bool) {
	off := int(idx) * int(termDictEntrySize)
	df = binary.LittleEndian.Uint32(s.termDictBytes[off+8 : off+12])
	pLen := int(binary.LittleEndian.Uint32(s.termDictBytes[off+12 : off+16]))
	pOff := int(binary.LittleEndian.Uint64(s.termDictBytes[off+16 : off+24]))
	pEnd := pOff + pLen
	return s.postBlobBytes[pOff:pEnd:pEnd], df, true
}

// TermEntry returns the idx-th sorted term (as a read-only 3-index subslice)
// and its DF in this delta segment. Zero allocations.
func (s *Segment) TermEntry(idx uint32) (term []byte, df uint32, ok bool) {
	if s == nil || s.region == nil || idx >= s.termCount {
		return nil, 0, false
	}
	if !s.region.Pin() {
		return nil, 0, false
	}
	defer s.region.Unpin()
	term, df = s.termEntryPinned(idx)
	return term, df, true
}

func (s *Segment) termEntryPinned(idx uint32) ([]byte, uint32) {
	off := int(idx) * int(termDictEntrySize)
	tOff := int(binary.LittleEndian.Uint32(s.termDictBytes[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(s.termDictBytes[off+4 : off+8]))
	df := binary.LittleEndian.Uint32(s.termDictBytes[off+8 : off+12])
	tEnd := tOff + tLen
	return s.termBlobBytes[tOff:tEnd:tEnd], df
}

// ForEachTerm iterates all terms in lexicographic order until exhausted or fn
// returns false. Callers must not retain the term slice after fn returns and
// must not invoke Close synchronously inside fn (deadlock hazard).
// Zero allocations.
func (s *Segment) ForEachTerm(fn func(term []byte, df uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.termCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.termCount; i++ {
		term, df := s.termEntryPinned(i)
		if !fn(term, df) {
			return
		}
	}
}

// ForEachPosting decodes and iterates all (localOrd, tf) postings for term in
// strictly increasing localOrd order until exhausted or fn returns false.
// Callers must not invoke Close synchronously inside fn (doing so deadlocks
// waiting for the active reader pin to drain). Zero allocations.
func (s *Segment) ForEachPosting(term string, fn func(localOrd uint32, tf uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.termCount == 0 || term == "" {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	raw, df, found := s.postingSlicePinned(term)
	if !found {
		return
	}
	pos := 0
	var prev uint32
	for i := uint32(0); i < df; i++ {
		if pos >= len(raw) {
			return
		}
		var deltaOrd uint64
		if b0 := raw[pos]; b0 < 0x80 {
			deltaOrd = uint64(b0)
			pos++
		} else {
			var n int
			deltaOrd, n = binary.Uvarint(raw[pos:])
			if n <= 0 {
				return
			}
			pos += n
		}
		var localOrd uint32
		if i == 0 {
			localOrd = uint32(deltaOrd)
		} else {
			localOrd = prev + 1 + uint32(deltaOrd)
		}
		prev = localOrd

		if pos >= len(raw) {
			return
		}
		var tfMinus1 uint64
		if b0 := raw[pos]; b0 < 0x80 {
			tfMinus1 = uint64(b0)
			pos++
		} else {
			var n int
			tfMinus1, n = binary.Uvarint(raw[pos:])
			if n <= 0 {
				return
			}
			pos += n
		}
		if !fn(localOrd, uint32(tfMinus1)+1) {
			return
		}
	}
}

// ForEachTermPosting iterates every (term, localOrd, tf) posting in Section 3
// in ascending (term, localOrd) order with O(terms + postings) time and zero
// binary searches. Callers must not retain term or invoke Close synchronously
// inside fn (deadlock hazard). Zero allocations.
func (s *Segment) ForEachTermPosting(fn func(term []byte, localOrd uint32, tf uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.termCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for idx := uint32(0); idx < s.termCount; idx++ {
		term, df := s.termEntryPinned(idx)
		raw, _, _ := s.postingSliceByIdxPinned(idx)
		pos := 0
		var prev uint32
		for i := uint32(0); i < df; i++ {
			if pos >= len(raw) {
				break
			}
			var deltaOrd uint64
			if b0 := raw[pos]; b0 < 0x80 {
				deltaOrd = uint64(b0)
				pos++
			} else {
				var n int
				deltaOrd, n = binary.Uvarint(raw[pos:])
				if n <= 0 {
					break
				}
				pos += n
			}
			var localOrd uint32
			if i == 0 {
				localOrd = uint32(deltaOrd)
			} else {
				localOrd = prev + 1 + uint32(deltaOrd)
			}
			prev = localOrd

			if pos >= len(raw) {
				break
			}
			var tfMinus1 uint64
			if b0 := raw[pos]; b0 < 0x80 {
				tfMinus1 = uint64(b0)
				pos++
			} else {
				var n int
				tfMinus1, n = binary.Uvarint(raw[pos:])
				if n <= 0 {
					break
				}
				pos += n
			}
			if !fn(term, localOrd, uint32(tfMinus1)+1) {
				return
			}
		}
	}
}

// VectorOwnerLocalOrd returns the localOrd in Section 2 that owns vector vecIdx.
// Zero allocations.
func (s *Segment) VectorOwnerLocalOrd(vecIdx uint32) (uint32, bool) {
	if s == nil || s.region == nil || vecIdx >= s.vecInfo.VectorCount {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	off := int(vecIdx) * 4
	return binary.LittleEndian.Uint32(s.vecToLocalRaw[off : off+4]), true
}

// VectorRawBytes returns a zero-copy 3-index read-only subslice of the raw
// encoded vector bytes at vecIdx (VectorDim*4 bytes for QuantFloat32, or
// VectorDim bytes for QuantSQ8). Valid only while s remains open. Zero allocations.
func (s *Segment) VectorRawBytes(vecIdx uint32) ([]byte, bool) {
	if s == nil || s.region == nil || vecIdx >= s.vecInfo.VectorCount {
		return nil, false
	}
	if !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	stride := int(s.vecInfo.StrideBytes)
	off := int(vecIdx) * stride
	end := off + stride
	return s.vecDataRaw[off:end:end], true
}

// VectorSQ8 returns the zero-copy 3-index unsigned 8-bit quantized code slice
// and per-vector affine parameters (minVal, scale) for vecIdx in a QuantSQ8
// block. Reconstructs coordinates identically across architectures as
// float32(float64(minVal) + float64(scale)*float64(codes[j])).
// Valid only while s remains open. Zero allocations.
func (s *Segment) VectorSQ8(vecIdx uint32) (codes []uint8, minVal, scale float32, ok bool) {
	if s == nil || s.region == nil || !s.region.Pin() {
		return nil, 0, 0, false
	}
	defer s.region.Unpin()
	return s.vectorSQ8Pinned(vecIdx)
}

func (s *Segment) vectorSQ8Pinned(vecIdx uint32) (codes []uint8, minVal, scale float32, ok bool) {
	if s.vecInfo.QuantKind != QuantSQ8 || vecIdx >= s.vecInfo.VectorCount {
		return nil, 0, 0, false
	}
	mOff := int(vecIdx) * int(sq8MetaEntrySize)
	minVal = math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff : mOff+4]))
	scale = math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff+4 : mOff+8]))
	stride := int(s.vecInfo.StrideBytes)
	dOff := int(vecIdx) * stride
	dEnd := dOff + stride
	return s.vecDataRaw[dOff:dEnd:dEnd], minVal, scale, true
}

// VectorFloat32Into decodes (for QuantFloat32) or dequantizes (for QuantSQ8)
// vector vecIdx into dst, reusing dst's backing array with 0 allocs/op whenever
// cap(dst) >= VectorDim.
func (s *Segment) VectorFloat32Into(vecIdx uint32, dst []float32) ([]float32, bool) {
	if s == nil || s.region == nil || !s.region.Pin() {
		return nil, false
	}
	defer s.region.Unpin()
	return s.vectorFloat32IntoPinned(vecIdx, dst)
}

func (s *Segment) vectorFloat32IntoPinned(vecIdx uint32, dst []float32) ([]float32, bool) {
	if vecIdx >= s.vecInfo.VectorCount {
		return nil, false
	}
	dim := int(s.vecInfo.VectorDim)
	var out []float32
	if cap(dst) >= dim {
		out = dst[:dim]
	} else {
		out = make([]float32, dim)
	}

	switch s.vecInfo.QuantKind {
	case QuantFloat32:
		off := int(vecIdx) * int(s.vecInfo.StrideBytes)
		raw := s.vecDataRaw[off : off+dim*4]
		for i := 0; i < dim; i++ {
			out[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4 : i*4+4]))
		}
		return out, true
	case QuantSQ8:
		mOff := int(vecIdx) * int(sq8MetaEntrySize)
		min64 := float64(math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff : mOff+4])))
		scale64 := float64(math.Float32frombits(binary.LittleEndian.Uint32(s.vecSQ8MetaRaw[mOff+4 : mOff+8])))
		dOff := int(vecIdx) * dim
		codes := s.vecDataRaw[dOff : dOff+dim]
		for i := 0; i < dim; i++ {
			out[i] = float32(min64 + scale64*float64(codes[i]))
		}
		return out, true
	default:
		return nil, false
	}
}

// ShadowedTermDF returns the shadowed base document frequency recorded for term
// in Section 5 (0 if absent or closed). Runs in O(log ShadowedTermDFCount) with
// 0 allocs/op.
func (s *Segment) ShadowedTermDF(term string) uint32 {
	if s == nil || s.region == nil || s.shadowedDFCount == 0 || term == "" {
		return 0
	}
	if !s.region.Pin() {
		return 0
	}
	defer s.region.Unpin()
	return s.shadowedTermDFPinned(term)
}

func (s *Segment) shadowedTermDFPinnedBytes(term []byte) uint32 {
	n := s.shadowedDFCount
	if n == 0 || len(term) == 0 {
		return 0
	}
	tbl := s.shadowedDFTable
	blob := s.shadowedDFTerms
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(shadowedDFEntrySize)
		tOff := int(binary.LittleEndian.Uint32(tbl[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(tbl[off+4 : off+8]))
		if bytes.Compare(blob[tOff:tOff+tLen], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0
	}
	off := int(lo) * int(shadowedDFEntrySize)
	tOff := int(binary.LittleEndian.Uint32(tbl[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(tbl[off+4 : off+8]))
	if !bytes.Equal(blob[tOff:tOff+tLen], term) {
		return 0
	}
	return binary.LittleEndian.Uint32(tbl[off+8 : off+12])
}

func (s *Segment) shadowedTermDFPinned(term string) uint32 {
	n := s.shadowedDFCount
	if n == 0 || term == "" {
		return 0
	}
	tbl := s.shadowedDFTable
	blob := s.shadowedDFTerms
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(shadowedDFEntrySize)
		tOff := int(binary.LittleEndian.Uint32(tbl[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(tbl[off+4 : off+8]))
		if compareBytesString(blob[tOff:tOff+tLen], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0
	}
	off := int(lo) * int(shadowedDFEntrySize)
	tOff := int(binary.LittleEndian.Uint32(tbl[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(tbl[off+4 : off+8]))
	if compareBytesString(blob[tOff:tOff+tLen], term) != 0 {
		return 0
	}
	return binary.LittleEndian.Uint32(tbl[off+8 : off+12])
}

// ShadowedTermDFEntry returns the idx-th sorted entry in Section 5. Zero allocations.
func (s *Segment) ShadowedTermDFEntry(idx uint32) (term []byte, shadowedDF uint32, ok bool) {
	if s == nil || s.region == nil || idx >= s.shadowedDFCount {
		return nil, 0, false
	}
	if !s.region.Pin() {
		return nil, 0, false
	}
	defer s.region.Unpin()
	off := int(idx) * int(shadowedDFEntrySize)
	tOff := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off+4 : off+8]))
	df := binary.LittleEndian.Uint32(s.shadowedDFTable[off+8 : off+12])
	tEnd := tOff + tLen
	return s.shadowedDFTerms[tOff:tEnd:tEnd], df, true
}

// ForEachShadowedTermDF iterates all Section 5 entries in lexicographic order
// until exhausted or fn returns false. Callers must not invoke Close
// synchronously inside fn (doing so deadlocks waiting for the active reader
// pin to drain). Zero allocations.
func (s *Segment) ForEachShadowedTermDF(fn func(term []byte, shadowedDF uint32) bool) {
	if fn == nil || s == nil || s.region == nil || s.shadowedDFCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	for i := uint32(0); i < s.shadowedDFCount; i++ {
		off := int(i) * int(shadowedDFEntrySize)
		tOff := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(s.shadowedDFTable[off+4 : off+8]))
		df := binary.LittleEndian.Uint32(s.shadowedDFTable[off+8 : off+12])
		tEnd := tOff + tLen
		if !fn(s.shadowedDFTerms[tOff:tEnd:tEnd], df) {
			return
		}
	}
}

func mapStoreIOErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrFault) || errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrTooLarge) || errors.Is(err, ErrCorruptDelta) {
		return err
	}
	switch {
	case errors.Is(err, storeio.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	case errors.Is(err, storeio.ErrSealedClosed):
		return fmt.Errorf("%w: %w", ErrClosed, err)
	case errors.Is(err, storeio.ErrMappedFault):
		return fmt.Errorf("%w: %w", ErrFault, err)
	case errors.Is(err, storeio.ErrSealedCorrupt):
		return fmt.Errorf("%w: %w", ErrCorruptDelta, err)
	default:
		return err
	}
}
