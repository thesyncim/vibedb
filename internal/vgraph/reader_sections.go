package vgraph

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"slices"
)

func isAllZero(b []byte) bool {
	i := 0
	n := len(b)
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

func parseAndValidate(data []byte, unmap func() error, f *os.File, mapped bool) (*Reader, error) {
	if uint64(len(data)) < FileAlign || uint64(len(data))%FileAlign != 0 {
		return nil, fmt.Errorf("%w: file size %d must be non-zero multiple of %d", ErrCorrupt, len(data), FileAlign)
	}
	if string(data[0:8]) != Magic {
		return nil, ErrBadMagic
	}

	hdr := decodeHeader(data[:HeaderSize])
	var (
		hasPayloads bool
		payHdr      PayloadHeader
	)
	switch hdr.Version {
	case FormatVersion:
		if hdr.HeaderFlags != 0 || hdr.Reserved0 != 0 || hdr.Reserved1 != ([12]byte{}) {
			return nil, fmt.Errorf("%w: non-zero reserved header fields", ErrCorrupt)
		}
	case FormatVersion2:
		if hdr.HeaderFlags != HeaderFlagEdgePayloads || hdr.Reserved0 != 0 || hdr.Reserved1 != ([12]byte{}) {
			return nil, fmt.Errorf("%w: invalid v2 header flags or reserved fields", ErrCorrupt)
		}
		hasPayloads = true
	default:
		return nil, fmt.Errorf("%w: version %d", ErrUnsupportedVersion, hdr.Version)
	}

	gotHdrCRC := crc32.Checksum(data[:headerCRC32COff], crc32cTable)
	if gotHdrCRC != hdr.HeaderCRC32C {
		return nil, fmt.Errorf("%w: header CRC32C got=0x%08x want=0x%08x",
			ErrChecksumMismatch, gotHdrCRC, hdr.HeaderCRC32C)
	}

	if hasPayloads {
		payBuf := data[HeaderSize : HeaderSize+PayloadHeaderSize]
		payHdr = decodePayloadHeader(payBuf)
		gotPayCRC := crc32.Checksum(payBuf[:payloadHeaderCRC32COff], crc32cTable)
		if gotPayCRC != payHdr.PayloadHeaderCRC32C {
			return nil, fmt.Errorf("%w: payload header CRC32C got=0x%08x want=0x%08x",
				ErrChecksumMismatch, gotPayCRC, payHdr.PayloadHeaderCRC32C)
		}
		if payHdr.Flags != 0 || payHdr.Reserved0 != 0 || payHdr.Reserved1 != ([76]byte{}) {
			return nil, fmt.Errorf("%w: non-zero reserved payload header fields", ErrCorrupt)
		}
		hasNonZeroWidth := false
		for et, w := range payHdr.Widths {
			if w > MaxEdgePayloadWidth {
				return nil, fmt.Errorf("%w: edge type %d payload width %d > %d",
					ErrCorrupt, et, w, MaxEdgePayloadWidth)
			}
			if w > 0 {
				hasNonZeroWidth = true
			}
		}
		if !hasNonZeroWidth {
			return nil, fmt.Errorf("%w: v2 image has all-zero payload width table (must encode as v1)", ErrCorrupt)
		}
		if !isAllZero(data[HeaderSize+PayloadHeaderSize : FileAlign]) {
			return nil, fmt.Errorf("%w: non-zero header padding bytes in [%d, %d)",
				ErrCorrupt, HeaderSize+PayloadHeaderSize, FileAlign)
		}
	} else {
		// Authenticate header tail padding [HeaderSize, FileAlign) as strictly zero.
		if !isAllZero(data[HeaderSize:FileAlign]) {
			return nil, fmt.Errorf("%w: non-zero header padding bytes in [%d, %d)", ErrCorrupt, HeaderSize, FileAlign)
		}
	}

	fileSize := uint64(len(data))
	if hdr.FileSize != fileSize {
		return nil, fmt.Errorf("%w: header file_size=%d actual=%d", ErrCorrupt, hdr.FileSize, fileSize)
	}
	if hdr.NodeCount == InvalidNodeID || hdr.SpanCount == InvalidSpanID {
		return nil, fmt.Errorf("%w: reserved sentinel count", ErrCorrupt)
	}
	if hdr.OutEdgeCount != hdr.InEdgeCount {
		return nil, fmt.Errorf("%w: out_edge_count=%d != in_edge_count=%d",
			ErrCorrupt, hdr.OutEdgeCount, hdr.InEdgeCount)
	}
	if hdr.HashCap != 0 && (hdr.HashCap&(hdr.HashCap-1)) != 0 {
		return nil, fmt.Errorf("%w: hash_cap=%d must be power of two", ErrCorrupt, hdr.HashCap)
	}
	if hdr.NodeCount == 0 && (hdr.OutEdgeCount != 0 || hdr.HyperCount != 0 || hdr.HashCap != 0) {
		return nil, fmt.Errorf("%w: empty graph with non-zero edges/hypers/hash", ErrCorrupt)
	}

	// Validate strictly contiguous 64 KB-aligned regions partitioning [FileAlign, FileSize).
	if err := validateRegion(hdr.RandomRegionOff, hdr.RandomRegionLen, fileSize); err != nil {
		return nil, err
	}
	if err := validateRegion(hdr.SeqRegionOff, hdr.SeqRegionLen, fileSize); err != nil {
		return nil, err
	}
	switch {
	case hdr.RandomRegionLen == 0 && hdr.SeqRegionLen == 0:
		if fileSize != FileAlign {
			return nil, fmt.Errorf("%w: empty regions but file_size=%d != %d", ErrCorrupt, fileSize, FileAlign)
		}
	case hdr.RandomRegionLen > 0 && hdr.SeqRegionLen == 0:
		if hdr.RandomRegionOff != FileAlign || hdr.RandomRegionOff+hdr.RandomRegionLen != fileSize {
			return nil, fmt.Errorf("%w: random region [%d,+%d) not contiguous with [%d,%d)",
				ErrCorrupt, hdr.RandomRegionOff, hdr.RandomRegionLen, FileAlign, fileSize)
		}
	case hdr.RandomRegionLen == 0 && hdr.SeqRegionLen > 0:
		if hdr.SeqRegionOff != FileAlign || hdr.SeqRegionOff+hdr.SeqRegionLen != fileSize {
			return nil, fmt.Errorf("%w: seq region [%d,+%d) not contiguous with [%d,%d)",
				ErrCorrupt, hdr.SeqRegionOff, hdr.SeqRegionLen, FileAlign, fileSize)
		}
	default:
		if hdr.RandomRegionOff != FileAlign ||
			hdr.SeqRegionOff != hdr.RandomRegionOff+hdr.RandomRegionLen ||
			hdr.SeqRegionOff+hdr.SeqRegionLen != fileSize {
			return nil, fmt.Errorf("%w: regions not strictly contiguous across [%d,%d)",
				ErrCorrupt, FileAlign, fileSize)
		}
	}

	// Validate expected section lengths, region containment, non-overlap, checksums,
	// and zero-fill of every inter-section and region-tail gap.
	var expected [SectionCount]uint64
	nodeCount := uint64(hdr.NodeCount)
	expected[SecHashTable] = uint64(hdr.HashCap) * 16
	expected[SecKinds] = nodeCount * 2
	expected[SecScopeMasks] = nodeCount * 4
	expected[SecFromDays] = nodeCount * 4
	expected[SecToDays] = nodeCount * 4
	expected[SecFlags] = nodeCount * 4
	expected[SecKeyHashes] = nodeCount * 8
	expected[SecTreeLinks] = nodeCount * 16
	if nodeCount > 0 {
		expected[SecOutOffsets] = (nodeCount + 1) * 8
		expected[SecInOffsets] = (nodeCount + 1) * 8
	}
	var ok bool
	if expected[SecOutEdges], ok = mulUint64(hdr.OutEdgeCount, 16); !ok {
		return nil, ErrCorrupt
	}
	if expected[SecInEdges], ok = mulUint64(hdr.InEdgeCount, 16); !ok {
		return nil, ErrCorrupt
	}
	expected[SecSpans] = uint64(hdr.SpanCount) * 16
	if hdr.HyperCount > 0 {
		expected[SecHyperOffsets] = (nodeCount + 1) * 8
		expected[SecHyperTuples] = uint64(hdr.HyperCount) * 24
	}
	expected[SecDocSpans] = uint64(hdr.DocSpanCount) * 4

	if hdr.Sections[SecColdBlob].Length > 0 {
		if nodeCount == 0 {
			return nil, fmt.Errorf("%w: cold blob present with zero nodes", ErrCorrupt)
		}
		expected[SecColdOffsets] = (nodeCount + 1) * 8
		expected[SecColdBlob] = hdr.Sections[SecColdBlob].Length
	} else {
		expected[SecColdOffsets] = 0
		expected[SecColdBlob] = 0
	}

	var placed [SectionCount + PayloadSectionCount]sectionSpanInterval
	placedCount := 0

	for i := range SectionCount {
		inRandom := i <= SecTreeLinks
		iv, has, err := validateSectionDesc(data, fileSize, hdr.Sections[i], expected[i], i, "section",
			inRandom, hdr.RandomRegionOff, hdr.RandomRegionLen, hdr.SeqRegionOff, hdr.SeqRegionLen)
		if err != nil {
			return nil, err
		}
		if has {
			placed[placedCount] = iv
			placedCount++
		}
	}

	if hasPayloads {
		if err := checkPayloadLayoutLimits(
			hdr.OutEdgeCount,
			payHdr.PayloadEdgeCount,
			payHdr.Sections[PayloadSecBlob].Length,
			uint64(math.MaxInt),
		); err != nil {
			return nil, err
		}
		var expectedPayload [PayloadSectionCount]uint64
		if payHdr.PayloadEdgeCount > 0 {
			rb := rankBlockCount(hdr.OutEdgeCount)
			expectedPayload[PayloadSecOutRank] = rb * 16
			expectedPayload[PayloadSecInRank] = rb * 16
			expectedPayload[PayloadSecOffsets] = (payHdr.PayloadEdgeCount + 1) * 8
			expectedPayload[PayloadSecInMap] = payHdr.PayloadEdgeCount * 4
			expectedPayload[PayloadSecBlob] = payHdr.Sections[PayloadSecBlob].Length
		}
		for i := range PayloadSectionCount {
			iv, has, err := validateSectionDesc(data, fileSize, payHdr.Sections[i], expectedPayload[i], i, "payload section",
				false, hdr.RandomRegionOff, hdr.RandomRegionLen, hdr.SeqRegionOff, hdr.SeqRegionLen)
			if err != nil {
				return nil, err
			}
			if has {
				placed[placedCount] = iv
				placedCount++
			}
		}
	}

	// Sort placed sections by offset, verify strict non-overlap, and assert every
	// byte outside declared sections in [FileAlign, FileSize) is zero.
	activePlaced := placed[:placedCount]
	slices.SortFunc(activePlaced, func(a, b sectionSpanInterval) int {
		if a.start < b.start {
			return -1
		}
		if a.start > b.start {
			return 1
		}
		return 0
	})
	cursor := FileAlign
	for _, iv := range activePlaced {
		if iv.start < cursor {
			return nil, fmt.Errorf("%w: overlapping sections at offset %d", ErrCorrupt, iv.start)
		}
		if iv.start > cursor && !isAllZero(data[cursor:iv.start]) {
			return nil, fmt.Errorf("%w: non-zero padding in [%d, %d)", ErrCorrupt, cursor, iv.start)
		}
		cursor = iv.end
	}
	if cursor < fileSize && !isAllZero(data[cursor:fileSize]) {
		return nil, fmt.Errorf("%w: non-zero tail padding in [%d, %d)", ErrCorrupt, cursor, fileSize)
	}

	r := &Reader{
		header:           hdr,
		raw:              data[:len(data):len(data)],
		unmap:            unmap,
		file:             f,
		mapped:           mapped,
		payloadHeader:    payHdr,
		hasPayloads:      hasPayloads,
		payloadWidths:    payHdr.Widths,
		payloadEdgeCount: payHdr.PayloadEdgeCount,
	}

	if err := r.bindSections(); err != nil {
		return nil, err
	}
	if err := r.validateStructure(); err != nil {
		return nil, err
	}

	// Apply random-access madvise hints AFTER sequential checksum & structural
	// validation completes so cold open preserves full OS sequential readahead.
	// CSR adjacency stays at OS default (no MADV_SEQUENTIAL) to avoid thrashing
	// random multi-hop graph probes.
	if mapped {
		adviseRegion(data, hdr.RandomRegionOff, hdr.RandomRegionLen, true)
	}
	return r, nil
}

type sectionSpanInterval struct {
	start uint64
	end   uint64
}

func validateSectionDesc(
	data []byte,
	fileSize uint64,
	s SectionDesc,
	wantLen uint64,
	idx int,
	label string,
	inRandom bool,
	randOff, randLen, seqOff, seqLen uint64,
) (sectionSpanInterval, bool, error) {
	if s.Flags != 0 {
		return sectionSpanInterval{}, false, fmt.Errorf("%w: %s %d has non-zero flags", ErrCorrupt, label, idx)
	}
	if s.Length != wantLen {
		return sectionSpanInterval{}, false, fmt.Errorf("%w: %s %d length=%d want=%d", ErrCorrupt, label, idx, s.Length, wantLen)
	}
	if s.Length == 0 {
		if s.Offset != 0 || s.CRC32C != 0 || s.XXH64 != 0 {
			return sectionSpanInterval{}, false, fmt.Errorf("%w: empty %s %d has non-zero metadata", ErrCorrupt, label, idx)
		}
		return sectionSpanInterval{}, false, nil
	}
	if s.Offset < FileAlign || s.Offset%ArrayAlign != 0 {
		return sectionSpanInterval{}, false, fmt.Errorf("%w: %s %d offset=%d misaligned", ErrBadAlignment, label, idx, s.Offset)
	}
	if s.Offset > fileSize || s.Length > fileSize-s.Offset {
		return sectionSpanInterval{}, false, fmt.Errorf("%w: %s %d out of bounds", ErrCorrupt, label, idx)
	}
	if inRandom {
		if randLen == 0 || s.Offset < randOff || s.Offset+s.Length > randOff+randLen {
			return sectionSpanInterval{}, false, fmt.Errorf("%w: %s %d outside random region", ErrCorrupt, label, idx)
		}
	} else if seqLen == 0 || s.Offset < seqOff || s.Offset+s.Length > seqOff+seqLen {
		return sectionSpanInterval{}, false, fmt.Errorf("%w: %s %d outside sequential region", ErrCorrupt, label, idx)
	}
	secBytes := data[s.Offset : s.Offset+s.Length : s.Offset+s.Length]
	gotCRC, gotXXH := sectionChecksums(secBytes)
	if gotCRC != s.CRC32C || gotXXH != s.XXH64 {
		return sectionSpanInterval{}, false, fmt.Errorf("%w: %s %d checksum mismatch", ErrChecksumMismatch, label, idx)
	}
	return sectionSpanInterval{start: s.Offset, end: s.Offset + s.Length}, true, nil
}

func validateRegion(off, length, fileSize uint64) error {
	if length == 0 {
		if off != 0 {
			return fmt.Errorf("%w: zero-length region has non-zero offset %d", ErrCorrupt, off)
		}
		return nil
	}
	if off < FileAlign || off%FileAlign != 0 || length%FileAlign != 0 {
		return fmt.Errorf("%w: region [%d,+%d) not 64KB aligned", ErrBadAlignment, off, length)
	}
	if off > fileSize || length > fileSize-off {
		return fmt.Errorf("%w: region [%d,+%d) exceeds file size %d", ErrCorrupt, off, length, fileSize)
	}
	return nil
}

func (r *Reader) sectionBytes(idx int) []byte {
	s := r.header.Sections[idx]
	if s.Length == 0 {
		return nil
	}
	return r.raw[s.Offset : s.Offset+s.Length : s.Offset+s.Length]
}

func (r *Reader) payloadSectionBytes(idx int) []byte {
	s := r.payloadHeader.Sections[idx]
	if s.Length == 0 {
		return nil
	}
	return r.raw[s.Offset : s.Offset+s.Length : s.Offset+s.Length]
}

func (r *Reader) bindSections() error {
	zeroCopy := hostLittleEndian && bytesAligned(r.raw, uintptr(ArrayAlign))

	if r.header.OutEdgeCount > uint64(math.MaxInt) {
		return ErrTooLarge
	}
	var rankBlocks uint64
	if r.hasPayloads && r.payloadEdgeCount > 0 {
		rankBlocks = rankBlockCount(r.header.OutEdgeCount)
		if rankBlocks > uint64(math.MaxInt) || r.payloadEdgeCount >= uint64(math.MaxInt) {
			return ErrTooLarge
		}
	}

	n := int(r.header.NodeCount)
	var err error

	if zeroCopy {
		if r.hashTable, err = unsafeSlice3[HashSlot](r.sectionBytes(SecHashTable), int(r.header.HashCap)); err != nil {
			return err
		}
		if r.kinds, err = unsafeSlice3[uint16](r.sectionBytes(SecKinds), n); err != nil {
			return err
		}
		if r.scopeMasks, err = unsafeSlice3[uint32](r.sectionBytes(SecScopeMasks), n); err != nil {
			return err
		}
		if r.fromDays, err = unsafeSlice3[int32](r.sectionBytes(SecFromDays), n); err != nil {
			return err
		}
		if r.toDays, err = unsafeSlice3[int32](r.sectionBytes(SecToDays), n); err != nil {
			return err
		}
		if r.flags, err = unsafeSlice3[uint32](r.sectionBytes(SecFlags), n); err != nil {
			return err
		}
		if r.keyHashes, err = unsafeSlice3[uint64](r.sectionBytes(SecKeyHashes), n); err != nil {
			return err
		}
		if r.treeLinks, err = unsafeSlice3[TreeLink](r.sectionBytes(SecTreeLinks), n); err != nil {
			return err
		}
		if n > 0 {
			if r.outOffsets, err = unsafeSlice3[uint64](r.sectionBytes(SecOutOffsets), n+1); err != nil {
				return err
			}
			if r.inOffsets, err = unsafeSlice3[uint64](r.sectionBytes(SecInOffsets), n+1); err != nil {
				return err
			}
		}
		if r.outEdges, err = unsafeSlice3[CSREdge](r.sectionBytes(SecOutEdges), int(r.header.OutEdgeCount)); err != nil {
			return err
		}
		if r.inEdges, err = unsafeSlice3[CSREdge](r.sectionBytes(SecInEdges), int(r.header.InEdgeCount)); err != nil {
			return err
		}
		if r.spans, err = unsafeSlice3[ProvenanceSpan](r.sectionBytes(SecSpans), int(r.header.SpanCount)); err != nil {
			return err
		}
		if r.header.HyperCount > 0 {
			if r.hyperOffsets, err = unsafeSlice3[uint64](r.sectionBytes(SecHyperOffsets), n+1); err != nil {
				return err
			}
			if r.hyperTuples, err = unsafeSlice3[HyperTuple](r.sectionBytes(SecHyperTuples), int(r.header.HyperCount)); err != nil {
				return err
			}
		}
		if r.docSpans, err = unsafeSlice3[uint32](r.sectionBytes(SecDocSpans), int(r.header.DocSpanCount)); err != nil {
			return err
		}
		if r.header.Sections[SecColdBlob].Length > 0 {
			if r.coldOffsets, err = unsafeSlice3[uint64](r.sectionBytes(SecColdOffsets), n+1); err != nil {
				return err
			}
			r.coldBlob = r.sectionBytes(SecColdBlob)
		}
		if r.hasPayloads && r.payloadEdgeCount > 0 {
			rb := int(rankBlocks)
			pc := int(r.payloadEdgeCount)
			if r.outPayloadRank, err = unsafeSlice3[PayloadRankBlock](r.payloadSectionBytes(PayloadSecOutRank), rb); err != nil {
				return err
			}
			if r.inPayloadRank, err = unsafeSlice3[PayloadRankBlock](r.payloadSectionBytes(PayloadSecInRank), rb); err != nil {
				return err
			}
			if r.payloadOffsets, err = unsafeSlice3[uint64](r.payloadSectionBytes(PayloadSecOffsets), pc+1); err != nil {
				return err
			}
			if r.inPayloadMap, err = unsafeSlice3[uint32](r.payloadSectionBytes(PayloadSecInMap), pc); err != nil {
				return err
			}
			r.payloadBlob = r.payloadSectionBytes(PayloadSecBlob)
		}
	} else {
		r.decodeSectionsPortable()
	}

	if len(r.hashTable) > 0 {
		r.hashMask = uint64(len(r.hashTable) - 1)
	}
	return nil
}

func (r *Reader) decodeSectionsPortable() {
	n := int(r.header.NodeCount)
	if hc := int(r.header.HashCap); hc > 0 {
		src := r.sectionBytes(SecHashTable)
		out := make([]HashSlot, hc)
		for i := range hc {
			o := i * 16
			out[i] = HashSlot{
				KeyHash: binary.LittleEndian.Uint64(src[o : o+8]),
				NodeID:  binary.LittleEndian.Uint32(src[o+8 : o+12]),
				Pad:     binary.LittleEndian.Uint32(src[o+12 : o+16]),
			}
		}
		r.hashTable = out[:hc:hc]
	}
	if n > 0 {
		r.kinds = decodeUint16Slice(r.sectionBytes(SecKinds), n)
		r.scopeMasks = decodeUint32Slice(r.sectionBytes(SecScopeMasks), n)
		r.fromDays = decodeInt32Slice(r.sectionBytes(SecFromDays), n)
		r.toDays = decodeInt32Slice(r.sectionBytes(SecToDays), n)
		r.flags = decodeUint32Slice(r.sectionBytes(SecFlags), n)
		r.keyHashes = decodeUint64Slice(r.sectionBytes(SecKeyHashes), n)

		tSrc := r.sectionBytes(SecTreeLinks)
		tl := make([]TreeLink, n)
		for i := range n {
			o := i * 16
			tl[i] = TreeLink{
				Parent:       binary.LittleEndian.Uint32(tSrc[o : o+4]),
				SubtreeEnd:   binary.LittleEndian.Uint32(tSrc[o+4 : o+8]),
				DocSpanStart: binary.LittleEndian.Uint32(tSrc[o+8 : o+12]),
				DocSpanCount: binary.LittleEndian.Uint32(tSrc[o+12 : o+16]),
			}
		}
		r.treeLinks = tl[:n:n]

		r.outOffsets = decodeUint64Slice(r.sectionBytes(SecOutOffsets), n+1)
		r.inOffsets = decodeUint64Slice(r.sectionBytes(SecInOffsets), n+1)
	}
	if ec := int(r.header.OutEdgeCount); ec > 0 {
		r.outEdges = decodeCSREdges(r.sectionBytes(SecOutEdges), ec)
		r.inEdges = decodeCSREdges(r.sectionBytes(SecInEdges), ec)
	}
	if sc := int(r.header.SpanCount); sc > 0 {
		src := r.sectionBytes(SecSpans)
		sp := make([]ProvenanceSpan, sc)
		for i := range sc {
			o := i * 16
			sp[i] = ProvenanceSpan{
				DocOrd:    binary.LittleEndian.Uint32(src[o : o+4]),
				StartByte: binary.LittleEndian.Uint32(src[o+4 : o+8]),
				EndByte:   binary.LittleEndian.Uint32(src[o+8 : o+12]),
				Flags:     binary.LittleEndian.Uint32(src[o+12 : o+16]),
			}
		}
		r.spans = sp[:sc:sc]
	}
	if hc := int(r.header.HyperCount); hc > 0 {
		r.hyperOffsets = decodeUint64Slice(r.sectionBytes(SecHyperOffsets), n+1)
		src := r.sectionBytes(SecHyperTuples)
		ht := make([]HyperTuple, hc)
		for i := range hc {
			o := i * 24
			ht[i] = HyperTuple{
				Context: binary.LittleEndian.Uint32(src[o : o+4]),
				Subject: binary.LittleEndian.Uint32(src[o+4 : o+8]),
				Object:  binary.LittleEndian.Uint32(src[o+8 : o+12]),
				Span:    binary.LittleEndian.Uint32(src[o+12 : o+16]),
				FromDay: int32(binary.LittleEndian.Uint32(src[o+16 : o+20])),
				Type:    src[o+20],
				Role:    src[o+21],
				Flags:   binary.LittleEndian.Uint16(src[o+22 : o+24]),
			}
		}
		r.hyperTuples = ht[:hc:hc]
	}
	if dc := int(r.header.DocSpanCount); dc > 0 {
		r.docSpans = decodeUint32Slice(r.sectionBytes(SecDocSpans), dc)
	}
	if r.header.Sections[SecColdBlob].Length > 0 {
		r.coldOffsets = decodeUint64Slice(r.sectionBytes(SecColdOffsets), n+1)
		r.coldBlob = r.sectionBytes(SecColdBlob)
	}
	if r.hasPayloads && r.payloadEdgeCount > 0 {
		rb := int(rankBlockCount(r.header.OutEdgeCount))
		pc := int(r.payloadEdgeCount)
		r.outPayloadRank = decodePayloadRankBlocks(r.payloadSectionBytes(PayloadSecOutRank), rb)
		r.inPayloadRank = decodePayloadRankBlocks(r.payloadSectionBytes(PayloadSecInRank), rb)
		r.payloadOffsets = decodeUint64Slice(r.payloadSectionBytes(PayloadSecOffsets), pc+1)
		r.inPayloadMap = decodeUint32Slice(r.payloadSectionBytes(PayloadSecInMap), pc)
		r.payloadBlob = r.payloadSectionBytes(PayloadSecBlob)
	}
}

func decodePayloadRankBlocks(src []byte, n int) []PayloadRankBlock {
	out := make([]PayloadRankBlock, n)
	for i := range n {
		o := i * 16
		out[i] = PayloadRankBlock{
			Mask: binary.LittleEndian.Uint64(src[o : o+8]),
			Base: binary.LittleEndian.Uint64(src[o+8 : o+16]),
		}
	}
	return out[:n:n]
}

func decodeUint16Slice(src []byte, n int) []uint16 {
	out := make([]uint16, n)
	for i := range n {
		out[i] = binary.LittleEndian.Uint16(src[i*2 : i*2+2])
	}
	return out[:n:n]
}

func decodeUint32Slice(src []byte, n int) []uint32 {
	out := make([]uint32, n)
	for i := range n {
		out[i] = binary.LittleEndian.Uint32(src[i*4 : i*4+4])
	}
	return out[:n:n]
}

func decodeInt32Slice(src []byte, n int) []int32 {
	out := make([]int32, n)
	for i := range n {
		out[i] = int32(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
	}
	return out[:n:n]
}

func decodeUint64Slice(src []byte, n int) []uint64 {
	out := make([]uint64, n)
	for i := range n {
		out[i] = binary.LittleEndian.Uint64(src[i*8 : i*8+8])
	}
	return out[:n:n]
}

func decodeCSREdges(src []byte, n int) []CSREdge {
	out := make([]CSREdge, n)
	for i := range n {
		o := i * 16
		out[i] = CSREdge{
			Target:  binary.LittleEndian.Uint32(src[o : o+4]),
			Span:    binary.LittleEndian.Uint32(src[o+4 : o+8]),
			FromDay: int32(binary.LittleEndian.Uint32(src[o+8 : o+12])),
			Type:    src[o+12],
			Conf:    src[o+13],
			Cond:    binary.LittleEndian.Uint16(src[o+14 : o+16]),
		}
	}
	return out[:n:n]
}
