package vgraph

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"os"
	"runtime/debug"
	"slices"
	"sync/atomic"
)

const (
	// readerClosingFlag occupies the sign bit of pinState.
	// Lower 63 bits carry the active reader/overlay pin count [0, readerMaxPins].
	//
	// Lock-free state transitions:
	//   open, k pins          : state = k                (state >= 0)
	//   closing, k > 0 pins   : state = closingFlag | k  (state < 0, != closingFlag)
	//   closed & releasing    : state = closingFlag      (state == math.MinInt64)
	readerClosingFlag int64 = math.MinInt64
	readerMaxPins     int64 = (int64(1) << 62) - 1
)

// Reader provides concurrent, zero-allocation read-only access to a sealed
// VGRAPH01 memory-mapped (or in-memory) graph generation.
//
// Immutability & fault contract: sealed .vgraph files must remain immutable on
// disk while mapped (standard POSIX/mmap contract; publish new generations via
// atomic rename rather than in-place truncation or overwrite). OpenFile,
// OpenBytes, and VerifyFullSHA256 run under an address-scoped
// debug.SetPanicOnFault guard.
//
// Lifetime is governed by a lock-free CAS pin counter: every read method and
// attached DeltaOverlay pins the mapping while active, so Close never unmaps
// memory underneath concurrent readers or live overlays. All mmap-backed slices
// carry strict 3-index cap == len bounds so appending can never write into
// read-only virtual memory.
type Reader struct {
	header FileHeader
	raw    []byte
	unmap  func() error
	file   *os.File
	mapped bool

	// Random-access region views (MADV_RANDOM applied after sequential Open scan).
	hashTable  []HashSlot
	hashMask   uint64
	kinds      []uint16
	scopeMasks []uint32
	fromDays   []int32
	toDays     []int32
	flags      []uint32
	keyHashes  []uint64
	treeLinks  []TreeLink

	// CSR, spans, hyperedges, doc-spans, and cold records region views.
	outOffsets   []uint64
	outEdges     []CSREdge
	inOffsets    []uint64
	inEdges      []CSREdge
	spans        []ProvenanceSpan
	hyperOffsets []uint64
	hyperTuples  []HyperTuple
	docSpans     []uint32
	coldOffsets  []uint64
	coldBlob     []byte

	// FormatVersion2 per-EdgeType fixed-width edge payload views.
	// Zero-overhead on FormatVersion (v1) images (hasPayloads == false).
	payloadHeader    PayloadHeader
	hasPayloads      bool
	payloadWidths    [256]uint8
	payloadEdgeCount uint64
	outPayloadRank   []PayloadRankBlock
	inPayloadRank    []PayloadRankBlock
	payloadOffsets   []uint64
	inPayloadMap     []uint32
	payloadBlob      []byte

	// Isolate mutable atomic lifetime state on its own cache line to prevent
	// false sharing with hot immutable slice headers during concurrent reads.
	_           [56]byte
	pinState    atomic.Int64
	shaVerified atomic.Bool
	_           [56]byte
}

type faultAddrError interface {
	error
	Addr() uintptr
}

// withFaultGuard enables debug.SetPanicOnFault(true) on the current goroutine
// for the duration of fn and converts a memory-fault panic into ErrFault ONLY
// when the faulting virtual address lies strictly within [baseAddr, endAddr).
// All other panics (nil-pointer dereferences, slice bounds bugs, faults outside
// the mapping) are re-panicked untouched.
func withFaultGuard(baseAddr, endAddr uintptr, fn func() error) (err error) {
	prev := debug.SetPanicOnFault(true)
	defer func() {
		debug.SetPanicOnFault(prev)
		if rec := recover(); rec != nil {
			if fe, ok := rec.(faultAddrError); ok {
				addr := fe.Addr()
				if baseAddr != 0 && addr >= baseAddr && addr < endAddr {
					err = fmt.Errorf("%w: %v", ErrFault, fe)
					return
				}
			}
			panic(rec)
		}
	}()
	return fn()
}

// OpenFile memory-maps a sealed VGRAPH01 file read-only, fast-verifies header,
// padding, per-section CRC32C/XXH64 checksums, and structural invariants, and
// applies MADV_RANDOM hints after sequential validation completes.
func OpenFile(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, ErrCorrupt
	}
	data, unmap, err := mmapFileReadOnly(f, info.Size())
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	r, err := openRaw(data, unmap, f, true)
	if err != nil {
		if unmap != nil {
			_ = unmap()
		}
		_ = f.Close()
		return nil, err
	}
	return r, nil
}

// OpenBytes opens a sealed VGRAPH01 image from an immutable in-memory byte slice.
// The caller must keep data immutable for the lifetime of the returned Reader.
func OpenBytes(data []byte) (*Reader, error) {
	if len(data) == 0 {
		return nil, ErrCorrupt
	}
	ro := data[:len(data):len(data)]
	return openRaw(ro, nil, nil, false)
}

// openMappedForTest opens an externally managed read-only memory mapping
// (used by Unix PROT_NONE guard-page tests).
func openMappedForTest(data []byte, unmap func() error) (*Reader, error) {
	if len(data) == 0 {
		return nil, ErrCorrupt
	}
	ro := data[:len(data):len(data)]
	return openRaw(ro, unmap, nil, true)
}

func openRaw(data []byte, unmap func() error, f *os.File, mapped bool) (*Reader, error) {
	baseAddr, endAddr := sliceAddrRange(data)
	var out *Reader
	err := withFaultGuard(baseAddr, endAddr, func() error {
		r, err := parseAndValidate(data, unmap, f, mapped)
		if err != nil {
			return err
		}
		out = r
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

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
		for et, w := range payHdr.Widths {
			if w > MaxEdgePayloadWidth {
				return nil, fmt.Errorf("%w: edge type %d payload width %d > %d",
					ErrCorrupt, et, w, MaxEdgePayloadWidth)
			}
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

func (r *Reader) lookupByHashUnpinned(keyHash uint64) (uint32, bool) {
	if keyHash == 0 || len(r.hashTable) == 0 {
		return InvalidNodeID, false
	}
	mask := r.hashMask
	idx := hashSlotStart(r.header.HashSeed, keyHash, mask)
	for step := uint64(0); step <= mask; step++ {
		sl := r.hashTable[idx]
		if sl.KeyHash == keyHash {
			return sl.NodeID, true
		}
		if sl.KeyHash == 0 {
			return InvalidNodeID, false
		}
		idx = (idx + 1) & mask
	}
	return InvalidNodeID, false
}

func (r *Reader) validateStructure() error {
	n := r.header.NodeCount
	nSpans := r.header.SpanCount
	docSpanTotal := uint64(r.header.DocSpanCount)

	// 1. Validate strict O(n) pre-order forest TreeLink invariants and doc span bounds.
	if err := validatePreOrderRange(0, n, func(i uint32) TreeLink {
		return r.treeLinks[i]
	}, docSpanTotal); err != nil {
		return err
	}

	// 2. Validate HashTable <-> KeyHashes 1-to-1 bijection and empty sentinel slot.
	var occupiedSlots uint64
	if len(r.hashTable) > 0 {
		emptySeen := false
		for i := range r.hashTable {
			sl := r.hashTable[i]
			if sl.Pad != 0 {
				return fmt.Errorf("%w: non-zero hash slot pad at %d", ErrCorrupt, i)
			}
			if sl.KeyHash == 0 {
				if sl.NodeID != 0 {
					return fmt.Errorf("%w: empty hash slot %d has non-zero node id %d", ErrCorrupt, i, sl.NodeID)
				}
				emptySeen = true
				continue
			}
			if sl.NodeID >= n {
				return fmt.Errorf("%w: hash slot %d references node %d >= %d", ErrCorrupt, i, sl.NodeID, n)
			}
			if r.keyHashes[sl.NodeID] != sl.KeyHash {
				return fmt.Errorf("%w: hash slot %d key 0x%x disagrees with node %d key 0x%x",
					ErrCorrupt, i, sl.KeyHash, sl.NodeID, r.keyHashes[sl.NodeID])
			}
			occupiedSlots++
		}
		if !emptySeen {
			return fmt.Errorf("%w: hash table has no empty sentinel slot", ErrCorrupt)
		}
	}
	var nonZeroKeys uint64
	for i := uint32(0); i < n; i++ {
		if kh := r.keyHashes[i]; kh != 0 {
			got, ok := r.lookupByHashUnpinned(kh)
			if !ok || got != i {
				return fmt.Errorf("%w: node %d key 0x%x resolves to (%d, %v)", ErrCorrupt, i, kh, got, ok)
			}
			nonZeroKeys++
		}
	}
	if occupiedSlots != nonZeroKeys {
		return fmt.Errorf("%w: hash table occupied=%d != non-zero keys=%d", ErrCorrupt, occupiedSlots, nonZeroKeys)
	}

	// 3. Validate ProvenanceSpan byte ranges (StartByte <= EndByte).
	for i := range r.spans {
		if r.spans[i].StartByte > r.spans[i].EndByte {
			return fmt.Errorf("%w: span %d start %d > end %d", ErrCorrupt, i, r.spans[i].StartByte, r.spans[i].EndByte)
		}
	}

	// 4. Validate CSR offset arrays (exact totals, including ColdOffsets == len(coldBlob)).
	if err := validateOffsets(r.outOffsets, r.header.OutEdgeCount); err != nil {
		return err
	}
	if err := validateOffsets(r.inOffsets, r.header.InEdgeCount); err != nil {
		return err
	}
	if len(r.hyperOffsets) > 0 {
		if err := validateOffsets(r.hyperOffsets, uint64(r.header.HyperCount)); err != nil {
			return err
		}
	}
	if len(r.coldOffsets) > 0 {
		if err := validateOffsets(r.coldOffsets, uint64(len(r.coldBlob))); err != nil {
			return err
		}
	}
	if r.hasPayloads && r.payloadEdgeCount > 0 {
		if err := validatePayloadRankBlocks(r.outPayloadRank, r.header.OutEdgeCount, r.payloadEdgeCount); err != nil {
			return err
		}
		if err := validatePayloadRankBlocks(r.inPayloadRank, r.header.InEdgeCount, r.payloadEdgeCount); err != nil {
			return err
		}
		if err := validateOffsets(r.payloadOffsets, uint64(len(r.payloadBlob))); err != nil {
			return err
		}
	}

	// 5. Validate OutEdges / InEdges bounds, spans, canonical 1-to-1 mirror bijection,
	//    and (for FormatVersion2) exact edge-payload rank, width, and Out/In index parity in O(N + E).
	if n > 0 && r.header.OutEdgeCount > 0 {
		inCursor := make([]uint64, n)
		copy(inCursor, r.inOffsets[:n])
		var outPayloadOrd uint64
		for src := uint32(0); src < n; src++ {
			start := r.outOffsets[src]
			end := r.outOffsets[src+1]
			for pos := start; pos < end; pos++ {
				e := r.outEdges[pos]
				dst := e.Target
				if dst >= n {
					return fmt.Errorf("%w: out edge %d target %d >= %d", ErrCorrupt, pos, dst, n)
				}
				if e.Span != InvalidSpanID && e.Span >= nSpans {
					return fmt.Errorf("%w: out edge %d span %d >= %d", ErrInvalidSpanID, pos, e.Span, nSpans)
				}
				c := inCursor[dst]
				if c >= r.inOffsets[dst+1] {
					return fmt.Errorf("%w: out/in CSR mirror degree overflow at dst=%d", ErrCorrupt, dst)
				}
				wantIn := e
				wantIn.Target = src
				if r.inEdges[c] != wantIn {
					return fmt.Errorf("%w: out/in CSR mirror mismatch at src=%d dst=%d", ErrCorrupt, src, dst)
				}
				if r.hasPayloads {
					w := r.payloadWidths[e.Type]
					if r.payloadEdgeCount == 0 {
						if w > 0 {
							return fmt.Errorf("%w: out edge %d type %d has width %d but payload_edge_count=0",
								ErrCorrupt, pos, e.Type, w)
						}
					} else {
						outBit := (r.outPayloadRank[pos>>6].Mask & (uint64(1) << (pos & 63))) != 0
						inBit := (r.inPayloadRank[c>>6].Mask & (uint64(1) << (c & 63))) != 0
						if w == 0 {
							if outBit || inBit {
								return fmt.Errorf("%w: zero-width edge %d marked in payload rank", ErrCorrupt, pos)
							}
						} else {
							if !outBit || !inBit {
								return fmt.Errorf("%w: payload edge %d missing from payload rank", ErrCorrupt, pos)
							}
							if outPayloadOrd >= r.payloadEdgeCount {
								return fmt.Errorf("%w: payload ordinal overflow at edge %d", ErrCorrupt, pos)
							}
							if r.payloadOffsets[outPayloadOrd+1]-r.payloadOffsets[outPayloadOrd] != uint64(w) {
								return fmt.Errorf("%w: edge %d payload span length != width %d", ErrCorrupt, pos, w)
							}
							inBlk := r.inPayloadRank[c>>6]
							inOrd := inBlk.Base + uint64(bits.OnesCount64(inBlk.Mask&((uint64(1)<<(c&63))-1)))
							if inOrd >= r.payloadEdgeCount || uint64(r.inPayloadMap[inOrd]) != outPayloadOrd {
								return fmt.Errorf("%w: in-edge %d payload map mismatch", ErrCorrupt, c)
							}
							outPayloadOrd++
						}
					}
				}
				inCursor[dst] = c + 1
			}
		}
		for dst := uint32(0); dst < n; dst++ {
			if inCursor[dst] != r.inOffsets[dst+1] {
				return fmt.Errorf("%w: unmirrored in-edges at dst=%d", ErrCorrupt, dst)
			}
		}
		if r.hasPayloads && outPayloadOrd != r.payloadEdgeCount {
			return fmt.Errorf("%w: matched payload edges=%d != header %d", ErrCorrupt, outPayloadOrd, r.payloadEdgeCount)
		}
	}

	// 6. Validate HyperTuples Context CSR bucket matching, node bounds, and span bounds.
	if len(r.hyperOffsets) > 0 {
		for ctx := uint32(0); ctx < n; ctx++ {
			start := r.hyperOffsets[ctx]
			end := r.hyperOffsets[ctx+1]
			for pos := start; pos < end; pos++ {
				h := r.hyperTuples[pos]
				if h.Context != ctx {
					return fmt.Errorf("%w: hyper %d context %d != bucket %d", ErrCorrupt, pos, h.Context, ctx)
				}
				if h.Subject >= n || h.Object >= n {
					return fmt.Errorf("%w: hyper %d references invalid node", ErrCorrupt, pos)
				}
				if h.Span != InvalidSpanID && h.Span >= nSpans {
					return fmt.Errorf("%w: hyper %d span %d >= %d", ErrInvalidSpanID, pos, h.Span, nSpans)
				}
			}
		}
	}
	return nil
}

func validateOffsets(offsets []uint64, exactTotal uint64) error {
	if len(offsets) == 0 {
		if exactTotal != 0 {
			return ErrCorrupt
		}
		return nil
	}
	if offsets[0] != 0 {
		return fmt.Errorf("%w: CSR offset[0]=%d != 0", ErrCorrupt, offsets[0])
	}
	prev := uint64(0)
	for i := 1; i < len(offsets); i++ {
		cur := offsets[i]
		if cur < prev || cur > exactTotal {
			return fmt.Errorf("%w: CSR offsets non-monotonic or out of bounds at %d", ErrCorrupt, i)
		}
		prev = cur
	}
	if prev != exactTotal {
		return fmt.Errorf("%w: CSR final offset=%d want=%d", ErrCorrupt, prev, exactTotal)
	}
	return nil
}

func validatePayloadRankBlocks(blocks []PayloadRankBlock, edgeCount, payloadEdgeCount uint64) error {
	wantBlocks := rankBlockCount(edgeCount)
	if uint64(len(blocks)) != wantBlocks {
		return fmt.Errorf("%w: payload rank blocks=%d want=%d", ErrCorrupt, len(blocks), wantBlocks)
	}
	var running uint64
	rem := edgeCount & 63
	for i, blk := range blocks {
		if blk.Base != running {
			return fmt.Errorf("%w: payload rank block %d base=%d want=%d", ErrCorrupt, i, blk.Base, running)
		}
		if i == len(blocks)-1 && rem != 0 && (blk.Mask>>rem) != 0 {
			return fmt.Errorf("%w: payload rank tail block has bits past edge_count=%d", ErrCorrupt, edgeCount)
		}
		running += uint64(bits.OnesCount64(blk.Mask))
	}
	if running != payloadEdgeCount {
		return fmt.Errorf("%w: payload rank total=%d want=%d", ErrCorrupt, running, payloadEdgeCount)
	}
	return nil
}

// Pin acquires a lock-free reader pin preventing Close from unmapping backing
// memory until the matching Unpin call completes. Returns false if r is nil or
// closing/closed. Zero allocations.
func (r *Reader) Pin() bool {
	if r == nil {
		return false
	}
	for {
		cur := r.pinState.Load()
		if cur < 0 || cur >= readerMaxPins {
			return false
		}
		if r.pinState.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// RetainPinned increments the pin counter when at least one pin is already
// active on r, even if Close has set the closing flag. Callers MUST invoke
// RetainPinned only while already holding a live pin on r (for example, while
// holding a parent DeltaOverlay pin during chained derivation). Zero allocations.
func (r *Reader) RetainPinned() bool {
	if r == nil {
		return false
	}
	for {
		cur := r.pinState.Load()
		pins := cur &^ readerClosingFlag
		if pins <= 0 || pins >= readerMaxPins {
			return false
		}
		if r.pinState.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Unpin releases one reader pin acquired by Pin or RetainPinned. When Close
// has already been called and this drops active pins to zero, backing mmap and
// file resources are released exactly once. Zero allocations.
func (r *Reader) Unpin() {
	if r == nil {
		return
	}
	if r.pinState.Add(-1) == readerClosingFlag {
		_ = r.releaseResources()
	}
}

func (r *Reader) releaseResources() error {
	var errs []error
	if r.unmap != nil {
		if err := r.unmap(); err != nil {
			errs = append(errs, err)
		}
		r.unmap = nil
	}
	if r.file != nil {
		if err := r.file.Close(); err != nil {
			errs = append(errs, err)
		}
		r.file = nil
	}
	return errors.Join(errs...)
}

func (r *Reader) verifyFullSHA256Pinned() error {
	baseAddr, endAddr := sliceAddrRange(r.raw)
	err := withFaultGuard(baseAddr, endAddr, func() error {
		got := computeBaseContentSHA256(r.raw)
		if got != r.header.BaseContentSHA256 {
			return fmt.Errorf("%w: full SHA-256 mismatch", ErrChecksumMismatch)
		}
		return nil
	})
	if err == nil {
		r.shaVerified.Store(true)
	}
	return err
}

func (r *Reader) ensureFullSHA256VerifiedPinned() error {
	if r.shaVerified.Load() {
		return nil
	}
	return r.verifyFullSHA256Pinned()
}

// VerifyFullSHA256 recomputes the full SHA-256 over the entire sealed file
// (including all authenticated padding) and compares it against
// FileHeader.BaseContentSHA256. On success, records verification on r.
func (r *Reader) VerifyFullSHA256() error {
	if !r.Pin() {
		return ErrClosed
	}
	defer r.Unpin()
	return r.verifyFullSHA256Pinned()
}

// EnsureFullSHA256Verified verifies the full file SHA-256 once per Reader
// lifetime, caching the verified result for subsequent O(1) checks.
func (r *Reader) EnsureFullSHA256Verified() error {
	if !r.Pin() {
		return ErrClosed
	}
	defer r.Unpin()
	return r.ensureFullSHA256VerifiedPinned()
}

// Header returns a copy of the validated VGRAPH01 FileHeader.
func (r *Reader) Header() FileHeader {
	if r == nil {
		return FileHeader{}
	}
	return r.header
}

// Generation returns the graph generation identifier.
func (r *Reader) Generation() uint64 {
	if r == nil {
		return 0
	}
	return r.header.Generation
}

// HashSeed returns the fixed hash seed recorded in the header.
func (r *Reader) HashSeed() uint64 {
	if r == nil {
		return 0
	}
	return r.header.HashSeed
}

// NormalizerHash returns the 32-byte normalizer digest recorded in the header.
func (r *Reader) NormalizerHash() [32]byte {
	if r == nil {
		return [32]byte{}
	}
	return r.header.NormalizerHash
}

// BaseContentSHA256 returns the full SHA-256 content digest recorded at Seal time.
func (r *Reader) BaseContentSHA256() [32]byte {
	if r == nil {
		return [32]byte{}
	}
	return r.header.BaseContentSHA256
}

// NodeCount returns the number of dense node ordinals [0, NodeCount).
func (r *Reader) NodeCount() uint32 {
	if r == nil {
		return 0
	}
	return r.header.NodeCount
}

// EdgeCount returns the number of directed edges in this generation.
func (r *Reader) EdgeCount() uint64 {
	if r == nil {
		return 0
	}
	return r.header.OutEdgeCount
}

// SpanCount returns the number of provenance spans in this generation.
func (r *Reader) SpanCount() uint32 {
	if r == nil {
		return 0
	}
	return r.header.SpanCount
}

// HyperCount returns the number of 3-ary hyperedges in this generation.
func (r *Reader) HyperCount() uint32 {
	if r == nil {
		return 0
	}
	return r.header.HyperCount
}

// LookupByHash resolves a fixed-seed 64-bit external key hash to its NodeID
// in O(1) time with zero allocations. KeyHash 0 always returns (InvalidNodeID, false).
func (r *Reader) LookupByHash(keyHash uint64) (uint32, bool) {
	if keyHash == 0 || !r.Pin() {
		return InvalidNodeID, false
	}
	id, ok := r.lookupByHashUnpinned(keyHash)
	r.Unpin()
	return id, ok
}

// NodeMeta returns the hot metadata and TreeLink for id with zero allocations.
func (r *Reader) NodeMeta(id uint32) (NodeMeta, bool) {
	if !r.Pin() {
		return NodeMeta{}, false
	}
	if id >= r.header.NodeCount {
		r.Unpin()
		return NodeMeta{}, false
	}
	m := NodeMeta{
		KeyHash:   r.keyHashes[id],
		ID:        id,
		ScopeMask: r.scopeMasks[id],
		FromDay:   r.fromDays[id],
		ToDay:     r.toDays[id],
		Flags:     r.flags[id],
		Kind:      r.kinds[id],
		Tree:      r.treeLinks[id],
	}
	r.Unpin()
	return m, true
}

// NodeKind returns the SoA node kind directly with zero allocations.
func (r *Reader) NodeKind(id uint32) (uint16, bool) {
	if !r.Pin() {
		return 0, false
	}
	if id >= r.header.NodeCount {
		r.Unpin()
		return 0, false
	}
	k := r.kinds[id]
	r.Unpin()
	return k, true
}

// NodeTreeLink returns the TreeLink for id directly with zero allocations.
func (r *Reader) NodeTreeLink(id uint32) (TreeLink, bool) {
	if !r.Pin() {
		return TreeLink{}, false
	}
	if id >= r.header.NodeCount {
		r.Unpin()
		return TreeLink{}, false
	}
	tr := r.treeLinks[id]
	r.Unpin()
	return tr, true
}

// NodeTreeLinkUnpinned returns the TreeLink for id without acquiring a pin.
// Caller MUST already hold a live pin on r. Zero allocations.
func (r *Reader) NodeTreeLinkUnpinned(id uint32) (TreeLink, bool) {
	if r == nil || id >= r.header.NodeCount {
		return TreeLink{}, false
	}
	return r.treeLinks[id], true
}

// SubtreeContains reports in O(1) time whether node lies within ancestor's
// pre-order subtree [ancestor, TreeLink[ancestor].SubtreeEnd].
func (r *Reader) SubtreeContains(ancestor, node uint32) bool {
	if !r.Pin() {
		return false
	}
	ok := ancestor < r.header.NodeCount && node < r.header.NodeCount &&
		ancestor <= node && node <= r.treeLinks[ancestor].SubtreeEnd
	r.Unpin()
	return ok
}

// RawColdRecord returns a zero-copy, 3-index (cap == len) read-only slice of
// the optional cold payload bytes for node id. Caller MUST hold a live Pin on r
// for the entire lifetime of the returned slice.
func (r *Reader) RawColdRecord(id uint32) ([]byte, bool) {
	if r == nil || id >= r.header.NodeCount || len(r.coldOffsets) == 0 {
		return nil, false
	}
	start := r.coldOffsets[id]
	end := r.coldOffsets[id+1]
	if start == end {
		return nil, false
	}
	return r.coldBlob[start:end:end], true
}

// ColdRecordInto appends the optional cold payload bytes for node id into dst
// while holding a live pin on r, returning (extendedDst, true) if present.
// When dst has sufficient capacity, this performs zero heap allocations and the
// returned bytes remain safely valid after Close.
func (r *Reader) ColdRecordInto(id uint32, dst []byte) ([]byte, bool) {
	if !r.Pin() {
		return dst, false
	}
	defer r.Unpin()
	blob, ok := r.RawColdRecord(id)
	if !ok {
		return dst, false
	}
	return append(dst, blob...), true
}

// ColdRecord returns an owned copy of the optional cold payload bytes for node
// id (copied while pinned so the returned slice remains safe after Close).
// Callers on allocation-sensitive paths should use ColdRecordInto instead.
func (r *Reader) ColdRecord(id uint32) ([]byte, bool) {
	out, ok := r.ColdRecordInto(id, nil)
	if !ok {
		return nil, false
	}
	return out[:len(out):len(out)], true
}

// HasDocSpanTable reports whether this sealed image carries an explicit SecDocSpans table.
func (r *Reader) HasDocSpanTable() bool {
	if r == nil {
		return false
	}
	return len(r.docSpans) > 0
}

// DocSpansInto appends node id's document-ordinal span ranges (tagged with
// explicit DocSpanSource) to dst with zero allocations.
func (r *Reader) DocSpansInto(id uint32, dst []DocSpanRange) []DocSpanRange {
	if !r.Pin() {
		return dst
	}
	if id < r.header.NodeCount {
		tr := r.treeLinks[id]
		if tr.DocSpanCount > 0 {
			src := DocSpanSourceImplicit
			if len(r.docSpans) > 0 {
				src = DocSpanSourceBaseTable
			}
			dst = append(dst, DocSpanRange{Start: tr.DocSpanStart, Count: tr.DocSpanCount, Source: src})
		}
	}
	r.Unpin()
	return dst
}

// DocOrdsInto expands node id's owned dense document ordinals into dst with zero allocations.
func (r *Reader) DocOrdsInto(id uint32, dst []uint32) []uint32 {
	if !r.Pin() {
		return dst
	}
	defer r.Unpin()
	if id >= r.header.NodeCount {
		return dst
	}
	tr := r.treeLinks[id]
	if tr.DocSpanCount == 0 {
		return dst
	}
	if len(r.docSpans) > 0 {
		start := uint64(tr.DocSpanStart)
		end := start + uint64(tr.DocSpanCount)
		return append(dst, r.docSpans[start:end]...)
	}
	for i := uint32(0); i < tr.DocSpanCount; i++ {
		dst = append(dst, tr.DocSpanStart+i)
	}
	return dst
}

// OutEdgesInto appends outgoing edges from id matching filter to dst with zero allocations.
func (r *Reader) OutEdgesInto(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if !r.Pin() {
		return dst
	}
	defer r.Unpin()
	if id >= r.header.NodeCount || len(r.outOffsets) == 0 {
		return dst
	}
	start := r.outOffsets[id]
	end := r.outOffsets[id+1]
	if start == end {
		return dst
	}
	edges := r.outEdges[start:end:end]
	if filter.IsZero() {
		return append(dst, edges...)
	}
	for i := range edges {
		e := edges[i]
		if filter.Matches(e) {
			dst = append(dst, e)
		}
	}
	return dst
}

// InEdgesInto appends incoming edges targeting id matching filter to dst with zero allocations.
func (r *Reader) InEdgesInto(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if !r.Pin() {
		return dst
	}
	defer r.Unpin()
	if id >= r.header.NodeCount || len(r.inOffsets) == 0 {
		return dst
	}
	start := r.inOffsets[id]
	end := r.inOffsets[id+1]
	if start == end {
		return dst
	}
	edges := r.inEdges[start:end:end]
	if filter.IsZero() {
		return append(dst, edges...)
	}
	for i := range edges {
		e := edges[i]
		if filter.Matches(e) {
			dst = append(dst, e)
		}
	}
	return dst
}

// OutEdgeRange returns the CSR slice range [start, end) of outgoing edges for id.
func (r *Reader) OutEdgeRange(id uint32) (uint64, uint64, bool) {
	if !r.Pin() {
		return 0, 0, false
	}
	if id >= r.header.NodeCount || len(r.outOffsets) == 0 {
		r.Unpin()
		return 0, 0, false
	}
	s, e := r.outOffsets[id], r.outOffsets[id+1]
	r.Unpin()
	return s, e, true
}

// InEdgeRange returns the CSR slice range [start, end) of incoming edges for id.
func (r *Reader) InEdgeRange(id uint32) (uint64, uint64, bool) {
	if !r.Pin() {
		return 0, 0, false
	}
	if id >= r.header.NodeCount || len(r.inOffsets) == 0 {
		r.Unpin()
		return 0, 0, false
	}
	s, e := r.inOffsets[id], r.inOffsets[id+1]
	r.Unpin()
	return s, e, true
}

// OutEdgeRangeUnpinned returns the CSR slice range [start, end) of outgoing
// edges for id without acquiring a pin. Caller MUST hold a live pin on r.
func (r *Reader) OutEdgeRangeUnpinned(id uint32) (uint64, uint64, bool) {
	if r == nil || id >= r.header.NodeCount || len(r.outOffsets) == 0 {
		return 0, 0, false
	}
	return r.outOffsets[id], r.outOffsets[id+1], true
}

// InEdgeRangeUnpinned returns the CSR slice range [start, end) of incoming
// edges for id without acquiring a pin. Caller MUST hold a live pin on r.
func (r *Reader) InEdgeRangeUnpinned(id uint32) (uint64, uint64, bool) {
	if r == nil || id >= r.header.NodeCount || len(r.inOffsets) == 0 {
		return 0, 0, false
	}
	return r.inOffsets[id], r.inOffsets[id+1], true
}

// RawOutEdges returns a zero-copy 3-index (cap == len) read-only view of node
// id's outgoing CSR edges. Caller must hold Pin() while reading the returned slice.
func (r *Reader) RawOutEdges(id uint32) []CSREdge {
	if r == nil || id >= r.header.NodeCount || len(r.outOffsets) == 0 {
		return nil
	}
	start := r.outOffsets[id]
	end := r.outOffsets[id+1]
	if start == end {
		return nil
	}
	return r.outEdges[start:end:end]
}

// RawInEdges returns a zero-copy 3-index (cap == len) read-only view of node
// id's incoming CSR edges. Caller must hold Pin() while reading the returned slice.
func (r *Reader) RawInEdges(id uint32) []CSREdge {
	if r == nil || id >= r.header.NodeCount || len(r.inOffsets) == 0 {
		return nil
	}
	start := r.inOffsets[id]
	end := r.inOffsets[id+1]
	if start == end {
		return nil
	}
	return r.inEdges[start:end:end]
}

// RawHypers returns a zero-copy 3-index (cap == len) read-only view of context
// contextID's 3-ary hyperedges. Caller must hold Pin() while reading the slice.
func (r *Reader) RawHypers(contextID uint32) []HyperTuple {
	if r == nil || contextID >= r.header.NodeCount || len(r.hyperOffsets) == 0 {
		return nil
	}
	start := r.hyperOffsets[contextID]
	end := r.hyperOffsets[contextID+1]
	if start == end {
		return nil
	}
	return r.hyperTuples[start:end:end]
}

// PayloadWidth returns the fixed opaque payload byte width configured for
// edgeType in [0, MaxEdgePayloadWidth]. Always returns 0 on FormatVersion (v1)
// images and nil readers. Zero allocations.
func (r *Reader) PayloadWidth(edgeType uint8) uint8 {
	if r == nil || !r.hasPayloads {
		return 0
	}
	return r.payloadWidths[edgeType]
}

func (r *Reader) payloadSliceAt(pIdx uint64, w uint8) []byte {
	if pIdx >= uint64(len(r.payloadOffsets)) {
		return nil
	}
	start := r.payloadOffsets[pIdx]
	end := start + uint64(w)
	if end > uint64(len(r.payloadBlob)) {
		return nil
	}
	return r.payloadBlob[start:end:end]
}

func (r *Reader) outEdgePayloadAtKnownWidth(pos uint64, w uint8) []byte {
	blkIdx := pos >> 6
	if blkIdx >= uint64(len(r.outPayloadRank)) {
		return nil
	}
	blk := r.outPayloadRank[blkIdx]
	pIdx := blk.Base + uint64(bits.OnesCount64(blk.Mask&((uint64(1)<<(pos&63))-1)))
	return r.payloadSliceAt(pIdx, w)
}

func (r *Reader) inEdgePayloadAtKnownWidth(pos uint64, w uint8) []byte {
	blkIdx := pos >> 6
	if blkIdx >= uint64(len(r.inPayloadRank)) {
		return nil
	}
	blk := r.inPayloadRank[blkIdx]
	inOrd := blk.Base + uint64(bits.OnesCount64(blk.Mask&((uint64(1)<<(pos&63))-1)))
	if inOrd >= uint64(len(r.inPayloadMap)) {
		return nil
	}
	return r.payloadSliceAt(uint64(r.inPayloadMap[inOrd]), w)
}

// RawOutEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to outgoing CSR edge pos. Caller MUST retain an
// active Pin on r for the entire lifetime of the returned slice. Zero allocations.
func (r *Reader) RawOutEdgePayload(pos uint64) ([]byte, bool) {
	if r == nil || !r.hasPayloads || r.payloadEdgeCount == 0 || pos >= r.header.OutEdgeCount {
		return nil, false
	}
	w := r.payloadWidths[r.outEdges[pos].Type]
	if w == 0 {
		return nil, false
	}
	p := r.outEdgePayloadAtKnownWidth(pos, w)
	if len(p) == 0 {
		return nil, false
	}
	return p, true
}

// RawInEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to incoming CSR edge pos. Caller MUST retain an
// active Pin on r for the entire lifetime of the returned slice. Zero allocations.
func (r *Reader) RawInEdgePayload(pos uint64) ([]byte, bool) {
	if r == nil || !r.hasPayloads || r.payloadEdgeCount == 0 || pos >= r.header.InEdgeCount {
		return nil, false
	}
	w := r.payloadWidths[r.inEdges[pos].Type]
	if w == 0 {
		return nil, false
	}
	p := r.inEdgePayloadAtKnownWidth(pos, w)
	if len(p) == 0 {
		return nil, false
	}
	return p, true
}

// OutEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to outgoing CSR edge edgeIdx, or (nil, false)
// if closed, out of range, or the edge's type has PayloadWidth == 0.
// Callers racing with Close should either retain r.Pin() around slice access or
// use OutEdgePayloadCopy / ForEachOutWithPayload. Zero allocations.
func (r *Reader) OutEdgePayload(edgeIdx uint32) ([]byte, bool) {
	if !r.Pin() {
		return nil, false
	}
	defer r.Unpin()
	return r.RawOutEdgePayload(uint64(edgeIdx))
}

// OutEdgePayloadCopy copies the fixed-width payload of outgoing CSR edge edgeIdx
// into dst[:width] while pinned and returns true. Returns false if r is closed,
// edgeIdx is out of range, the edge type has PayloadWidth == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (r *Reader) OutEdgePayloadCopy(edgeIdx uint32, dst []byte) bool {
	if !r.Pin() {
		return false
	}
	defer r.Unpin()
	p, ok := r.RawOutEdgePayload(uint64(edgeIdx))
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

// InEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to incoming CSR edge edgeIdx, or (nil, false)
// if closed, out of range, or the edge's type has PayloadWidth == 0.
// Callers racing with Close should either retain r.Pin() around slice access or
// use InEdgePayloadCopy / ForEachInWithPayload. Zero allocations.
func (r *Reader) InEdgePayload(edgeIdx uint32) ([]byte, bool) {
	if !r.Pin() {
		return nil, false
	}
	defer r.Unpin()
	return r.RawInEdgePayload(uint64(edgeIdx))
}

// InEdgePayloadCopy copies the fixed-width payload of incoming CSR edge edgeIdx
// into dst[:width] while pinned and returns true. Returns false if r is closed,
// edgeIdx is out of range, the edge type has PayloadWidth == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (r *Reader) InEdgePayloadCopy(edgeIdx uint32, dst []byte) bool {
	if !r.Pin() {
		return false
	}
	defer r.Unpin()
	p, ok := r.RawInEdgePayload(uint64(edgeIdx))
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

// ForEachOutWithPayload invokes fn for each outgoing edge from node matching
// mask (zero mask matches all types) and asOfDay (UnknownDay disables temporal
// filtering; otherwise edges with known FromDay > asOfDay are skipped).
// For edge types with PayloadWidth == 0, payload is nil; for width > 0, payload
// is a pinned zero-copy 3-index (cap == len == width) read-only slice valid for
// the duration of fn. Iteration stops immediately when fn returns false.
// Zero allocations.
func (r *Reader) ForEachOutWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || !r.Pin() {
		return
	}
	defer r.Unpin()
	r.forEachOutWithPayloadUnpinned(node, mask, asOfDay, fn)
}

func (r *Reader) forEachOutWithPayloadUnpinned(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if r == nil || node >= r.header.NodeCount || len(r.outOffsets) == 0 {
		return
	}
	start := r.outOffsets[node]
	end := r.outOffsets[node+1]
	if start == end {
		return
	}
	filterType := !mask.IsZero()
	filterDay := asOfDay != UnknownDay
	hasPay := r.hasPayloads && r.payloadEdgeCount > 0
	for pos := start; pos < end; pos++ {
		e := r.outEdges[pos]
		if filterType && !mask.Has(e.Type) {
			continue
		}
		if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
			continue
		}
		var payload []byte
		if hasPay {
			if w := r.payloadWidths[e.Type]; w > 0 {
				payload = r.outEdgePayloadAtKnownWidth(pos, w)
			}
		}
		if !fn(e, payload) {
			return
		}
	}
}

// ForEachInWithPayload invokes fn for each incoming edge targeting node
// matching mask and asOfDay, passing nil for width == 0 edge types and a pinned
// zero-copy 3-index (cap == len == width) read-only slice for width > 0 edge
// types. Iteration stops immediately when fn returns false. Zero allocations.
func (r *Reader) ForEachInWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || !r.Pin() {
		return
	}
	defer r.Unpin()
	r.forEachInWithPayloadUnpinned(node, mask, asOfDay, fn)
}

func (r *Reader) forEachInWithPayloadUnpinned(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if r == nil || node >= r.header.NodeCount || len(r.inOffsets) == 0 {
		return
	}
	start := r.inOffsets[node]
	end := r.inOffsets[node+1]
	if start == end {
		return
	}
	filterType := !mask.IsZero()
	filterDay := asOfDay != UnknownDay
	hasPay := r.hasPayloads && r.payloadEdgeCount > 0
	for pos := start; pos < end; pos++ {
		e := r.inEdges[pos]
		if filterType && !mask.Has(e.Type) {
			continue
		}
		if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
			continue
		}
		var payload []byte
		if hasPay {
			if w := r.payloadWidths[e.Type]; w > 0 {
				payload = r.inEdgePayloadAtKnownWidth(pos, w)
			}
		}
		if !fn(e, payload) {
			return
		}
	}
}

// Span returns the provenance span record for spanID with zero allocations.
func (r *Reader) Span(spanID uint32) (ProvenanceSpan, bool) {
	if spanID == InvalidSpanID || !r.Pin() {
		return ProvenanceSpan{}, false
	}
	if spanID >= r.header.SpanCount {
		r.Unpin()
		return ProvenanceSpan{}, false
	}
	sp := r.spans[spanID]
	r.Unpin()
	return sp, true
}

// HyperByContextInto appends 3-ary hyperedges attached to contextID matching
// filter to dst with zero allocations.
func (r *Reader) HyperByContextInto(contextID uint32, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	if !r.Pin() {
		return dst
	}
	defer r.Unpin()
	if contextID >= r.header.NodeCount || len(r.hyperOffsets) == 0 {
		return dst
	}
	start := r.hyperOffsets[contextID]
	end := r.hyperOffsets[contextID+1]
	if start == end {
		return dst
	}
	tuples := r.hyperTuples[start:end:end]
	if filter.IsZero() {
		return append(dst, tuples...)
	}
	for i := range tuples {
		h := tuples[i]
		if filter.Matches(h) {
			dst = append(dst, h)
		}
	}
	return dst
}

// Closed reports whether Close has been initiated on r.
func (r *Reader) Closed() bool {
	if r == nil {
		return true
	}
	return r.pinState.Load() < 0
}

// Close marks r as closed and releases its mmap and file descriptor once all
// active reader and DeltaOverlay pins drain to zero. Subsequent calls are
// idempotent no-ops returning nil.
func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	for {
		cur := r.pinState.Load()
		if cur < 0 {
			return nil
		}
		if r.pinState.CompareAndSwap(cur, cur|readerClosingFlag) {
			if cur == 0 {
				return r.releaseResources()
			}
			return nil
		}
	}
}
