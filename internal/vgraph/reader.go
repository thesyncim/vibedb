package vgraph

import (
	"errors"
	"fmt"
	"math"
	"os"
	"runtime/debug"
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
	// Keep 64-bit atomic lifetime state at offset 0 (guaranteed 8-byte aligned
	// on 32-bit 386 targets) and isolated on its own 64-byte cache line to
	// prevent false sharing with hot immutable slice headers during reads.
	pinState    atomic.Int64
	shaVerified atomic.Bool
	_           [55]byte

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

	// Exact bitset of edge types present in the sealed CSR (populated on Open)
	// plus FormatVersion2 per-EdgeType fixed-width edge payload views.
	// Zero-overhead on FormatVersion (v1) images (hasPayloads == false).
	edgeTypeMask     EdgeTypeMask
	payloadHeader    PayloadHeader
	hasPayloads      bool
	payloadWidths    [256]uint8
	payloadEdgeCount uint64
	outPayloadRank   []PayloadRankBlock
	inPayloadRank    []PayloadRankBlock
	payloadOffsets   []uint64
	inPayloadMap     []uint32
	payloadBlob      []byte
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
