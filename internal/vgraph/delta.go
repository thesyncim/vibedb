package vgraph

import "sync/atomic"

// addedAncestorEntry binds an overlay-added node to its effective base-tree
// ancestor ordinal. Entries are sorted ascending by (baseAncestor, nodeID) at
// Build time for O(log K) zero-allocation range queries over base pre-order
// intervals. Incoming edges are always read via DeltaOverlay.inEdgesIntoUnpinned
// so scan and probe paths share identical liveness and filtering semantics.
type addedAncestorEntry struct {
	baseAncestor uint32
	nodeID       uint32
}

// DeltaOverlay is an immutable copy-on-write generation layered on top of a
// sealed VGRAPH01 base Reader.
//
// Each published DeltaOverlay holds an independent lock-free pin on its base
// Reader (released exactly once when DeltaOverlay is closed and its own active
// readers drain to zero), so derived sibling overlays, chained derivations
// after base.Close(), and concurrent readers never race base munmap.
//
// Unmodified nodes are gated by a single bit probe on hasDelta and execute on
// the sealed base fast path with zero overhead. Mutated edges use separate
// Out-edge and In-edge 4096-bit CoW Tombstones so chained derivations share
// unchanged chunks without copying.
type DeltaOverlay struct {
	// Keep 64-bit atomic pin counter at offset 0 (guaranteed 8-byte aligned on
	// 32-bit 386 targets) and isolated on its own 64-byte cache line to prevent
	// false sharing with hot immutable overlay fields during concurrent reads.
	pinState atomic.Int64
	_        [56]byte

	base           *Reader
	baseSHA256     [32]byte
	generation     uint64
	baseNodeCount  uint32
	totalNodeCount uint32
	edgeCount      uint64
	onClose        func() error

	// Per-node delta gate: bit id is set iff node id has any overlay mutation.
	hasDelta []uint64

	// Separate 4096-bit CoW tombstones for sealed base OutEdges and InEdges.
	outTombstones *Tombstones
	inTombstones  *Tombstones

	// Precomputed O(1) live outgoing degree for every node with hasDelta set,
	// avoiding O(degree) tombstone scans per PPR enqueue check on hub nodes.
	liveOutDeg   u32U64Map
	tombOutCount u32U64Map

	// Fixed-seed open-addressing hash-index delta.
	// KeyHash == 0 -> empty slot (fall through to base).
	// NodeID == InvalidNodeID -> tombstoned KeyHash (suppress base hit).
	hashDelta     []HashSlot
	hashDeltaMask uint64

	// Overlay node additions and metadata amendments.
	addedNodes   []NodeMeta
	amendedNodes u32NodeMetaMap

	// Precomputed base-tree and overlay-parent attachments for overlay-added nodes.
	// addedNodeBaseAnc[id-baseNodeCount] stores the effective base ancestor in
	// [0, baseNodeCount) or InvalidNodeID; nil when no added node resolves to a
	// sealed base ancestor.
	// addedNodeParent[id-baseNodeCount] stores the immediate logical parent
	// (explicit SetAddedNodeBaseAncestor taking precedence over TreeLink.Parent)
	// whenever explicit attachments exist so overlay-rooted subtree queries walk
	// explicit nested chains accurately.
	// addedByBaseAnc is sorted ascending by (baseAncestor, nodeID) for O(log K)
	// zero-allocation subtree queries.
	addedNodeBaseAnc     []uint32
	addedNodeParent      []uint32
	addedByBaseAnc       []addedAncestorEntry
	addedBaseAncExplicit u32U32Map

	// Added adjacency lists flattened into contiguous pointer-free CSR slabs.
	addedOutIdx  u32RangeMap
	addedOutData []CSREdge
	addedInIdx   u32RangeMap
	addedInData  []CSREdge

	// Per-EdgeType fixed-width payload schema (inherited from base plus any
	// overlay-configured widths) and canonical shared 3-index payload slices
	// parallel to addedOut / addedIn (allocated only for nodes with payloads).
	payloadWidths        [256]uint8
	addedOutPayloadsIdx  u32RangeMap
	addedOutPayloadsData [][]byte
	addedInPayloadsIdx   u32RangeMap
	addedInPayloadsData  [][]byte

	// Added provenance spans (SpanID = base.SpanCount() + index).
	addedSpans []ProvenanceSpan

	// Added contextual 3-ary hyperedges flattened by Context NodeID.
	addedHypersIdx  u32RangeMap
	addedHypersData []HyperTuple

	// Explicitly tagged non-contiguous multi-span DocSpans attached to amended
	// or added nodes, plus optional overlay dense doc-ordinal table.
	extraDocSpansIdx  u32RangeMap
	extraDocSpansData []DocSpanRange
	overlayDocOrds    []uint32

	// Optional cold payload overrides flattened by NodeID.
	coldOverridesIdx  u32RangeMap
	coldOverridesData []byte
}

// Pin acquires a lock-free pin on d preventing Close from releasing d's pin on
// its base Reader until Unpin runs. Zero allocations.
func (d *DeltaOverlay) Pin() bool {
	if d == nil {
		return false
	}
	for {
		cur := d.pinState.Load()
		if cur < 0 || cur >= readerMaxPins {
			return false
		}
		if d.pinState.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Unpin releases one pin acquired by Pin. When Close has already been called
// and active pins reach zero, runs teardown and unpins base exactly once.
func (d *DeltaOverlay) Unpin() {
	if d == nil {
		return
	}
	if d.pinState.Add(-1) == readerClosingFlag {
		_ = d.releaseResources()
	}
}

func (d *DeltaOverlay) releaseResources() error {
	var err error
	if d.onClose != nil {
		err = d.onClose()
		d.onClose = nil
	}
	if d.base != nil {
		d.base.Unpin()
	}
	return err
}

// ValidateBase verifies r's full content SHA-256 and checks it matches d's
// bound base SHA-256. Works cleanly even after base.Close() when r is d's
// pinned base Reader.
func (d *DeltaOverlay) ValidateBase(r *Reader) error {
	if !d.Pin() {
		return ErrClosed
	}
	defer d.Unpin()
	if r == nil {
		return ErrClosed
	}
	if r == d.base {
		// d holds an active pin on d.base.
		if err := r.ensureFullSHA256VerifiedPinned(); err != nil {
			return err
		}
		if r.BaseContentSHA256() != d.baseSHA256 {
			return ErrBaseMismatch
		}
		return nil
	}
	if !r.Pin() {
		return ErrClosed
	}
	defer r.Unpin()
	if err := r.ensureFullSHA256VerifiedPinned(); err != nil {
		return err
	}
	if r.BaseContentSHA256() != d.baseSHA256 {
		return ErrBaseMismatch
	}
	return nil
}

// BaseContentSHA256 returns the sealed base SHA-256 bound to d.
func (d *DeltaOverlay) BaseContentSHA256() [32]byte {
	if d == nil {
		return [32]byte{}
	}
	return d.baseSHA256
}

// Generation returns this overlay's generation identifier.
func (d *DeltaOverlay) Generation() uint64 {
	if d == nil {
		return 0
	}
	return d.generation
}

// NodeCount returns total dense nodes (base + overlay additions).
func (d *DeltaOverlay) NodeCount() uint32 {
	if d == nil {
		return 0
	}
	return d.totalNodeCount
}

// EdgeCount returns the live directed edge count (base - tombstoned + added).
func (d *DeltaOverlay) EdgeCount() uint64 {
	if d == nil {
		return 0
	}
	return d.edgeCount
}

// SpanCount returns total provenance spans (base + overlay additions).
func (d *DeltaOverlay) SpanCount() uint32 {
	if d == nil {
		return 0
	}
	return d.base.header.SpanCount + uint32(len(d.addedSpans))
}

// OutTombstoneCount returns the number of tombstoned sealed OutEdges.
func (d *DeltaOverlay) OutTombstoneCount() uint64 {
	if d == nil {
		return 0
	}
	return d.outTombstones.Count()
}

// InTombstoneCount returns the number of tombstoned sealed InEdges.
func (d *DeltaOverlay) InTombstoneCount() uint64 {
	if d == nil {
		return 0
	}
	return d.inTombstones.Count()
}

// Base returns the sealed base Reader attached to d. Callers reading borrowed
// raw slices through Base() must hold d.Pin().
func (d *DeltaOverlay) Base() *Reader {
	if d == nil {
		return nil
	}
	return d.base
}

// NodeHasDelta reports whether node id has its per-node delta gate bit set.
func (d *DeltaOverlay) NodeHasDelta(id uint32) bool {
	return d.nodeHasDelta(id)
}

// OutTombstoned reports whether sealed base OutEdges[pos] is tombstoned.
func (d *DeltaOverlay) OutTombstoned(pos uint64) bool {
	if d == nil {
		return false
	}
	return d.outTombstones.Has(pos)
}

// InTombstoned reports whether sealed base InEdges[pos] is tombstoned.
func (d *DeltaOverlay) InTombstoned(pos uint64) bool {
	if d == nil {
		return false
	}
	return d.inTombstones.Has(pos)
}

// AddedHypers returns the read-only slice of overlay-added hyperedges for contextID.
func (d *DeltaOverlay) AddedHypers(contextID uint32) []HyperTuple {
	if d == nil {
		return nil
	}
	return d.addedHyperSlice(contextID)
}

// ExtraDocSpans returns the read-only slice of additional non-contiguous doc spans for id.
func (d *DeltaOverlay) ExtraDocSpans(id uint32) []DocSpanRange {
	if d == nil {
		return nil
	}
	return d.extraDocSpanSlice(id)
}

func (d *DeltaOverlay) addedOutSlice(id uint32) []CSREdge {
	off, ln, ok := d.addedOutIdx.get(id)
	if !ok || ln == 0 {
		return nil
	}
	end := off + uint64(ln)
	return d.addedOutData[off:end:end]
}

func (d *DeltaOverlay) addedInSlice(id uint32) []CSREdge {
	off, ln, ok := d.addedInIdx.get(id)
	if !ok || ln == 0 {
		return nil
	}
	end := off + uint64(ln)
	return d.addedInData[off:end:end]
}

func (d *DeltaOverlay) addedOutPayloadSlice(id uint32) [][]byte {
	off, ln, ok := d.addedOutPayloadsIdx.get(id)
	if !ok || ln == 0 {
		return nil
	}
	end := off + uint64(ln)
	return d.addedOutPayloadsData[off:end:end]
}

func (d *DeltaOverlay) addedInPayloadSlice(id uint32) [][]byte {
	off, ln, ok := d.addedInPayloadsIdx.get(id)
	if !ok || ln == 0 {
		return nil
	}
	end := off + uint64(ln)
	return d.addedInPayloadsData[off:end:end]
}

func (d *DeltaOverlay) addedHyperSlice(id uint32) []HyperTuple {
	off, ln, ok := d.addedHypersIdx.get(id)
	if !ok || ln == 0 {
		return nil
	}
	end := off + uint64(ln)
	return d.addedHypersData[off:end:end]
}

func (d *DeltaOverlay) extraDocSpanSlice(id uint32) []DocSpanRange {
	off, ln, ok := d.extraDocSpansIdx.get(id)
	if !ok || ln == 0 {
		return nil
	}
	end := off + uint64(ln)
	return d.extraDocSpansData[off:end:end]
}

func (d *DeltaOverlay) nodeHasDelta(id uint32) bool {
	if d == nil {
		return false
	}
	w := id >> 6
	return w < uint32(len(d.hasDelta)) && (d.hasDelta[w]&(uint64(1)<<(id&63))) != 0
}

func (d *DeltaOverlay) hasDeltaInRange(lo, hi uint32) bool {
	if d == nil || len(d.hasDelta) == 0 || lo > hi {
		return false
	}
	wLo := lo >> 6
	wHi := hi >> 6
	if wLo >= uint32(len(d.hasDelta)) {
		return false
	}
	clampedHi := false
	if wHi >= uint32(len(d.hasDelta)) {
		wHi = uint32(len(d.hasDelta)) - 1
		clampedHi = true
	}
	for w := wLo; w <= wHi; w++ {
		word := d.hasDelta[w]
		if word == 0 {
			continue
		}
		if w == wLo {
			word &^= (uint64(1) << (lo & 63)) - 1
		}
		if w == wHi && !clampedHi && (hi&63) < 63 {
			word &= (uint64(1) << ((hi & 63) + 1)) - 1
		}
		if word != 0 {
			return true
		}
	}
	return false
}

func (d *DeltaOverlay) outDegreeEstimate(id uint32) uint64 {
	var deg uint64
	if id < d.baseNodeCount && len(d.base.outOffsets) > 0 {
		deg += d.base.outOffsets[id+1] - d.base.outOffsets[id]
	}
	if _, ln, ok := d.addedOutIdx.get(id); ok {
		deg += uint64(ln)
	}
	return deg
}

func (d *DeltaOverlay) inDegreeEstimate(id uint32) uint64 {
	var deg uint64
	if id < d.baseNodeCount && len(d.base.inOffsets) > 0 {
		deg += d.base.inOffsets[id+1] - d.base.inOffsets[id]
	}
	if _, ln, ok := d.addedInIdx.get(id); ok {
		deg += uint64(ln)
	}
	return deg
}

func (d *DeltaOverlay) nodeTreeLinkUnpinned(id uint32) (TreeLink, bool) {
	if id >= d.totalNodeCount {
		return TreeLink{}, false
	}
	if !d.nodeHasDelta(id) {
		return d.base.treeLinks[id], true
	}
	if id >= d.baseNodeCount {
		return d.addedNodes[id-d.baseNodeCount].Tree, true
	}
	if m, ok := d.amendedNodes.get(id); ok {
		return m.Tree, true
	}
	return d.base.treeLinks[id], true
}

// NodeTreeLinkUnpinned returns the effective TreeLink for id without acquiring
// a pin. Caller MUST hold d.Pin(). Zero allocations.
func (d *DeltaOverlay) NodeTreeLinkUnpinned(id uint32) (TreeLink, bool) {
	if d == nil {
		return TreeLink{}, false
	}
	return d.nodeTreeLinkUnpinned(id)
}

// SubtreeUnionIntersectInto runs SubtreeUnionIntersectInto over base + overlay.
func (d *DeltaOverlay) SubtreeUnionIntersectInto(
	anchor, subtreeRoot uint32,
	filter EdgeFilter,
	scratch *IntersectScratch,
	dst []uint32,
) []uint32 {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	return d.base.subtreeUnionIntersectInto(d, anchor, subtreeRoot, filter, scratch, dst)
}

// PPRInto runs deterministic fixed-point Forward-Push PPR over base + overlay.
func (d *DeltaOverlay) PPRInto(
	seeds []uint32,
	cfg PPRConfig,
	scratch *PPRScratch,
	dst []PPRScore,
) []PPRScore {
	if !d.Pin() {
		scratch.ResetStats()
		return dst
	}
	defer d.Unpin()
	return d.base.pprInto(d, seeds, cfg, scratch, dst)
}

// PushPPRInto runs O(1/(alpha*epsilon)) sparse FIFO Forward-Push PPR over base + overlay.
func (d *DeltaOverlay) PushPPRInto(
	seeds []uint32,
	cfg PushPPRConfig,
	scratch *PushPPRScratch,
	dst []PPRScore,
) []PPRScore {
	if !d.Pin() {
		scratch.ResetStats()
		return dst
	}
	defer d.Unpin()
	return scratch.pushInto(d.base, d, seeds, cfg, dst, nil, nil)
}

// TypedWalkInto runs a bounded multi-hop DFA traversal over base + overlay,
// returning the extended hit slice and truncation bitmask.
func (d *DeltaOverlay) TypedWalkInto(
	dfa *WalkDFA,
	seeds []uint32,
	asOf int32,
	scratch *WalkScratch,
	out []WalkHit,
) ([]WalkHit, uint32, error) {
	if !d.Pin() {
		if scratch != nil {
			scratch.lastTruncated = WalkTruncatedNone
			scratch.lastVisits = 0
		}
		return out, WalkTruncatedNone, ErrClosed
	}
	defer d.Unpin()
	return scratch.walkInto(d.base, d, dfa, seeds, asOf, out, nil)
}

// SignedComponentsInto runs Davis clusterability decomposition over the induced
// subgraph on nodes across base + overlay.
func (d *DeltaOverlay) SignedComponentsInto(
	nodes []uint32,
	posEdgeMask, negEdgeMask uint64,
	asOf int32,
	scratch *SignedScratch,
) (SignedResult, error) {
	if !d.Pin() {
		return SignedResult{}, ErrClosed
	}
	defer d.Unpin()
	return scratch.componentsInto(d.base, d, nodes, posEdgeMask, negEdgeMask, asOf, nil)
}

// TraverseTypedInto runs bounded-hop deterministic BFS over base + overlay.
func (d *DeltaOverlay) TraverseTypedInto(
	seeds []uint32,
	maxHops int,
	dir Direction,
	filter EdgeFilter,
	scratch *TraverseScratch,
	dst []uint32,
) []uint32 {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	return TraversePinnedInto(nil, d, seeds, maxHops, dir, filter, scratch, dst)
}

// ShortestPathInto runs Reader.ShortestPathInto over base + overlay live edges
// with the same cost model, tie-break rule, and allocation contract. Because
// the tie-break depends only on the logical edge set, the result equals that
// of a sealed graph holding the same live edges.
func (d *DeltaOverlay) ShortestPathInto(
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weightFn func(CSREdge) uint64,
	scratch *ShortestPathScratch,
	path []uint32,
) ([]uint32, uint64, bool) {
	if !d.Pin() {
		return path, 0, false
	}
	defer d.Unpin()
	return d.base.shortestPathInto(d, src, dst, dir, filter, weightFn, scratch, path)
}

// StronglyConnectedComponentsInto runs Reader.StronglyConnectedComponentsInto
// over base + overlay live edges (sealed edges in CSR order minus tombstones,
// then overlay-added edges), filtering inline without copying adjacency.
func (d *DeltaOverlay) StronglyConnectedComponentsInto(
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	if !d.Pin() {
		return members, append(offsets, 0)
	}
	defer d.Unpin()
	return d.base.stronglyConnectedComponentsInto(d, filter, scratch, members, offsets)
}

// WeaklyConnectedComponentsInto runs Reader.WeaklyConnectedComponentsInto over
// base + overlay live edges; the canonical output is independent of adjacency
// order.
func (d *DeltaOverlay) WeaklyConnectedComponentsInto(
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	if !d.Pin() {
		return members, append(offsets, 0)
	}
	defer d.Unpin()
	return d.base.weaklyConnectedComponentsInto(d, filter, scratch, members, offsets)
}

// Closed reports whether Close has been initiated on d.
func (d *DeltaOverlay) Closed() bool {
	if d == nil {
		return true
	}
	return d.pinState.Load() < 0
}

// Close marks d as closed and releases its teardown hook and base Reader pin
// once all active reader pins on d drain to zero. Subsequent calls are
// idempotent no-ops returning nil.
func (d *DeltaOverlay) Close() error {
	if d == nil {
		return nil
	}
	for {
		cur := d.pinState.Load()
		if cur < 0 {
			return nil
		}
		if d.pinState.CompareAndSwap(cur, cur|readerClosingFlag) {
			if cur == 0 {
				return d.releaseResources()
			}
			return nil
		}
	}
}
