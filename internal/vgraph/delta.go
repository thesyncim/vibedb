package vgraph

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync/atomic"
)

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
	amendedNodes map[uint32]NodeMeta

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
	addedBaseAncExplicit map[uint32]uint32

	// Added adjacency lists keyed by dense NodeID.
	addedOut map[uint32][]CSREdge
	addedIn  map[uint32][]CSREdge

	// Per-EdgeType fixed-width payload schema (inherited from base plus any
	// overlay-configured widths) and canonical shared 3-index payload slices
	// parallel to addedOut / addedIn (allocated only for nodes with payloads).
	payloadWidths    [256]uint8
	addedOutPayloads map[uint32][][]byte
	addedInPayloads  map[uint32][][]byte

	// Added provenance spans (SpanID = base.SpanCount() + index).
	addedSpans []ProvenanceSpan

	// Added contextual 3-ary hyperedges keyed by Context NodeID.
	addedHypers map[uint32][]HyperTuple

	// Explicitly tagged non-contiguous multi-span DocSpans attached to amended
	// or added nodes, plus optional overlay dense doc-ordinal table.
	extraDocSpans  map[uint32][]DocSpanRange
	overlayDocOrds []uint32

	// Optional cold payload overrides keyed by NodeID.
	coldOverrides map[uint32][]byte
}

// DeltaBuilder constructs an immutable DeltaOverlay on top of a sealed base
// Reader or derives a new generation CoW overlay from a parent DeltaOverlay.
//
// A DeltaBuilder holds an active pin on its base Reader from construction until
// Build succeeds (transferring ownership of that pin to the returned
// DeltaOverlay), Build fails (releasing the pin), or Discard is called.
// Callers that abandon a DeltaBuilder without calling Build must call Discard
// to release the base pin.
type DeltaBuilder struct {
	base       *Reader
	baseSHA256 [32]byte
	generation uint64
	onClose    func() error
	built      bool
	basePinned bool

	outTombstones *Tombstones
	inTombstones  *Tombstones
	tombOutCount  u32U64Map

	addedNodes        []NodeMeta
	amendedNodes      map[uint32]NodeMeta
	addedBaseAnc      map[uint32]uint32
	hashEntries       map[uint64]uint32 // KeyHash -> NodeID (or InvalidNodeID for tombstone)
	addedOut          map[uint32][]CSREdge
	addedIn           map[uint32][]CSREdge
	addedEdgeCnt      uint64
	payloadWidths     [256]uint8
	addedEdgeTypeSeen [256]bool
	addedOutPayloads  map[uint32][][]byte
	addedInPayloads   map[uint32][][]byte
	addedSpans        []ProvenanceSpan
	addedHypers       map[uint32][]HyperTuple
	extraDocSpans     map[uint32][]DocSpanRange
	overlayOrds       []uint32
	coldOverrides     map[uint32][]byte
	deltaNodes        map[uint32]struct{}
}

// NewDeltaBuilder pins base, ensures base's full BaseContentSHA256 digest is
// verified, and returns a new DeltaBuilder layered over base.
func NewDeltaBuilder(base *Reader, generation uint64) (*DeltaBuilder, error) {
	if !base.Pin() {
		return nil, ErrClosed
	}
	if err := base.ensureFullSHA256VerifiedPinned(); err != nil {
		base.Unpin()
		return nil, err
	}
	return newDeltaBuilderFromPinnedBase(base, base.BaseContentSHA256(), generation), nil
}

// NewDeltaBuilderWithExpectedBase pins base, verifies its full content SHA-256
// matches expectedBaseSHA256, and returns a new DeltaBuilder.
func NewDeltaBuilderWithExpectedBase(base *Reader, expectedBaseSHA256 [32]byte, generation uint64) (*DeltaBuilder, error) {
	if !base.Pin() {
		return nil, ErrClosed
	}
	if err := base.ensureFullSHA256VerifiedPinned(); err != nil {
		base.Unpin()
		return nil, err
	}
	if base.BaseContentSHA256() != expectedBaseSHA256 {
		base.Unpin()
		return nil, ErrBaseMismatch
	}
	return newDeltaBuilderFromPinnedBase(base, expectedBaseSHA256, generation), nil
}

func newDeltaBuilderFromPinnedBase(base *Reader, sha [32]byte, generation uint64) *DeltaBuilder {
	return &DeltaBuilder{
		base:          base,
		baseSHA256:    sha,
		generation:    generation,
		basePinned:    true,
		outTombstones: (&Tombstones{}).Derive(),
		inTombstones:  (&Tombstones{}).Derive(),
		tombOutCount:  u32U64Map{},
		amendedNodes:  make(map[uint32]NodeMeta),
		addedBaseAnc:  make(map[uint32]uint32),
		hashEntries:   make(map[uint64]uint32),
		addedOut:      make(map[uint32][]CSREdge),
		addedIn:       make(map[uint32][]CSREdge),
		payloadWidths: base.payloadWidths,
		addedHypers:   make(map[uint32][]HyperTuple),
		extraDocSpans: make(map[uint32][]DocSpanRange),
		coldOverrides: make(map[uint32][]byte),
		deltaNodes:    make(map[uint32]struct{}),
	}
}

// DeriveDeltaBuilder starts a new DeltaBuilder derived copy-on-write from an
// immutable parent DeltaOverlay, retaining an independent base pin via
// RetainPinned so chained derivations work cleanly even after base.Close().
//
// Unchanged 4096-bit tombstone chunks are shared with parent without copying;
// overlay metadata maps and delta bitsets are cloned (bounded O(delta + N/64)
// allocations, outside the hot-path 0 B/op contract).
func DeriveDeltaBuilder(parent *DeltaOverlay, generation uint64) (*DeltaBuilder, error) {
	if !parent.Pin() {
		return nil, ErrClosed
	}
	defer parent.Unpin()

	if parent.base == nil || !parent.base.RetainPinned() {
		return nil, ErrClosed
	}
	if err := parent.base.ensureFullSHA256VerifiedPinned(); err != nil {
		parent.base.Unpin()
		return nil, err
	}
	if parent.base.BaseContentSHA256() != parent.baseSHA256 {
		parent.base.Unpin()
		return nil, ErrBaseMismatch
	}

	b := &DeltaBuilder{
		base:          parent.base,
		baseSHA256:    parent.baseSHA256,
		generation:    generation,
		basePinned:    true,
		outTombstones: parent.outTombstones.Derive(),
		inTombstones:  parent.inTombstones.Derive(),
		tombOutCount:  newU32U64Map(parent.tombOutCount.len()),
		addedNodes:    append([]NodeMeta(nil), parent.addedNodes...),
		amendedNodes:  make(map[uint32]NodeMeta, len(parent.amendedNodes)),
		addedBaseAnc:  make(map[uint32]uint32, len(parent.addedBaseAncExplicit)),
		hashEntries:   make(map[uint64]uint32, len(parent.hashDelta)),
		addedOut:      make(map[uint32][]CSREdge, len(parent.addedOut)),
		addedIn:       make(map[uint32][]CSREdge, len(parent.addedIn)),
		payloadWidths: parent.payloadWidths,
		addedSpans:    append([]ProvenanceSpan(nil), parent.addedSpans...),
		addedHypers:   make(map[uint32][]HyperTuple, len(parent.addedHypers)),
		extraDocSpans: make(map[uint32][]DocSpanRange, len(parent.extraDocSpans)),
		overlayOrds:   append([]uint32(nil), parent.overlayDocOrds...),
		coldOverrides: make(map[uint32][]byte, len(parent.coldOverrides)),
		deltaNodes:    make(map[uint32]struct{}),
	}

	parent.tombOutCount.forEach(func(id uint32, cnt uint64) {
		b.tombOutCount.set(id, cnt)
	})
	for id, m := range parent.amendedNodes {
		b.amendedNodes[id] = m
		b.deltaNodes[id] = struct{}{}
	}
	for i := range parent.addedNodes {
		b.deltaNodes[parent.baseNodeCount+uint32(i)] = struct{}{}
	}
	for id, anc := range parent.addedBaseAncExplicit {
		b.addedBaseAnc[id] = anc
	}
	for _, sl := range parent.hashDelta {
		if sl.KeyHash != 0 {
			b.hashEntries[sl.KeyHash] = sl.NodeID
		}
	}
	for id, edges := range parent.addedOut {
		b.addedOut[id] = append([]CSREdge(nil), edges...)
		b.addedEdgeCnt += uint64(len(edges))
		b.deltaNodes[id] = struct{}{}
		for _, e := range edges {
			b.addedEdgeTypeSeen[e.Type] = true
		}
	}
	for id, edges := range parent.addedIn {
		b.addedIn[id] = append([]CSREdge(nil), edges...)
		b.deltaNodes[id] = struct{}{}
	}
	if len(parent.addedOutPayloads) > 0 {
		b.addedOutPayloads = make(map[uint32][][]byte, len(parent.addedOutPayloads))
		for id, ps := range parent.addedOutPayloads {
			b.addedOutPayloads[id] = append([][]byte(nil), ps...)
		}
	}
	if len(parent.addedInPayloads) > 0 {
		b.addedInPayloads = make(map[uint32][][]byte, len(parent.addedInPayloads))
		for id, ps := range parent.addedInPayloads {
			b.addedInPayloads[id] = append([][]byte(nil), ps...)
		}
	}
	for id, hypers := range parent.addedHypers {
		b.addedHypers[id] = append([]HyperTuple(nil), hypers...)
		b.deltaNodes[id] = struct{}{}
	}
	for id, sps := range parent.extraDocSpans {
		b.extraDocSpans[id] = append([]DocSpanRange(nil), sps...)
		b.deltaNodes[id] = struct{}{}
	}
	for id, blob := range parent.coldOverrides {
		b.coldOverrides[id] = blob
		b.deltaNodes[id] = struct{}{}
	}
	for w, word := range parent.hasDelta {
		for word != 0 {
			bit := uint32(bits.TrailingZeros64(word))
			b.deltaNodes[uint32(w)<<6|bit] = struct{}{}
			word &= word - 1
		}
	}
	return b, nil
}

// Discard abandons an unbuilt DeltaBuilder and releases its held pin on the
// base Reader. Subsequent calls to Discard are safe no-ops; mutations or Build
// after Discard return ErrAlreadySealed. Calling Discard after a successful
// Build is a safe no-op.
func (b *DeltaBuilder) Discard() {
	if b == nil {
		return
	}
	b.built = true
	if b.basePinned && b.base != nil {
		b.basePinned = false
		b.base.Unpin()
	}
}

func (b *DeltaBuilder) active() bool {
	return b != nil && !b.built && b.basePinned && b.base != nil
}

func (b *DeltaBuilder) totalNodes() uint32 {
	return b.base.header.NodeCount + uint32(len(b.addedNodes))
}

func (b *DeltaBuilder) totalSpans() uint32 {
	return b.base.header.SpanCount + uint32(len(b.addedSpans))
}

func (b *DeltaBuilder) currentNodeMeta(id uint32) (NodeMeta, bool) {
	baseN := b.base.header.NodeCount
	if id >= b.totalNodes() {
		return NodeMeta{}, false
	}
	if id >= baseN {
		return b.addedNodes[id-baseN], true
	}
	if m, ok := b.amendedNodes[id]; ok {
		return m, true
	}
	// b owns a live pin on b.base while active.
	return NodeMeta{
		KeyHash:   b.base.keyHashes[id],
		ID:        id,
		ScopeMask: b.base.scopeMasks[id],
		FromDay:   b.base.fromDays[id],
		ToDay:     b.base.toDays[id],
		Flags:     b.base.flags[id],
		Kind:      b.base.kinds[id],
		Tree:      b.base.treeLinks[id],
	}, true
}

func (b *DeltaBuilder) activeHashOwner(keyHash uint64) (uint32, bool) {
	if keyHash == 0 {
		return InvalidNodeID, false
	}
	if id, ok := b.hashEntries[keyHash]; ok {
		if id == InvalidNodeID {
			return InvalidNodeID, false
		}
		return id, true
	}
	return b.base.lookupByHashUnpinned(keyHash)
}

// SetOnClose attaches an optional teardown hook invoked once when Close runs.
func (b *DeltaBuilder) SetOnClose(fn func() error) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	b.onClose = fn
	return nil
}

// AddNode appends a new node to the overlay generation and assigns its dense NodeID.
func (b *DeltaBuilder) AddNode(meta NodeMeta) (uint32, error) {
	if !b.active() {
		return InvalidNodeID, ErrAlreadySealed
	}
	total := uint64(b.base.header.NodeCount) + uint64(len(b.addedNodes))
	if total >= uint64(InvalidNodeID) {
		return InvalidNodeID, fmt.Errorf("%w: node capacity exhausted", ErrInvalidNodeID)
	}
	id := uint32(total)
	if meta.KeyHash != 0 {
		if owner, exists := b.activeHashOwner(meta.KeyHash); exists {
			return InvalidNodeID, fmt.Errorf("%w: 0x%x already owned by node %d", ErrDuplicateKeyHash, meta.KeyHash, owner)
		}
		b.hashEntries[meta.KeyHash] = id
	}
	meta.ID = id
	if meta.Tree == (TreeLink{}) {
		meta.Tree = TreeLink{Parent: InvalidNodeID, SubtreeEnd: id}
	}
	b.addedNodes = append(b.addedNodes, meta)
	b.deltaNodes[id] = struct{}{}
	return id, nil
}

// SetAddedNodeBaseAncestor logically attaches an overlay-added node (addedID >=
// base.NodeCount()) under ancestorID without renumbering the sealed base tree.
// ancestorID may be either a sealed base node (< base.NodeCount()) or another
// overlay-added node whose logical parent chain resolves to a base node at
// Build time.
//
// At Build time, every overlay-added node's parent chain (explicit
// SetAddedNodeBaseAncestor taking precedence over TreeLink.Parent) is resolved
// uniformly regardless of whether unrelated nodes have explicit attachments.
// DeriveDeltaBuilder preserves all explicit attachments across copy-on-write
// generations. Because DeltaOverlay has no standalone binary wire format,
// callers compacting a DeltaOverlay into a fresh Builder should reconstruct
// pre-order TreeLink hierarchies using NodeMeta(id).Tree.Parent for base nodes
// and AddedNodeParent(id) / AddedNodeBaseAncestor(id) for overlay-added nodes.
//
// Passing ancestorID == InvalidNodeID clears any explicit attachment on addedID.
func (b *DeltaBuilder) SetAddedNodeBaseAncestor(addedID, ancestorID uint32) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	if addedID < baseN || addedID >= totalN {
		return fmt.Errorf("%w: added node %d outside overlay range [%d, %d)",
			ErrInvalidNodeID, addedID, baseN, totalN)
	}
	if ancestorID == InvalidNodeID {
		delete(b.addedBaseAnc, addedID)
		return nil
	}
	if ancestorID >= totalN {
		return fmt.Errorf("%w: ancestor %d outside node range [0, %d)",
			ErrInvalidNodeID, ancestorID, totalN)
	}
	if ancestorID == addedID {
		return fmt.Errorf("%w: added node %d cannot be its own ancestor", ErrInvalidTree, addedID)
	}
	b.addedBaseAnc[addedID] = ancestorID
	b.deltaNodes[addedID] = struct{}{}
	return nil
}

// AmendNode replaces hot metadata and TreeLink for an existing base or overlay
// node, automatically maintaining the hash-index delta when KeyHash changes.
func (b *DeltaBuilder) AmendNode(id uint32, meta NodeMeta) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	old, ok := b.currentNodeMeta(id)
	if !ok {
		return fmt.Errorf("%w: node %d out of range [0, %d)", ErrInvalidNodeID, id, b.totalNodes())
	}
	if meta.KeyHash != 0 && meta.KeyHash != old.KeyHash {
		if owner, exists := b.activeHashOwner(meta.KeyHash); exists && owner != id {
			return fmt.Errorf("%w: 0x%x already owned by node %d", ErrDuplicateKeyHash, meta.KeyHash, owner)
		}
	}
	if old.KeyHash != 0 && old.KeyHash != meta.KeyHash {
		b.hashEntries[old.KeyHash] = InvalidNodeID
	}
	if meta.KeyHash != 0 {
		b.hashEntries[meta.KeyHash] = id
	}
	meta.ID = id
	if meta.Tree == (TreeLink{}) {
		meta.Tree = old.Tree
	}
	baseN := b.base.header.NodeCount
	if id >= baseN {
		b.addedNodes[id-baseN] = meta
	} else {
		b.amendedNodes[id] = meta
	}
	b.deltaNodes[id] = struct{}{}
	return nil
}

// SetColdRecord overrides the cold payload bytes for node id.
func (b *DeltaBuilder) SetColdRecord(id uint32, payload []byte) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if id >= b.totalNodes() {
		return fmt.Errorf("%w: node %d out of range", ErrInvalidNodeID, id)
	}
	var cp []byte
	if len(payload) > 0 {
		cp = make([]byte, len(payload))
		copy(cp, payload)
		cp = cp[:len(cp):len(cp)]
	}
	b.coldOverrides[id] = cp
	b.deltaNodes[id] = struct{}{}
	return nil
}

func (b *DeltaBuilder) validateDocSpanRange(id uint32, span DocSpanRange) error {
	if span.Count == 0 {
		return nil
	}
	if uint64(span.Start)+uint64(span.Count) > uint64(math.MaxUint32) {
		return fmt.Errorf("%w: node %d doc span [%d,+%d) overflows uint32",
			ErrInvalidTree, id, span.Start, span.Count)
	}
	baseDocLen := uint64(b.base.header.DocSpanCount)
	switch span.Source {
	case DocSpanSourceBaseTable:
		if baseDocLen == 0 || uint64(span.Start)+uint64(span.Count) > baseDocLen {
			return fmt.Errorf("%w: node %d base-table doc span [%d,+%d) out of bounds (table=%d)",
				ErrInvalidTree, id, span.Start, span.Count, baseDocLen)
		}
	case DocSpanSourceOverlayTable:
		ovLen := uint64(len(b.overlayOrds))
		if uint64(span.Start)+uint64(span.Count) > ovLen {
			return fmt.Errorf("%w: node %d overlay-table doc span [%d,+%d) out of bounds (table=%d)",
				ErrInvalidTree, id, span.Start, span.Count, ovLen)
		}
	case DocSpanSourceImplicit:
		if baseDocLen > 0 {
			return fmt.Errorf("%w: node %d cannot mix implicit doc span with base doc-span table", ErrInvalidTree, id)
		}
		if span.Count > MaxImplicitDocSpanCount {
			return fmt.Errorf("%w: node %d implicit doc span count %d exceeds limit %d",
				ErrInvalidTree, id, span.Count, MaxImplicitDocSpanCount)
		}
	default:
		return fmt.Errorf("%w: node %d unknown doc span source %d", ErrInvalidTree, id, span.Source)
	}
	return nil
}

// AppendDocSpan attaches an explicitly tagged non-contiguous DocSpanRange to
// an amended or added node, validating bounds against its declared Source.
func (b *DeltaBuilder) AppendDocSpan(id uint32, span DocSpanRange) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if id >= b.totalNodes() {
		return fmt.Errorf("%w: node %d out of range", ErrInvalidNodeID, id)
	}
	if span.Count == 0 {
		return nil
	}
	if err := b.validateDocSpanRange(id, span); err != nil {
		return err
	}
	b.extraDocSpans[id] = append(b.extraDocSpans[id], span)
	b.deltaNodes[id] = struct{}{}
	return nil
}

// AppendDocOrds appends explicit dense document ordinals to the overlay's own
// DocSpanSourceOverlayTable table and attaches the resulting DocSpanRange to id.
func (b *DeltaBuilder) AppendDocOrds(id uint32, docOrds []uint32) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if id >= b.totalNodes() {
		return fmt.Errorf("%w: node %d out of range", ErrInvalidNodeID, id)
	}
	if len(docOrds) == 0 {
		return nil
	}
	start := uint64(len(b.overlayOrds))
	if start+uint64(len(docOrds)) > uint64(math.MaxUint32) {
		return ErrTooLarge
	}
	b.overlayOrds = append(b.overlayOrds, docOrds...)
	b.extraDocSpans[id] = append(b.extraDocSpans[id], DocSpanRange{
		Start:  uint32(start),
		Count:  uint32(len(docOrds)),
		Source: DocSpanSourceOverlayTable,
	})
	b.deltaNodes[id] = struct{}{}
	return nil
}

// AddSpan appends a provenance span (StartByte <= EndByte) in the overlay
// generation and returns its SpanID.
func (b *DeltaBuilder) AddSpan(sp ProvenanceSpan) (uint32, error) {
	if !b.active() {
		return InvalidSpanID, ErrAlreadySealed
	}
	if sp.StartByte > sp.EndByte {
		return InvalidSpanID, fmt.Errorf("%w: span start %d > end %d", ErrCorrupt, sp.StartByte, sp.EndByte)
	}
	total := uint64(b.base.header.SpanCount) + uint64(len(b.addedSpans))
	if total >= uint64(InvalidSpanID) {
		return InvalidSpanID, fmt.Errorf("%w: span capacity exhausted", ErrInvalidSpanID)
	}
	id := uint32(total)
	b.addedSpans = append(b.addedSpans, sp)
	return id, nil
}

// SetEdgePayloadWidth configures the fixed opaque payload width [0, MaxEdgePayloadWidth]
// for edgeType in the overlay generation. It rejects conflicting changes against
// any non-zero width on the sealed base Reader, rejects 0 -> N transitions when
// the sealed base Reader already contains edges of edgeType, and rejects changes
// after overlay edges of edgeType have already been added.
func (b *DeltaBuilder) SetEdgePayloadWidth(edgeType uint8, width uint8) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if width > MaxEdgePayloadWidth {
		return fmt.Errorf("%w: edge type %d width %d > %d",
			ErrInvalidPayloadWidth, edgeType, width, MaxEdgePayloadWidth)
	}
	if b.payloadWidths[edgeType] == width {
		return nil
	}
	if baseW := b.base.PayloadWidth(edgeType); baseW != 0 && width != baseW {
		return fmt.Errorf("%w: edge type %d width %d conflicts with base width %d",
			ErrInvalidPayloadWidth, edgeType, width, baseW)
	}
	if width > 0 && b.base.PayloadWidth(edgeType) == 0 && b.base.HasEdgeType(edgeType) {
		return fmt.Errorf("%w: edge type %d already has base edges with width 0",
			ErrInvalidPayloadWidth, edgeType)
	}
	if b.addedEdgeTypeSeen[edgeType] {
		return fmt.Errorf("%w: edge type %d already has overlay edges with width %d",
			ErrInvalidPayloadWidth, edgeType, b.payloadWidths[edgeType])
	}
	b.payloadWidths[edgeType] = width
	return nil
}

// AddEdge records a directed edge (src -> e.Target) and its reverse incoming
// edge (Target = src) in the overlay generation. Fails closed with
// ErrInvalidPayloadWidth if e.Type has a non-zero configured payload width;
// use AddEdgeWithPayload or UpsertEdgeWithPayload instead.
func (b *DeltaBuilder) AddEdge(src uint32, e CSREdge) error {
	return b.AddEdgeWithPayload(src, e, nil)
}

func (b *DeltaBuilder) validateEdgeAndPayload(src uint32, e CSREdge, payload []byte) ([]byte, error) {
	if !b.active() {
		return nil, ErrAlreadySealed
	}
	n := b.totalNodes()
	if src >= n || e.Target >= n {
		return nil, fmt.Errorf("%w: edge (%d -> %d) nodes=%d", ErrInvalidNodeID, src, e.Target, n)
	}
	if e.Span != InvalidSpanID && e.Span >= b.totalSpans() {
		return nil, fmt.Errorf("%w: edge span %d >= %d", ErrInvalidSpanID, e.Span, b.totalSpans())
	}
	if len(payload) > int(MaxEdgePayloadWidth) {
		return nil, fmt.Errorf("%w: edge type %d payload length %d > %d",
			ErrInvalidPayloadWidth, e.Type, len(payload), MaxEdgePayloadWidth)
	}
	want := int(b.payloadWidths[e.Type])
	if len(payload) != want {
		return nil, fmt.Errorf("%w: edge type %d payload length %d != configured width %d",
			ErrInvalidPayloadWidth, e.Type, len(payload), want)
	}
	if want == 0 {
		return nil, nil
	}
	cp := make([]byte, want)
	copy(cp, payload)
	return cp[:want:want], nil
}

func setPayloadSlot(m *map[uint32][][]byte, id uint32, idx, total int, cp []byte) {
	if *m == nil {
		*m = make(map[uint32][][]byte)
	}
	ps := (*m)[id]
	if cap(ps) < total {
		newCap := max(total, len(ps)*2)
		padded := make([][]byte, total, newCap)
		copy(padded, ps)
		ps = padded
	} else if len(ps) < total {
		clear(ps[len(ps):total])
		ps = ps[:total]
	}
	ps[idx] = cp
	(*m)[id] = ps
}

func (b *DeltaBuilder) appendOverlayEdge(src uint32, e CSREdge, cp []byte) {
	outIdx := len(b.addedOut[src])
	inIdx := len(b.addedIn[e.Target])
	b.addedOut[src] = append(b.addedOut[src], e)
	rev := e
	rev.Target = src
	b.addedIn[e.Target] = append(b.addedIn[e.Target], rev)
	if len(cp) > 0 {
		setPayloadSlot(&b.addedOutPayloads, src, outIdx, outIdx+1, cp)
		setPayloadSlot(&b.addedInPayloads, e.Target, inIdx, inIdx+1, cp)
	} else {
		if b.addedOutPayloads != nil && b.addedOutPayloads[src] != nil {
			b.addedOutPayloads[src] = append(b.addedOutPayloads[src], nil)
		}
		if b.addedInPayloads != nil && b.addedInPayloads[e.Target] != nil {
			b.addedInPayloads[e.Target] = append(b.addedInPayloads[e.Target], nil)
		}
	}
	b.addedEdgeTypeSeen[e.Type] = true
	b.addedEdgeCnt++
	b.deltaNodes[src] = struct{}{}
	b.deltaNodes[e.Target] = struct{}{}
}

// AddEdgeWithPayload records a directed edge (src -> e.Target) along with its
// fixed-width opaque payload and mirrors both into incoming adjacency.
// len(payload) must strictly match the configured width for e.Type (and <= 64 B);
// mismatches fail closed with ErrInvalidPayloadWidth.
func (b *DeltaBuilder) AddEdgeWithPayload(src uint32, e CSREdge, payload []byte) error {
	cp, err := b.validateEdgeAndPayload(src, e, payload)
	if err != nil {
		return err
	}
	b.appendOverlayEdge(src, e, cp)
	return nil
}

// UpsertEdgeWithPayload replaces the payload of the first live edge matching
// (src, e) or inserts a new overlay edge if no matching edge exists.
//   - If an overlay-added edge from src equals e, its payload is replaced in
//     both outgoing and incoming overlay views without duplicating the edge.
//   - Otherwise, if a live sealed base edge from src equals e, that base edge
//     (and its mirror incoming edge) is tombstoned and replaced with an overlay
//     edge carrying payload.
//   - Otherwise, a new overlay edge with payload is appended.
func (b *DeltaBuilder) UpsertEdgeWithPayload(src uint32, e CSREdge, payload []byte) error {
	cp, err := b.validateEdgeAndPayload(src, e, payload)
	if err != nil {
		return err
	}
	out := b.addedOut[src]
	for outIdx := range out {
		if out[outIdx] != e {
			continue
		}
		revWant := e
		revWant.Target = src
		in := b.addedIn[e.Target]
		inIdx := -1
		for j := range in {
			if in[j] == revWant {
				inIdx = j
				break
			}
		}
		if inIdx < 0 {
			return fmt.Errorf("%w: missing mirror overlay in-edge for src=%d target=%d", ErrCorrupt, src, e.Target)
		}
		if len(cp) > 0 {
			setPayloadSlot(&b.addedOutPayloads, src, outIdx, len(out), cp)
			setPayloadSlot(&b.addedInPayloads, e.Target, inIdx, len(in), cp)
		}
		b.deltaNodes[src] = struct{}{}
		b.deltaNodes[e.Target] = struct{}{}
		return nil
	}

	if src < b.base.header.NodeCount && len(b.base.outOffsets) > 0 {
		start := b.base.outOffsets[src]
		end := b.base.outOffsets[src+1]
		for pos := start; pos < end; pos++ {
			if !b.outTombstones.Has(pos) && b.base.outEdges[pos] == e {
				if len(cp) == 0 {
					return nil
				}
				if err := b.TombstoneBaseEdge(src, pos); err != nil {
					return err
				}
				b.appendOverlayEdge(src, e, cp)
				return nil
			}
		}
	}

	b.appendOverlayEdge(src, e, cp)
	return nil
}

// RemoveAddedEdgeMatching removes the first overlay-added outgoing edge from
// src equal to e along with its matching mirror entry in the overlay incoming
// adjacency of e.Target. It only removes overlay-added edges (use
// TombstoneBaseEdgeMatching for sealed base edges) and preserves insertion
// order of remaining overlay edges.
func (b *DeltaBuilder) RemoveAddedEdgeMatching(src uint32, e CSREdge) (bool, error) {
	if !b.active() {
		return false, ErrAlreadySealed
	}
	n := b.totalNodes()
	if src >= n || e.Target >= n {
		return false, fmt.Errorf("%w: edge (%d -> %d) nodes=%d", ErrInvalidNodeID, src, e.Target, n)
	}
	out := b.addedOut[src]
	outIdx := -1
	for i := range out {
		if out[i] == e {
			outIdx = i
			break
		}
	}
	if outIdx < 0 {
		return false, nil
	}
	revWant := e
	revWant.Target = src
	in := b.addedIn[e.Target]
	inIdx := -1
	for i := range in {
		if in[i] == revWant {
			inIdx = i
			break
		}
	}
	if inIdx < 0 {
		return false, fmt.Errorf("%w: missing mirror overlay in-edge for src=%d target=%d", ErrCorrupt, src, e.Target)
	}
	// Non-aliasing removal (belt-and-suspenders on top of DeriveDeltaBuilder's deep copy).
	if len(out) == 1 {
		delete(b.addedOut, src)
		delete(b.addedOutPayloads, src)
	} else {
		b.addedOut[src] = slices.Concat(out[:outIdx], out[outIdx+1:])
		if ps := b.addedOutPayloads[src]; outIdx < len(ps) {
			b.addedOutPayloads[src] = slices.Concat(ps[:outIdx], ps[outIdx+1:])
		}
	}
	if len(in) == 1 {
		delete(b.addedIn, e.Target)
		delete(b.addedInPayloads, e.Target)
	} else {
		b.addedIn[e.Target] = slices.Concat(in[:inIdx], in[inIdx+1:])
		if ps := b.addedInPayloads[e.Target]; inIdx < len(ps) {
			b.addedInPayloads[e.Target] = slices.Concat(ps[:inIdx], ps[inIdx+1:])
		}
	}
	if b.addedEdgeCnt > 0 {
		b.addedEdgeCnt--
	}
	b.deltaNodes[src] = struct{}{}
	b.deltaNodes[e.Target] = struct{}{}
	return true, nil
}

// TombstoneBaseEdge atomically tombstones base OutEdges[baseOutPos] belonging
// to src and its exact k-th rank mirror entry in base InEdges[target] (matching
// parallel duplicate edges by rank so DirIn order equals a compacted reseal).
// Returns ErrCorrupt if the mirror incoming edge is missing.
func (b *DeltaBuilder) TombstoneBaseEdge(src uint32, baseOutPos uint64) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	// b owns a live pin on b.base while active.
	if src >= b.base.header.NodeCount || len(b.base.outOffsets) == 0 {
		return fmt.Errorf("%w: src=%d not in base", ErrInvalidEdgeOrdinal, src)
	}
	start := b.base.outOffsets[src]
	end := b.base.outOffsets[src+1]
	if baseOutPos < start || baseOutPos >= end {
		return fmt.Errorf("%w: src=%d pos=%d range=[%d,%d)", ErrInvalidEdgeOrdinal, src, baseOutPos, start, end)
	}
	if b.outTombstones.Has(baseOutPos) {
		return nil
	}

	e := b.base.outEdges[baseOutPos]
	target := e.Target
	if target >= b.base.header.NodeCount || len(b.base.inOffsets) == 0 {
		return fmt.Errorf("%w: mirror target %d out of range", ErrCorrupt, target)
	}

	// Count the 0-based rank of baseOutPos among identical parallel out-edges
	// in [start, baseOutPos). Because Builder emits InEdges in canonical
	// (src ASC, out-edge index ASC) order, the exact mirror is the same-rank
	// occurrence of revWant in base.inEdges[inStart:inEnd].
	var rank uint64
	for pos := start; pos < baseOutPos; pos++ {
		if b.base.outEdges[pos] == e {
			rank++
		}
	}

	revWant := e
	revWant.Target = src
	inStart := b.base.inOffsets[target]
	inEnd := b.base.inOffsets[target+1]
	var seenRank uint64
	var matchedIn uint64
	foundMirror := false
	for inPos := inStart; inPos < inEnd; inPos++ {
		if b.base.inEdges[inPos] == revWant {
			if seenRank == rank {
				if b.inTombstones.Has(inPos) {
					return fmt.Errorf("%w: mirror in-edge already tombstoned for src=%d target=%d pos=%d", ErrCorrupt, src, target, baseOutPos)
				}
				matchedIn = inPos
				foundMirror = true
				break
			}
			seenRank++
		}
	}
	if !foundMirror {
		return fmt.Errorf("%w: missing mirror in-edge for src=%d target=%d pos=%d", ErrCorrupt, src, target, baseOutPos)
	}

	b.outTombstones.Set(baseOutPos)
	b.inTombstones.Set(matchedIn)
	b.tombOutCount.inc(src)
	b.deltaNodes[src] = struct{}{}
	b.deltaNodes[target] = struct{}{}
	return nil
}

// TombstoneBaseEdgeMatching finds the first live sealed base outgoing edge from
// src equal to e and atomically tombstones both its Out and mirror In ordinals.
func (b *DeltaBuilder) TombstoneBaseEdgeMatching(src uint32, e CSREdge) (bool, error) {
	if !b.active() {
		return false, ErrAlreadySealed
	}
	if src >= b.base.header.NodeCount || len(b.base.outOffsets) == 0 {
		return false, fmt.Errorf("%w: src=%d not in base", ErrInvalidNodeID, src)
	}
	start := b.base.outOffsets[src]
	end := b.base.outOffsets[src+1]
	for pos := start; pos < end; pos++ {
		if !b.outTombstones.Has(pos) && b.base.outEdges[pos] == e {
			if err := b.TombstoneBaseEdge(src, pos); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	return false, nil
}

// AddHyper records a 3-ary contextual hyperedge indexed by h.Context.
func (b *DeltaBuilder) AddHyper(h HyperTuple) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	n := b.totalNodes()
	if h.Context >= n || h.Subject >= n || h.Object >= n {
		return fmt.Errorf("%w: hyper (%d,%d,%d) nodes=%d", ErrInvalidNodeID, h.Context, h.Subject, h.Object, n)
	}
	if h.Span != InvalidSpanID && h.Span >= b.totalSpans() {
		return fmt.Errorf("%w: hyper span %d >= %d", ErrInvalidSpanID, h.Span, b.totalSpans())
	}
	b.addedHypers[h.Context] = append(b.addedHypers[h.Context], h)
	b.deltaNodes[h.Context] = struct{}{}
	return nil
}

func (b *DeltaBuilder) validateOverlayTreesAndDocSpans() error {
	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	baseDocLen := uint64(b.base.header.DocSpanCount)

	baseHierarchyChanged := false
	for id, m := range b.amendedNodes {
		if id >= baseN {
			return fmt.Errorf("%w: amended node %d >= base %d", ErrInvalidNodeID, id, baseN)
		}
		orig := b.base.treeLinks[id]
		if m.Tree.Parent != orig.Parent || m.Tree.SubtreeEnd != orig.SubtreeEnd {
			baseHierarchyChanged = true
		}
		if err := validateTreeDocSpan(id, m.Tree, baseDocLen); err != nil {
			return err
		}
	}

	if baseHierarchyChanged {
		if err := validatePreOrderRange(0, totalN, func(i uint32) TreeLink {
			if i >= baseN {
				return b.addedNodes[i-baseN].Tree
			}
			if m, ok := b.amendedNodes[i]; ok {
				return m.Tree
			}
			return b.base.treeLinks[i]
		}, baseDocLen); err != nil {
			return err
		}
	} else if len(b.addedNodes) > 0 {
		if err := validatePreOrderRange(baseN, totalN, func(i uint32) TreeLink {
			return b.addedNodes[i-baseN].Tree
		}, baseDocLen); err != nil {
			return err
		}
	}

	for id, spans := range b.extraDocSpans {
		if id >= totalN {
			return fmt.Errorf("%w: doc spans on invalid node %d", ErrInvalidNodeID, id)
		}
		for _, sp := range spans {
			if err := b.validateDocSpanRange(id, sp); err != nil {
				return err
			}
		}
	}
	for addedID, ancID := range b.addedBaseAnc {
		if addedID < baseN || addedID >= totalN {
			return fmt.Errorf("%w: added node %d outside overlay range [%d, %d)",
				ErrInvalidNodeID, addedID, baseN, totalN)
		}
		if ancID >= totalN {
			return fmt.Errorf("%w: ancestor %d outside node range [0, %d)",
				ErrInvalidNodeID, ancID, totalN)
		}
		if ancID == addedID {
			return fmt.Errorf("%w: added node %d cannot be its own ancestor", ErrInvalidTree, addedID)
		}
	}
	return nil
}

// resolveAddedAncestors uniformly resolves every overlay-added node's logical
// parent chain (explicit SetAddedNodeBaseAncestor taking precedence over
// TreeLink.Parent) up to its nearest sealed base ancestor (< baseN), rejecting
// cycles and dangling explicit attachments in O(len(addedNodes)) time.
//
// Resolution runs unconditionally whenever overlay-added nodes exist so
// attaching an unrelated node never changes the resolved ancestor of any other
// added node.
func (b *DeltaBuilder) resolveAddedAncestors() (baseAnc []uint32, parentArr []uint32, hasBaseAnc bool, err error) {
	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	numAdded := len(b.addedNodes)
	if numAdded == 0 {
		return nil, nil, false, nil
	}
	resolvedArr := make([]uint32, numAdded)
	for i := range resolvedArr {
		resolvedArr[i] = InvalidNodeID
	}
	if len(b.addedBaseAnc) > 0 {
		parentArr = make([]uint32, numAdded)
		for i := range numAdded {
			id := baseN + uint32(i)
			if p, ok := b.addedBaseAnc[id]; ok {
				parentArr[i] = p
			} else {
				parentArr[i] = b.addedNodes[i].Tree.Parent
			}
		}
	}
	state := make([]uint8, numAdded) // 0=unvisited, 1=visiting, 2=resolved
	chain := make([]uint32, 0, 16)

	for i := range numAdded {
		if state[i] == 2 {
			continue
		}
		chain = chain[:0]
		cur := baseN + uint32(i)
		resolved := InvalidNodeID
		mustReachBase := false
		for {
			idx := cur - baseN
			if state[idx] == 2 {
				resolved = resolvedArr[idx]
				break
			}
			if state[idx] == 1 {
				return nil, nil, false, fmt.Errorf("%w: cycle in added node ancestor chain at node %d", ErrInvalidTree, cur)
			}
			state[idx] = 1
			chain = append(chain, idx)

			parent, hasExplicit := b.addedBaseAnc[cur]
			if hasExplicit {
				mustReachBase = true
			} else {
				parent = b.addedNodes[idx].Tree.Parent
			}
			if parent == InvalidNodeID {
				resolved = InvalidNodeID
				break
			}
			if parent < baseN {
				resolved = parent
				break
			}
			if parent >= totalN {
				return nil, nil, false, fmt.Errorf("%w: added node %d ancestor %d out of range [0, %d)",
					ErrInvalidNodeID, cur, parent, totalN)
			}
			cur = parent
		}
		if mustReachBase && resolved == InvalidNodeID {
			return nil, nil, false, fmt.Errorf("%w: added node %d ancestor chain does not reach a base node",
				ErrInvalidTree, baseN+uint32(i))
		}
		if resolved != InvalidNodeID {
			hasBaseAnc = true
		}
		for _, idx := range chain {
			resolvedArr[idx] = resolved
			state[idx] = 2
		}
	}
	if !hasBaseAnc {
		return nil, nil, false, nil
	}
	return resolvedArr, parentArr, true, nil
}

// Build validates BaseContentSHA256 binding, overlay TreeLinks, ancestor
// attachments, and DocSpans, transfers ownership of b's base Reader pin to the
// returned immutable DeltaOverlay, and marks b sealed. If validation fails, b
// is discarded and its base pin is released immediately.
func (b *DeltaBuilder) Build() (*DeltaOverlay, error) {
	if !b.active() {
		return nil, ErrAlreadySealed
	}
	// Release base pin automatically on any error path.
	committed := false
	defer func() {
		if !committed {
			b.Discard()
		}
	}()

	if err := b.base.ensureFullSHA256VerifiedPinned(); err != nil {
		return nil, err
	}
	if b.base.BaseContentSHA256() != b.baseSHA256 {
		return nil, ErrBaseMismatch
	}
	if err := b.validateOverlayTreesAndDocSpans(); err != nil {
		return nil, err
	}
	// Resolve and validate all added-node ancestor chains before allocating
	// hash and degree tables so invalid ancestor graphs fail fast.
	addedNodeBaseAnc, addedNodeParent, hasBaseAnc, err := b.resolveAddedAncestors()
	if err != nil {
		return nil, err
	}

	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	var hasDelta []uint64
	var liveOutDeg u32U64Map
	if len(b.deltaNodes) > 0 && totalN > 0 {
		words := (uint64(totalN) + 63) >> 6
		hasDelta = make([]uint64, words)
		liveOutDeg = newU32U64Map(len(b.deltaNodes))
		for id := range b.deltaNodes {
			if id >= totalN {
				continue
			}
			hasDelta[id>>6] |= uint64(1) << (id & 63)
			var deg uint64
			if id < baseN && len(b.base.outOffsets) > 0 {
				baseDeg := b.base.outOffsets[id+1] - b.base.outOffsets[id]
				dead := b.tombOutCount.get(id)
				if baseDeg >= dead {
					deg = baseDeg - dead
				}
			}
			deg += uint64(len(b.addedOut[id]))
			liveOutDeg.set(id, deg)
		}
	}

	var hashDelta []HashSlot
	var hashDeltaMask uint64
	if len(b.hashEntries) > 0 {
		capU32, err := computeHashCap(len(b.hashEntries))
		if err != nil {
			return nil, err
		}
		hashDelta = make([]HashSlot, capU32)
		hashDeltaMask = uint64(capU32 - 1)
		keys := make([]uint64, 0, len(b.hashEntries))
		for k := range b.hashEntries {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		seed := b.base.HashSeed()
		for _, k := range keys {
			idx := hashSlotStart(seed, k, hashDeltaMask)
			for hashDelta[idx].KeyHash != 0 {
				idx = (idx + 1) & hashDeltaMask
			}
			hashDelta[idx] = HashSlot{
				KeyHash: k,
				NodeID:  b.hashEntries[k],
			}
		}
	}

	baseEdges := b.base.header.OutEdgeCount
	deadOut := b.outTombstones.Count()
	var liveEdges uint64
	if baseEdges >= deadOut {
		liveEdges = baseEdges - deadOut + b.addedEdgeCnt
	} else {
		liveEdges = b.addedEdgeCnt
	}

	var (
		addedByBaseAnc       []addedAncestorEntry
		addedBaseAncExplicit map[uint32]uint32
	)
	if hasBaseAnc {
		for i, anc := range addedNodeBaseAnc {
			if anc == InvalidNodeID {
				continue
			}
			addedByBaseAnc = append(addedByBaseAnc, addedAncestorEntry{
				baseAncestor: anc,
				nodeID:       baseN + uint32(i),
			})
		}
		if len(addedByBaseAnc) == 0 {
			addedNodeBaseAnc = nil
		} else {
			slices.SortFunc(addedByBaseAnc, func(a, b addedAncestorEntry) int {
				if a.baseAncestor != b.baseAncestor {
					if a.baseAncestor < b.baseAncestor {
						return -1
					}
					return 1
				}
				if a.nodeID < b.nodeID {
					return -1
				}
				if a.nodeID > b.nodeID {
					return 1
				}
				return 0
			})
		}
	}
	if len(b.addedBaseAnc) > 0 {
		addedBaseAncExplicit = b.addedBaseAnc
	}

	// Atomically transfer ownership of b's base pin to the returned DeltaOverlay.
	committed = true
	b.built = true
	b.basePinned = false
	return &DeltaOverlay{
		base:                 b.base,
		baseSHA256:           b.baseSHA256,
		generation:           b.generation,
		baseNodeCount:        baseN,
		totalNodeCount:       totalN,
		edgeCount:            liveEdges,
		onClose:              b.onClose,
		hasDelta:             hasDelta,
		outTombstones:        b.outTombstones,
		inTombstones:         b.inTombstones,
		liveOutDeg:           liveOutDeg,
		tombOutCount:         b.tombOutCount,
		hashDelta:            hashDelta,
		hashDeltaMask:        hashDeltaMask,
		addedNodes:           b.addedNodes,
		amendedNodes:         b.amendedNodes,
		addedNodeBaseAnc:     addedNodeBaseAnc,
		addedNodeParent:      addedNodeParent,
		addedByBaseAnc:       addedByBaseAnc,
		addedBaseAncExplicit: addedBaseAncExplicit,
		addedOut:             b.addedOut,
		addedIn:              b.addedIn,
		payloadWidths:        b.payloadWidths,
		addedOutPayloads:     b.addedOutPayloads,
		addedInPayloads:      b.addedInPayloads,
		addedSpans:           b.addedSpans,
		addedHypers:          b.addedHypers,
		extraDocSpans:        b.extraDocSpans,
		overlayDocOrds:       b.overlayOrds,
		coldOverrides:        b.coldOverrides,
	}, nil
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

// AddedOutEdges returns the read-only slice of overlay-added outgoing edges for id.
func (d *DeltaOverlay) AddedOutEdges(id uint32) []CSREdge {
	if d == nil {
		return nil
	}
	s := d.addedOut[id]
	return s[:len(s):len(s)]
}

// AddedInEdges returns the read-only slice of overlay-added incoming edges for id.
func (d *DeltaOverlay) AddedInEdges(id uint32) []CSREdge {
	if d == nil {
		return nil
	}
	s := d.addedIn[id]
	return s[:len(s):len(s)]
}

// AddedOutEdgePayloads returns the read-only slice of overlay-added outgoing
// edge payload views parallel to AddedOutEdges(id), or nil when id has no
// payload-bearing overlay outgoing edges.
func (d *DeltaOverlay) AddedOutEdgePayloads(id uint32) [][]byte {
	if d == nil {
		return nil
	}
	s := d.addedOutPayloads[id]
	return s[:len(s):len(s)]
}

// AddedInEdgePayloads returns the read-only slice of overlay-added incoming
// edge payload views parallel to AddedInEdges(id), or nil when id has no
// payload-bearing overlay incoming edges.
func (d *DeltaOverlay) AddedInEdgePayloads(id uint32) [][]byte {
	if d == nil {
		return nil
	}
	s := d.addedInPayloads[id]
	return s[:len(s):len(s)]
}

// PayloadWidth returns the fixed opaque payload byte width configured for
// edgeType in this overlay generation (inheriting from the sealed base Reader).
// Zero allocations.
func (d *DeltaOverlay) PayloadWidth(edgeType uint8) uint8 {
	if d == nil {
		return 0
	}
	return d.payloadWidths[edgeType]
}

// RawOutEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to sealed base outgoing CSR edge pos, or
// (nil, false) if tombstoned, out of range, or width == 0.
// Caller MUST retain an active d.Pin() for the entire lifetime of the returned
// slice. Zero allocations.
func (d *DeltaOverlay) RawOutEdgePayload(pos uint64) ([]byte, bool) {
	if d == nil || d.outTombstones.Has(pos) {
		return nil, false
	}
	return d.base.RawOutEdgePayload(pos)
}

// RawInEdgePayload returns a zero-copy 3-index (cap == len == width) read-only
// slice of the payload attached to sealed base incoming CSR edge pos, or
// (nil, false) if tombstoned, out of range, or width == 0.
// Caller MUST retain an active d.Pin() for the entire lifetime of the returned
// slice. Zero allocations.
func (d *DeltaOverlay) RawInEdgePayload(pos uint64) ([]byte, bool) {
	if d == nil || d.inTombstones.Has(pos) {
		return nil, false
	}
	return d.base.RawInEdgePayload(pos)
}

// OutEdgePayloadCopy copies the fixed-width payload of sealed base outgoing CSR
// edge edgeIdx into dst[:width] while pinned and returns true. Returns false if
// closed, tombstoned, out of range, width == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (d *DeltaOverlay) OutEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if !d.Pin() {
		return false
	}
	defer d.Unpin()
	if d.outTombstones.Has(edgeIdx) {
		return false
	}
	p, ok := d.base.RawOutEdgePayload(edgeIdx)
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

// InEdgePayloadCopy copies the fixed-width payload of sealed base incoming CSR
// edge edgeIdx into dst[:width] while pinned and returns true. Returns false if
// closed, tombstoned, out of range, width == 0, or len(dst) < width.
// Copied bytes remain safe after Close. Zero allocations.
func (d *DeltaOverlay) InEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if !d.Pin() {
		return false
	}
	defer d.Unpin()
	if d.inTombstones.Has(edgeIdx) {
		return false
	}
	p, ok := d.base.RawInEdgePayload(edgeIdx)
	if !ok || len(dst) < len(p) {
		return false
	}
	copy(dst[:len(p)], p)
	return true
}

func forEachOverlayAddedWithPayload(
	added []CSREdge,
	payloads [][]byte,
	mask EdgeTypeMask,
	asOfDay int32,
	fn func(e CSREdge, payload []byte) bool,
) {
	if len(added) == 0 {
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	for i := range added {
		e := added[i]
		if !allTypes && !mask.Has(e.Type) {
			continue
		}
		if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
			continue
		}
		var payload []byte
		if i < len(payloads) {
			payload = payloads[i]
		}
		if !fn(e, payload) {
			return
		}
	}
}

// ForEachOutWithPayload invokes fn for each live outgoing edge from node across
// base and overlay matching mask (empty mask matches zero types; use
// AllEdgeTypesMask() for all types) and asOfDay, passing nil for width == 0 edge
// types and a pinned 3-index (cap == len == width) read-only payload slice for
// width > 0 edge types. Unmodified nodes stay on the sealed base fast path.
// Iteration stops immediately when fn returns false. Zero allocations.
func (d *DeltaOverlay) ForEachOutWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || mask.IsZero() || !d.Pin() {
		return
	}
	defer d.Unpin()
	if node >= d.totalNodeCount {
		return
	}
	if !d.nodeHasDelta(node) {
		d.base.forEachOutWithPayloadUnpinned(node, mask, asOfDay, fn)
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	if node < d.baseNodeCount && len(d.base.outOffsets) > 0 {
		start := d.base.outOffsets[node]
		end := d.base.outOffsets[node+1]
		hasBasePay := d.base.hasPayloads && d.base.payloadEdgeCount > 0
		for pos := start; pos < end; pos++ {
			if d.outTombstones.Has(pos) {
				continue
			}
			e := d.base.outEdges[pos]
			if !allTypes && !mask.Has(e.Type) {
				continue
			}
			if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
				continue
			}
			var payload []byte
			if hasBasePay {
				if w := d.base.payloadWidths[e.Type]; w > 0 {
					payload = d.base.outEdgePayloadAtKnownWidth(pos, w)
				}
			}
			if !fn(e, payload) {
				return
			}
		}
	}
	forEachOverlayAddedWithPayload(d.addedOut[node], d.addedOutPayloads[node], mask, asOfDay, fn)
}

// ForEachInWithPayload invokes fn for each live incoming edge targeting node
// across base and overlay matching mask (empty mask matches zero types; use
// AllEdgeTypesMask() for all types) and asOfDay, passing nil for width == 0 edge
// types and a pinned 3-index (cap == len == width) read-only payload slice
// for width > 0 edge types. Unmodified nodes stay on the sealed base fast path.
// Iteration stops immediately when fn returns false. Zero allocations.
func (d *DeltaOverlay) ForEachInWithPayload(node uint32, mask EdgeTypeMask, asOfDay int32, fn func(e CSREdge, payload []byte) bool) {
	if fn == nil || mask.IsZero() || !d.Pin() {
		return
	}
	defer d.Unpin()
	if node >= d.totalNodeCount {
		return
	}
	if !d.nodeHasDelta(node) {
		d.base.forEachInWithPayloadUnpinned(node, mask, asOfDay, fn)
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOfDay != UnknownDay
	if node < d.baseNodeCount && len(d.base.inOffsets) > 0 {
		start := d.base.inOffsets[node]
		end := d.base.inOffsets[node+1]
		hasBasePay := d.base.hasPayloads && d.base.payloadEdgeCount > 0
		for pos := start; pos < end; pos++ {
			if d.inTombstones.Has(pos) {
				continue
			}
			e := d.base.inEdges[pos]
			if !allTypes && !mask.Has(e.Type) {
				continue
			}
			if filterDay && e.FromDay != UnknownDay && e.FromDay > asOfDay {
				continue
			}
			var payload []byte
			if hasBasePay {
				if w := d.base.payloadWidths[e.Type]; w > 0 {
					payload = d.base.inEdgePayloadAtKnownWidth(pos, w)
				}
			}
			if !fn(e, payload) {
				return
			}
		}
	}
	forEachOverlayAddedWithPayload(d.addedIn[node], d.addedInPayloads[node], mask, asOfDay, fn)
}

// AddedHypers returns the read-only slice of overlay-added hyperedges for contextID.
func (d *DeltaOverlay) AddedHypers(contextID uint32) []HyperTuple {
	if d == nil {
		return nil
	}
	s := d.addedHypers[contextID]
	return s[:len(s):len(s)]
}

// ExtraDocSpans returns the read-only slice of additional non-contiguous doc spans for id.
func (d *DeltaOverlay) ExtraDocSpans(id uint32) []DocSpanRange {
	if d == nil {
		return nil
	}
	s := d.extraDocSpans[id]
	return s[:len(s):len(s)]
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
	if added := d.addedOut[id]; len(added) > 0 {
		deg += uint64(len(added))
	}
	return deg
}

func (d *DeltaOverlay) inDegreeEstimate(id uint32) uint64 {
	var deg uint64
	if id < d.baseNodeCount && len(d.base.inOffsets) > 0 {
		deg += d.base.inOffsets[id+1] - d.base.inOffsets[id]
	}
	if added := d.addedIn[id]; len(added) > 0 {
		deg += uint64(len(added))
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
	if m, ok := d.amendedNodes[id]; ok {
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

func (d *DeltaOverlay) outEdgesIntoUnpinned(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if id >= d.totalNodeCount {
		return dst
	}
	filterZero := filter.IsZero()
	if !d.nodeHasDelta(id) {
		if id < d.baseNodeCount && len(d.base.outOffsets) > 0 {
			start := d.base.outOffsets[id]
			end := d.base.outOffsets[id+1]
			edges := d.base.outEdges[start:end:end]
			if filterZero {
				return append(dst, edges...)
			}
			for i := range edges {
				if filter.Matches(edges[i]) {
					dst = append(dst, edges[i])
				}
			}
		}
		return dst
	}
	if id < d.baseNodeCount && len(d.base.outOffsets) > 0 {
		start := d.base.outOffsets[id]
		end := d.base.outOffsets[id+1]
		for pos := start; pos < end; pos++ {
			if d.outTombstones.Has(pos) {
				continue
			}
			e := d.base.outEdges[pos]
			if filterZero || filter.Matches(e) {
				dst = append(dst, e)
			}
		}
	}
	if added := d.addedOut[id]; len(added) > 0 {
		if filterZero {
			dst = append(dst, added...)
		} else {
			for i := range added {
				if filter.Matches(added[i]) {
					dst = append(dst, added[i])
				}
			}
		}
	}
	return dst
}

func (d *DeltaOverlay) inEdgesIntoUnpinned(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if id >= d.totalNodeCount {
		return dst
	}
	filterZero := filter.IsZero()
	if !d.nodeHasDelta(id) {
		if id < d.baseNodeCount && len(d.base.inOffsets) > 0 {
			start := d.base.inOffsets[id]
			end := d.base.inOffsets[id+1]
			edges := d.base.inEdges[start:end:end]
			if filterZero {
				return append(dst, edges...)
			}
			for i := range edges {
				if filter.Matches(edges[i]) {
					dst = append(dst, edges[i])
				}
			}
		}
		return dst
	}
	if id < d.baseNodeCount && len(d.base.inOffsets) > 0 {
		start := d.base.inOffsets[id]
		end := d.base.inOffsets[id+1]
		for pos := start; pos < end; pos++ {
			if d.inTombstones.Has(pos) {
				continue
			}
			e := d.base.inEdges[pos]
			if filterZero || filter.Matches(e) {
				dst = append(dst, e)
			}
		}
	}
	if added := d.addedIn[id]; len(added) > 0 {
		if filterZero {
			dst = append(dst, added...)
		} else {
			for i := range added {
				if filter.Matches(added[i]) {
					dst = append(dst, added[i])
				}
			}
		}
	}
	return dst
}

// LookupByHash resolves keyHash against the overlay hash delta first, then
// falls through to the sealed base hash index. Zero allocations.
func (d *DeltaOverlay) LookupByHash(keyHash uint64) (uint32, bool) {
	if keyHash == 0 || !d.Pin() {
		return InvalidNodeID, false
	}
	if len(d.hashDelta) > 0 {
		mask := d.hashDeltaMask
		idx := hashSlotStart(d.base.header.HashSeed, keyHash, mask)
		for step := uint64(0); step <= mask; step++ {
			sl := d.hashDelta[idx]
			if sl.KeyHash == keyHash {
				d.Unpin()
				if sl.NodeID == InvalidNodeID {
					return InvalidNodeID, false
				}
				return sl.NodeID, true
			}
			if sl.KeyHash == 0 {
				break
			}
			idx = (idx + 1) & mask
		}
	}
	id, ok := d.base.lookupByHashUnpinned(keyHash)
	d.Unpin()
	return id, ok
}

// NodeMeta returns the effective NodeMeta for id. Unmodified nodes stay on the
// sealed base fast path via the hasDelta bitset gate with zero allocations.
func (d *DeltaOverlay) NodeMeta(id uint32) (NodeMeta, bool) {
	if !d.Pin() {
		return NodeMeta{}, false
	}
	if id >= d.totalNodeCount {
		d.Unpin()
		return NodeMeta{}, false
	}
	if d.nodeHasDelta(id) {
		if id >= d.baseNodeCount {
			m := d.addedNodes[id-d.baseNodeCount]
			d.Unpin()
			return m, true
		}
		if m, ok := d.amendedNodes[id]; ok {
			d.Unpin()
			return m, true
		}
	}
	m := NodeMeta{
		KeyHash:   d.base.keyHashes[id],
		ID:        id,
		ScopeMask: d.base.scopeMasks[id],
		FromDay:   d.base.fromDays[id],
		ToDay:     d.base.toDays[id],
		Flags:     d.base.flags[id],
		Kind:      d.base.kinds[id],
		Tree:      d.base.treeLinks[id],
	}
	d.Unpin()
	return m, true
}

// NodeTreeLink returns the effective TreeLink for id with zero allocations.
func (d *DeltaOverlay) NodeTreeLink(id uint32) (TreeLink, bool) {
	if !d.Pin() {
		return TreeLink{}, false
	}
	tr, ok := d.nodeTreeLinkUnpinned(id)
	d.Unpin()
	return tr, ok
}

// AddedNodeBaseAncestor returns the effective base-tree ancestor ordinal
// attached to an overlay-added node id, or (InvalidNodeID, false) if id is not
// an overlay-added node or has no base ancestor attachment. Zero allocations.
//
// Callers compacting a DeltaOverlay into a fresh Builder should preserve both
// immediate parent links (via AddedNodeParent) and base ancestor attachments
// when reconstructing pre-order TreeLinks.
func (d *DeltaOverlay) AddedNodeBaseAncestor(id uint32) (uint32, bool) {
	if !d.Pin() {
		return InvalidNodeID, false
	}
	anc := d.addedNodeBaseAncestorUnpinned(id)
	d.Unpin()
	if anc == InvalidNodeID {
		return InvalidNodeID, false
	}
	return anc, true
}

func (d *DeltaOverlay) addedNodeBaseAncestorUnpinned(id uint32) uint32 {
	if d == nil || id < d.baseNodeCount || id >= d.totalNodeCount {
		return InvalidNodeID
	}
	idx := id - d.baseNodeCount
	if idx >= uint32(len(d.addedNodeBaseAnc)) {
		return InvalidNodeID
	}
	return d.addedNodeBaseAnc[idx]
}

// AddedNodeParent returns the immediate logical parent of an overlay-added node
// id (explicit SetAddedNodeBaseAncestor taking precedence over TreeLink.Parent),
// which may be a sealed base node or another overlay-added node. Returns
// (InvalidNodeID, false) if id is not an overlay-added node or has no parent.
// Zero allocations.
func (d *DeltaOverlay) AddedNodeParent(id uint32) (uint32, bool) {
	if !d.Pin() {
		return InvalidNodeID, false
	}
	p := d.addedNodeParentUnpinned(id)
	d.Unpin()
	if p == InvalidNodeID {
		return InvalidNodeID, false
	}
	return p, true
}

func (d *DeltaOverlay) addedNodeParentUnpinned(id uint32) uint32 {
	if d == nil || id < d.baseNodeCount || id >= d.totalNodeCount {
		return InvalidNodeID
	}
	idx := id - d.baseNodeCount
	if idx < uint32(len(d.addedNodeParent)) {
		return d.addedNodeParent[idx]
	}
	return d.addedNodes[idx].Tree.Parent
}

// attachedAddedInRange returns the sorted slice of overlay-added nodes whose
// effective base ancestor lies within the inclusive base pre-order range [lo, hi].
// Runs in O(log K) time with zero allocations.
func (d *DeltaOverlay) attachedAddedInRange(lo, hi uint32) []addedAncestorEntry {
	if d == nil || len(d.addedByBaseAnc) == 0 || lo > hi || lo >= d.baseNodeCount {
		return nil
	}
	entries := d.addedByBaseAnc
	l, r := 0, len(entries)
	for l < r {
		m := int(uint(l+r) >> 1)
		if entries[m].baseAncestor < lo {
			l = m + 1
		} else {
			r = m
		}
	}
	start := l
	if start >= len(entries) || entries[start].baseAncestor > hi {
		return nil
	}
	l, r = start, len(entries)
	for l < r {
		m := int(uint(l+r) >> 1)
		if entries[m].baseAncestor <= hi {
			l = m + 1
		} else {
			r = m
		}
	}
	return entries[start:l]
}

// SubtreeContains reports whether node lies in ancestor's subtree, including
// overlay-added nodes logically attached under either a base ancestor (O(1))
// or an overlay-added ancestor (walking the acyclic overlay parent chain).
// Zero allocations.
func (d *DeltaOverlay) SubtreeContains(ancestor, node uint32) bool {
	if !d.Pin() {
		return false
	}
	ok := false
	if ancestor < d.totalNodeCount && node < d.totalNodeCount {
		if tr, found := d.nodeTreeLinkUnpinned(ancestor); found {
			ok = nodeInSubtree(d, ancestor, tr.SubtreeEnd, node)
		}
	}
	d.Unpin()
	return ok
}

// RawColdRecord returns a zero-copy, 3-index (cap == len) read-only slice of
// cold payload bytes for node id, applying any overlay override. Caller MUST
// hold d.Pin() for the entire lifetime of the returned slice.
func (d *DeltaOverlay) RawColdRecord(id uint32) ([]byte, bool) {
	if d == nil || id >= d.totalNodeCount {
		return nil, false
	}
	if d.nodeHasDelta(id) {
		if blob, ok := d.coldOverrides[id]; ok {
			if len(blob) == 0 {
				return nil, false
			}
			return blob[:len(blob):len(blob)], true
		}
		if id >= d.baseNodeCount {
			return nil, false
		}
	}
	return d.base.RawColdRecord(id)
}

// ColdRecordInto appends cold payload bytes for node id into dst while holding
// d.Pin(). Zero allocations when dst has sufficient capacity; returned bytes
// remain safely valid after Close.
func (d *DeltaOverlay) ColdRecordInto(id uint32, dst []byte) ([]byte, bool) {
	if !d.Pin() {
		return dst, false
	}
	defer d.Unpin()
	blob, ok := d.RawColdRecord(id)
	if !ok {
		return dst, false
	}
	return append(dst, blob...), true
}

// ColdRecord returns an owned copy of cold payload bytes for node id (safe
// after Close). Callers on allocation-sensitive paths should use ColdRecordInto.
func (d *DeltaOverlay) ColdRecord(id uint32) ([]byte, bool) {
	out, ok := d.ColdRecordInto(id, nil)
	if !ok {
		return nil, false
	}
	return out[:len(out):len(out)], true
}

func (d *DeltaOverlay) primaryDocSpanSource() DocSpanSource {
	if len(d.base.docSpans) > 0 {
		return DocSpanSourceBaseTable
	}
	return DocSpanSourceImplicit
}

// DocSpansInto appends node id's primary TreeLink doc span (tagged with its
// exact DocSpanSource) plus any non-contiguous overlay DocSpanRanges to dst
// with zero allocations.
func (d *DeltaOverlay) DocSpansInto(id uint32, dst []DocSpanRange) []DocSpanRange {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	if id >= d.totalNodeCount {
		return dst
	}
	tr, ok := d.nodeTreeLinkUnpinned(id)
	if ok && tr.DocSpanCount > 0 {
		dst = append(dst, DocSpanRange{
			Start:  tr.DocSpanStart,
			Count:  tr.DocSpanCount,
			Source: d.primaryDocSpanSource(),
		})
	}
	if d.nodeHasDelta(id) {
		if extra := d.extraDocSpans[id]; len(extra) > 0 {
			dst = append(dst, extra...)
		}
	}
	return dst
}

// DocOrdsInto expands all primary and explicitly-tagged non-contiguous overlay
// document ordinals owned by node id into dst with zero allocations.
func (d *DeltaOverlay) DocOrdsInto(id uint32, dst []uint32) []uint32 {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	if id >= d.totalNodeCount {
		return dst
	}
	tr, ok := d.nodeTreeLinkUnpinned(id)
	if ok && tr.DocSpanCount > 0 {
		dst = d.appendDocRangeOrds(DocSpanRange{
			Start:  tr.DocSpanStart,
			Count:  tr.DocSpanCount,
			Source: d.primaryDocSpanSource(),
		}, dst)
	}
	if d.nodeHasDelta(id) {
		for _, sp := range d.extraDocSpans[id] {
			dst = d.appendDocRangeOrds(sp, dst)
		}
	}
	return dst
}

func (d *DeltaOverlay) appendDocRangeOrds(sp DocSpanRange, dst []uint32) []uint32 {
	if sp.Count == 0 {
		return dst
	}
	switch sp.Source {
	case DocSpanSourceBaseTable:
		start := uint64(sp.Start)
		end := start + uint64(sp.Count)
		if end <= uint64(len(d.base.docSpans)) {
			return append(dst, d.base.docSpans[start:end]...)
		}
		return dst
	case DocSpanSourceOverlayTable:
		start := uint64(sp.Start)
		end := start + uint64(sp.Count)
		if end <= uint64(len(d.overlayDocOrds)) {
			return append(dst, d.overlayDocOrds[start:end]...)
		}
		return dst
	case DocSpanSourceImplicit:
		for i := uint32(0); i < sp.Count; i++ {
			dst = append(dst, sp.Start+i)
		}
		return dst
	default:
		return dst
	}
}

// OutEdgesInto appends live outgoing edges from id matching filter to dst.
// Unmodified nodes stay on the sealed base fast path via a single hasDelta bit probe.
func (d *DeltaOverlay) OutEdgesInto(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if !d.Pin() {
		return dst
	}
	dst = d.outEdgesIntoUnpinned(id, filter, dst)
	d.Unpin()
	return dst
}

// InEdgesInto appends live incoming edges targeting id matching filter to dst.
// Unmodified nodes stay on the sealed base fast path via a single hasDelta bit probe.
func (d *DeltaOverlay) InEdgesInto(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if !d.Pin() {
		return dst
	}
	dst = d.inEdgesIntoUnpinned(id, filter, dst)
	d.Unpin()
	return dst
}

// Span returns the provenance span for spanID across base and overlay additions.
func (d *DeltaOverlay) Span(spanID uint32) (ProvenanceSpan, bool) {
	if spanID == InvalidSpanID || !d.Pin() {
		return ProvenanceSpan{}, false
	}
	baseSpans := d.base.header.SpanCount
	if spanID < baseSpans {
		sp := d.base.spans[spanID]
		d.Unpin()
		return sp, true
	}
	idx := spanID - baseSpans
	if uint64(idx) >= uint64(len(d.addedSpans)) {
		d.Unpin()
		return ProvenanceSpan{}, false
	}
	sp := d.addedSpans[idx]
	d.Unpin()
	return sp, true
}

// HyperByContextInto appends 3-ary hyperedges attached to contextID matching
// filter to dst. Unmodified contexts stay on the sealed base fast path.
func (d *DeltaOverlay) HyperByContextInto(contextID uint32, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	if contextID >= d.totalNodeCount {
		return dst
	}
	filterZero := filter.IsZero()
	if contextID < d.baseNodeCount && len(d.base.hyperOffsets) > 0 {
		start := d.base.hyperOffsets[contextID]
		end := d.base.hyperOffsets[contextID+1]
		tuples := d.base.hyperTuples[start:end:end]
		if filterZero {
			dst = append(dst, tuples...)
		} else {
			for i := range tuples {
				if filter.Matches(tuples[i]) {
					dst = append(dst, tuples[i])
				}
			}
		}
	}
	if !d.nodeHasDelta(contextID) {
		return dst
	}
	if added := d.addedHypers[contextID]; len(added) > 0 {
		if filterZero {
			dst = append(dst, added...)
		} else {
			for i := range added {
				if filter.Matches(added[i]) {
					dst = append(dst, added[i])
				}
			}
		}
	}
	return dst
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
	return subtreeUnionIntersectInto(d.base, d, anchor, subtreeRoot, filter, scratch, dst)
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
	return pprInto(d.base, d, seeds, cfg, scratch, dst)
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
	return pushPPRInto(d.base, d, seeds, cfg, scratch, dst, nil, nil)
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
	return typedWalkInto(d.base, d, dfa, seeds, asOf, scratch, out, nil)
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
	return signedComponentsInto(d.base, d, nodes, posEdgeMask, negEdgeMask, asOf, scratch, nil)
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
	return shortestPathInto(d.base, d, src, dst, dir, filter, weightFn, scratch, path)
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
	return stronglyConnectedComponentsInto(d.base, d, filter, scratch, members, offsets)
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
	return weaklyConnectedComponentsInto(d.base, d, filter, scratch, members, offsets)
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
