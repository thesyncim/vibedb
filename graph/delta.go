package graph

import "github.com/thesyncim/vibedb/internal/vgraph"

// DeltaBuilder constructs an immutable Copy-on-Write DeltaOverlay layered over
// a sealed VGraphReader or derived from a parent DeltaOverlay.
type DeltaBuilder struct {
	inner *vgraph.DeltaBuilder
}

// NewDeltaBuilder creates a DeltaBuilder layered on top of base.
func NewDeltaBuilder(base *VGraphReader, generation uint64) (*DeltaBuilder, error) {
	if base == nil || base.inner == nil {
		return nil, vgraph.ErrClosed
	}
	b, err := vgraph.NewDeltaBuilder(base.inner, generation)
	if err != nil {
		return nil, err
	}
	return &DeltaBuilder{inner: b}, nil
}

// NewDeltaBuilderWithExpectedBase verifies base's full content SHA-256 matches
// expectedBaseSHA256 before initializing the builder.
func NewDeltaBuilderWithExpectedBase(base *VGraphReader, expectedBaseSHA256 [32]byte, generation uint64) (*DeltaBuilder, error) {
	if base == nil || base.inner == nil {
		return nil, vgraph.ErrClosed
	}
	b, err := vgraph.NewDeltaBuilderWithExpectedBase(base.inner, expectedBaseSHA256, generation)
	if err != nil {
		return nil, err
	}
	return &DeltaBuilder{inner: b}, nil
}

// DeriveDeltaBuilder creates a new generation DeltaBuilder derived copy-on-write
// from parent, sharing unchanged 4096-bit Out/In tombstone chunks.
func DeriveDeltaBuilder(parent *DeltaOverlay, generation uint64) (*DeltaBuilder, error) {
	if parent == nil || parent.inner == nil {
		return nil, vgraph.ErrClosed
	}
	b, err := parent.inner.DeriveBuilder(generation)
	if err != nil {
		return nil, err
	}
	return &DeltaBuilder{inner: b}, nil
}

// SetOnClose attaches an optional teardown hook executed once on Close.
func (b *DeltaBuilder) SetOnClose(fn func() error) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetOnClose(fn)
}

// AddNode appends a new node in the overlay generation and returns its NodeID.
func (b *DeltaBuilder) AddNode(meta NodeMeta) (NodeID, error) {
	if b == nil || b.inner == nil {
		return InvalidNodeID, vgraph.ErrClosed
	}
	id, err := b.inner.AddNode(toVGraphNodeMeta(meta))
	return NodeID(id), err
}

// SetAddedNodeBaseAncestor logically attaches an overlay-added node under
// ancestorID (either a sealed base node or another overlay-added node whose
// parent chain reaches a base node at Build time) without renumbering the
// sealed base tree. DeriveDeltaBuilder preserves all explicit attachments
// across copy-on-write generations; callers compacting a DeltaOverlay into a
// fresh VGraphBuilder should reconstruct pre-order TreeLinks from
// AddedNodeParent / AddedNodeBaseAncestor. Passing ancestorID == InvalidNodeID
// clears any explicit attachment.
func (b *DeltaBuilder) SetAddedNodeBaseAncestor(addedID, ancestorID NodeID) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetAddedNodeBaseAncestor(uint32(addedID), uint32(ancestorID))
}

// AmendNode replaces hot metadata and TreeLink for an existing node.
func (b *DeltaBuilder) AmendNode(id NodeID, meta NodeMeta) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AmendNode(uint32(id), toVGraphNodeMeta(meta))
}

// SetColdRecord overrides the cold payload bytes for node id.
func (b *DeltaBuilder) SetColdRecord(id NodeID, payload []byte) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetColdRecord(uint32(id), payload)
}

// AppendDocSpan attaches an explicitly tagged non-contiguous DocSpanRange to id.
func (b *DeltaBuilder) AppendDocSpan(id NodeID, span DocSpanRange) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AppendDocSpan(uint32(id), vgraph.DocSpanRange{
		Start:  span.Start,
		Count:  span.Count,
		Source: vgraph.DocSpanSource(span.Source),
	})
}

// AppendDocOrds appends explicit dense doc ordinals and attaches their overlay range to id.
func (b *DeltaBuilder) AppendDocOrds(id NodeID, docOrds []uint32) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AppendDocOrds(uint32(id), docOrds)
}

// AddSpan appends a provenance span in the overlay generation.
func (b *DeltaBuilder) AddSpan(sp Span) (SpanID, error) {
	if b == nil || b.inner == nil {
		return InvalidSpanID, vgraph.ErrClosed
	}
	id, err := b.inner.AddSpan(toVGraphSpan(sp))
	return SpanID(id), err
}

// SetEdgePayloadWidth configures the fixed opaque payload byte width
// [0, MaxEdgePayloadWidth] for edgeType in the overlay generation.
func (b *DeltaBuilder) SetEdgePayloadWidth(edgeType EdgeType, width uint8) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetEdgePayloadWidth(uint8(edgeType), width)
}

// AddEdge records a directed edge and its reverse incoming edge in the overlay.
// Fails closed with ErrInvalidPayloadWidth if e.Type has a non-zero configured payload width.
func (b *DeltaBuilder) AddEdge(src NodeID, e Edge) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AddEdge(uint32(src), toVGraphEdge(e))
}

// AddEdgeWithPayload records a directed edge along with its fixed-width opaque
// payload and mirrors both into incoming adjacency in the overlay.
func (b *DeltaBuilder) AddEdgeWithPayload(src NodeID, e Edge, payload []byte) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AddEdgeWithPayload(uint32(src), toVGraphEdge(e), payload)
}

// UpsertEdgeWithPayload replaces the payload of the first live edge matching
// (src, e) across overlay and sealed base, or appends a new overlay edge if
// none exists.
func (b *DeltaBuilder) UpsertEdgeWithPayload(src NodeID, e Edge, payload []byte) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.UpsertEdgeWithPayload(uint32(src), toVGraphEdge(e), payload)
}

// RemoveAddedEdgeMatching removes the first overlay-added outgoing edge from
// src equal to e along with its mirror incoming edge.
func (b *DeltaBuilder) RemoveAddedEdgeMatching(src NodeID, e Edge) (bool, error) {
	if b == nil || b.inner == nil {
		return false, vgraph.ErrClosed
	}
	return b.inner.RemoveAddedEdgeMatching(uint32(src), toVGraphEdge(e))
}

// TombstoneBaseEdge atomically tombstones sealed base OutEdges[baseOutPos] on
// src and its mirror entry in base InEdges[target].
func (b *DeltaBuilder) TombstoneBaseEdge(src NodeID, baseOutPos uint64) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.TombstoneBaseEdge(uint32(src), baseOutPos)
}

// TombstoneBaseEdgeMatching finds and tombstones the first live sealed base
// outgoing edge from src equal to e (along with its mirror incoming edge).
func (b *DeltaBuilder) TombstoneBaseEdgeMatching(src NodeID, e Edge) (bool, error) {
	if b == nil || b.inner == nil {
		return false, vgraph.ErrClosed
	}
	return b.inner.TombstoneBaseEdgeMatching(uint32(src), toVGraphEdge(e))
}

// AddHyper records a 3-ary contextual hyperedge in the overlay.
func (b *DeltaBuilder) AddHyper(h HyperTuple) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AddHyper(toVGraphHyper(h))
}

// Discard abandons an unbuilt DeltaBuilder and releases its held pin on the
// base VGraphReader. Safe to call multiple times or after Build.
func (b *DeltaBuilder) Discard() {
	if b == nil || b.inner == nil {
		return
	}
	b.inner.Discard()
}

// Build finalizes b into an immutable DeltaOverlay implementing graph.Reader.
// Ownership of b's base VGraphReader pin transfers to the built DeltaOverlay
// (or is released immediately if Build fails).
func (b *DeltaBuilder) Build() (*DeltaOverlay, error) {
	if b == nil || b.inner == nil {
		return nil, vgraph.ErrClosed
	}
	d, err := b.inner.Build()
	if err != nil {
		return nil, err
	}
	return &DeltaOverlay{inner: d}, nil
}

// DeltaOverlay is an immutable copy-on-write delta generation layered over a
// sealed VGraphReader. It implements graph.Reader directly so it attaches
// seamlessly to corpus.Snapshot.
type DeltaOverlay struct {
	inner *vgraph.DeltaOverlay
}

var (
	_ View   = (*DeltaOverlay)(nil)
	_ Reader = (*DeltaOverlay)(nil)
)

func (*DeltaOverlay) graphViewSealed() {}

// ValidateBase verifies base's full SHA-256 matches the BaseContentSHA256 bound to d.
func (d *DeltaOverlay) ValidateBase(base *VGraphReader) error {
	if d == nil || d.inner == nil || base == nil || base.inner == nil {
		return vgraph.ErrClosed
	}
	return d.inner.ValidateBase(base.inner)
}

// BaseContentSHA256 returns the sealed base SHA-256 bound to d.
func (d *DeltaOverlay) BaseContentSHA256() [32]byte {
	if d == nil || d.inner == nil {
		return [32]byte{}
	}
	return d.inner.BaseContentSHA256()
}

// Generation implements View.
func (d *DeltaOverlay) Generation() uint64 {
	if d == nil || d.inner == nil {
		return 0
	}
	return d.inner.Generation()
}

// NodeCount implements View.
func (d *DeltaOverlay) NodeCount() uint32 {
	if d == nil || d.inner == nil {
		return 0
	}
	return d.inner.NodeCount()
}

// EdgeCount implements View.
func (d *DeltaOverlay) EdgeCount() uint64 {
	if d == nil || d.inner == nil {
		return 0
	}
	return d.inner.EdgeCount()
}

// LookupByHash implements View with zero allocations.
func (d *DeltaOverlay) LookupByHash(keyHash uint64) (NodeID, bool) {
	if d == nil || d.inner == nil {
		return InvalidNodeID, false
	}
	id, ok := d.inner.LookupByHash(keyHash)
	return NodeID(id), ok
}

// NodeMeta implements View with zero allocations.
func (d *DeltaOverlay) NodeMeta(id NodeID) (NodeMeta, bool) {
	if d == nil || d.inner == nil {
		return NodeMeta{}, false
	}
	m, ok := d.inner.NodeMeta(uint32(id))
	if !ok {
		return NodeMeta{}, false
	}
	return fromVGraphNodeMeta(m), true
}

// AddedNodeBaseAncestor returns the effective base-tree ancestor attached to an
// overlay-added node id, or (InvalidNodeID, false) if none is attached.
func (d *DeltaOverlay) AddedNodeBaseAncestor(id NodeID) (NodeID, bool) {
	if d == nil || d.inner == nil {
		return InvalidNodeID, false
	}
	anc, ok := d.inner.AddedNodeBaseAncestor(uint32(id))
	return NodeID(anc), ok
}

// AddedNodeParent returns the immediate logical parent of an overlay-added node
// id (explicit SetAddedNodeBaseAncestor taking precedence over TreeLink.Parent),
// or (InvalidNodeID, false) if id is not an overlay-added node or has no parent.
func (d *DeltaOverlay) AddedNodeParent(id NodeID) (NodeID, bool) {
	if d == nil || d.inner == nil {
		return InvalidNodeID, false
	}
	p, ok := d.inner.AddedNodeParent(uint32(id))
	return NodeID(p), ok
}

// SubtreeContains reports whether node lies inside ancestor's subtree,
// including overlay-added nodes logically attached under either a base ancestor
// or an overlay-added ancestor.
func (d *DeltaOverlay) SubtreeContains(ancestor, node NodeID) bool {
	if d == nil || d.inner == nil {
		return false
	}
	return d.inner.SubtreeContains(uint32(ancestor), uint32(node))
}

// ColdRecordInto implements View by appending node id's cold payload into dst
// while holding a live pin. Zero allocations when dst has cap; copied bytes
// remain safely valid after Close.
func (d *DeltaOverlay) ColdRecordInto(id NodeID, dst []byte) ([]byte, bool) {
	if d == nil || d.inner == nil {
		return dst, false
	}
	return d.inner.ColdRecordInto(uint32(id), dst)
}

// ColdRecord returns an owned copy of node id's cold payload (copied while
// pinned so it remains safe after Close). For zero-allocation reads, use
// ColdRecordInto with a reusable buffer.
func (d *DeltaOverlay) ColdRecord(id NodeID) ([]byte, bool) {
	if d == nil || d.inner == nil {
		return nil, false
	}
	return d.inner.ColdRecord(uint32(id))
}

// DocSpansInto appends primary and non-contiguous overlay doc span ranges
// (tagged with explicit DocSpanSource) for id to dst with zero allocations
// under a single outer pin.
func (d *DeltaOverlay) DocSpansInto(id NodeID, dst []DocSpanRange) []DocSpanRange {
	if d == nil || d.inner == nil || !d.inner.Pin() {
		return dst
	}
	defer d.inner.Unpin()
	uid := uint32(id)
	dst = appendBaseDocSpans(dst, d.inner.Base(), uid)
	if d.inner.NodeHasDelta(uid) {
		for _, sp := range d.inner.ExtraDocSpans(uid) {
			dst = append(dst, DocSpanRange{
				Start:  sp.Start,
				Count:  sp.Count,
				Source: DocSpanSource(sp.Source),
			})
		}
	}
	return dst
}

// DocOrdsInto expands all primary and overlay dense doc ordinals for id into dst.
func (d *DeltaOverlay) DocOrdsInto(id NodeID, dst []uint32) []uint32 {
	if d == nil || d.inner == nil {
		return dst
	}
	return d.inner.DocOrdsInto(uint32(id), dst)
}

// OutEdgesInto implements View with zero allocations under a lock-free pin.
// Unmodified nodes execute on the sealed base fast path via a single hasDelta bit probe.
func (d *DeltaOverlay) OutEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	if d == nil || d.inner == nil || !d.inner.Pin() {
		return dst
	}
	defer d.inner.Unpin()
	return appendVGraphEdgesInto(d.inner.Base(), d.inner, id, filter, false, dst)
}

// InEdgesInto implements View with zero allocations under a lock-free pin.
// Unmodified nodes execute on the sealed base fast path via a single hasDelta bit probe.
func (d *DeltaOverlay) InEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	if d == nil || d.inner == nil || !d.inner.Pin() {
		return dst
	}
	defer d.inner.Unpin()
	return appendVGraphEdgesInto(d.inner.Base(), d.inner, id, filter, true, dst)
}

// PayloadWidth implements View with zero allocations.
func (d *DeltaOverlay) PayloadWidth(edgeType EdgeType) uint8 {
	if d == nil || d.inner == nil {
		return 0
	}
	return d.inner.PayloadWidth(uint8(edgeType))
}

// OutEdgePayloadCopy copies the fixed-width payload of sealed base outgoing CSR
// edge edgeIdx into dst[:width] while pinned and returns true. Copied bytes
// remain safely valid after Close. Zero allocations.
func (d *DeltaOverlay) OutEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if d == nil || d.inner == nil {
		return false
	}
	return d.inner.OutEdgePayloadCopy(edgeIdx, dst)
}

// InEdgePayloadCopy copies the fixed-width payload of sealed base incoming CSR
// edge edgeIdx into dst[:width] while pinned and returns true. Copied bytes
// remain safely valid after Close. Zero allocations.
func (d *DeltaOverlay) InEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if d == nil || d.inner == nil {
		return false
	}
	return d.inner.InEdgePayloadCopy(edgeIdx, dst)
}

func forEachGraphAddedWithPayload(
	added []vgraph.CSREdge,
	payloads [][]byte,
	mask EdgeTypeMask,
	asOf Day,
	fn func(e Edge, payload []byte) bool,
) {
	if len(added) == 0 {
		return
	}
	allTypes := mask.IsAll()
	filterDay := asOf != UnknownDay
	asOfRaw := int32(asOf)
	for i := range added {
		e := added[i]
		if !allTypes && !mask.Has(EdgeType(e.Type)) {
			continue
		}
		if filterDay && e.FromDay != vgraph.UnknownDay && e.FromDay > asOfRaw {
			continue
		}
		var payload []byte
		if i < len(payloads) {
			payload = payloads[i]
		}
		if !fn(fromVGraphEdge(e), payload) {
			return
		}
	}
}

// ForEachOutWithPayload implements View with zero allocations under a single
// lock-free pin. Unmodified nodes execute on the sealed base fast path.
// Empty masks fail closed and visit zero edges.
func (d *DeltaOverlay) ForEachOutWithPayload(node NodeID, mask EdgeTypeMask, asOf Day, fn func(e Edge, payload []byte) bool) {
	if d == nil || d.inner == nil || fn == nil || mask.IsZero() || !d.inner.Pin() {
		return
	}
	defer d.inner.Unpin()
	forEachVGraphEdgeWithPayload(d.inner.Base(), d.inner, node, mask, asOf, false, fn)
}

// ForEachInWithPayload implements View with zero allocations under a single
// lock-free pin. Unmodified nodes execute on the sealed base fast path.
// Empty masks fail closed and visit zero edges.
func (d *DeltaOverlay) ForEachInWithPayload(node NodeID, mask EdgeTypeMask, asOf Day, fn func(e Edge, payload []byte) bool) {
	if d == nil || d.inner == nil || fn == nil || mask.IsZero() || !d.inner.Pin() {
		return
	}
	defer d.inner.Unpin()
	forEachVGraphEdgeWithPayload(d.inner.Base(), d.inner, node, mask, asOf, true, fn)
}

// Span implements View with zero allocations.
func (d *DeltaOverlay) Span(spanID SpanID) (Span, bool) {
	if d == nil || d.inner == nil {
		return Span{}, false
	}
	sp, ok := d.inner.Span(uint32(spanID))
	if !ok {
		return Span{}, false
	}
	return fromVGraphSpan(sp), true
}

// HyperByContextInto implements View with zero allocations under a lock-free pin.
func (d *DeltaOverlay) HyperByContextInto(contextID NodeID, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	if d == nil || d.inner == nil || !d.inner.Pin() {
		return dst
	}
	defer d.inner.Unpin()
	return appendVGraphHypersInto(d.inner.Base(), d.inner, contextID, filter, dst)
}

// SubtreeUnionIntersectInto runs SubtreeUnionIntersectInto over base + overlay.
func (d *DeltaOverlay) SubtreeUnionIntersectInto(anchor, subtreeRoot NodeID, filter EdgeFilter, scratch *IntersectScratch, dst []NodeID) []NodeID {
	if d == nil || d.inner == nil {
		return dst
	}
	return runSubtreeUnionIntersect(d.inner, anchor, subtreeRoot, filter, scratch, dst)
}

// PPRInto runs deterministic fixed-point Forward-Push PPR over base + overlay.
func (d *DeltaOverlay) PPRInto(seeds []NodeID, cfg PPRConfig, scratch *PPRScratch, dst []PPRScore) []PPRScore {
	if d == nil || d.inner == nil {
		return runPPR[*vgraph.DeltaOverlay](false, nil, seeds, cfg, scratch, dst)
	}
	return runPPR(true, d.inner, seeds, cfg, scratch, dst)
}

// PushPPRInto runs O(1/(alpha*epsilon)) sparse FIFO Forward-Push PPR over base + overlay.
func (d *DeltaOverlay) PushPPRInto(seeds []NodeID, cfg PushPPRConfig, scratch *PushPPRScratch, dst []PPRScore) []PPRScore {
	if d == nil || d.inner == nil {
		return runPushPPR[*vgraph.DeltaOverlay](false, nil, seeds, cfg, scratch, dst)
	}
	return runPushPPR(true, d.inner, seeds, cfg, scratch, dst)
}

// TypedWalkInto executes a bounded multi-hop DFA traversal over base + overlay,
// returning (out, truncatedFlags, err).
func (d *DeltaOverlay) TypedWalkInto(dfa *WalkDFA, seeds []NodeID, asOf Day, scratch *WalkScratch, out []WalkHit) ([]WalkHit, uint32, error) {
	if d == nil || d.inner == nil {
		return runTypedWalk[*vgraph.DeltaOverlay](false, nil, dfa, seeds, asOf, scratch, out)
	}
	return runTypedWalk(true, d.inner, dfa, seeds, asOf, scratch, out)
}

// SignedComponentsInto runs Davis clusterability decomposition over the induced
// subgraph on nodes across base + overlay.
func (d *DeltaOverlay) SignedComponentsInto(nodes []NodeID, posEdgeMask, negEdgeMask uint64, asOf Day, scratch *SignedScratch) (SignedResult, error) {
	if d == nil || d.inner == nil {
		return SignedResult{}, vgraph.ErrClosed
	}
	return runSignedComponents(d.inner, nodes, posEdgeMask, negEdgeMask, asOf, scratch)
}

// TraverseTypedInto performs bounded-hop deterministic BFS over base + overlay.
func (d *DeltaOverlay) TraverseTypedInto(seeds []NodeID, maxHops int, dir Direction, filter EdgeFilter, scratch *TraverseScratch, dst []NodeID) []NodeID {
	if d == nil || d.inner == nil || len(seeds) == 0 {
		return dst
	}
	if scratch == nil {
		scratch = &TraverseScratch{}
	}
	scratch.seedBuf = copyNodeIDsToUint32(scratch.seedBuf, seeds)
	if !d.inner.Pin() {
		return dst
	}
	defer d.inner.Unpin()
	return vgraph.TraversePinnedInto(nil, d.inner, scratch.seedBuf, maxHops, vgraph.Direction(dir), toVGraphEdgeFilter(filter), &scratch.inner, dst)
}

// ShortestPathInto appends a deterministic minimum-cost path from src to dst
// over base + overlay; see Analyzer.ShortestPathInto.
func (d *DeltaOverlay) ShortestPathInto(src, dst NodeID, dir Direction, filter EdgeFilter, weight func(Edge) uint64, scratch *ShortestPathScratch, path []NodeID) ([]NodeID, uint64, bool) {
	if d == nil || d.inner == nil {
		return path, 0, false
	}
	return runShortestPath(d.inner, src, dst, dir, filter, weight, scratch, path)
}

// StronglyConnectedComponentsInto partitions base + overlay nodes into
// strongly connected components over live edges; see
// Analyzer.StronglyConnectedComponentsInto.
func (d *DeltaOverlay) StronglyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	if d == nil || d.inner == nil {
		return members, append(offsets, 0)
	}
	return runComponents(d.inner, true, filter, scratch, members, offsets)
}

// WeaklyConnectedComponentsInto partitions base + overlay nodes into weakly
// connected components over live edges; see
// Analyzer.WeaklyConnectedComponentsInto.
func (d *DeltaOverlay) WeaklyConnectedComponentsInto(filter EdgeFilter, scratch *ComponentScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32) {
	if d == nil || d.inner == nil {
		return members, append(offsets, 0)
	}
	return runComponents(d.inner, false, filter, scratch, members, offsets)
}

// Closed reports whether Close has already been initiated on d.
func (d *DeltaOverlay) Closed() bool {
	if d == nil || d.inner == nil {
		return true
	}
	return d.inner.Closed()
}

// Close implements Reader idempotently.
func (d *DeltaOverlay) Close() error {
	if d == nil || d.inner == nil {
		return nil
	}
	return d.inner.Close()
}
