package graph

import (
	"github.com/thesyncim/vibedb/internal/vgraph"
)

// ErrInvalidPayloadWidth reports an edge payload width exceeding
// MaxEdgePayloadWidth, a payload slice whose length disagrees with its
// EdgeType's configured width, or an incompatible width change after edges
// of that type already exist.
var ErrInvalidPayloadWidth = vgraph.ErrInvalidPayloadWidth

// DocSpanSource explicitly identifies the backing namespace of a DocSpanRange.
type DocSpanSource uint8

const (
	// DocSpanSourceImplicit represents direct dense ordinals [Start, Start+Count).
	DocSpanSourceImplicit DocSpanSource = DocSpanSource(vgraph.DocSpanSourceImplicit)
	// DocSpanSourceBaseTable indexes the sealed VGRAPH01 document-ordinal table.
	DocSpanSourceBaseTable DocSpanSource = DocSpanSource(vgraph.DocSpanSourceBaseTable)
	// DocSpanSourceOverlayTable indexes a DeltaOverlay's appended document-ordinal table.
	DocSpanSourceOverlayTable DocSpanSource = DocSpanSource(vgraph.DocSpanSourceOverlayTable)
)

// DocSpanRange identifies one contiguous range [Start, Start+Count) of dense
// document ordinals owned by a graph node within an explicit Source namespace.
type DocSpanRange struct {
	Start  uint32
	Count  uint32
	Source DocSpanSource
}

// HashKey computes a deterministic, architecture-independent 64-bit external
// key hash parameterized by a graph generation's fixed HashSeed. A raw value
// of 0 is remapped to 1 because KeyHash 0 is reserved as the empty sentinel.
func HashKey(seed uint64, key []byte) uint64 {
	return vgraph.HashKey(seed, key)
}

// VGraphBuilder builds and seals an immutable, 64 KB-aligned VGRAPH01 file
// backed by memory-mapped SoA node tables and bidirectional CSR adjacency.
type VGraphBuilder struct {
	inner *vgraph.Builder
}

// NewVGraphBuilder creates a new VGRAPH01 builder for generation.
func NewVGraphBuilder(generation uint64) *VGraphBuilder {
	return &VGraphBuilder{inner: vgraph.NewBuilder(generation)}
}

// SetHashSeed configures the fixed 64-bit hash seed persisted in the file header.
func (b *VGraphBuilder) SetHashSeed(seed uint64) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetHashSeed(seed)
}

// SetNormalizerHash records the 32-byte normalizer digest persisted in the file header.
func (b *VGraphBuilder) SetNormalizerHash(h [32]byte) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetNormalizerHash(h)
}

// AddNode appends a node and returns its dense NodeID.
func (b *VGraphBuilder) AddNode(meta NodeMeta) (NodeID, error) {
	if b == nil || b.inner == nil {
		return InvalidNodeID, vgraph.ErrClosed
	}
	id, err := b.inner.AddNode(toVGraphNodeMeta(meta))
	return NodeID(id), err
}

// SetColdRecord attaches an optional variable-length opaque payload to node id.
func (b *VGraphBuilder) SetColdRecord(id NodeID, payload []byte) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetColdRecord(uint32(id), payload)
}

// SetEdgePayloadWidth configures the fixed opaque payload byte width
// [0, MaxEdgePayloadWidth] for edgeType. Width 0 disables payloads.
func (b *VGraphBuilder) SetEdgePayloadWidth(edgeType EdgeType, width uint8) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetEdgePayloadWidth(uint8(edgeType), width)
}

// AddEdge records a directed edge (src -> e.Target) and indexes its reverse incoming edge.
// Fails closed with ErrInvalidPayloadWidth if e.Type has a non-zero configured payload width.
func (b *VGraphBuilder) AddEdge(src NodeID, e Edge) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AddEdge(uint32(src), toVGraphEdge(e))
}

// AddEdgeWithPayload records a directed edge (src -> e.Target) along with its
// fixed-width opaque payload and mirrors both into incoming adjacency.
func (b *VGraphBuilder) AddEdgeWithPayload(src NodeID, e Edge, payload []byte) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AddEdgeWithPayload(uint32(src), toVGraphEdge(e), payload)
}

// AddSpan appends a provenance span and returns its dense SpanID.
func (b *VGraphBuilder) AddSpan(sp Span) (SpanID, error) {
	if b == nil || b.inner == nil {
		return InvalidSpanID, vgraph.ErrClosed
	}
	id, err := b.inner.AddSpan(toVGraphSpan(sp))
	return SpanID(id), err
}

// AddHyper records a 3-ary contextual hyperedge indexed by h.Context.
func (b *VGraphBuilder) AddHyper(h HyperTuple) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.AddHyper(toVGraphHyper(h))
}

// SetDocSpans sets the optional dense document-ordinal table referenced by TreeLink.
func (b *VGraphBuilder) SetDocSpans(docOrds []uint32) error {
	if b == nil || b.inner == nil {
		return vgraph.ErrClosed
	}
	return b.inner.SetDocSpans(docOrds)
}

// SealBytes validates and serializes the graph into a 64 KB-aligned VGRAPH01 byte slice.
func (b *VGraphBuilder) SealBytes() ([]byte, error) {
	if b == nil || b.inner == nil {
		return nil, vgraph.ErrClosed
	}
	return b.inner.SealBytes()
}

// SealToFile atomically seals the graph to path and returns its BaseContentSHA256 digest.
func (b *VGraphBuilder) SealToFile(path string) ([32]byte, error) {
	if b == nil || b.inner == nil {
		return [32]byte{}, vgraph.ErrClosed
	}
	return b.inner.SealToFile(path)
}

// VGraphReader wraps a sealed memory-mapped VGRAPH01 image and implements
// graph.Reader (and graph.View) with zero allocations on hot read paths.
type VGraphReader struct {
	inner *vgraph.Reader
}

var (
	_ View   = (*VGraphReader)(nil)
	_ Reader = (*VGraphReader)(nil)
)

func (*VGraphReader) graphViewSealed() {}

// OpenVGraph memory-maps a sealed VGRAPH01 file read-only and fast-verifies its
// header, padding, per-section CRC32C/XXH64 checksums, and structural invariants.
func OpenVGraph(path string) (*VGraphReader, error) {
	r, err := vgraph.OpenFile(path)
	if err != nil {
		return nil, err
	}
	return &VGraphReader{inner: r}, nil
}

// OpenVGraphBytes opens a sealed VGRAPH01 image from an immutable byte slice.
func OpenVGraphBytes(data []byte) (*VGraphReader, error) {
	r, err := vgraph.OpenBytes(data)
	if err != nil {
		return nil, err
	}
	return &VGraphReader{inner: r}, nil
}

// Generation implements View.
func (r *VGraphReader) Generation() uint64 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.Generation()
}

// HashSeed returns the fixed hash seed recorded in the VGRAPH01 header.
func (r *VGraphReader) HashSeed() uint64 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.HashSeed()
}

// NormalizerHash returns the 32-byte normalizer digest recorded in the header.
func (r *VGraphReader) NormalizerHash() [32]byte {
	if r == nil || r.inner == nil {
		return [32]byte{}
	}
	return r.inner.NormalizerHash()
}

// BaseContentSHA256 returns the full SHA-256 content digest recorded at Seal time.
func (r *VGraphReader) BaseContentSHA256() [32]byte {
	if r == nil || r.inner == nil {
		return [32]byte{}
	}
	return r.inner.BaseContentSHA256()
}

// VerifyFullSHA256 recomputes the full SHA-256 digest over the sealed image.
func (r *VGraphReader) VerifyFullSHA256() error {
	if r == nil || r.inner == nil {
		return vgraph.ErrClosed
	}
	return r.inner.VerifyFullSHA256()
}

// NodeCount implements View.
func (r *VGraphReader) NodeCount() uint32 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.NodeCount()
}

// EdgeCount implements View.
func (r *VGraphReader) EdgeCount() uint64 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.EdgeCount()
}

// LookupByHash implements View with zero allocations.
func (r *VGraphReader) LookupByHash(keyHash uint64) (NodeID, bool) {
	if r == nil || r.inner == nil {
		return InvalidNodeID, false
	}
	id, ok := r.inner.LookupByHash(keyHash)
	return NodeID(id), ok
}

// NodeMeta implements View with zero allocations.
func (r *VGraphReader) NodeMeta(id NodeID) (NodeMeta, bool) {
	if r == nil || r.inner == nil {
		return NodeMeta{}, false
	}
	m, ok := r.inner.NodeMeta(uint32(id))
	if !ok {
		return NodeMeta{}, false
	}
	return fromVGraphNodeMeta(m), true
}

// SubtreeContains reports in O(1) time whether node lies inside ancestor's subtree.
func (r *VGraphReader) SubtreeContains(ancestor, node NodeID) bool {
	if r == nil || r.inner == nil {
		return false
	}
	return r.inner.SubtreeContains(uint32(ancestor), uint32(node))
}

// ColdRecordInto implements View by appending node id's optional cold payload
// into dst while holding a mapping pin. Zero allocations when dst has cap;
// copied bytes remain safely valid after Close.
func (r *VGraphReader) ColdRecordInto(id NodeID, dst []byte) ([]byte, bool) {
	if r == nil || r.inner == nil {
		return dst, false
	}
	return r.inner.ColdRecordInto(uint32(id), dst)
}

// ColdRecord returns an owned copy of node id's optional cold payload (copied
// while pinned so it remains safe after Close). For zero-allocation reads, use
// ColdRecordInto with a reusable buffer.
func (r *VGraphReader) ColdRecord(id NodeID) ([]byte, bool) {
	if r == nil || r.inner == nil {
		return nil, false
	}
	return r.inner.ColdRecord(uint32(id))
}

func appendBaseDocSpans(dst []DocSpanRange, base *vgraph.Reader, id uint32) []DocSpanRange {
	tr, ok := base.NodeTreeLinkUnpinned(id)
	if ok && tr.DocSpanCount > 0 {
		src := DocSpanSourceImplicit
		if base.HasDocSpanTable() {
			src = DocSpanSourceBaseTable
		}
		dst = append(dst, DocSpanRange{Start: tr.DocSpanStart, Count: tr.DocSpanCount, Source: src})
	}
	return dst
}

func appendFilteredVGraphEdges(dst []Edge, raw []vgraph.CSREdge, filter EdgeFilter, noFilter bool) []Edge {
	for i := range raw {
		e := fromVGraphEdge(raw[i])
		if noFilter || filter.Matches(e) {
			dst = append(dst, e)
		}
	}
	return dst
}

func appendFilteredVGraphHypers(dst []HyperTuple, raw []vgraph.HyperTuple, filter HyperFilter, noFilter bool) []HyperTuple {
	for i := range raw {
		h := fromVGraphHyper(raw[i])
		if noFilter || filter.Matches(h) {
			dst = append(dst, h)
		}
	}
	return dst
}

func appendVGraphEdgesInto(base *vgraph.Reader, delta *vgraph.DeltaOverlay, id NodeID, filter EdgeFilter, incoming bool, dst []Edge) []Edge {
	uid := uint32(id)
	noFilter := !filter.HasType && !filter.HasMaxFromDay && filter.MinConfidence == 0
	var raw []vgraph.CSREdge
	if incoming {
		raw = base.RawInEdges(uid)
	} else {
		raw = base.RawOutEdges(uid)
	}
	if delta == nil || !delta.NodeHasDelta(uid) {
		return appendFilteredVGraphEdges(dst, raw, filter, noFilter)
	}
	var start, end uint64
	var ok bool
	if incoming {
		start, end, ok = base.InEdgeRangeUnpinned(uid)
	} else {
		start, end, ok = base.OutEdgeRangeUnpinned(uid)
	}
	if ok && start < end {
		for idx := uint64(0); idx < end-start; idx++ {
			pos := start + idx
			if incoming {
				if delta.InTombstoned(pos) {
					continue
				}
			} else if delta.OutTombstoned(pos) {
				continue
			}
			e := fromVGraphEdge(raw[idx])
			if noFilter || filter.Matches(e) {
				dst = append(dst, e)
			}
		}
	}
	if incoming {
		return appendFilteredVGraphEdges(dst, delta.AddedInEdges(uid), filter, noFilter)
	}
	return appendFilteredVGraphEdges(dst, delta.AddedOutEdges(uid), filter, noFilter)
}

func appendVGraphHypersInto(base *vgraph.Reader, delta *vgraph.DeltaOverlay, contextID NodeID, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	uid := uint32(contextID)
	noFilter := !filter.HasType && !filter.HasRole && !filter.HasMaxFromDay
	dst = appendFilteredVGraphHypers(dst, base.RawHypers(uid), filter, noFilter)
	if delta != nil && delta.NodeHasDelta(uid) {
		dst = appendFilteredVGraphHypers(dst, delta.AddedHypers(uid), filter, noFilter)
	}
	return dst
}

// DocSpansInto appends node id's document-ordinal span ranges (with explicit
// DocSpanSource) to dst with zero allocations under a single outer pin.
func (r *VGraphReader) DocSpansInto(id NodeID, dst []DocSpanRange) []DocSpanRange {
	if r == nil || r.inner == nil || !r.inner.Pin() {
		return dst
	}
	defer r.inner.Unpin()
	return appendBaseDocSpans(dst, r.inner, uint32(id))
}

// DocOrdsInto expands node id's owned dense document ordinals into dst with zero allocations.
func (r *VGraphReader) DocOrdsInto(id NodeID, dst []uint32) []uint32 {
	if r == nil || r.inner == nil {
		return dst
	}
	return r.inner.DocOrdsInto(uint32(id), dst)
}

// OutEdgesInto implements View with zero allocations under a lock-free mapping pin.
func (r *VGraphReader) OutEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	if r == nil || r.inner == nil || !r.inner.Pin() {
		return dst
	}
	defer r.inner.Unpin()
	return appendVGraphEdgesInto(r.inner, nil, id, filter, false, dst)
}

// InEdgesInto implements View with zero allocations under a lock-free mapping pin.
func (r *VGraphReader) InEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	if r == nil || r.inner == nil || !r.inner.Pin() {
		return dst
	}
	defer r.inner.Unpin()
	return appendVGraphEdgesInto(r.inner, nil, id, filter, true, dst)
}

// OutEdgeRange returns the CSR edge index range [start, end) of outgoing edges
// for id. Zero allocations.
func (r *VGraphReader) OutEdgeRange(id NodeID) (uint64, uint64, bool) {
	if r == nil || r.inner == nil {
		return 0, 0, false
	}
	return r.inner.OutEdgeRange(uint32(id))
}

// InEdgeRange returns the CSR edge index range [start, end) of incoming edges
// for id. Zero allocations.
func (r *VGraphReader) InEdgeRange(id NodeID) (uint64, uint64, bool) {
	if r == nil || r.inner == nil {
		return 0, 0, false
	}
	return r.inner.InEdgeRange(uint32(id))
}

// PayloadWidth implements View with zero allocations.
func (r *VGraphReader) PayloadWidth(edgeType EdgeType) uint8 {
	if r == nil || r.inner == nil {
		return 0
	}
	return r.inner.PayloadWidth(uint8(edgeType))
}

// OutEdgePayloadCopy copies the fixed-width payload of outgoing CSR edge
// edgeIdx into dst[:width] while pinned and returns true. Copied bytes remain
// safely valid after Close. Zero allocations.
func (r *VGraphReader) OutEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if r == nil || r.inner == nil {
		return false
	}
	return r.inner.OutEdgePayloadCopy(edgeIdx, dst)
}

// InEdgePayloadCopy copies the fixed-width payload of incoming CSR edge
// edgeIdx into dst[:width] while pinned and returns true. Copied bytes remain
// safely valid after Close. Zero allocations.
func (r *VGraphReader) InEdgePayloadCopy(edgeIdx uint64, dst []byte) bool {
	if r == nil || r.inner == nil {
		return false
	}
	return r.inner.InEdgePayloadCopy(edgeIdx, dst)
}

func forEachVGraphEdgeWithPayload(
	base *vgraph.Reader,
	delta *vgraph.DeltaOverlay,
	node NodeID,
	mask EdgeTypeMask,
	asOf Day,
	incoming bool,
	fn func(e Edge, payload []byte) bool,
) {
	uid := uint32(node)
	allTypes := mask.IsAll()
	filterDay := asOf != UnknownDay
	asOfRaw := int32(asOf)
	hasDelta := delta != nil && delta.NodeHasDelta(uid)
	var start, end uint64
	var ok bool
	if incoming {
		start, end, ok = base.InEdgeRangeUnpinned(uid)
	} else {
		start, end, ok = base.OutEdgeRangeUnpinned(uid)
	}
	if ok && start < end {
		var raw []vgraph.CSREdge
		if incoming {
			raw = base.RawInEdges(uid)
		} else {
			raw = base.RawOutEdges(uid)
		}
		for i := range raw {
			pos := start + uint64(i)
			if hasDelta {
				if incoming {
					if delta.InTombstoned(pos) {
						continue
					}
				} else if delta.OutTombstoned(pos) {
					continue
				}
			}
			e := raw[i]
			if !allTypes && !mask.Has(EdgeType(e.Type)) {
				continue
			}
			if filterDay && e.FromDay != vgraph.UnknownDay && e.FromDay > asOfRaw {
				continue
			}
			var payload []byte
			if incoming {
				payload, _ = base.RawInEdgePayload(pos)
			} else {
				payload, _ = base.RawOutEdgePayload(pos)
			}
			if !fn(fromVGraphEdge(e), payload) {
				return
			}
		}
	}
	if hasDelta {
		if incoming {
			forEachGraphAddedWithPayload(delta.AddedInEdges(uid), delta.AddedInEdgePayloads(uid), mask, asOf, fn)
		} else {
			forEachGraphAddedWithPayload(delta.AddedOutEdges(uid), delta.AddedOutEdgePayloads(uid), mask, asOf, fn)
		}
	}
}

// ForEachOutWithPayload implements View with zero allocations under a single
// lock-free mapping pin. Empty masks fail closed and visit zero edges.
func (r *VGraphReader) ForEachOutWithPayload(node NodeID, mask EdgeTypeMask, asOf Day, fn func(e Edge, payload []byte) bool) {
	if r == nil || r.inner == nil || fn == nil || mask.IsZero() || !r.inner.Pin() {
		return
	}
	defer r.inner.Unpin()
	forEachVGraphEdgeWithPayload(r.inner, nil, node, mask, asOf, false, fn)
}

// ForEachInWithPayload implements View with zero allocations under a single
// lock-free mapping pin. Empty masks fail closed and visit zero edges.
func (r *VGraphReader) ForEachInWithPayload(node NodeID, mask EdgeTypeMask, asOf Day, fn func(e Edge, payload []byte) bool) {
	if r == nil || r.inner == nil || fn == nil || mask.IsZero() || !r.inner.Pin() {
		return
	}
	defer r.inner.Unpin()
	forEachVGraphEdgeWithPayload(r.inner, nil, node, mask, asOf, true, fn)
}

// Span implements View with zero allocations.
func (r *VGraphReader) Span(spanID SpanID) (Span, bool) {
	if r == nil || r.inner == nil {
		return Span{}, false
	}
	sp, ok := r.inner.Span(uint32(spanID))
	if !ok {
		return Span{}, false
	}
	return fromVGraphSpan(sp), true
}

// HyperByContextInto implements View with zero allocations under a lock-free pin.
func (r *VGraphReader) HyperByContextInto(contextID NodeID, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	if r == nil || r.inner == nil || !r.inner.Pin() {
		return dst
	}
	defer r.inner.Unpin()
	return appendVGraphHypersInto(r.inner, nil, contextID, filter, dst)
}

// Closed reports whether Close has already been initiated on r.
func (r *VGraphReader) Closed() bool {
	if r == nil || r.inner == nil {
		return true
	}
	return r.inner.Closed()
}

// Close implements Reader idempotently.
func (r *VGraphReader) Close() error {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.Close()
}

func toVGraphNodeMeta(m NodeMeta) vgraph.NodeMeta {
	return vgraph.NodeMeta{
		KeyHash:   m.KeyHash,
		ID:        uint32(m.ID),
		ScopeMask: m.ScopeMask,
		FromDay:   int32(m.FromDay),
		ToDay:     int32(m.ToDay),
		Flags:     m.Flags,
		Kind:      uint16(m.Kind),
		Tree: vgraph.TreeLink{
			Parent:       uint32(m.Tree.Parent),
			SubtreeEnd:   uint32(m.Tree.SubtreeEnd),
			DocSpanStart: m.Tree.DocSpanStart,
			DocSpanCount: m.Tree.DocSpanCount,
		},
	}
}

func fromVGraphNodeMeta(m vgraph.NodeMeta) NodeMeta {
	return NodeMeta{
		KeyHash:   m.KeyHash,
		ID:        NodeID(m.ID),
		ScopeMask: m.ScopeMask,
		FromDay:   Day(m.FromDay),
		ToDay:     Day(m.ToDay),
		Flags:     m.Flags,
		Kind:      NodeKind(m.Kind),
		Tree: TreeLink{
			Parent:       NodeID(m.Tree.Parent),
			SubtreeEnd:   NodeID(m.Tree.SubtreeEnd),
			DocSpanStart: m.Tree.DocSpanStart,
			DocSpanCount: m.Tree.DocSpanCount,
		},
	}
}

func toVGraphEdge(e Edge) vgraph.CSREdge {
	return vgraph.CSREdge{
		Target:  uint32(e.Target),
		Span:    uint32(e.Span),
		FromDay: int32(e.FromDay),
		Type:    uint8(e.Type),
		Conf:    e.Confidence,
		Cond:    e.Condition,
	}
}

func fromVGraphEdge(e vgraph.CSREdge) Edge {
	return Edge{
		Target:     NodeID(e.Target),
		Span:       SpanID(e.Span),
		FromDay:    Day(e.FromDay),
		Type:       EdgeType(e.Type),
		Confidence: e.Conf,
		Condition:  e.Cond,
	}
}

func toVGraphSpan(s Span) vgraph.ProvenanceSpan {
	return vgraph.ProvenanceSpan{
		DocOrd:    s.DocOrd,
		StartByte: s.StartByte,
		EndByte:   s.EndByte,
		Flags:     s.Flags,
	}
}

func fromVGraphSpan(s vgraph.ProvenanceSpan) Span {
	return Span{
		DocOrd:    s.DocOrd,
		StartByte: s.StartByte,
		EndByte:   s.EndByte,
		Flags:     s.Flags,
	}
}

func toVGraphHyper(h HyperTuple) vgraph.HyperTuple {
	return vgraph.HyperTuple{
		Context: uint32(h.Context),
		Subject: uint32(h.Subject),
		Object:  uint32(h.Object),
		Span:    uint32(h.Span),
		FromDay: int32(h.FromDay),
		Type:    uint8(h.Type),
		Role:    h.Role,
		Flags:   h.Flags,
	}
}

func fromVGraphHyper(h vgraph.HyperTuple) HyperTuple {
	return HyperTuple{
		Context: NodeID(h.Context),
		Subject: NodeID(h.Subject),
		Object:  NodeID(h.Object),
		Span:    SpanID(h.Span),
		FromDay: Day(h.FromDay),
		Type:    EdgeType(h.Type),
		Role:    h.Role,
		Flags:   h.Flags,
	}
}

func toVGraphEdgeFilter(f EdgeFilter) vgraph.EdgeFilter {
	return vgraph.EdgeFilter{
		HasType:       f.HasType,
		Type:          uint8(f.Type),
		HasMaxFromDay: f.HasMaxFromDay,
		MaxFromDay:    int32(f.MaxFromDay),
		MinConfidence: f.MinConfidence,
	}
}
