package graph

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// Sentinel errors returned by MemoryBuilder and VGraphBuilder construction and
// validation. Both builders wrap the same sentinel for the same tree, node id,
// span reference, and duplicate key violation.
var (
	// ErrInvalidNodeID reports a node ordinal outside [0, NodeCount()) or an
	// exhausted node capacity.
	ErrInvalidNodeID = vgraph.ErrInvalidNodeID

	// ErrInvalidSpanID reports an edge or hyperedge referencing an unknown
	// SpanID, or a span that cannot be added.
	ErrInvalidSpanID = vgraph.ErrInvalidSpanID

	// ErrInvalidTree reports a malformed pre-order TreeLink invariant or
	// document-ordinal span.
	ErrInvalidTree = vgraph.ErrInvalidTree

	// ErrBuilderBuilt reports a mutation or duplicate Build call on an already-built
	// MemoryBuilder.
	ErrBuilderBuilt = errors.New("graph: memory builder already built")

	// ErrDuplicateKeyHash reports registering a non-zero KeyHash already assigned to
	// another node in the same generation.
	ErrDuplicateKeyHash = vgraph.ErrDuplicateKeyHash
)

// MemoryBuilder constructs an immutable in-memory MemoryReader implementing Reader.
// It is intended for unit tests, lightweight embedded graphs, and reference parity
// checks against sealed disk-backed graph formats.
//
// MemoryBuilder enforces the rules VGraphBuilder applies at seal time (pre-order
// TreeLinks, document spans, span ranges and references, and capacity limits),
// so every built MemoryReader can be sealed into the VGRAPH01 image its
// algorithm methods run on, unless that image would exceed the platform's
// addressable size.
type MemoryBuilder struct {
	generation       uint64
	hashSeed         uint64
	nodes            []NodeMeta
	hashIndex        u64NodeMap
	outEdges         [][]Edge
	inEdges          [][]Edge
	payloadWidths    [256]uint8
	edgeTypeSeen     [256]bool
	outPayloads      [][][]byte
	inPayloads       [][][]byte
	payloadEdgeCount uint64
	spans            []Span
	hypers           u32HyperMap
	hyperCount       uint64
	cold             [][]byte
	docSpans         []uint32
	edgeCount        uint64
	onClose          func() error
	built            bool
}

// NewMemoryBuilder creates an empty builder for the specified graph generation
// with the default hash seed (the same default VGraphBuilder uses).
func NewMemoryBuilder(generation uint64) *MemoryBuilder {
	return &MemoryBuilder{
		generation: generation,
		hashSeed:   vgraph.DefaultHashSeed,
	}
}

// SetHashSeed records the fixed 64-bit seed the application used to compute
// this generation's KeyHash values (see HashKey); MemoryReader.HashSeed reports
// it. It does not rehash existing nodes.
func (b *MemoryBuilder) SetHashSeed(seed uint64) error {
	if b.built {
		return ErrBuilderBuilt
	}
	b.hashSeed = seed
	return nil
}

// SetColdRecord attaches an optional variable-length opaque payload to node id,
// copying payload; an empty payload clears it. Returns ErrInvalidNodeID if id
// has not been added.
func (b *MemoryBuilder) SetColdRecord(id NodeID, payload []byte) error {
	if b.built {
		return ErrBuilderBuilt
	}
	if uint64(id) >= uint64(len(b.nodes)) {
		return fmt.Errorf("%w: node=%d count=%d", ErrInvalidNodeID, id, len(b.nodes))
	}
	if len(payload) == 0 {
		if b.cold != nil {
			b.cold[id] = nil
		}
		return nil
	}
	if b.cold == nil {
		b.cold = make([][]byte, len(b.nodes))
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	b.cold[id] = cp
	return nil
}

// SetDocSpans sets the optional dense document-ordinal table referenced by
// TreeLink.DocSpanStart and TreeLink.DocSpanCount, copying docOrds; an empty
// table means node spans are implicit ordinal ranges. Build checks every
// node's span against it.
func (b *MemoryBuilder) SetDocSpans(docOrds []uint32) error {
	if b.built {
		return ErrBuilderBuilt
	}
	if uint64(len(docOrds)) > math.MaxUint32 {
		return fmt.Errorf("%w: doc span table length %d exceeds %d", ErrInvalidTree, len(docOrds), uint64(math.MaxUint32))
	}
	if len(docOrds) == 0 {
		b.docSpans = nil
		return nil
	}
	b.docSpans = append([]uint32(nil), docOrds...)
	return nil
}

// AddNode appends a node, assigns its dense NodeID, and records KeyHash when
// non-zero. An all-zero TreeLink is normalized to a standalone root leaf
// {Parent: InvalidNodeID, SubtreeEnd: id}. It returns ErrDuplicateKeyHash for
// a KeyHash already in use and ErrInvalidNodeID once the node capacity or the
// keyed-node capacity of one sealed image is exhausted.
func (b *MemoryBuilder) AddNode(meta NodeMeta) (NodeID, error) {
	if b.built {
		return InvalidNodeID, ErrBuilderBuilt
	}
	id := NodeID(len(b.nodes))
	if id == InvalidNodeID {
		return InvalidNodeID, fmt.Errorf("%w: node capacity exhausted", ErrInvalidNodeID)
	}
	if meta.KeyHash != 0 {
		if _, exists := b.hashIndex.get(meta.KeyHash); exists {
			return InvalidNodeID, fmt.Errorf("%w: 0x%x", ErrDuplicateKeyHash, meta.KeyHash)
		}
		if b.hashIndex.len() >= vgraph.MaxKeyedNodes {
			return InvalidNodeID, fmt.Errorf("%w: keyed node capacity %d exhausted", ErrInvalidNodeID, vgraph.MaxKeyedNodes)
		}
	}
	meta.ID = id
	if meta.Tree == (TreeLink{}) {
		meta.Tree = TreeLink{
			Parent:     InvalidNodeID,
			SubtreeEnd: id,
		}
	}
	b.nodes = append(b.nodes, meta)
	b.outEdges = append(b.outEdges, nil)
	b.inEdges = append(b.inEdges, nil)
	if b.outPayloads != nil {
		b.outPayloads = append(b.outPayloads, nil)
	}
	if b.inPayloads != nil {
		b.inPayloads = append(b.inPayloads, nil)
	}
	if b.cold != nil {
		b.cold = append(b.cold, nil)
	}
	if meta.KeyHash != 0 {
		b.hashIndex.set(meta.KeyHash, id)
	}
	return id, nil
}

// SetEdgePayloadWidth configures the fixed opaque payload byte width
// [0, MaxEdgePayloadWidth] for edgeType. Changing width after edges of edgeType
// have already been added fails closed with ErrInvalidPayloadWidth.
func (b *MemoryBuilder) SetEdgePayloadWidth(edgeType EdgeType, width uint8) error {
	if b.built {
		return ErrBuilderBuilt
	}
	if width > MaxEdgePayloadWidth {
		return fmt.Errorf("%w: edge type %d width %d > %d",
			ErrInvalidPayloadWidth, edgeType, width, MaxEdgePayloadWidth)
	}
	if b.payloadWidths[edgeType] == width {
		return nil
	}
	if b.edgeTypeSeen[edgeType] {
		return fmt.Errorf("%w: edge type %d already has edges with width %d",
			ErrInvalidPayloadWidth, edgeType, b.payloadWidths[edgeType])
	}
	b.payloadWidths[edgeType] = width
	return nil
}

// AddEdge records a directed edge from src to e.Target and indexes its reverse
// incoming edge (with Target = src) on e.Target. Edges are returned in insertion order.
// Fails closed with ErrInvalidPayloadWidth if e.Type has a non-zero configured
// payload width; use AddEdgeWithPayload instead.
func (b *MemoryBuilder) AddEdge(src NodeID, e Edge) error {
	return b.AddEdgeWithPayload(src, e, nil)
}

func appendMemPayload(slots *[][][]byte, totalNodes int, id NodeID, prevLen int, cp []byte) {
	if *slots == nil {
		*slots = make([][][]byte, totalNodes)
	}
	cur := (*slots)[id]
	if cap(cur) < prevLen+1 {
		newCap := max(prevLen+1, len(cur)*2)
		padded := make([][]byte, prevLen, newCap)
		copy(padded, cur)
		cur = padded
	} else if len(cur) < prevLen {
		clear(cur[len(cur):prevLen])
		cur = cur[:prevLen]
	}
	(*slots)[id] = append(cur, cp)
}

// AddEdgeWithPayload records a directed edge (src -> e.Target) along with its
// fixed-width opaque payload and mirrors both into incoming adjacency. It
// returns ErrInvalidPayloadWidth when len(payload) differs from the configured
// width or the payload-edge capacity (2^32-1) is exhausted.
func (b *MemoryBuilder) AddEdgeWithPayload(src NodeID, e Edge, payload []byte) error {
	if b.built {
		return ErrBuilderBuilt
	}
	n := uint32(len(b.nodes))
	if uint32(src) >= n || uint32(e.Target) >= n {
		return fmt.Errorf("%w: src=%d target=%d nodes=%d", ErrInvalidNodeID, src, e.Target, n)
	}
	want := int(b.payloadWidths[e.Type])
	if len(payload) != want {
		return fmt.Errorf("%w: edge type %d payload length %d != configured width %d",
			ErrInvalidPayloadWidth, e.Type, len(payload), want)
	}
	if want > 0 && b.payloadEdgeCount >= math.MaxUint32 {
		return fmt.Errorf("%w: payload edge capacity exhausted", ErrInvalidPayloadWidth)
	}
	outPrevLen := len(b.outEdges[src])
	inPrevLen := len(b.inEdges[e.Target])
	b.outEdges[src] = append(b.outEdges[src], e)
	rev := e
	rev.Target = src
	b.inEdges[e.Target] = append(b.inEdges[e.Target], rev)
	if want > 0 {
		cp := make([]byte, want)
		copy(cp, payload)
		cp = cp[:want:want]
		appendMemPayload(&b.outPayloads, len(b.nodes), src, outPrevLen, cp)
		appendMemPayload(&b.inPayloads, len(b.nodes), e.Target, inPrevLen, cp)
		b.payloadEdgeCount++
	} else {
		if b.outPayloads != nil && b.outPayloads[src] != nil {
			b.outPayloads[src] = append(b.outPayloads[src], nil)
		}
		if b.inPayloads != nil && b.inPayloads[e.Target] != nil {
			b.inPayloads[e.Target] = append(b.inPayloads[e.Target], nil)
		}
	}
	b.edgeTypeSeen[e.Type] = true
	b.edgeCount++
	return nil
}

// AddSpan appends a provenance span and returns its dense SpanID. It returns
// ErrInvalidSpanID if StartByte > EndByte or the span capacity is exhausted.
func (b *MemoryBuilder) AddSpan(sp Span) (SpanID, error) {
	if b.built {
		return InvalidSpanID, ErrBuilderBuilt
	}
	if sp.StartByte > sp.EndByte {
		return InvalidSpanID, fmt.Errorf("%w: span start %d > end %d", ErrInvalidSpanID, sp.StartByte, sp.EndByte)
	}
	id := SpanID(len(b.spans))
	if id == InvalidSpanID {
		return InvalidSpanID, fmt.Errorf("%w: span capacity exhausted", ErrInvalidSpanID)
	}
	b.spans = append(b.spans, sp)
	return id, nil
}

// AddHyper records a 3-ary contextual hyperedge indexed by h.Context. It
// returns ErrInvalidNodeID for an out-of-range node or once the hyperedge
// capacity (2^32-1) is exhausted.
func (b *MemoryBuilder) AddHyper(h HyperTuple) error {
	if b.built {
		return ErrBuilderBuilt
	}
	n := uint32(len(b.nodes))
	if uint32(h.Context) >= n || uint32(h.Subject) >= n || uint32(h.Object) >= n {
		return fmt.Errorf("%w: hyper tuple (%d,%d,%d) nodes=%d",
			ErrInvalidNodeID, h.Context, h.Subject, h.Object, n)
	}
	if b.hyperCount >= math.MaxUint32 {
		return fmt.Errorf("%w: hyper tuple capacity exhausted", ErrInvalidNodeID)
	}
	b.hypers.appendTuple(h)
	b.hyperCount++
	return nil
}

// SetOnClose attaches an optional teardown callback invoked once when the built
// MemoryReader is closed. Returns ErrBuilderBuilt if Build has already run.
func (b *MemoryBuilder) SetOnClose(fn func() error) error {
	if b.built {
		return ErrBuilderBuilt
	}
	b.onClose = fn
	return nil
}

// Build validates all tree links and span references and finalizes b into an
// immutable MemoryReader. Subsequent calls on b fail with ErrBuilderBuilt.
//
// Tree links must form a strict pre-order forest, exactly as VGraphBuilder
// requires: for each node i in order, the enclosing nodes are those earlier
// nodes j with SubtreeEnd(j) >= i; i's Parent must be the nearest of them (or
// InvalidNodeID when there is none), and i <= SubtreeEnd(i) <= SubtreeEnd(Parent)
// < NodeCount. A node's DocSpanStart+DocSpanCount must fit the SetDocSpans table
// (or, without a table, DocSpanCount must stay within the implicit-span limit).
// Violations wrap ErrInvalidTree.
func (b *MemoryBuilder) Build() (*MemoryReader, error) {
	if b.built {
		return nil, ErrBuilderBuilt
	}
	if err := b.validate(); err != nil {
		return nil, err
	}
	b.built = true
	r := &MemoryReader{
		generation:    b.generation,
		nodes:         b.nodes,
		hashIndex:     b.hashIndex,
		outEdges:      b.outEdges,
		inEdges:       b.inEdges,
		payloadWidths: b.payloadWidths,
		outPayloads:   b.outPayloads,
		inPayloads:    b.inPayloads,
		spans:         b.spans,
		hypers:        b.hypers.freeze(b.hyperCount),
		edgeCount:     b.edgeCount,
		hashSeed:      b.hashSeed,
		cold:          b.cold,
		docSpans:      b.docSpans,
		onClose:       b.onClose,
	}
	b.nodes = nil
	b.hashIndex = u64NodeMap{}
	b.outEdges = nil
	b.inEdges = nil
	b.outPayloads = nil
	b.inPayloads = nil
	b.spans = nil
	b.hypers = u32HyperMap{}
	b.cold = nil
	b.docSpans = nil
	b.onClose = nil
	return r, nil
}

func (b *MemoryBuilder) validate() error {
	n := uint32(len(b.nodes))
	if err := vgraph.ValidateTreeLinks(n, func(i uint32) vgraph.TreeLink {
		tr := b.nodes[i].Tree
		return vgraph.TreeLink{
			Parent:       uint32(tr.Parent),
			SubtreeEnd:   uint32(tr.SubtreeEnd),
			DocSpanStart: tr.DocSpanStart,
			DocSpanCount: tr.DocSpanCount,
		}
	}, uint64(len(b.docSpans))); err != nil {
		return err
	}

	nSpans := uint32(len(b.spans))
	for src, edges := range b.outEdges {
		for _, e := range edges {
			if e.Span != InvalidSpanID && uint32(e.Span) >= nSpans {
				return fmt.Errorf("%w: edge from %d references span %d (spans=%d)",
					ErrInvalidSpanID, src, e.Span, nSpans)
			}
		}
	}
	var spanErr error
	b.hypers.forEach(func(ctx NodeID, tuples []HyperTuple) {
		if spanErr != nil {
			return
		}
		for _, h := range tuples {
			if h.Span != InvalidSpanID && uint32(h.Span) >= nSpans {
				spanErr = fmt.Errorf("%w: hyper tuple context %d references span %d (spans=%d)",
					ErrInvalidSpanID, ctx, h.Span, nSpans)
				return
			}
		}
	})
	if spanErr != nil {
		return spanErr
	}
	return nil
}

// MemoryReader is an immutable in-memory implementation of Reader.
// OutEdgesInto, InEdgesInto, and HyperByContextInto preserve insertion order.
//
// The Analyzer algorithms are not reimplemented on the heap representation: the
// first algorithm call (other than SubtreeContains) seals r's full contents
// once into an in-memory VGRAPH01 image, preserving NodeIDs and per-node
// outgoing edge order, and every algorithm call delegates to it. Results are
// therefore identical to a VGraphReader sealed from the same builder calls,
// including incoming adjacency in sealed canonical order (source NodeID
// ascending), which can differ from InEdgesInto's insertion order. The image
// costs about as much memory as r again and is released by Close. Sealing cannot
// fail for a graph Build accepted unless the image would exceed the platform's
// addressable size; such an error is reported by TypedWalkInto and
// SignedComponentsInto, and the other algorithms then return empty results.
type MemoryReader struct {
	generation    uint64
	hashSeed      uint64
	nodes         []NodeMeta
	hashIndex     u64NodeMap
	outEdges      [][]Edge
	inEdges       [][]Edge
	payloadWidths [256]uint8
	outPayloads   [][][]byte
	inPayloads    [][][]byte
	spans         []Span
	hypers        hyperCSR
	cold          [][]byte
	docSpans      []uint32
	edgeCount     uint64
	onClose       func() error
	closed        atomic.Bool

	sealOnce sync.Once
	sealed   *VGraphReader
	sealErr  error
}

func (*MemoryReader) graphViewSealed() {}

// Generation implements View.
func (r *MemoryReader) Generation() uint64 {
	if r == nil {
		return 0
	}
	return r.generation
}

// NodeCount implements View.
func (r *MemoryReader) NodeCount() uint32 {
	if r == nil {
		return 0
	}
	return uint32(len(r.nodes))
}

// EdgeCount implements View.
func (r *MemoryReader) EdgeCount() uint64 {
	if r == nil {
		return 0
	}
	return r.edgeCount
}

// LookupByHash implements View.
func (r *MemoryReader) LookupByHash(keyHash uint64) (NodeID, bool) {
	if r == nil || keyHash == 0 {
		return InvalidNodeID, false
	}
	id, ok := r.hashIndex.get(keyHash)
	if !ok {
		return InvalidNodeID, false
	}
	return id, true
}

// NodeMeta implements View.
func (r *MemoryReader) NodeMeta(id NodeID) (NodeMeta, bool) {
	if r == nil || uint32(id) >= uint32(len(r.nodes)) {
		return NodeMeta{}, false
	}
	return r.nodes[id], true
}

// OutEdgesInto implements View.
func (r *MemoryReader) OutEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	if r == nil || uint32(id) >= uint32(len(r.outEdges)) {
		return dst
	}
	for _, e := range r.outEdges[id] {
		if filter.Matches(e) {
			dst = append(dst, e)
		}
	}
	return dst
}

// InEdgesInto implements View.
func (r *MemoryReader) InEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	if r == nil || uint32(id) >= uint32(len(r.inEdges)) {
		return dst
	}
	for _, e := range r.inEdges[id] {
		if filter.Matches(e) {
			dst = append(dst, e)
		}
	}
	return dst
}

// Span implements View.
func (r *MemoryReader) Span(spanID SpanID) (Span, bool) {
	if r == nil || spanID == InvalidSpanID || uint32(spanID) >= uint32(len(r.spans)) {
		return Span{}, false
	}
	return r.spans[spanID], true
}

// HyperByContextInto implements View.
func (r *MemoryReader) HyperByContextInto(contextID NodeID, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	if r == nil {
		return dst
	}
	for _, h := range r.hypers.get(contextID) {
		if filter.Matches(h) {
			dst = append(dst, h)
		}
	}
	return dst
}

// HashSeed returns the hash seed recorded by MemoryBuilder.SetHashSeed (the
// package default when none was set).
func (r *MemoryReader) HashSeed() uint64 {
	if r == nil {
		return 0
	}
	return r.hashSeed
}

// ColdRecordInto implements View by appending node id's cold payload set with
// MemoryBuilder.SetColdRecord to dst. It allocates nothing when dst has room.
func (r *MemoryReader) ColdRecordInto(id NodeID, dst []byte) ([]byte, bool) {
	if r == nil || uint64(id) >= uint64(len(r.cold)) || len(r.cold[id]) == 0 {
		return dst, false
	}
	return append(dst, r.cold[id]...), true
}

// DocSpansInto appends node id's document-ordinal span range to dst, with
// Source DocSpanSourceBaseTable when SetDocSpans installed a table and
// DocSpanSourceImplicit otherwise, matching VGraphReader.DocSpansInto.
func (r *MemoryReader) DocSpansInto(id NodeID, dst []DocSpanRange) []DocSpanRange {
	if r == nil || uint64(id) >= uint64(len(r.nodes)) {
		return dst
	}
	tr := r.nodes[id].Tree
	if tr.DocSpanCount == 0 {
		return dst
	}
	src := DocSpanSourceImplicit
	if len(r.docSpans) > 0 {
		src = DocSpanSourceBaseTable
	}
	return append(dst, DocSpanRange{Start: tr.DocSpanStart, Count: tr.DocSpanCount, Source: src})
}

// DocOrdsInto expands node id's owned dense document ordinals into dst: the
// SetDocSpans table entries [DocSpanStart, DocSpanStart+DocSpanCount) when a
// table exists, else the implicit ordinals DocSpanStart+i, matching
// VGraphReader.DocOrdsInto.
func (r *MemoryReader) DocOrdsInto(id NodeID, dst []uint32) []uint32 {
	if r == nil || uint64(id) >= uint64(len(r.nodes)) {
		return dst
	}
	tr := r.nodes[id].Tree
	if tr.DocSpanCount == 0 {
		return dst
	}
	if len(r.docSpans) > 0 {
		start := uint64(tr.DocSpanStart)
		return append(dst, r.docSpans[start:start+uint64(tr.DocSpanCount)]...)
	}
	for i := uint32(0); i < tr.DocSpanCount; i++ {
		dst = append(dst, tr.DocSpanStart+i)
	}
	return dst
}

// PayloadWidth implements View with zero allocations.
func (r *MemoryReader) PayloadWidth(edgeType EdgeType) uint8 {
	if r == nil {
		return 0
	}
	return r.payloadWidths[edgeType]
}

func forEachMemEdgesWithPayload(edges []Edge, payloads [][]byte, mask EdgeTypeMask, asOf Day, fn func(e Edge, payload []byte) bool) {
	allTypes := mask.IsAll()
	filterDay := asOf != UnknownDay
	for i := range edges {
		e := edges[i]
		if !allTypes && !mask.Has(e.Type) {
			continue
		}
		if filterDay && e.FromDay != UnknownDay && e.FromDay > asOf {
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

// ForEachOutWithPayload implements View with zero allocations.
func (r *MemoryReader) ForEachOutWithPayload(node NodeID, mask EdgeTypeMask, asOf Day, fn func(e Edge, payload []byte) bool) {
	if r == nil || r.closed.Load() || fn == nil || mask.IsZero() || uint32(node) >= uint32(len(r.outEdges)) {
		return
	}
	var payloads [][]byte
	if uint32(node) < uint32(len(r.outPayloads)) {
		payloads = r.outPayloads[node]
	}
	forEachMemEdgesWithPayload(r.outEdges[node], payloads, mask, asOf, fn)
}

// ForEachInWithPayload implements View with zero allocations.
func (r *MemoryReader) ForEachInWithPayload(node NodeID, mask EdgeTypeMask, asOf Day, fn func(e Edge, payload []byte) bool) {
	if r == nil || r.closed.Load() || fn == nil || mask.IsZero() || uint32(node) >= uint32(len(r.inEdges)) {
		return
	}
	var payloads [][]byte
	if uint32(node) < uint32(len(r.inPayloads)) {
		payloads = r.inPayloads[node]
	}
	forEachMemEdgesWithPayload(r.inEdges[node], payloads, mask, asOf, fn)
}

// Closed reports whether Close has been called on r.
func (r *MemoryReader) Closed() bool {
	if r == nil {
		return true
	}
	return r.closed.Load()
}

// Close releases the sealed algorithm image, if any, and invokes any registered
// teardown callback, at most once. Algorithm calls racing with Close behave
// like calls on a closed VGraphReader.
func (r *MemoryReader) Close() error {
	if r == nil {
		return nil
	}
	if !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	// Wait out an in-flight seal (or prevent a later one) before releasing it.
	r.sealOnce.Do(func() {})
	var sealedErr, cbErr error
	if r.sealed != nil {
		sealedErr = r.sealed.Close()
	}
	if r.onClose != nil {
		cbErr = r.onClose()
	}
	switch {
	case sealedErr == nil:
		return cbErr
	case cbErr == nil:
		return sealedErr
	default:
		return errors.Join(cbErr, sealedErr)
	}
}
