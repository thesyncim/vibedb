package graph

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// Sentinel errors returned by MemoryBuilder construction and validation.
var (
	// ErrInvalidNodeID reports a node ordinal outside [0, NodeCount()).
	ErrInvalidNodeID = errors.New("graph: invalid node id")

	// ErrInvalidSpanID reports an edge or hyperedge referencing an unknown SpanID.
	ErrInvalidSpanID = errors.New("graph: invalid span id")

	// ErrInvalidTree reports a malformed pre-order TreeLink invariant.
	ErrInvalidTree = errors.New("graph: invalid tree link")

	// ErrBuilderBuilt reports a mutation or duplicate Build call on an already-built
	// MemoryBuilder.
	ErrBuilderBuilt = errors.New("graph: memory builder already built")

	// ErrDuplicateKeyHash reports registering a non-zero KeyHash already assigned to
	// another node in the same generation.
	ErrDuplicateKeyHash = errors.New("graph: duplicate node key hash")
)

// MemoryBuilder constructs an immutable in-memory MemoryReader implementing Reader.
// It is intended for unit tests, lightweight embedded graphs, and reference parity
// checks against sealed disk-backed graph formats.
type MemoryBuilder struct {
	generation uint64
	nodes      []NodeMeta
	hashIndex  map[uint64]NodeID
	outEdges   [][]Edge
	inEdges    [][]Edge
	spans      []Span
	hypers     map[NodeID][]HyperTuple
	edgeCount  uint64
	onClose    func() error
	built      bool
}

// NewMemoryBuilder creates an empty builder for the specified graph generation.
func NewMemoryBuilder(generation uint64) *MemoryBuilder {
	return &MemoryBuilder{
		generation: generation,
		hashIndex:  make(map[uint64]NodeID),
		hypers:     make(map[NodeID][]HyperTuple),
	}
}

// AddNode appends a node, assigns its dense NodeID, and records KeyHash when
// non-zero. An all-zero TreeLink is normalized to a standalone root leaf
// {Parent: InvalidNodeID, SubtreeEnd: id}.
func (b *MemoryBuilder) AddNode(meta NodeMeta) (NodeID, error) {
	if b.built {
		return InvalidNodeID, ErrBuilderBuilt
	}
	id := NodeID(len(b.nodes))
	if id == InvalidNodeID {
		return InvalidNodeID, fmt.Errorf("%w: node capacity exhausted", ErrInvalidNodeID)
	}
	if meta.KeyHash != 0 {
		if _, exists := b.hashIndex[meta.KeyHash]; exists {
			return InvalidNodeID, fmt.Errorf("%w: 0x%x", ErrDuplicateKeyHash, meta.KeyHash)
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
	if meta.KeyHash != 0 {
		b.hashIndex[meta.KeyHash] = id
	}
	return id, nil
}

// AddEdge records a directed edge from src to e.Target and indexes its reverse
// incoming edge (with Target = src) on e.Target. Edges are returned in insertion order.
func (b *MemoryBuilder) AddEdge(src NodeID, e Edge) error {
	if b.built {
		return ErrBuilderBuilt
	}
	n := uint32(len(b.nodes))
	if uint32(src) >= n || uint32(e.Target) >= n {
		return fmt.Errorf("%w: src=%d target=%d nodes=%d", ErrInvalidNodeID, src, e.Target, n)
	}
	b.outEdges[src] = append(b.outEdges[src], e)
	rev := e
	rev.Target = src
	b.inEdges[e.Target] = append(b.inEdges[e.Target], rev)
	b.edgeCount++
	return nil
}

// AddSpan appends a provenance span and returns its dense SpanID.
func (b *MemoryBuilder) AddSpan(sp Span) (SpanID, error) {
	if b.built {
		return InvalidSpanID, ErrBuilderBuilt
	}
	id := SpanID(len(b.spans))
	if id == InvalidSpanID {
		return InvalidSpanID, fmt.Errorf("%w: span capacity exhausted", ErrInvalidSpanID)
	}
	b.spans = append(b.spans, sp)
	return id, nil
}

// AddHyper records a 3-ary contextual hyperedge indexed by h.Context.
func (b *MemoryBuilder) AddHyper(h HyperTuple) error {
	if b.built {
		return ErrBuilderBuilt
	}
	n := uint32(len(b.nodes))
	if uint32(h.Context) >= n || uint32(h.Subject) >= n || uint32(h.Object) >= n {
		return fmt.Errorf("%w: hyper tuple (%d,%d,%d) nodes=%d",
			ErrInvalidNodeID, h.Context, h.Subject, h.Object, n)
	}
	b.hypers[h.Context] = append(b.hypers[h.Context], h)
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
func (b *MemoryBuilder) Build() (*MemoryReader, error) {
	if b.built {
		return nil, ErrBuilderBuilt
	}
	if err := b.validate(); err != nil {
		return nil, err
	}
	b.built = true
	r := &MemoryReader{
		generation: b.generation,
		nodes:      b.nodes,
		hashIndex:  b.hashIndex,
		outEdges:   b.outEdges,
		inEdges:    b.inEdges,
		spans:      b.spans,
		hypers:     b.hypers,
		edgeCount:  b.edgeCount,
		onClose:    b.onClose,
	}
	b.nodes = nil
	b.hashIndex = nil
	b.outEdges = nil
	b.inEdges = nil
	b.spans = nil
	b.hypers = nil
	b.onClose = nil
	return r, nil
}

func (b *MemoryBuilder) validate() error {
	n := uint32(len(b.nodes))
	for i := range b.nodes {
		node := b.nodes[i]
		id := node.ID
		tr := node.Tree
		if tr.Parent != InvalidNodeID && tr.Parent >= id {
			return fmt.Errorf("%w: node %d parent %d must be InvalidNodeID or < %d",
				ErrInvalidTree, id, tr.Parent, id)
		}
		if tr.SubtreeEnd < id || uint32(tr.SubtreeEnd) >= n {
			return fmt.Errorf("%w: node %d subtree_end %d out of [%d, %d)",
				ErrInvalidTree, id, tr.SubtreeEnd, id, n)
		}
		if tr.Parent != InvalidNodeID && tr.SubtreeEnd > b.nodes[tr.Parent].Tree.SubtreeEnd {
			return fmt.Errorf("%w: node %d subtree_end %d exceeds parent %d subtree_end %d",
				ErrInvalidTree, id, tr.SubtreeEnd, tr.Parent, b.nodes[tr.Parent].Tree.SubtreeEnd)
		}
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
	for ctx, tuples := range b.hypers {
		for _, h := range tuples {
			if h.Span != InvalidSpanID && uint32(h.Span) >= nSpans {
				return fmt.Errorf("%w: hyper tuple context %d references span %d (spans=%d)",
					ErrInvalidSpanID, ctx, h.Span, nSpans)
			}
		}
	}
	return nil
}

// MemoryReader is an immutable in-memory implementation of Reader.
// OutEdgesInto, InEdgesInto, and HyperByContextInto preserve insertion order.
type MemoryReader struct {
	generation uint64
	nodes      []NodeMeta
	hashIndex  map[uint64]NodeID
	outEdges   [][]Edge
	inEdges    [][]Edge
	spans      []Span
	hypers     map[NodeID][]HyperTuple
	edgeCount  uint64
	onClose    func() error
	closed     atomic.Bool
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
	id, ok := r.hashIndex[keyHash]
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
	for _, h := range r.hypers[contextID] {
		if filter.Matches(h) {
			dst = append(dst, h)
		}
	}
	return dst
}

// ColdRecordInto implements View (MemoryReader does not store cold records).
func (r *MemoryReader) ColdRecordInto(_ NodeID, dst []byte) ([]byte, bool) {
	return dst, false
}

// Closed reports whether Close has been called on r.
func (r *MemoryReader) Closed() bool {
	if r == nil {
		return true
	}
	return r.closed.Load()
}

// Close invokes any registered teardown callback at most once.
func (r *MemoryReader) Close() error {
	if r == nil {
		return nil
	}
	if !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	if r.onClose != nil {
		return r.onClose()
	}
	return nil
}
