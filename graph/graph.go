// Package graph defines the public, domain-agnostic read facade for VibeDB's
// immutable, temporally annotated directed graph and contextual hypergraph
// generations.
//
// Concrete storage backends (including memory-mapped sealed graph snapshots
// and copy-on-write delta overlays) implement Reader and attach directly to a
// corpus.Snapshot so graph lookups and multi-signal retrieval share a single
// generation boundary with zero cross-generation skew.
package graph

import (
	"errors"
	"io"
	"math"
	"sync/atomic"
)

// NodeID identifies a dense 0-based node ordinal within one graph generation.
type NodeID uint32

// InvalidNodeID is the sentinel NodeID denoting the absence of a node
// (for example, the parent of a tree root or a missing lookup result).
const InvalidNodeID NodeID = math.MaxUint32

// SpanID identifies a dense 0-based provenance span record within one graph
// generation.
type SpanID uint32

// InvalidSpanID is the sentinel SpanID denoting no attached provenance span.
const InvalidSpanID SpanID = math.MaxUint32

// NodeKind is an application-defined node classification code.
type NodeKind uint16

// EdgeType is an application-defined directed edge kind identifier.
type EdgeType uint8

// Day is a signed calendar day offset relative to the Unix epoch (1970-01-01 = 0).
// Negative values represent dates prior to 1970-01-01 (for example, -30000
// corresponds to 1887-11-12). UnknownDay (math.MinInt32) is the sentinel
// representing an unspecified, conditional, or open-ended date. Finite calendar
// days lie in [MinFiniteDay, MaxFiniteDay], leaving math.MaxInt32 free so
// interval upper-infinity sentinels never collide with finite Day values.
type Day int32

const (
	// UnknownDay marks an unspecified, conditional, or open-ended date.
	// It is strictly distinct from every finite positive, zero, or negative Day.
	UnknownDay Day = math.MinInt32

	// MinFiniteDay is the smallest finite calendar Day representable across
	// both graph metadata and corpus date ranges.
	MinFiniteDay Day = math.MinInt32 + 1

	// MaxFiniteDay is the largest finite calendar Day representable across
	// both graph metadata and corpus date ranges.
	MaxFiniteDay Day = math.MaxInt32 - 1
)

// IsKnown reports whether d represents a specified date rather than UnknownDay.
func (d Day) IsKnown() bool {
	return d != UnknownDay
}

// IsFinite reports whether d lies within the closed finite calendar range
// [MinFiniteDay, MaxFiniteDay].
func (d Day) IsFinite() bool {
	return d >= MinFiniteDay && d <= MaxFiniteDay
}

// Span identifies a half-open UTF-8 byte slice [StartByte, EndByte) inside a
// dense generation-scoped document ordinal (DocOrd) for provenance tracking.
// DocOrd is a dense 32-bit ordinal, distinct from external uint64 document IDs.
type Span struct {
	DocOrd    uint32
	StartByte uint32
	EndByte   uint32
	Flags     uint32
}

// Len returns the UTF-8 byte length of the span (0 if EndByte <= StartByte).
func (s Span) Len() uint32 {
	if s.EndByte <= s.StartByte {
		return 0
	}
	return s.EndByte - s.StartByte
}

// Empty reports whether s covers zero bytes.
func (s Span) Empty() bool {
	return s.EndByte <= s.StartByte
}

// Edge is one directed, temporally annotated adjacency record.
// Its 16-byte layout aligns with compact CSR edge storage on both 32-bit and
// 64-bit architectures.
//
// For outgoing adjacency (OutEdgesInto), Target is the destination node.
// For incoming adjacency (InEdgesInto), Target is the source node of the edge.
type Edge struct {
	Target     NodeID
	Span       SpanID
	FromDay    Day
	Type       EdgeType
	Confidence uint8
	Condition  uint16
}

// TreeLink records pre-order tree bounds and contiguous document-ordinal
// ownership for a node, enabling O(1) hierarchy containment checks and fast
// subtree queries.
//
// Invariants for a node with ordinal id in [0, NodeCount()):
//   - Parent is either InvalidNodeID (root) or strictly less than id.
//   - SubtreeEnd is inclusive: the node's subtree covers [id, SubtreeEnd],
//     with id <= SubtreeEnd < NodeCount(). A leaf has SubtreeEnd == id.
type TreeLink struct {
	Parent       NodeID
	SubtreeEnd   NodeID
	DocSpanStart uint32
	DocSpanCount uint32
}

// NodeMeta carries the hot metadata and tree placement of a graph node.
// KeyHash 0 is reserved to denote that a node has no external hash key.
type NodeMeta struct {
	KeyHash   uint64
	ID        NodeID
	ScopeMask uint32
	FromDay   Day
	ToDay     Day
	Flags     uint32
	Kind      NodeKind
	Tree      TreeLink
}

// HyperTuple represents a 3-ary contextual relation (Context, Subject, Object)
// annotated with provenance and effective start day.
type HyperTuple struct {
	Context NodeID
	Subject NodeID
	Object  NodeID
	Span    SpanID
	FromDay Day
	Type    EdgeType
	Role    uint8
	Flags   uint16
}

// EdgeFilter constrains adjacency reads without closure allocations.
// The zero value matches all edges, including edges with negative or zero days.
type EdgeFilter struct {
	// HasType, when true, restricts matches to edges where Edge.Type == Type.
	HasType bool
	Type    EdgeType

	// HasMaxFromDay, when true and MaxFromDay.IsKnown(), excludes edges whose
	// FromDay is known and strictly greater than MaxFromDay.
	HasMaxFromDay bool
	MaxFromDay    Day

	// MinConfidence excludes edges whose Confidence < MinConfidence.
	MinConfidence uint8
}

// Matches reports whether e satisfies f.
func (f EdgeFilter) Matches(e Edge) bool {
	if f.HasType && e.Type != f.Type {
		return false
	}
	if f.MinConfidence > 0 && e.Confidence < f.MinConfidence {
		return false
	}
	if f.HasMaxFromDay && f.MaxFromDay.IsKnown() && e.FromDay.IsKnown() && e.FromDay > f.MaxFromDay {
		return false
	}
	return true
}

// HyperFilter constrains 3-ary hyperedge reads without closure allocations.
// The zero value matches all hyperedges, including those with negative or zero days.
type HyperFilter struct {
	// HasType, when true, restricts matches to tuples where HyperTuple.Type == Type.
	HasType bool
	Type    EdgeType

	// HasRole, when true, restricts matches to tuples where HyperTuple.Role == Role.
	HasRole bool
	Role    uint8

	// HasMaxFromDay, when true and MaxFromDay.IsKnown(), excludes tuples whose
	// FromDay is known and strictly greater than MaxFromDay.
	HasMaxFromDay bool
	MaxFromDay    Day
}

// Matches reports whether h satisfies f.
func (f HyperFilter) Matches(h HyperTuple) bool {
	if f.HasType && h.Type != f.Type {
		return false
	}
	if f.HasRole && h.Role != f.Role {
		return false
	}
	if f.HasMaxFromDay && f.MaxFromDay.IsKnown() && h.FromDay.IsKnown() && h.FromDay > f.MaxFromDay {
		return false
	}
	return true
}

// View provides concurrent read-only access to one immutable graph generation.
// It intentionally omits Close so borrowed readers pinned via corpus.Snapshot
// cannot tear down shared graph resources under other active readers.
//
// View is sealed to this package so future storage backends can add optional
// or required query methods without breaking external implementers.
type View interface {
	graphViewSealed()

	// Generation returns the graph generation identifier.
	Generation() uint64

	// NodeCount returns the number of dense node ordinals [0, NodeCount()).
	NodeCount() uint32

	// EdgeCount returns the total number of directed edges in this generation.
	EdgeCount() uint64

	// LookupByHash resolves a fixed-seed 64-bit external key hash to its NodeID.
	// KeyHash 0 is reserved as "no external key" and always returns
	// (InvalidNodeID, false). The application defines the canonical hash
	// function and fixes its seed per graph generation.
	LookupByHash(keyHash uint64) (NodeID, bool)

	// NodeMeta returns the hot metadata and tree link for id.
	NodeMeta(id NodeID) (NodeMeta, bool)

	// OutEdgesInto appends outgoing edges from id matching filter to dst and
	// returns the extended slice. In each returned Edge, Target is the
	// destination node. Edge ordering is backend-defined unless specified by
	// a concrete implementation.
	OutEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge

	// InEdgesInto appends incoming edges targeting id matching filter to dst
	// and returns the extended slice. In each returned Edge, Target holds the
	// source node of the incoming edge (not id). Edge ordering is backend-defined
	// unless specified by a concrete implementation.
	InEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge

	// Span returns the provenance byte span for spanID, if present.
	Span(spanID SpanID) (Span, bool)

	// HyperByContextInto appends 3-ary hyperedges attached to contextID
	// matching filter to dst and returns the extended slice.
	HyperByContextInto(contextID NodeID, filter HyperFilter, dst []HyperTuple) []HyperTuple

	// ColdRecordInto appends the optional opaque cold payload for node id into
	// dst while pinned, returning (extendedDst, true) if present. With
	// pre-sized dst, this performs zero heap allocations and the copied bytes
	// remain safe after Close.
	ColdRecordInto(id NodeID, dst []byte) ([]byte, bool)
}

// Reader is an owned View whose lifecycle ends when Close is called.
// Implementations must make Close idempotent (subsequent calls are no-ops).
type Reader interface {
	View
	io.Closer
}

// EmptyReader is a zero-allocation Reader representing an empty graph generation.
type EmptyReader struct {
	Gen uint64
}

func (EmptyReader) graphViewSealed() {}

// Generation returns r.Gen.
func (r EmptyReader) Generation() uint64 { return r.Gen }

// NodeCount returns 0.
func (r EmptyReader) NodeCount() uint32 { return 0 }

// EdgeCount returns 0.
func (r EmptyReader) EdgeCount() uint64 { return 0 }

// LookupByHash always reports not found.
func (r EmptyReader) LookupByHash(uint64) (NodeID, bool) { return InvalidNodeID, false }

// NodeMeta always reports not found.
func (r EmptyReader) NodeMeta(NodeID) (NodeMeta, bool) { return NodeMeta{}, false }

// OutEdgesInto returns dst unchanged.
func (r EmptyReader) OutEdgesInto(_ NodeID, _ EdgeFilter, dst []Edge) []Edge { return dst }

// InEdgesInto returns dst unchanged.
func (r EmptyReader) InEdgesInto(_ NodeID, _ EdgeFilter, dst []Edge) []Edge { return dst }

// Span always reports not found.
func (r EmptyReader) Span(SpanID) (Span, bool) { return Span{}, false }

// HyperByContextInto returns dst unchanged.
func (r EmptyReader) HyperByContextInto(_ NodeID, _ HyperFilter, dst []HyperTuple) []HyperTuple {
	return dst
}

// ColdRecordInto always reports not found and returns dst unchanged.
func (r EmptyReader) ColdRecordInto(_ NodeID, dst []byte) ([]byte, bool) {
	return dst, false
}

// Close is a no-op returning nil.
func (r EmptyReader) Close() error { return nil }

// Handle wraps a Reader with nil-safe delegation and idempotent teardown hooks.
// Unlike corpus.Snapshot, Handle is not reference-counted; callers are
// responsible for ensuring no concurrent reads remain before calling Close.
// A nil *Handle safely behaves like an EmptyReader.
type Handle struct {
	reader  Reader
	onClose []func() error
	closed  atomic.Bool
}

func (*Handle) graphViewSealed() {}

// NewHandle wraps r in a Handle. If r is nil, an EmptyReader is used.
// Optional onClose hooks execute at most once when Close is called.
func NewHandle(r Reader, onClose ...func() error) *Handle {
	if r == nil {
		r = EmptyReader{}
	}
	var hooks []func() error
	if len(onClose) > 0 {
		hooks = make([]func() error, len(onClose))
		copy(hooks, onClose)
	}
	return &Handle{
		reader:  r,
		onClose: hooks,
	}
}

func (h *Handle) effective() View {
	if h == nil || h.reader == nil {
		return EmptyReader{}
	}
	return h.reader
}

// View returns the underlying read-only View (or EmptyReader if h is nil).
func (h *Handle) View() View {
	return h.effective()
}

// Generation implements View.
func (h *Handle) Generation() uint64 { return h.effective().Generation() }

// NodeCount implements View.
func (h *Handle) NodeCount() uint32 { return h.effective().NodeCount() }

// EdgeCount implements View.
func (h *Handle) EdgeCount() uint64 { return h.effective().EdgeCount() }

// LookupByHash implements View.
func (h *Handle) LookupByHash(keyHash uint64) (NodeID, bool) {
	return h.effective().LookupByHash(keyHash)
}

// NodeMeta implements View.
func (h *Handle) NodeMeta(id NodeID) (NodeMeta, bool) {
	return h.effective().NodeMeta(id)
}

// OutEdgesInto implements View.
func (h *Handle) OutEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	return h.effective().OutEdgesInto(id, filter, dst)
}

// InEdgesInto implements View.
func (h *Handle) InEdgesInto(id NodeID, filter EdgeFilter, dst []Edge) []Edge {
	return h.effective().InEdgesInto(id, filter, dst)
}

// Span implements View.
func (h *Handle) Span(spanID SpanID) (Span, bool) {
	return h.effective().Span(spanID)
}

// HyperByContextInto implements View.
func (h *Handle) HyperByContextInto(contextID NodeID, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	return h.effective().HyperByContextInto(contextID, filter, dst)
}

// ColdRecordInto implements View.
func (h *Handle) ColdRecordInto(id NodeID, dst []byte) ([]byte, bool) {
	return h.effective().ColdRecordInto(id, dst)
}

// Closed reports whether Close has already been invoked on h.
func (h *Handle) Closed() bool {
	if h == nil {
		return true
	}
	return h.closed.Load()
}

// Close closes the underlying Reader and invokes any registered onClose hooks
// at most once. Subsequent calls are safe no-ops returning nil.
func (h *Handle) Close() error {
	if h == nil {
		return nil
	}
	if !h.closed.CompareAndSwap(false, true) {
		return nil
	}
	var errs []error
	if h.reader != nil {
		if err := h.reader.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, fn := range h.onClose {
		if fn != nil {
			if err := fn(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
