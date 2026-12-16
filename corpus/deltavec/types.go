package deltavec

import "fmt"

// DefaultMaxLiveVectors is the default maximum number of live (non-shadowed)
// delta vectors scanned by Search / SearchInto before failing closed with
// ErrDeltaVecTooLarge so flat-scan latency stays bounded and triggers
// compaction into the base vector index.
const DefaultMaxLiveVectors = 50_000

// Metric selects the vector distance or similarity function and top-K sort
// polarity.
//
// Values 0..2 match corpus.Metric and internal/hnsw.Metric directly
// (distance-based, lower is better). MetricCosineSimilarity and MetricDot
// provide higher-is-better similarity scoring for callers operating in
// similarity space.
type Metric uint8

const (
	// MetricCosine measures cosine distance 1 - cos(q, v) in [0, 2]
	// (lower is better), matching corpus.MetricCosine and hnsw.MetricCosine.
	MetricCosine Metric = iota

	// MetricL2 measures Euclidean distance sqrt(sum((q[i]-v[i])^2)) >= 0
	// (lower is better), matching corpus.MetricL2 and hnsw.MetricL2.
	MetricL2

	// MetricInnerProduct measures negative inner product -dot(q, v)
	// (lower is better), matching corpus.MetricInnerProduct and
	// hnsw.MetricInnerProduct.
	MetricInnerProduct

	// MetricCosineSimilarity measures cosine similarity cos(q, v) in [-1, 1]
	// (higher is better).
	MetricCosineSimilarity

	// MetricDot measures positive inner product dot(q, v) (higher is better).
	MetricDot
)

// String returns the canonical name of m.
func (m Metric) String() string {
	switch m {
	case MetricCosine:
		return "cosine"
	case MetricL2:
		return "l2"
	case MetricInnerProduct:
		return "inner_product"
	case MetricCosineSimilarity:
		return "cosine_similarity"
	case MetricDot:
		return "dot"
	default:
		return fmt.Sprintf("Metric(%d)", uint8(m))
	}
}

// Valid reports whether m is a supported Metric value.
func (m Metric) Valid() bool {
	return m <= MetricDot
}

// HigherIsBetter reports whether larger Score values rank ahead of smaller
// Score values under m. Returns true for MetricCosineSimilarity and MetricDot,
// and false for distance metrics (MetricCosine, MetricL2, MetricInnerProduct).
func (m Metric) HigherIsBetter() bool {
	return m == MetricCosineSimilarity || m == MetricDot
}

// isCosine reports whether m computes cosine distance or cosine similarity.
func (m Metric) isCosine() bool {
	return m == MetricCosine || m == MetricCosineSimilarity
}

// OrdinalFilter restricts delta vector search to live documents whose
// GlobalOrdinal is set in the filter bitset before any vector decode or
// distance math runs.
//
// Both *corpus.FilterSet and *internal/filterset.FilterSet satisfy
// OrdinalFilter directly with zero wrapper allocations. A nil OrdinalFilter
// (including a typed-nil pointer wrapped in the interface) accepts all live
// delta documents; a non-nil OrdinalFilter with Popcount() == 0 matches zero
// documents and short-circuits scoring.
//
// Execution contract: Has is invoked inside DeltaStack.WithFaultGuard; callers
// must not call Close synchronously on the queried DeltaStack inside Has.
// Ordinary Go panics and out-of-region faults inside Has re-panic untouched.
type OrdinalFilter interface {
	Has(ord uint32) bool
	Popcount() int
}

// FilterFunc restricts delta vector search to matching live delta documents
// before any vector decode or distance computation runs.
//
// Execution contract: FilterFunc is invoked inside DeltaStack.WithFaultGuard;
// callers must not call Close synchronously on the queried DeltaStack inside
// the callback. Ordinary Go panics and out-of-region faults re-panic untouched.
type FilterFunc func(globalOrd uint32, extID uint64) bool

// Query configures one exact flat vector search over a delta.DeltaStack.
type Query struct {
	// Vector is the float32 query embedding (required; finite; non-zero norm
	// required under MetricCosine and MetricCosineSimilarity).
	Vector []float32

	// TopK is the maximum number of ranked DeltaHits returned (required, >= 1).
	// Values larger than the live vector count are clamped automatically without
	// allocating unbounded scratch capacity.
	TopK int

	// Metric selects the distance or similarity function and sort polarity
	// (zero value is MetricCosine).
	Metric Metric

	// FilterSet optionally restricts scoring to documents whose GlobalOrdinal
	// satisfies FilterSet.Has(globalOrd) before reading or scoring vectors.
	FilterSet OrdinalFilter

	// Filter optionally restricts scoring to documents satisfying
	// Filter(globalOrd, extID) before reading or scoring vectors. When both
	// FilterSet and Filter are supplied, both must accept (logical AND).
	Filter FilterFunc

	// MaxLiveVectors optionally overrides DefaultMaxLiveVectors (50,000).
	// A value of 0 uses DefaultMaxLiveVectors; negative values fail closed
	// with ErrInvalidQuery.
	MaxLiveVectors int
}

// DeltaHit is one live vector match returned by scanning a delta.DeltaStack.
//
// Per the VDELTA01 contract, every document stored in a delta segment carries a
// unique 64-bit ExternalID (including ExternalID == 0, which is a valid unique
// document key and may appear at most once per segment).
type DeltaHit struct {
	GlobalOrdinal uint32
	ExternalID    uint64
	Score         float32
	DeltaIndex    int
	LocalOrdinal  uint32
	DeltaSeq      uint64
	HasLocation   bool
}

// BaseHit is one candidate vector match returned by searching a base index
// (such as HNSW or exact base scan) for merging via MergeBaseAndDeltaTopK.
//
// BaseOrdinal is always checked against stack.IsBaseShadowed(BaseOrdinal).
// When ExternalID != 0 or HasExternalID is true, ExternalID is also checked
// against stack.IsBaseExternalIDShadowed(ExternalID) and used for cross-source
// deduplication and deterministic tie-breaking.
type BaseHit struct {
	BaseOrdinal   uint32
	ExternalID    uint64
	Score         float32
	HasExternalID bool
}

// MergedHit is one unified, deduplicated top-K hit returned by
// MergeBaseAndDeltaTopK / MergeBaseAndDeltaTopKInto.
type MergedHit struct {
	Ordinal    uint32 // BaseOrdinal for base hits, GlobalOrdinal for delta hits
	ExternalID uint64
	Score      float32
	FromDelta  bool
	DeltaIndex int    // -1 for base hits, >= 0 for delta hits
	LocalOrd   uint32 // 0 for base hits, local ordinal within DeltaIndex for delta hits
}
