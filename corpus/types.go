// Package corpus provides VibeDB's public, domain-agnostic embedded facade for
// multi-signal retrieval (dense HNSW vectors, sparse Block-Max WAND vectors,
// BM25 full-text TIN, ColBERT MaxSim late-interaction reranking, and discrete
// date-range indexes) atomically paired with a graph.Analyzer inside an immutable,
// lock-free reference-counted Snapshot.
//
// Callers build or open a corpus generation in-process with zero TCP and zero
// SQL parsing on the hot path, publish generations atomically through Engine,
// and pin one Snapshot per request via Engine.Acquire / Snapshot.Release with
// zero heap allocations on the steady-state hot path.
package corpus

import (
	"fmt"
	"io"
	"math"

	"github.com/thesyncim/vibedb/graph"
	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

// Default constants mirrored from VibeDB's retrieval engines.
const (
	// DefaultRRFK is the standard Reciprocal Rank Fusion damping constant.
	DefaultRRFK float32 = hybrid.DefaultRRFK

	// DefaultSparseDim is the default vocabulary dimensionality for sparse vectors.
	DefaultSparseDim uint32 = sparsevec.DefaultBGEM3Dim

	// NegInfDay denotes an unbounded lower DateRange endpoint (-infinity).
	// Do not cast NegInfDay directly to graph.Day; use DateRange.LowerDay or
	// DateRangeFromDays to convert explicitly between interval bounds and graph.Day.
	NegInfDay int32 = rangeidx.NegInfDay

	// PosInfDay denotes an unbounded upper DateRange endpoint (+infinity).
	// Do not cast PosInfDay directly to graph.Day; use DateRange.UpperDay or
	// DateRangeFromDays to convert explicitly between interval bounds and graph.Day.
	PosInfDay int32 = rangeidx.PosInfDay

	// MinFiniteDay is the smallest finite day shared by DateRange and graph.Day.
	MinFiniteDay int32 = int32(graph.MinFiniteDay)

	// MaxFiniteDay is the largest finite day shared by DateRange and graph.Day.
	MaxFiniteDay int32 = int32(graph.MaxFiniteDay)
)

// Metric defines the vector distance function used by the dense HNSW index.
type Metric uint8

const (
	// MetricCosine measures cosine distance 1 - cos(a, b) via unit-normalized vectors.
	MetricCosine Metric = iota
	// MetricL2 measures Euclidean distance.
	MetricL2
	// MetricInnerProduct measures negative inner product -dot(a, b).
	MetricInnerProduct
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
	default:
		return fmt.Sprintf("Metric(%d)", uint8(m))
	}
}

// Valid reports whether m is a supported distance metric.
func (m Metric) Valid() bool { return m <= MetricInnerProduct }

func (m Metric) toInternal() (hnsw.Metric, error) {
	switch m {
	case MetricCosine:
		return hnsw.MetricCosine, nil
	case MetricL2:
		return hnsw.MetricL2, nil
	case MetricInnerProduct:
		return hnsw.MetricInnerProduct, nil
	default:
		return 0, fmt.Errorf("%w: unsupported dense metric %d", ErrInvalidConfig, m)
	}
}

// DenseQuantization selects dense vector compression inside the HNSW index.
type DenseQuantization uint8

const (
	// DenseQuantNone stores exact float32 vectors.
	DenseQuantNone DenseQuantization = iota
	// DenseQuantSQ8 stores 8-bit scalar quantized vectors.
	DenseQuantSQ8
	// DenseQuantSQ4 stores 4-bit asymmetric scalar quantized vectors.
	DenseQuantSQ4
)

// String returns the canonical name of q.
func (q DenseQuantization) String() string {
	switch q {
	case DenseQuantNone:
		return "none"
	case DenseQuantSQ8:
		return "sq8"
	case DenseQuantSQ4:
		return "sq4"
	default:
		return fmt.Sprintf("DenseQuantization(%d)", uint8(q))
	}
}

// Valid reports whether q is a supported dense quantization mode.
func (q DenseQuantization) Valid() bool { return q <= DenseQuantSQ4 }

func (q DenseQuantization) toInternal() (hnsw.Quantization, error) {
	switch q {
	case DenseQuantNone:
		return hnsw.QuantNone, nil
	case DenseQuantSQ8:
		return hnsw.QuantSQ8, nil
	case DenseQuantSQ4:
		return hnsw.QuantSQ4, nil
	default:
		return 0, fmt.Errorf("%w: unsupported dense quantization %d", ErrInvalidConfig, q)
	}
}

// SparseQuantization selects posting weight compression in the sparse index.
type SparseQuantization uint8

const (
	// SparseQuantU16 stores per-block max-scaled 16-bit unsigned weights.
	SparseQuantU16 SparseQuantization = iota
	// SparseQuantU8 stores per-block max-scaled 8-bit unsigned weights.
	SparseQuantU8
)

// String returns the canonical name of q.
func (q SparseQuantization) String() string {
	switch q {
	case SparseQuantU16:
		return "u16"
	case SparseQuantU8:
		return "u8"
	default:
		return fmt.Sprintf("SparseQuantization(%d)", uint8(q))
	}
}

// Valid reports whether q is a supported sparse quantization mode.
func (q SparseQuantization) Valid() bool { return q <= SparseQuantU8 }

func (q SparseQuantization) toInternal() (sparsevec.Quantization, error) {
	switch q {
	case SparseQuantU16:
		return sparsevec.QuantU16, nil
	case SparseQuantU8:
		return sparsevec.QuantU8, nil
	default:
		return 0, fmt.Errorf("%w: unsupported sparse quantization %d", ErrInvalidConfig, q)
	}
}

// ColBERTQuantization selects multi-vector token compression for MaxSim reranking.
type ColBERTQuantization uint8

const (
	// ColBERTQuantSQ8 stores per-token affine signed 8-bit codes.
	ColBERTQuantSQ8 ColBERTQuantization = iota
	// ColBERTQuant2Bit stores per-token 2-bit bitplane codes.
	ColBERTQuant2Bit
	// ColBERTQuantBinary stores per-token 1-bit sign codes.
	ColBERTQuantBinary
	// ColBERTQuantF32 stores exact float32 token embeddings.
	ColBERTQuantF32
)

// String returns the canonical name of q.
func (q ColBERTQuantization) String() string {
	switch q {
	case ColBERTQuantSQ8:
		return "sq8"
	case ColBERTQuant2Bit:
		return "2bit"
	case ColBERTQuantBinary:
		return "binary"
	case ColBERTQuantF32:
		return "f32"
	default:
		return fmt.Sprintf("ColBERTQuantization(%d)", uint8(q))
	}
}

// Valid reports whether q is a supported ColBERT quantization mode.
func (q ColBERTQuantization) Valid() bool { return q <= ColBERTQuantF32 }

func (q ColBERTQuantization) toInternal() (colbert.Quantization, error) {
	switch q {
	case ColBERTQuantSQ8:
		return colbert.QuantSQ8, nil
	case ColBERTQuant2Bit:
		return colbert.Quant2Bit, nil
	case ColBERTQuantBinary:
		return colbert.QuantBinary, nil
	case ColBERTQuantF32:
		return colbert.QuantF32, nil
	default:
		return 0, fmt.Errorf("%w: unsupported colbert quantization %d", ErrInvalidConfig, q)
	}
}

// FusionMode chooses how Stage-1 Dense, Sparse, and Full-Text candidate lists merge.
type FusionMode uint8

const (
	// FusionRRF merges candidate lists via Reciprocal Rank Fusion (default).
	FusionRRF FusionMode = iota
	// FusionWeighted merges candidate lists via weighted linear combination.
	FusionWeighted
)

// Valid reports whether m is a supported fusion mode.
func (m FusionMode) Valid() bool { return m <= FusionWeighted }

func (m FusionMode) toInternal() (hybrid.FusionMode, error) {
	switch m {
	case FusionRRF:
		return hybrid.FusionRRF, nil
	case FusionWeighted:
		return hybrid.FusionWeighted, nil
	default:
		return 0, fmt.Errorf("%w: unsupported fusion mode %d", ErrInvalidQuery, m)
	}
}

// ScoreNorm selects per-list score normalization used with FusionWeighted.
type ScoreNorm uint8

const (
	// NormNone combines raw list scores directly.
	NormNone ScoreNorm = iota
	// NormMinMax linearly rescales each list to [0, 1].
	NormMinMax
	// NormZScore standardizes each list to zero mean and unit variance.
	NormZScore
)

// Valid reports whether n is a supported score normalization mode.
func (n ScoreNorm) Valid() bool { return n <= NormZScore }

func (n ScoreNorm) toInternal() (hybrid.ScoreNorm, error) {
	switch n {
	case NormNone:
		return hybrid.NormNone, nil
	case NormMinMax:
		return hybrid.NormMinMax, nil
	case NormZScore:
		return hybrid.NormZScore, nil
	default:
		return 0, fmt.Errorf("%w: unsupported score normalization %d", ErrInvalidQuery, n)
	}
}

// DenseOptions configures the dense HNSW sub-index of a corpus.
type DenseOptions struct {
	Dim             int
	Metric          Metric
	Quantization    DenseQuantization
	KeepFloat32     bool
	RerankFactor    int
	M               int
	EfConstruction  int
	EfSearch        int
	Seed            uint64
	InitialCapacity int
}

// SparseOptions configures the sparse Block-Max WAND sub-index of a corpus.
type SparseOptions struct {
	Dim             uint32
	Quantization    SparseQuantization
	InitialCapacity int
}

// ColBERTOptions configures the ColBERT multi-vector MaxSim reranker sub-index.
type ColBERTOptions struct {
	Dim             int
	Quantization    ColBERTQuantization
	AsymmetricQuery bool
	InitialDocs     int
	InitialTokens   int
}

// TextOptions configures the full-text BM25 TIN sub-index of a corpus.
type TextOptions struct {
	// Zero value enables standard case- and Latin-1 accent-folding BM25 indexing.
}

// RangeOptions configures the discrete date-range sub-index of a corpus.
type RangeOptions struct {
	InitialCapacity int
}

// BuildOptions configures which sub-indexes a Builder constructs for a Snapshot.
// A nil pointer disables that sub-index.
//
// Ownership: if NewBuilder returns an error, the caller retains ownership of
// Graph and Closers (NewBuilder does not close them). Once NewBuilder succeeds,
// ownership transfers to the Builder until Build transfers it to the returned
// Snapshot or Discard releases it. When Graph is non-nil, Graph.Generation()
// must equal Generation.
type BuildOptions struct {
	Generation uint64
	Dense      *DenseOptions
	Sparse     *SparseOptions
	ColBERT    *ColBERTOptions
	Text       *TextOptions
	Range      *RangeOptions
	Graph      graph.Reader
	Closers    []io.Closer
	OnRelease  []func() error
}

// SnapshotOptions configures a lightweight Snapshot created directly without
// indexing sidecars (for example, graph-only snapshots or lifecycle harnesses).
//
// Ownership: the constructed Snapshot takes exclusive ownership of Graph and
// Closers and closes them once when teardown runs. Do not share one
// graph.Reader instance across multiple Snapshots. When publishing into an
// Engine, Graph.Generation() must equal Generation when Graph is non-nil.
type SnapshotOptions struct {
	Generation uint64
	Graph      graph.Reader
	Closers    []io.Closer
	OnRelease  []func() error
}

// OpenOptions supplies optional runtime attachments when opening a persisted
// corpus directory via OpenDir.
//
// Ownership: if OpenDir returns an error, the caller retains ownership of Graph
// and Closers (OpenDir unwinds only the sidecars it opened). Once OpenDir
// succeeds, ownership transfers to the returned Snapshot. When Graph is non-nil,
// Graph.Generation() must match the manifest's graph_generation (if recorded) or
// generation.
type OpenOptions struct {
	Graph     graph.Reader
	Closers   []io.Closer
	OnRelease []func() error

	// VerifyFullSHA256 additionally verifies the embedded full-file SHA-256
	// digest inside sealed v2 sidecar headers (manifest SHA-256 is always verified).
	VerifyFullSHA256 bool
	// Prewarm issues OS page prefetch hints (MADV_WILLNEED) on sealed v2 mappings.
	Prewarm bool
	// Mlock attempts best-effort physical memory locking on sealed v2 mappings.
	Mlock bool
}

// SaveOptions configures corpus directory persistence in Snapshot.SaveDirWithOptions.
type SaveOptions struct {
	// SealedV2 persists 64 KiB-aligned mmap-backed v2 sidecars (VHNSW002,
	// VSPV002, VCOLB002) and streaming full-text sidecar (tinF) with manifest
	// version 2. When false (default), SaveDir writes legacy v1 sidecars.
	SealedV2 bool
	// TierACount optionally records the Tier-A dense ordinal prefix [0, TierACount)
	// in sealed v2 ordinal tables when HasTierACount is true.
	TierACount    uint32
	HasTierACount bool
}

// EngineOptions configures an Engine managing atomic Snapshot swaps.
type EngineOptions struct {
	// EnableGenerationLeases activates bounded generation-lease tracking so
	// every live or retiring Snapshot holds a lease protecting its generation
	// until its final active reader calls Release and teardown completes.
	EnableGenerationLeases bool
	// MaxGenerationLeases bounds concurrent generation leases when
	// EnableGenerationLeases is true (0 defaults to 1024; must be >= 2 to
	// support live Publish swaps while a previous generation is retiring).
	MaxGenerationLeases int
	// OnReleaseError, when non-nil, is invoked if tearing down a retired
	// Snapshot returns an error. OnReleaseError runs synchronously on whichever
	// goroutine completes teardown (the Publish/Close caller when no readers
	// are pinned, or the final active reader calling Release), so callbacks
	// should be fast and non-blocking.
	OnReleaseError func(generation uint64, err error)
}

// SparseVector is a canonical 0-based sparse vector with strictly ascending
// Indices < Dim and matching finite float32 Values.
type SparseVector struct {
	Dim     uint32
	Indices []uint32
	Values  []float32
}

// NNZ returns the number of non-zero entries in v.
func (v SparseVector) NNZ() int { return len(v.Indices) }

// Validate checks that v satisfies canonical sparse vector invariants.
func (v SparseVector) Validate() error {
	if err := v.toInternal().Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSparseVector, err)
	}
	return nil
}

func (v SparseVector) toInternal() sparsevec.SparseVec {
	return sparsevec.SparseVec{
		Dim:     v.Dim,
		Indices: v.Indices,
		Values:  v.Values,
	}
}

// DateRange represents a half-open discrete interval [Lower, Upper) of signed
// calendar days relative to 1970-01-01 = 0. Unbounded endpoints use NegInfDay
// and PosInfDay; finite endpoints lie in [MinFiniteDay, MaxFiniteDay].
type DateRange struct {
	Lower int32
	Upper int32
}

// NewDateRange builds a canonical half-open DateRange from endpoints and
// inclusivity flags. Pass NegInfDay or PosInfDay for unbounded endpoints.
func NewDateRange(lower, upper int32, lowerInc, upperInc bool) (DateRange, error) {
	r, err := rangeidx.NewDateRange(lower, upper, lowerInc, upperInc)
	if err != nil {
		return DateRange{}, fmt.Errorf("%w: %w", ErrInvalidDateRange, err)
	}
	return DateRange{Lower: r.Lower, Upper: r.Upper}, nil
}

// DateRangeFromDays builds a half-open DateRange [from, to) directly from
// graph.Day endpoints. graph.UnknownDay on from maps explicitly to NegInfDay
// (-infinity), and graph.UnknownDay on to maps explicitly to PosInfDay (+infinity).
// Non-finite values other than graph.UnknownDay (such as math.MaxInt32) are rejected.
func DateRangeFromDays(from, to graph.Day) (DateRange, error) {
	var lower, upper int32
	if !from.IsKnown() {
		lower = NegInfDay
	} else if !from.IsFinite() {
		return DateRange{}, fmt.Errorf("%w: non-finite lower day %d", ErrInvalidDateRange, from)
	} else {
		lower = int32(from)
	}
	if !to.IsKnown() {
		upper = PosInfDay
	} else if !to.IsFinite() {
		return DateRange{}, fmt.Errorf("%w: non-finite upper day %d", ErrInvalidDateRange, to)
	} else {
		upper = int32(to)
	}
	if lower >= upper {
		return DateRange{}, fmt.Errorf("%w: lower %d >= upper %d", ErrInvalidDateRange, lower, upper)
	}
	return DateRange{Lower: lower, Upper: upper}, nil
}

// LowerDay returns r's lower bound as a finite graph.Day, or (graph.UnknownDay, false)
// when r is empty or unbounded below (Lower == NegInfDay).
func (r DateRange) LowerDay() (graph.Day, bool) {
	if r.IsEmpty() || r.Lower < MinFiniteDay || r.Lower > MaxFiniteDay {
		return graph.UnknownDay, false
	}
	return graph.Day(r.Lower), true
}

// UpperDay returns r's exclusive upper bound as a finite graph.Day, or
// (graph.UnknownDay, false) when r is empty or unbounded above (Upper == PosInfDay).
func (r DateRange) UpperDay() (graph.Day, bool) {
	if r.IsEmpty() || r.Upper < MinFiniteDay || r.Upper > MaxFiniteDay {
		return graph.UnknownDay, false
	}
	return graph.Day(r.Upper), true
}

// IsEmpty reports whether r covers zero days.
func (r DateRange) IsEmpty() bool {
	return r.Lower >= r.Upper
}

// DaysFromDate converts a proleptic Gregorian calendar date to a finite
// graph.Day offset relative to 1970-01-01 = 0.
func DaysFromDate(year, month, day int) (graph.Day, error) {
	d, err := rangeidx.DaysFromDate(year, month, day)
	if err != nil {
		return graph.UnknownDay, fmt.Errorf("%w: %w", ErrInvalidDate, err)
	}
	gd := graph.Day(d)
	if !gd.IsFinite() {
		return graph.UnknownDay, fmt.Errorf("%w: day %d out of finite range", ErrInvalidDate, d)
	}
	return gd, nil
}

// DateFromDays converts a finite graph.Day relative to 1970-01-01 = 0 back to
// (year, month, day).
func DateFromDays(d graph.Day) (year, month, day int) {
	return rangeidx.DateFromDays(int32(d))
}

// Document holds the multi-signal payload for one document indexed via Builder.
// Any omitted signal field is cleanly skipped for that document.
type Document struct {
	ID            uint64
	Text          string
	Dense         []float32
	Sparse        SparseVector
	ColBERTTokens []float32
	HasDateRange  bool
	DateRange     DateRange
}

// FilterFunc restricts retrieval candidates to matching document IDs.
type FilterFunc func(docID uint64) bool

// SparseSearchOptions tunes Block-Max WAND pruning during sparse retrieval.
// The zero value performs exact Block-Max WAND search.
type SparseSearchOptions struct {
	PruningFactor float32
	QueryMassCut  float32
	MaxQueryTerms int
}

func (o SparseSearchOptions) toInternal() sparsevec.SearchOptions {
	return sparsevec.SearchOptions{
		PruningFactor: o.PruningFactor,
		QueryMassCut:  o.QueryMassCut,
		MaxQueryTerms: o.MaxQueryTerms,
	}
}

// ScoringWeights controls per-signal weights in Stage-1 fusion and optional
// Stage-2 ColBERT blending.
type ScoringWeights struct {
	Dense   float32
	Sparse  float32
	Text    float32
	ColBERT float32
}

// TextQuery is a pre-parsed full-text query bound to the Snapshot full-text
// index that parsed it via a lightweight monotonic identity token (retaining
// no pointer to any retired Snapshot or full-text index). Passing a pre-parsed
// TextQuery inside Query.ParsedText or TextSearchQuery.Query avoids query
// parsing allocations on hot calls and is safe for concurrent read-only reuse
// across goroutines against the same Snapshot. Passing a TextQuery to a
// different Snapshot returns ErrTextQueryMismatch.
type TextQuery struct {
	raw      tin.Query
	sourceID uint64
	valid    bool
}

// Valid reports whether q holds a parsed full-text query.
func (q TextQuery) Valid() bool { return q.valid }

// SearchResult is one ranked hit returned by hybrid or per-signal retrieval,
// ordered descending by Score (ties broken by ascending DocID).
type SearchResult struct {
	DocID uint64
	Score float32
}

// Query configures one multi-signal hybrid retrieval request against a Snapshot.
type Query struct {
	// Dense embedding query vector (optional; used when Snapshot has a dense index).
	Dense   []float32
	DenseEf int
	// DenseExactScanThreshold optionally overrides the default exact-scan band
	// threshold (10000) when FilterSet is provided (0 uses default; < 0 forces HNSW).
	DenseExactScanThreshold int

	// Sparse lexical query vector (optional; used when Snapshot has a sparse index).
	Sparse        SparseVector
	SparseOptions SparseSearchOptions

	// Full-text BM25 query inputs (evaluated in priority order):
	//  1. TextHits != nil: pre-computed ranked text hits (an explicit empty
	//     non-nil slice suppresses full-text execution instead of falling through)
	//  2. ParsedText != nil: pre-parsed TextQuery bound to the queried Snapshot
	//     (0 allocs/op on warm SearchInto)
	//  3. Text != "": free-text query parsed on demand via natural-query tokenization
	TextHits   []SearchResult
	ParsedText *TextQuery
	Text       string

	// ExtraLists supplies optional pre-ranked external candidate lists (such as
	// graph propagation rankings or exact key lookups) to fuse alongside Dense,
	// Sparse, and Text in Stage-1 RRF or weighted fusion.
	ExtraLists [][]SearchResult
	// ExtraWeights optionally assigns per-list fusion weights for ExtraLists.
	// Unspecified entries default to 1.0.
	ExtraWeights []float32

	// ColBERTTokens holds flat packed (nQ * dim) multi-vector query token
	// embeddings for Stage-2 MaxSim late-interaction reranking.
	ColBERTTokens []float32

	// FilterSet optionally restricts all retrieval stages to dense 0-based
	// ordinals set in the flat bitset via direct zero-alloc pushdown.
	FilterSet *FilterSet

	// Filter optionally restricts all retrieval stages to matching DocIDs.
	// When both FilterSet and Filter are supplied, both are applied (logical AND).
	Filter FilterFunc

	// Per-stage candidate counts (0 selects hybrid engine defaults).
	DenseK  int
	SparseK int
	TextK   int
	RerankK int

	// TopK is the final number of results returned (required, >= 1).
	TopK int

	// Stage-1 fusion mode, score normalization, RRF constant, and signal weights.
	Fusion    FusionMode
	ScoreNorm ScoreNorm
	RRFK      float32
	Weights   ScoringWeights
}

// DenseQuery configures one direct dense HNSW vector search.
type DenseQuery struct {
	Vector             []float32
	TopK               int
	Ef                 int
	ExactScanThreshold int
	FilterSet          *FilterSet
	Filter             FilterFunc
}

// SparseQuery configures one direct sparse Block-Max WAND search.
type SparseQuery struct {
	Vector    SparseVector
	TopK      int
	Options   SparseSearchOptions
	FilterSet *FilterSet
	Filter    FilterFunc
}

// TextSearchQuery configures one direct BM25 full-text search using a
// pre-parsed TextQuery bound to the queried Snapshot.
type TextSearchQuery struct {
	Query     TextQuery
	TopK      int
	FilterSet *FilterSet
	Filter    FilterFunc
}

// ColBERTQuery configures one direct ColBERT MaxSim candidate rerank request.
type ColBERTQuery struct {
	QueryTokens     []float32
	CandidateDocIDs []uint64
	TopK            int
	FilterSet       *FilterSet
}

// Stats summarizes the generation, pin state, and attached sub-indexes of a Snapshot.
type Stats struct {
	Generation uint64
	ActivePins int64
	Closing    bool
	Released   bool

	HasDense    bool
	DenseDocs   int
	HasSparse   bool
	SparseDocs  int
	HasText     bool
	TextDocs    int
	HasColBERT  bool
	ColBERTDocs int
	HasRange    bool
	RangeDocs   int
	HasGraph    bool
	GraphNodes  uint32
	GraphEdges  uint64
}

// LeaseStats reports bounded generation-lease tracking metrics for an Engine.
type LeaseStats struct {
	Enabled           bool
	Capacity          uint64
	Active            uint64
	MinimumGeneration uint64
}

func isFiniteF32(v float32) bool {
	bits := math.Float32bits(v)
	return (bits & 0x7f800000) != 0x7f800000
}
