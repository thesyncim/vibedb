// Package hnsw provides a zero-allocation, SIMD-accelerated, crash-safe
// Hierarchical Navigable Small World (HNSW) approximate nearest neighbor index
// for high-dimensional float32, SQ8, and 4-bit SQ4 quantized vectors, plus a
// zero-alloc distributed multi-shard scatter-gather coordinator.
//
// It supports all three PostgreSQL pgvector distance operators:
//   - MetricCosine       (<=>): cosine distance 1 - cos(a, b) via pre-normalized unit vectors
//   - MetricL2           (<->): Euclidean distance sqrt(sum((a[i]-b[i])^2))
//   - MetricInnerProduct (<#>): negative inner product -dot(a, b)
package hnsw

import (
	"errors"
	"fmt"
	"math"
)

// Metric defines the vector distance function used by an HNSW index.
type Metric uint8

const (
	// MetricCosine measures cosine distance 1 - (a·b)/(||a||*||b||).
	// Vectors are L2-normalized on insert so distance reduces to 1 - dot(a, b).
	MetricCosine Metric = iota
	// MetricL2 measures Euclidean distance sqrt(sum((a[i]-b[i])^2)).
	// Squared L2 is used during graph traversal; final distances are Euclidean.
	MetricL2
	// MetricInnerProduct measures negative inner product -dot(a, b),
	// matching PostgreSQL pgvector's <#> operator (smaller is closer).
	MetricInnerProduct
)

// String returns the canonical name of the distance metric.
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
func (m Metric) Valid() bool {
	return m <= MetricInnerProduct
}

// Quantization controls how vectors are stored and traversed in memory.
type Quantization uint8

const (
	// QuantNone stores exact float32 vectors (4 bytes/dim) in a contiguous slab.
	QuantNone Quantization = iota
	// QuantSQ8 stores 8-bit scalar quantized vectors (1 byte/dim + 16 bytes metadata)
	// for 4x smaller hot memory and cache footprint during graph traversal.
	// When Config.KeepFloat32 is true, top candidates are reranked using exact float32.
	QuantSQ8
	// QuantSQ4 stores 4-bit asymmetric scalar quantized vectors packed 2 coordinates
	// per byte ((dim+1)/2 bytes + 8 bytes (min, scale) metadata) for ~8x smaller
	// vector payload than float32 and ~2x smaller than SQ8.
	// When Config.KeepFloat32 is true, top candidates are reranked using exact float32.
	QuantSQ4
)

// String returns the canonical name of the quantization mode.
func (q Quantization) String() string {
	switch q {
	case QuantNone:
		return "none"
	case QuantSQ8:
		return "sq8"
	case QuantSQ4:
		return "sq4"
	default:
		return fmt.Sprintf("Quantization(%d)", uint8(q))
	}
}

// Valid reports whether q is a supported quantization mode.
func (q Quantization) Valid() bool {
	return q <= QuantSQ4
}

// Default and limit constants for HNSW configuration and fail-closed validation.
const (
	DefaultM              = 16
	DefaultEfConstruction = 100
	DefaultEfSearch       = 64
	DefaultRerankFactor   = 4
	DefaultSeed           = uint64(0x9e3779b97f4a7c15)

	minM            = 2
	maxM            = 256
	maxAllowedDim   = 65536
	maxAllowedLevel = 32
)

// Config configures a new HNSW index.
type Config struct {
	// Dim is the vector dimensionality (required, 1..65536).
	Dim int
	// Metric is the distance function (default MetricCosine).
	Metric Metric
	// Quantization selects float32 (QuantNone), 8-bit (QuantSQ8), or 4-bit (QuantSQ4)
	// scalar quantization.
	Quantization Quantization
	// KeepFloat32 retains the exact float32 vector slab alongside SQ8/SQ4 codes so
	// search can traverse compact quantized codes and rerank top candidates
	// with exact float32 distances. Ignored when Quantization == QuantNone.
	KeepFloat32 bool
	// RerankFactor multiplies k to determine how many quantized candidates are reranked
	// with exact float32 when (Quantization == QuantSQ8 || Quantization == QuantSQ4) && KeepFloat32.
	// Defaults to DefaultRerankFactor (4) when KeepFloat32 is true.
	RerankFactor int
	// M is the maximum number of bidirectional links created per upper layer
	// (Layer 0 uses 2*M). Defaults to DefaultM (16).
	M int
	// EfConstruction controls the dynamic candidate list size during graph build.
	// Higher values improve recall at slower build time. Defaults to DefaultEfConstruction (100).
	EfConstruction int
	// EfSearch is the default dynamic candidate list size during Search when caller passes ef <= 0.
	// Defaults to DefaultEfSearch (64).
	EfSearch int
	// Seed initializes the deterministic level generator PRNG.
	// Zero defaults to DefaultSeed.
	Seed uint64
	// InitialCapacity pre-allocates slabs for the given number of vectors to avoid
	// intermediate reallocations during bulk loading.
	InitialCapacity int
}

// normalize fills defaults and validates Config.
func (c Config) normalize() (Config, error) {
	if c.Dim <= 0 || c.Dim > maxAllowedDim {
		return Config{}, fmt.Errorf("%w: dim %d out of range [1, %d]", ErrInvalidConfig, c.Dim, maxAllowedDim)
	}
	if !c.Metric.Valid() {
		return Config{}, fmt.Errorf("%w: unsupported metric %d", ErrInvalidConfig, c.Metric)
	}
	if !c.Quantization.Valid() {
		return Config{}, fmt.Errorf("%w: unsupported quantization %d", ErrInvalidConfig, c.Quantization)
	}
	if c.M == 0 {
		c.M = DefaultM
	}
	if c.M < minM || c.M > maxM {
		return Config{}, fmt.Errorf("%w: M %d out of range [%d, %d]", ErrInvalidConfig, c.M, minM, maxM)
	}
	if c.EfConstruction == 0 {
		c.EfConstruction = DefaultEfConstruction
	}
	if c.EfConstruction < c.M {
		c.EfConstruction = c.M
	}
	if c.EfConstruction > maxAllowedEf {
		return Config{}, fmt.Errorf("%w: EfConstruction %d exceeds limit %d", ErrInvalidConfig, c.EfConstruction, maxAllowedEf)
	}
	if c.EfSearch == 0 {
		c.EfSearch = DefaultEfSearch
	}
	if c.EfSearch < 1 || c.EfSearch > maxAllowedEf {
		return Config{}, fmt.Errorf("%w: EfSearch %d out of range [1, %d]", ErrInvalidConfig, c.EfSearch, maxAllowedEf)
	}
	if c.Quantization == QuantNone {
		c.KeepFloat32 = true
		c.RerankFactor = 0
	} else if c.KeepFloat32 {
		if c.RerankFactor <= 0 {
			c.RerankFactor = DefaultRerankFactor
		} else if c.RerankFactor > maxAllowedRerankFactor {
			return Config{}, fmt.Errorf("%w: RerankFactor %d exceeds limit %d", ErrInvalidConfig, c.RerankFactor, maxAllowedRerankFactor)
		}
	} else {
		c.RerankFactor = 0
	}
	if c.Seed == 0 {
		c.Seed = DefaultSeed
	}
	if c.InitialCapacity < 0 {
		return Config{}, fmt.Errorf("%w: InitialCapacity %d must be >= 0", ErrInvalidConfig, c.InitialCapacity)
	}
	return c, nil
}

// SearchResult represents a single nearest-neighbor match returned by Search.
type SearchResult struct {
	ID       uint64
	Distance float32
}

// Stats reports runtime size and memory accounting for an Index.
type Stats struct {
	Dim            int
	Metric         Metric
	Quantization   Quantization
	KeepFloat32    bool
	M              int
	MaxM0          int
	EfConstruction int
	EfSearch       int
	RerankFactor   int
	TotalNodes     int // Includes tombstoned nodes
	LiveNodes      int // Active searchable nodes
	DeletedNodes   int // Tombstoned nodes
	MaxLevel       int
	VectorBytes    int64 // Packed vector payload bytes (F32 + SQ8/SQ4 codes + quantization metadata)
	GraphBytes     int64 // Layer-0 + upper-layer adjacency + level metadata bytes
	MetadataBytes  int64 // DocID mapping + tombstone bitmap bytes
	EstimatedRAM   int64 // Total estimated in-memory footprint in bytes
}

// SaveOptions controls optional persistence features such as LZ4 block compression.
type SaveOptions struct {
	// CompressLZ4 enables chunked LZ4 block compression of the index payload.
	// Incompressible blocks are automatically stored raw with zero expansion.
	CompressLZ4 bool
}

// Sentinel errors returned by Index and persistence operations.
var (
	ErrInvalidConfig    = errors.New("hnsw: invalid configuration")
	ErrDimMismatch      = errors.New("hnsw: vector dimension mismatch")
	ErrInvalidVector    = errors.New("hnsw: vector contains NaN or Inf")
	ErrInvalidK         = errors.New("hnsw: k must be >= 1")
	ErrIndexFull        = errors.New("hnsw: index capacity limit exceeded")
	ErrBadMagic         = errors.New("hnsw: invalid file magic")
	ErrBadVersion       = errors.New("hnsw: unsupported file format version")
	ErrUnsupportedFlags = errors.New("hnsw: unsupported file flags")
	ErrChecksumMismatch = errors.New("hnsw: checksum mismatch")
	ErrCorruptFile      = errors.New("hnsw: corrupt index file")
)

func isFiniteF32(v float32) bool {
	bits := math.Float32bits(v)
	return (bits & 0x7f800000) != 0x7f800000
}

func validateVector(vec []float32, dim int) error {
	if len(vec) != dim {
		return fmt.Errorf("%w: got %d, want %d", ErrDimMismatch, len(vec), dim)
	}
	for _, v := range vec {
		if !isFiniteF32(v) {
			return ErrInvalidVector
		}
	}
	return nil
}
