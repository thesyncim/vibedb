// Package colbert provides a zero-allocation, register-blocked SIMD multi-vector
// ColBERT MaxSim late-interaction engine supporting both 128-dim ColBERTv2 and
// 1024-dim BGE-M3 multi-vector token representations.
//
// Token embeddings are stored in contiguous flat arenas (zero pointer chasing)
// with four quantization modes:
//   - QuantSQ8    (default): ~3.8x-4.0x smaller than float32, ~99.5%-100% recall@10
//   - Quant2Bit:             ~12.8x-15.5x smaller than float32, SIMD bitplane popcount MaxSim
//   - QuantBinary:           ~25.6x-31.0x smaller than float32, SIMD XNOR-popcount MaxSim
//   - QuantF32:              exact float32 storage and register-blocked FMA MaxSim
//
// Warm MaxSim and RerankInto paths execute with 0 B/op, 0 allocs/op.
package colbert

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

// Quantization controls how multi-vector token embeddings are compressed and
// scored during MaxSim late interaction.
type Quantization uint8

const (
	// QuantSQ8 stores per-token affine signed 8-bit codes (1 byte/dim + 8 bytes on disk),
	// ~3.8x-4.0x smaller than float32 with near-lossless MaxSim accuracy.
	QuantSQ8 Quantization = iota
	// Quant2Bit stores per-token 2-bit bitplane codes (0.25 bytes/dim + 8 bytes on disk),
	// ~12.8x-15.5x smaller than float32, scored via SIMD bitwise AND + popcount.
	Quant2Bit
	// QuantBinary stores per-token 1-bit sign codes (0.125 bytes/dim + 4 bytes on disk),
	// ~25.6x-31.0x smaller than float32, scored via SIMD XOR + popcount.
	QuantBinary
	// QuantF32 stores exact float32 token embeddings (4 bytes/dim).
	QuantF32
)

// String returns the canonical name of q.
func (q Quantization) String() string {
	switch q {
	case QuantSQ8:
		return "sq8"
	case Quant2Bit:
		return "2bit"
	case QuantBinary:
		return "binary"
	case QuantF32:
		return "f32"
	default:
		return fmt.Sprintf("Quantization(%d)", uint8(q))
	}
}

// Valid reports whether q is a supported quantization mode.
func (q Quantization) Valid() bool {
	return q <= QuantF32
}

const (
	// DefaultColBERTDim is standard ColBERTv2 token dimensionality.
	DefaultColBERTDim = 128
	// DefaultBGEM3Dim is BGE-M3 multi-vector token dimensionality.
	DefaultBGEM3Dim = 1024
	// maxAllowedDim caps token dimensionality fail-closed.
	maxAllowedDim = 16384
)

// Config configures a new ColBERT multi-vector Index.
type Config struct {
	// Dim is the per-token embedding dimensionality (required, 1..16384;
	// typically 128 for ColBERTv2 or 1024 for BGE-M3).
	Dim int
	// Quantization selects QuantSQ8 (default), Quant2Bit, QuantBinary, or QuantF32.
	Quantization Quantization
	// AsymmetricQuery, when true in QuantSQ8 mode, keeps query tokens as exact
	// float32 and evaluates dot(f32_query, sq8_doc) instead of quantizing query
	// tokens to int8. Defaults to false (faster 4x4 int8xint8 SIMD GEMM).
	AsymmetricQuery bool
	// InitialDocs hints initial document capacity to avoid intermediate reallocs.
	InitialDocs int
	// InitialTokens hints initial total token capacity across all documents.
	InitialTokens int
}

func (c Config) normalize() (Config, error) {
	if c.Dim <= 0 || c.Dim > maxAllowedDim {
		return Config{}, fmt.Errorf("%w: dim %d out of range [1, %d]", ErrInvalidConfig, c.Dim, maxAllowedDim)
	}
	if !c.Quantization.Valid() {
		return Config{}, fmt.Errorf("%w: unsupported quantization %d", ErrInvalidConfig, c.Quantization)
	}
	if c.InitialDocs < 0 || c.InitialTokens < 0 {
		return Config{}, fmt.Errorf("%w: negative initial capacity", ErrInvalidConfig)
	}
	return c, nil
}

// SQ8Meta stores per-token affine quantization parameters reconstructing
// v_hat[k] = Offset + Scale * float32(int8(code[k])), with SumR = Scale * sum(int8(code[k])).
type SQ8Meta struct {
	Offset float32
	Scale  float32
	SumR   float32
}

// Q2Meta stores per-token affine 2-bit bitplane parameters reconstructing
// v_hat[k] = Offset + Scale * (2*hi[k] + lo[k]), with SumCode = sum(2*hi[k] + lo[k]).
type Q2Meta struct {
	Offset  float32
	Scale   float32
	SumCode float32
}

// Hit represents one reranked document scored by MaxSim (ordered descending by Score,
// ties broken by ascending DocID).
type Hit = idxutil.Hit

// Stats reports runtime size and memory accounting for an Index.
type Stats struct {
	Dim           int
	Quantization  Quantization
	TotalDocs     int
	LiveDocs      int
	DeletedDocs   int
	TotalTokens   int64
	PayloadBytes  int64
	MetadataBytes int64
	EstimatedRAM  int64
}

// Sentinel errors returned by colbert index and persistence operations.
var (
	ErrInvalidConfig    = errors.New("colbert: invalid configuration")
	ErrDimMismatch      = errors.New("colbert: token slice length must be a non-zero multiple of Dim")
	ErrInvalidVector    = errors.New("colbert: token vector contains NaN or Inf")
	ErrInvalidK         = errors.New("colbert: k must be >= 1")
	ErrIndexFull        = errors.New("colbert: index capacity limit exceeded")
	ErrBadMagic         = errors.New("colbert: invalid file magic")
	ErrBadVersion       = errors.New("colbert: unsupported file format version")
	ErrUnsupportedFlags = errors.New("colbert: unsupported file flags")
	ErrChecksumMismatch = errors.New("colbert: checksum mismatch")
	ErrCorruptFile      = errors.New("colbert: corrupt index file")
)

func isFiniteF32(v float32) bool {
	bits := math.Float32bits(v)
	return (bits & 0x7f800000) != 0x7f800000
}

func validateTokens(tokens []float32, dim int) (int, error) {
	if len(tokens) == 0 || len(tokens)%dim != 0 {
		return 0, fmt.Errorf("%w: got %d floats for dim %d", ErrDimMismatch, len(tokens), dim)
	}
	for _, v := range tokens {
		if !isFiniteF32(v) {
			return 0, ErrInvalidVector
		}
	}
	return len(tokens) / dim, nil
}

// align16 rounds n up to a multiple of 16 bytes for zero-tail SIMD streaming.
func align16(n int) int {
	return (n + 15) &^ 15
}

// align8 rounds n up to a multiple of 8 floats for zero-tail AVX2/NEON F32 streaming.
func align8(n int) int {
	return (n + 7) &^ 7
}

// bitplaneBytesForDim returns the 16-byte-aligned byte width of one 1-bit plane
// covering dim dimensions (always a multiple of 16 bytes for NEON Uint8x16 and
// 8-byte uint64 word alignment).
func bitplaneBytesForDim(dim int) int {
	rawBytes := (dim + 7) / 8
	return align16(rawBytes)
}
