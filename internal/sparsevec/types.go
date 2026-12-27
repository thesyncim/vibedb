// Package sparsevec provides a zero-allocation, SIMD-accelerated sparse vector
// distance engine and Block-Max MaxScore / WAND inverted index tailored for
// high-dimensional neural lexical representations such as BGE-M3 (250,002 dims).
//
// Canonical text syntax matches PostgreSQL pgvector's 1-based sparsevec format:
//
//	{1:0.42,17:1.5}/250002
//
// Internally, indices are stored 0-based, strictly ascending, and unique.
// Warm distance, parsing, formatting, binary decoding, and top-K search paths
// execute with 0 B/op, 0 allocs/op.
package sparsevec

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

const (
	// DefaultBGEM3Dim is the vocabulary dimension of BGE-M3 lexical sparse weights.
	DefaultBGEM3Dim uint32 = 250002

	// MaxDim matches pgvector's SPARSEVEC_MAX_DIM upper bound.
	MaxDim uint32 = 1_000_000_000

	// maxDirectLists caps the flat term-indexed slice in SparseIndex; larger
	// dimensions automatically use a sparse map to keep memory proportional to
	// active vocabulary.
	maxDirectLists uint32 = 1_048_576

	// BlockSize is the fixed posting block size used for Block-Max WAND / MaxScore
	// upper-bound skipping and per-block quantized weight scaling.
	BlockSize = 128
)

// ValueEncoding selects the floating-point width used in compact binary sparsevec
// wire payloads.
type ValueEncoding uint8

const (
	// ValueFloat32 encodes each non-zero weight as IEEE-754 float32 (4 bytes).
	ValueFloat32 ValueEncoding = 0
	// ValueFloat16 encodes each non-zero weight as IEEE-754 binary16 (2 bytes).
	ValueFloat16 ValueEncoding = 1
)

// Valid reports whether e is a supported binary value encoding.
func (e ValueEncoding) Valid() bool {
	return e <= ValueFloat16
}

// Quantization controls how posting weights are stored inside SparseIndex blocks.
type Quantization uint8

const (
	// QuantU16 stores per-block max-scaled 16-bit unsigned weights (2 bytes/posting),
	// achieving <0.002% weight quantization error and exact top-K recall.
	QuantU16 Quantization = iota
	// QuantU8 stores per-block max-scaled 8-bit unsigned weights (1 byte/posting)
	// for ultra-compact RAM and .vspv disk footprints.
	QuantU8
)

// String returns the canonical name of the quantization mode.
func (q Quantization) String() string {
	switch q {
	case QuantU16:
		return "u16"
	case QuantU8:
		return "u8"
	default:
		return fmt.Sprintf("Quantization(%d)", uint8(q))
	}
}

// Valid reports whether q is a supported posting quantization mode.
func (q Quantization) Valid() bool {
	return q <= QuantU8
}

// SparseVec is the canonical in-memory sparse vector representation.
// Indices are 0-based, strictly ascending, and strictly less than Dim.
// Values has the same length as Indices and contains finite float32 weights.
type SparseVec struct {
	Dim     uint32
	Indices []uint32
	Values  []float32
}

// NNZ returns the number of stored entries.
func (v SparseVec) NNZ() int {
	return len(v.Indices)
}

// Validate checks that v satisfies all canonical sparse vector invariants:
// Dim in [1, MaxDim], matching slice lengths, strictly ascending indices < Dim,
// and finite values.
func (v SparseVec) Validate() error {
	if v.Dim == 0 || v.Dim > MaxDim {
		return fmt.Errorf("%w: dim %d out of range [1, %d]", ErrInvalidDim, v.Dim, MaxDim)
	}
	if len(v.Indices) != len(v.Values) {
		return fmt.Errorf("%w: indices len %d != values len %d", ErrInvalidSparseVec, len(v.Indices), len(v.Values))
	}
	var prev uint32
	for i, idx := range v.Indices {
		if idx >= v.Dim {
			return fmt.Errorf("%w: index %d >= dim %d", ErrIndexOutOfRange, idx, v.Dim)
		}
		if i > 0 && idx <= prev {
			if idx == prev {
				return fmt.Errorf("%w: duplicate index %d", ErrDuplicateIndex, idx)
			}
			return fmt.Errorf("%w: indices not strictly sorted at %d (%d <= %d)", ErrUnsortedIndices, i, idx, prev)
		}
		if !isFiniteF32(v.Values[i]) {
			return ErrInvalidValue
		}
		prev = idx
	}
	return nil
}

// SparseVecView is a zero-allocation read-only view borrowing compact binary
// wire or arena bytes produced by EncodeAppend.
type SparseVecView struct {
	dim     uint32
	nnz     uint32
	enc     ValueEncoding
	idxData []byte
	valData []byte
}

// Dim returns the vector dimensionality.
func (v SparseVecView) Dim() uint32 { return v.dim }

// NNZ returns the number of non-zero entries in the view.
func (v SparseVecView) NNZ() int { return int(v.nnz) }

// Encoding returns the value encoding of the borrowed binary payload.
func (v SparseVecView) Encoding() ValueEncoding { return v.enc }

// Config configures a new SparseIndex.
type Config struct {
	// Dim is the vector dimensionality (defaults to DefaultBGEM3Dim if 0).
	Dim uint32
	// Quantization selects QuantU16 (default, near-lossless) or QuantU8 (compact).
	Quantization Quantization
	// InitialCapacity hints the expected number of documents to pre-allocate doc tables.
	InitialCapacity int
}

func (c Config) normalize() (Config, error) {
	if c.Dim == 0 {
		c.Dim = DefaultBGEM3Dim
	}
	if c.Dim > MaxDim {
		return Config{}, fmt.Errorf("%w: dim %d out of range [1, %d]", ErrInvalidConfig, c.Dim, MaxDim)
	}
	if !c.Quantization.Valid() {
		return Config{}, fmt.Errorf("%w: unsupported quantization %d", ErrInvalidConfig, c.Quantization)
	}
	if c.InitialCapacity < 0 {
		return Config{}, fmt.Errorf("%w: initial capacity %d must be >= 0", ErrInvalidConfig, c.InitialCapacity)
	}
	return c, nil
}

// SearchOptions tunes Block-Max WAND / Seismic-style pruning during search.
// The zero value performs 100% exact Block-Max MaxScore/WAND retrieval.
type SearchOptions struct {
	// PruningFactor (alpha) in (0, 1] scales upper-bound checks (threshold / alpha).
	// 0 or 1.0 gives exact retrieval (no false skips); values like 0.85 trade a tiny
	// bounded epsilon in recall for aggressive block pruning (Seismic/BMW-alpha).
	PruningFactor float32
	// QueryMassCut in (0, 1] retains the highest-weight query terms whose cumulative
	// L1 mass covers QueryMassCut of the query's positive weight sum. 0 or 1.0 keeps
	// all query terms (exact).
	QueryMassCut float32
	// MaxQueryTerms caps the number of highest-weight query terms evaluated.
	// 0 evaluates all query terms (exact).
	MaxQueryTerms int
}

// Hit represents one scored document returned by SparseIndex search, ordered
// by descending Score (ties broken by ascending DocID).
type Hit = idxutil.Hit

// Stats reports runtime size and memory accounting for a SparseIndex.
type Stats struct {
	Dim           uint32
	Quantization  Quantization
	TotalDocs     int
	LiveDocs      int
	DeletedDocs   int
	ActiveTerms   int
	TotalPostings int64
	TotalBlocks   int64
	PostingBytes  int64
	MetadataBytes int64
	EstimatedRAM  int64
	HasNegative   bool
}

// Sentinel errors returned by sparsevec parsing, codec, index, and persistence.
var (
	ErrInvalidConfig    = errors.New("sparsevec: invalid configuration")
	ErrInvalidDim       = errors.New("sparsevec: invalid dimension")
	ErrDimMismatch      = errors.New("sparsevec: dimension mismatch")
	ErrInvalidSparseVec = errors.New("sparsevec: invalid sparse vector")
	ErrIndexOutOfRange  = errors.New("sparsevec: index out of range")
	ErrDuplicateIndex   = errors.New("sparsevec: duplicate index")
	ErrUnsortedIndices  = errors.New("sparsevec: indices must be strictly sorted")
	ErrInvalidValue     = errors.New("sparsevec: value must be finite")
	ErrInvalidSyntax    = errors.New("sparsevec: invalid text syntax")
	ErrInvalidBinary    = errors.New("sparsevec: invalid binary encoding")
	ErrInvalidK         = errors.New("sparsevec: k must be >= 1")
	ErrIndexFull        = errors.New("sparsevec: index capacity limit exceeded")
	ErrBadMagic         = errors.New("sparsevec: invalid file magic")
	ErrBadVersion       = errors.New("sparsevec: unsupported file format version")
	ErrUnsupportedFlags = errors.New("sparsevec: unsupported file flags")
	ErrChecksumMismatch = errors.New("sparsevec: checksum mismatch")
	ErrCorruptFile      = errors.New("sparsevec: corrupt index file")
)

func isFiniteF32(v float32) bool {
	bits := math.Float32bits(v)
	return (bits & 0x7f800000) != 0x7f800000
}

// Float32ToFloat16 converts a finite IEEE-754 float32 to IEEE-754 binary16
// (round-to-nearest-even). Values outside binary16 finite range saturate to
// ±65504 so finite sparse weights never turn into ±Inf.
func Float32ToFloat16(f float32) uint16 {
	bits := math.Float32bits(f)
	sign := uint16((bits >> 16) & 0x8000)
	exp := int((bits >> 23) & 0xff)
	mant := bits & 0x007fffff

	if exp == 0xff {
		if mant != 0 {
			return sign | 0x7e00 // canonical qNaN
		}
		return sign | 0x7c00 // ±Inf
	}

	// Unbiased exponent.
	unbiased := exp - 127
	if unbiased > 15 {
		// Clamp finite overflow to max finite binary16 (65504).
		return sign | 0x7bff
	}
	if unbiased < -25 {
		return sign // underflow to signed zero
	}
	if unbiased == -25 {
		// Tie at exactly 2^-25 rounds to even (0); strictly greater rounds to min subnormal.
		if mant != 0 {
			return sign | 0x0001
		}
		return sign
	}
	if unbiased < -14 {
		// Subnormal binary16: implicit leading 1 bit in float32 mantissa.
		full := mant | 0x00800000
		shift := uint(-14 - unbiased + 13)
		roundBit := uint32(1) << (shift - 1)
		remMask := (uint32(1) << shift) - 1
		rem := full & remMask
		hMant := full >> shift
		if rem > roundBit || (rem == roundBit && (hMant&1) != 0) {
			hMant++
		}
		return sign | uint16(hMant)
	}

	// Normal binary16: round 23-bit mantissa to 10-bit mantissa (round-to-nearest-even).
	hExp := uint16(unbiased + 15)
	rem := mant & 0x1fff
	hMant := mant >> 13
	if rem > 0x1000 || (rem == 0x1000 && (hMant&1) != 0) {
		hMant++
		if hMant == 0x0400 {
			hMant = 0
			hExp++
			if hExp >= 31 {
				return sign | 0x7bff
			}
		}
	}
	return sign | (hExp << 10) | uint16(hMant)
}

// Float16ToFloat32 converts an IEEE-754 binary16 value to IEEE-754 float32.
func Float16ToFloat32(h uint16) float32 {
	sign := uint32(h&0x8000) << 16
	exp := uint32((h >> 10) & 0x1f)
	mant := uint32(h & 0x03ff)

	switch exp {
	case 0:
		if mant == 0 {
			return math.Float32frombits(sign)
		}
		// Normalize subnormal.
		e := uint32(127 - 14)
		for (mant & 0x0400) == 0 {
			mant <<= 1
			e--
		}
		mant &= 0x03ff
		return math.Float32frombits(sign | (e << 23) | (mant << 13))
	case 31:
		if mant != 0 {
			return math.Float32frombits(sign | 0x7fc00000 | (mant << 13))
		}
		return math.Float32frombits(sign | 0x7f800000)
	default:
		return math.Float32frombits(sign | ((exp + (127 - 15)) << 23) | (mant << 13))
	}
}
