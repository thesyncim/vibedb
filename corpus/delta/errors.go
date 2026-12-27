// Package delta implements VibeDB's immutable incremental delta segment format
// (VDELTA01), atomic crash-safe builder, memory-mapped segment reader, and
// stacked multi-delta view.
//
// A VDELTA01 segment captures incremental additions, updates, and tombstones
// against a fixed base corpus generation without rewriting the base segment.
// Its 64-byte aligned, little-endian binary layout contains a 256-byte header
// protected by independent HeaderXXH64 and BodyXXH64 digests followed by up to
// five strictly bounds-checked sections:
//
//  1. Shadow Bitmap: sorted shadowed base ordinals, optional base-shifted packed
//     uint64 bitset for O(1) zero-allocation membership checks, and sorted
//     tombstoned 64-bit external document hashes.
//  2. Delta Document Table: dense local ordinal records, sorted external-ID
//     lookup index, and variable-length opaque payload blob.
//  3. Inverted Term Postings: sorted UTF-8 term dictionary and delta-varint
//     (localOrd, tf) posting lists for zero-allocation lexical iteration.
//  4. Compact Vector Block: optional contiguous float32 or SQ8 quantized vectors
//     with per-vector affine (min, scale) metadata and reverse vector-to-doc map.
//  5. Shadowed Term-DF Adjustments: sorted (term, shadowedDF) counts for exact
//     corpus-wide document frequency reconciliation.
package delta

import (
	"errors"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

// Sentinel errors returned by VDELTA01 encoding, building, opening, stacking,
// validation, and read operations.
var (
	// ErrCorruptDelta indicates any structural, framing, bounds, ordering,
	// encoding, or integrity corruption in a VDELTA01 image or file. Specific
	// corruption sentinels (ErrBadMagic, ErrUnsupportedVersion,
	// ErrChecksumMismatch) are always wrapped together with ErrCorruptDelta.
	ErrCorruptDelta = errors.New("delta: corrupt delta segment")

	// ErrBadMagic indicates that a delta file or header does not start with
	// the VDELTA01 magic signature. Always wrapped with ErrCorruptDelta.
	ErrBadMagic = errors.New("delta: invalid magic header")

	// ErrUnsupportedVersion indicates an unsupported VDELTA01 format version.
	// Always wrapped with ErrCorruptDelta.
	ErrUnsupportedVersion = errors.New("delta: unsupported format version")

	// ErrChecksumMismatch indicates a HeaderXXH64 or BodyXXH64 checksum
	// mismatch. Always wrapped with ErrCorruptDelta.
	ErrChecksumMismatch = errors.New("delta: checksum mismatch")

	// ErrTooLarge indicates that a file, section, or table exceeds format or
	// platform addressable slice/mmap bounds (such as math.MaxInt on 32-bit
	// architectures).
	ErrTooLarge = errors.New("delta: segment exceeds platform or format limit")

	// ErrClosed indicates an operation on a closed or nil Segment or DeltaStack.
	ErrClosed = errors.New("delta: segment or stack is closed")

	// ErrFault indicates an OS memory fault (such as SIGBUS on a truncated
	// mapping) intercepted inside the mapped address range via
	// debug.SetPanicOnFault.
	ErrFault = errors.New("delta: memory fault reading mapped delta segment")

	// ErrInvalidConfig indicates an invalid BuilderConfig or OpenOption value.
	ErrInvalidConfig = errors.New("delta: invalid configuration")

	// ErrInvalidInput indicates invalid data supplied to Builder (for example
	// empty or invalid UTF-8 terms, zero term frequency, invalid ordinal bounds,
	// mismatched vector dimension, or non-finite vector coordinates).
	ErrInvalidInput = errors.New("delta: invalid builder input")

	// ErrDuplicateExternalID indicates that two documents within the same delta
	// segment share the same ExternalID.
	ErrDuplicateExternalID = errors.New("delta: duplicate external ID within delta")

	// ErrVectorDimMismatch indicates a vector whose length does not match the
	// configured VectorDim (or a non-empty vector when QuantKind == QuantNone).
	ErrVectorDimMismatch = errors.New("delta: vector dimension mismatch")

	// ErrNonFiniteFloat indicates a NaN or +/-Inf float32 coordinate in a vector.
	ErrNonFiniteFloat = errors.New("delta: non-finite float in vector")

	// ErrInvalidStack indicates an invalid multi-delta stack (for example
	// mismatched BaseGen or non-monotonic DeltaSeq).
	ErrInvalidStack = errors.New("delta: invalid delta stack")

	// ErrBaseGenMismatch indicates that a segment's BaseGen does not match the
	// expected generation or another segment in a DeltaStack.
	ErrBaseGenMismatch = errors.New("delta: base generation mismatch")

	// ErrInvalidDeltaSeq indicates non-monotonic (decreasing or duplicate)
	// DeltaSeq values in a DeltaStack.
	ErrInvalidDeltaSeq = errors.New("delta: non-monotonic delta sequence")

	// ErrSourceTagMismatch indicates that a segment's SourceTag does not match
	// the caller's expected SourceTag or another segment in a DeltaStack.
	ErrSourceTagMismatch = errors.New("delta: source tag mismatch")

	// ErrDurabilityUnknown indicates that a segment file was atomically linked
	// to its target path, but the trailing parent directory fsync failed so
	// crash durability of the directory entry could not be confirmed.
	ErrDurabilityUnknown = errors.New("delta: file published, but parent directory fsync failed")
)

var storeErrors = corpusio.StoreErrors{
	TooLarge: ErrTooLarge, Closed: ErrClosed, Fault: ErrFault, Corrupt: ErrCorruptDelta,
}
