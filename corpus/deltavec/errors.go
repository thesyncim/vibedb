// Package deltavec implements zero-allocation, SIMD-accelerated exact flat
// vector search over immutable corpus/delta.DeltaStack overlays and
// deterministic top-K merging with base vector index results.
//
// Design:
//   - Flat exact scan supports both delta.QuantFloat32 (reusing VibeDB's
//     internal/hnsw SIMD float32 distance kernels) and delta.QuantSQ8 (using
//     fused float32-query x uint8-code NEON/AVX2 SIMD kernels with exact
//     float64 affine reconstruction and cancellation guards).
//   - Shadowed and tombstoned delta documents are skipped before filter
//     evaluation, and optional OrdinalFilter / FilterFunc predicates are applied
//     before any vector decode or distance computation.
//   - All mmap-backed DeltaStack reads run inside DeltaStack.WithFaultGuard so
//     OS memory faults (such as SIGBUS on externally truncated segment files)
//     return delta.ErrFault cleanly with zero pin leaks.
//   - Live delta vector scans enforce a configurable cap (default 50,000,
//     returning ErrDeltaVecTooLarge) so flat-scan latency stays bounded and
//     callers receive an explicit compaction signal.
//   - Caller-owned SearchScratch makes warm SearchInto and
//     MergeBaseAndDeltaTopKInto calls run at 0 B/op, 0 allocs/op.
package deltavec

import "errors"

// Sentinel errors returned by delta vector search and merge operations.
var (
	// ErrInvalidQuery indicates a nil or malformed vector query, including an
	// empty query vector, NaN/Inf coordinates, a zero-norm query under
	// MetricCosine or MetricCosineSimilarity, an unsupported Metric, a negative
	// MaxLiveVectors value, an invalid TopK, or a vector dimension mismatch.
	ErrInvalidQuery = errors.New("deltavec: invalid vector query")

	// ErrDimMismatch indicates that len(Query.Vector) does not match the
	// DeltaStack's configured vector dimension. Always wrapped with
	// ErrInvalidQuery.
	ErrDimMismatch = errors.New("deltavec: query vector dimension mismatch")

	// ErrInvalidTopK indicates a requested TopK < 1. Always wrapped with
	// ErrInvalidQuery.
	ErrInvalidTopK = errors.New("deltavec: TopK must be >= 1")

	// ErrInvalidInput indicates malformed input hits passed to
	// MergeBaseAndDeltaTopK or MergeBaseAndDeltaTopKInto (for example a NaN or
	// +/-Inf score).
	ErrInvalidInput = errors.New("deltavec: invalid input")

	// ErrDeltaVecTooLarge indicates that the number of live (non-shadowed)
	// vectors in the DeltaStack exceeds the configured MaxLiveVectors cap
	// (default DefaultMaxLiveVectors = 50,000). Callers should compact delta
	// segments into the base vector index when this error is returned.
	ErrDeltaVecTooLarge = errors.New("deltavec: live delta vector count exceeds flat-scan cap; trigger compaction")
)
