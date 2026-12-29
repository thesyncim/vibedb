//go:build !noext

package query

import "github.com/thesyncim/vibedb-ext/multimodal"

// MultiModalQuery configures one unified 4-modality execution request.
type MultiModalQuery = multimodal.MultiModalQuery

// MultiModalExecutor dispatches unified 4-modality queries across VibeDB's real
// RaBitQ-ex, IVFRaBitQEx, BP128 BM25, FilteredFusionEngine (#1481), and
// vgraph.Reader CSR engines with 0 B/op, 0 allocs/op warm.
type MultiModalExecutor = multimodal.MultiModalExecutor

// MultiModalScratch holds caller-owned reusable working buffers so warm calls
// to ExecuteInto and ExecuteForcedInto execute with 0 B/op, 0 allocs/op across
// all four physical strategies.
type MultiModalScratch = multimodal.MultiModalScratch

// NewMultiModalScratch allocates a reusable MultiModalScratch sized for zero
// warm heap allocations across all 4 physical strategies.
func NewMultiModalScratch() *MultiModalScratch {
	return multimodal.NewMultiModalScratch()
}

// AcquireMultiModalScratch borrows a reusable scratch from the pool.
func AcquireMultiModalScratch() *MultiModalScratch {
	return multimodal.AcquireMultiModalScratch()
}
