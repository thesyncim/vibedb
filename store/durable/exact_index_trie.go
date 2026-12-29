package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibetin/exacttrie"
)

const (
	// MaxExactTrieCols is the maximum number of unique leaf JSON paths tracked
	// by one ExactIndexPlan (exact 1:1 with a uint64 dirty-column bitmask).
	MaxExactTrieCols = exacttrie.MaxCols
	// MaxExactTrieDepth caps nested JSON pointer depth to fail closed on
	// pathological inputs without risking unbounded stack recursion.
	MaxExactTrieDepth = exacttrie.MaxDepth
)

var (
	// ErrExactPlanInvalidSpec reports a malformed RFC 6901 JSON pointer or nil index.
	ErrExactPlanInvalidSpec = exacttrie.ErrInvalidSpec
	// ErrExactPlanTooManyCols reports more than 64 unique indexed leaf paths.
	ErrExactPlanTooManyCols = exacttrie.ErrTooManyCols
	// ErrExactPlanMalformedJSON reports malformed or excessively nested JSON input.
	ErrExactPlanMalformedJSON = exacttrie.ErrMalformedJSON
)

type (
	// ExactIndexPlan is an immutable, pre-compiled static field-path prefix trie
	// and shared-prefix canonical-term DAG covering all exact indexes of a table.
	ExactIndexPlan = exacttrie.Plan
	// ExactExtractScratch holds reusable zero-copy extraction state for one goroutine.
	ExactExtractScratch = exacttrie.ExtractScratch
	// ExactTermScratch holds reusable memoization arenas for shared-prefix DAG
	// canonical term encoding (0 B/op, 0 allocs/op warm).
	ExactTermScratch = exacttrie.TermScratch
	// ExactTypedKind identifies the scalar type stored in an ExactTypedColumn.
	ExactTypedKind = exacttrie.TypedKind
	// ExactTypedColumn carries one pre-extracted flat top-level SQL column value
	// for zero-JSON-parse exact-index term encoding.
	ExactTypedColumn = exacttrie.TypedColumn
)

const (
	ExactTypedNull    = exacttrie.TypedNull
	ExactTypedBool    = exacttrie.TypedBool
	ExactTypedInt64   = exacttrie.TypedInt64
	ExactTypedFloat64 = exacttrie.TypedFloat64
	ExactTypedText    = exacttrie.TypedText
	ExactTypedBytes   = exacttrie.TypedBytes
)

// CompileExactIndexPlan compiles indexes (supporting top-level and arbitrarily
// nested RFC 6901 pointers with ~0/~1 escapes, up to 64 unique leaf paths)
// into a static flat prefix trie and shared-prefix canonical-term DAG.
func CompileExactIndexPlan(indexes []*store.ExactIndex) (*ExactIndexPlan, error) {
	specs := make([][]string, len(indexes))
	for i, exact := range indexes {
		if exact == nil || exact.N == 0 || int(exact.N) > store.MaxIndexColumns {
			return nil, ErrExactPlanInvalidSpec
		}
		specs[i] = exact.Specs[:exact.N]
	}
	return exacttrie.Compile(specs)
}

func mapExactTrieErr(err error) error {
	if errors.Is(err, exacttrie.ErrTermTooLarge) {
		return fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
	}
	return err
}
