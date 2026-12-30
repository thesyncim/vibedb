package storeio

import "github.com/thesyncim/vibecodec/primaryleaf"

// UnifiedTokenSpan names one exact canonical JSON scalar spelling in a
// unified-leaf row. Spans are ordered, non-overlapping byte ranges. The bytes
// between them form the row's structural template; the spans themselves are
// encoded as typed, dictionary, or literal tokens.
type UnifiedTokenSpan = primaryleaf.UnifiedTokenSpan

// unifiedDictionaryCandidate is the unified leaf planner's transient
// dictionary census record.
type unifiedDictionaryCandidate = primaryleaf.DictionaryCandidate

func unifiedTokenUvarintLen(value uint32) int {
	return primaryleaf.TokenUvarintLen(value)
}
