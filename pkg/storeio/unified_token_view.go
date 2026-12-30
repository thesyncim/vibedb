package storeio

import (
	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibejson"
)

// UnifiedRowTokenKind classifies one decoded hole token.
type UnifiedRowTokenKind = primaryleaf.UnifiedRowTokenKind

const (
	UnifiedRowTokenLiteral = primaryleaf.UnifiedRowTokenLiteral
	UnifiedRowTokenTrue    = primaryleaf.UnifiedRowTokenTrue
	UnifiedRowTokenFalse   = primaryleaf.UnifiedRowTokenFalse
	UnifiedRowTokenNull    = primaryleaf.UnifiedRowTokenNull
	UnifiedRowTokenInt     = primaryleaf.UnifiedRowTokenInt
)

// Hole resolution results below the valid ordinals. Resolution is per
// (template, path), cached by the caller, and amortized over the leaf's rows.
const (
	// UnifiedHoleAbsent: the path names no value in this template's shape.
	// Every row of the template shares the shape, so the field is absent from
	// every one of its rows — no per-row work is ever needed.
	UnifiedHoleAbsent = primaryleaf.UnifiedHoleAbsent
	// UnifiedHoleContainer: the path resolves to a non-empty object or array,
	// which spans multiple holes and skeleton segments. Consumers take the
	// render path for these rows.
	UnifiedHoleContainer = primaryleaf.UnifiedHoleContainer
)

// UnifiedHoleResolver resolves a fixed field path against unified-leaf
// templates and against rendered canonical documents.
type UnifiedHoleResolver = primaryleaf.UnifiedHoleResolver

// resolveCompactTemplate applies the path-to-hole proof to a compact
// stripe template.
func resolveCompactTemplate(r *UnifiedHoleResolver, entry compactPrimaryTemplateView) int {
	return r.ResolveTemplate(entry.holes, entry.ends, entry.static)
}

// compactProjectionSubtreeHoles counts scalar holes in one tape subtree.
func compactProjectionSubtreeHoles(entries []vibejson.IndexEntry, i int) (int, bool) {
	return primaryleaf.SubtreeHoles(entries, i)
}

// readUint32 decodes a little-endian uint32 from b.
func readUint32(b []byte) uint32 {
	return primaryleaf.ReadUint32(b)
}

// UnifiedTokenSpan names one exact canonical JSON scalar spelling in a
// unified-leaf row. Spans are ordered, non-overlapping byte ranges. The bytes
// between them form the row's structural template; the spans themselves are
// encoded as typed, dictionary, or literal tokens.
type UnifiedTokenSpan = primaryleaf.UnifiedTokenSpan

// unifiedDictionaryCandidate is the unified leaf planner's transient
// dictionary census record.
type unifiedDictionaryCandidate = primaryleaf.DictionaryCandidate
