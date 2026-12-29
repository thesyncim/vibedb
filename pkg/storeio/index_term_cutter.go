package storeio

import "github.com/thesyncim/vibetin/termleaf"

const (
	// IndexTermLeafCutThreshold is the rule-1 probability numerator over a
	// 2^16 window: a term starts a new run iff routeHash & 0xFFFF falls under it.
	IndexTermLeafCutThreshold = termleaf.CutThreshold

	// IndexTermLeafStripeTiles is the fixed absolute tile width of one giant
	// term stripe.
	IndexTermLeafStripeTiles = termleaf.StripeTiles

	indexTermLeafAlignPad = 8
)

// IndexTermLeafCutBudget is the byte budget one emitted leaf must fit.
func IndexTermLeafCutBudget(maxPageSize uint32) int {
	return termleaf.CutBudget(maxPageSize)
}

// IndexTermLeafPackCutBudget is the leaf budget that still fits one
// uncompressed singleton exact pack.
func IndexTermLeafPackCutBudget(maxPageSize uint32) int {
	budget := IndexTermLeafCutBudget(maxPageSize)
	packLeaf := PrimaryExactPackMaxPayloadBytes - PrimaryExactPackHeaderBytes - PrimaryExactPackMemberBytes
	if budget > packLeaf {
		budget = packLeaf
	}
	return budget
}

// IndexTermLeafRunCut reports whether routeHash starts a new run.
func IndexTermLeafRunCut(routeHash uint64) bool {
	return termleaf.RunCut(routeHash)
}

// CatalogRunCut checks the persisted boundary under the policy used when the
// catalog was written.
func CatalogRunCut(hash uint64, legacy bool) bool {
	return termleaf.CatalogRunCut(hash, legacy)
}

// IndexTermLeafStripe is the rule-2 stripe ordinal owning a posting tile.
func IndexTermLeafStripe(tileID uint32) uint32 {
	return termleaf.Stripe(tileID)
}

// IndexTermLeafEstimateChunk0TermBytes estimates a chunk-0 term's encoded bytes.
func IndexTermLeafEstimateChunk0TermBytes(keyLen, postings int) int {
	return termleaf.EstimateChunk0TermBytes(keyLen, postings)
}

// IndexTermLeafGiant reports whether a term alone exceeds budget.
func IndexTermLeafGiant(termEstimate, budget int) bool {
	return termleaf.IsGiant(termEstimate, budget)
}

func indexTermLeafEqualitySlots(terms int) int {
	slots := 2
	for terms*4 > slots*3 {
		slots <<= 1
	}
	return slots
}

func indexTermLeafEstimateLeafBytes(termCount, termBytes int) int {
	return indexTermLeafHeaderBytes + indexTermLeafAlignPad +
		2*indexTermLeafEqualitySlots(termCount) + termBytes
}

// CutIndexTermLeaves partitions a strictly ordered term sequence into leaves
// obeying budget.
func CutIndexTermLeaves(
	terms []IndexTermLeafTerm,
	budget int,
	emit func(leaf []IndexTermLeafTerm, piece bool) error,
) error {
	return wrapTermLeafWriteErr(termleaf.CutLeaves(terms, budget, emit))
}

// CutGiantIndexTerm emits one giant term as standalone piece leaves.
func CutGiantIndexTerm(
	term *IndexTermLeafTerm,
	budget int,
	emit func(leaf []IndexTermLeafTerm, piece bool) error,
) error {
	return wrapTermLeafWriteErr(termleaf.CutGiantTerm(term, budget, emit))
}
