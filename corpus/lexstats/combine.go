package lexstats

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

const overlayClosedBit int64 = 1 << 62

// BaseTermStats describes one term and its base document frequency in a
// base corpus prior to applying a DeltaStack.
type BaseTermStats struct {
	// TermID is the optional base term identifier (honored when
	// BaseCorpusStats.PreserveBaseTermIDs is true, including for DF == 0
	// entries so retired base TermIDs are never recycled to new delta terms).
	TermID uint32
	// Term is the non-empty valid UTF-8 term string.
	Term string
	// DF is the exact base document frequency for Term (<= BaseCorpusStats.DocCount).
	// Entries with DF == 0 represent retired/empty base vocabulary entries.
	DF uint64
}

// BaseCorpusStats supplies exact base-segment statistics and optional base
// document metadata hooks for zero-double-count reconciliation against a
// *delta.DeltaStack.
type BaseCorpusStats struct {
	// BaseGen is the base corpus generation (must match stack.BaseGen() when
	// stack is non-empty, or when an empty stack specifies a non-zero BaseGen).
	BaseGen uint64
	// DocCount is the total number of live documents in the base corpus.
	// Base ordinals must lie in [0, DocCount).
	DocCount uint64
	// TotalDocLen is the sum of document token lengths across all base documents.
	TotalDocLen uint64
	// Terms lists the base corpus vocabulary and document frequencies.
	Terms []BaseTermStats

	// DocLens optionally provides dense per-base-ordinal document lengths
	// indexed by baseOrd in [0, DocCount). If DocLenFn is also non-nil,
	// DocLenFn takes precedence.
	DocLens []uint32
	// DocLenFn optionally returns the token length of base document baseOrd
	// (where baseOrd < DocCount). Required whenever any base document is
	// shadowed and DocLens does not cover it.
	DocLenFn func(baseOrd uint32) (docLen uint32, ok bool)

	// ResolveExternalID optionally resolves a 64-bit ExternalID (the shared
	// DeltaDoc.ExternalID / TombstonedExternalID key space) to its base ordinal.
	//
	// When provided, reconciliation forms the exact deduplicated union of
	// shadowed base ordinals across ShadowBaseOrdinal, TombstonedExternalID, and
	// delta document ExternalIDs — guaranteeing zero double-counting even if a
	// base document is shadowed by ordinal in one delta and by ExternalID in
	// another.
	//
	// When nil and DocCount > 0, reconciliation requires that every base-document
	// update carries an explicit ShadowBaseOrdinal and fails closed with
	// ErrInvalidStats if any delta segment contains TombstonedExternalID entries.
	ResolveExternalID func(extID uint64) (baseOrd uint32, ok bool)

	// BaseDocTermsFn optionally enumerates the terms present in base document
	// baseOrd (invoking fn(term) for each term; duplicate emissions within one
	// document are deduplicated automatically).
	//
	// When non-nil, shadowed base term DFs are computed directly from the
	// deduplicated shadowed base ordinal set — exact across arbitrary multi-delta
	// stacks even when VDELTA01 Section 5 is omitted or overlaps across handles.
	//
	// When nil, reconciliation uses VDELTA01 Section 5 (via DeltaStack.TermDFDelta)
	// ONLY when at most one delta segment shadows base documents AND that segment
	// carries Section 5 entries (whenever base vocabulary is non-empty). Multi-
	// segment base shadowing or omitted Section 5 fails closed with ErrInvalidStats.
	BaseDocTermsFn func(baseOrd uint32, fn func(term string) bool)

	// PreserveBaseTermIDs preserves each base BaseTermStats.TermID (including
	// entries with DF == 0 so retired IDs are never recycled) and assigns new
	// delta-only terms sequential IDs starting at max(base TermID)+1 in
	// lexicographic order. When false (default), all surviving terms receive
	// canonical dense TermIDs [0..VocabSize) in lexicographic order for O(1)
	// DF/IDF lookup.
	PreserveBaseTermIDs bool
}

// OverlayOptions supplies base document length, external-ID resolution, and
// optional base term enumeration hooks when constructing an O(|touched|)
// StatsOverlay over a pure base *StatsFile and *delta.DeltaStack.
type OverlayOptions struct {
	// DocLens optionally provides dense per-base-ordinal document lengths
	// indexed by baseOrd in [0, base.LiveDocCount()). If DocLenFn is also
	// non-nil, DocLenFn takes precedence.
	DocLens []uint32
	// DocLenFn optionally returns the token length of base document baseOrd
	// (where baseOrd < base.LiveDocCount()).
	DocLenFn func(baseOrd uint32) (docLen uint32, ok bool)
	// ResolveExternalID optionally maps a 64-bit ExternalID to its base ordinal.
	// Required if base.LiveDocCount() > 0 and any delta segment contains
	// TombstonedExternalID entries.
	ResolveExternalID func(extID uint64) (baseOrd uint32, ok bool)
	// BaseDocTermsFn optionally enumerates terms in base document baseOrd to
	// derive exact shadowed base term DFs directly from the deduplicated set.
	// Required when 2+ delta segments shadow base documents or when a shadowing
	// delta segment omits Section 5.
	BaseDocTermsFn func(baseOrd uint32, fn func(term string) bool)
}

const (
	reconcileTermDelta uint8 = 1 << iota
	reconcileTermSec5
)

type reconcileTermStat struct {
	shadowedBaseDF uint64
	deltaLiveDF    uint64
	flags          uint8
}

type deltaReconcileResult struct {
	deltaSeq             uint64
	shadowedBaseDocCount uint64
	shadowedBaseDocLen   uint64
	liveDeltaDocCount    uint64
	liveDeltaDocLen      uint64
	liveDocCount         uint64
	liveTotalDocLen      uint64
	termTable            bytemap.Table[uint32]
	termStats            []reconcileTermStat
	touchedTerms         [][]byte
}

func (r *deltaReconcileResult) termStatsFor(term string) (shadowedDF, deltaDF uint64) {
	if idx, ok := r.termTable.GetString(term); ok {
		st := r.termStats[idx]
		return st.shadowedBaseDF, st.deltaLiveDF
	}
	return 0, 0
}

func (r *deltaReconcileResult) shadowedDFBytes(term []byte) uint64 {
	if idx, ok := r.termTable.Get(term); ok {
		return r.termStats[idx].shadowedBaseDF
	}
	return 0
}

func (r *deltaReconcileResult) deltaDFBytes(term []byte) uint64 {
	if idx, ok := r.termTable.Get(term); ok {
		return r.termStats[idx].deltaLiveDF
	}
	return 0
}

func internReconcileTerm(tbl *bytemap.Table[uint32], stats *[]reconcileTermStat, term []byte) *reconcileTermStat {
	if idx, ok := tbl.Get(term); ok {
		return &(*stats)[idx]
	}
	idx := uint32(len(*stats))
	*stats = append(*stats, reconcileTermStat{})
	tbl.Put(term, idx)
	return &(*stats)[idx]
}

func internReconcileTermString(tbl *bytemap.Table[uint32], stats *[]reconcileTermStat, term string) *reconcileTermStat {
	if idx, ok := tbl.GetString(term); ok {
		return &(*stats)[idx]
	}
	idx := uint32(len(*stats))
	*stats = append(*stats, reconcileTermStat{})
	tbl.PutString(term, idx)
	return &(*stats)[idx]
}

type segExtract struct {
	shadowBaseOrds []uint32
	extTombIDs     []uint64
	docExtIDs      []uint64
	sec5Count      uint32
}

func computeDeltaReconciliation(
	baseGen uint64,
	baseDocCount uint64,
	baseTotalDocLen uint64,
	baseHasVocab bool,
	docLens []uint32,
	docLenFn func(baseOrd uint32) (uint32, bool),
	resolveExtID func(extID uint64) (uint32, bool),
	baseDocTermsFn func(baseOrd uint32, fn func(term string) bool),
	stack *delta.DeltaStack,
) (deltaReconcileResult, error) {
	if baseDocCount == 0 && baseTotalDocLen != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: non-zero base_total_doc_len %d with zero base_doc_count",
			ErrInvalidStats, baseTotalDocLen)
	}
	if stack == nil {
		return deltaReconcileResult{
			liveDocCount:    baseDocCount,
			liveTotalDocLen: baseTotalDocLen,
		}, nil
	}
	if stack.Closed() {
		return deltaReconcileResult{}, ErrClosed
	}
	if stack.Len() == 0 {
		// An empty DeltaStack created without WithExpectedBaseGen has BaseGen == 0.
		if stack.BaseGen() != 0 && stack.BaseGen() != baseGen {
			return deltaReconcileResult{}, fmt.Errorf("%w: stack base_gen %d != base %d",
				ErrBaseGenMismatch, stack.BaseGen(), baseGen)
		}
		return deltaReconcileResult{
			liveDocCount:    baseDocCount,
			liveTotalDocLen: baseTotalDocLen,
		}, nil
	}
	if stack.BaseGen() != baseGen {
		return deltaReconcileResult{}, fmt.Errorf("%w: stack base_gen %d != base %d",
			ErrBaseGenMismatch, stack.BaseGen(), baseGen)
	}

	var (
		maxDeltaSeq        uint64
		liveDeltaN         uint64
		liveDeltaDL        uint64
		totalExtTombstones uint64
		extracts           []segExtract
		termTable          bytemap.Table[uint32]
		termStats          []reconcileTermStat
	)

	// Extract all delta segment facts inside stack.WithFaultGuard without
	// invoking any caller-supplied callbacks while the stack is pinned (avoids
	// deadlock if a callback touches stack lifecycle). Verify stack remains open
	// at closure exit so a concurrent Close cannot return truncated scans.
	err := stack.WithFaultGuard(func() error {
		nSegs := stack.Len()
		if nSegs == 0 {
			return nil
		}
		extracts = make([]segExtract, nSegs)

		if sv, ok := stack.Segment(nSegs - 1); ok {
			maxDeltaSeq = sv.DeltaSeq()
		} else {
			return ErrClosed
		}
		liveDeltaN = stack.LiveDeltaDocCount()
		liveDeltaDL = stack.LiveTotalTokens()

		for di := 0; di < nSegs; di++ {
			sv, ok := stack.Segment(di)
			if !ok {
				return ErrClosed
			}
			var ex segExtract
			ex.sec5Count = sv.ShadowedTermDFCount()
			if sbCount := sv.ShadowedBaseCount(); sbCount > 0 {
				ex.shadowBaseOrds = make([]uint32, 0, int(sbCount))
				sv.ForEachShadowedBaseOrdinal(func(baseOrd uint32) bool {
					ex.shadowBaseOrds = append(ex.shadowBaseOrds, baseOrd)
					return true
				})
			}
			if etCount := sv.TombstonedExternalIDCount(); etCount > 0 {
				totalExtTombstones += uint64(etCount)
				if resolveExtID != nil {
					ex.extTombIDs = make([]uint64, 0, int(etCount))
					sv.ForEachTombstonedExternalID(func(extID uint64) bool {
						ex.extTombIDs = append(ex.extTombIDs, extID)
						return true
					})
				}
			}
			if resolveExtID != nil {
				if docCount := sv.DocCount(); docCount > 0 {
					ex.docExtIDs = make([]uint64, 0, int(docCount))
					for lo := uint32(0); lo < docCount; lo++ {
						d, dok := sv.Doc(lo)
						if !dok {
							return ErrClosed
						}
						ex.docExtIDs = append(ex.docExtIDs, d.ExternalID)
					}
				}
			}
			sv.ForEachTerm(func(term []byte, df uint32) bool {
				st := internReconcileTerm(&termTable, &termStats, term)
				st.flags |= reconcileTermDelta
				if nSegs == 1 && df > 0 {
					st.deltaLiveDF = uint64(df)
				}
				return true
			})
			if baseDocTermsFn == nil && ex.sec5Count > 0 {
				sv.ForEachShadowedTermDF(func(term []byte, df uint32) bool {
					if df > 0 {
						st := internReconcileTerm(&termTable, &termStats, term)
						st.flags |= reconcileTermSec5
						st.shadowedBaseDF += uint64(df)
					}
					return true
				})
			}
			extracts[di] = ex
		}

		// For multi-segment stacks, query TermDFDeltaBytes for exact live delta
		// DF (subtracting shadowed earlier-delta docs). Single-segment stacks
		// already captured exact deltaLiveDF and shadowedBaseDF above.
		if nSegs > 1 {
			termTable.Iterate(func(term []byte, idx uint32) bool {
				st := &termStats[idx]
				if st.flags&reconcileTermDelta != 0 {
					if added, _ := stack.TermDFDeltaBytes(term); added > 0 {
						st.deltaLiveDF = uint64(added)
					}
				}
				return true
			})
		}

		if stack.Closed() {
			return ErrClosed
		}
		return nil
	})
	if err != nil {
		return deltaReconcileResult{}, mapDeltaErr(err)
	}

	// B3: Fail closed when the stack carries ExternalID tombstones against a
	// non-empty base corpus and no ResolveExternalID hook was supplied.
	if baseDocCount > 0 && resolveExtID == nil && totalExtTombstones > 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: delta stack has %d external ID tombstone(s) against non-empty base corpus without ResolveExternalID",
			ErrInvalidStats, totalExtTombstones)
	}

	// Build exact deduplicated sorted slice of shadowed base ordinals and
	// per-segment base-shadowing flags outside stack.WithFaultGuard.
	var sortedShadowOrds []uint32
	segShadowsBase := make([]bool, len(extracts))
	segHasSec5 := make([]bool, len(extracts))
	shadowingSegCount := 0

	for di, ex := range extracts {
		checkExplicit := baseDocTermsFn == nil && baseHasVocab && resolveExtID != nil && (len(ex.extTombIDs) > 0 || len(ex.docExtIDs) > 0)
		if len(ex.shadowBaseOrds) > 0 {
			sortedShadowOrds = append(sortedShadowOrds, ex.shadowBaseOrds...)
			segShadowsBase[di] = true
		}
		if resolveExtID != nil {
			for _, extID := range ex.extTombIDs {
				if ord, ok := resolveExtID(extID); ok {
					if checkExplicit {
						if _, listed := slices.BinarySearch(ex.shadowBaseOrds, ord); !listed {
							return deltaReconcileResult{}, fmt.Errorf("%w: delta segment[%d] external ID tombstone %d resolves to base ordinal %d absent from ShadowBaseOrdinal without BaseDocTermsFn; supply BaseDocTermsFn or list ordinal in ShadowBaseOrdinal",
								ErrInvalidStats, di, extID, ord)
						}
					}
					sortedShadowOrds = append(sortedShadowOrds, ord)
					segShadowsBase[di] = true
				}
			}
			for _, extID := range ex.docExtIDs {
				if ord, ok := resolveExtID(extID); ok {
					if checkExplicit {
						if _, listed := slices.BinarySearch(ex.shadowBaseOrds, ord); !listed {
							return deltaReconcileResult{}, fmt.Errorf("%w: delta segment[%d] doc external ID %d resolves to base ordinal %d absent from ShadowBaseOrdinal without BaseDocTermsFn; supply BaseDocTermsFn or list ordinal in ShadowBaseOrdinal",
								ErrInvalidStats, di, extID, ord)
						}
					}
					sortedShadowOrds = append(sortedShadowOrds, ord)
					segShadowsBase[di] = true
				}
			}
		}
		segHasSec5[di] = ex.sec5Count > 0
		if segShadowsBase[di] || segHasSec5[di] {
			shadowingSegCount++
		}
	}

	slices.Sort(sortedShadowOrds)
	sortedShadowOrds = slices.Compact(sortedShadowOrds)

	// B1 & B2: When BaseDocTermsFn is nil, Section 5 is only provably exact and
	// overlap-free when at most one delta segment shadows base documents AND
	// every shadowing segment populated Section 5 (when base has vocabulary).
	if baseDocTermsFn == nil {
		if shadowingSegCount >= 2 {
			return deltaReconcileResult{}, fmt.Errorf("%w: %d delta segments shadow base documents without BaseDocTermsFn (cross-segment Section 5 counts may overlap); supply BaseDocTermsFn",
				ErrInvalidStats, shadowingSegCount)
		}
		for di := range extracts {
			if baseHasVocab && segShadowsBase[di] && !segHasSec5[di] {
				return deltaReconcileResult{}, fmt.Errorf("%w: delta segment[%d] shadows base documents without Section 5 shadowed term-DF adjustments; supply BaseDocTermsFn or populate Section 5",
					ErrInvalidStats, di)
			}
			if segHasSec5[di] && !segShadowsBase[di] {
				return deltaReconcileResult{}, fmt.Errorf("%w: %w: delta segment[%d] has Section 5 shadowed term-DF adjustments without shadowing any base document",
					ErrInvalidStats, ErrCorruptStats, di)
			}
		}
	}

	shadowedBaseCount := uint64(len(sortedShadowOrds))
	if shadowedBaseCount > baseDocCount {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base doc count %d exceeds base_doc_count %d",
			ErrInvalidStats, ErrCorruptStats, shadowedBaseCount, baseDocCount)
	}

	// Compute exact shadowed base document lengths and (when BaseDocTermsFn is
	// provided) exact shadowed base term DFs over the deduplicated shadowed set.
	var shadowedBaseDocLen uint64
	if shadowedBaseCount > 0 {
		var docTermSeen bytemap.Set

		for _, ord := range sortedShadowOrds {
			dl, ok, lookupErr := lookupBaseDocLen(ord, baseDocCount, baseTotalDocLen, docLens, docLenFn)
			if lookupErr != nil {
				return deltaReconcileResult{}, lookupErr
			}
			if !ok {
				return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base ordinal %d out of range or missing from base document length table (base_doc_count=%d)",
					ErrInvalidStats, ErrCorruptStats, ord, baseDocCount)
			}
			nextLen, carry := bits.Add64(shadowedBaseDocLen, uint64(dl), 0)
			if carry != 0 {
				return deltaReconcileResult{}, fmt.Errorf("%w: shadowed base doc length overflows uint64", ErrTooLarge)
			}
			shadowedBaseDocLen = nextLen

			if baseDocTermsFn != nil {
				docTermSeen.Reset()
				var termErr error
				baseDocTermsFn(ord, func(term string) bool {
					if term == "" || !utf8.ValidString(term) {
						termErr = fmt.Errorf("%w: base doc %d yielded empty or invalid UTF-8 term", ErrInvalidStats, ord)
						return false
					}
					if docTermSeen.AddString(term) {
						internReconcileTermString(&termTable, &termStats, term).shadowedBaseDF++
					}
					return true
				})
				if termErr != nil {
					return deltaReconcileResult{}, termErr
				}
			}
		}
	}

	if shadowedBaseDocLen > baseTotalDocLen {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base total doc len %d exceeds base_total_doc_len %d",
			ErrInvalidStats, ErrCorruptStats, shadowedBaseDocLen, baseTotalDocLen)
	}

	var dfErr error
	touched := make([][]byte, 0, len(termStats))
	termTable.Iterate(func(term []byte, idx uint32) bool {
		st := termStats[idx]
		if st.shadowedBaseDF > shadowedBaseCount {
			dfErr = fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds shadowed base doc count %d",
				ErrInvalidStats, ErrCorruptStats, st.shadowedBaseDF, term, shadowedBaseCount)
			return false
		}
		if st.shadowedBaseDF > 0 || st.deltaLiveDF > 0 {
			touched = append(touched, term)
		}
		return true
	})
	if dfErr != nil {
		return deltaReconcileResult{}, dfErr
	}

	survivingBaseDocs := baseDocCount - shadowedBaseCount
	liveDocCount, carry := bits.Add64(survivingBaseDocs, liveDeltaN, 0)
	if carry != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: live document count overflows uint64", ErrTooLarge)
	}

	survivingBaseTokens := baseTotalDocLen - shadowedBaseDocLen
	liveTotalDocLen, carry := bits.Add64(survivingBaseTokens, liveDeltaDL, 0)
	if carry != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: live total document length overflows uint64", ErrTooLarge)
	}
	if liveDocCount == 0 && liveTotalDocLen != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: non-zero live_total_doc_len %d with zero live_doc_count",
			ErrInvalidStats, ErrCorruptStats, liveTotalDocLen)
	}

	slices.SortFunc(touched, bytes.Compare)

	return deltaReconcileResult{
		deltaSeq:             maxDeltaSeq,
		shadowedBaseDocCount: shadowedBaseCount,
		shadowedBaseDocLen:   shadowedBaseDocLen,
		liveDeltaDocCount:    liveDeltaN,
		liveDeltaDocLen:      liveDeltaDL,
		liveDocCount:         liveDocCount,
		liveTotalDocLen:      liveTotalDocLen,
		termTable:            termTable,
		termStats:            termStats,
		touchedTerms:         touched,
	}, nil
}

func lookupBaseDocLen(
	ord uint32,
	baseDocCount uint64,
	baseTotalDocLen uint64,
	docLens []uint32,
	docLenFn func(baseOrd uint32) (uint32, bool),
) (uint32, bool, error) {
	if uint64(ord) >= baseDocCount {
		return 0, false, nil
	}
	if docLenFn != nil {
		dl, ok := docLenFn(ord)
		return dl, ok, nil
	}
	if len(docLens) > 0 {
		if uint64(ord) >= uint64(len(docLens)) {
			return 0, false, nil
		}
		return docLens[ord], true, nil
	}
	if baseTotalDocLen == 0 {
		return 0, true, nil
	}
	return 0, false, fmt.Errorf("%w: shadowed base ordinal %d requires DocLens or DocLenFn when base_total_doc_len > 0",
		ErrInvalidStats, ord)
}

func mapDeltaErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrFault) || errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrCorruptStats) || errors.Is(err, ErrInvalidStats) {
		return err
	}
	switch {
	case errors.Is(err, delta.ErrFault):
		return fmt.Errorf("%w: %w", ErrFault, err)
	case errors.Is(err, delta.ErrClosed):
		return fmt.Errorf("%w: %w", ErrClosed, err)
	case errors.Is(err, delta.ErrCorruptDelta):
		return fmt.Errorf("%w: %w", ErrCorruptStats, err)
	case errors.Is(err, delta.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	default:
		return err
	}
}

// Reconcile computes exact, zero-double-count global corpus lexical statistics
// across base and stack, returning a populated *Builder ready to materialize
// into an in-memory *StatsFile (Build) or persist atomically to disk (WriteFile).
//
// Guarantees:
//   - LiveDocCount = BaseDocCount - |S_base| + LiveDeltaDocCount (underflow/overflow guarded)
//   - LiveTotalDocLen = BaseTotalDocLen - sum_{ord in S_base} len(ord) + LiveDeltaTokens
//   - Exact per-term DF(t) = BaseDF(t) - ShadowedBaseDF(t) + DeltaLiveDF(t)
//   - Zero double-counting for base docs shadowed across multiple deltas or
//     earlier delta docs overwritten/tombstoned by newer deltas.
//   - Terms whose combined DF reaches 0 are omitted so VocabSize matches a
//     freshly compacted single-segment corpus exactly.
func Reconcile(base BaseCorpusStats, stack *delta.DeltaStack) (*Builder, error) {
	if base.DocCount == 0 && base.TotalDocLen != 0 {
		return nil, fmt.Errorf("%w: non-zero base_total_doc_len %d with zero base_doc_count",
			ErrInvalidStats, base.TotalDocLen)
	}

	// Validate ALL base terms up front (including DF == 0 entries so duplicate
	// terms are always caught and PreserveBaseTermIDs reserves retired IDs).
	type baseTermEntry struct {
		df     uint64
		termID uint32
	}
	var baseTerms bytemap.Table[uint32]
	var baseEntries []baseTermEntry
	var seenBaseIDs []uint32
	if len(base.Terms) > 0 {
		baseTerms.Reserve(len(base.Terms))
		baseEntries = make([]baseTermEntry, 0, len(base.Terms))
		if base.PreserveBaseTermIDs {
			seenBaseIDs = make([]uint32, len(base.Terms))
		}
	}
	var (
		maxBaseID uint32
		hasBaseID bool
	)
	for i, bt := range base.Terms {
		if bt.Term == "" || !utf8.ValidString(bt.Term) {
			return nil, fmt.Errorf("%w: base term[%d] must be non-empty valid UTF-8", ErrInvalidStats, i)
		}
		if bt.DF > base.DocCount {
			return nil, fmt.Errorf("%w: base term %q df %d exceeds base_doc_count %d",
				ErrInvalidStats, bt.Term, bt.DF, base.DocCount)
		}
		if baseTerms.HasString(bt.Term) {
			return nil, fmt.Errorf("%w: duplicate base term %q", ErrInvalidStats, bt.Term)
		}
		if base.PreserveBaseTermIDs {
			seenBaseIDs[i] = bt.TermID
			if !hasBaseID || bt.TermID > maxBaseID {
				maxBaseID = bt.TermID
				hasBaseID = true
			}
		}
		baseTerms.PutString(bt.Term, uint32(len(baseEntries)))
		baseEntries = append(baseEntries, baseTermEntry{df: bt.DF, termID: bt.TermID})
	}
	if base.PreserveBaseTermIDs && len(seenBaseIDs) > 1 {
		slices.Sort(seenBaseIDs)
		for i := 1; i < len(seenBaseIDs); i++ {
			if seenBaseIDs[i] == seenBaseIDs[i-1] {
				return nil, fmt.Errorf("%w: duplicate base term_id %d", ErrInvalidStats, seenBaseIDs[i])
			}
		}
	}

	rec, err := computeDeltaReconciliation(
		base.BaseGen,
		base.DocCount,
		base.TotalDocLen,
		func() bool {
			for i := range baseEntries {
				if baseEntries[i].df > 0 {
					return true
				}
			}
			return false
		}(),
		base.DocLens,
		base.DocLenFn,
		base.ResolveExternalID,
		base.BaseDocTermsFn,
		stack,
	)
	if err != nil {
		return nil, err
	}

	b, err := NewBuilder(BuilderConfig{
		BaseGen:              base.BaseGen,
		DeltaSeq:             rec.deltaSeq,
		LiveDocCount:         rec.liveDocCount,
		LiveTotalDocLen:      rec.liveTotalDocLen,
		BaseDocCount:         base.DocCount,
		ShadowedBaseDocCount: rec.shadowedBaseDocCount,
		LiveDeltaDocCount:    rec.liveDeltaDocCount,
	})
	if err != nil {
		return nil, err
	}

	// Build exact disjoint union of live base terms and delta-touched terms.
	sortedTerms := make([]string, 0, len(baseEntries)+len(rec.touchedTerms))
	for i := range base.Terms {
		if base.Terms[i].DF > 0 {
			sortedTerms = append(sortedTerms, base.Terms[i].Term)
		}
	}
	for _, tb := range rec.touchedTerms {
		if idx, ok := baseTerms.Get(tb); ok && baseEntries[idx].df > 0 {
			continue
		}
		sortedTerms = append(sortedTerms, string(tb))
	}
	slices.Sort(sortedTerms)
	b.Reserve(len(sortedTerms))

	var nextNewID uint64
	if base.PreserveBaseTermIDs && hasBaseID {
		nextNewID = uint64(maxBaseID) + 1
	}

	for _, t := range sortedTerms {
		var bDF uint64
		baseIdx, existed := baseTerms.GetString(t)
		if existed {
			bDF = baseEntries[baseIdx].df
		}
		sDF, dDF := rec.termStatsFor(t)
		if sDF > bDF {
			return nil, fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds base df %d",
				ErrInvalidStats, ErrCorruptStats, sDF, t, bDF)
		}
		liveDF, carry := bits.Add64(bDF-sDF, dDF, 0)
		if carry != 0 {
			return nil, fmt.Errorf("%w: live df for term %q overflows uint64", ErrTooLarge, t)
		}
		if liveDF > rec.liveDocCount {
			return nil, fmt.Errorf("%w: %w: live df %d for term %q exceeds live_doc_count %d",
				ErrInvalidStats, ErrCorruptStats, liveDF, t, rec.liveDocCount)
		}
		if liveDF == 0 {
			continue
		}
		if base.PreserveBaseTermIDs {
			var id uint32
			if existed {
				id = baseEntries[baseIdx].termID
			} else {
				if nextNewID > math.MaxUint32 {
					return nil, fmt.Errorf("%w: assigned term_id overflows uint32", ErrTooLarge)
				}
				id = uint32(nextNewID)
				nextNewID++
			}
			if err := b.AddTermWithID(id, t, liveDF); err != nil {
				return nil, err
			}
		} else {
			if err := b.AddTerm(t, liveDF); err != nil {
				return nil, err
			}
		}
	}

	return b, nil
}

// BuildCombined reconciles base and stack into a validated, immutable in-memory
// *StatsFile with canonical dense TermIDs (or preserved base TermIDs).
func BuildCombined(base BaseCorpusStats, stack *delta.DeltaStack) (*StatsFile, error) {
	b, err := Reconcile(base, stack)
	if err != nil {
		return nil, err
	}
	return b.Build()
}

type overlayIDEntry struct {
	termID uint32
	df     uint64
}

type overlayTermEntry struct {
	off    uint32
	length uint32
	termID uint32
	df     uint64
}

// StatsOverlay is an immutable, concurrency-safe O(|touched|) lexical statistics
// snapshot layered over a pure base *StatsFile and a *delta.DeltaStack.
//
// Unlike Reconcile/BuildCombined (which materialize the full post-delta
// vocabulary), NewOverlay stores ONLY terms whose DF changed (including base
// terms whose live DF dropped to 0) plus brand-new delta terms, while keeping
// all existing base TermIDs intact. Every hot query method (DF, IDF, BM25Score,
// BM25ScoreBatch, DFByTerm, IDFByTerm, BM25ScoreByTerm, LookupTermID,
// LiveDocCount, AvgDocLen, CheckOpen, DFChecked, DFByTermChecked) runs with
// 0 allocs/op and MemStats.Mallocs == 0.
//
// Ownership and closed-base behavior:
//   - StatsOverlay borrows base and does NOT close base on Close().
//   - Callers must keep base open for the lifetime of StatsOverlay. If base is
//     closed early, Closed() becomes true, CheckOpen()/DFChecked()/WithFaultGuard
//     return ErrClosed, and non-error hot accessors uniformly return 0 / false.
type StatsOverlay struct {
	closeMu  sync.Mutex
	pinState atomic.Int64
	drainCh  chan struct{}
	closed   bool

	base                 *StatsFile
	baseGen              uint64
	deltaSeq             uint64
	baseDocCount         uint64
	shadowedBaseDocCount uint64
	liveDeltaDocCount    uint64
	liveDocCount         uint64
	liveTotalDocLen      uint64
	avgDocLen            float64
	vocabSize            uint64

	overrideByID     []overlayIDEntry   // sorted strictly ascending by termID
	overrideByTerm   []overlayTermEntry // sorted strictly lexicographically by term
	overrideTermBlob []byte
}

// NewOverlay builds an immutable O(|touched|) StatsOverlay over an open, pure
// base *StatsFile (IsPureBase() == true) and a *delta.DeltaStack.
//
// Rejects already-reconciled StatsFiles (DeltaSeq != 0, ShadowedBaseDocCount != 0,
// or LiveDeltaDocCount != 0) with ErrInvalidStats so deltas can never be applied
// twice or against a shifted ordinal space.
//
// If base has VocabSize > 0, base must include Section 1 (HasTermDict == true)
// because VDELTA01 indexes UTF-8 term strings. Brand-new delta terms not present
// in base are assigned deterministic sequential TermIDs starting after base's
// maximum TermID in lexicographic order.
func NewOverlay(base *StatsFile, stack *delta.DeltaStack, opts OverlayOptions) (*StatsOverlay, error) {
	if base == nil {
		return nil, fmt.Errorf("%w: nil base StatsFile", ErrInvalidConfig)
	}
	if base.Closed() {
		return nil, ErrClosed
	}
	// B5: Reject non-pure / already-reconciled StatsFile as overlay base.
	if !base.IsPureBase() {
		return nil, fmt.Errorf("%w: NewOverlay requires a pure base StatsFile (DeltaSeq==0, ShadowedBaseDocCount==0, LiveDeltaDocCount==0), got delta_seq=%d shadowed_base=%d live_delta=%d",
			ErrInvalidStats, base.DeltaSeq(), base.Header().ShadowedBaseDocCount, base.Header().LiveDeltaDocCount)
	}
	if base.VocabSize() > 0 && !base.HasTermDict() {
		return nil, fmt.Errorf("%w: base StatsFile with vocab_size %d requires term dictionary for delta overlay",
			ErrInvalidStats, base.VocabSize())
	}

	rec, err := computeDeltaReconciliation(
		base.BaseGen(),
		base.LiveDocCount(),
		base.LiveTotalDocLen(),
		base.VocabSize() > 0,
		opts.DocLens,
		opts.DocLenFn,
		opts.ResolveExternalID,
		opts.BaseDocTermsFn,
		stack,
	)
	if err != nil {
		return nil, err
	}

	var (
		nextTermID uint64
		vocab      = base.VocabSize()
		byID       []overlayIDEntry
		byTerm     []overlayTermEntry
		termBlob   []byte
	)

	// Use pinned internal base accessors inside base.WithFaultGuard so a
	// concurrent base.Close() cannot cause nested re-pins to return empty/0
	// results mid-build; verify base remains open before exiting.
	if err := base.WithFaultGuard(func() error {
		if base.VocabSize() > 0 {
			maxID, _, ok := base.termStatAtPinned(uint32(base.VocabSize() - 1))
			if !ok {
				return ErrCorruptStats
			}
			nextTermID = uint64(maxID) + 1
		}

		// touchedTerms is already sorted lexicographically, guaranteeing
		// deterministic TermID assignment for brand-new delta-only terms.
		var totalTermBytes uint64
		for _, term := range rec.touchedTerms {
			baseID, _, inBase := base.lookupTermPinnedBytes(term)
			var baseDF uint64
			if inBase {
				baseDF = base.dfPinned(baseID)
			}
			sDF := rec.shadowedDFBytes(term)
			if sDF > baseDF {
				return fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds base df %d",
					ErrInvalidStats, ErrCorruptStats, sDF, term, baseDF)
			}
			dDF := rec.deltaDFBytes(term)
			liveDF, carry := bits.Add64(baseDF-sDF, dDF, 0)
			if carry != 0 {
				return fmt.Errorf("%w: live df for term %q overflows uint64", ErrTooLarge, term)
			}
			if liveDF > rec.liveDocCount {
				return fmt.Errorf("%w: %w: live df %d for term %q exceeds live_doc_count %d",
					ErrInvalidStats, ErrCorruptStats, liveDF, term, rec.liveDocCount)
			}

			if !inBase {
				if liveDF == 0 {
					continue
				}
				if nextTermID > math.MaxUint32 {
					return fmt.Errorf("%w: overlay term_id overflows uint32", ErrTooLarge)
				}
				assignedID := uint32(nextTermID)
				nextTermID++
				vocab++
				if vocab > math.MaxUint32 {
					return fmt.Errorf("%w: combined vocab_size exceeds uint32", ErrTooLarge)
				}
				nextBytes, bCarry := bits.Add64(totalTermBytes, uint64(len(term)), 0)
				if bCarry != 0 || nextBytes > math.MaxUint32 || nextBytes > uint64(math.MaxInt) {
					return fmt.Errorf("%w: overlay term blob exceeds platform limit", ErrTooLarge)
				}
				byID = append(byID, overlayIDEntry{termID: assignedID, df: liveDF})
				byTerm = append(byTerm, overlayTermEntry{
					off:    uint32(totalTermBytes),
					length: uint32(len(term)),
					termID: assignedID,
					df:     liveDF,
				})
				termBlob = append(termBlob, term...)
				totalTermBytes = nextBytes
				continue
			}

			// Existing base term.
			if liveDF == baseDF {
				continue
			}
			if liveDF == 0 {
				if vocab == 0 {
					return fmt.Errorf("%w: %w: vocab_size underflow", ErrInvalidStats, ErrCorruptStats)
				}
				vocab--
			}
			nextBytes, bCarry := bits.Add64(totalTermBytes, uint64(len(term)), 0)
			if bCarry != 0 || nextBytes > math.MaxUint32 || nextBytes > uint64(math.MaxInt) {
				return fmt.Errorf("%w: overlay term blob exceeds platform limit", ErrTooLarge)
			}
			byID = append(byID, overlayIDEntry{termID: baseID, df: liveDF})
			byTerm = append(byTerm, overlayTermEntry{
				off:    uint32(totalTermBytes),
				length: uint32(len(term)),
				termID: baseID,
				df:     liveDF,
			})
			termBlob = append(termBlob, term...)
			totalTermBytes = nextBytes
		}

		slices.SortFunc(byID, func(a, c overlayIDEntry) int {
			if a.termID < c.termID {
				return -1
			}
			if a.termID > c.termID {
				return 1
			}
			return 0
		})

		// B2 safety check: if base.MaxDF() > rec.liveDocCount, verify that NO
		// untouched base term retains df > liveDocCount (for example due to an
		// incomplete Section 5 table).
		if base.MaxDF() > rec.liveDocCount {
			var staleErr error
			base.forEachTermStatPinned(func(termID uint32, baseDF uint64) bool {
				if baseDF <= rec.liveDocCount {
					return true
				}
				// Must be present in byID (and byID already verified <= rec.liveDocCount).
				if _, hit := lookupOverlayIDSlice(byID, termID); !hit {
					staleErr = fmt.Errorf("%w: %w: untouched base term_id %d has df %d exceeding live_doc_count %d",
						ErrInvalidStats, ErrCorruptStats, termID, baseDF, rec.liveDocCount)
					return false
				}
				return true
			})
			if staleErr != nil {
				return staleErr
			}
		}

		if base.Closed() {
			return ErrClosed
		}
		return nil
	}); err != nil {
		return nil, err
	}

	return &StatsOverlay{
		drainCh:              make(chan struct{}),
		base:                 base,
		baseGen:              base.BaseGen(),
		deltaSeq:             rec.deltaSeq,
		baseDocCount:         base.LiveDocCount(),
		shadowedBaseDocCount: rec.shadowedBaseDocCount,
		liveDeltaDocCount:    rec.liveDeltaDocCount,
		liveDocCount:         rec.liveDocCount,
		liveTotalDocLen:      rec.liveTotalDocLen,
		avgDocLen:            AvgDocLenFrom(rec.liveTotalDocLen, rec.liveDocCount),
		vocabSize:            vocab,
		overrideByID:         byID,
		overrideByTerm:       byTerm,
		overrideTermBlob:     termBlob,
	}, nil
}

func lookupOverlayIDSlice(entries []overlayIDEntry, termID uint32) (uint64, bool) {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if entries[mid].termID < termID {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(entries) && entries[lo].termID == termID {
		return entries[lo].df, true
	}
	return 0, false
}

func (o *StatsOverlay) pin() bool {
	if o == nil || o.drainCh == nil {
		return false
	}
	for {
		cur := o.pinState.Load()
		if cur&overlayClosedBit != 0 {
			return false
		}
		if o.pinState.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (o *StatsOverlay) unpin() {
	if o == nil || o.drainCh == nil {
		return
	}
	for {
		cur := o.pinState.Load()
		if cur&^overlayClosedBit == 0 {
			panic("lexstats: unbalanced StatsOverlay.unpin")
		}
		next := cur - 1
		if o.pinState.CompareAndSwap(cur, next) {
			if next == overlayClosedBit && o.drainCh != nil {
				close(o.drainCh)
			}
			return
		}
	}
}

// Close marks o closed and waits for all in-flight pinned readers to finish.
// Does NOT close the borrowed base *StatsFile. Close is idempotent and
// concurrency-safe.
func (o *StatsOverlay) Close() error {
	if o == nil {
		return nil
	}
	o.closeMu.Lock()
	if o.closed {
		o.closeMu.Unlock()
		return nil
	}
	var waitDrain bool
	for {
		cur := o.pinState.Load()
		if cur&overlayClosedBit != 0 {
			waitDrain = (cur &^ overlayClosedBit) != 0
			break
		}
		if o.pinState.CompareAndSwap(cur, cur|overlayClosedBit) {
			waitDrain = cur != 0
			if !waitDrain && o.drainCh != nil {
				close(o.drainCh)
			}
			break
		}
	}
	o.closeMu.Unlock()

	if waitDrain && o.drainCh != nil {
		<-o.drainCh
	}

	o.closeMu.Lock()
	o.closed = true
	o.closeMu.Unlock()
	return nil
}

// Closed reports whether o is nil, zero-value, closed, or its borrowed base
// *StatsFile has been closed. Zero allocations.
func (o *StatsOverlay) Closed() bool {
	if o == nil || o.drainCh == nil || (o.pinState.Load()&overlayClosedBit) != 0 {
		return true
	}
	return o.base != nil && o.base.Closed()
}

// CheckOpen returns ErrClosed if o or its borrowed base *StatsFile is closed,
// or nil otherwise. Zero allocations.
func (o *StatsOverlay) CheckOpen() error {
	if o.Closed() {
		return ErrClosed
	}
	return nil
}

// WithFaultGuard pins o and wraps fn in base.WithFaultGuard (when base != nil)
// so OS memory faults reading the underlying mmap base recover cleanly as
// ErrFault. Callers must not invoke Close synchronously inside fn.
func (o *StatsOverlay) WithFaultGuard(fn func() error) error {
	if !o.pin() {
		return ErrClosed
	}
	defer o.unpin()
	if fn == nil {
		if o.base != nil && o.base.Closed() {
			return ErrClosed
		}
		return nil
	}
	if o.base != nil {
		return o.base.WithFaultGuard(fn)
	}
	return fn()
}

// BaseGen returns the base corpus generation. Zero allocations.
func (o *StatsOverlay) BaseGen() uint64 {
	if o == nil {
		return 0
	}
	return o.baseGen
}

// DeltaSeq returns the highest applied delta sequence number. Zero allocations.
func (o *StatsOverlay) DeltaSeq() uint64 {
	if o == nil {
		return 0
	}
	return o.deltaSeq
}

// BaseDocCount returns the base document count prior to shadowing. Zero allocations.
func (o *StatsOverlay) BaseDocCount() uint64 {
	if o == nil {
		return 0
	}
	return o.baseDocCount
}

// ShadowedBaseDocCount returns the exact disjoint shadowed base doc count. Zero allocations.
func (o *StatsOverlay) ShadowedBaseDocCount() uint64 {
	if o == nil {
		return 0
	}
	return o.shadowedBaseDocCount
}

// LiveDeltaDocCount returns the exact live delta document count. Zero allocations.
func (o *StatsOverlay) LiveDeltaDocCount() uint64 {
	if o == nil {
		return 0
	}
	return o.liveDeltaDocCount
}

// LiveDocCount returns the exact combined live document count N. Zero allocations.
func (o *StatsOverlay) LiveDocCount() uint64 {
	if o == nil {
		return 0
	}
	return o.liveDocCount
}

// LiveTotalDocLen returns the exact combined total document length. Zero allocations.
func (o *StatsOverlay) LiveTotalDocLen() uint64 {
	if o == nil {
		return 0
	}
	return o.liveTotalDocLen
}

// AvgDocLen returns the exact combined average document length (0 when empty).
// Zero allocations.
func (o *StatsOverlay) AvgDocLen() float64 {
	if o == nil {
		return 0
	}
	return o.avgDocLen
}

// VocabSize returns the exact combined live vocabulary size (terms with DF > 0).
// Zero allocations.
func (o *StatsOverlay) VocabSize() uint64 {
	if o == nil {
		return 0
	}
	return o.vocabSize
}

// OverrideCount returns the number of term override entries stored in o.
// Zero allocations.
func (o *StatsOverlay) OverrideCount() int {
	if o == nil {
		return 0
	}
	return len(o.overrideByID)
}

func (o *StatsOverlay) lookupOverrideID(termID uint32) (uint64, bool) {
	return lookupOverlayIDSlice(o.overrideByID, termID)
}

func (o *StatsOverlay) lookupOverrideTerm(term string) (termID uint32, df uint64, found bool) {
	entries := o.overrideByTerm
	blob := o.overrideTermBlob
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		e := entries[mid]
		if compareBytesString(blob[e.off:e.off+e.length], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(entries) {
		return 0, 0, false
	}
	e := entries[lo]
	if compareBytesString(blob[e.off:e.off+e.length], term) != 0 {
		return 0, 0, false
	}
	return e.termID, e.df, true
}

// DFChecked returns the exact combined document frequency of termID, or
// ErrClosed if o or its borrowed base *StatsFile has been closed. Zero allocations.
func (o *StatsOverlay) DFChecked(termID uint32) (uint64, error) {
	if !o.pin() {
		return 0, ErrClosed
	}
	defer o.unpin()
	if o.base != nil {
		if o.base.region == nil || !o.base.region.Pin() {
			return 0, ErrClosed
		}
		defer o.base.region.Unpin()
		if df, hit := o.lookupOverrideID(termID); hit {
			return df, nil
		}
		return o.base.dfPinned(termID), nil
	}
	if df, hit := o.lookupOverrideID(termID); hit {
		return df, nil
	}
	return 0, nil
}

// DFByTermChecked returns the exact combined document frequency of UTF-8 term
// string, or ErrClosed if o or its borrowed base *StatsFile has been closed.
// Zero allocations.
func (o *StatsOverlay) DFByTermChecked(term string) (uint64, error) {
	if !o.pin() {
		return 0, ErrClosed
	}
	defer o.unpin()
	if o.base != nil {
		if o.base.region == nil || !o.base.region.Pin() {
			return 0, ErrClosed
		}
		defer o.base.region.Unpin()
		if term == "" {
			return 0, nil
		}
		if _, df, hit := o.lookupOverrideTerm(term); hit {
			return df, nil
		}
		if !o.base.hasTermDict {
			return 0, nil
		}
		_, entryIdx, ok := o.base.lookupTermPinned(term)
		if !ok {
			return 0, nil
		}
		_, df, _ := o.base.termStatAtPinned(entryIdx)
		return df, nil
	}
	if term == "" {
		return 0, nil
	}
	if _, df, hit := o.lookupOverrideTerm(term); hit {
		return df, nil
	}
	return 0, nil
}

// DF returns the exact combined document frequency of termID (0 if absent, dead,
// or if o or its borrowed base is closed). Checks the compact override table
// first (O(log K)), falling back to base (O(1) dense / O(log V) sparse).
// Callers requiring explicit closed-state errors may use DFChecked or CheckOpen.
// Zero allocations.
func (o *StatsOverlay) DF(termID uint32) uint64 {
	df, _ := o.DFChecked(termID)
	return df
}

// IDF returns the exact combined smoothed Lucene/BM25 IDF of termID.
// Zero allocations.
func (o *StatsOverlay) IDF(termID uint32) float64 {
	if o == nil || o.liveDocCount == 0 {
		return 0
	}
	return IDF(o.DF(termID), o.liveDocCount)
}

// RSJIDF returns the exact combined Robertson-Sparck Jones IDF of termID.
// Zero allocations.
func (o *StatsOverlay) RSJIDF(termID uint32) float64 {
	if o == nil || o.liveDocCount == 0 {
		return 0
	}
	return RSJIDF(o.DF(termID), o.liveDocCount)
}

// BM25Score computes the exact combined Okapi BM25 score for (tf, docLen) on
// termID. Zero allocations.
func (o *StatsOverlay) BM25Score(tf, docLen, termID uint32, k1, b float64) float64 {
	if o == nil || tf == 0 || o.liveDocCount == 0 {
		return 0
	}
	return BM25(tf, docLen, o.IDF(termID), o.avgDocLen, k1, b)
}

// BM25BoostedScore computes the boost-scaled combined Okapi BM25 score matching
// internal/tin.bm25One bit-for-bit. Zero allocations.
func (o *StatsOverlay) BM25BoostedScore(tf, docLen, termID uint32, boost, k1, b float64) float64 {
	if o == nil || tf == 0 || o.liveDocCount == 0 {
		return 0
	}
	return BM25Boosted(tf, docLen, o.IDF(termID), o.avgDocLen, boost, k1, b)
}

// BM25PlusScore computes the exact combined BM25+ score for (tf, docLen) on
// termID. Zero allocations.
func (o *StatsOverlay) BM25PlusScore(tf, docLen, termID uint32, k1, b, deltaParam float64) float64 {
	if o == nil || tf == 0 || o.liveDocCount == 0 {
		return 0
	}
	return BM25Plus(tf, docLen, o.IDF(termID), o.avgDocLen, k1, b, deltaParam)
}

// BM25ScoreBatch evaluates combined Okapi BM25 over parallel (tfs, docLens)
// slices on termID into dst (0 allocs/op when cap(dst) suffices).
func (o *StatsOverlay) BM25ScoreBatch(tfs, docLens []uint32, termID uint32, k1, b float64, dst []float64) []float64 {
	if o == nil || o.liveDocCount == 0 {
		return BM25Batch(tfs, docLens, 0, 0, k1, b, dst)
	}
	return BM25Batch(tfs, docLens, o.IDF(termID), o.avgDocLen, k1, b, dst)
}

// BM25PlusScoreBatch evaluates combined BM25+ over parallel (tfs, docLens)
// slices on termID into dst (0 allocs/op when cap(dst) suffices).
func (o *StatsOverlay) BM25PlusScoreBatch(tfs, docLens []uint32, termID uint32, k1, b, deltaParam float64, dst []float64) []float64 {
	if o == nil || o.liveDocCount == 0 {
		return BM25PlusBatch(tfs, docLens, 0, 0, k1, b, deltaParam, dst)
	}
	return BM25PlusBatch(tfs, docLens, o.IDF(termID), o.avgDocLen, k1, b, deltaParam, dst)
}

// LookupTermID resolves a live UTF-8 term string to its TermID in the combined
// view. Returns (0, false) if the term is absent, dead (live DF == 0), or if o
// or its borrowed base is closed. Zero allocations.
func (o *StatsOverlay) LookupTermID(term string) (uint32, bool) {
	if term == "" || !o.pin() {
		return 0, false
	}
	defer o.unpin()
	if o.base != nil {
		if o.base.region == nil || !o.base.region.Pin() {
			return 0, false
		}
		defer o.base.region.Unpin()
		if id, df, hit := o.lookupOverrideTerm(term); hit {
			if df == 0 {
				return 0, false
			}
			return id, true
		}
		id, _, ok := o.base.lookupTermPinned(term)
		return id, ok
	}
	if id, df, hit := o.lookupOverrideTerm(term); hit {
		if df == 0 {
			return 0, false
		}
		return id, true
	}
	return 0, false
}

// DFByTerm returns the exact combined document frequency of UTF-8 term string
// (0 if absent, dead, or if o or its borrowed base is closed). Zero allocations.
func (o *StatsOverlay) DFByTerm(term string) uint64 {
	df, _ := o.DFByTermChecked(term)
	return df
}

// IDFByTerm returns the exact combined smoothed Lucene/BM25 IDF of term.
// Zero allocations.
func (o *StatsOverlay) IDFByTerm(term string) float64 {
	if o == nil || o.liveDocCount == 0 {
		return 0
	}
	return IDF(o.DFByTerm(term), o.liveDocCount)
}

// BM25ScoreByTerm computes the exact combined Okapi BM25 score for (tf, docLen)
// on UTF-8 term string. Zero allocations.
func (o *StatsOverlay) BM25ScoreByTerm(tf, docLen uint32, term string, k1, b float64) float64 {
	if o == nil || tf == 0 || o.liveDocCount == 0 {
		return 0
	}
	return BM25(tf, docLen, o.IDFByTerm(term), o.avgDocLen, k1, b)
}

// BM25PlusScoreByTerm computes the exact combined BM25+ score for (tf, docLen)
// on UTF-8 term string. Zero allocations.
func (o *StatsOverlay) BM25PlusScoreByTerm(tf, docLen uint32, term string, k1, b, deltaParam float64) float64 {
	if o == nil || tf == 0 || o.liveDocCount == 0 {
		return 0
	}
	return BM25Plus(tf, docLen, o.IDFByTerm(term), o.avgDocLen, k1, b, deltaParam)
}

// BM25ScoreBatchByTerm evaluates combined Okapi BM25 over parallel (tfs, docLens)
// slices on UTF-8 term string into dst (0 allocs/op when cap(dst) suffices).
func (o *StatsOverlay) BM25ScoreBatchByTerm(tfs, docLens []uint32, term string, k1, b float64, dst []float64) []float64 {
	if o == nil || o.liveDocCount == 0 {
		return BM25Batch(tfs, docLens, 0, 0, k1, b, dst)
	}
	return BM25Batch(tfs, docLens, o.IDFByTerm(term), o.avgDocLen, k1, b, dst)
}

func (o *StatsOverlay) toBuilder() (*Builder, error) {
	if !o.pin() {
		return nil, ErrClosed
	}
	defer o.unpin()
	if o.base != nil && o.base.Closed() {
		return nil, ErrClosed
	}

	b, err := NewBuilder(BuilderConfig{
		BaseGen:              o.baseGen,
		DeltaSeq:             o.deltaSeq,
		LiveDocCount:         o.liveDocCount,
		LiveTotalDocLen:      o.liveTotalDocLen,
		BaseDocCount:         o.baseDocCount,
		ShadowedBaseDocCount: o.shadowedBaseDocCount,
		LiveDeltaDocCount:    o.liveDeltaDocCount,
	})
	if err != nil {
		return nil, err
	}
	if o.vocabSize > 0 && o.vocabSize <= uint64(math.MaxInt) {
		b.Reserve(int(o.vocabSize))
	}

	// Collect all surviving base terms using pinned internal accessors inside
	// base.WithFaultGuard so concurrent base.Close() can never truncate output.
	if o.base != nil && o.base.VocabSize() > 0 {
		var addErr error
		if err := o.base.WithFaultGuard(func() error {
			o.base.forEachTermPinned(func(termBytes []byte, termID uint32, baseDF uint64) bool {
				df := baseDF
				if ovDF, hit := o.lookupOverrideID(termID); hit {
					df = ovDF
				}
				if df == 0 {
					return true
				}
				if err := b.AddTerm(string(termBytes), df); err != nil {
					addErr = err
					return false
				}
				return true
			})
			if addErr != nil {
				return addErr
			}
			if o.base.Closed() {
				return ErrClosed
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}

	// Add brand-new delta-only terms (those not present in base).
	for _, e := range o.overrideByTerm {
		if e.df == 0 {
			continue
		}
		termBytes := o.overrideTermBlob[e.off : e.off+e.length]
		if b.seenTerms.Has(termBytes) {
			continue
		}
		if err := b.AddTerm(string(termBytes), e.df); err != nil {
			return nil, err
		}
	}
	if b.VocabSize() != o.vocabSize {
		return nil, fmt.Errorf("%w: materialized vocab_size %d != overlay vocab_size %d",
			ErrCorruptStats, b.VocabSize(), o.vocabSize)
	}
	return b, nil
}

// Materialize compacts o and its underlying base into a standalone, immutable
// canonical VLXS0001 *StatsFile with dense lexicographic TermIDs.
func (o *StatsOverlay) Materialize() (*StatsFile, error) {
	b, err := o.toBuilder()
	if err != nil {
		return nil, err
	}
	return b.Build()
}

// BuildBytes serializes o compacted with its base into a canonical 64 KiB-aligned
// VLXS0001 byte image and Summary.
func (o *StatsOverlay) BuildBytes() ([]byte, Summary, error) {
	b, err := o.toBuilder()
	if err != nil {
		return nil, Summary{}, err
	}
	return b.BuildBytes()
}

// WriteFile atomically publishes o compacted with its base as a standalone
// VLXS0001 sidecar at path (O_CREATE|O_EXCL, fsync, os.Link, dir fsync).
func (o *StatsOverlay) WriteFile(path string) (Summary, error) {
	b, err := o.toBuilder()
	if err != nil {
		return Summary{}, err
	}
	return b.WriteFile(path)
}
