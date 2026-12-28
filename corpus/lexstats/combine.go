package lexstats

import (
	"fmt"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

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
		maxBaseID    uint32
		hasBaseID    bool
		baseHasVocab bool
	)
	for i, bt := range base.Terms {
		if bt.Term == "" || !utf8.ValidString(bt.Term) {
			return nil, fmt.Errorf("%w: base term[%d] must be non-empty valid UTF-8", ErrInvalidStats, i)
		}
		if bt.DF > base.DocCount {
			return nil, fmt.Errorf("%w: base term %q df %d exceeds base_doc_count %d",
				ErrInvalidStats, bt.Term, bt.DF, base.DocCount)
		}
		if _, replaced := baseTerms.PutString(bt.Term, uint32(i)); replaced {
			return nil, fmt.Errorf("%w: duplicate base term %q", ErrInvalidStats, bt.Term)
		}
		if base.PreserveBaseTermIDs {
			seenBaseIDs[i] = bt.TermID
			if !hasBaseID || bt.TermID > maxBaseID {
				maxBaseID = bt.TermID
				hasBaseID = true
			}
		}
		baseHasVocab = baseHasVocab || bt.DF > 0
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
		baseHasVocab,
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
	// Pack delta-only terms into one contiguous string arena so each term does
	// not trigger its own heap allocation.
	sortedTerms := make([]string, 0, len(baseEntries)+len(rec.touchedTerms))
	for i := range base.Terms {
		if base.Terms[i].DF > 0 {
			sortedTerms = append(sortedTerms, base.Terms[i].Term)
		}
	}
	freshBytes := 0
	for _, tb := range rec.touchedTerms {
		if idx, ok := baseTerms.Get(tb); ok && baseEntries[idx].df > 0 {
			continue
		}
		freshBytes += len(tb)
	}
	if freshBytes > 0 {
		arena := make([]byte, 0, freshBytes)
		for _, tb := range rec.touchedTerms {
			if idx, ok := baseTerms.Get(tb); ok && baseEntries[idx].df > 0 {
				continue
			}
			arena = append(arena, tb...)
		}
		arenaStr := string(arena)
		off := 0
		for _, tb := range rec.touchedTerms {
			if idx, ok := baseTerms.Get(tb); ok && baseEntries[idx].df > 0 {
				continue
			}
			sortedTerms = append(sortedTerms, arenaStr[off:off+len(tb)])
			off += len(tb)
		}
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
		liveDF, err := rec.liveDFString(t, bDF)
		if err != nil {
			return nil, err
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
