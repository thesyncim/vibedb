package lexstats

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/corpus/delta"
)

const overlayClosedBit int64 = 1 << 62

// BaseTermStats describes one live term and its base document frequency in a
// base corpus prior to applying a DeltaStack.
type BaseTermStats struct {
	// TermID is the optional base term identifier (honored when
	// BaseCorpusStats.PreserveBaseTermIDs is true).
	TermID uint32
	// Term is the non-empty valid UTF-8 term string.
	Term string
	// DF is the exact base document frequency for Term (<= BaseCorpusStats.DocCount).
	// Entries with DF == 0 are treated as absent.
	DF uint64
}

// BaseCorpusStats supplies exact base-segment statistics and optional base
// document metadata hooks for zero-double-count reconciliation against a
// *delta.DeltaStack.
type BaseCorpusStats struct {
	// BaseGen is the base corpus generation (must match stack.BaseGen() when
	// stack is non-empty).
	BaseGen uint64
	// DocCount is the total number of live documents in the base corpus.
	DocCount uint64
	// TotalDocLen is the sum of document token lengths across all base documents.
	TotalDocLen uint64
	// Terms lists the base corpus vocabulary and document frequencies.
	Terms []BaseTermStats

	// DocLens optionally provides dense per-base-ordinal document lengths
	// indexed by baseOrd. If DocLenFn is also non-nil, DocLenFn takes precedence.
	DocLens []uint32
	// DocLenFn optionally returns the token length of base document baseOrd.
	// Required whenever any base document is shadowed and DocLens does not cover it.
	DocLenFn func(baseOrd uint32) (docLen uint32, ok bool)

	// ResolveExternalID optionally resolves a 64-bit ExternalID to its base
	// ordinal. When provided, reconciliation computes the exact deduplicated
	// union of shadowed base ordinals across ShadowBaseOrdinal, live delta docs'
	// ExternalIDs, and tombstoned ExternalIDs — guaranteeing zero double-counting
	// even if a base document is shadowed by ordinal in one delta and by
	// ExternalID in another.
	ResolveExternalID func(extID uint64) (baseOrd uint32, ok bool)

	// BaseDocTermsFn optionally enumerates the terms present in base document
	// baseOrd (invoking fn(term) for each term; duplicate emissions within one
	// document are deduplicated automatically).
	//
	// When non-nil, shadowed base term DFs are computed directly from the
	// deduplicated shadowed base ordinal set — exact even if VDELTA01 Section 5
	// ShadowedTermDF was omitted or overlapped across handles.
	// When nil, reconciliation uses DeltaStack's Section 5 shadowed DF counts,
	// validating against shadowedBaseDocCount and baseDF to fail closed on any
	// underflow or inconsistency.
	BaseDocTermsFn func(baseOrd uint32, fn func(term string) bool)

	// PreserveBaseTermIDs preserves each base BaseTermStats.TermID in the
	// reconciled output and assigns new delta-only terms sequential IDs starting
	// at max(base TermID)+1 in lexicographic order. When false (default), all
	// surviving terms receive canonical dense TermIDs [0..VocabSize) in
	// lexicographic order for O(1) DF/IDF lookup.
	PreserveBaseTermIDs bool
}

// OverlayOptions supplies base document length, external-ID resolution, and
// optional base term enumeration hooks when constructing an O(|touched|)
// StatsOverlay over an existing *StatsFile and *delta.DeltaStack.
type OverlayOptions struct {
	// DocLens optionally provides dense per-base-ordinal document lengths
	// indexed by baseOrd. If DocLenFn is also non-nil, DocLenFn takes precedence.
	DocLens []uint32
	// DocLenFn optionally returns the token length of base document baseOrd.
	DocLenFn func(baseOrd uint32) (docLen uint32, ok bool)
	// ResolveExternalID optionally maps an ExternalID to its base ordinal so
	// base shadowing via ordinal and ExternalID are deduplicated into one set.
	ResolveExternalID func(extID uint64) (baseOrd uint32, ok bool)
	// BaseDocTermsFn optionally enumerates terms in base document baseOrd to
	// derive exact shadowed base term DFs directly from the deduplicated set.
	BaseDocTermsFn func(baseOrd uint32, fn func(term string) bool)
}

type deltaReconcileResult struct {
	deltaSeq             uint64
	shadowedBaseDocCount uint64
	shadowedBaseDocLen   uint64
	liveDeltaDocCount    uint64
	liveDeltaDocLen      uint64
	liveDocCount         uint64
	liveTotalDocLen      uint64
	shadowedBaseDF       map[string]uint64
	deltaLiveDF          map[string]uint64
	touchedTerms         []string
}

func computeDeltaReconciliation(
	baseGen uint64,
	baseDocCount uint64,
	baseTotalDocLen uint64,
	docLens []uint32,
	docLenFn func(baseOrd uint32) (uint32, bool),
	resolveExtID func(extID uint64) (uint32, bool),
	baseDocTermsFn func(baseOrd uint32, fn func(term string) bool),
	stack *delta.DeltaStack,
) (deltaReconcileResult, error) {
	if baseDocCount == 0 && baseTotalDocLen != 0 {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: non-zero base_total_doc_len %d with zero base_doc_count",
			ErrInvalidStats, ErrCorruptStats, baseTotalDocLen)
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

	shadowedBaseSet := make(map[uint32]struct{})
	shadowedBaseDF := make(map[string]uint64)
	deltaTermSet := make(map[string]struct{})
	deltaLiveDF := make(map[string]uint64)

	var (
		maxDeltaSeq uint64
		liveDeltaN  uint64
		liveDeltaDL uint64
	)

	err := stack.WithFaultGuard(func() error {
		nSegs := stack.Len()
		if sv, ok := stack.Segment(nSegs - 1); ok {
			maxDeltaSeq = sv.DeltaSeq()
		}
		liveDeltaN = stack.LiveDeltaDocCount()
		liveDeltaDL = stack.LiveTotalTokens()

		// 1. Collect all explicitly shadowed base ordinals into deduplicated set.
		stack.ForEachShadowedBaseOrdinal(func(baseOrd uint32) bool {
			shadowedBaseSet[baseOrd] = struct{}{}
			return true
		})

		// 2. If ExternalID -> baseOrd resolution is provided, also union every
		// tombstoned ExternalID and every live delta doc's ExternalID that maps
		// to a base document so overlapping ordinal/ExternalID shadows across
		// stacked deltas are NEVER double-counted.
		if resolveExtID != nil {
			stack.ForEachTombstonedExternalID(func(extHash uint64) bool {
				if ord, ok := resolveExtID(extHash); ok {
					shadowedBaseSet[ord] = struct{}{}
				}
				return true
			})
			for di := 0; di < nSegs; di++ {
				sv, ok := stack.Segment(di)
				if !ok {
					return ErrClosed
				}
				docCount := sv.DocCount()
				for lo := uint32(0); lo < docCount; lo++ {
					if stack.IsDeltaDocShadowed(di, lo) {
						continue
					}
					d, dok := sv.Doc(lo)
					if !dok {
						return ErrClosed
					}
					if ord, ok := resolveExtID(d.ExternalID); ok {
						shadowedBaseSet[ord] = struct{}{}
					}
				}
			}
		}

		// 3. Collect all terms appearing in any delta segment and query exact
		// non-shadowed live delta DF via DeltaStack.TermDFDelta (which already
		// subtracts earlier-delta postings superseded or tombstoned by newer
		// deltas).
		for di := 0; di < nSegs; di++ {
			sv, ok := stack.Segment(di)
			if !ok {
				return ErrClosed
			}
			sv.ForEachTerm(func(term []byte, _ uint32) bool {
				deltaTermSet[string(term)] = struct{}{}
				return true
			})
			if baseDocTermsFn == nil {
				sv.ForEachShadowedTermDF(func(term []byte, df uint32) bool {
					if df > 0 {
						shadowedBaseDF[string(term)] += uint64(df)
					}
					return true
				})
			}
		}
		for term := range deltaTermSet {
			added, _ := stack.TermDFDelta(term)
			if added > 0 {
				deltaLiveDF[term] = uint64(added)
			}
		}
		return nil
	})
	if err != nil {
		return deltaReconcileResult{}, mapDeltaErr(err)
	}

	shadowedBaseCount := uint64(len(shadowedBaseSet))
	if shadowedBaseCount > baseDocCount {
		return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base doc count %d exceeds base_doc_count %d",
			ErrInvalidStats, ErrCorruptStats, shadowedBaseCount, baseDocCount)
	}

	// Compute exact shadowed base document lengths and (when BaseDocTermsFn is
	// provided) exact shadowed base term DFs over the deduplicated shadowed set.
	var shadowedBaseDocLen uint64
	if shadowedBaseCount > 0 {
		// Sort shadowed base ordinals for deterministic validation and locality.
		sortedShadowOrds := make([]uint32, 0, len(shadowedBaseSet))
		for ord := range shadowedBaseSet {
			sortedShadowOrds = append(sortedShadowOrds, ord)
		}
		slices.Sort(sortedShadowOrds)

		var docTermSeen map[string]struct{}
		if baseDocTermsFn != nil {
			docTermSeen = make(map[string]struct{})
		}

		for _, ord := range sortedShadowOrds {
			dl, ok, lookupErr := lookupBaseDocLen(ord, baseDocCount, baseTotalDocLen, docLens, docLenFn)
			if lookupErr != nil {
				return deltaReconcileResult{}, lookupErr
			}
			if !ok {
				return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed base ordinal %d missing from base document length table",
					ErrInvalidStats, ErrCorruptStats, ord)
			}
			nextLen, carry := bits.Add64(shadowedBaseDocLen, uint64(dl), 0)
			if carry != 0 {
				return deltaReconcileResult{}, fmt.Errorf("%w: shadowed base doc length overflows uint64", ErrTooLarge)
			}
			shadowedBaseDocLen = nextLen

			if baseDocTermsFn != nil {
				clear(docTermSeen)
				var termErr error
				baseDocTermsFn(ord, func(term string) bool {
					if term == "" || !utf8.ValidString(term) {
						termErr = fmt.Errorf("%w: base doc %d yielded empty or invalid UTF-8 term", ErrInvalidStats, ord)
						return false
					}
					if _, dup := docTermSeen[term]; !dup {
						docTermSeen[term] = struct{}{}
						shadowedBaseDF[term]++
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

	// Validate Section 5 shadowed term DFs do not exceed shadowedBaseCount.
	for term, sDF := range shadowedBaseDF {
		if sDF > shadowedBaseCount {
			return deltaReconcileResult{}, fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds shadowed base doc count %d",
				ErrInvalidStats, ErrCorruptStats, sDF, term, shadowedBaseCount)
		}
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

	touchedSet := make(map[string]struct{}, len(shadowedBaseDF)+len(deltaLiveDF))
	for term := range shadowedBaseDF {
		touchedSet[term] = struct{}{}
	}
	for term := range deltaLiveDF {
		touchedSet[term] = struct{}{}
	}
	touched := make([]string, 0, len(touchedSet))
	for term := range touchedSet {
		touched = append(touched, term)
	}
	slices.Sort(touched)

	return deltaReconcileResult{
		deltaSeq:             maxDeltaSeq,
		shadowedBaseDocCount: shadowedBaseCount,
		shadowedBaseDocLen:   shadowedBaseDocLen,
		liveDeltaDocCount:    liveDeltaN,
		liveDeltaDocLen:      liveDeltaDL,
		liveDocCount:         liveDocCount,
		liveTotalDocLen:      liveTotalDocLen,
		shadowedBaseDF:       shadowedBaseDF,
		deltaLiveDF:          deltaLiveDF,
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
	if docLenFn != nil {
		dl, ok := docLenFn(ord)
		return dl, ok, nil
	}
	if len(docLens) > 0 {
		if uint64(ord) >= baseDocCount || uint64(ord) >= uint64(len(docLens)) {
			return 0, false, nil
		}
		return docLens[ord], true, nil
	}
	if baseTotalDocLen == 0 {
		if uint64(ord) >= baseDocCount {
			return 0, false, nil
		}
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
		return nil, fmt.Errorf("%w: %w: non-zero base_total_doc_len %d with zero base_doc_count",
			ErrInvalidStats, ErrCorruptStats, base.TotalDocLen)
	}

	// Validate base terms up front.
	baseDF := make(map[string]uint64, len(base.Terms))
	var (
		baseTermID  map[string]uint32
		seenBaseIDs map[uint32]struct{}
		maxBaseID   uint32
		hasBaseID   bool
	)
	if base.PreserveBaseTermIDs {
		baseTermID = make(map[string]uint32, len(base.Terms))
		seenBaseIDs = make(map[uint32]struct{}, len(base.Terms))
	}
	for i, bt := range base.Terms {
		if bt.Term == "" || !utf8.ValidString(bt.Term) {
			return nil, fmt.Errorf("%w: base term[%d] must be non-empty valid UTF-8", ErrInvalidStats, i)
		}
		if bt.DF > base.DocCount {
			return nil, fmt.Errorf("%w: %w: base term %q df %d exceeds base_doc_count %d",
				ErrInvalidStats, ErrCorruptStats, bt.Term, bt.DF, base.DocCount)
		}
		if _, dup := baseDF[bt.Term]; dup {
			return nil, fmt.Errorf("%w: duplicate base term %q", ErrInvalidStats, bt.Term)
		}
		if bt.DF == 0 {
			continue
		}
		baseDF[bt.Term] = bt.DF
		if base.PreserveBaseTermIDs {
			if _, dupID := seenBaseIDs[bt.TermID]; dupID {
				return nil, fmt.Errorf("%w: duplicate base term_id %d", ErrInvalidStats, bt.TermID)
			}
			seenBaseIDs[bt.TermID] = struct{}{}
			baseTermID[bt.Term] = bt.TermID
			if !hasBaseID || bt.TermID > maxBaseID {
				maxBaseID = bt.TermID
				hasBaseID = true
			}
		}
	}

	rec, err := computeDeltaReconciliation(
		base.BaseGen,
		base.DocCount,
		base.TotalDocLen,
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

	// Build exact union of base terms and delta-touched terms.
	allTerms := make(map[string]struct{}, len(baseDF)+len(rec.touchedTerms))
	for t := range baseDF {
		allTerms[t] = struct{}{}
	}
	for _, t := range rec.touchedTerms {
		allTerms[t] = struct{}{}
	}
	sortedTerms := make([]string, 0, len(allTerms))
	for t := range allTerms {
		sortedTerms = append(sortedTerms, t)
	}
	slices.Sort(sortedTerms)

	var nextNewID uint64
	if base.PreserveBaseTermIDs && hasBaseID {
		nextNewID = uint64(maxBaseID) + 1
	}

	for _, t := range sortedTerms {
		bDF := baseDF[t]
		sDF := rec.shadowedBaseDF[t]
		if sDF > bDF {
			return nil, fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds base df %d",
				ErrInvalidStats, ErrCorruptStats, sDF, t, bDF)
		}
		dDF := rec.deltaLiveDF[t]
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
			id, existed := baseTermID[t]
			if !existed {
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
// snapshot layered over an immutable base *StatsFile and a *delta.DeltaStack.
//
// Unlike Reconcile/BuildCombined (which materialize the full post-delta
// vocabulary), NewOverlay stores ONLY terms whose DF changed (including base
// terms whose live DF dropped to 0) plus brand-new delta terms, while keeping
// all existing base TermIDs intact. Every query method (DF, IDF, BM25Score,
// BM25ScoreBatch, DFByTerm, IDFByTerm, BM25ScoreByTerm, LookupTermID,
// LiveDocCount, AvgDocLen) runs with 0 allocs/op and MemStats.Mallocs == 0.
//
// Ownership: StatsOverlay borrows base and does NOT close base on Close().
// Callers must keep base open for the lifetime of StatsOverlay; closing base
// early causes untouched-term lookups to fail closed safely without crashing.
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

// NewOverlay builds an immutable O(|touched|) StatsOverlay over an open base
// *StatsFile and a *delta.DeltaStack.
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
	if base.VocabSize() > 0 && !base.HasTermDict() {
		return nil, fmt.Errorf("%w: base StatsFile with vocab_size %d requires term dictionary for delta overlay",
			ErrInvalidStats, base.VocabSize())
	}

	rec, err := computeDeltaReconciliation(
		base.BaseGen(),
		base.LiveDocCount(),
		base.LiveTotalDocLen(),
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

	if err := base.WithFaultGuard(func() error {
		if base.VocabSize() > 0 {
			maxID, _, ok := base.TermStatAt(uint32(base.VocabSize() - 1))
			if !ok {
				return ErrClosed
			}
			nextTermID = uint64(maxID) + 1
		}

		// touchedTerms is already sorted lexicographically, guaranteeing
		// deterministic TermID assignment for brand-new delta-only terms.
		var totalTermBytes uint64
		for _, term := range rec.touchedTerms {
			baseID, inBase := base.LookupTermID(term)
			var baseDF uint64
			if inBase {
				baseDF = base.DF(baseID)
			}
			sDF := rec.shadowedBaseDF[term]
			if sDF > baseDF {
				return fmt.Errorf("%w: %w: shadowed df %d for term %q exceeds base df %d",
					ErrInvalidStats, ErrCorruptStats, sDF, term, baseDF)
			}
			dDF := rec.deltaLiveDF[term]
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
		return nil
	}); err != nil {
		return nil, err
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

func (o *StatsOverlay) pin() bool {
	if o == nil {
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
	if o == nil {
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

// Closed reports whether o is nil or has been closed.
func (o *StatsOverlay) Closed() bool {
	return o == nil || (o.pinState.Load()&overlayClosedBit) != 0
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
	entries := o.overrideByID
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

// DF returns the exact combined document frequency of termID (0 if absent, dead,
// or closed). Checks the compact override table first (O(log K)), falling back
// to base.DF (O(1) dense / O(log V) sparse). Zero allocations.
func (o *StatsOverlay) DF(termID uint32) uint64 {
	if !o.pin() {
		return 0
	}
	defer o.unpin()
	if df, hit := o.lookupOverrideID(termID); hit {
		return df
	}
	if o.base != nil {
		return o.base.DF(termID)
	}
	return 0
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
// view. Returns (0, false) if the term is absent, dead (live DF == 0), or o is
// closed. Zero allocations.
func (o *StatsOverlay) LookupTermID(term string) (uint32, bool) {
	if term == "" || !o.pin() {
		return 0, false
	}
	defer o.unpin()
	if id, df, hit := o.lookupOverrideTerm(term); hit {
		if df == 0 {
			return 0, false
		}
		return id, true
	}
	if o.base != nil {
		return o.base.LookupTermID(term)
	}
	return 0, false
}

// DFByTerm returns the exact combined document frequency of UTF-8 term string.
// Zero allocations.
func (o *StatsOverlay) DFByTerm(term string) uint64 {
	if term == "" || !o.pin() {
		return 0
	}
	defer o.unpin()
	if _, df, hit := o.lookupOverrideTerm(term); hit {
		return df
	}
	if o.base != nil {
		return o.base.DFByTerm(term)
	}
	return 0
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

	// Collect all surviving base terms (with overridden DFs applied and dead
	// terms omitted), plus brand-new delta-only terms, producing canonical
	// dense lexicographic TermIDs.
	var addErr error
	if o.base != nil && o.base.VocabSize() > 0 {
		if err := o.base.WithFaultGuard(func() error {
			o.base.ForEachTerm(func(termBytes []byte, termID uint32, baseDF uint64) bool {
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
			return addErr
		}); err != nil {
			return nil, err
		}
	}

	// Add brand-new delta-only terms (those not present in base).
	for _, e := range o.overrideByTerm {
		if e.df == 0 {
			continue
		}
		termStr := string(o.overrideTermBlob[e.off : e.off+e.length])
		if _, dup := b.seenTerms[termStr]; dup {
			continue
		}
		if err := b.AddTerm(termStr, e.df); err != nil {
			return nil, err
		}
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
