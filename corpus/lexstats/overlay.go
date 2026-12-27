package lexstats

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
)

const overlayClosedBit int64 = 1 << 62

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

	// Only overlays need the touched keys in lexical order. Reconcile
	// sorts their union with the base vocabulary instead.
	slices.SortFunc(rec.touchedTerms, bytes.Compare)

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
			termID, entryIdx, inBase := base.lookupTermPinned(term)
			var baseDF uint64
			if inBase {
				_, baseDF, _ = base.termStatAtPinned(entryIdx)
			}
			liveDF, err := rec.liveDF(term, baseDF)
			if err != nil {
				return err
			}
			if liveDF == baseDF {
				continue
			}
			if !inBase {
				if nextTermID > math.MaxUint32 {
					return fmt.Errorf("%w: overlay term_id overflows uint32", ErrTooLarge)
				}
				termID = uint32(nextTermID)
				nextTermID++
				vocab++
				if vocab > math.MaxUint32 {
					return fmt.Errorf("%w: combined vocab_size exceeds uint32", ErrTooLarge)
				}
			} else if liveDF == 0 {
				if vocab == 0 {
					return fmt.Errorf("%w: %w: vocab_size underflow", ErrInvalidStats, ErrCorruptStats)
				}
				vocab--
			}
			nextBytes, bCarry := bits.Add64(totalTermBytes, uint64(len(term)), 0)
			if bCarry != 0 || nextBytes > math.MaxUint32 || nextBytes > uint64(math.MaxInt) {
				return fmt.Errorf("%w: overlay term blob exceeds platform limit", ErrTooLarge)
			}
			byID = append(byID, overlayIDEntry{termID: termID, df: liveDF})
			byTerm = append(byTerm, overlayTermEntry{
				off:    uint32(totalTermBytes),
				length: uint32(len(term)),
				termID: termID,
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
		if corpusio.CompareBytesString(blob[e.off:e.off+e.length], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(entries) {
		return 0, 0, false
	}
	e := entries[lo]
	if corpusio.CompareBytesString(blob[e.off:e.off+e.length], term) != 0 {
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
		_, entryIdx, ok := o.base.lookupTermPinned([]byte(term))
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
		id, _, ok := o.base.lookupTermPinned([]byte(term))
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
