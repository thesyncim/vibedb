package compact

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/deltavec"
	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibedb/corpus/lexstats"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	// DefaultMinTop10Overlap is the default minimum mean overlap between the
	// top 10 results before and after compaction.
	DefaultMinTop10Overlap = 0.95

	rankHead = 10
	rankTail = 50

	maxReportedFailures = 16
)

// SearchFunc returns the ExternalIDs of the best k matches for query, best
// first.
type SearchFunc func(query []float32, k int) ([]uint64, error)

// VerifyOptions configures VerifyCompactionEquivalence.
type VerifyOptions struct {
	// Remap is the ordinal mapping emitted by a base compaction. Leave nil for
	// a delta compaction, where every live document must keep its ordinal.
	Remap *OrdinalRemap
	// Stats optionally supplies the candidate's VLXS0001 image, which must
	// then describe exactly the source's lexical statistics.
	Stats []byte
	// CheckGraveyard enables the graveyard checks against PreviousGraveyard
	// (the source generation's graveyard) and Graveyard (the candidate's).
	CheckGraveyard    bool
	PreviousGraveyard []uint64
	Graveyard         []uint64
	// Identity optionally enables ExternalID collision detection on both sides.
	Identity IdentityFunc

	// Queries are the vectors used for the rank overlap check. With no queries
	// the rank check is skipped.
	Queries [][]float32
	// Metric selects the distance or similarity for the built-in exact search.
	Metric deltavec.Metric
	// MinTop10Overlap is the minimum mean top-10 overlap (0 selects
	// DefaultMinTop10Overlap).
	MinTop10Overlap float64
	// SearchBefore and SearchAfter optionally replace the built-in exact scan
	// over each side's stored vectors, for example to gate an approximate
	// index or a full ranking pipeline built from the candidate.
	SearchBefore SearchFunc
	SearchAfter  SearchFunc
}

// EquivalenceReport is the outcome of VerifyCompactionEquivalence.
type EquivalenceReport struct {
	// Before and After are the digests of the two live sets.
	Before, After Digests

	// LiveSetEqual: same document count and the same (ExternalID, payload) set.
	LiveSetEqual bool
	// LexicalEqual: same per-document flags, token counts, and term frequencies.
	LexicalEqual bool
	// VectorsEqual: same stored vector bytes for every document.
	VectorsEqual bool
	// StatsEqual: identical document count, total length, average length bits,
	// vocabulary, and per-term document frequency.
	StatsEqual bool
	// OrdinalsConsistent: every live document's ordinal is unchanged (no remap)
	// or is exactly the remap's image of its old ordinal.
	OrdinalsConsistent bool
	// GraveyardPreserved is meaningful only when CheckGraveyard was set.
	GraveyardPreserved bool
	// RankOK is meaningful only when queries were supplied.
	RankOK bool

	LiveDocs        uint64
	LiveTotalTokens uint64
	VocabSize       uint64

	// Queries is the number of rank queries evaluated.
	Queries int
	// MeanTop10Overlap is the mean fraction of the source top 10 found in the
	// candidate top 10.
	MeanTop10Overlap float64
	// Top10DropsOutsideTop50 counts source top-10 results missing from the
	// candidate top 50 across all queries. Any drop fails the gate.
	Top10DropsOutsideTop50 int

	// Failures lists every failed check (capped).
	Failures []string
}

// OK reports whether every check passed.
func (r *EquivalenceReport) OK() bool { return r != nil && len(r.Failures) == 0 }

func (r *EquivalenceReport) failf(format string, args ...any) {
	if len(r.Failures) < maxReportedFailures {
		r.Failures = append(r.Failures, fmt.Sprintf(format, args...))
	}
}

// VerifyCompactionEquivalence is the gate a compaction candidate must pass
// before it may be promoted. It materializes the live set of both sides from
// the inputs it is given (it shares no state with the compaction that produced
// the candidate) and checks, in order:
//
//   - live-set identity: document count and the order-independent digest of
//     (ExternalID, SHA-256(payload)) are equal;
//   - lexical exactness: per-document flags, token counts, and term
//     frequencies are equal, and document count, total length, average length,
//     vocabulary, and every term's document frequency agree between a direct
//     recount, lexstats reconciliation of each side, and the candidate's
//     VLXS0001 image when supplied;
//   - vector codes: stored vector bytes are equal for every document;
//   - ordinals: unchanged, or exactly the supplied remap's bijection;
//   - graveyard (optional): no removed ExternalID was forgotten or invented;
//   - rank (optional): mean top-10 overlap is at least MinTop10Overlap and no
//     source top-10 result falls outside the candidate top 50.
//
// The returned report is always populated. The error wraps ErrNotEquivalent
// when any check failed; other errors mean an input could not be read.
func VerifyCompactionEquivalence(before, after View, opts VerifyOptions) (*EquivalenceReport, error) {
	rep := &EquivalenceReport{}
	beforeLive, err := collectLive(before, opts.Identity)
	if err != nil {
		return rep, fmt.Errorf("compact: read source side: %w", err)
	}
	afterLive, err := collectLive(after, opts.Identity)
	if err != nil {
		return rep, fmt.Errorf("compact: read candidate side: %w", err)
	}

	rep.Before, rep.After = digestDocs(beforeLive.docs), digestDocs(afterLive.docs)
	rep.LiveDocs = rep.After.LiveSet.Count
	if rep.LiveSetEqual = rep.Before.LiveSet == rep.After.LiveSet; !rep.LiveSetEqual {
		rep.failf("live set differs: source %d docs %s, candidate %d docs %s",
			rep.Before.LiveSet.Count, rep.Before.LiveSet.SHA256, rep.After.LiveSet.Count, rep.After.LiveSet.SHA256)
	}
	if rep.LexicalEqual = rep.Before.Lexical == rep.After.Lexical; !rep.LexicalEqual {
		rep.failf("per-document lexical content differs: source %s, candidate %s",
			rep.Before.Lexical.SHA256, rep.After.Lexical.SHA256)
	}
	rep.VectorsEqual = rep.Before.Vectors == rep.After.Vectors &&
		beforeLive.quant == afterLive.quant && beforeLive.vectorDim == afterLive.vectorDim
	if !rep.VectorsEqual {
		rep.failf("vector codes differ: source %d vectors %s (%s/%d), candidate %d vectors %s (%s/%d)",
			rep.Before.Vectors.Count, rep.Before.Vectors.SHA256, beforeLive.quant, beforeLive.vectorDim,
			rep.After.Vectors.Count, rep.After.Vectors.SHA256, afterLive.quant, afterLive.vectorDim)
	}

	if err := verifyStats(rep, before, after, beforeLive, afterLive, opts); err != nil {
		return rep, err
	}
	verifyOrdinals(rep, before, after, beforeLive, afterLive, opts.Remap)
	if opts.CheckGraveyard {
		verifyGraveyard(rep, beforeLive, afterLive, opts)
	}
	if len(opts.Queries) > 0 {
		if err := verifyRank(rep, beforeLive, afterLive, opts); err != nil {
			return rep, err
		}
	}
	if !rep.OK() {
		return rep, fmt.Errorf("%w: %d checks failed; first: %s", ErrNotEquivalent, len(rep.Failures), rep.Failures[0])
	}
	return rep, nil
}

// statsValues is the semantic content of lexical statistics.
type statsValues struct {
	docs, totalTokens, vocab uint64
	avgBits                  uint64
	df                       bytemap.Table[uint64]
}

func statsOf(sf *lexstats.StatsFile) statsValues {
	sv := statsValues{
		docs:        sf.LiveDocCount(),
		totalTokens: sf.LiveTotalDocLen(),
		vocab:       sf.VocabSize(),
		avgBits:     math.Float64bits(sf.AvgDocLen()),
	}
	if sf.VocabSize() > 0 {
		sv.df.Reserve(int(sf.VocabSize()))
	}
	sf.ForEachTerm(func(term []byte, _ uint32, df uint64) bool {
		sv.df.Put(term, df)
		return true
	})
	return sv
}

func statsFromCounts(c lexCounts) statsValues {
	return statsValues{
		docs:        c.docs,
		totalTokens: c.totalTokens,
		vocab:       uint64(c.df.Len()),
		avgBits:     math.Float64bits(lexstats.AvgDocLenFrom(c.totalTokens, c.docs)),
		df:          c.df,
	}
}

// diff reports the first difference between two statistics, or "".
func (a statsValues) diff(b statsValues) string {
	switch {
	case a.docs != b.docs:
		return fmt.Sprintf("document count %d vs %d", a.docs, b.docs)
	case a.totalTokens != b.totalTokens:
		return fmt.Sprintf("total length %d vs %d", a.totalTokens, b.totalTokens)
	case a.avgBits != b.avgBits:
		return fmt.Sprintf("average length bits %#x vs %#x", a.avgBits, b.avgBits)
	case a.vocab != b.vocab || a.df.Len() != b.df.Len():
		return fmt.Sprintf("vocabulary size %d vs %d", a.df.Len(), b.df.Len())
	}
	var firstDiff string
	var terms [][]byte
	a.df.Iterate(func(term []byte, dfA uint64) bool {
		if dfB, ok := b.df.Get(term); !ok || dfB != dfA {
			terms = append(terms, term)
		}
		return true
	})
	if len(terms) > 0 {
		slices.SortFunc(terms, bytes.Compare)
		t := terms[0]
		dfA, _ := a.df.Get(t)
		dfB, _ := b.df.Get(t)
		firstDiff = fmt.Sprintf("document frequency of %q: %d vs %d", t, dfA, dfB)
	}
	return firstDiff
}

func reconciledValues(v View) (statsValues, error) {
	b, err := reconciledStats(v)
	if err != nil {
		return statsValues{}, err
	}
	sf, err := b.Build()
	if err != nil {
		return statsValues{}, err
	}
	defer func() { _ = sf.Close() }()
	return statsOf(sf), nil
}

func verifyStats(rep *EquivalenceReport, before, after View, beforeLive, afterLive *liveSet, opts VerifyOptions) error {
	rep.StatsEqual = true
	fail := func(what, d string) {
		if d != "" {
			rep.StatsEqual = false
			rep.failf("lexical statistics differ (%s): %s", what, d)
		}
	}
	beforeCounts, err := countLexical(beforeLive.docs)
	if err != nil {
		return err
	}
	afterCounts, err := countLexical(afterLive.docs)
	if err != nil {
		return err
	}
	recountBefore, recountAfter := statsFromCounts(beforeCounts), statsFromCounts(afterCounts)
	rep.LiveTotalTokens, rep.VocabSize = recountAfter.totalTokens, recountAfter.vocab
	fail("source recount vs candidate recount", recountBefore.diff(recountAfter))

	reconciledBefore, err := reconciledValues(before)
	if err != nil {
		return fmt.Errorf("compact: reconcile source statistics: %w", err)
	}
	fail("source reconciliation vs source recount", reconciledBefore.diff(recountBefore))
	reconciledAfter, err := reconciledValues(after)
	if err != nil {
		return fmt.Errorf("compact: reconcile candidate statistics: %w", err)
	}
	fail("source reconciliation vs candidate reconciliation", reconciledBefore.diff(reconciledAfter))

	// A merged delta segment must also be exact through its own shadowed term
	// document frequencies, the path taken when no base term enumeration exists.
	if opts.Remap == nil && after.stackLen() == 1 {
		if seg, _ := after.Stack.Segment(0); seg.ShadowedTermDFCount() > 0 {
			st := baseStats(after.Base)
			st.BaseDocTermsFn = nil
			b, err := lexstats.Reconcile(st, after.Stack)
			if err != nil {
				rep.StatsEqual = false
				rep.failf("candidate segment's shadowed term document frequencies are unusable: %v", err)
			} else if sf, err := b.Build(); err != nil {
				return err
			} else {
				fail("source reconciliation vs candidate shadowed-frequency reconciliation", reconciledBefore.diff(statsOf(sf)))
				_ = sf.Close()
			}
		}
	}

	if opts.Stats != nil {
		sf, err := lexstats.OpenBytes(opts.Stats)
		if err != nil {
			rep.StatsEqual = false
			rep.failf("candidate statistics image is unreadable: %v", err)
			return nil
		}
		defer func() { _ = sf.Close() }()
		if err := sf.VerifyIntegrity(); err != nil {
			rep.StatsEqual = false
			rep.failf("candidate statistics image failed integrity verification: %v", err)
		}
		if sf.BaseGen() != after.Base.Gen() {
			rep.StatsEqual = false
			rep.failf("candidate statistics image is for base generation %d, candidate base is generation %d",
				sf.BaseGen(), after.Base.Gen())
		}
		fail("source reconciliation vs candidate statistics image", reconciledBefore.diff(statsOf(sf)))
	}
	return nil
}

func verifyOrdinals(rep *EquivalenceReport, before, after View, beforeLive, afterLive *liveSet, remap *OrdinalRemap) {
	rep.OrdinalsConsistent = true
	fail := func(format string, args ...any) {
		rep.OrdinalsConsistent = false
		rep.failf(format, args...)
	}
	if remap != nil {
		if remap.IsInverse() || remap.FromGeneration() != before.Base.Gen() || remap.ToGeneration() != after.Base.Gen() {
			fail("remap covers generations %d -> %d (inverse=%v), want %d -> %d",
				remap.FromGeneration(), remap.ToGeneration(), remap.IsInverse(), before.Base.Gen(), after.Base.Gen())
			return
		}
		if remap.Len() != len(beforeLive.docs) {
			fail("remap has %d entries for %d live source documents", remap.Len(), len(beforeLive.docs))
		}
		if uint64(remap.SourceOrdinalEnd()) != beforeLive.ordinalEnd {
			fail("remap records source ordinal end %d, the source assigned ordinals up to %d",
				remap.SourceOrdinalEnd(), beforeLive.ordinalEnd)
		}
	}
	sortedBoth := true
	for i := 1; i < len(beforeLive.docs); i++ {
		if beforeLive.docs[i-1].ExternalID >= beforeLive.docs[i].ExternalID {
			sortedBoth = false
			break
		}
	}
	if sortedBoth {
		for i := 1; i < len(afterLive.docs); i++ {
			if afterLive.docs[i-1].ExternalID >= afterLive.docs[i].ExternalID {
				sortedBoth = false
				break
			}
		}
	}
	var afterOrd corpusio.U64Table[uint32]
	if !sortedBoth {
		afterOrd.Reserve(len(afterLive.docs))
		for i := range afterLive.docs {
			afterOrd.Put(afterLive.docs[i].ExternalID, afterLive.docs[i].Ordinal)
		}
	}
	j := 0
	for i := range beforeLive.docs {
		doc := &beforeLive.docs[i]
		var got uint32
		var ok bool
		if sortedBoth {
			for j < len(afterLive.docs) && afterLive.docs[j].ExternalID < doc.ExternalID {
				j++
			}
			if j < len(afterLive.docs) && afterLive.docs[j].ExternalID == doc.ExternalID {
				got = afterLive.docs[j].Ordinal
				ok = true
			}
		} else {
			got, ok = afterOrd.Get(doc.ExternalID)
		}
		if !ok {
			fail("external ID 0x%016x is missing from the candidate", doc.ExternalID)
			continue
		}
		want := doc.Ordinal
		if remap != nil {
			mapped, extID, _, found := remap.Map(doc.Ordinal)
			if !found || extID != doc.ExternalID {
				fail("remap has no entry for ordinal %d of external ID 0x%016x", doc.Ordinal, doc.ExternalID)
				continue
			}
			if entry, found := remap.LookupExternalID(doc.ExternalID); !found || entry.Old != doc.Ordinal ||
				entry.New != mapped || entry.OldInBase != beforeLive.fromBase[i] {
				fail("remap entry for external ID 0x%016x is inconsistent", doc.ExternalID)
				continue
			}
			want = mapped
		}
		if got != want {
			fail("external ID 0x%016x has ordinal %d in the candidate, want %d", doc.ExternalID, got, want)
		}
	}
}

func verifyGraveyard(rep *EquivalenceReport, beforeLive, afterLive *liveSet, opts VerifyOptions) {
	rep.GraveyardPreserved = true
	fail := func(format string, args ...any) {
		rep.GraveyardPreserved = false
		rep.failf(format, args...)
	}
	grave := opts.Graveyard
	for i := 1; i < len(grave); i++ {
		if grave[i-1] >= grave[i] {
			fail("graveyard is not strictly ascending at index %d", i)
			return
		}
	}

	// afterLive.docs is ordered ascending by ExternalID from collectLive; fall
	// back to a sorted copy only if a caller constructs an unsorted liveSet.
	liveSorted := true
	for i := 1; i < len(afterLive.docs); i++ {
		if afterLive.docs[i-1].ExternalID > afterLive.docs[i].ExternalID {
			liveSorted = false
			break
		}
	}
	var liveFallback []uint64
	if !liveSorted {
		liveFallback = make([]uint64, len(afterLive.docs))
		for i := range afterLive.docs {
			liveFallback[i] = afterLive.docs[i].ExternalID
		}
		slices.Sort(liveFallback)
	}
	liveLen := len(afterLive.docs)
	liveAt := func(idx int) uint64 {
		if liveSorted {
			return afterLive.docs[idx].ExternalID
		}
		return liveFallback[idx]
	}

	// Linear two-pointer check: graveyard must be disjoint from live.
	li := 0
	for _, extID := range grave {
		for li < liveLen && liveAt(li) < extID {
			li++
		}
		if li < liveLen && liveAt(li) == extID {
			fail("graveyard lists live external ID 0x%016x", extID)
		}
	}

	prevG := opts.PreviousGraveyard
	rem := beforeLive.removed
	if slices.IsSorted(prevG) && slices.IsSorted(rem) {
		// Zero-allocation linear merge-stream check over both sorted inputs.
		pi, ri, gi := 0, 0, 0
		li = 0
		var prevExp uint64
		hasPrevExp := false
		for pi < len(prevG) || ri < len(rem) {
			var extID uint64
			if pi < len(prevG) && (ri >= len(rem) || prevG[pi] <= rem[ri]) {
				extID = prevG[pi]
				pi++
			} else {
				extID = rem[ri]
				ri++
			}
			if hasPrevExp && prevExp == extID {
				continue
			}
			hasPrevExp = true
			prevExp = extID
			for li < liveLen && liveAt(li) < extID {
				li++
			}
			if li < liveLen && liveAt(li) == extID {
				continue
			}
			for gi < len(grave) && grave[gi] < extID {
				gi++
			}
			if gi >= len(grave) || grave[gi] != extID {
				fail("graveyard forgot removed external ID 0x%016x", extID)
			}
		}
		pi, ri = 0, 0
		for _, extID := range grave {
			for pi < len(prevG) && prevG[pi] < extID {
				pi++
			}
			for ri < len(rem) && rem[ri] < extID {
				ri++
			}
			inPrev := pi < len(prevG) && prevG[pi] == extID
			inRem := ri < len(rem) && rem[ri] == extID
			if !inPrev && !inRem {
				fail("graveyard lists external ID 0x%016x that was never removed", extID)
			}
		}
		return
	}

	expected := make([]uint64, 0, len(prevG)+len(rem))
	expected = append(expected, prevG...)
	expected = append(expected, rem...)
	slices.Sort(expected)
	li, gi := 0, 0
	for i, extID := range expected {
		if i > 0 && expected[i-1] == extID {
			continue
		}
		for li < liveLen && liveAt(li) < extID {
			li++
		}
		if li < liveLen && liveAt(li) == extID {
			continue
		}
		for gi < len(grave) && grave[gi] < extID {
			gi++
		}
		if gi >= len(grave) || grave[gi] != extID {
			fail("graveyard forgot removed external ID 0x%016x", extID)
		}
	}
	ei := 0
	for _, extID := range grave {
		for ei < len(expected) && expected[ei] < extID {
			ei++
		}
		if ei >= len(expected) || expected[ei] != extID {
			fail("graveyard lists external ID 0x%016x that was never removed", extID)
		}
	}
}

// vectorValues decodes a stored vector into float64 coordinates.
func vectorValues(v Vector, dst []float64) []float64 {
	dst = dst[:0]
	if sq := v.SQ8; sq != nil {
		for _, code := range sq.Codes {
			dst = append(dst, float64(float32(float64(sq.MinVal)+float64(sq.Scale)*float64(code))))
		}
		return dst
	}
	for _, c := range v.Float32 {
		dst = append(dst, float64(c))
	}
	return dst
}

// exactSearch returns a SearchFunc that scores every stored vector of docs.
// Scores are computed in float64 in coordinate order and ties are broken by
// ascending ExternalID, so the ranking is fully deterministic.
func exactSearch(docs []Doc, dim int, metric deltavec.Metric) SearchFunc {
	type hit struct {
		extID uint64
		score float64
	}
	return func(query []float32, k int) ([]uint64, error) {
		if len(query) != dim {
			return nil, fmt.Errorf("%w: query has %d dimensions, vectors have %d", ErrInvalidOptions, len(query), dim)
		}
		var qNorm float64
		for _, c := range query {
			qNorm += float64(c) * float64(c)
		}
		qNorm = math.Sqrt(qNorm)
		hits := make([]hit, 0, len(docs))
		buf := make([]float64, 0, dim)
		for i := range docs {
			if docs[i].Vector.IsZero() {
				continue
			}
			buf = vectorValues(docs[i].Vector, buf)
			var dot, norm, dist float64
			for j, c := range buf {
				q := float64(query[j])
				dot += q * c
				norm += c * c
				dist += (q - c) * (q - c)
			}
			var score float64
			switch metric {
			case deltavec.MetricL2:
				score = math.Sqrt(dist)
			case deltavec.MetricInnerProduct:
				score = -dot
			case deltavec.MetricDot:
				score = dot
			default:
				cos := 0.0
				if denom := qNorm * math.Sqrt(norm); denom > 0 {
					cos = dot / denom
				}
				if metric == deltavec.MetricCosineSimilarity {
					score = cos
				} else {
					score = 1 - cos
				}
			}
			hits = append(hits, hit{extID: docs[i].ExternalID, score: score})
		}
		higher := metric.HigherIsBetter()
		slices.SortFunc(hits, func(a, b hit) int {
			switch {
			case a.score != b.score && (a.score > b.score) == higher:
				return -1
			case a.score != b.score:
				return 1
			case a.extID < b.extID:
				return -1
			case a.extID > b.extID:
				return 1
			}
			return 0
		})
		out := make([]uint64, 0, min(k, len(hits)))
		for i := 0; i < len(hits) && i < k; i++ {
			out = append(out, hits[i].extID)
		}
		return out, nil
	}
}

func verifyRank(rep *EquivalenceReport, beforeLive, afterLive *liveSet, opts VerifyOptions) error {
	if !opts.Metric.Valid() {
		return fmt.Errorf("%w: unknown metric %d", ErrInvalidOptions, opts.Metric)
	}
	threshold := opts.MinTop10Overlap
	if threshold == 0 {
		threshold = DefaultMinTop10Overlap
	}
	if math.IsNaN(threshold) || threshold < 0 || threshold > 1 {
		return fmt.Errorf("%w: MinTop10Overlap %v outside [0, 1]", ErrInvalidOptions, threshold)
	}
	searchBefore, searchAfter := opts.SearchBefore, opts.SearchAfter
	if searchBefore == nil {
		if beforeLive.quant == delta.QuantNone {
			return fmt.Errorf("%w: rank queries supplied but the source stores no vectors", ErrInvalidOptions)
		}
		searchBefore = exactSearch(beforeLive.docs, int(beforeLive.vectorDim), opts.Metric)
	}
	if searchAfter == nil {
		if afterLive.quant == delta.QuantNone {
			return fmt.Errorf("%w: rank queries supplied but the candidate stores no vectors", ErrInvalidOptions)
		}
		searchAfter = exactSearch(afterLive.docs, int(afterLive.vectorDim), opts.Metric)
	}

	var overlapSum float64
	for qi, query := range opts.Queries {
		head, err := searchBefore(query, rankHead)
		if err != nil {
			return fmt.Errorf("compact: source search for query %d: %w", qi, err)
		}
		tail, err := searchAfter(query, rankTail)
		if err != nil {
			return fmt.Errorf("compact: candidate search for query %d: %w", qi, err)
		}
		head = head[:min(len(head), rankHead)]
		tail = tail[:min(len(tail), rankTail)]
		if len(head) == 0 {
			overlapSum++
			continue
		}
		kept := 0
		for _, extID := range head {
			pos := -1
			for j := len(tail) - 1; j >= 0; j-- {
				if tail[j] == extID {
					pos = j
					break
				}
			}
			if pos < 0 {
				rep.Top10DropsOutsideTop50++
				continue
			}
			if pos < rankHead {
				kept++
			}
		}
		overlapSum += float64(kept) / float64(len(head))
	}
	rep.Queries = len(opts.Queries)
	rep.MeanTop10Overlap = overlapSum / float64(len(opts.Queries))
	rep.RankOK = rep.MeanTop10Overlap >= threshold && rep.Top10DropsOutsideTop50 == 0
	if rep.MeanTop10Overlap < threshold {
		rep.failf("mean top-%d overlap %.4f is below %.4f over %d queries", rankHead, rep.MeanTop10Overlap, threshold, rep.Queries)
	}
	if rep.Top10DropsOutsideTop50 > 0 {
		rep.failf("%d source top-%d results fell outside the candidate top %d", rep.Top10DropsOutsideTop50, rankHead, rankTail)
	}
	return nil
}
