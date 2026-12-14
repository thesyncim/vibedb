package compact

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/deltavec"
)

// verifyFails runs the gate and requires it to reject the candidate.
func verifyFails(t *testing.T, before, after View, opts VerifyOptions) *EquivalenceReport {
	t.Helper()
	rep, err := VerifyCompactionEquivalence(before, after, opts)
	if !errors.Is(err, ErrNotEquivalent) {
		t.Fatalf("VerifyCompactionEquivalence = %v, want ErrNotEquivalent (report %+v)", err, rep)
	}
	if rep.OK() || len(rep.Failures) == 0 {
		t.Fatalf("a rejected candidate must list its failures: %+v", rep)
	}
	return rep
}

func TestVerifyRejectsNonEquivalentBaseCandidates(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantSQ8)
	good := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6})
	goodBase := openBase(t, good.Segment)
	want := f.model.sorted()

	// A candidate compacted from a stale stack (the last delta is missing).
	staleView := View{Base: f.base, Stack: openStack(t, scenarioBaseGen, f.blobs[:2]...)}
	stale := mustCompactToBase(t, staleView, BaseOptions{NewBaseGen: 6})
	rep := verifyFails(t, f.view, View{Base: openBase(t, stale.Segment)}, VerifyOptions{Remap: stale.Remap, Stats: stale.Stats})
	if rep.LiveSetEqual || rep.StatsEqual || rep.OrdinalsConsistent {
		t.Fatalf("stale candidate report: %+v", rep)
	}

	// Same documents, one term frequency changed.
	lexDocs := slices.Clone(want)
	lexDocs[2].terms = map[string]uint32{"delta": 1, "alpha": 4}
	rep = verifyFails(t, f.view, View{Base: candidateBase(t, 6, delta.QuantSQ8, lexDocs)}, VerifyOptions{Remap: good.Remap})
	if rep.LexicalEqual || !rep.LiveSetEqual || !rep.OrdinalsConsistent {
		t.Fatalf("lexical tamper report: %+v", rep)
	}

	// Same documents and terms, one stored vector changed.
	vecDocs := slices.Clone(want)
	vecDocs[1].bump = 0.5
	rep = verifyFails(t, f.view, View{Base: candidateBase(t, 6, delta.QuantSQ8, vecDocs)}, VerifyOptions{Remap: good.Remap})
	if rep.VectorsEqual || !rep.LiveSetEqual || !rep.LexicalEqual || !rep.StatsEqual {
		t.Fatalf("vector tamper report: %+v", rep)
	}
	// A candidate that dropped its vectors entirely.
	rep = verifyFails(t, f.view, View{Base: candidateBase(t, 6, delta.QuantNone, want)}, VerifyOptions{Remap: good.Remap})
	if rep.VectorsEqual {
		t.Fatalf("vector-less candidate report: %+v", rep)
	}

	// A payload changed behind an unchanged ExternalID.
	payDocs := slices.Clone(want)
	payDocs[0].ver = 9
	rep = verifyFails(t, f.view, View{Base: candidateBase(t, 6, delta.QuantSQ8, payDocs)}, VerifyOptions{Remap: good.Remap})
	if rep.LiveSetEqual {
		t.Fatalf("payload tamper report: %+v", rep)
	}

	// Ordinal mapping problems.
	for name, remap := range map[string]*OrdinalRemap{
		"missing remap":      nil,
		"inverse remap":      good.Remap.Inverse(),
		"foreign generation": mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 7}).Remap,
		"stale remap":        stale.Remap,
	} {
		rep = verifyFails(t, f.view, View{Base: goodBase}, VerifyOptions{Remap: remap})
		if rep.OrdinalsConsistent || !rep.LiveSetEqual {
			t.Fatalf("%s: report %+v", name, rep)
		}
	}

	// Statistics image problems.
	deltaStats, err := CompactDeltas(f.view, DeltaOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for name, image := range map[string][]byte{
		"stale image":      stale.Stats,
		"garbage":          []byte("not a statistics image"),
		"wrong generation": deltaStats.Stats,
	} {
		rep = verifyFails(t, f.view, View{Base: goodBase}, VerifyOptions{Remap: good.Remap, Stats: image})
		if rep.StatsEqual {
			t.Fatalf("%s: report %+v", name, rep)
		}
	}

	// Graveyard problems. The correct graveyard is [20 40 80].
	for name, grave := range map[string][]uint64{
		"forgot a removed ID": {20, 80},
		"lists a live ID":     {5, 20, 40, 80},
		"invented an ID":      {20, 40, 77, 80},
		"not ascending":       {40, 20, 80},
		"forgot previous":     {20, 40, 80},
	} {
		prev := []uint64(nil)
		if name == "forgot previous" {
			prev = []uint64{3}
		}
		rep = verifyFails(t, f.view, View{Base: goodBase}, VerifyOptions{
			Remap: good.Remap, CheckGraveyard: true, PreviousGraveyard: prev, Graveyard: grave,
		})
		if rep.GraveyardPreserved {
			t.Fatalf("%s: report %+v", name, rep)
		}
	}
	// A previously removed ID that is live again must not be required.
	if _, err := VerifyCompactionEquivalence(f.view, View{Base: goodBase}, VerifyOptions{
		Remap: good.Remap, CheckGraveyard: true, PreviousGraveyard: []uint64{5}, Graveyard: good.Graveyard,
	}); err != nil {
		t.Fatalf("resurrected ID in the previous graveyard: %v", err)
	}

	// Unreadable sides are errors, not gate outcomes.
	if _, err := VerifyCompactionEquivalence(View{}, View{Base: goodBase}, VerifyOptions{}); !errors.Is(err, ErrInvalidOptions) || errors.Is(err, ErrNotEquivalent) {
		t.Fatalf("nil source base = %v", err)
	}
	if _, err := VerifyCompactionEquivalence(f.view, View{}, VerifyOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil candidate base = %v", err)
	}
	var nilReport *EquivalenceReport
	if nilReport.OK() {
		t.Fatal("nil report must not be OK")
	}
}

func TestVerifyRejectsNonEquivalentDeltaCandidates(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantFloat32)
	live := func() []tdoc {
		return []tdoc{f.model.live[5], f.model.live[10], f.model.live[60], f.model.live[70]}
	}
	merged := func(d tdelta) View {
		return View{Base: f.base, Stack: openStack(t, scenarioBaseGen, buildSegment(t, scenarioBaseGen, delta.QuantFloat32, d))}
	}
	exactSDF := map[string]uint32{"alpha": 1, "beta": 2, "gamma": 2}

	// A hand-built merged segment with the right content passes.
	ok := tdelta{seq: 4, tag: "feed", shadow: []uint32{1, 2, 3, 5}, tombs: []uint64{20, 80}, docs: live(), sdf: exactSDF}
	if _, err := VerifyCompactionEquivalence(f.view, merged(ok), VerifyOptions{Queries: rankQueries()}); err != nil {
		t.Fatalf("hand-built merged segment: %v", err)
	}

	// Wrong shadowed term document frequencies: reconciliation that relies on
	// them (no base term enumeration) would drift.
	wrongSDF := ok
	wrongSDF.sdf = map[string]uint32{"alpha": 1, "beta": 1, "gamma": 2}
	rep := verifyFails(t, f.view, merged(wrongSDF), VerifyOptions{})
	if rep.StatsEqual || !rep.LiveSetEqual || !rep.LexicalEqual {
		t.Fatalf("wrong shadowed frequencies report: %+v", rep)
	}
	// Shadowed base documents replaced only by ExternalID, without listing
	// their ordinals, make those frequencies unusable.
	unlisted := ok
	unlisted.shadow = []uint32{2}
	rep = verifyFails(t, f.view, merged(unlisted), VerifyOptions{})
	if rep.StatsEqual || !strings.Contains(strings.Join(rep.Failures, "\n"), "unusable") {
		t.Fatalf("unlisted shadows report: %+v", rep)
	}

	// A delta compaction must not move any document to another ordinal.
	moved := ok
	moved.docs = live()
	moved.docs[3].ord = 40
	rep = verifyFails(t, f.view, merged(moved), VerifyOptions{})
	if rep.OrdinalsConsistent || !rep.LiveSetEqual {
		t.Fatalf("moved ordinal report: %+v", rep)
	}

	// A tombstone that was dropped resurrects a base document.
	dropped := ok
	dropped.tombs = []uint64{80}
	dropped.shadow = []uint32{1, 2, 5}
	dropped.sdf = map[string]uint32{"beta": 2, "gamma": 2}
	rep = verifyFails(t, f.view, merged(dropped), VerifyOptions{})
	if rep.LiveSetEqual || rep.After.LiveSet.Count != rep.Before.LiveSet.Count+1 {
		t.Fatalf("dropped tombstone report: %+v", rep)
	}
}

func TestVerifyRankGate(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantFloat32)
	good := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6})
	after := View{Base: openBase(t, good.Segment)}
	base := VerifyOptions{Remap: good.Remap, Queries: rankQueries()}

	// Every metric ranks both sides identically when the codes are identical.
	for _, metric := range []deltavec.Metric{
		deltavec.MetricCosine, deltavec.MetricL2, deltavec.MetricInnerProduct,
		deltavec.MetricCosineSimilarity, deltavec.MetricDot,
	} {
		opts := base
		opts.Metric = metric
		rep, err := VerifyCompactionEquivalence(f.view, after, opts)
		if err != nil || !rep.RankOK || rep.MeanTop10Overlap != 1 {
			t.Fatalf("metric %s: (%+v, %v)", metric, rep, err)
		}
	}

	seq := func(from, n uint64) []uint64 {
		out := make([]uint64, n)
		for i := range out {
			out[i] = from + uint64(i)
		}
		return out
	}
	fixed := func(ids []uint64) SearchFunc {
		return func(_ []float32, k int) ([]uint64, error) { return ids[:min(k, len(ids))], nil }
	}
	with := func(before, after SearchFunc, threshold float64) VerifyOptions {
		opts := base
		opts.SearchBefore, opts.SearchAfter, opts.MinTop10Overlap = before, after, threshold
		return opts
	}

	// Identical rankings pass.
	rep, err := VerifyCompactionEquivalence(f.view, after, with(fixed(seq(1, 10)), fixed(seq(1, 50)), 0))
	if err != nil || rep.MeanTop10Overlap != 1 || rep.Top10DropsOutsideTop50 != 0 {
		t.Fatalf("identical rankings: (%+v, %v)", rep, err)
	}
	// The whole source top 10 is gone from the candidate top 50.
	rep = verifyFails(t, f.view, after, with(fixed(seq(1, 10)), fixed(seq(100, 50)), 0))
	if rep.RankOK || rep.MeanTop10Overlap != 0 || rep.Top10DropsOutsideTop50 != 10*len(rankQueries()) {
		t.Fatalf("total drop report: %+v", rep)
	}
	// The source top 10 slid to ranks 11..20: still inside the top 50, but the
	// top-10 overlap is zero.
	slid := append(seq(200, 10), seq(1, 40)...)
	rep = verifyFails(t, f.view, after, with(fixed(seq(1, 10)), fixed(slid), 0))
	if rep.RankOK || rep.MeanTop10Overlap != 0 || rep.Top10DropsOutsideTop50 != 0 {
		t.Fatalf("slide report: %+v", rep)
	}
	// One of ten results left the top 50: overlap 0.9 fails the default 0.95,
	// and the single drop fails on its own even with a permissive threshold.
	oneGone := append(seq(1, 9), seq(300, 41)...)
	rep = verifyFails(t, f.view, after, with(fixed(seq(1, 10)), fixed(oneGone), 0))
	if rep.MeanTop10Overlap != 0.9 || rep.Top10DropsOutsideTop50 != len(rankQueries()) {
		t.Fatalf("one-drop report: %+v", rep)
	}
	rep = verifyFails(t, f.view, after, with(fixed(seq(1, 10)), fixed(oneGone), 0.5))
	if rep.RankOK || len(rep.Failures) != 1 {
		t.Fatalf("one-drop report with a permissive threshold: %+v", rep)
	}
	// One of ten results moved to rank 11: overlap 0.9 passes a 0.9 threshold.
	oneMoved := append(append(seq(1, 9), 400), append([]uint64{10}, seq(500, 39)...)...)
	if rep, err = VerifyCompactionEquivalence(f.view, after, with(fixed(seq(1, 10)), fixed(oneMoved), 0.9)); err != nil || !rep.RankOK {
		t.Fatalf("one-moved with threshold 0.9: (%+v, %v)", rep, err)
	}
	verifyFails(t, f.view, after, with(fixed(seq(1, 10)), fixed(oneMoved), 0))
	// An empty source ranking has nothing to lose.
	if rep, err = VerifyCompactionEquivalence(f.view, after, with(fixed(nil), fixed(seq(1, 50)), 0)); err != nil || rep.MeanTop10Overlap != 1 {
		t.Fatalf("empty source ranking: (%+v, %v)", rep, err)
	}

	// Invalid rank options are errors, not gate outcomes.
	boom := errors.New("search failed")
	failing := func([]float32, int) ([]uint64, error) { return nil, boom }
	for name, opts := range map[string]VerifyOptions{
		"threshold above one": with(nil, nil, 1.5),
		"negative threshold":  with(nil, nil, -0.1),
		"unknown metric":      {Remap: good.Remap, Queries: rankQueries(), Metric: deltavec.Metric(99)},
		"wrong dimension":     {Remap: good.Remap, Queries: [][]float32{{1, 2}}},
	} {
		if _, err := VerifyCompactionEquivalence(f.view, after, opts); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("%s: %v, want ErrInvalidOptions", name, err)
		}
	}
	if _, err := VerifyCompactionEquivalence(f.view, after, with(failing, nil, 0)); !errors.Is(err, boom) {
		t.Fatalf("failing source search = %v", err)
	}
	if _, err := VerifyCompactionEquivalence(f.view, after, with(nil, failing, 0)); !errors.Is(err, boom) {
		t.Fatalf("failing candidate search = %v", err)
	}

	// Rank queries need vectors on both sides unless searches are supplied.
	plain := newFixture(t, delta.QuantNone)
	plainRes := mustCompactToBase(t, plain.view, BaseOptions{NewBaseGen: 6})
	plainAfter := View{Base: openBase(t, plainRes.Segment)}
	if _, err := VerifyCompactionEquivalence(plain.view, plainAfter, VerifyOptions{Remap: plainRes.Remap, Queries: rankQueries()}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("rank queries without vectors = %v, want ErrInvalidOptions", err)
	}
	if _, err := VerifyCompactionEquivalence(plain.view, plainAfter, VerifyOptions{
		Remap: plainRes.Remap, Queries: rankQueries(), SearchBefore: fixed(seq(1, 10)),
	}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("candidate without vectors or search = %v, want ErrInvalidOptions", err)
	}
	if _, err := VerifyCompactionEquivalence(plain.view, plainAfter, VerifyOptions{
		Remap: plainRes.Remap, Queries: rankQueries(), SearchBefore: fixed(seq(1, 10)), SearchAfter: fixed(seq(1, 50)),
	}); err != nil {
		t.Fatalf("supplied searches over a vector-less corpus: %v", err)
	}
}

func TestExactSearchOrdersByMetric(t *testing.T) {
	t.Parallel()

	docs := []Doc{
		{ExternalID: 3, Vector: Vector{Float32: []float32{2, 0, 0, 0}}},
		{ExternalID: 1, Vector: Vector{Float32: []float32{1, 0, 0, 0}}},
		{ExternalID: 2, Vector: Vector{Float32: []float32{0, 1, 0, 0}}},
		{ExternalID: 4, Vector: Vector{SQ8: &delta.SQ8Vector{Codes: []byte{0, 0, 0, 0}}}}, // the zero vector
		{ExternalID: 5}, // no vector: never returned
	}
	query := []float32{1, 0, 0, 0}
	for metric, want := range map[deltavec.Metric][]uint64{
		deltavec.MetricL2:               {1, 3, 4, 2},
		deltavec.MetricDot:              {3, 1, 2, 4},
		deltavec.MetricInnerProduct:     {3, 1, 2, 4},
		deltavec.MetricCosine:           {1, 3, 2, 4},
		deltavec.MetricCosineSimilarity: {1, 3, 2, 4},
	} {
		got, err := exactSearch(docs, testDim, metric)(query, 10)
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("%s: got %v (err %v), want %v", metric, got, err, want)
		}
	}
	if got, _ := exactSearch(docs, testDim, deltavec.MetricL2)(query, 2); !slices.Equal(got, []uint64{1, 3}) {
		t.Fatalf("top-2 = %v", got)
	}
	// SQ8 codes are decoded with the stored affine parameters.
	sq := []Doc{
		{ExternalID: 7, Vector: Vector{SQ8: &delta.SQ8Vector{Codes: []byte{255, 0, 0, 0}, MinVal: 0, Scale: 1.0 / 255}}},
		{ExternalID: 8, Vector: Vector{SQ8: &delta.SQ8Vector{Codes: []byte{0, 255, 0, 0}, MinVal: 0, Scale: 1.0 / 255}}},
	}
	if got, _ := exactSearch(sq, testDim, deltavec.MetricL2)(query, 2); !slices.Equal(got, []uint64{7, 8}) {
		t.Fatalf("SQ8 ranking = %v", got)
	}
}

func TestExternalIDCollisionsFailClosed(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantNone)
	// A delta document that reuses external ID 10 for a different identity.
	impostor := td(10, 30, 0, "omega")
	impostor.ident = "id-other"
	clash := buildSegment(t, scenarioBaseGen, delta.QuantNone, tdelta{seq: 9, tag: "feed", docs: []tdoc{impostor}})
	v := View{Base: f.base, Stack: openStack(t, scenarioBaseGen, append(slices.Clone(f.blobs), clash)...)}

	if _, err := CompactToBase(v, BaseOptions{NewBaseGen: 6, Identity: identityOf}); !errors.Is(err, ErrExternalIDCollision) {
		t.Fatalf("CompactToBase = %v, want ErrExternalIDCollision", err)
	}
	if _, err := CompactDeltas(v, DeltaOptions{Identity: identityOf}); !errors.Is(err, ErrExternalIDCollision) {
		t.Fatalf("CompactDeltas = %v, want ErrExternalIDCollision", err)
	}
	// A collision between a delta document and the base document it would
	// replace is found even when no earlier delta touched that ID.
	onlyClash := View{Base: f.base, Stack: openStack(t, scenarioBaseGen, buildSegment(t, scenarioBaseGen, delta.QuantNone,
		tdelta{seq: 1, tag: "feed", docs: []tdoc{func() tdoc { d := td(30, 30, 0, "omega"); d.ident = "id-other"; return d }()}}))}
	if _, err := CompactDeltas(onlyClash, DeltaOptions{Identity: identityOf}); !errors.Is(err, ErrExternalIDCollision) {
		t.Fatalf("CompactDeltas base/delta collision = %v, want ErrExternalIDCollision", err)
	}
	// Without an identity function the 64-bit ID is all there is, so the same
	// input is an ordinary replacement.
	res := mustCompactToBase(t, v, BaseOptions{NewBaseGen: 6})
	if _, err := VerifyCompactionEquivalence(v, View{Base: openBase(t, res.Segment)}, VerifyOptions{Remap: res.Remap}); err != nil {
		t.Fatalf("verify without identity: %v", err)
	}
	// The gate applies the same check to the sides it reads.
	if _, err := VerifyCompactionEquivalence(v, View{Base: openBase(t, res.Segment)}, VerifyOptions{Remap: res.Remap, Identity: identityOf}); !errors.Is(err, ErrExternalIDCollision) || errors.Is(err, ErrNotEquivalent) {
		t.Fatalf("verify with identity = %v, want ErrExternalIDCollision", err)
	}

	// An identity function that fails stops the compaction.
	boom := errors.New("identity unavailable")
	failing := func([]byte) ([]byte, error) { return nil, boom }
	if _, err := CompactToBase(f.view, BaseOptions{NewBaseGen: 6, Identity: failing}); !errors.Is(err, boom) {
		t.Fatalf("failing identity (CompactToBase) = %v", err)
	}
	if _, err := CompactDeltas(f.view, DeltaOptions{Identity: failing}); !errors.Is(err, boom) {
		t.Fatalf("failing identity (CompactDeltas) = %v", err)
	}

	// A base that stores one external ID twice always fails, identity or not.
	dup := memBase{gen: 3, docs: []Doc{{ExternalID: 4, Ordinal: 0}, {ExternalID: 4, Ordinal: 1}}}
	if _, err := CompactToBase(View{Base: dup}, BaseOptions{NewBaseGen: 4}); !errors.Is(err, ErrExternalIDCollision) {
		t.Fatalf("duplicate base external ID = %v, want ErrExternalIDCollision", err)
	}
	// A base whose documents disagree with their own ordinals is malformed.
	skewed := memBase{gen: 3, docs: []Doc{{ExternalID: 4, Ordinal: 7}}}
	if _, err := CompactToBase(View{Base: skewed}, BaseOptions{NewBaseGen: 4}); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("skewed base ordinal = %v, want ErrInvalidBase", err)
	}
	// Any BaseReader works as a compaction input, and a base without a content
	// fingerprint still yields a stable plan digest.
	plain := memBase{gen: 3, docs: []Doc{
		{ExternalID: 9, Ordinal: 0, TokenCount: 2, Payload: []byte("p9"), Terms: []delta.TermFreq{{Term: "a", TF: 2}}},
		{ExternalID: 4, Ordinal: 1, TokenCount: 1, Payload: []byte("p4"), Terms: []delta.TermFreq{{Term: "a", TF: 1}}},
	}}
	one := mustCompactToBase(t, View{Base: plain}, BaseOptions{NewBaseGen: 4})
	two := mustCompactToBase(t, View{Base: plain}, BaseOptions{NewBaseGen: 4})
	if one.PlanDigest != two.PlanDigest || one.Remap.Len() != 2 {
		t.Fatalf("memBase compaction: digests %s / %s", one.PlanDigest, two.PlanDigest)
	}
	if _, err := VerifyCompactionEquivalence(View{Base: plain}, View{Base: openBase(t, one.Segment)}, VerifyOptions{Remap: one.Remap, Stats: one.Stats}); err != nil {
		t.Fatalf("verify memBase compaction: %v", err)
	}
}
