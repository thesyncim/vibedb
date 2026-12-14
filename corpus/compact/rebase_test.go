package compact

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/lexstats"
)

// lateDelta is a segment that arrives while the scenario's three deltas are
// being compacted. It was built on the old base, and it touches documents on
// every path a rebase must handle:
//
//   - it shadows base ordinal 0 (external ID 50, a base document);
//   - it tombstones external ID 5, which was live only in a delta segment and
//     is a base document after the compaction;
//   - it replaces external ID 70, likewise live only in a delta segment;
//   - it adds external ID 90.
//
// Its shadowed term document frequencies are exact for the old side: the only
// old base document it newly shadows is external ID 50.
func lateDelta() tdelta {
	return tdelta{
		seq: 7, tag: "feed", shadow: []uint32{0}, tombs: []uint64{5},
		docs: []tdoc{td(70, 12, 2, "zeta lambda"), td(90, 13, 0, "kappa beta")},
		sdf:  map[string]uint32{"alpha": 1, "beta": 1},
	}
}

// requireSameSegmentContent compares everything two segments store except
// their base generation and the informational SQ8 summary parameters.
func requireSameSegmentContent(t testing.TB, got, want *delta.Segment) {
	t.Helper()
	if got.DeltaSeq() != want.DeltaSeq() || got.SourceTag() != want.SourceTag() || got.DocCount() != want.DocCount() ||
		got.MinOrdinal() != want.MinOrdinal() || got.TotalTokens() != want.TotalTokens() {
		t.Fatalf("segment headers differ: got %+v want %+v", got.Header(), want.Header())
	}
	list := func(s *delta.Segment) (shadows []uint32, tombs []uint64, sdf map[string]uint32) {
		sdf = map[string]uint32{}
		s.ForEachShadowedBaseOrdinal(func(ord uint32) bool { shadows = append(shadows, ord); return true })
		s.ForEachTombstonedExternalID(func(ext uint64) bool { tombs = append(tombs, ext); return true })
		s.ForEachShadowedTermDF(func(term []byte, df uint32) bool { sdf[string(term)] = df; return true })
		return
	}
	gs, gt, gd := list(got)
	ws, wt, wd := list(want)
	if !slices.Equal(gs, ws) || !slices.Equal(gt, wt) || len(gd) != len(wd) {
		t.Fatalf("shadows/tombstones differ: got %v %v %v want %v %v %v", gs, gt, gd, ws, wt, wd)
	}
	for term, df := range wd {
		if gd[term] != df {
			t.Fatalf("shadowed frequency of %q = %d, want %d", term, gd[term], df)
		}
	}
	gotFwd, err := forwardTerms(got)
	if err != nil {
		t.Fatal(err)
	}
	wantFwd, err := forwardTerms(want)
	if err != nil {
		t.Fatal(err)
	}
	for localOrd := range want.DocCount() {
		g, err := segmentDoc(got, localOrd, gotFwd)
		if err != nil {
			t.Fatal(err)
		}
		w, err := segmentDoc(want, localOrd, wantFwd)
		if err != nil {
			t.Fatal(err)
		}
		if g.ExternalID != w.ExternalID || g.Ordinal != w.Ordinal || g.Flags != w.Flags || g.TokenCount != w.TokenCount ||
			!bytes.Equal(g.Payload, w.Payload) || !slices.Equal(g.Terms, w.Terms) || !vectorsEqual(g.Vector, w.Vector) {
			t.Fatalf("document %d differs: got %+v want %+v", localOrd, g, w)
		}
	}
}

func TestRebaseDeltaAcrossCompactionBothDirections(t *testing.T) {
	t.Parallel()

	for _, quant := range allQuantKinds {
		t.Run(quant.String(), func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, quant)
			late := lateDelta()
			lateRaw := buildSegment(t, scenarioBaseGen, quant, late)
			lateSeg := openSegment(t, lateRaw)

			// The compaction that ran without the late segment.
			compacted := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6})
			newBase := openBase(t, compacted.Segment)

			rebasedRaw, sum, err := RebaseDelta(lateSeg, compacted.Remap, WithTargetBase(newBase))
			if err != nil {
				t.Fatalf("RebaseDelta: %v", err)
			}
			if sum.BaseGen != 6 || sum.DeltaSeq != 7 || sum.SourceTag != "feed" || sum.DocCount != 2 ||
				sum.ShadowedBaseCount != 3 || sum.TombstonedExternalIDCount != 1 || sum.MinOrdinal != 6 {
				t.Fatalf("rebased summary: %+v", sum)
			}
			rebased := openSegment(t, rebasedRaw)
			// Ordinal 0 (external ID 50) is ordinal 3 of the compacted base. The
			// compacted-base documents shadowed by ExternalID (5 at ordinal 0 and
			// 70 at ordinal 5) are listed as shadowed ordinals as well.
			if !rebased.IsShadowed(3) || !rebased.IsShadowed(0) || !rebased.IsShadowed(5) ||
				rebased.IsShadowed(1) || !rebased.IsExternalIDShadowed(5) {
				t.Fatal("rebased shadows do not address the compacted base")
			}
			// The segment's own documents keep their order above the base range:
			// 12 -> 6 and 13 -> 7.
			for local, want := range []struct {
				ext uint64
				ord uint32
			}{{70, 6}, {90, 7}} {
				if d, _ := rebased.Doc(uint32(local)); d.ExternalID != want.ext || d.GlobalOrdinal != want.ord {
					t.Fatalf("rebased doc %d = %+v, want ext %d ordinal %d", local, d, want.ext, want.ord)
				}
			}
			// Shadowed frequencies now cover three compacted-base documents: 50
			// (by ordinal), 5 (tombstoned), and 70 (replaced). Before the
			// compaction 5 and 70 lived in delta segments and were not counted.
			wantSDF := map[string]uint32{}
			for _, ext := range []uint64{50, 5, 70} {
				for term := range f.model.live[ext].terms {
					wantSDF[term]++
				}
			}
			if int(rebased.ShadowedTermDFCount()) != len(wantSDF) {
				t.Fatalf("rebased shadowed term count = %d, want %d", rebased.ShadowedTermDFCount(), len(wantSDF))
			}
			for term, df := range wantSDF {
				if got := rebased.ShadowedTermDF(term); got != df {
					t.Fatalf("rebased ShadowedTermDF(%q) = %d, want %d", term, got, df)
				}
			}

			// The rebased view holds exactly the content of the old base plus all
			// four segments.
			fullStack := openStack(t, scenarioBaseGen, append(slices.Clone(f.blobs), lateRaw)...)
			full := View{Base: f.base, Stack: fullStack}
			rebasedStack := openStack(t, 6, rebasedRaw)
			rebasedView := View{Base: newBase, Stack: rebasedStack}
			wantLive, err := collectLive(full, nil)
			if err != nil {
				t.Fatal(err)
			}
			gotLive, err := collectLive(rebasedView, nil)
			if err != nil {
				t.Fatal(err)
			}
			if digestDocs(wantLive.docs) != digestDocs(gotLive.docs) {
				t.Fatal("rebased view content differs from the uncompacted history")
			}

			// Lexical statistics agree even when reconciliation relies only on the
			// rebased segment's shadowed frequencies (no base term enumeration).
			want, err := reconciledValues(full)
			if err != nil {
				t.Fatal(err)
			}
			st := baseStats(newBase)
			st.BaseDocTermsFn = nil
			b, err := lexstats.Reconcile(st, rebasedStack)
			if err != nil {
				t.Fatalf("Reconcile through rebased shadowed frequencies: %v", err)
			}
			sf, err := b.Build()
			if err != nil {
				t.Fatal(err)
			}
			if d := want.diff(statsOf(sf)); d != "" {
				t.Fatalf("lexical statistics drifted across the rebase: %s", d)
			}
			_ = sf.Close()

			// Compacting the rebased view equals compacting the whole history.
			viaRebase := mustCompactToBase(t, rebasedView, BaseOptions{NewBaseGen: 8})
			direct := mustCompactToBase(t, full, BaseOptions{NewBaseGen: 8})
			if !bytes.Equal(viaRebase.Segment, direct.Segment) || !bytes.Equal(viaRebase.Stats, direct.Stats) {
				t.Fatal("compaction after a rebase differs from compaction of the whole history")
			}
			// 5 was removed by the late segment and was live in the first
			// compaction, so only the second graveyard lists it.
			if g := mergeGraveyard(compacted.Graveyard, viaRebase.Graveyard, nil); !slices.Equal(g, direct.Graveyard) {
				t.Fatalf("graveyards disagree: chained %v, direct %v", g, direct.Graveyard)
			}

			// Moving the rebased segment back across the compaction restores the
			// original segment byte for byte.
			restoredRaw, _, err := RebaseDelta(rebased, compacted.Remap.Inverse(),
				WithTargetBase(f.base), WithTargetStack(f.stack))
			if err != nil {
				t.Fatalf("inverse RebaseDelta: %v", err)
			}
			restored := openSegment(t, restoredRaw)
			requireSameSegmentContent(t, restored, lateSeg)
			// The segment-level SQ8 summary is derived from per-vector parameters
			// on a rewrite, so byte identity with a segment quantized from floats
			// holds for the other encodings; SQ8 is byte-stable from then on.
			if quant != delta.QuantSQ8 && !bytes.Equal(restoredRaw, lateRaw) {
				t.Fatal("rebase followed by the inverse rebase did not restore the segment bytes")
			}
			again, _, err := RebaseDelta(restored, compacted.Remap, WithTargetBase(newBase))
			if err != nil || !bytes.Equal(again, rebasedRaw) {
				t.Fatalf("a second forward rebase is not byte-stable (err=%v)", err)
			}
		})
	}
}

// A segment built on the compacted base can address, by ordinal, a document
// that lived in a delta segment before the compaction. Moving it back turns
// that ordinal shadow into an ExternalID tombstone.
func TestInverseRebaseConvertsDeltaResidentShadows(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantSQ8)
	compacted := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6})
	inverse := compacted.Remap.Inverse()
	if !inverse.IsInverse() || inverse.FromGeneration() != 6 || inverse.ToGeneration() != scenarioBaseGen {
		t.Fatalf("inverse generations: %d -> %d", inverse.FromGeneration(), inverse.ToGeneration())
	}

	// On the compacted base: ordinal 0 is external ID 5 (was a delta document),
	// ordinal 5 is external ID 70 (was a delta document), ordinal 2 is external
	// ID 30 (was base ordinal 4).
	onNew := tdelta{seq: 9, tag: "feed", shadow: []uint32{0, 5, 2}, docs: []tdoc{td(70, 6, 3, "zeta mu")}}
	seg := openSegment(t, buildSegment(t, 6, delta.QuantSQ8, onNew))
	backRaw, sum, err := RebaseDelta(seg, inverse)
	if err != nil {
		t.Fatalf("inverse RebaseDelta: %v", err)
	}
	back := openSegment(t, backRaw)
	if sum.BaseGen != scenarioBaseGen || sum.ShadowedBaseCount != 1 || sum.TombstonedExternalIDCount != 1 || sum.ShadowedTermDFCount != 0 {
		t.Fatalf("inverse summary: %+v", sum)
	}
	// 30 stays a base ordinal shadow; 5 becomes a tombstone; 70 is replaced by
	// the segment's own document, which already supersedes it by ExternalID.
	if !back.IsShadowed(4) || !back.IsExternalIDShadowed(5) {
		t.Fatal("inverse rebase lost a shadow")
	}
	var tombs []uint64
	back.ForEachTombstonedExternalID(func(ext uint64) bool { tombs = append(tombs, ext); return true })
	if !slices.Equal(tombs, []uint64{5}) {
		t.Fatalf("inverse tombstones = %v, want [5]", tombs)
	}
	// New ordinal 6 is the first ordinal above the compacted base; it maps to
	// the first ordinal above every live source ordinal (12).
	if d, _ := back.Doc(0); d.ExternalID != 70 || d.GlobalOrdinal != 12 {
		t.Fatalf("inverse doc = %+v, want ext 70 ordinal 12", d)
	}
	// The result stacks on the source generation's own deltas.
	stacked := openStack(t, scenarioBaseGen, append(slices.Clone(f.blobs), backRaw)...)
	live, err := collectLive(View{Base: f.base, Stack: stacked}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var exts []uint64
	for _, d := range live.docs {
		exts = append(exts, d.ExternalID)
	}
	if !slices.Equal(exts, []uint64{10, 50, 60, 70}) {
		t.Fatalf("live IDs after the inverse rebase = %v", exts)
	}
}

func TestRebaseDeltaConflictsFailClosed(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantNone)
	compacted := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6})
	newBase := openBase(t, compacted.Segment)
	good := openSegment(t, buildSegment(t, scenarioBaseGen, delta.QuantNone, lateDelta()))

	if _, _, err := RebaseDelta(nil, compacted.Remap); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil segment = %v", err)
	}
	if _, _, err := RebaseDelta(good, nil); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil remap = %v", err)
	}
	// Built on a generation the remap does not start from.
	foreign := openSegment(t, buildSegment(t, 4, delta.QuantNone, lateDelta()))
	if _, _, err := RebaseDelta(foreign, compacted.Remap); !errors.Is(err, ErrRebaseConflict) {
		t.Fatalf("foreign generation = %v, want ErrRebaseConflict", err)
	}
	// The forward remap cannot be applied to a segment already on the new side.
	if _, _, err := RebaseDelta(good, compacted.Remap.Inverse()); !errors.Is(err, ErrRebaseConflict) {
		t.Fatalf("wrong direction = %v, want ErrRebaseConflict", err)
	}
	// Shadows an ordinal that was already dead when the compaction ran.
	deadShadow := openSegment(t, buildSegment(t, scenarioBaseGen, delta.QuantNone, tdelta{seq: 7, tag: "feed", shadow: []uint32{2}}))
	if _, _, err := RebaseDelta(deadShadow, compacted.Remap); !errors.Is(err, ErrRebaseConflict) {
		t.Fatalf("shadow of a dead ordinal = %v, want ErrRebaseConflict", err)
	}
	// Carries an ordinal inside the range the compaction already mapped.
	inside := openSegment(t, buildSegment(t, scenarioBaseGen, delta.QuantNone, tdelta{seq: 7, tag: "feed", docs: []tdoc{td(91, 7, 0, "x")}}))
	if _, _, err := RebaseDelta(inside, compacted.Remap); !errors.Is(err, ErrRebaseConflict) {
		t.Fatalf("ordinal inside the mapped range = %v, want ErrRebaseConflict", err)
	}
	// Target base or stack on the wrong generation.
	if _, _, err := RebaseDelta(good, compacted.Remap, WithTargetBase(f.base)); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("target base on the source generation = %v, want ErrInvalidOptions", err)
	}
	if _, _, err := RebaseDelta(good, compacted.Remap, WithTargetBase(newBase), WithTargetStack(f.stack)); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("target stack on the source generation = %v, want ErrInvalidOptions", err)
	}
	closed := openSegment(t, buildSegment(t, scenarioBaseGen, delta.QuantNone, lateDelta()))
	_ = closed.Close()
	if _, _, err := RebaseDelta(closed, compacted.Remap); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("closed segment = %v", err)
	}

	// Without a target base the rebased segment carries no shadowed term
	// frequencies, so nothing downstream can trust stale numbers.
	raw, sum, err := RebaseDelta(good, compacted.Remap, nil)
	if err != nil || sum.ShadowedTermDFCount != 0 {
		t.Fatalf("rebase without a target base = (%+v, %v)", sum, err)
	}
	_ = openSegment(t, raw)

	// Several late segments rebase one after another: the second must not count
	// a base document the first already shadows.
	first, _, err := RebaseDelta(good, compacted.Remap, WithTargetBase(newBase))
	if err != nil {
		t.Fatal(err)
	}
	second := openSegment(t, buildSegment(t, scenarioBaseGen, delta.QuantNone,
		tdelta{seq: 8, tag: "feed", shadow: []uint32{4}, tombs: []uint64{70}}))
	firstStack := openStack(t, 6, first)
	secondRaw, _, err := RebaseDelta(second, compacted.Remap, WithTargetBase(newBase), WithTargetStack(firstStack))
	if err != nil {
		t.Fatalf("second RebaseDelta: %v", err)
	}
	secondSeg := openSegment(t, secondRaw)
	// 30 ("delta alpha") is newly shadowed; 70 was already superseded by the
	// first rebased segment, so its terms must not be subtracted twice.
	if secondSeg.ShadowedTermDF("delta") != 1 || secondSeg.ShadowedTermDF("alpha") != 1 || secondSeg.ShadowedTermDF("zeta") != 0 {
		t.Fatalf("second rebased shadowed frequencies: delta=%d alpha=%d zeta=%d",
			secondSeg.ShadowedTermDF("delta"), secondSeg.ShadowedTermDF("alpha"), secondSeg.ShadowedTermDF("zeta"))
	}
	if _, err := collectLive(View{Base: newBase, Stack: openStack(t, 6, first, secondRaw)}, nil); err != nil {
		t.Fatalf("two rebased segments do not stack: %v", err)
	}
}

// When the highest source ordinals belong to dead documents, a segment moved
// back across the compaction must still land above every ordinal the source
// ever assigned, never inside the base range or on a dead document's ordinal.
func TestInverseRebaseNeverReusesAssignedSourceOrdinals(t *testing.T) {
	t.Parallel()

	// Base ordinals 0..2; the delta tombstones the last two base documents and
	// its own only document, so ordinal 0 is the single live source ordinal.
	base, _ := newBase(t, 1, delta.QuantNone, []tdoc{td(10, 0, 0, "a"), td(20, 0, 0, "b"), td(30, 0, 0, "c")})
	d1 := buildSegment(t, 1, delta.QuantNone, tdelta{seq: 1, tag: "feed", tombs: []uint64{20, 30}, docs: []tdoc{td(40, 7, 0, "d")}})
	d2 := buildSegment(t, 1, delta.QuantNone, tdelta{seq: 2, tag: "feed", tombs: []uint64{40}})
	stack := openStack(t, 1, d1, d2)
	res := mustCompactToBase(t, View{Base: base, Stack: stack}, BaseOptions{NewBaseGen: 2})
	if res.Remap.Len() != 1 || res.Remap.SourceOrdinalEnd() != 8 {
		t.Fatalf("remap: len=%d source ordinal end=%d, want 1 and 8", res.Remap.Len(), res.Remap.SourceOrdinalEnd())
	}

	// A segment built on the compacted base (one document, so ordinal 1 is the
	// first free one) moves back to ordinal 8, above the dead ordinal 7 and
	// outside the base range [0, 3).
	onNew := openSegment(t, buildSegment(t, 2, delta.QuantNone, tdelta{seq: 3, tag: "feed", docs: []tdoc{td(50, 1, 0, "e"), td(60, 4, 0, "f")}}))
	backRaw, _, err := RebaseDelta(onNew, res.Remap.Inverse(), WithTargetBase(base), WithTargetStack(stack))
	if err != nil {
		t.Fatalf("inverse RebaseDelta: %v", err)
	}
	back := openSegment(t, backRaw)
	for local, want := range []uint32{8, 11} {
		if d, _ := back.Doc(uint32(local)); d.GlobalOrdinal != want {
			t.Fatalf("doc %d moved back to ordinal %d, want %d", local, d.GlobalOrdinal, want)
		}
	}
	live, err := collectLive(View{Base: base, Stack: openStack(t, 1, d1, d2, backRaw)}, nil)
	if err != nil {
		t.Fatalf("the moved-back segment does not stack on the source generation: %v", err)
	}
	if len(live.docs) != 3 || live.ordinalEnd != 12 {
		t.Fatalf("live docs = %d, ordinal end = %d", len(live.docs), live.ordinalEnd)
	}
	// And forward again it returns to where it started.
	forward, _, err := RebaseDelta(back, res.Remap, WithTargetBase(openBase(t, res.Segment)))
	if err != nil {
		t.Fatal(err)
	}
	requireSameSegmentContent(t, openSegment(t, forward), onNew)

	// The gate checks the recorded source ordinal end.
	wrong, err := newOrdinalRemap(1, 2, res.Remap.Entries(), 3)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := VerifyCompactionEquivalence(View{Base: base, Stack: stack}, View{Base: openBase(t, res.Segment)}, VerifyOptions{Remap: wrong})
	if !errors.Is(err, ErrNotEquivalent) || rep.OrdinalsConsistent {
		t.Fatalf("a remap with an understated source ordinal end passed the gate: (%+v, %v)", rep, err)
	}
}
