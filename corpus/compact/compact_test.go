package compact

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/lexstats"
)

func mustCompactToBase(t testing.TB, v View, opts BaseOptions) *BaseResult {
	t.Helper()
	res, err := CompactToBase(v, opts)
	if err != nil {
		t.Fatalf("CompactToBase: %v", err)
	}
	return res
}

func checkStatsImage(t testing.TB, image []byte, m *model, baseGen uint64) {
	t.Helper()
	sf, err := lexstats.OpenBytes(image)
	if err != nil {
		t.Fatalf("lexstats.OpenBytes: %v", err)
	}
	defer func() { _ = sf.Close() }()
	wantDF, wantTotal := m.df()
	if sf.BaseGen() != baseGen || sf.LiveDocCount() != uint64(len(m.live)) || sf.LiveTotalDocLen() != wantTotal ||
		sf.VocabSize() != uint64(len(wantDF)) {
		t.Fatalf("stats header: gen=%d docs=%d total=%d vocab=%d, want gen=%d docs=%d total=%d vocab=%d",
			sf.BaseGen(), sf.LiveDocCount(), sf.LiveTotalDocLen(), sf.VocabSize(),
			baseGen, len(m.live), wantTotal, len(wantDF))
	}
	for term, df := range wantDF {
		if got := sf.DFByTerm(term); got != df {
			t.Fatalf("DF(%q) = %d, want %d", term, got, df)
		}
	}
}

func TestCompactToBaseMatchesOracle(t *testing.T) {
	t.Parallel()

	for _, quant := range allQuantKinds {
		t.Run(quant.String(), func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, quant)
			res := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6, PreviousGraveyard: []uint64{3, 20}})

			if res.SourceBaseGen != scenarioBaseGen || res.SourceDeltaSeq != 4 || res.BaseGen != 6 {
				t.Fatalf("result generations: %+v", res)
			}
			if res.Summary.TombstoneCount != 0 || res.Summary.DeltaSeq != 0 || res.Summary.BaseGen != 6 ||
				res.Summary.SourceTag != "feed" || res.Summary.MinOrdinal != 0 {
				t.Fatalf("compacted base summary: %+v", res.Summary)
			}
			newBase := openBase(t, res.Segment)
			if err := newBase.seg.VerifyIntegrity(); err != nil {
				t.Fatalf("compacted base integrity: %v", err)
			}

			// Canonical order: ascending ExternalID with dense ordinals, and every
			// document identical to the oracle and to its stored source vector.
			want := f.model.sorted()
			if int(newBase.DocCount()) != len(want) {
				t.Fatalf("compacted base has %d docs, want %d", newBase.DocCount(), len(want))
			}
			srcVec := sourceVectors(t, f)
			wantOld := map[uint64]uint32{}
			for i, w := range want {
				doc, err := newBase.Doc(uint32(i))
				if err != nil {
					t.Fatal(err)
				}
				if doc.Ordinal != uint32(i) {
					t.Fatalf("doc %d ordinal = %d", i, doc.Ordinal)
				}
				checkDocMatchesModel(t, doc, w, srcVec[w.ext], quant)
				wantOld[w.ext] = w.ord
			}

			// Old-to-new ordinal remap.
			wantEntries := []RemapEntry{
				{Old: 0, New: 3, ExternalID: 50, OldInBase: true},
				{Old: 4, New: 2, ExternalID: 30, OldInBase: true},
				{Old: 6, New: 1, ExternalID: 10},
				{Old: 8, New: 5, ExternalID: 70},
				{Old: 9, New: 4, ExternalID: 60},
				{Old: 11, New: 0, ExternalID: 5},
			}
			if got := res.Remap.Entries(); !slices.Equal(got, wantEntries) {
				t.Fatalf("remap entries = %+v, want %+v", got, wantEntries)
			}
			for ext, old := range wantOld {
				mapped, gotExt, inBase, ok := res.Remap.Map(old)
				if !ok || gotExt != ext || !inBase {
					t.Fatalf("Map(%d) = (%d, %d, %v, %v)", old, mapped, gotExt, inBase, ok)
				}
				if doc, _ := newBase.Doc(mapped); doc.ExternalID != ext {
					t.Fatalf("Map(%d) lands on external ID %d, want %d", old, doc.ExternalID, ext)
				}
			}
			for _, dead := range []uint32{1, 2, 3, 5, 7, 10} {
				if _, _, _, ok := res.Remap.Map(dead); ok {
					t.Fatalf("Map(%d) resolved a document that is not live", dead)
				}
			}

			// Graveyard: everything removed (previous graveyard included) that is
			// not live. 20 is in both sources; 3 comes only from the previous one.
			wantGrave := append([]uint64{3}, f.model.graveyard()...)
			if !slices.Equal(res.Graveyard, wantGrave) {
				t.Fatalf("graveyard = %v, want %v", res.Graveyard, wantGrave)
			}

			checkStatsImage(t, res.Stats, f.model, 6)
			if res.StatsSummary.DocCount != uint64(len(want)) || res.Digests.LiveSet.Count != uint64(len(want)) {
				t.Fatalf("summary doc counts: stats=%d digest=%d", res.StatsSummary.DocCount, res.Digests.LiveSet.Count)
			}
			wantVectors := uint64(len(want))
			if quant == delta.QuantNone {
				wantVectors = 0
			}
			if res.Digests.Vectors.Count != wantVectors {
				t.Fatalf("vector digest count = %d, want %d", res.Digests.Vectors.Count, wantVectors)
			}

			// The gate passes on the reopened artifacts.
			vopts := VerifyOptions{
				Remap: res.Remap, Stats: res.Stats, Identity: identityOf,
				CheckGraveyard: true, PreviousGraveyard: []uint64{3, 20}, Graveyard: res.Graveyard,
			}
			if quant != delta.QuantNone {
				vopts.Queries = rankQueries()
			}
			rep, err := VerifyCompactionEquivalence(f.view, View{Base: newBase}, vopts)
			if err != nil {
				t.Fatalf("VerifyCompactionEquivalence: %v (%v)", err, rep.Failures)
			}
			if !rep.OK() || !rep.LiveSetEqual || !rep.LexicalEqual || !rep.VectorsEqual || !rep.StatsEqual ||
				!rep.OrdinalsConsistent || !rep.GraveyardPreserved || rep.LiveDocs != uint64(len(want)) {
				t.Fatalf("report: %+v", rep)
			}
			if quant != delta.QuantNone && (!rep.RankOK || rep.MeanTop10Overlap != 1 || rep.Top10DropsOutsideTop50 != 0 || rep.Queries != 5) {
				t.Fatalf("rank report: %+v", rep)
			}
			if rep.Before != rep.After || rep.After != res.Digests {
				t.Fatalf("digests disagree: before=%+v after=%+v result=%+v", rep.Before, rep.After, res.Digests)
			}
		})
	}
}

// The compacted base is a pure function of the live content: it does not
// depend on arrival order, on source ordinals, or on how many times the same
// inputs are compacted.
func TestCompactToBaseIsDeterministicAndOrderIndependent(t *testing.T) {
	t.Parallel()

	for _, quant := range allQuantKinds {
		t.Run(quant.String(), func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, quant)
			first := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6})
			second := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 6})
			if !bytes.Equal(first.Segment, second.Segment) || !bytes.Equal(first.Stats, second.Stats) ||
				first.PlanDigest != second.PlanDigest || first.Summary.SHA256 != second.Summary.SHA256 {
				t.Fatal("two runs over the same inputs produced different output")
			}
			if other := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 7}); other.PlanDigest == first.PlanDigest {
				t.Fatal("plan digest ignores the target generation")
			}

			// The same logical history with a different base order, different
			// document order inside each delta, and different source ordinals.
			baseDocs, deltas := scenario()
			perm := []int{3, 5, 0, 4, 1, 2}
			shuffled := make([]tdoc, len(baseDocs))
			newOrdOf := map[uint64]uint32{}
			for i, src := range perm {
				shuffled[i] = baseDocs[src]
				newOrdOf[baseDocs[src].ext] = uint32(i)
			}
			deltas[0].shadow = []uint32{newOrdOf[40]}
			for di := range deltas {
				slices.Reverse(deltas[di].docs)
				for i := range deltas[di].docs {
					deltas[di].docs[i].ord += 100
				}
			}
			base2, _ := newBase(t, scenarioBaseGen, quant, shuffled)
			var blobs [][]byte
			for _, d := range deltas {
				blobs = append(blobs, buildSegment(t, scenarioBaseGen, quant, d))
			}
			reordered := mustCompactToBase(t, View{Base: base2, Stack: openStack(t, scenarioBaseGen, blobs...)}, BaseOptions{NewBaseGen: 6})
			if !bytes.Equal(first.Segment, reordered.Segment) || !bytes.Equal(first.Stats, reordered.Stats) {
				t.Fatal("compacted base depends on arrival order or on source ordinals")
			}
			if first.Digests != reordered.Digests || !slices.Equal(first.Graveyard, reordered.Graveyard) {
				t.Fatal("digests or graveyard depend on arrival order")
			}

			// Closure: the compacted base is itself a valid compaction input, and
			// compacting it again with no deltas changes nothing but the generation.
			next := mustCompactToBase(t, View{Base: openBase(t, first.Segment)}, BaseOptions{NewBaseGen: 9, PreviousGraveyard: first.Graveyard})
			if next.Digests != first.Digests || !slices.Equal(next.Graveyard, first.Graveyard) {
				t.Fatal("recompacting a compacted base changed its content")
			}
			for _, e := range next.Remap.Entries() {
				if e.Old != e.New || !e.OldInBase {
					t.Fatalf("recompaction remap is not the identity: %+v", e)
				}
			}
		})
	}
}

func TestCompactToBaseRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantSQ8)
	if _, err := CompactToBase(View{}, BaseOptions{NewBaseGen: 6}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil base = %v", err)
	}
	for _, gen := range []uint64{0, scenarioBaseGen} {
		if _, err := CompactToBase(f.view, BaseOptions{NewBaseGen: gen}); !errors.Is(err, ErrInvalidOptions) {
			t.Fatalf("NewBaseGen %d = %v, want ErrInvalidOptions", gen, err)
		}
	}
	if _, err := CompactToBase(f.view, BaseOptions{NewBaseGen: 6, PreviousGraveyard: []uint64{9, 3}}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("unsorted previous graveyard = %v", err)
	}
	if _, err := CompactToBase(f.view, BaseOptions{NewBaseGen: 6, SourceTag: "bad\x01tag"}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("invalid source tag = %v", err)
	}

	// A stack built for another base generation.
	foreign := openStack(t, 4, buildSegment(t, 4, delta.QuantSQ8, tdelta{seq: 1, tag: "feed", docs: []tdoc{td(99, 50, 0, "x")}}))
	if _, err := CompactToBase(View{Base: f.base, Stack: foreign}, BaseOptions{NewBaseGen: 6}); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("foreign stack = %v, want ErrInvalidBase", err)
	}
	// A stack whose vector encoding disagrees with the base.
	mixed := openStack(t, scenarioBaseGen, buildSegment(t, scenarioBaseGen, delta.QuantFloat32, tdelta{seq: 1, tag: "feed", docs: []tdoc{td(99, 50, 0, "x")}}))
	if _, err := CompactToBase(View{Base: f.base, Stack: mixed}, BaseOptions{NewBaseGen: 6}); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("mixed vector encodings = %v, want ErrInvalidBase", err)
	}
	if _, err := CompactDeltas(View{Base: f.base, Stack: mixed}, DeltaOptions{}); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("CompactDeltas mixed vector encodings = %v, want ErrInvalidBase", err)
	}
	// A closed stack.
	closed, err := delta.OpenStackBytes(f.blobs, delta.WithExpectedBaseGen(scenarioBaseGen))
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.Close()
	if _, err := CompactToBase(View{Base: f.base, Stack: closed}, BaseOptions{NewBaseGen: 6}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("closed stack = %v, want ErrInvalidOptions", err)
	}

	// A live delta document whose ordinal falls inside the base ordinal range.
	clash := openStack(t, scenarioBaseGen, buildSegment(t, scenarioBaseGen, delta.QuantSQ8,
		tdelta{seq: 1, tag: "feed", docs: []tdoc{td(99, 3, 0, "x")}}))
	if _, err := CompactToBase(View{Base: f.base, Stack: clash}, BaseOptions{NewBaseGen: 6}); !errors.Is(err, ErrOrdinalConflict) {
		t.Fatalf("delta ordinal inside base range = %v, want ErrOrdinalConflict", err)
	}
	if _, err := CompactDeltas(View{Base: f.base, Stack: clash}, DeltaOptions{}); !errors.Is(err, ErrOrdinalConflict) {
		t.Fatalf("CompactDeltas delta ordinal inside base range = %v, want ErrOrdinalConflict", err)
	}
}

func TestNewSegmentBaseRejectsNonBaseSegments(t *testing.T) {
	t.Parallel()

	if _, err := NewSegmentBase(nil); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("nil segment = %v", err)
	}
	withTomb := openSegment(t, buildSegment(t, 1, delta.QuantNone, tdelta{tombs: []uint64{4}}))
	if _, err := NewSegmentBase(withTomb); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("segment with tombstones = %v", err)
	}
	withSeq := openSegment(t, buildSegment(t, 1, delta.QuantNone, tdelta{seq: 2, docs: []tdoc{td(1, 0, 0, "a")}}))
	if _, err := NewSegmentBase(withSeq); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("segment with a delta sequence = %v", err)
	}
	sparse := openSegment(t, buildSegment(t, 1, delta.QuantNone, tdelta{docs: []tdoc{td(1, 0, 0, "a"), td(2, 5, 0, "b")}}))
	if _, err := NewSegmentBase(sparse); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("segment with sparse ordinals = %v", err)
	}
	closed := openSegment(t, buildSegment(t, 1, delta.QuantNone, tdelta{docs: []tdoc{td(1, 0, 0, "a")}}))
	_ = closed.Close()
	if _, err := NewSegmentBase(closed); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("closed segment = %v", err)
	}

	base, _ := newBase(t, 3, delta.QuantSQ8, []tdoc{td(8, 0, 0, "a b"), td(2, 0, 0, "b")})
	if base.Gen() != 3 || base.DocCount() != 2 || base.VectorDim() != testDim || base.QuantKind() != delta.QuantSQ8 || base.TotalTokens() != 3 {
		t.Fatalf("base accessors: gen=%d docs=%d dim=%d quant=%s tokens=%d",
			base.Gen(), base.DocCount(), base.VectorDim(), base.QuantKind(), base.TotalTokens())
	}
	if ext, tokens, err := base.DocMeta(1); err != nil || ext != 2 || tokens != 1 {
		t.Fatalf("DocMeta(1) = (%d, %d, %v)", ext, tokens, err)
	}
	if _, _, err := base.DocMeta(9); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("DocMeta(out of range) = %v", err)
	}
	if _, err := base.Doc(9); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("Doc(out of range) = %v", err)
	}
	if ord, ok := base.LookupExternalID(8); !ok || ord != 0 {
		t.Fatalf("LookupExternalID(8) = (%d, %v)", ord, ok)
	}
	var terms []string
	base.ForEachTerm(func(term string, df uint64) bool {
		terms = append(terms, term)
		return len(terms) < 1
	})
	if !slices.Equal(terms, []string{"a"}) {
		t.Fatalf("ForEachTerm early stop visited %v", terms)
	}
}

// A corpus whose whole content still lives in deltas, including a document
// that owns global ordinal 0.
func TestEmptyBaseAndOrdinalZero(t *testing.T) {
	t.Parallel()

	base := EmptyBase(1, testDim, delta.QuantFloat32)
	if base.Gen() != 1 || base.DocCount() != 0 || base.VectorDim() != testDim ||
		base.QuantKind() != delta.QuantFloat32 || base.TotalTokens() != 0 {
		t.Fatal("EmptyBase accessors")
	}
	if _, err := base.Doc(0); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("EmptyBase.Doc = %v", err)
	}
	if _, _, err := base.DocMeta(0); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("EmptyBase.DocMeta = %v", err)
	}
	if _, ok := base.LookupExternalID(1); ok {
		t.Fatal("EmptyBase.LookupExternalID found a document")
	}
	base.ForEachTerm(func(string, uint64) bool { t.Fatal("EmptyBase has terms"); return false })

	d1 := tdelta{seq: 1, tag: "feed", docs: []tdoc{td(30, 0, 0, "a b"), td(10, 1, 0, "b")}}
	d2 := tdelta{seq: 2, tag: "feed", tombs: []uint64{10}, docs: []tdoc{td(20, 2, 0, "c")}}
	stack := openStack(t, 1, buildSegment(t, 1, delta.QuantFloat32, d1), buildSegment(t, 1, delta.QuantFloat32, d2))
	v := View{Base: base, Stack: stack}
	m := newModel(nil, d1, d2)

	merged, err := CompactDeltas(v, DeltaOptions{})
	if err != nil {
		t.Fatalf("CompactDeltas: %v", err)
	}
	seg := openSegment(t, merged.Segment)
	if d, _ := seg.Doc(1); d.ExternalID != 30 || d.GlobalOrdinal != 0 {
		t.Fatalf("merged doc for external ID 30 = %+v, want global ordinal 0", d)
	}
	mergedStack := openStack(t, 1, merged.Segment)
	if _, err := VerifyCompactionEquivalence(v, View{Base: base, Stack: mergedStack}, VerifyOptions{Stats: merged.Stats, Queries: rankQueries()}); err != nil {
		t.Fatalf("verify merged deltas over an empty base: %v", err)
	}

	res := mustCompactToBase(t, v, BaseOptions{NewBaseGen: 2})
	newBase := openBase(t, res.Segment)
	want := m.sorted()
	if int(newBase.DocCount()) != len(want) || !slices.Equal(res.Graveyard, []uint64{10}) {
		t.Fatalf("compacted empty-base corpus: docs=%d graveyard=%v", newBase.DocCount(), res.Graveyard)
	}
	if mapped, ext, _, ok := res.Remap.Map(0); !ok || ext != 30 || mapped != 1 {
		t.Fatalf("Map(0) = (%d, %d, %v)", mapped, ext, ok)
	}
	if _, err := VerifyCompactionEquivalence(v, View{Base: newBase}, VerifyOptions{
		Remap: res.Remap, Stats: res.Stats, CheckGraveyard: true, Graveyard: res.Graveyard,
	}); err != nil {
		t.Fatalf("verify compaction of an empty-base corpus: %v", err)
	}

	// Compacting nothing yields a valid empty base.
	empty := mustCompactToBase(t, View{Base: base}, BaseOptions{NewBaseGen: 2})
	if empty.Remap.Len() != 0 || empty.Digests.LiveSet.Count != 0 || openBase(t, empty.Segment).DocCount() != 0 {
		t.Fatalf("empty compaction: %+v", empty.Digests)
	}
}

func TestCompactDeltasMatchesOracle(t *testing.T) {
	t.Parallel()

	for _, quant := range allQuantKinds {
		t.Run(quant.String(), func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, quant)
			res, err := CompactDeltas(f.view, DeltaOptions{Identity: identityOf})
			if err != nil {
				t.Fatalf("CompactDeltas: %v", err)
			}
			if res.BaseGen != scenarioBaseGen || res.FirstDeltaSeq != 1 || res.DeltaSeq != 4 ||
				res.MergedSegments != 3 || res.DroppedDocs != 2 {
				t.Fatalf("result: %+v", res)
			}
			s := res.Summary
			if s.BaseGen != scenarioBaseGen || s.DeltaSeq != 4 || s.SourceTag != "feed" || s.DocCount != 4 ||
				s.ShadowedBaseCount != 4 || s.TombstonedExternalIDCount != 2 || s.MinOrdinal != 6 {
				t.Fatalf("merged summary: %+v", s)
			}
			seg := openSegment(t, res.Segment)
			if err := seg.VerifyIntegrity(); err != nil {
				t.Fatal(err)
			}

			// Live delta documents in ExternalID order with unchanged ordinals.
			srcVec := sourceVectors(t, f)
			wantExt := []uint64{5, 10, 60, 70}
			fwd, err := forwardTerms(seg)
			if err != nil {
				t.Fatal(err)
			}
			for i, ext := range wantExt {
				doc, err := segmentDoc(seg, uint32(i), fwd)
				if err != nil {
					t.Fatal(err)
				}
				want := f.model.live[ext]
				if doc.Ordinal != want.ord {
					t.Fatalf("merged doc %d ordinal = %d, want %d", ext, doc.Ordinal, want.ord)
				}
				checkDocMatchesModel(t, doc, want, srcVec[ext], quant)
			}
			// Tombstones still in force (60 was resurrected), and the complete set
			// of shadowed base ordinals: 2 was listed by ordinal; 1 (10) and 5 (60)
			// are replaced and 3 (20) is tombstoned by ExternalID.
			var tombs []uint64
			seg.ForEachTombstonedExternalID(func(ext uint64) bool { tombs = append(tombs, ext); return true })
			var shadows []uint32
			seg.ForEachShadowedBaseOrdinal(func(ord uint32) bool { shadows = append(shadows, ord); return true })
			if !slices.Equal(tombs, []uint64{20, 80}) || !slices.Equal(shadows, []uint32{1, 2, 3, 5}) {
				t.Fatalf("merged tombstones = %v, shadowed ordinals = %v", tombs, shadows)
			}

			// Shadowed term document frequencies are exact over the deduplicated
			// set of shadowed base documents: 10, 20, 40, and 60.
			wantSDF := map[string]uint32{}
			for _, ext := range []uint64{10, 20, 40, 60} {
				for _, d := range f.docs {
					if d.ext == ext {
						for term := range d.terms {
							wantSDF[term]++
						}
					}
				}
			}
			if int(seg.ShadowedTermDFCount()) != len(wantSDF) {
				t.Fatalf("shadowed term count = %d, want %d", seg.ShadowedTermDFCount(), len(wantSDF))
			}
			for term, df := range wantSDF {
				if got := seg.ShadowedTermDF(term); got != df {
					t.Fatalf("ShadowedTermDF(%q) = %d, want %d", term, got, df)
				}
			}

			checkStatsImage(t, res.Stats, f.model, scenarioBaseGen)

			// The gate passes with ordinals unchanged.
			mergedStack := openStack(t, scenarioBaseGen, res.Segment)
			vopts := VerifyOptions{Stats: res.Stats, Identity: identityOf}
			if quant != delta.QuantNone {
				vopts.Queries = rankQueries()
			}
			rep, err := VerifyCompactionEquivalence(f.view, View{Base: f.base, Stack: mergedStack}, vopts)
			if err != nil {
				t.Fatalf("VerifyCompactionEquivalence: %v (%v)", err, rep.Failures)
			}
			if !rep.OrdinalsConsistent || !rep.StatsEqual || !rep.LiveSetEqual {
				t.Fatalf("report: %+v", rep)
			}

			// Determinism.
			again, err := CompactDeltas(f.view, DeltaOptions{})
			if err != nil || !bytes.Equal(again.Segment, res.Segment) || !bytes.Equal(again.Stats, res.Stats) || again.PlanDigest != res.PlanDigest {
				t.Fatalf("second run differs (err=%v)", err)
			}

			// A later delta stacks on the merged segment, and a base compaction of
			// (merged + later) is byte-identical to one of (all originals + later).
			later := tdelta{seq: 5, tag: "feed", shadow: []uint32{0}, tombs: []uint64{5}, docs: []tdoc{td(90, 12, 0, "kappa beta")}}
			laterRaw := buildSegment(t, scenarioBaseGen, quant, later)
			viaMerged := mustCompactToBase(t, View{Base: f.base, Stack: openStack(t, scenarioBaseGen, res.Segment, laterRaw)}, BaseOptions{NewBaseGen: 6})
			direct := mustCompactToBase(t, View{Base: f.base, Stack: openStack(t, scenarioBaseGen, append(slices.Clone(f.blobs), laterRaw)...)}, BaseOptions{NewBaseGen: 6})
			if !bytes.Equal(viaMerged.Segment, direct.Segment) || !bytes.Equal(viaMerged.Stats, direct.Stats) ||
				!slices.Equal(viaMerged.Graveyard, direct.Graveyard) || !slices.Equal(viaMerged.Remap.Entries(), direct.Remap.Entries()) {
				t.Fatal("compacting through a merged delta differs from compacting the original deltas")
			}
		})
	}
}

func TestCompactDeltasOptions(t *testing.T) {
	t.Parallel()

	f := newFixture(t, delta.QuantNone)
	if _, err := CompactDeltas(View{Base: f.base}, DeltaOptions{}); !errors.Is(err, ErrNothingToCompact) {
		t.Fatalf("nil stack = %v, want ErrNothingToCompact", err)
	}
	if _, err := CompactDeltas(View{Base: f.base, Stack: openStack(t, scenarioBaseGen)}, DeltaOptions{}); !errors.Is(err, ErrNothingToCompact) {
		t.Fatalf("empty stack = %v, want ErrNothingToCompact", err)
	}
	if _, err := CompactDeltas(View{Stack: f.stack}, DeltaOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil base = %v, want ErrInvalidOptions", err)
	}

	// Mixed source tags need an explicit tag for the merged segment.
	a := buildSegment(t, scenarioBaseGen, delta.QuantNone, tdelta{seq: 1, tag: "feed-a", docs: []tdoc{td(71, 20, 0, "x")}})
	b := buildSegment(t, scenarioBaseGen, delta.QuantNone, tdelta{seq: 2, tag: "feed-b", docs: []tdoc{td(72, 21, 0, "y")}})
	mixed := View{Base: f.base, Stack: openStack(t, scenarioBaseGen, a, b)}
	if _, err := CompactDeltas(mixed, DeltaOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("mixed tags without SourceTag = %v, want ErrInvalidOptions", err)
	}
	res, err := CompactDeltas(mixed, DeltaOptions{SourceTag: "merged"})
	if err != nil || res.Summary.SourceTag != "merged" || res.Summary.DocCount != 2 {
		t.Fatalf("mixed tags with SourceTag = (%+v, %v)", res, err)
	}
	if _, err := CompactDeltas(mixed, DeltaOptions{SourceTag: "bad\x02"}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("invalid SourceTag = %v, want ErrInvalidOptions", err)
	}
	// A base compaction of a mixed-tag stack leaves the header tag empty.
	if base := mustCompactToBase(t, mixed, BaseOptions{NewBaseGen: 6}); base.Summary.SourceTag != "" {
		t.Fatalf("mixed-tag base compaction tag = %q, want empty", base.Summary.SourceTag)
	}
}

func TestGraphLevelIsDeterministicAndBounded(t *testing.T) {
	t.Parallel()

	const m, maxLevel, n = 16, 6, 20000
	var levels [maxLevel + 1]int
	for ext := uint64(0); ext < n; ext++ {
		lvl := GraphLevel(ext, 42, m, maxLevel)
		if lvl < 0 || lvl > maxLevel || lvl != GraphLevel(ext, 42, m, maxLevel) {
			t.Fatalf("GraphLevel(%d) = %d is out of range or unstable", ext, lvl)
		}
		levels[lvl]++
	}
	// About 1/m of the documents sit above level 0.
	if above := n - levels[0]; above < n/m/2 || above > n/m*2 {
		t.Fatalf("level distribution is off: %v", levels)
	}
	differs := 0
	for ext := uint64(0); ext < 1000; ext++ {
		if GraphLevel(ext, 1, 2, 30) != GraphLevel(ext, 2, 2, 30) {
			differs++
		}
	}
	if differs == 0 {
		t.Fatal("the seed has no effect on graph levels")
	}
	if GraphLevel(7, 1, 1, 5) != 0 || GraphLevel(7, 1, 16, 0) != 0 {
		t.Fatal("degenerate parameters must yield level 0")
	}
}
