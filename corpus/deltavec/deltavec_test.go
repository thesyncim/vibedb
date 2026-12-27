package deltavec

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/hnsw"
)

func allMetrics() []Metric {
	return []Metric{
		MetricCosine,
		MetricL2,
		MetricInnerProduct,
		MetricCosineSimilarity,
		MetricDot,
	}
}

func makeRandVec(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = float32(rng.NormFloat64())
	}
	return v
}

func exactScoreOracle(q, v []float32, m Metric) float32 {
	var dot, nq, nv, l2 float64
	for i := range q {
		fq := float64(q[i])
		fv := float64(v[i])
		dot += fq * fv
		nq += fq * fq
		nv += fv * fv
		d := fq - fv
		l2 += d * d
	}
	switch m {
	case MetricCosine:
		if nq <= 0 || nv <= 0 {
			return 1
		}
		cos := dot / math.Sqrt(nq*nv)
		if cos > 1 {
			cos = 1
		} else if cos < -1 {
			cos = -1
		}
		d := float32(1 - cos)
		if d < 0 {
			return 0
		}
		return normalizeF32Zero(d)
	case MetricCosineSimilarity:
		if nq <= 0 || nv <= 0 {
			return 0
		}
		cos := dot / math.Sqrt(nq*nv)
		if cos > 1 {
			cos = 1
		} else if cos < -1 {
			cos = -1
		}
		return normalizeF32Zero(float32(cos))
	case MetricL2:
		if l2 <= 0 {
			return 0
		}
		return normalizeF32Zero(float32(math.Sqrt(l2)))
	case MetricInnerProduct:
		return normalizeF32Zero(float32(-dot))
	case MetricDot:
		return normalizeF32Zero(float32(dot))
	default:
		panic("unexpected metric")
	}
}

func quantizeRoundTripSQ8(src []float32) []float32 {
	b, err := delta.NewBuilder(1, 1, delta.BuilderConfig{
		VectorDim: uint16(len(src)),
		QuantKind: delta.QuantSQ8,
	})
	if err != nil {
		panic(err)
	}
	if err := b.AddDoc(delta.DeltaDocInput{ExternalID: 1, Vector: src}); err != nil {
		panic(err)
	}
	raw, _, err := b.BuildBytes()
	if err != nil {
		panic(err)
	}
	seg, err := delta.OpenBytes(raw)
	if err != nil {
		panic(err)
	}
	defer func() { _ = seg.Close() }()
	out, ok := seg.VectorFloat32Into(0, nil)
	if !ok {
		panic("VectorFloat32Into failed")
	}
	return out
}

func buildDeltaBytes(t *testing.T, baseGen, seq uint64, cfg delta.BuilderConfig, fill func(*delta.Builder)) []byte {
	t.Helper()
	b, err := delta.NewBuilder(baseGen, seq, cfg)
	if err != nil {
		t.Fatalf("NewBuilder(seq=%d): %v", seq, err)
	}
	fill(b)
	raw, _, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes(seq=%d): %v", seq, err)
	}
	return raw
}

func TestExactEquivalenceBasePlus3StackedDeltas(t *testing.T) {
	const (
		baseGen  = uint64(42)
		dim      = 64
		baseDocs = 120
	)

	for _, quant := range []delta.QuantKind{delta.QuantFloat32, delta.QuantSQ8} {
		t.Run(quant.String(), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1001, uint64(quant)+7))

			// Base corpus documents: ordinals [0..baseDocs), ExternalIDs [1000..1000+baseDocs).
			type docState struct {
				ord       uint32
				extID     uint64
				vec       []float32
				fromDelta bool
				deltaIdx  int
				localOrd  uint32
			}
			baseVecs := make([][]float32, baseDocs)
			liveDocs := make(map[uint64]docState, baseDocs+120)
			for i := 0; i < baseDocs; i++ {
				extID := uint64(1000 + i)
				v := makeRandVec(rng, dim)
				baseVecs[i] = v
				liveDocs[extID] = docState{
					ord:       uint32(i),
					extID:     extID,
					vec:       v,
					fromDelta: false,
					deltaIdx:  -1,
				}
			}

			applyStoredVec := func(v []float32) []float32 {
				if quant == delta.QuantSQ8 {
					return quantizeRoundTripSQ8(v)
				}
				return v
			}

			// Delta 0 (seq=1):
			// - Shadows base ordinals 0..29:
			//   * 0..14 updated with brand-new vectors
			//   * 15..29 tombstoned (removed from corpus)
			// - Inserts 30 fresh docs (ExternalID 2000..2029), plus 2 vector-less docs (2090..2091).
			d0Raw := buildDeltaBytes(t, baseGen, 1, delta.BuilderConfig{
				SourceTag:  "equiv",
				MinOrdinal: 10000,
				VectorDim:  dim,
				QuantKind:  quant,
			}, func(b *delta.Builder) {
				var local uint32
				for i := uint32(0); i < 15; i++ {
					extID := uint64(1000 + i)
					v := makeRandVec(rng, dim)
					if err := b.ShadowBaseOrdinal(i); err != nil {
						t.Fatal(err)
					}
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: extID, Vector: v}); err != nil {
						t.Fatal(err)
					}
					liveDocs[extID] = docState{
						ord: 10000 + local, extID: extID, vec: applyStoredVec(v),
						fromDelta: true, deltaIdx: 0, localOrd: local,
					}
					local++
				}
				for i := uint32(15); i < 30; i++ {
					extID := uint64(1000 + i)
					if err := b.ShadowBaseOrdinal(i); err != nil {
						t.Fatal(err)
					}
					if err := b.TombstoneExternalID(extID); err != nil {
						t.Fatal(err)
					}
					delete(liveDocs, extID)
				}
				for i := uint32(0); i < 30; i++ {
					extID := uint64(2000 + i)
					v := makeRandVec(rng, dim)
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: extID, Vector: v}); err != nil {
						t.Fatal(err)
					}
					liveDocs[extID] = docState{
						ord: 10000 + local, extID: extID, vec: applyStoredVec(v),
						fromDelta: true, deltaIdx: 0, localOrd: local,
					}
					local++
				}
				// Add two vector-less docs that must not appear in vector search.
				for i := uint64(0); i < 2; i++ {
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: 2090 + i}); err != nil {
						t.Fatal(err)
					}
				}
			})

			// Delta 1 (seq=2):
			// - Overwrites 10 docs from Delta 0 (2000..2009) with new vectors
			// - Tombstones 8 docs from Delta 0 (2010..2017)
			// - Shadows disjoint base ordinals 30..44 (30..39 updated, 40..44 tombstoned)
			// - Inserts 20 new docs (3000..3019)
			d1Raw := buildDeltaBytes(t, baseGen, 2, delta.BuilderConfig{
				SourceTag:  "equiv",
				MinOrdinal: 20000,
				VectorDim:  dim,
				QuantKind:  quant,
			}, func(b *delta.Builder) {
				var local uint32
				for i := uint64(0); i < 10; i++ {
					extID := 2000 + i
					v := makeRandVec(rng, dim)
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: extID, Vector: v}); err != nil {
						t.Fatal(err)
					}
					liveDocs[extID] = docState{
						ord: 20000 + local, extID: extID, vec: applyStoredVec(v),
						fromDelta: true, deltaIdx: 1, localOrd: local,
					}
					local++
				}
				for i := uint64(10); i < 18; i++ {
					extID := 2000 + i
					if err := b.TombstoneExternalID(extID); err != nil {
						t.Fatal(err)
					}
					delete(liveDocs, extID)
				}
				for i := uint32(30); i < 40; i++ {
					extID := uint64(1000 + i)
					v := makeRandVec(rng, dim)
					if err := b.ShadowBaseOrdinal(i); err != nil {
						t.Fatal(err)
					}
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: extID, Vector: v}); err != nil {
						t.Fatal(err)
					}
					liveDocs[extID] = docState{
						ord: 20000 + local, extID: extID, vec: applyStoredVec(v),
						fromDelta: true, deltaIdx: 1, localOrd: local,
					}
					local++
				}
				for i := uint32(40); i < 45; i++ {
					extID := uint64(1000 + i)
					if err := b.ShadowBaseOrdinal(i); err != nil {
						t.Fatal(err)
					}
					if err := b.TombstoneExternalID(extID); err != nil {
						t.Fatal(err)
					}
					delete(liveDocs, extID)
				}
				for i := uint64(0); i < 20; i++ {
					extID := 3000 + i
					v := makeRandVec(rng, dim)
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: extID, Vector: v}); err != nil {
						t.Fatal(err)
					}
					liveDocs[extID] = docState{
						ord: 20000 + local, extID: extID, vec: applyStoredVec(v),
						fromDelta: true, deltaIdx: 1, localOrd: local,
					}
					local++
				}
			})

			// Delta 2 (seq=3):
			// - Resurrects tombstoned base doc 1015 (tombstoned in Delta 0) and Delta 0 doc 2010 (tombstoned in Delta 1)
			// - Updates Delta 1 doc 3000 with a new vector
			// - Tombstones Delta 1 doc 3001
			// - Shadows base ordinal 50 via ExternalID tombstone only (no ShadowBaseOrdinal!) to test
			//   IsBaseExternalIDShadowed suppression in MergeBaseAndDeltaTopK!
			// - Inserts 10 fresh docs (4000..4009)
			d2Raw := buildDeltaBytes(t, baseGen, 3, delta.BuilderConfig{
				SourceTag:  "equiv",
				MinOrdinal: 30000,
				VectorDim:  dim,
				QuantKind:  quant,
			}, func(b *delta.Builder) {
				var local uint32
				for _, extID := range []uint64{1015, 2010, 3000} {
					v := makeRandVec(rng, dim)
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: extID, Vector: v}); err != nil {
						t.Fatal(err)
					}
					liveDocs[extID] = docState{
						ord: 30000 + local, extID: extID, vec: applyStoredVec(v),
						fromDelta: true, deltaIdx: 2, localOrd: local,
					}
					local++
				}
				if err := b.TombstoneExternalID(3001); err != nil {
					t.Fatal(err)
				}
				delete(liveDocs, 3001)

				// Tombstone base doc 1050 by ExternalID only (base ordinal 50 not in Section 1 base mask).
				if err := b.TombstoneExternalID(1050); err != nil {
					t.Fatal(err)
				}
				delete(liveDocs, 1050)

				for i := uint64(0); i < 10; i++ {
					extID := 4000 + i
					v := makeRandVec(rng, dim)
					if err := b.AddDoc(delta.DeltaDocInput{ExternalID: extID, Vector: v}); err != nil {
						t.Fatal(err)
					}
					liveDocs[extID] = docState{
						ord: 30000 + local, extID: extID, vec: applyStoredVec(v),
						fromDelta: true, deltaIdx: 2, localOrd: local,
					}
					local++
				}
			})

			stack, err := delta.OpenStackBytes([][]byte{d0Raw, d1Raw, d2Raw}, delta.WithExpectedBaseGen(baseGen))
			if err != nil {
				t.Fatalf("OpenStackBytes: %v", err)
			}
			defer func() { _ = stack.Close() }()

			// Verify LiveVectorCount matches exact number of live delta docs with vectors.
			var expectedLiveDeltaVecs uint64
			for _, st := range liveDocs {
				if st.fromDelta {
					expectedLiveDeltaVecs++
				}
			}
			gotLiveVecs, err := LiveVectorCount(stack)
			if err != nil || gotLiveVecs != expectedLiveDeltaVecs {
				t.Fatalf("LiveVectorCount = (%d, %v), want (%d, nil)", gotLiveVecs, err, expectedLiveDeltaVecs)
			}

			// Test every metric across multiple queries and K values.
			scratch := NewSearchScratch(dim, 200)
			for _, metric := range allMetrics() {
				t.Run(metric.String(), func(t *testing.T) {
					// Build a freshly rebuilt single-index hnsw.Index for QuantFloat32 on the 3 HNSW metrics
					// to cross-check exact equivalence directly against VibeDB's HNSW exact scan!
					var rebuiltHNSW *hnsw.Index
					if quant == delta.QuantFloat32 && metric <= MetricInnerProduct {
						var hm hnsw.Metric
						switch metric {
						case MetricCosine:
							hm = hnsw.MetricCosine
						case MetricL2:
							hm = hnsw.MetricL2
						case MetricInnerProduct:
							hm = hnsw.MetricInnerProduct
						}
						idx, err := hnsw.New(hnsw.Config{
							Dim:          dim,
							Metric:       hm,
							Quantization: hnsw.QuantNone,
						})
						if err != nil {
							t.Fatalf("hnsw.New: %v", err)
						}
						for _, st := range liveDocs {
							if err := idx.Insert(st.extID, st.vec); err != nil {
								t.Fatalf("hnsw.Insert: %v", err)
							}
						}
						rebuiltHNSW = idx
					}

					for qIdx := 0; qIdx < 4; qIdx++ {
						qVec := makeRandVec(rng, dim)
						// Exact base search over ALL base vectors (intentionally including shadowed/tombstoned
						// base docs so MergeBaseAndDeltaTopK must drop them).
						baseHits := make([]BaseHit, baseDocs)
						for i := 0; i < baseDocs; i++ {
							baseHits[i] = BaseHit{
								BaseOrdinal: uint32(i),
								ExternalID:  uint64(1000 + i),
								Score:       exactScoreOracle(qVec, baseVecs[i], metric),
							}
						}

						// Build ground truth single-index exact ranking over liveDocs.
						oracle := make([]MergedHit, 0, len(liveDocs))
						for _, st := range liveDocs {
							oracle = append(oracle, MergedHit{
								Ordinal:    st.ord,
								ExternalID: st.extID,
								Score:      exactScoreOracle(qVec, st.vec, metric),
								FromDelta:  st.fromDelta,
								DeltaIndex: st.deltaIdx,
								LocalOrd:   st.localOrd,
							})
						}
						higher := metric.HigherIsBetter()
						slices.SortFunc(oracle, func(a, b MergedHit) int {
							if mergedHitBetter(a, b, higher) {
								return -1
							}
							if mergedHitBetter(b, a, higher) {
								return 1
							}
							return 0
						})

						for _, k := range []int{1, 5, 10, 40, len(oracle) + 10} {
							deltaHits, err := SearchInto(stack, &Query{
								Vector: qVec,
								TopK:   k,
								Metric: metric,
							}, scratch)
							if err != nil {
								t.Fatalf("SearchInto(q=%d, k=%d): %v", qIdx, k, err)
							}
							merged, err := MergeBaseAndDeltaTopKInto(stack, baseHits, deltaHits, metric, k, scratch)
							if err != nil {
								t.Fatalf("MergeBaseAndDeltaTopKInto(q=%d, k=%d): %v", qIdx, k, err)
							}

							wantN := k
							if wantN > len(oracle) {
								wantN = len(oracle)
							}
							if len(merged) != wantN {
								t.Fatalf("k=%d: len(merged) = %d, want %d", k, len(merged), wantN)
							}
							tol := float32(1e-5)
							for i := 0; i < wantN; i++ {
								got, want := merged[i], oracle[i]
								if got.ExternalID != want.ExternalID || got.Ordinal != want.Ordinal ||
									got.FromDelta != want.FromDelta || got.DeltaIndex != want.DeltaIndex ||
									got.LocalOrd != want.LocalOrd {
									t.Fatalf("q=%d k=%d rank=%d: got=%+v want=%+v", qIdx, k, i, got, want)
								}
								diff := float32(math.Abs(float64(got.Score - want.Score)))
								if diff > tol {
									t.Fatalf("q=%d k=%d rank=%d extID=%d: score got=%g want=%g diff=%g > %g",
										qIdx, k, i, got.ExternalID, got.Score, want.Score, diff, tol)
								}
							}

							// Cross-check against rebuilt HNSW exact scan on top-10.
							if rebuiltHNSW != nil && k == 10 {
								fsAll := filterset.NewFull(uint32(rebuiltHNSW.Len()))
								hnswRes, err := rebuiltHNSW.SearchFilterSetWithOptionsInto(
									qVec, k, 0, fsAll, nil,
									hnsw.FilterSearchOptions{ExactScanThreshold: rebuiltHNSW.Len() + 1},
									nil, nil,
								)
								if err != nil {
									t.Fatalf("rebuiltHNSW exact scan: %v", err)
								}
								if len(hnswRes) != len(merged) {
									t.Fatalf("hnsw len=%d != merged len=%d", len(hnswRes), len(merged))
								}
								for i := range merged {
									if merged[i].ExternalID != hnswRes[i].ID {
										t.Fatalf("q=%d rank=%d: merged extID=%d != rebuilt HNSW ID=%d (scores %g vs %g)",
											qIdx, i, merged[i].ExternalID, hnswRes[i].ID, merged[i].Score, hnswRes[i].Distance)
									}
									if diff := float32(math.Abs(float64(merged[i].Score - hnswRes[i].Distance))); diff > 2e-6 {
										t.Fatalf("q=%d rank=%d: merged score=%g != rebuilt HNSW dist=%g (diff=%g)",
											qIdx, i, merged[i].Score, hnswRes[i].Distance, diff)
									}
								}
							}
						}
					}
				})
			}
		})
	}
}

func TestMixedQuantNoneSegmentInStack(t *testing.T) {
	const dim = 16
	rng := rand.New(rand.NewPCG(77, 88))
	v0 := makeRandVec(rng, dim)
	v1 := makeRandVec(rng, dim)
	v2 := makeRandVec(rng, dim)

	// Seg 0: QuantSQ8 with 2 docs (ext 10, 11).
	raw0 := buildDeltaBytes(t, 5, 1, delta.BuilderConfig{
		SourceTag:  "mixed",
		MinOrdinal: 100,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 10, Vector: v0})
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 11, Vector: v1})
	})

	// Seg 1: QuantNone tombstone-only segment tombstoning ext 10.
	raw1 := buildDeltaBytes(t, 5, 2, delta.BuilderConfig{
		SourceTag: "mixed",
		QuantKind: delta.QuantNone,
	}, func(b *delta.Builder) {
		_ = b.TombstoneExternalID(10)
	})

	// Seg 2: QuantSQ8 with 1 doc (ext 12).
	raw2 := buildDeltaBytes(t, 5, 3, delta.BuilderConfig{
		SourceTag:  "mixed",
		MinOrdinal: 200,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 12, Vector: v2})
	})

	stack, err := delta.OpenStackBytes([][]byte{raw0, raw1, raw2})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = stack.Close() }()

	live, err := LiveVectorCount(stack)
	if err != nil || live != 2 {
		t.Fatalf("LiveVectorCount = (%d, %v), want (2, nil)", live, err)
	}

	hits, err := Search(stack, &Query{Vector: v0, TopK: 5, Metric: MetricCosine})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("len(hits) = %d, want 2", len(hits))
	}
	for _, h := range hits {
		if h.ExternalID == 10 {
			t.Fatalf("tombstoned extID 10 appeared in hits: %+v", hits)
		}
	}
}

func TestFilterSetAndFilterFuncPushdown(t *testing.T) {
	const dim = 32
	rng := rand.New(rand.NewPCG(314, 159))

	// Build 2 segments:
	// - Seg 0 (dense vectors: all 40 docs have vectors), ordinals [100..140)
	// - Seg 1 (sparse vectors: 30 docs, only 5 have vectors, plus overwrites 5 from Seg 0), ordinals [200..230)
	raw0 := buildDeltaBytes(t, 9, 1, delta.BuilderConfig{
		SourceTag:  "filter",
		MinOrdinal: 100,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 40; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{
				ExternalID: uint64(1000 + i),
				Vector:     makeRandVec(rng, dim),
			})
		}
	})
	raw1 := buildDeltaBytes(t, 9, 2, delta.BuilderConfig{
		SourceTag:  "filter",
		MinOrdinal: 200,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		// Overwrite 5 docs from Seg 0 (1000..1004) with vectors.
		for i := 0; i < 5; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{
				ExternalID: uint64(1000 + i),
				Vector:     makeRandVec(rng, dim),
			})
		}
		// Add 25 text-only docs (no vectors) so vecCount*2 < docCount exercises sparse vecIdx scan!
		for i := 0; i < 25; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{
				ExternalID: uint64(5000 + i),
			})
		}
	})

	stack, err := delta.OpenStackBytes([][]byte{raw0, raw1})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = stack.Close() }()

	qVec := makeRandVec(rng, dim)

	// 1. Empty FilterSet short-circuits cleanly with 0 results.
	emptyFS := filterset.New(300)
	var filterCalls int
	hits, err := Search(stack, &Query{
		Vector:    qVec,
		TopK:      10,
		Metric:    MetricCosine,
		FilterSet: emptyFS,
		Filter: func(uint32, uint64) bool {
			filterCalls++
			return true
		},
	})
	if err != nil || len(hits) != 0 || filterCalls != 0 {
		t.Fatalf("empty FilterSet: hits=%d err=%v filterCalls=%d", len(hits), err, filterCalls)
	}

	// 2. FilterSet + FilterFunc logical AND:
	//    - Shadowed docs (Seg 0 ordinals 100..104) MUST NOT invoke FilterFunc!
	//    - Ordinals outside FilterSet MUST NOT invoke FilterFunc!
	fs := filterset.New(300)
	// Allow Seg 0 ordinals 100..119 (100..104 are shadowed!) and Seg 1 ordinals 200..202.
	fs.SetRange(100, 120)
	fs.SetRange(200, 203)

	seenOrds := make(map[uint32]int)
	hits, err = Search(stack, &Query{
		Vector:    qVec,
		TopK:      20,
		Metric:    MetricDot,
		FilterSet: fs,
		Filter: func(globalOrd uint32, extID uint64) bool {
			seenOrds[globalOrd]++
			return extID%2 == 0
		},
	})
	if err != nil {
		t.Fatalf("Search filtered: %v", err)
	}
	// Verify shadowed ordinals 100..104 never reached FilterFunc.
	for ord := uint32(100); ord < 105; ord++ {
		if seenOrds[ord] != 0 {
			t.Fatalf("shadowed ordinal %d was passed to FilterFunc", ord)
		}
	}
	// Verify every ordinal seen by FilterFunc was in FilterSet.
	for ord := range seenOrds {
		if !fs.Has(ord) {
			t.Fatalf("filtered-out ordinal %d reached FilterFunc", ord)
		}
	}
	// Expected surviving live vectors in FilterSet: 15 from Seg 0 (105..119) + 3 from Seg 1 (200..202) = 18.
	if len(seenOrds) != 18 {
		t.Fatalf("len(seenOrds) = %d, want 18", len(seenOrds))
	}
	// Verify every returned hit satisfies both FilterSet and FilterFunc.
	for _, h := range hits {
		if !fs.Has(h.GlobalOrdinal) || h.ExternalID%2 != 0 {
			t.Fatalf("returned hit violated filter: %+v", h)
		}
	}
	if len(hits) != 9 { // 1000,1002 (2 from seg1) + 1006,1008,1010,1012,1014,1016,1018 (7 from seg0) = 9
		t.Fatalf("len(hits) = %d, want 9", len(hits))
	}
}

func TestVectorCapGuard(t *testing.T) {
	const dim = 8
	vec := []float32{1, 2, 3, 4, 5, 6, 7, 8}

	// Build 2 segments: Seg 0 has 80 docs, Seg 1 overwrites 50 of them and adds 20 fresh ->
	// totalRaw = 150, live = 100!
	raw0 := buildDeltaBytes(t, 3, 1, delta.BuilderConfig{
		MinOrdinal: 100,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 80; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1 + i), Vector: vec})
		}
	})
	raw1 := buildDeltaBytes(t, 3, 2, delta.BuilderConfig{
		MinOrdinal: 500,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 50; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1 + i), Vector: vec})
		}
		for i := 0; i < 20; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1000 + i), Vector: vec})
		}
	})

	stack, err := delta.OpenStackBytes([][]byte{raw0, raw1})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = stack.Close() }()

	// Exact boundary: MaxLiveVectors == 100 succeeds even though totalRaw == 150!
	hits, err := Search(stack, &Query{Vector: vec, TopK: 5, Metric: MetricCosine, MaxLiveVectors: 100})
	if err != nil || len(hits) != 5 {
		t.Fatalf("cap=100 (exact boundary): hits=%d err=%v, want (5, nil)", len(hits), err)
	}

	// Exceeding cap: MaxLiveVectors == 99 fails closed with ErrDeltaVecTooLarge!
	if _, err := Search(stack, &Query{Vector: vec, TopK: 5, Metric: MetricCosine, MaxLiveVectors: 99}); !errors.Is(err, ErrDeltaVecTooLarge) {
		t.Fatalf("cap=99 err = %v, want ErrDeltaVecTooLarge", err)
	}

	// Empty FilterSet MUST still enforce cap when totalRaw > cap and live > cap!
	emptyFS := filterset.New(1000)
	if _, err := Search(stack, &Query{Vector: vec, TopK: 5, Metric: MetricCosine, FilterSet: emptyFS, MaxLiveVectors: 99}); !errors.Is(err, ErrDeltaVecTooLarge) {
		t.Fatalf("empty FilterSet cap=99 err = %v, want ErrDeltaVecTooLarge", err)
	}
	// Empty FilterSet with live <= cap succeeds cleanly.
	if hits, err := Search(stack, &Query{Vector: vec, TopK: 5, Metric: MetricCosine, FilterSet: emptyFS, MaxLiveVectors: 100}); err != nil || len(hits) != 0 {
		t.Fatalf("empty FilterSet cap=100 = (%d, %v), want (0, nil)", len(hits), err)
	}

	// Also verify sparse-vector segment triggers ErrDeltaVecTooLarge cleanly.
	rawSparse := buildDeltaBytes(t, 4, 1, delta.BuilderConfig{
		MinOrdinal: 10,
		VectorDim:  dim,
		QuantKind:  delta.QuantFloat32,
	}, func(b *delta.Builder) {
		for i := 0; i < 4; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1 + i), Vector: vec})
		}
		for i := 0; i < 20; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(100 + i)})
		}
	})
	sparseStack, err := delta.OpenStackBytes([][]byte{rawSparse})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sparseStack.Close() }()
	if _, err := Search(sparseStack, &Query{Vector: vec, TopK: 2, Metric: MetricL2, MaxLiveVectors: 3}); !errors.Is(err, ErrDeltaVecTooLarge) {
		t.Fatalf("sparse cap=3 err = %v, want ErrDeltaVecTooLarge", err)
	}
	if _, err := Search(sparseStack, &Query{Vector: vec, TopK: 2, Metric: MetricL2, FilterSet: emptyFS, MaxLiveVectors: 3}); !errors.Is(err, ErrDeltaVecTooLarge) {
		t.Fatalf("sparse emptyFS cap=3 err = %v, want ErrDeltaVecTooLarge", err)
	}
}

func TestConcurrentSearchAndClose(t *testing.T) {
	const dim = 32
	rng := rand.New(rand.NewPCG(55, 66))
	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 100,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 128; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1 + i), Vector: makeRandVec(rng, dim)})
		}
	})
	stack, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}

	qVec := makeRandVec(rng, dim)
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sc := NewSearchScratch(dim, 10)
			<-startCh
			for iter := 0; iter < 50; iter++ {
				hits, err := SearchInto(stack, &Query{Vector: qVec, TopK: 10, Metric: MetricCosine}, sc)
				if err != nil {
					if !errors.Is(err, delta.ErrClosed) {
						t.Errorf("reader %d unexpected error: %v", id, err)
					}
					return
				}
				if len(hits) != 10 {
					t.Errorf("reader %d got %d hits, want 10", id, len(hits))
					return
				}
			}
		}(g)
	}

	close(startCh)
	time.Sleep(2 * time.Millisecond)
	if err := stack.Close(); err != nil {
		t.Fatalf("stack.Close: %v", err)
	}
	wg.Wait()
}
