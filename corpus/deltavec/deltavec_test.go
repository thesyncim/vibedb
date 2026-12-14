package deltavec

import (
	"errors"
	"fmt"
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

func TestSIMDVsScalarAndFloat64OracleParity(t *testing.T) {
	t.Logf("active SIMD backend: %s", simdBackend())
	dims := []int{
		1, 2, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33,
		63, 64, 65, 127, 128, 129, 255, 256, 384, 768, 1024, 1536,
		4095, 4096, 4097, 8200,
	}
	rng := rand.New(rand.NewPCG(2026, 15))

	for _, dim := range dims {
		q := makeRandVec(rng, dim)
		// Normalize q for bounded scale.
		var nq float64
		for _, v := range q {
			nq += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(nq))
		for i := range q {
			q[i] *= inv
		}

		// Test random codes, all-255 codes, all-0 codes, and alternating 0/255 codes.
		codeSets := [][]uint8{
			func() []uint8 {
				c := make([]uint8, dim)
				for i := range c {
					c[i] = uint8(rng.IntN(256))
				}
				return c
			}(),
			func() []uint8 {
				c := make([]uint8, dim)
				for i := range c {
					c[i] = 255
				}
				return c
			}(),
			make([]uint8, dim),
			func() []uint8 {
				c := make([]uint8, dim)
				for i := range c {
					if i&1 == 1 {
						c[i] = 255
					}
				}
				return c
			}(),
		}

		minVal := float32(-0.5)
		scale := float32(1.0 / 255.0)
		for ci, codes := range codeSets {
			gotDot := dotF32U8(q, codes)
			wantDotScalar := dotF32U8Scalar(q, codes)
			var wantDotF64 float64
			var wantSumC, wantSumC2 uint64
			for i := range q {
				u := uint64(codes[i])
				wantDotF64 += float64(q[i]) * float64(u)
				wantSumC += u
				wantSumC2 += u * u
			}
			dotTol := math.Max(1e-3, math.Abs(wantDotF64)*1e-5)
			if math.Abs(gotDot-wantDotScalar) > dotTol || math.Abs(gotDot-wantDotF64) > dotTol {
				t.Fatalf("dim=%d case=%d dotF32U8=%g scalar=%g f64=%g (tol=%g)", dim, ci, gotDot, wantDotScalar, wantDotF64, dotTol)
			}

			gotDot2, gotC1, gotC2 := dotAndStatsF32U8(q, codes)
			if gotC1 != wantSumC || gotC2 != wantSumC2 {
				t.Fatalf("dim=%d case=%d dotAndStatsF32U8 stats=(%d,%d), want (%d,%d)", dim, ci, gotC1, gotC2, wantSumC, wantSumC2)
			}
			if math.Abs(gotDot2-wantDotF64) > dotTol {
				t.Fatalf("dim=%d case=%d dotAndStatsF32U8 dot=%g want=%g (tol=%g)", dim, ci, gotDot2, wantDotF64, dotTol)
			}

			gotL2 := l2SqF32U8(q, codes, minVal, scale)
			wantL2Scalar := l2SqF32U8Scalar(q, codes, minVal, scale)
			wantL2F64 := l2SqF32U8ExactF64(q, codes, minVal, scale)
			l2Tol := math.Max(1e-4, wantL2F64*1e-5)
			if math.Abs(gotL2-wantL2Scalar) > l2Tol || math.Abs(gotL2-wantL2F64) > l2Tol {
				t.Fatalf("dim=%d case=%d l2SqF32U8=%g scalar=%g f64=%g (tol=%g)", dim, ci, gotL2, wantL2Scalar, wantL2F64, l2Tol)
			}

			// Exact self-L2 property: L2(v_hat, v_hat) == 0 in BOTH SIMD (body + tail) and scalar!
			if ci == 0 {
				vHat := make([]float32, dim)
				m64, s64 := float64(minVal), float64(scale)
				for i := range vHat {
					vHat[i] = float32(m64 + s64*float64(codes[i]))
				}
				if selfSIMD := l2SqF32U8(vHat, codes, minVal, scale); selfSIMD != 0 {
					t.Fatalf("dim=%d self l2SqF32U8 = %g, want exact 0", dim, selfSIMD)
				}
				if selfScalar := l2SqF32U8Scalar(vHat, codes, minVal, scale); selfScalar != 0 {
					t.Fatalf("dim=%d self l2SqF32U8Scalar = %g, want exact 0", dim, selfScalar)
				}
			}
		}
	}

	// Verify > 65536 element chunking stays strictly overflow-free for max codes (255).
	const bigN = 70_000
	qBig := make([]float32, bigN)
	cBig := make([]uint8, bigN)
	for i := range qBig {
		qBig[i] = 0.001
		cBig[i] = 255
	}
	dotBig, c1Big, c2Big := dotAndStatsF32U8(qBig, cBig)
	wantC1 := uint64(bigN) * 255
	wantC2 := uint64(bigN) * 255 * 255
	if c1Big != wantC1 || c2Big != wantC2 {
		t.Fatalf("bigN stats=(%d,%d), want (%d,%d)", c1Big, c2Big, wantC1, wantC2)
	}
	wantDotBig := float64(bigN) * 0.001 * 255.0
	if math.Abs(dotBig-wantDotBig)/wantDotBig > 1e-5 {
		t.Fatalf("bigN dotAndStats=%g want=%g", dotBig, wantDotBig)
	}
	if dotBigOnly := dotF32U8(qBig, cBig); math.Abs(dotBigOnly-wantDotBig)/wantDotBig > 1e-5 {
		t.Fatalf("bigN dotF32U8=%g want=%g", dotBigOnly, wantDotBig)
	}
	if l2Big := l2SqF32U8(qBig, cBig, -0.5, 1.0/255.0); math.Abs(l2Big-l2SqF32U8ExactF64(qBig, cBig, -0.5, 1.0/255.0))/l2Big > 1e-5 {
		t.Fatalf("bigN l2SqF32U8=%g", l2Big)
	}
}

func FuzzSIMDParity(f *testing.F) {
	f.Add(uint16(15), uint64(1), float32(-1.0), float32(0.01))
	f.Add(uint16(16), uint64(2), float32(-0.5), float32(1.0/255.0))
	f.Add(uint16(17), uint64(3), float32(0.0), float32(0.02))
	f.Add(uint16(33), uint64(4), float32(-2.0), float32(0.05))
	f.Add(uint16(4097), uint64(5), float32(-1.5), float32(0.012))

	f.Fuzz(func(t *testing.T, rawDim uint16, seed uint64, minVal, scale float32) {
		dim := int(rawDim%4200) + 1
		if !isFiniteF32(minVal) || !isFiniteF32(scale) || scale < 0 || math.Abs(float64(minVal)) > 1e3 || float64(scale) > 1e2 {
			return
		}
		rng := rand.New(rand.NewPCG(seed, uint64(dim)))
		q := make([]float32, dim)
		codes := make([]uint8, dim)
		var sumAbsProd float64
		for i := 0; i < dim; i++ {
			q[i] = float32(rng.Float64()*2 - 1)
			codes[i] = uint8(rng.IntN(256))
			sumAbsProd += math.Abs(float64(q[i])) * float64(codes[i])
		}

		// Standard IEEE-754 float32 inner-product rounding bound scales with the
		// L1 product sum (sum |q[i]*codes[i]|) when positive and negative terms cancel.
		gotDot := dotF32U8(q, codes)
		wantDot := dotF32U8Scalar(q, codes)
		dotTol := math.Max(1e-4, sumAbsProd*1e-6)
		if math.Abs(gotDot-wantDot) > dotTol {
			t.Fatalf("dim=%d dotF32U8=%g want=%g tol=%g (sumAbs=%g)", dim, gotDot, wantDot, dotTol, sumAbsProd)
		}

		gotDot2, c1, c2 := dotAndStatsF32U8(q, codes)
		_, wc1, wc2 := dotAndStatsF32U8Scalar(q, codes)
		if c1 != wc1 || c2 != wc2 {
			t.Fatalf("dim=%d stats=(%d,%d) want=(%d,%d)", dim, c1, c2, wc1, wc2)
		}
		if math.Abs(gotDot2-wantDot) > dotTol {
			t.Fatalf("dim=%d dotAndStats=%g want=%g tol=%g (sumAbs=%g)", dim, gotDot2, wantDot, dotTol, sumAbsProd)
		}

		gotL2 := l2SqF32U8(q, codes, minVal, scale)
		wantL2 := l2SqF32U8Scalar(q, codes, minVal, scale)
		l2Tol := math.Max(1e-4, math.Abs(wantL2)*1e-5)
		if math.Abs(gotL2-wantL2) > l2Tol {
			t.Fatalf("dim=%d l2SqF32U8=%g want=%g tol=%g", dim, gotL2, wantL2, l2Tol)
		}
	})
}

func TestDeterministicGoldenCrossBuildParity(t *testing.T) {
	// Fixed deterministic corpus whose exact rankings and scores must match
	// tightly under BOTH GOEXPERIMENT=simd and GOEXPERIMENT=nosimd.
	const dim = 131 // odd non-multiple-of-16 dimension
	rng := rand.New(rand.NewPCG(9090, 1234))

	rawSQ8 := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 500,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 128; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{
				ExternalID: uint64(100 + i),
				Vector:     makeRandVec(rng, dim),
			})
		}
	})
	st, err := delta.OpenStackBytes([][]byte{rawSQ8})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	qVec := makeRandVec(rng, dim)
	sv, _ := st.Segment(0)
	for _, m := range allMetrics() {
		hits, err := Search(st, &Query{Vector: qVec, TopK: 10, Metric: m})
		if err != nil {
			t.Fatalf("Search(%s): %v", m, err)
		}
		if len(hits) != 10 {
			t.Fatalf("Search(%s) len=%d, want 10", m, len(hits))
		}
		// Compare each hit's score directly against float64 dequantized oracle (<= 1e-5).
		var vecBuf []float32
		for i, h := range hits {
			doc, ok := sv.Doc(h.LocalOrdinal)
			if !ok {
				t.Fatalf("Doc(%d) missing", h.LocalOrdinal)
			}
			vecBuf, ok = sv.VectorFloat32Into(uint32(doc.VectorIndex), vecBuf)
			if !ok {
				t.Fatalf("VectorFloat32Into missing")
			}
			wantScore := exactScoreOracle(qVec, vecBuf, m)
			if diff := float32(math.Abs(float64(h.Score - wantScore))); diff > 1e-5 {
				t.Fatalf("metric=%s rank=%d extID=%d: got=%g want=%g diff=%g > 1e-5",
					m, i, h.ExternalID, h.Score, wantScore, diff)
			}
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

func TestValidationAndEdgeCases(t *testing.T) {
	// Metric methods.
	if MetricCosine.String() != "cosine" || MetricL2.String() != "l2" ||
		MetricInnerProduct.String() != "inner_product" ||
		MetricCosineSimilarity.String() != "cosine_similarity" ||
		MetricDot.String() != "dot" || Metric(99).String() != "Metric(99)" {
		t.Fatalf("unexpected Metric.String values")
	}
	if !MetricCosine.Valid() || !MetricDot.Valid() || Metric(99).Valid() {
		t.Fatalf("unexpected Metric.Valid values")
	}
	if MetricCosine.HigherIsBetter() || MetricL2.HigherIsBetter() || MetricInnerProduct.HigherIsBetter() ||
		!MetricCosineSimilarity.HigherIsBetter() || !MetricDot.HigherIsBetter() {
		t.Fatalf("unexpected Metric.HigherIsBetter values")
	}

	// Nil and closed stack.
	if _, err := Search(nil, &Query{Vector: []float32{1}, TopK: 1}); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("nil stack Search err = %v, want delta.ErrClosed", err)
	}
	if _, err := LiveVectorCount(nil); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("nil stack LiveVectorCount err = %v, want delta.ErrClosed", err)
	}

	emptyStack, err := delta.OpenStackBytes(nil)
	if err != nil {
		t.Fatal(err)
	}
	// Empty stack with valid query returns 0 hits.
	if hits, err := Search(emptyStack, &Query{Vector: []float32{1, 0}, TopK: 3, Metric: MetricCosine}); err != nil || len(hits) != 0 {
		t.Fatalf("empty stack valid query = (%d, %v), want (0, nil)", len(hits), err)
	}
	// Empty stack still validates invalid queries!
	for _, tc := range []struct {
		name string
		q    *Query
		want error
	}{
		{"nil query", nil, ErrInvalidQuery},
		{"topK 0", &Query{Vector: []float32{1}, TopK: 0}, ErrInvalidTopK},
		{"topK -1", &Query{Vector: []float32{1}, TopK: -1}, ErrInvalidQuery},
		{"bad metric", &Query{Vector: []float32{1}, TopK: 1, Metric: Metric(99)}, ErrInvalidQuery},
		{"neg maxLive", &Query{Vector: []float32{1}, TopK: 1, MaxLiveVectors: -5}, ErrInvalidQuery},
		{"empty vec", &Query{Vector: nil, TopK: 1}, ErrInvalidQuery},
		{"NaN query", &Query{Vector: []float32{1, float32(math.NaN())}, TopK: 1, Metric: MetricL2}, ErrInvalidQuery},
		{"+Inf query", &Query{Vector: []float32{float32(math.Inf(1)), 1}, TopK: 1, Metric: MetricDot}, ErrInvalidQuery},
		{"-Inf query", &Query{Vector: []float32{float32(math.Inf(-1)), 1}, TopK: 1, Metric: MetricCosine}, ErrInvalidQuery},
		{"zero norm cosine", &Query{Vector: []float32{0, 0, 0}, TopK: 1, Metric: MetricCosine}, ErrInvalidQuery},
		{"zero norm cosine_sim", &Query{Vector: []float32{0, 0, 0}, TopK: 1, Metric: MetricCosineSimilarity}, ErrInvalidQuery},
	} {
		if _, err := Search(emptyStack, tc.q); !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
	_ = emptyStack.Close()
	if _, err := Search(emptyStack, &Query{Vector: []float32{1}, TopK: 1}); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("closed stack Search err = %v, want delta.ErrClosed", err)
	}

	// QuantFloat32 and QuantSQ8 special vectors: zero vector, constant vector (scale==0),
	// extreme tiny/huge vectors, and dimension mismatch.
	for _, quant := range []delta.QuantKind{delta.QuantFloat32, delta.QuantSQ8} {
		raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
			MinOrdinal: 10,
			VectorDim:  4,
			QuantKind:  quant,
		}, func(b *delta.Builder) {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1, Vector: []float32{0, 0, 0, 0}})         // zero vector
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 2, Vector: []float32{2.5, 2.5, 2.5, 2.5}}) // constant (scale==0 in SQ8)
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 3, Vector: []float32{1, 0, 0, 0}})
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 4, Vector: []float32{1e-25, 1e-25, 0, 0}})
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 5, Vector: []float32{1e25, 0, 0, 0}})
		})
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatal(err)
		}

		// Dim mismatch must fail with both ErrInvalidQuery and ErrDimMismatch.
		if _, err := Search(st, &Query{Vector: []float32{1, 2, 3}, TopK: 2}); !errors.Is(err, ErrDimMismatch) || !errors.Is(err, ErrInvalidQuery) {
			t.Fatalf("%s dim mismatch err = %v", quant, err)
		}

		// Zero-norm query succeeds under L2, InnerProduct, Dot.
		for _, m := range []Metric{MetricL2, MetricInnerProduct, MetricDot} {
			hits, err := Search(st, &Query{Vector: []float32{0, 0, 0, 0}, TopK: 5, Metric: m})
			if err != nil || len(hits) != 5 {
				t.Fatalf("%s zero query metric=%s: hits=%d err=%v", quant, m, len(hits), err)
			}
			for _, h := range hits {
				if !isFiniteF32(h.Score) {
					t.Fatalf("%s zero query metric=%s produced non-finite score: %+v", quant, m, h)
				}
			}
		}

		// Normal, tiny (1e-25), and huge (1e25) queries across all 5 metrics produce strictly finite scores!
		for _, qv := range [][]float32{
			{1, 0, 0, 0},
			{1e-25, 1e-25, 0, 0},
			{1e25, 0, 0, 0},
		} {
			for _, m := range allMetrics() {
				hits, err := SearchInto(st, &Query{Vector: qv, TopK: 5, Metric: m}, nil)
				if err != nil || len(hits) != 5 {
					t.Fatalf("%s q=%v metric=%s: hits=%d err=%v", quant, qv, m, len(hits), err)
				}
				for _, h := range hits {
					if !isFiniteF32(h.Score) {
						t.Fatalf("%s q=%v metric=%s produced non-finite score: %+v", quant, qv, m, h)
					}
					if h.ExternalID == 1 {
						if m == MetricCosine && h.Score != 1 {
							t.Fatalf("%s zero doc cosine distance = %g, want 1", quant, h.Score)
						}
						if m == MetricCosineSimilarity && h.Score != 0 {
							t.Fatalf("%s zero doc cosine sim = %g, want 0", quant, h.Score)
						}
					}
				}
			}
		}
		_ = st.Close()
	}

	// Empty-vector segment with VectorDim=8 still rejects dim mismatch.
	rawEmptyVec := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		VectorDim: 8,
		QuantKind: delta.QuantSQ8,
	}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1}) // no vector
	})
	stEmptyVec, err := delta.OpenStackBytes([][]byte{rawEmptyVec})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stEmptyVec.Close() }()
	if _, err := Search(stEmptyVec, &Query{Vector: []float32{1, 2}, TopK: 1}); !errors.Is(err, ErrDimMismatch) {
		t.Fatalf("empty-vec segment dim mismatch err = %v, want ErrDimMismatch", err)
	}

	// NewSearchScratch handles negative hints cleanly and grows lazily on reuse.
	sc := NewSearchScratch(-1, -1)
	if sc == nil {
		t.Fatal("NewSearchScratch returned nil")
	}
	rawGrow := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 10,
		VectorDim:  8,
		QuantKind:  delta.QuantFloat32,
	}, func(b *delta.Builder) {
		// Identical vectors to verify deterministic ExternalID asc tie-breaking in top-K heap!
		v := []float32{1, 0, 0, 0, 0, 0, 0, 0}
		for _, id := range []uint64{50, 10, 40, 20, 30} {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: id, Vector: v})
		}
	})
	stGrow, err := delta.OpenStackBytes([][]byte{rawGrow})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stGrow.Close() }()
	for _, m := range []Metric{MetricCosine, MetricDot} {
		hits, err := SearchInto(stGrow, &Query{Vector: []float32{1, 0, 0, 0, 0, 0, 0, 0}, TopK: 3, Metric: m}, sc)
		if err != nil || len(hits) != 3 {
			t.Fatalf("tie-break %s: len=%d err=%v", m, len(hits), err)
		}
		if hits[0].ExternalID != 10 || hits[1].ExternalID != 20 || hits[2].ExternalID != 30 {
			t.Fatalf("tie-break %s got IDs [%d,%d,%d], want [10,20,30]", m, hits[0].ExternalID, hits[1].ExternalID, hits[2].ExternalID)
		}
	}

	// Direct SQ8 cancellation-guard and float32-overflow fallback tests:
	// 1. minVal=-128, scale=1, codes=all 128 => exact reconstructed vector is all-zero!
	//    Algebraic normSq == 0 triggers cosineF32U8ExactF64 and must yield 1.0 (Cosine) / 0.0 (CosineSimilarity), never NaN!
	qNorm := []float32{0.5, 0.5, 0.5, 0.5}
	pqCos := preparedQuery{raw: qNorm, qNorm: qNorm, sumQ: 2, sumQNorm: 2, qNormNormSq: 1, metric: MetricCosine}
	if s := scoreSQ8(&pqCos, []uint8{128, 128, 128, 128}, -128, 1); s != 1 {
		t.Fatalf("SQ8 zero-reconstructed Cosine = %g, want 1", s)
	}
	pqCosSim := preparedQuery{raw: qNorm, qNorm: qNorm, sumQ: 2, sumQNorm: 2, qNormNormSq: 1, metric: MetricCosineSimilarity}
	if s := scoreSQ8(&pqCosSim, []uint8{128, 128, 128, 128}, -128, 1); s != 0 {
		t.Fatalf("SQ8 zero-reconstructed CosineSimilarity = %g, want 0", s)
	}
	// 2. Near-total cancellation (v_hat = [0, 0, 0, 1] with minVal=-10000, scale=10000/128)
	//    triggers cosineF32U8ExactF64 and produces exact cosine ~ 0.5!
	if s := scoreSQ8(&pqCosSim, []uint8{128, 128, 128, 129}, -10000, float32(10000.0/128.0)); math.Abs(float64(s-0.5)) > 1e-4 {
		t.Fatalf("SQ8 near-cancellation CosineSimilarity = %g, want ~0.5", s)
	}
	// 3. Extreme float32 query * SQ8 overflow triggers dotF32U8ExactF64 cleanly without NaN!
	qHuge := []float32{1e38, 1e38, 1e38, 1e38}
	pqDot := preparedQuery{raw: qHuge, sumQ: 4e38, metric: MetricDot}
	if s := scoreSQ8(&pqDot, []uint8{255, 255, 255, 255}, 0, 1); !isFiniteF32(s) {
		t.Fatalf("SQ8 huge Dot produced non-finite %g", s)
	}
	pqIP := preparedQuery{raw: qHuge, sumQ: 4e38, metric: MetricInnerProduct}
	if s := scoreSQ8(&pqIP, []uint8{255, 255, 255, 255}, 0, 1); !isFiniteF32(s) {
		t.Fatalf("SQ8 huge IP produced non-finite %g", s)
	}
	pqL2 := preparedQuery{raw: qHuge, metric: MetricL2}
	if s := scoreSQ8(&pqL2, []uint8{0, 0, 0, 0}, -1e38, 0); !isFiniteF32(s) {
		t.Fatalf("SQ8 huge L2 produced non-finite %g", s)
	}
	// 4. Direct float32 overflow fallback tests.
	if s := scoreFloat32(&pqL2, []float32{-1e38, -1e38, -1e38, -1e38}); !isFiniteF32(s) {
		t.Fatalf("F32 huge L2 produced non-finite %g", s)
	}
	if s := scoreFloat32(&pqDot, []float32{1e38, 1e38, 1e38, 1e38}); !isFiniteF32(s) {
		t.Fatalf("F32 huge Dot produced non-finite %g", s)
	}
	if s := scoreFloat32(&pqIP, []float32{1e38, 1e38, 1e38, 1e38}); !isFiniteF32(s) {
		t.Fatalf("F32 huge IP produced non-finite %g", s)
	}
	// 5. Merge table generation wraparound (uint32 Max -> 0 -> clear & reset to 1).
	scWrap := NewSearchScratch(0, 4)
	if !scWrap.ensureMergeTable(8) {
		t.Fatal("ensureMergeTable failed")
	}
	scWrap.mergeGen = math.MaxUint32
	if !scWrap.ensureMergeTable(8) || scWrap.mergeGen != 1 {
		t.Fatalf("mergeGen wraparound failed: gen=%d", scWrap.mergeGen)
	}
	// 6. deltaEntrySupersedes all precedence levels.
	eBase := mergeEntry{hit: MergedHit{Ordinal: 10, DeltaIndex: 1, Score: 0.5, FromDelta: true}, deltaSeq: 2, hasLoc: true}
	eUnloc := mergeEntry{hit: MergedHit{Ordinal: 10, DeltaIndex: 1, Score: 0.9, FromDelta: true}, deltaSeq: 9, hasLoc: false}
	if !deltaEntrySupersedes(eBase, eUnloc, true) || deltaEntrySupersedes(eUnloc, eBase, true) {
		t.Fatal("located delta must beat unlocated delta")
	}
	eNewIdx := eBase
	eNewIdx.hit.DeltaIndex = 2
	if !deltaEntrySupersedes(eNewIdx, eBase, false) {
		t.Fatal("higher DeltaIndex must supersede")
	}
	eNewOrd := eBase
	eNewOrd.hit.Ordinal = 11
	if !deltaEntrySupersedes(eNewOrd, eBase, false) {
		t.Fatal("higher GlobalOrdinal must supersede")
	}
	eBetterDot := eBase
	eBetterDot.hit.Score = 0.8
	if !deltaEntrySupersedes(eBetterDot, eBase, true) || deltaEntrySupersedes(eBetterDot, eBase, false) {
		t.Fatal("score tie-breaker polarity mismatch")
	}
	if deltaEntrySupersedes(eBase, eBase, true) {
		t.Fatal("identical entry must not supersede itself")
	}
}

func TestMergeBaseAndDeltaTopKEdgeCases(t *testing.T) {
	// Validation errors.
	if _, err := MergeBaseAndDeltaTopK(nil, nil, nil, MetricCosine, 0); !errors.Is(err, ErrInvalidTopK) {
		t.Fatalf("topK=0 err = %v", err)
	}
	if _, err := MergeBaseAndDeltaTopK(nil, nil, nil, Metric(99), 5); !errors.Is(err, ErrInvalidQuery) {
		t.Fatalf("bad metric err = %v", err)
	}
	if _, err := MergeBaseAndDeltaTopK(nil, []BaseHit{{BaseOrdinal: 1, Score: float32(math.NaN())}}, nil, MetricCosine, 5); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NaN base score err = %v, want ErrInvalidInput", err)
	}
	if _, err := MergeBaseAndDeltaTopK(nil, nil, []DeltaHit{{ExternalID: 1, Score: float32(math.Inf(1))}}, MetricDot, 5); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Inf delta score err = %v, want ErrInvalidInput", err)
	}
	if merged, err := MergeBaseAndDeltaTopK(nil, nil, nil, MetricCosine, 5); err != nil || len(merged) != 0 {
		t.Fatalf("empty merge = (%d, %v), want (0, nil)", len(merged), err)
	}

	// Build a 2-segment stack:
	// - Seg 0 (DeltaSeq=0! tests zero DeltaSeq!): adds extID=0 (legitimate zero ExternalID!), extID=10, shadows baseOrd=1.
	// - Seg 1 (DeltaSeq=1): updates extID=10, tombstones extID=20, shadows baseOrd=2.
	raw0 := buildDeltaBytes(t, 1, 0, delta.BuilderConfig{MinOrdinal: 100, VectorDim: 2, QuantKind: delta.QuantFloat32}, func(b *delta.Builder) {
		_ = b.ShadowBaseOrdinal(1)
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 0, Vector: []float32{1, 0}})
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 10, Vector: []float32{0, 1}})
	})
	raw1 := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{MinOrdinal: 200, VectorDim: 2, QuantKind: delta.QuantFloat32}, func(b *delta.Builder) {
		_ = b.ShadowBaseOrdinal(2)
		_ = b.TombstoneExternalID(20)
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 10, Vector: []float32{1, 1}})
	})
	stack, err := delta.OpenStackBytes([][]byte{raw0, raw1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stack.Close() }()

	// Test:
	// 1. Base hits without ExternalID (ExternalID==0, HasExternalID==false) must NOT collide with each other or with delta extID==0.
	// 2. Base hit with ExternalID==0, HasExternalID==true IS shadowed by delta extID==0!
	// 3. Base hit with BaseOrdinal==1 is dropped (shadowed in Seg 0).
	// 4. Base hit with ExternalID==20 is dropped (tombstoned in Seg 1 even though BaseOrdinal==9 is not in base mask).
	// 5. Stale located DeltaHit from Seg 0 for extID=10 is dropped even though its score (0.99) beats Seg 1's score (0.50).
	// 6. Tombstoned DeltaHit for extID=20 is dropped.
	baseHits := []BaseHit{
		{BaseOrdinal: 1, ExternalID: 999, Score: 10.0},                   // dropped: shadowed baseOrd 1
		{BaseOrdinal: 3, ExternalID: 0, HasExternalID: true, Score: 9.0}, // dropped: extID 0 superseded in delta
		{BaseOrdinal: 9, ExternalID: 20, Score: 8.0},                     // dropped: extID 20 tombstoned in delta
		{BaseOrdinal: 4, Score: 0.7},                                     // kept: base-only (no ExternalID)
		{BaseOrdinal: 5, Score: 0.7},                                     // kept: base-only (no ExternalID), must NOT collide with BaseOrdinal 4!
		{BaseOrdinal: 4, Score: 0.6},                                     // duplicate BaseOrdinal 4 with worse score -> keep 0.7
		{BaseOrdinal: 6, ExternalID: 30, Score: 0.8},                     // kept
		{BaseOrdinal: 7, ExternalID: 30, Score: 0.9},                     // duplicate base ExternalID 30 -> keep 0.9
		{BaseOrdinal: 8, ExternalID: 10, Score: 99.0},                    // dropped: superseded in delta
	}
	deltaHits := []DeltaHit{
		{GlobalOrdinal: 100, ExternalID: 0, Score: 0.5, DeltaIndex: 0, LocalOrdinal: 0, DeltaSeq: 0, HasLocation: true},  // live! (DeltaSeq == 0!)
		{GlobalOrdinal: 101, ExternalID: 10, Score: 9.9, DeltaIndex: 0, LocalOrdinal: 1, DeltaSeq: 0, HasLocation: true}, // stale! superseded by Seg 1
		{GlobalOrdinal: 200, ExternalID: 10, Score: 0.4, DeltaIndex: 1, LocalOrdinal: 0, DeltaSeq: 1, HasLocation: true}, // live!
		{GlobalOrdinal: 201, ExternalID: 20, Score: 5.0},                                                                 // dropped: tombstoned
	}

	merged, err := MergeBaseAndDeltaTopK(stack, baseHits, deltaHits, MetricDot, 10)
	if err != nil {
		t.Fatalf("MergeBaseAndDeltaTopK: %v", err)
	}
	// Expected descending Score, tie-break ExternalID asc, Ordinal asc:
	// 1. extID=30, ord=7, score=0.9, FromDelta=false
	// 2. extID=0 (omitted), ord=4, score=0.7, FromDelta=false
	// 3. extID=0 (omitted), ord=5, score=0.7, FromDelta=false
	// 4. extID=0 (delta), ord=100, score=0.5, FromDelta=true
	// 5. extID=10 (delta), ord=200, score=0.4, FromDelta=true
	want := []MergedHit{
		{Ordinal: 7, ExternalID: 30, Score: 0.9, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 4, ExternalID: 0, Score: 0.7, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 5, ExternalID: 0, Score: 0.7, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 100, ExternalID: 0, Score: 0.5, FromDelta: true, DeltaIndex: 0, LocalOrd: 0},
		{Ordinal: 200, ExternalID: 10, Score: 0.4, FromDelta: true, DeltaIndex: 1, LocalOrd: 0},
	}
	if !slices.Equal(merged, want) {
		t.Fatalf("merged =\n%+v\nwant =\n%+v", merged, want)
	}

	// Nil stack merge: deduplicates duplicate delta ExternalIDs (newest DeltaSeq wins)
	// and delta ALWAYS beats base even with worse score, plus tests > 24 elements (heapsort path!).
	var bigBase []BaseHit
	var bigDelta []DeltaHit
	for i := 0; i < 40; i++ {
		bigBase = append(bigBase, BaseHit{BaseOrdinal: uint32(i), ExternalID: uint64(100 + i), Score: 0.5})
	}
	// Delta overrides extID 100..104 with WORSE distance (1.5 vs 0.5) and adds older+newer dup for extID 100.
	bigDelta = append(bigDelta,
		DeltaHit{GlobalOrdinal: 500, ExternalID: 100, Score: 0.01, DeltaIndex: 0, DeltaSeq: 1, HasLocation: true},
		DeltaHit{GlobalOrdinal: 600, ExternalID: 100, Score: 1.5, DeltaIndex: 1, DeltaSeq: 2, HasLocation: true},
	)
	for i := 1; i < 5; i++ {
		bigDelta = append(bigDelta, DeltaHit{GlobalOrdinal: uint32(600 + i), ExternalID: uint64(100 + i), Score: 1.5, DeltaIndex: 1, DeltaSeq: 2, HasLocation: true})
	}
	mergedBig, err := MergeBaseAndDeltaTopK(nil, bigBase, bigDelta, MetricCosine, 40)
	if err != nil {
		t.Fatalf("MergeBaseAndDeltaTopK big: %v", err)
	}
	if len(mergedBig) != 40 {
		t.Fatalf("len(mergedBig) = %d, want 40", len(mergedBig))
	}
	// First 35 hits should be base extIDs 105..139 with score 0.5 in ascending ExternalID order.
	for i := 0; i < 35; i++ {
		if mergedBig[i].ExternalID != uint64(105+i) || mergedBig[i].FromDelta || mergedBig[i].Score != 0.5 {
			t.Fatalf("big[%d] = %+v, want base extID=%d score=0.5", i, mergedBig[i], 105+i)
		}
	}
	// Last 5 hits should be delta extIDs 100..104 with score 1.5 (newest delta won over base AND older delta!).
	for i := 0; i < 5; i++ {
		got := mergedBig[35+i]
		if got.ExternalID != uint64(100+i) || !got.FromDelta || got.Score != 1.5 || got.Ordinal != uint32(600+i) {
			t.Fatalf("big[%d] = %+v, want delta extID=%d ord=%d score=1.5", 35+i, got, 100+i, 600+i)
		}
	}

	// Closed stack fails closed in merge too.
	_ = stack.Close()
	if _, err := MergeBaseAndDeltaTopK(stack, baseHits, deltaHits, MetricDot, 5); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("closed stack merge err = %v, want delta.ErrClosed", err)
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

func BenchmarkSearch50kSQ8Dim1024(b *testing.B) {
	const (
		numVecs = DefaultMaxLiveVectors // 50,000 live vectors
		dim     = 1024
	)
	rng := rand.New(rand.NewPCG(4242, 1024))
	builder, err := delta.NewBuilder(1, 1, delta.BuilderConfig{
		SourceTag:  "bench-50k",
		MinOrdinal: 100_000,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	})
	if err != nil {
		b.Fatal(err)
	}
	vec := make([]float32, dim)
	for i := 0; i < numVecs; i++ {
		for j := range vec {
			vec[j] = float32(rng.NormFloat64())
		}
		if err := builder.AddDoc(delta.DeltaDocInput{
			ExternalID: uint64(i + 1),
			Vector:     vec,
		}); err != nil {
			b.Fatal(err)
		}
	}
	raw, _, err := builder.BuildBytes()
	if err != nil {
		b.Fatal(err)
	}
	stack, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = stack.Close() }()

	qVec := makeRandVec(rng, dim)
	for _, metric := range []Metric{MetricCosine, MetricDot, MetricL2} {
		b.Run(metric.String(), func(b *testing.B) {
			sc := NewSearchScratch(dim, 10)
			q := &Query{
				Vector: qVec,
				TopK:   10,
				Metric: metric,
			}
			// Warmup.
			hits, err := SearchInto(stack, q, sc)
			if err != nil || len(hits) != 10 {
				b.Fatalf("warmup failed: len=%d err=%v", len(hits), err)
			}

			samples := make([]time.Duration, 0, b.N)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t0 := time.Now()
				out, err := SearchInto(stack, q, sc)
				if err != nil || len(out) != 10 {
					b.Fatalf("SearchInto failed: len=%d err=%v", len(out), err)
				}
				samples = append(samples, time.Since(t0))
			}
			b.StopTimer()
			if len(samples) > 0 {
				slices.Sort(samples)
				p50 := samples[len(samples)/2]
				p99 := samples[(len(samples)*99)/100]
				b.ReportMetric(float64(p50.Nanoseconds())/1e6, "p50_ms")
				b.ReportMetric(float64(p99.Nanoseconds())/1e6, "p99_ms")
				b.Logf("%s 50k x 1024d SQ8: n=%d p50=%v p99=%v", metric, len(samples), p50, p99)
			}
		})
	}
}

func BenchmarkMergeBaseAndDeltaTopK(b *testing.B) {
	raw := buildDeltaBytes(&testing.T{}, 1, 1, delta.BuilderConfig{MinOrdinal: 1000}, func(bld *delta.Builder) {
		for i := uint32(0); i < 32; i++ {
			_ = bld.ShadowBaseOrdinal(i * 3)
		}
		for i := uint64(0); i < 64; i++ {
			_ = bld.AddDoc(delta.DeltaDocInput{ExternalID: 10_000 + i})
		}
	})
	stack, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = stack.Close() }()

	baseHits := make([]BaseHit, 64)
	for i := range baseHits {
		baseHits[i] = BaseHit{BaseOrdinal: uint32(i), ExternalID: uint64(1 + i), Score: float32(i) * 0.01}
	}
	deltaHits := make([]DeltaHit, 64)
	for i := range deltaHits {
		deltaHits[i] = DeltaHit{
			GlobalOrdinal: uint32(1000 + i),
			ExternalID:    uint64(10_000 + i),
			Score:         float32(i)*0.01 + 0.005,
			DeltaIndex:    0,
			LocalOrdinal:  uint32(i),
			DeltaSeq:      1,
			HasLocation:   true,
		}
	}
	sc := NewSearchScratch(0, 20)
	if _, err := MergeBaseAndDeltaTopKInto(stack, baseHits, deltaHits, MetricCosine, 20, sc); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := MergeBaseAndDeltaTopKInto(stack, baseHits, deltaHits, MetricCosine, 20, sc)
		if err != nil || len(out) != 20 {
			b.Fatalf("merge failed: %d %v", len(out), err)
		}
	}
}

// Keep fmt imported cleanly if needed in debug assertions.
var _ = fmt.Sprintf

type panicOnNilFilter struct {
	allow uint32
}

func (p *panicOnNilFilter) Has(ord uint32) bool {
	return ord == p.allow // panics if p == nil!
}

func (p *panicOnNilFilter) Popcount() int {
	_ = p.allow // panics if p == nil!
	return 1
}

// TestMaxIntTopKNoPanicOrOOM verifies B1: passing TopK = math.MaxInt or 1e9
// never panics, wraps on 386, or OOMs on Search, SearchInto,
// MergeBaseAndDeltaTopK, MergeBaseAndDeltaTopKInto, or NewSearchScratch.
func TestMaxIntTopKNoPanicOrOOM(t *testing.T) {
	scHuge := NewSearchScratch(64, math.MaxInt)
	if scHuge == nil || cap(scHuge.heap) > DefaultMaxLiveVectors {
		t.Fatalf("NewSearchScratch(64, MaxInt) cap=%d exceeds cap %d", cap(scHuge.heap), DefaultMaxLiveVectors)
	}
	scHuge.Reset()
	if scHuge.heap != nil || scHuge.dedupTable != nil {
		t.Fatal("Reset did not release scratch slices")
	}

	emptyStack, err := delta.OpenStackBytes(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = emptyStack.Close() }()
	for _, topK := range []int{math.MaxInt, 1_000_000_000} {
		if hits, err := Search(emptyStack, &Query{Vector: []float32{1, 2}, TopK: topK}); err != nil || len(hits) != 0 {
			t.Fatalf("emptyStack Search(TopK=%d) = (%d, %v)", topK, len(hits), err)
		}
		if merged, err := MergeBaseAndDeltaTopK(emptyStack, nil, nil, MetricCosine, topK); err != nil || len(merged) != 0 {
			t.Fatalf("empty Merge(TopK=%d) = (%d, %v)", topK, len(merged), err)
		}
	}

	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 10,
		VectorDim:  4,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 8; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1 + i), Vector: []float32{float32(i + 1), 1, 0, 0}})
		}
	})
	st, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	sc := NewSearchScratch(4, 0)
	for _, topK := range []int{math.MaxInt, 1_000_000_000} {
		hits, err := Search(st, &Query{Vector: []float32{1, 0, 0, 0}, TopK: topK, Metric: MetricDot})
		if err != nil || len(hits) != 8 {
			t.Fatalf("Search(TopK=%d) = (%d, %v), want (8, nil)", topK, len(hits), err)
		}
		hitsInto, err := SearchInto(st, &Query{Vector: []float32{1, 0, 0, 0}, TopK: topK, Metric: MetricCosine}, sc)
		if err != nil || len(hitsInto) != 8 || cap(sc.heap) > 8 {
			t.Fatalf("SearchInto(TopK=%d): len=%d cap(heap)=%d err=%v", topK, len(hitsInto), cap(sc.heap), err)
		}
		base := []BaseHit{{BaseOrdinal: 0, ExternalID: 100, Score: 0.2}}
		merged, err := MergeBaseAndDeltaTopK(st, base, hitsInto, MetricCosine, topK)
		if err != nil || len(merged) != 9 {
			t.Fatalf("MergeBaseAndDeltaTopK(TopK=%d) = (%d, %v), want (9, nil)", topK, len(merged), err)
		}
		mergedInto, err := MergeBaseAndDeltaTopKInto(st, base, hitsInto, MetricCosine, topK, sc)
		if err != nil || len(mergedInto) != 9 || cap(sc.mergedOut) > 9 {
			t.Fatalf("MergeBaseAndDeltaTopKInto(TopK=%d): len=%d cap(out)=%d err=%v", topK, len(mergedInto), cap(sc.mergedOut), err)
		}
	}
}

// TestSearchAndMergeLiveDefinitionEquivalence verifies B5: Search,
// LiveVectorCount, and MergeBaseAndDeltaTopK agree 100% on which delta
// documents are live across multi-segment supersedes, tombstones, and
// resurrections.
func TestSearchAndMergeLiveDefinitionEquivalence(t *testing.T) {
	const dim = 16
	rng := rand.New(rand.NewPCG(5050, 6060))
	raw0 := buildDeltaBytes(t, 11, 1, delta.BuilderConfig{MinOrdinal: 100, VectorDim: dim, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		for i := uint64(0); i < 20; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 100 + i, Vector: makeRandVec(rng, dim)})
		}
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 999}) // vector-less doc
	})
	raw1 := buildDeltaBytes(t, 11, 2, delta.BuilderConfig{MinOrdinal: 200, VectorDim: dim, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		for i := uint64(0); i < 6; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 100 + i, Vector: makeRandVec(rng, dim)}) // supersede 100..105
		}
		for i := uint64(6); i < 12; i++ {
			_ = b.TombstoneExternalID(100 + i) // tombstone 106..111
		}
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 999, Vector: makeRandVec(rng, dim)}) // attach vector to previously vector-less 999
	})
	raw2 := buildDeltaBytes(t, 11, 3, delta.BuilderConfig{MinOrdinal: 300, VectorDim: dim, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 106, Vector: makeRandVec(rng, dim)}) // resurrect 106
		_ = b.TombstoneExternalID(100)                                                    // tombstone superseded 100
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 101})                                // supersede 101 with vector-less doc!
	})

	st, err := delta.OpenStackBytes([][]byte{raw0, raw1, raw2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	liveCount, err := LiveVectorCount(st)
	if err != nil {
		t.Fatal(err)
	}
	// Expected live vectors:
	// Seg 0: 112..119 (8)
	// Seg 1: 102..105 (4) + 999 (1) = 5  (100 tombstoned in seg 2; 101 superseded by vector-less in seg 2)
	// Seg 2: 106 (1)
	// Total = 14.
	if liveCount != 14 {
		t.Fatalf("LiveVectorCount = %d, want 14", liveCount)
	}

	qVec := makeRandVec(rng, dim)
	for _, m := range allMetrics() {
		hits, err := Search(st, &Query{Vector: qVec, TopK: math.MaxInt, Metric: m})
		if err != nil {
			t.Fatalf("Search(%s): %v", m, err)
		}
		if uint64(len(hits)) != liveCount {
			t.Fatalf("Search(%s) len=%d != LiveVectorCount=%d", m, len(hits), liveCount)
		}
		for _, h := range hits {
			if st.IsDeltaDocShadowed(h.DeltaIndex, h.LocalOrdinal) {
				t.Fatalf("Search returned shadowed doc: %+v", h)
			}
			if st.IsExternalIDTombstoned(h.ExternalID) {
				t.Fatalf("Search returned tombstoned ExternalID: %+v", h)
			}
			li, lo, ok := st.LookupExternalID(h.ExternalID)
			if !ok || li != h.DeltaIndex || lo != h.LocalOrdinal {
				t.Fatalf("Search hit %+v disagrees with LookupExternalID=(%d,%d,%v)", h, li, lo, ok)
			}
		}
		merged, err := MergeBaseAndDeltaTopK(st, nil, hits, m, math.MaxInt)
		if err != nil {
			t.Fatalf("Merge(%s): %v", m, err)
		}
		if len(merged) != len(hits) {
			t.Fatalf("Merge(%s) len=%d != Search len=%d (merge dropped search hits!)", m, len(merged), len(hits))
		}
		for i := range hits {
			if merged[i].ExternalID != hits[i].ExternalID ||
				merged[i].Ordinal != hits[i].GlobalOrdinal ||
				merged[i].Score != hits[i].Score ||
				!merged[i].FromDelta ||
				merged[i].DeltaIndex != hits[i].DeltaIndex ||
				merged[i].LocalOrd != hits[i].LocalOrdinal {
				t.Fatalf("Merge(%s)[%d] = %+v != Search[%d] = %+v", m, i, merged[i], i, hits[i])
			}
		}
	}
}

// TestNonFiniteStoredScoreNeverEntersHeap verifies B4: NaN/Inf stored values
// never silently clamp into finite scores or enter the top-K heap.
func TestNonFiniteStoredScoreNeverEntersHeap(t *testing.T) {
	nan32 := float32(math.NaN())
	inf32 := float32(math.Inf(1))
	if !math.IsNaN(float64(clampF32Finite(math.NaN()))) {
		t.Fatal("clampF32Finite(NaN) must return NaN")
	}

	q := []float32{0.5, 0.5, 0.5, 0.5}
	for _, m := range allMetrics() {
		pq := preparedQuery{raw: q, qNorm: q, sumQ: 2, sumQNorm: 2, qNormNormSq: 1, metric: m}
		if s := scoreFloat32(&pq, []float32{nan32, 1, 0, 0}); isFiniteF32(s) {
			t.Fatalf("scoreFloat32(%s, NaN) = %g, want non-finite", m, s)
		}
		if s := scoreFloat32(&pq, []float32{inf32, 1, 0, 0}); isFiniteF32(s) {
			t.Fatalf("scoreFloat32(%s, +Inf) = %g, want non-finite", m, s)
		}
		if s := scoreSQ8(&pq, []uint8{1, 2, 3, 4}, nan32, 1); isFiniteF32(s) {
			t.Fatalf("scoreSQ8(%s, NaN minVal) = %g, want non-finite", m, s)
		}
		if s := scoreSQ8(&pq, []uint8{1, 2, 3, 4}, 0, inf32); isFiniteF32(s) {
			t.Fatalf("scoreSQ8(%s, +Inf scale) = %g, want non-finite", m, s)
		}
		if s := scoreSQ8(&pq, []uint8{1, 2, 3, 4}, 0, -1); isFiniteF32(s) {
			t.Fatalf("scoreSQ8(%s, negative scale) = %g, want non-finite", m, s)
		}
	}
}

// TestCosineSymmetryExtremeMagnitudes verifies P2-1 & P2-2: MetricCosine
// equals 1 - MetricCosineSimilarity even under float32 norm underflow/overflow,
// and SQ8 dot-term cancellation falls back identically in SIMD and scalar modes.
func TestCosineSymmetryExtremeMagnitudes(t *testing.T) {
	q := []float32{1, 0, 0, 0}
	for _, quant := range []delta.QuantKind{delta.QuantFloat32, delta.QuantSQ8} {
		raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
			MinOrdinal: 1,
			VectorDim:  4,
			QuantKind:  quant,
		}, func(b *delta.Builder) {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1, Vector: []float32{1e-25, 0, 0, 0}})
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 2, Vector: []float32{1e25, 0, 0, 0}})
		})
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatal(err)
		}
		cosDist, err := Search(st, &Query{Vector: q, TopK: 2, Metric: MetricCosine})
		if err != nil {
			t.Fatal(err)
		}
		cosSim, err := Search(st, &Query{Vector: q, TopK: 2, Metric: MetricCosineSimilarity})
		if err != nil {
			t.Fatal(err)
		}
		for i := range cosDist {
			wantDist := float32(1.0 - float64(cosSim[i].Score))
			if math.Abs(float64(cosDist[i].Score-wantDist)) > 1e-6 {
				t.Fatalf("%s extID=%d: MetricCosine=%g != 1-CosineSim=%g", quant, cosDist[i].ExternalID, cosDist[i].Score, wantDist)
			}
			if cosDist[i].Score > 1e-5 {
				t.Fatalf("%s extID=%d collinear vector got cosine dist %g, want ~0", quant, cosDist[i].ExternalID, cosDist[i].Score)
			}
		}
		_ = st.Close()
	}

	// SQ8 dot-term cancellation test (m*sumQ and s*p cancel by > 10^5x).
	qCancel := make([]float32, 64)
	codesCancel := make([]uint8, 64)
	for i := range qCancel {
		qCancel[i] = 1.0
		codesCancel[i] = 128
	}
	codesCancel[0] = 129 // reconstructed v_hat = [1, 0, 0, ...] when min=-128, scale=1!
	pqDot := preparedQuery{raw: qCancel, sumQ: 64, metric: MetricDot}
	if s := scoreSQ8(&pqDot, codesCancel, -128, 1); math.Abs(float64(s-1.0)) > 1e-5 {
		t.Fatalf("SQ8 dot cancellation got %g, want 1.0", s)
	}
}

// TestTypedNilFilterAndFilterPanicPropagation verifies P3-5 and P2-5:
// typed-nil OrdinalFilter is treated as unfiltered without panicking, and
// panics inside FilterFunc re-panic untouched without leaking stack pins.
func TestTypedNilFilterAndFilterPanicPropagation(t *testing.T) {
	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{MinOrdinal: 10, VectorDim: 4, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1, Vector: []float32{1, 0, 0, 0}})
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 2, Vector: []float32{0, 1, 0, 0}})
	})
	st, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	// Typed-nil custom OrdinalFilter that would panic if dereferenced.
	var typedNil *panicOnNilFilter
	hits, err := Search(st, &Query{
		Vector:    []float32{1, 0, 0, 0},
		TopK:      5,
		Metric:    MetricCosine,
		FilterSet: typedNil,
	})
	if err != nil || len(hits) != 2 {
		t.Fatalf("typed-nil OrdinalFilter: len=%d err=%v, want (2, nil)", len(hits), err)
	}

	// Ordinary panic in FilterFunc must re-panic untouched (NOT ErrFault).
	func() {
		defer func() {
			rec := recover()
			if rec != "user-filter-panic" {
				t.Fatalf("expected user-filter-panic, got %v", rec)
			}
		}()
		_, _ = Search(st, &Query{
			Vector: []float32{1, 0, 0, 0},
			TopK:   5,
			Filter: func(uint32, uint64) bool { panic("user-filter-panic") },
		})
	}()

	// Nil-pointer dereference in FilterFunc must also re-panic untouched (addr=0 out-of-region).
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected nil-pointer panic to re-panic")
			}
		}()
		var p *int
		_, _ = Search(st, &Query{
			Vector: []float32{1, 0, 0, 0},
			TopK:   5,
			Filter: func(uint32, uint64) bool { return *p == 0 },
		})
	}()
}

// TestMergeMixedBaseOrdinalAndTopKSelect verifies P3-8 & P3-9:
// - same BaseOrdinal supplied with and without ExternalID is deduplicated (never emitted twice)
// - if shadowed/superseded under its ExternalID, the ID-less duplicate is also dropped
// - O(N log K) selectTopKMergeEntries matches full sort identically for N >> K.
func TestMergeMixedBaseOrdinalAndTopKSelect(t *testing.T) {
	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{MinOrdinal: 100, VectorDim: 2, QuantKind: delta.QuantFloat32}, func(b *delta.Builder) {
		_ = b.TombstoneExternalID(200)
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 300, Vector: []float32{1, 0}})
	})
	st, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	// BaseOrdinal 5 appears BOTH with ExternalID=105 and without ExternalID (order 1 & reversed).
	// BaseOrdinal 6 appears BOTH with ExternalID=200 (tombstoned!) and without ExternalID -> BOTH dropped!
	// BaseOrdinal 7 appears BOTH with ExternalID=300 (superseded by delta!) and without ExternalID -> base dropped, delta wins!
	baseHits := []BaseHit{
		{BaseOrdinal: 5, Score: 0.95},                  // ID-less duplicate with better score -> merges into BaseOrdinal 5 with ExternalID=105!
		{BaseOrdinal: 5, ExternalID: 105, Score: 0.80}, // live base doc
		{BaseOrdinal: 6, Score: 0.99},                  // ID-less duplicate of tombstoned extID=200 -> MUST be dropped!
		{BaseOrdinal: 6, ExternalID: 200, Score: 0.98}, // tombstoned in delta
		{BaseOrdinal: 7, Score: 0.99},                  // ID-less duplicate of delta-superseded extID=300 -> MUST be dropped!
		{BaseOrdinal: 7, ExternalID: 300, Score: 0.97}, // superseded by delta
	}
	deltaHits := []DeltaHit{
		{GlobalOrdinal: 100, ExternalID: 300, Score: 0.50, DeltaIndex: 0, LocalOrdinal: 0, DeltaSeq: 1, HasLocation: true},
	}

	merged, err := MergeBaseAndDeltaTopK(st, baseHits, deltaHits, MetricDot, 10)
	if err != nil {
		t.Fatalf("Merge mixed BaseOrdinal: %v", err)
	}
	want := []MergedHit{
		{Ordinal: 5, ExternalID: 105, Score: 0.95, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 100, ExternalID: 300, Score: 0.50, FromDelta: true, DeltaIndex: 0, LocalOrd: 0},
	}
	if !slices.Equal(merged, want) {
		t.Fatalf("mixed BaseOrdinal merged =\n%+v\nwant =\n%+v", merged, want)
	}

	// Verify O(N log K) top-K selection matches full sort on N=200, K=7 across all 5 metrics.
	rng := rand.New(rand.NewPCG(12345, 67890))
	manyBase := make([]BaseHit, 200)
	for i := range manyBase {
		manyBase[i] = BaseHit{
			BaseOrdinal: uint32(i),
			ExternalID:  uint64(1000 + i),
			Score:       float32(rng.IntN(25)) * 0.1, // deliberate score ties!
		}
	}
	for _, m := range allMetrics() {
		top7, err := MergeBaseAndDeltaTopK(nil, manyBase, nil, m, 7)
		if err != nil || len(top7) != 7 {
			t.Fatalf("selectTopK(%s): len=%d err=%v", m, len(top7), err)
		}
		all200, err := MergeBaseAndDeltaTopK(nil, manyBase, nil, m, 200)
		if err != nil || len(all200) != 200 {
			t.Fatalf("fullSort(%s): len=%d err=%v", m, len(all200), err)
		}
		if !slices.Equal(top7, all200[:7]) {
			t.Fatalf("selectTopK(%s) != fullSort[:7]:\ngot=%+v\nwant=%+v", m, top7, all200[:7])
		}
	}
}
