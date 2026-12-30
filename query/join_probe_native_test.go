package query

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
	exprjit "github.com/thesyncim/vibeexpr"
)

func buildTestInt64JoinBuild(t testing.TB, buildKeys []int64, bloomDisabled bool) *joinBuild {
	t.Helper()
	b := &joinBuild{}
	b.reset()
	b.bloomDisabled = bloomDisabled
	for i, k := range buildKeys {
		cell := scalar{kind: kindNumber, isInt: true, ival: k}
		if err := b.add(cell, store.Location{Chunk: uint32(i >> 8), Slot: uint8(i)}); err != nil {
			t.Fatalf("joinBuild.add: %v", err)
		}
	}
	if err := b.index(); err != nil {
		t.Fatalf("joinBuild.index: %v", err)
	}
	return b
}

func probeInt64GoRef(b *joinBuild, dst []uint32, keys []int64, start, end int, useBloom bool, sc *joinProbeScratch) []uint32 {
	bloomOn := useBloom && b.bloom.active()
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		hi := min(base+joinProbeChunkSize, end)
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, chunkLen, sc, &pr)
		dst = b.finishInt64RowsChunk(dst, keys, base, chunkLen, joinProbeSemi, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func TestJoinProbeNativeSemiParityAndZeroAlloc(t *testing.T) {
	if !exprjit.NativeJITSupported() {
		t.Skip("native JIT disabled or unsupported")
	}

	buildSizes := []int{0, 1, 63, 64, 256, 4096}
	selectivities := []int{0, 1, 10, 50, 100}
	for _, nb := range buildSizes {
		buildKeys := make([]int64, nb)
		for i := range buildKeys {
			k := int64(i*7 - nb*3)
			if i%17 == 0 && i > 0 {
				k = buildKeys[i-1] // duplicates
			}
			buildKeys[i] = k
		}
		b := buildTestInt64JoinBuild(t, buildKeys, false)

		for _, sel := range selectivities {
			const nProbe = 2048
			probeKeys := make([]int64, nProbe)
			for i := range probeKeys {
				if nb > 0 && (i%100) < sel {
					probeKeys[i] = buildKeys[i%nb]
				} else {
					probeKeys[i] = int64(1_000_000 + i*13)
				}
			}
			for _, start := range []int{0, 137} {
				var scGot, scRef joinProbeScratch
				got := b.probeInt64RowsMorsel(nil, probeKeys, start, nProbe, joinProbeSemi, true, &scGot)
				want := probeInt64GoRef(b, nil, probeKeys, start, nProbe, true, &scRef)
				if !slices.Equal(got, want) {
					t.Fatalf("nb=%d sel=%d start=%d mismatch: gotLen=%d wantLen=%d", nb, sel, start, len(got), len(want))
				}
				if scGot.stats.Matched != scRef.stats.Matched || scGot.stats.Tested != scRef.stats.Tested {
					t.Fatalf("nb=%d sel=%d start=%d stats mismatch: got=%+v want=%+v", nb, sel, start, scGot.stats, scRef.stats)
				}
			}
		}

		if nb >= 256 {
			// Verify parallel morsel safety under -race.
			probeKeys := make([]int64, 16384)
			for i := range probeKeys {
				if i%10 == 0 {
					probeKeys[i] = buildKeys[i%nb]
				} else {
					probeKeys[i] = int64(2_000_000 + i)
				}
			}
			var arena joinProbeArena
			got, _ := b.runProbeBatchRows(nil, nil, probeKeys, true, joinProbeSemi, joinProbeOptions{Workers: 4, MorselSize: 1024}, &arena)
			var scRef joinProbeScratch
			want := probeInt64GoRef(b, nil, probeKeys, 0, len(probeKeys), true, &scRef)
			if !slices.Equal(got, want) {
				t.Fatalf("parallel nb=%d mismatch: gotLen=%d wantLen=%d", nb, len(got), len(want))
			}

			// Warm 0 allocs/op check.
			dst := make([]uint32, 0, len(probeKeys))
			var sc joinProbeScratch
			dst = b.probeInt64RowsMorsel(dst[:0], probeKeys, 0, len(probeKeys), joinProbeSemi, true, &sc)
			if allocs := testing.AllocsPerRun(50, func() {
				sc.stats = joinProbeStats{}
				dst = b.probeInt64RowsMorsel(dst[:0], probeKeys, 0, len(probeKeys), joinProbeSemi, true, &sc)
			}); allocs != 0 {
				t.Fatalf("nb=%d warm probeInt64RowsMorsel allocs=%.2f, want 0", nb, allocs)
			}
		}
	}
}

func BenchmarkJoinProbeSemiNativeVsGo(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const nProbe = 65536
	for _, nBuild := range []int{4096, 32768} {
		buildKeys := make([]int64, nBuild)
		for i := range buildKeys {
			buildKeys[i] = int64(i * 100)
		}
		jb := buildTestInt64JoinBuild(b, buildKeys, false)
		aux := jb.ensureNativeSemiTables()

		for _, sel := range []int{1, 10, 50} {
			probeKeys := make([]int64, nProbe)
			for i := range probeKeys {
				if i%100 < sel {
					probeKeys[i] = buildKeys[i%nBuild]
				} else {
					probeKeys[i] = int64(nBuild*100 + i*100 + 1)
				}
			}
			dst := make([]uint32, 0, nProbe)
			b.Run(fmt.Sprintf("build=%d/sel=%dpct/GoJoinBloom", nBuild, sel), func(b *testing.B) {
				var sc joinProbeScratch
				b.ReportAllocs()
				for range b.N {
					sc.stats = joinProbeStats{}
					dst = probeInt64GoRef(jb, dst[:0], probeKeys, 0, nProbe, true, &sc)
				}
				_ = dst
			})
			b.Run(fmt.Sprintf("build=%d/sel=%dpct/NativeChunk256", nBuild, sel), func(b *testing.B) {
				var sc joinProbeScratch
				b.ReportAllocs()
				for range b.N {
					sc.stats = joinProbeStats{}
					dst, _ = jb.probeInt64SemiNative(dst[:0], probeKeys, 0, nProbe, &sc)
				}
				_ = dst
			})
			cp := getNativeSemiJoinProg()
			fullOut := make([]uint32, nProbe)
			in := &exprjit.EvalInput{
				RowCount:   nProbe,
				Cols:       [exprjit.MaxCols][]int64{0: probeKeys},
				OutIndices: fullOut,
			}
			in.ProbeSlotKeys[0] = aux.nativeKeys
			in.ProbeSlotOccupied[0] = aux.nativeOcc
			in.BloomBlocks[0] = aux.nativeBloom
			in.BloomBlockMask[0] = aux.nativeBloomMask
			b.Run(fmt.Sprintf("build=%d/sel=%dpct/NativeFullMorsel", nBuild, sel), func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					var res exprjit.EvalResult
					if err := cp.Eval(in, &res); err != nil {
						b.Fatal(err)
					}
					dst = dst[:0]
					dst = append(dst, fullOut[:res.Count]...)
				}
				_ = dst
			})
		}
	}
}

func BenchmarkJoinProbeSemiBuildAndProbe(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const nProbe = 65536
	for _, nBuild := range []int{4096, 32768} {
		buildKeys := make([]int64, nBuild)
		for i := range buildKeys {
			buildKeys[i] = int64(i * 100)
		}
		probeKeys := make([]int64, nProbe)
		for i := range probeKeys {
			if i%10 == 0 {
				probeKeys[i] = buildKeys[i%nBuild]
			} else {
				probeKeys[i] = int64(nBuild*100 + i*100 + 1)
			}
		}
		dst := make([]uint32, 0, nProbe)
		jbGo := buildTestInt64JoinBuild(b, buildKeys, false)
		jbNat := buildTestInt64JoinBuild(b, buildKeys, false)
		b.Run(fmt.Sprintf("build=%d/GoBuildAndProbe", nBuild), func(b *testing.B) {
			var sc joinProbeScratch
			b.ReportAllocs()
			for range b.N {
				jbGo.reset()
				for i, k := range buildKeys {
					_ = jbGo.add(scalar{kind: kindNumber, isInt: true, ival: k}, store.Location{Chunk: uint32(i >> 8), Slot: uint8(i)})
				}
				_ = jbGo.index()
				sc.stats = joinProbeStats{}
				dst = probeInt64GoRef(jbGo, dst[:0], probeKeys, 0, nProbe, true, &sc)
			}
			_ = dst
		})
		b.Run(fmt.Sprintf("build=%d/NativeBuildAndProbe", nBuild), func(b *testing.B) {
			var sc joinProbeScratch
			b.ReportAllocs()
			for range b.N {
				jbNat.reset()
				for i, k := range buildKeys {
					_ = jbNat.add(scalar{kind: kindNumber, isInt: true, ival: k}, store.Location{Chunk: uint32(i >> 8), Slot: uint8(i)})
				}
				_ = jbNat.index()
				sc.stats = joinProbeStats{}
				dst = jbNat.probeInt64RowsMorsel(dst[:0], probeKeys, 0, nProbe, joinProbeSemi, true, &sc)
			}
			_ = dst
		})
	}
}
