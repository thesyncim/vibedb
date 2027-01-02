package query

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibetin/tin"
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

// --- Wave 16 Lane 16.3 tests & benchmarks ---

func buildTestCompositeJoinBuild(t testing.TB, keys []joinCompositeKey, bloomDisabled bool) *joinBuild {
	t.Helper()
	b := &joinBuild{}
	b.resetComposite()
	b.bloomDisabled = bloomDisabled
	for i, k := range keys {
		if err := b.addComposite(k.id, k.tag, store.Location{Chunk: uint32(i >> 8), Slot: uint8(i)}); err != nil {
			t.Fatalf("addComposite: %v", err)
		}
	}
	if err := b.indexComposite(); err != nil {
		t.Fatalf("indexComposite: %v", err)
	}
	return b
}

func buildTestStringJoinBuild(t testing.TB, keys []string, bloomDisabled bool) *joinBuild {
	t.Helper()
	b := &joinBuild{}
	b.reset()
	b.bloomDisabled = bloomDisabled
	for i, s := range keys {
		if err := b.add(scalar{kind: kindString, sval: s}, store.Location{Chunk: uint32(i >> 8), Slot: uint8(i)}); err != nil {
			t.Fatalf("joinBuild.add string: %v", err)
		}
	}
	if err := b.index(); err != nil {
		t.Fatalf("joinBuild.index string: %v", err)
	}
	return b
}

func TestJoinProbeNativeAntiInt64ParityAndZeroAlloc(t *testing.T) {
	const nBuild = 512
	buildKeys := make([]int64, nBuild)
	for i := range buildKeys {
		buildKeys[i] = int64(i * 11)
	}
	b := buildTestInt64JoinBuild(t, buildKeys, false)

	const nProbe = 2048
	probeKeys := make([]int64, nProbe)
	nulls := make([]uint64, (nProbe+63)>>6)
	for i := range probeKeys {
		switch {
		case i%19 == 0:
			nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			probeKeys[i] = buildKeys[0] // must be treated as NULL -> kept by anti-join
		case i%5 == 0:
			probeKeys[i] = buildKeys[i%nBuild]
		default:
			probeKeys[i] = int64(500_000 + i*7)
		}
	}

	// Exact Go reference for anti-join with NULL keys.
	buildSet := make(map[int64]bool, nBuild)
	for _, k := range buildKeys {
		buildSet[k] = true
	}
	var want []uint32
	for i, k := range probeKeys {
		isNull := (nulls[i>>6]>>(uint(i)&63))&1 != 0
		if isNull || !buildSet[k] {
			want = append(want, uint32(i))
		}
	}

	// Non-null parity through probeInt64RowsMorsel.
	var scGot, scGo joinProbeScratch
	gotNoNull := b.probeInt64RowsMorsel(nil, probeKeys, 0, nProbe, joinProbeAnti, true, &scGot)
	var wantNoNull []uint32
	for i, k := range probeKeys {
		if !buildSet[k] {
			wantNoNull = append(wantNoNull, uint32(i))
		}
	}
	if !slices.Equal(gotNoNull, wantNoNull) {
		t.Fatalf("int64 anti no-null mismatch: gotLen=%d wantLen=%d", len(gotNoNull), len(wantNoNull))
	}

	if !exprjit.NativeJITSupported() {
		return
	}
	// Null-bearing anti-join via native OpIsNull OR OpNot(Bloom AND Hash).
	for _, start := range []int{0, 137} {
		var sc joinProbeScratch
		got, ok := b.probeInt64RowsNative(nil, probeKeys, nulls, start, nProbe, joinProbeAnti, &sc)
		if !ok {
			t.Fatalf("start=%d expected native anti probe", start)
		}
		var wantSub []uint32
		for _, idx := range want {
			if int(idx) >= start {
				wantSub = append(wantSub, idx)
			}
		}
		if !slices.Equal(got, wantSub) {
			t.Fatalf("start=%d int64 anti null mismatch: gotLen=%d wantLen=%d", start, len(got), len(wantSub))
		}
	}

	// Verify direct OpIsNull OR OpNot(OpAnd(OpBloomProbe, OpHashProbeSlotExists))
	// native program matches exact anti-join semantics too.
	antiCP := getNativeAntiJoinProg()
	if antiCP == nil {
		t.Fatal("expected native OpNot anti-join program")
	}
	antiAux := b.ensureNativeSemiTables()
	antiOut := make([]uint32, nProbe)
	var antiIn exprjit.EvalInput
	antiIn.RowCount = nProbe
	antiIn.Cols[0] = probeKeys
	antiIn.ColNulls[0] = nulls
	antiIn.ProbeSlotKeys[0] = antiAux.nativeKeys
	antiIn.ProbeSlotOccupied[0] = antiAux.nativeOcc
	antiIn.BloomBlocks[0] = antiAux.nativeBloom
	antiIn.BloomBlockMask[0] = antiAux.nativeBloomMask
	antiIn.OutIndices = antiOut
	var antiRes exprjit.EvalResult
	if err := antiCP.Eval(&antiIn, &antiRes); err != nil {
		t.Fatalf("antiCP.Eval: %v", err)
	}
	if !slices.Equal(antiOut[:antiRes.Count], want) {
		t.Fatalf("direct OpNot anti mismatch: gotLen=%d wantLen=%d", antiRes.Count, len(want))
	}

	dst := make([]uint32, 0, nProbe)
	var sc joinProbeScratch
	dst = b.probeInt64RowsMorsel(dst[:0], probeKeys, 0, nProbe, joinProbeAnti, true, &sc)
	if allocs := testing.AllocsPerRun(50, func() {
		sc.stats = joinProbeStats{}
		dst = b.probeInt64RowsMorsel(dst[:0], probeKeys, 0, nProbe, joinProbeAnti, true, &sc)
	}); allocs != 0 {
		t.Fatalf("warm int64 anti probe allocs=%.2f, want 0", allocs)
	}
	// Warm 0 allocs/op check for unaligned start with non-nil nulls (catches chunkNulls escape).
	dst, _ = b.probeInt64RowsNative(dst[:0], probeKeys, nulls, 137, nProbe, joinProbeAnti, &sc)
	if allocs := testing.AllocsPerRun(50, func() {
		sc.stats = joinProbeStats{}
		var ok bool
		dst, ok = b.probeInt64RowsNative(dst[:0], probeKeys, nulls, 137, nProbe, joinProbeAnti, &sc)
		if !ok {
			t.Fatal("expected native anti probe")
		}
	}); allocs != 0 {
		t.Fatalf("warm unaligned-null int64 anti probe allocs=%.2f, want 0", allocs)
	}
	_ = scGo
}

func TestJoinProbeCompositeAndStringParityCollisionsAndZeroAlloc(t *testing.T) {
	const nBuild = 512
	compBuild := make([]joinCompositeKey, nBuild)
	strBuild := make([]string, nBuild)
	compSet := make(map[joinCompositeKey]bool, nBuild)
	strSet := make(map[string]bool, nBuild)
	for i := range nBuild {
		tag := fmt.Sprintf("00000000-0000-4000-8000-%012x", i*17+3)
		k := joinCompositeKey{id: int64(i % 64), tag: tag}
		compBuild[i] = k
		strBuild[i] = tag
		compSet[k] = true
		strSet[tag] = true
	}
	jbComp := buildTestCompositeJoinBuild(t, compBuild, false)
	jbStr := buildTestStringJoinBuild(t, strBuild, false)

	const nProbe = 2048
	compProbe := make([]joinCompositeKey, nProbe)
	strProbe := make([]scalar, nProbe)
	nulls := make([]uint64, (nProbe+63)>>6)
	var wantCompSemi, wantCompAnti, wantStrSemi, wantStrAnti []uint32
	for i := range nProbe {
		switch {
		case i%23 == 0:
			nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			compProbe[i] = compBuild[0]
			strProbe[i] = scalar{kind: kindNull}
			wantCompAnti = append(wantCompAnti, uint32(i))
			wantStrAnti = append(wantStrAnti, uint32(i))
		case i%7 == 0:
			k := compBuild[i%nBuild]
			compProbe[i] = k
			strProbe[i] = scalar{kind: kindString, sval: k.tag}
			wantCompSemi = append(wantCompSemi, uint32(i))
			wantStrSemi = append(wantStrSemi, uint32(i))
		default:
			tag := fmt.Sprintf("ffffffff-0000-4000-8000-%012x", i*31+9)
			k := joinCompositeKey{id: int64(i % 64), tag: tag}
			compProbe[i] = k
			strProbe[i] = scalar{kind: kindString, sval: tag}
			if compSet[k] {
				wantCompSemi = append(wantCompSemi, uint32(i))
			} else {
				wantCompAnti = append(wantCompAnti, uint32(i))
			}
			if strSet[tag] {
				wantStrSemi = append(wantStrSemi, uint32(i))
			} else {
				wantStrAnti = append(wantStrAnti, uint32(i))
			}
		}
	}

	// Inject synthetic 64-bit digest collisions into the native tables for two
	// non-matching probe keys to prove exact verification catches 100% of collisions
	// (zero false positives on SEMI, zero false negatives on ANTI).
	if exprjit.NativeJITSupported() {
		compAux := jbComp.ensureNativeSemiTables()
		strAux := jbStr.ensureNativeSemiTables()
		if compAux == nil || strAux == nil {
			t.Fatal("expected native tables to be built")
		}
		collIdx := 1 // guaranteed non-matching (1%23 != 0, 1%7 != 0)
		collCompDigest := int64(hashCompositeJoinKey(jbComp.seed, compProbe[collIdx].id, compProbe[collIdx].tag))
		collStrDigest := hashStringJoinDigest(jbStr.seed, strProbe[collIdx].sval)
		compAux.insertNativeKey(collCompDigest, uint64(len(compAux.nativeKeys)-1), compAux.nativeBloomMask)
		strAux.insertNativeKey(collStrDigest, uint64(len(strAux.nativeKeys)-1), strAux.nativeBloomMask)
	}

	var sc joinProbeScratch
	gotCompSemi := jbComp.probeCompositeRowsMorsel(nil, compProbe, nulls, 0, nProbe, joinProbeSemi, true, &sc)
	if !slices.Equal(gotCompSemi, wantCompSemi) {
		t.Fatalf("composite semi mismatch: gotLen=%d wantLen=%d", len(gotCompSemi), len(wantCompSemi))
	}
	sc.stats = joinProbeStats{}
	gotCompAnti := jbComp.probeCompositeRowsMorsel(nil, compProbe, nulls, 0, nProbe, joinProbeAnti, true, &sc)
	if !slices.Equal(gotCompAnti, wantCompAnti) {
		t.Fatalf("composite anti mismatch: gotLen=%d wantLen=%d", len(gotCompAnti), len(wantCompAnti))
	}
	sc.stats = joinProbeStats{}
	gotCompGoSemi := jbComp.probeCompositeRowsGo(nil, compProbe, nulls, 0, nProbe, joinProbeSemi, true, &sc)
	if !slices.Equal(gotCompGoSemi, wantCompSemi) {
		t.Fatalf("composite Go semi mismatch: gotLen=%d wantLen=%d", len(gotCompGoSemi), len(wantCompSemi))
	}
	sc.stats = joinProbeStats{}
	gotCompGoAnti := jbComp.probeCompositeRowsGo(nil, compProbe, nulls, 0, nProbe, joinProbeAnti, true, &sc)
	if !slices.Equal(gotCompGoAnti, wantCompAnti) {
		t.Fatalf("composite Go anti mismatch: gotLen=%d wantLen=%d", len(gotCompGoAnti), len(wantCompAnti))
	}

	sc.stats = joinProbeStats{}
	gotStrSemi := jbStr.probeRowsMorsel(nil, strProbe, 0, nProbe, joinProbeSemi, true, &sc)
	if !slices.Equal(gotStrSemi, wantStrSemi) {
		t.Fatalf("string semi mismatch: gotLen=%d wantLen=%d", len(gotStrSemi), len(wantStrSemi))
	}
	sc.stats = joinProbeStats{}
	gotStrAnti := jbStr.probeRowsMorsel(nil, strProbe, 0, nProbe, joinProbeAnti, true, &sc)
	if !slices.Equal(gotStrAnti, wantStrAnti) {
		t.Fatalf("string anti mismatch: gotLen=%d wantLen=%d", len(gotStrAnti), len(wantStrAnti))
	}

	if !exprjit.NativeJITSupported() {
		return
	}
	// Warm 0 allocs/op checks for composite and string semi/anti.
	dst := make([]uint32, 0, nProbe)
	dst = jbComp.probeCompositeRowsMorsel(dst[:0], compProbe, nulls, 0, nProbe, joinProbeSemi, true, &sc)
	if allocs := testing.AllocsPerRun(50, func() {
		sc.stats = joinProbeStats{}
		dst = jbComp.probeCompositeRowsMorsel(dst[:0], compProbe, nulls, 0, nProbe, joinProbeSemi, true, &sc)
	}); allocs != 0 {
		t.Fatalf("warm composite semi allocs=%.2f, want 0", allocs)
	}
	dst = jbComp.probeCompositeRowsMorsel(dst[:0], compProbe, nulls, 0, nProbe, joinProbeAnti, true, &sc)
	if allocs := testing.AllocsPerRun(50, func() {
		sc.stats = joinProbeStats{}
		dst = jbComp.probeCompositeRowsMorsel(dst[:0], compProbe, nulls, 0, nProbe, joinProbeAnti, true, &sc)
	}); allocs != 0 {
		t.Fatalf("warm composite anti allocs=%.2f, want 0", allocs)
	}
	dst = jbStr.probeRowsMorsel(dst[:0], strProbe, 0, nProbe, joinProbeSemi, true, &sc)
	if allocs := testing.AllocsPerRun(50, func() {
		sc.stats = joinProbeStats{}
		dst = jbStr.probeRowsMorsel(dst[:0], strProbe, 0, nProbe, joinProbeSemi, true, &sc)
	}); allocs != 0 {
		t.Fatalf("warm string semi allocs=%.2f, want 0", allocs)
	}
	dst = jbStr.probeRowsMorsel(dst[:0], strProbe, 0, nProbe, joinProbeAnti, true, &sc)
	if allocs := testing.AllocsPerRun(50, func() {
		sc.stats = joinProbeStats{}
		dst = jbStr.probeRowsMorsel(dst[:0], strProbe, 0, nProbe, joinProbeAnti, true, &sc)
	}); allocs != 0 {
		t.Fatalf("warm string anti allocs=%.2f, want 0", allocs)
	}
}

func TestJoinProbeFusedMultiTableParityAndZeroAlloc(t *testing.T) {
	const (
		nBuild = 256
		nProbe = 4096
	)
	intBuild0 := make([]int64, nBuild)
	intBuild1 := make([]int64, nBuild)
	strBuild := make([]string, nBuild)
	compBuild := make([]joinCompositeKey, nBuild)
	for i := range nBuild {
		intBuild0[i] = int64(i * 2)
		intBuild1[i] = int64(i*4 + 1)
		strBuild[i] = fmt.Sprintf("tenant-%04d", i%32)
		compBuild[i] = joinCompositeKey{id: int64(i % 16), tag: fmt.Sprintf("ev-%04d", i)}
	}
	jb0 := buildTestInt64JoinBuild(t, intBuild0, false)
	jb1 := buildTestInt64JoinBuild(t, intBuild1, false)
	jb2 := buildTestStringJoinBuild(t, strBuild, false)
	jb3 := buildTestCompositeJoinBuild(t, compBuild, false)

	k0 := make([]int64, nProbe)
	k1 := make([]int64, nProbe)
	k2 := make([]scalar, nProbe)
	k3 := make([]joinCompositeKey, nProbe)
	n1 := make([]uint64, (nProbe+63)>>6)
	n3 := make([]uint64, (nProbe+63)>>6)
	for i := range nProbe {
		k0[i] = int64((i % 300) * 2)
		k1[i] = int64((i % 400) * 3)
		if i%37 == 0 {
			n1[i>>6] |= uint64(1) << (uint(i) & 63)
		}
		if i%19 == 0 {
			k2[i] = scalar{kind: kindNull}
		} else {
			k2[i] = scalar{kind: kindString, sval: fmt.Sprintf("tenant-%04d", i%48)}
		}
		if i%29 == 0 {
			n3[i>>6] |= uint64(1) << (uint(i) & 63)
			k3[i] = compBuild[0]
		} else {
			k3[i] = joinCompositeKey{id: int64(i % 16), tag: fmt.Sprintf("ev-%04d", i%512)}
		}
	}

	specs := []joinFusedProbeSpec{
		{build: jb0, intKeys: k0, anti: false},
		{build: jb1, intKeys: k1, nulls: n1, anti: true},
		{build: jb2, strKeys: k2, anti: false},
		{build: jb3, compKeys: k3, nulls: n3, anti: true},
	}

	var scGot, scRef joinProbeScratch
	want := probeFusedGo(nil, specs, nProbe, &scRef)
	got, _ := probeFusedNative(nil, specs, nProbe, &scGot)
	if !slices.Equal(got, want) {
		t.Fatalf("fused 4-table mismatch: gotLen=%d wantLen=%d", len(got), len(want))
	}

	// Verify exact int64 4-table fused native path (zero digest verification).
	exactSpecs := []joinFusedProbeSpec{
		{build: jb0, intKeys: k0, anti: false},
		{build: jb1, intKeys: k1, nulls: n1, anti: true},
		{build: jb0, intKeys: k0, anti: false},
		{build: jb1, intKeys: k1, anti: true},
	}
	wantExact := probeFusedGo(nil, exactSpecs, nProbe, &scRef)
	gotExact, _ := probeFusedNative(nil, exactSpecs, nProbe, &scGot)
	if !slices.Equal(gotExact, wantExact) {
		t.Fatalf("fused 4-table exact mismatch: gotLen=%d wantLen=%d", len(gotExact), len(wantExact))
	}

	if !exprjit.NativeJITSupported() {
		return
	}
	dst := make([]uint32, 0, nProbe)
	dst, _ = probeFusedNative(dst[:0], specs, nProbe, &scGot)
	if allocs := testing.AllocsPerRun(50, func() {
		scGot.stats = joinProbeStats{}
		dst, _ = probeFusedNative(dst[:0], specs, nProbe, &scGot)
	}); allocs != 0 {
		t.Fatalf("warm fused 4-table probe allocs=%.2f, want 0", allocs)
	}
}

func TestTinBitsetBridgeParityAndZeroAlloc(t *testing.T) {
	const nDocs = 1024
	ix := tin.NewIndex()
	scores := make([]int64, nDocs)
	docIDs := make([]int64, nDocs)
	docLens := make([]float64, nDocs)
	tfAlpha := make([]float64, nDocs)
	deleted := make([]uint64, (nDocs+63)>>6)
	bodies := make([]string, nDocs)
	for i := range nDocs {
		docIDs[i] = int64(i)
		scores[i] = int64(i % 100)
		switch {
		case i%10 == 0:
			bodies[i] = "alpha beta gamma event"
			tfAlpha[i] = 2
			docLens[i] = 4
		case i%3 == 0:
			bodies[i] = "alpha delta record"
			tfAlpha[i] = 1
			docLens[i] = 3
		default:
			bodies[i] = "omega item payload"
			tfAlpha[i] = 0
			docLens[i] = 3
		}
		ix.Add(tin.DocID(i), bodies[i])
		if i%17 == 0 {
			deleted[i>>6] |= uint64(1) << (uint(i) & 63)
		}
	}

	// Residual numeric filter: score >= 50.
	residual := []exprjit.Node{
		exprjit.ColRef(1),
		exprjit.ConstI64(50),
		exprjit.Binary(exprjit.OpGe, 0, 1),
	}
	cp, err := compileTinBitsetFilterProgram(0, 0, residual, 2, 2)
	if err != nil {
		t.Fatalf("compileTinBitsetFilterProgram: %v", err)
	}

	var bridge tinBitsetBridge
	cases := []struct {
		name string
		qstr string
	}{
		{"term", "alpha"},
		{"phrase", `"alpha beta"`},
		{"bool_and", "alpha AND beta"},
		{"bool_not", "alpha AND NOT gamma"},
		{"empty_miss", "nonexistenttokenxyz"},
	}

	out := make([]uint32, nDocs)
	for _, tc := range cases {
		q, err := ix.ParseTINQL(tc.qstr)
		if err != nil {
			t.Fatalf("%s ParseTINQL(%q): %v", tc.name, tc.qstr, err)
		}
		if _, ok := bridge.loadIndexSlot(ix, q, 0, nDocs, deleted); !ok {
			t.Fatalf("%s loadIndexSlot failed", tc.name)
		}
		var in exprjit.EvalInput
		in.RowCount = nDocs
		in.Cols[0] = docIDs
		in.Cols[1] = scores
		in.ColNoNullMask = 0b11
		bridge.bindSlot(&in, 0)
		got, err := evalTinBitsetFilter(cp, &in, out)
		if err != nil {
			t.Fatalf("%s evalTinBitsetFilter: %v", tc.name, err)
		}
		// Ground truth from tin.Index.Match + deletion + score >= 50.
		matchIDs := ix.Match(q, nil)
		matchSet := make(map[int]bool, len(matchIDs))
		for _, id := range matchIDs {
			matchSet[int(id)] = true
		}
		var want []uint32
		for i := range nDocs {
			if !matchSet[i] || (deleted[i>>6]>>(uint(i)&63))&1 != 0 || scores[i] < 50 {
				continue
			}
			want = append(want, uint32(i))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s mismatch: gotLen=%d wantLen=%d", tc.name, len(got), len(want))
		}
	}

	// Verify BM25 Top-K program integration with tinBitsetBridge.
	qAlpha, err := ix.ParseTINQL("alpha")
	if err != nil {
		t.Fatalf("ParseTINQL alpha: %v", err)
	}
	bridge.loadIndexSlot(ix, qAlpha, 0, nDocs, deleted)
	bm25Prog, err := exprjit.BuildTINBM25TopKProgram(exprjit.BM25TopKSpec{
		NumCols:   4,
		DocIDCol:  0,
		DocLenCol: 2,
		Terms:     []exprjit.BM25TermSpec{{Slot: 0, TFCol: 3, IDF: 1.5}},
		K1:        1.2,
		B:         0.75,
		AvgDL:     3.2,
		Filter:    []exprjit.JSONBPredicate{{Kind: exprjit.JSONBPredIntRange, Col: 1, IntLo: 50, IntHi: 99}},
	})
	if err != nil {
		t.Fatalf("BuildTINBM25TopKProgram: %v", err)
	}
	bm25CP, err := getTinBitsetCodeCache().Compile(bm25Prog)
	if err != nil {
		t.Fatalf("compile BM25: %v", err)
	}
	var bm25In exprjit.EvalInput
	bm25In.RowCount = nDocs
	bm25In.Cols[0] = docIDs
	bm25In.Cols[1] = scores
	bm25In.F64Cols[2] = docLens
	bm25In.F64Cols[3] = tfAlpha
	bm25In.ColNoNullMask = 0b1111
	bm25In.TopK = 5
	bm25In.OutTopKIdx = make([]int32, 5)
	bm25In.OutTopKScore = make([]float64, 5)
	bridge.bindSlot(&bm25In, 0)
	var bm25Res exprjit.EvalResult
	if err := bm25CP.Eval(&bm25In, &bm25Res); err != nil {
		t.Fatalf("BM25 eval: %v", err)
	}
	if bm25Res.Count != 5 {
		t.Fatalf("BM25 TopK count=%d, want 5", bm25Res.Count)
	}
	for i := range int(bm25Res.Count) {
		idx := int(bm25In.OutTopKIdx[i])
		if scores[idx] < 50 || (deleted[idx>>6]>>(uint(idx)&63))&1 != 0 || math.IsNaN(bm25In.OutTopKScore[i]) {
			t.Fatalf("BM25 TopK invalid row %d (score=%d, bm25=%v)", idx, scores[idx], bm25In.OutTopKScore[i])
		}
	}

	// Warm 0 allocs/op check for fused bitset + residual filter.
	var in exprjit.EvalInput
	in.RowCount = nDocs
	in.Cols[0] = docIDs
	in.Cols[1] = scores
	in.ColNoNullMask = 0b11
	bridge.bindSlot(&in, 0)
	if _, err := evalTinBitsetFilter(cp, &in, out); err != nil {
		t.Fatalf("warmup evalTinBitsetFilter: %v", err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_, _ = evalTinBitsetFilter(cp, &in, out)
	}); allocs != 0 {
		t.Fatalf("warm evalTinBitsetFilter allocs=%.2f, want 0", allocs)
	}
}

func sortTop1Rows(rows []vcsdGroupTop1Row) {
	slices.SortFunc(rows, func(a, b vcsdGroupTop1Row) int {
		if c := cmp.Compare(a.key, b.key); c != 0 {
			return c
		}
		if c := cmp.Compare(a.key2, b.key2); c != 0 {
			return c
		}
		return cmp.Compare(a.rowID, b.rowID)
	})
}

func TestVCSDGroupTop1ArgMaxArgMinParityAndZeroAlloc(t *testing.T) {
	const nRows = 4096
	denseKeys := make([]int64, nRows)
	sparseKeys := make([]int64, nRows)
	compKeys2 := make([]int64, nRows)
	scores := make([]int64, nRows)
	nulls := make([]uint64, (nRows+63)>>6)
	for i := range nRows {
		denseKeys[i] = int64(i % 64)
		sparseKeys[i] = int64((i%200)*1000 - 50000)
		compKeys2[i] = int64(i % 5)
		// Deliberate ties + negative scores.
		scores[i] = int64((i*7)%31 - 15)
		// Group 7 has ALL NULL scores (must be skipped).
		if denseKeys[i] == 7 || i%13 == 0 {
			nulls[i>>6] |= uint64(1) << (uint(i) & 63)
		}
	}

	modes := []struct {
		name  string
		keys  []int64
		keys2 []int64
		desc  bool
		dense int
		base  int
	}{
		{"dense_max", denseKeys, nil, true, vcsdDenseGroupCap, 0},
		{"dense_min_base", denseKeys, nil, false, vcsdDenseGroupCap, 100},
		{"hash_max", sparseKeys, nil, true, -1, 0},
		{"hash_min_base", sparseKeys, nil, false, -1, 250},
		{"comp_max", sparseKeys, compKeys2, true, -1, 17},
		{"comp_min", sparseKeys, compKeys2, false, -1, 0},
	}

	for _, m := range modes {
		in := vcsdGroupTop1Input{
			groupKeys:  m.keys,
			groupKeys2: m.keys2,
			scores:     scores,
			scoreNulls: nulls,
			desc:       m.desc,
			denseCap:   m.dense,
			rowBase:    m.base,
			filterNode: -1,
		}
		got, _, err := evalVCSDGroupTop1(nil, &in)
		if err != nil {
			t.Fatalf("%s evalVCSDGroupTop1: %v", m.name, err)
		}
		want := evalVCSDGroupTop1GoFallback(nil, &in)
		sortTop1Rows(got)
		sortTop1Rows(want)
		if !slices.Equal(got, want) {
			t.Fatalf("%s mismatch: gotLen=%d wantLen=%d", m.name, len(got), len(want))
		}
		if m.keys[0] == denseKeys[0] && len(m.keys2) == 0 && m.dense > 0 {
			for _, r := range got {
				if r.key == 7 {
					t.Fatalf("%s failed to skip all-NULL group 7", m.name)
				}
			}
		}
	}

	if !exprjit.NativeJITSupported() {
		return
	}
	// Warm 0 allocs/op check for both dense and hash AggArgMaxI64 / AggArgMinI64.
	dst := make([]vcsdGroupTop1Row, 0, 2048)
	for _, m := range []struct {
		name  string
		keys  []int64
		dense int
	}{
		{"dense", denseKeys, vcsdDenseGroupCap},
		{"hash", sparseKeys, -1},
	} {
		in := vcsdGroupTop1Input{
			groupKeys:  m.keys,
			scores:     scores,
			scoreNulls: nulls,
			desc:       true,
			denseCap:   m.dense,
			filterNode: -1,
		}
		dst, _, _ = evalVCSDGroupTop1(dst[:0], &in)
		if allocs := testing.AllocsPerRun(50, func() {
			dst, _, _ = evalVCSDGroupTop1(dst[:0], &in)
		}); allocs != 0 {
			t.Fatalf("warm %s evalVCSDGroupTop1 allocs=%.2f, want 0", m.name, allocs)
		}
	}
}

func BenchmarkWave16CompositeAndAntiJoin(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const (
		nBuild = 4096
		nProbe = 32768
	)
	compBuild := make([]joinCompositeKey, nBuild)
	for i := range nBuild {
		compBuild[i] = joinCompositeKey{
			id:  int64(i % 64),
			tag: fmt.Sprintf("00000000-0000-4000-8000-%012x", i*13),
		}
	}
	jbComp := buildTestCompositeJoinBuild(b, compBuild, false)
	jbComp.ensureNativeSemiTables()

	compProbe := make([]joinCompositeKey, nProbe)
	for i := range nProbe {
		if i%10 == 0 {
			compProbe[i] = compBuild[i%nBuild]
		} else {
			compProbe[i] = joinCompositeKey{
				id:  int64(i % 64),
				tag: fmt.Sprintf("ffffffff-0000-4000-8000-%012x", i*29),
			}
		}
	}
	dst := make([]uint32, 0, nProbe)
	var sc joinProbeScratch
	b.Run("CompositeSemi/Go", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sc.stats = joinProbeStats{}
			dst = jbComp.probeCompositeRowsGo(dst[:0], compProbe, nil, 0, nProbe, joinProbeSemi, true, &sc)
		}
	})
	b.Run("CompositeSemi/Native", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sc.stats = joinProbeStats{}
			dst = jbComp.probeCompositeRowsMorsel(dst[:0], compProbe, nil, 0, nProbe, joinProbeSemi, true, &sc)
		}
	})
	b.Run("CompositeAnti/Go", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sc.stats = joinProbeStats{}
			dst = jbComp.probeCompositeRowsGo(dst[:0], compProbe, nil, 0, nProbe, joinProbeAnti, true, &sc)
		}
	})
	b.Run("CompositeAnti/Native", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sc.stats = joinProbeStats{}
			dst = jbComp.probeCompositeRowsMorsel(dst[:0], compProbe, nil, 0, nProbe, joinProbeAnti, true, &sc)
		}
	})

	intBuild := make([]int64, nBuild)
	for i := range nBuild {
		intBuild[i] = int64(i * 100)
	}
	jbInt := buildTestInt64JoinBuild(b, intBuild, false)
	jbInt.ensureNativeSemiTables()
	intProbe := make([]int64, nProbe)
	for i := range nProbe {
		if i%10 == 0 {
			intProbe[i] = intBuild[i%nBuild]
		} else {
			intProbe[i] = int64(nBuild*100 + i*100 + 1)
		}
	}
	b.Run("Int64Anti/Go", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sc.stats = joinProbeStats{}
			var pr joinProbe
			bloomSkip := 0
			out := dst[:0]
			for base := 0; base < nProbe; base += joinProbeChunkSize {
				hi := min(base+joinProbeChunkSize, nProbe)
				n := hi - base
				hashInt64Chunk(jbInt.seed, intProbe[base:hi], sc.hashes[:n])
				adm := jbInt.admitChunk(true, &bloomSkip, n, &sc, &pr)
				out = jbInt.finishInt64RowsChunk(out, intProbe, base, n, joinProbeAnti, adm, &sc)
			}
			dst = out
		}
	})
	b.Run("Int64Anti/Native", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			sc.stats = joinProbeStats{}
			dst = jbInt.probeInt64RowsMorsel(dst[:0], intProbe, 0, nProbe, joinProbeAnti, true, &sc)
		}
	})
	_ = dst
}

func BenchmarkWave16TinBitsetBridge(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const nDocs = 32768
	ix := tin.NewIndex()
	docIDs := make([]int64, nDocs)
	scores := make([]int64, nDocs)
	for i := range nDocs {
		docIDs[i] = int64(i)
		scores[i] = int64(i % 100)
		if i%10 == 0 {
			ix.Add(tin.DocID(i), "alpha beta event")
		} else {
			ix.Add(tin.DocID(i), "omega payload item")
		}
	}
	q, err := ix.ParseTINQL("alpha")
	if err != nil {
		b.Fatal(err)
	}
	var bridge tinBitsetBridge
	bridge.loadIndexSlot(ix, q, 0, nDocs, nil)
	residual := []exprjit.Node{
		exprjit.ColRef(1),
		exprjit.ConstI64(50),
		exprjit.Binary(exprjit.OpGe, 0, 1),
	}
	cp, err := compileTinBitsetFilterProgram(0, 0, residual, 2, 2)
	if err != nil {
		b.Fatal(err)
	}
	var in exprjit.EvalInput
	in.RowCount = nDocs
	in.Cols[0] = docIDs
	in.Cols[1] = scores
	in.ColNoNullMask = 0b11
	bridge.bindSlot(&in, 0)
	out := make([]uint32, nDocs)
	matchIDs := ix.Match(q, nil)

	b.Run("GoDocSliceFilter", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			dst := out[:0]
			for _, id := range matchIDs {
				if scores[id] >= 50 {
					dst = append(dst, uint32(id))
				}
			}
		}
	})
	bs := in.Bitsets[0]
	b.Run("GoFullTableBitsetFilter", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			dst := out[:0]
			for i := range nDocs {
				if (bs[i>>6]>>(uint(i)&63))&1 != 0 && scores[i] >= 50 {
					dst = append(dst, uint32(i))
				}
			}
		}
	})
	b.Run("NativeBitsetSlotFused", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, _ = evalTinBitsetFilter(cp, &in, out)
		}
	})
}

func BenchmarkWave16GroupTop1(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const nRows = 65536
	denseKeys := make([]int64, nRows)
	hashKeys := make([]int64, nRows)
	scores := make([]int64, nRows)
	for i := range nRows {
		denseKeys[i] = int64(i % 256)
		hashKeys[i] = int64((i%4096)*1000 - 2_000_000)
		scores[i] = int64((i * 37) % 10000)
	}
	dst := make([]vcsdGroupTop1Row, 0, 4096)

	for _, tc := range []struct {
		name  string
		keys  []int64
		dense int
	}{
		{"Dense256", denseKeys, vcsdDenseGroupCap},
		{"Hash4096", hashKeys, -1},
	} {
		in := vcsdGroupTop1Input{
			groupKeys:  tc.keys,
			scores:     scores,
			desc:       true,
			denseCap:   tc.dense,
			filterNode: -1,
		}
		b.Run(tc.name+"/GoFallback", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				dst = evalVCSDGroupTop1GoFallback(dst[:0], &in)
			}
		})
		b.Run(tc.name+"/NativeArgMaxI64", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				dst, _, _ = evalVCSDGroupTop1(dst[:0], &in)
			}
		})
	}
	_ = dst
}
