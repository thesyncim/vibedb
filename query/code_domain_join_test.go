package query

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCodeDomainJoinZeroUnsafe(t *testing.T) {
	data, err := os.ReadFile("code_domain_join.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"unsafe"`) {
		t.Fatal("code_domain_join.go must not import unsafe")
	}
}

type refGroupAgg struct {
	count    uint64
	valCount uint64
	sum      CDEInt128
}

func refStringJoinGroupBy(
	buildKeys []string, buildNulls []uint8,
	probeKeys []string, probeNulls []uint8,
	probeMeasures []int64, probeMeasureNulls []uint8,
) (semiCount uint64, innerCount uint64, groups map[string]refGroupAgg) {
	bFreq := make(map[string]uint64, len(buildKeys))
	for i, k := range buildKeys {
		if len(buildNulls) != 0 && buildNulls[i] != 0 {
			continue
		}
		bFreq[k]++
	}
	groups = make(map[string]refGroupAgg, len(bFreq))
	for i, k := range probeKeys {
		if len(probeNulls) != 0 && probeNulls[i] != 0 {
			continue
		}
		mult, ok := bFreq[k]
		if !ok {
			continue
		}
		semiCount++
		innerCount += mult
		g := groups[k]
		g.count += mult
		if len(probeMeasureNulls) == 0 || probeMeasureNulls[i] == 0 {
			g.valCount += mult
			g.sum = g.sum.AddMulI64U64(probeMeasures[i], mult)
		}
		groups[k] = g
	}
	return semiCount, innerCount, groups
}

func toByteSlices(ss []string) [][]byte {
	out := make([][]byte, len(ss))
	for i, s := range ss {
		out[i] = []byte(s)
	}
	return out
}

func TestCodeDomainJoinParityAndEdgeCases(t *testing.T) {
	var sc CodeDomainJoinScratch

	// 1. Empty dictionaries.
	var emptyA, emptyB CDEDictColumn
	cmEmpty, err := BuildDictCodeMap(nil, &emptyA, &emptyB, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if cnt, err := DictSemiJoinCount(&emptyB, cmEmpty); err != nil || cnt != 0 {
		t.Fatalf("empty semi count got=%d err=%v", cnt, err)
	}
	if cnt, err := DictInnerJoinCount(&emptyA, &emptyB, cmEmpty, &sc); err != nil || cnt != 0 {
		t.Fatalf("empty inner count got=%d err=%v", cnt, err)
	}

	// 2. Duplicate build keys, unmatched probe keys, SQL NULL keys, NULL measures.
	bKeys := []string{"tenant_a", "tenant_b", "tenant_a", "ignored", "tenant_c"}
	bNulls := []uint8{0, 0, 0, 1, 0}
	pKeys := []string{"tenant_a", "tenant_x", "tenant_b", "ignored", "tenant_a", "tenant_c"}
	pNulls := []uint8{0, 0, 0, 1, 0, 0}
	pMeasures := []int64{10, 999, -5, 777, 25, 100}
	pMeasNulls := []uint8{0, 0, 0, 0, 1, 0}

	var bCol, pCol CDEDictColumn
	if err := EncodeCDEDictColumnInto(&bCol, toByteSlices(bKeys), bNulls); err != nil {
		t.Fatal(err)
	}
	if err := EncodeCDEDictColumnInto(&pCol, toByteSlices(pKeys), pNulls); err != nil {
		t.Fatal(err)
	}
	cm, err := BuildDictCodeMap(nil, &bCol, &pCol, &sc)
	if err != nil {
		t.Fatal(err)
	}

	wantSemi, wantInner, wantGroups := refStringJoinGroupBy(bKeys, bNulls, pKeys, pNulls, pMeasures, pMeasNulls)
	gotSemi, err := DictSemiJoinCount(&pCol, cm)
	if err != nil || gotSemi != wantSemi {
		t.Fatalf("semi count got=%d want=%d err=%v", gotSemi, wantSemi, err)
	}
	semiIdx, err := DictSemiJoinIndicesInto(nil, &pCol, cm)
	if err != nil || !slices.Equal(semiIdx, []uint32{0, 2, 4, 5}) {
		t.Fatalf("semi indices got=%v err=%v", semiIdx, err)
	}
	antiIdx, err := DictAntiJoinIndicesInto(nil, &pCol, cm)
	if err != nil || !slices.Equal(antiIdx, []uint32{1, 3}) {
		t.Fatalf("anti indices got=%v err=%v", antiIdx, err)
	}
	gotInner, err := DictInnerJoinCount(&bCol, &pCol, cm, &sc)
	if err != nil || gotInner != wantInner {
		t.Fatalf("inner count got=%d want=%d err=%v", gotInner, wantInner, err)
	}
	pairs, err := DictInnerJoinPairsInto(nil, &bCol, &pCol, cm, &sc)
	if err != nil || uint64(len(pairs)) != wantInner {
		t.Fatalf("inner pairs len=%d want=%d err=%v", len(pairs), wantInner, err)
	}
	if err := DictJoinGroupBySumCount(&bCol, &pCol, pMeasures, pMeasNulls, cm, &sc); err != nil {
		t.Fatal(err)
	}
	if len(sc.ActiveCodes) != len(wantGroups) {
		t.Fatalf("active groups=%d want=%d", len(sc.ActiveCodes), len(wantGroups))
	}
	for _, bc := range sc.ActiveCodes {
		raw, ok := bCol.Entry(bc)
		if !ok {
			t.Fatalf("invalid active code %d", bc)
		}
		wg, ok := wantGroups[string(raw)]
		if !ok {
			t.Fatalf("unexpected group key %q", raw)
		}
		if sc.GroupCounts[bc] != wg.count || sc.GroupValCounts[bc] != wg.valCount || !sc.GroupSums[bc].Equal(wg.sum) {
			t.Fatalf("group %q mismatch: got=(%d,%d,%+v) want=(%d,%d,%+v)",
				raw, sc.GroupCounts[bc], sc.GroupValCounts[bc], sc.GroupSums[bc],
				wg.count, wg.valCount, wg.sum)
		}
	}

	// 3. Identity self-join fast path.
	cmSelf, err := BuildDictCodeMap(nil, &bCol, &bCol, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if cnt, err := DictSemiJoinCount(&bCol, cmSelf); err != nil || cnt != 4 {
		t.Fatalf("self semi count got=%d want=4 err=%v", cnt, err)
	}

	// 4. Fail-closed bounds validation.
	bad := pCol
	bad.Codes = append([]uint32(nil), pCol.Codes...)
	bad.Codes[0] = uint32(pCol.DictLen() + 5)
	if _, err := DictSemiJoinCount(&bad, cm); err == nil {
		t.Fatal("expected error for out-of-range probe code")
	}
	if err := DictJoinGroupBySumCount(&bCol, &pCol, pMeasures[:1], nil, cm, &sc); err == nil {
		t.Fatal("expected error for mismatched measure length")
	}

	// 5. Large probe dictionary direct-accumulation + negative/extreme 128-bit SUM + BuildDictJoinFilter.
	const nDict = 32
	const nProbe = 256
	lbKeys := make([]string, nDict*3) // mult = 3 per build key
	for i := range lbKeys {
		lbKeys[i] = fmt.Sprintf("k_%02d", i%nDict)
	}
	lpKeys := make([]string, nProbe)
	lpMeas := make([]int64, nProbe)
	for i := range lpKeys {
		if i%5 == 0 {
			lpKeys[i] = fmt.Sprintf("miss_%02d", i%nDict)
		} else {
			lpKeys[i] = fmt.Sprintf("k_%02d", i%nDict)
		}
		if i&1 == 0 {
			lpMeas[i] = math.MinInt64 / 2
		} else {
			lpMeas[i] = -(math.MinInt64 / 2) - int64(i%7)
		}
	}
	var lbCol, lpCol CDEDictColumn
	if err := EncodeCDEDictColumnInto(&lbCol, toByteSlices(lbKeys), nil); err != nil {
		t.Fatal(err)
	}
	if err := EncodeCDEDictColumnInto(&lpCol, toByteSlices(lpKeys), nil); err != nil {
		t.Fatal(err)
	}
	cmL, err := BuildDictCodeMap(nil, &lbCol, &lpCol, &sc)
	if err != nil {
		t.Fatal(err)
	}
	_, wantInnerL, wantGroupsL := refStringJoinGroupBy(lbKeys, nil, lpKeys, nil, lpMeas, nil)
	gotInnerL, err := DictInnerJoinCount(&lbCol, &lpCol, cmL, &sc)
	if err != nil || gotInnerL != wantInnerL {
		t.Fatalf("large inner count got=%d want=%d err=%v", gotInnerL, wantInnerL, err)
	}
	if err := DictJoinGroupBySumCount(&lbCol, &lpCol, lpMeas, nil, cmL, &sc); err != nil {
		t.Fatal(err)
	}
	if len(sc.ActiveCodes) != len(wantGroupsL) {
		t.Fatalf("large active groups=%d want=%d", len(sc.ActiveCodes), len(wantGroupsL))
	}
	for _, bc := range sc.ActiveCodes {
		raw, _ := lbCol.Entry(bc)
		wg := wantGroupsL[string(raw)]
		if sc.GroupCounts[bc] != wg.count || sc.GroupValCounts[bc] != wg.valCount || !sc.GroupSums[bc].Equal(wg.sum) {
			t.Fatalf("large group %q mismatch: got=(%d,%d,%+v) want=(%d,%d,%+v)",
				raw, sc.GroupCounts[bc], sc.GroupValCounts[bc], sc.GroupSums[bc], wg.count, wg.valCount, wg.sum)
		}
	}
	var jf storeio.JoinKeyFilter
	if err := BuildDictJoinFilter(&jf, &lbCol); err != nil {
		t.Fatal(err)
	}
	for i := range nDict {
		if !jf.MayContainBytes([]byte(fmt.Sprintf("k_%02d", i))) {
			t.Fatalf("BuildDictJoinFilter false negative for k_%02d", i)
		}
	}

	// 6. colHash L1 SplitBlockBloom64 pushdown + single-column fused probe parity.
	var ch colHash
	ch.reset(1)
	buildVec := colVec{ints: make([]int64, 256)}
	for i := range buildVec.ints {
		buildVec.ints[i] = int64(i) * 1_000_000 // wide sparse domain -> forces hash + bloom!
	}
	ch.add([]colVec{buildVec}, len(buildVec.ints))
	if err := ch.build(true); err != nil {
		t.Fatal(err)
	}
	if ch.dense || !ch.bloom.Active() {
		t.Fatalf("expected sparse colHash with active SplitBlockBloom64, got dense=%v bloom=%v", ch.dense, ch.bloom.Active())
	}
	for i := range 256 {
		if !ch.mayContainInt64(int64(i) * 1_000_000) {
			t.Fatalf("colHash bloom false negative at %d", i)
		}
	}
	var ck colKeys
	ck.vecs = []colVec{{ints: []int64{0, 1_000_000, 123_456, 255_000_000, -5}}}
	hits := ck.find(&ch, 5)
	if hits != 3 || ck.hits[0] == 0 || ck.hits[1] == 0 || ck.hits[2] != 0 || ck.hits[3] == 0 || ck.hits[4] != 0 {
		t.Fatalf("colKeys.find single-col bloom mismatch: hits=%d got=%v", hits, ck.hits)
	}
}

func makeCodeDomainJoinDataset(buildRows, probeRows, dictCard int) (bKeys, pKeys []string, pMeas []int64, bCol, pCol CDEDictColumn) {
	bKeys = make([]string, buildRows)
	for i := range buildRows {
		bKeys[i] = fmt.Sprintf("tenant_%05d", i%dictCard)
	}
	pKeys = make([]string, probeRows)
	pMeas = make([]int64, probeRows)
	for i := range probeRows {
		// 75% matching, 25% unmatched keys.
		if i&3 == 3 {
			pKeys[i] = fmt.Sprintf("unmatched_%05d", i%dictCard)
		} else {
			pKeys[i] = fmt.Sprintf("tenant_%05d", (i*7)%dictCard)
		}
		pMeas[i] = int64((i * 13) % 1000)
	}
	if err := EncodeCDEDictColumnInto(&bCol, toByteSlices(bKeys), nil); err != nil {
		panic(err)
	}
	if err := EncodeCDEDictColumnInto(&pCol, toByteSlices(pKeys), nil); err != nil {
		panic(err)
	}
	return bKeys, pKeys, pMeas, bCol, pCol
}

func TestCodeDomainJoinZeroAllocsWarm(t *testing.T) {
	_, _, pMeas, bCol, pCol := makeCodeDomainJoinDataset(2048, 32768, 512)
	var sc CodeDomainJoinScratch
	var cm DictCodeMap
	var idxBuf []uint32
	var pairBuf []CDEJoinPair

	if _, err := BuildDictCodeMap(&cm, &bCol, &pCol, &sc); err != nil {
		t.Fatal(err)
	}
	// Warm up every reusable buffer.
	var err error
	if idxBuf, err = DictSemiJoinIndicesInto(idxBuf, &pCol, &cm); err != nil {
		t.Fatal(err)
	}
	if err = DictJoinGroupBySumCount(&bCol, &pCol, pMeas, nil, &cm, &sc); err != nil {
		t.Fatal(err)
	}
	if pairBuf, err = DictInnerJoinPairsInto(pairBuf, &bCol, &pCol, &cm, &sc); err != nil {
		t.Fatal(err)
	}

	checks := []struct {
		name string
		fn   func()
	}{
		{"BuildDictCodeMap", func() { _, _ = BuildDictCodeMap(&cm, &bCol, &pCol, &sc) }},
		{"DictSemiJoinCount", func() { _, _ = DictSemiJoinCount(&pCol, &cm) }},
		{"DictSemiJoinIndicesInto", func() { idxBuf, _ = DictSemiJoinIndicesInto(idxBuf, &pCol, &cm) }},
		{"DictInnerJoinCount", func() { _, _ = DictInnerJoinCount(&bCol, &pCol, &cm, &sc) }},
		{"DictJoinGroupBySumCount", func() { _ = DictJoinGroupBySumCount(&bCol, &pCol, pMeas, nil, &cm, &sc) }},
	}
	for _, tc := range checks {
		if allocs := alloctest.PerRun(50, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs=%.2f, want 0.00", tc.name, allocs)
		}
	}
}

var codeDomainJoinSink uint64

func BenchmarkCodeDomainJoinVsStringHashJoin(b *testing.B) {
	bKeys, pKeys, pMeas, bCol, pCol := makeCodeDomainJoinDataset(2048, 65536, 1024)
	var sc CodeDomainJoinScratch
	var cm DictCodeMap
	var idxBuf []uint32
	if _, err := BuildDictCodeMap(&cm, &bCol, &pCol, &sc); err != nil {
		b.Fatal(err)
	}

	b.Run("StringHashJoin_GroupBy", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			semi, inner, groups := refStringJoinGroupBy(bKeys, nil, pKeys, nil, pMeas, nil)
			codeDomainJoinSink = semi + inner + uint64(len(groups))
		}
	})
	b.Run("CodeDomain_JoinGroupBy_EndToEnd", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, _ = BuildDictCodeMap(&cm, &bCol, &pCol, &sc)
			_ = DictJoinGroupBySumCount(&bCol, &pCol, pMeas, nil, &cm, &sc)
			codeDomainJoinSink = uint64(len(sc.ActiveCodes))
		}
	})
	b.Run("CodeDomain_JoinGroupBy_PrebuiltMap", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = DictJoinGroupBySumCount(&bCol, &pCol, pMeas, nil, &cm, &sc)
			codeDomainJoinSink = uint64(len(sc.ActiveCodes))
		}
	})
	b.Run("CodeDomain_SemiJoinCount", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cnt, _ := DictSemiJoinCount(&pCol, &cm)
			codeDomainJoinSink = cnt
		}
	})
	b.Run("CodeDomain_SemiJoinIndices", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			idxBuf, _ = DictSemiJoinIndicesInto(idxBuf, &pCol, &cm)
			codeDomainJoinSink = uint64(len(idxBuf))
		}
	})
}
