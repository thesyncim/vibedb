package query

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func buildWorkerTextGroup(seed uint64, rows int, card int, useDistinct bool) (*colWorker, uint64) {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
	g := &colGrouping{
		types: []colType{{kind: colText}},
		keys: colKeys{
			exprs: []*colExpr{{op: colOpSlot, typ: colType{kind: colText}}},
		},
		aggs: []colAgg{
			{kind: sqlast.AggCount},
		},
	}
	if useDistinct {
		g.aggs = append(g.aggs, colAgg{
			kind:     sqlast.AggCount,
			distinct: true,
			arg:      &colExpr{op: colOpSlot, typ: colType{kind: colText}},
		})
	}
	w := &colWorker{
		block: &colBlock{group: g},
	}
	w.run.limit = 1 << 30
	w.run.texts.texts.setSeed(maphashSeedTest)
	g.reset(&w.run)

	n := rows
	dict := make([]colString, n)
	ints := make([]int64, n)
	nulls := make([]bool, n)
	var distDict []colString
	var distInts []int64
	if useDistinct {
		distDict = make([]colString, n)
		distInts = make([]int64, n)
	}
	var sum uint64
	for i := range n {
		id := rng.IntN(card) + 1
		if id%29 == 0 {
			nulls[i] = true
			continue
		}
		var s string
		if id%11 == 0 {
			s = fmt.Sprintf("https://cdn.example.net/assets/widget-%d/img.webp", id%200)
		} else {
			s = fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", id)
		}
		dict[i] = colString{text: []byte(s)}
		ints[i] = int64(i)
		if useDistinct {
			distDict[i] = colString{text: []byte(fmt.Sprintf("SKU-%06d", id%2500))}
			distInts[i] = int64(i)
		}
		sum++
	}
	batch := colBatch{
		n: n,
		cols: []colVec{
			{ints: ints, nulls: nulls, dict: dict},
		},
	}
	if useDistinct {
		batch.cols = append(batch.cols, colVec{ints: distInts, dict: distDict})
		g.aggs[1].arg.slot = 1
	}
	// Manually drive group numbering and agg counting using direct slot eval.
	g.keys.vecs = []colVec{batch.cols[0]}
	g.keys.ids = make([][2][]int64, 1)
	w.run.texts.intern(&g.keys.vecs[0], n, &g.keys.ids[0][0], &g.keys.ids[0][1])
	g.assign(n)
	for r := range n {
		gid := g.gids[r]
		g.aggs[0].count[gid]++
		if useDistinct {
			x := w.run.texts.id(distDict[distInts[r]])
			before := g.aggs[1].seen.n
			g.aggs[1].seen.id(gid, x, false)
			if g.aggs[1].seen.n != before {
				g.aggs[1].count[gid]++
			}
		}
	}
	return w, sum
}

var maphashSeedTest = func() colTexts {
	var t colTexts
	t.ensureSeed()
	return t
}().seed

func TestColumnParallelGroupMergeRaceAndParity(t *testing.T) {
	const W = 8
	const rowsPerWorker = 4096
	const card = 12000
	for _, useDistinct := range []bool{false, true} {
		name := "group_only"
		if useDistinct {
			name = "group_with_distinct"
		}
		t.Run(name, func(t *testing.T) {
			active := make([]*colWorker, W)
			var wantRows int64
			for i := range W {
				w, _ := buildWorkerTextGroup(uint64(i+1), rowsPerWorker, card, useDistinct)
				active[i] = w
				wantRows += rowsPerWorker
			}
			makeGrouping := func() (*colGrouping, *colRun) {
				g := &colGrouping{
					types: []colType{{kind: colText}},
					keys: colKeys{
						exprs: []*colExpr{{op: colOpSlot, typ: colType{kind: colText}}},
					},
					aggs: []colAgg{{kind: sqlast.AggCount}},
				}
				if useDistinct {
					g.aggs = append(g.aggs, colAgg{
						kind:     sqlast.AggCount,
						distinct: true,
						arg:      &colExpr{op: colOpSlot, typ: colType{kind: colText}},
					})
				}
				r := &colRun{limit: 1 << 30}
				r.texts.texts.setSeed(maphashSeedTest)
				g.reset(r)
				return g, r
			}
			seqG, seqR := makeGrouping()
			for _, w := range active {
				if err := seqG.merge(seqR, w.block.group); err != nil {
					t.Fatal(err)
				}
			}
			parG, parR := makeGrouping()
			var gs colGroupMergeScratch
			var wp colWorkerPool
			wp.ensureWorkers(W - 1)
			defer wp.stop()
			if err := parG.mergeParallel(parR, active, &gs, &wp, W); err != nil {
				t.Fatal(err)
			}
			if parG.n != seqG.n {
				t.Fatalf("group count mismatch: par=%d seq=%d", parG.n, seqG.n)
			}
			seqMap := make(map[string][2]int64, seqG.n)
			for i := range seqG.n {
				var k string
				if len(seqG.groups.cols[0].nulls) != 0 && seqG.groups.cols[0].nulls[i] {
					k = "\x00NULL"
				} else {
					k = string(seqR.texts.texts.textAt(seqG.groups.cols[0].ints[i]))
				}
				v := [2]int64{seqG.aggs[0].count[i], 0}
				if useDistinct {
					v[1] = seqG.aggs[1].count[i]
				}
				seqMap[k] = v
			}
			var gotRows int64
			for i := range parG.n {
				var k string
				if len(parG.groups.cols[0].nulls) != 0 && parG.groups.cols[0].nulls[i] {
					k = "\x00NULL"
				} else {
					k = string(parR.texts.texts.textAt(parG.groups.cols[0].ints[i]))
				}
				want, ok := seqMap[k]
				if !ok {
					t.Fatalf("unexpected group key %q", k)
				}
				got := [2]int64{parG.aggs[0].count[i], 0}
				if useDistinct {
					got[1] = parG.aggs[1].count[i]
				}
				if got != want {
					t.Fatalf("group %q mismatch: got=%v want=%v", k, got, want)
				}
				gotRows += got[0]
			}
			if gotRows != wantRows {
				t.Fatalf("total rows mismatch: got=%d want=%d", gotRows, wantRows)
			}
		})
	}
}

func BenchmarkColGroupMergeURL200k(b *testing.B) {
	W := min(16, runtime.GOMAXPROCS(0))
	if W < 2 {
		W = 2
	}
	rowsPerWorker := 200_000 / W
	active := make([]*colWorker, W)
	for i := range W {
		w, _ := buildWorkerTextGroup(uint64(i+1), rowsPerWorker, 200_000, false)
		active[i] = w
	}
	g := &colGrouping{
		types: []colType{{kind: colText}},
		keys: colKeys{
			exprs: []*colExpr{{op: colOpSlot, typ: colType{kind: colText}}},
		},
		aggs: []colAgg{{kind: sqlast.AggCount}},
	}
	r := &colRun{limit: 1 << 30}
	r.texts.texts.setSeed(maphashSeedTest)
	g.reset(r)
	var gs colGroupMergeScratch
	var wp colWorkerPool
	wp.ensureWorkers(W - 1)
	defer wp.stop()
	// Warmup once.
	if err := g.mergeParallel(r, active, &gs, &wp, W); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := g.mergeParallel(r, active, &gs, &wp, W); err != nil {
			b.Fatal(err)
		}
	}
}
