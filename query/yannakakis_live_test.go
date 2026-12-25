package query

import (
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/colview"
)

func makeColInt64(name string, vals []int64, nulls []uint64) colview.ColView {
	return colview.ColView{
		Name:     name,
		Kind:     colview.ColInt64,
		RowCount: len(vals),
		Ints:     vals,
		Nulls:    nulls,
	}
}

func makeColDictText(name string, values []string, nulls []uint64) colview.ColView {
	idx := make(map[string]uint32, len(values))
	var dict [][]byte
	codes := make([]uint32, len(values))
	for i, s := range values {
		if len(nulls) > 0 && colview.IsNullBit(nulls, i) {
			codes[i] = 0
			continue
		}
		code, ok := idx[s]
		if !ok {
			code = uint32(len(dict))
			idx[s] = code
			dict = append(dict, []byte(s))
		}
		codes[i] = code
	}
	return colview.ColView{
		Name:      name,
		Kind:      colview.ColDictText,
		RowCount:  len(values),
		DictCodes: codes,
		Dict:      dict,
		Nulls:     nulls,
	}
}

// colQueryToNaive converts a colview query into a YannakakisPlan purely for
// exact test-oracle verification.
func colQueryToNaive(q *YannakakisColQuery) [][]int {
	rowCounts := make([]int, len(q.Tables))
	for i, tv := range q.Tables {
		rowCounts[i] = tv.Len()
	}
	edges := make([]YannakakisJoinEdge, len(q.Edges))
	for ei, ce := range q.Edges {
		pc, _ := q.Tables[ce.Parent].Col(ce.ParentCol)
		cc, _ := q.Tables[ce.Child].Col(ce.ChildCol)
		var pKeys, cKeys []int64
		if pc.Kind == colview.ColInt64 {
			pKeys = pc.Ints[:pc.RowCount]
			cKeys = cc.Ints[:cc.RowCount]
		} else {
			ids := make(map[string]int64)
			nextID := int64(1)
			pKeys = make([]int64, pc.RowCount)
			for r := range pc.RowCount {
				if b, ok := pc.DictBytes(r); ok {
					k := string(b)
					id, found := ids[k]
					if !found {
						id = nextID
						nextID++
						ids[k] = id
					}
					pKeys[r] = id
				}
			}
			cKeys = make([]int64, cc.RowCount)
			for r := range cc.RowCount {
				if b, ok := cc.DictBytes(r); ok {
					k := string(b)
					id, found := ids[k]
					if !found {
						id = nextID
						nextID++
						ids[k] = id
					}
					cKeys[r] = id
				}
			}
		}
		edges[ei] = YannakakisJoinEdge{
			Parent:      ce.Parent,
			Child:       ce.Child,
			ParentKeys:  pKeys,
			ParentNulls: pc.Nulls,
			ChildKeys:   cKeys,
			ChildNulls:  cc.Nulls,
		}
	}
	return naivePairwiseHashJoin(&YannakakisPlan{
		Root:      q.Root,
		NodeCount: len(q.Tables),
		RowCounts: rowCounts,
		Edges:     edges,
		Active:    q.Active,
	})
}

func assertLiveParity(t *testing.T, name string, r *YannakakisLiveRunner, q *YannakakisColQuery) YannakakisStats {
	t.Helper()
	want := canonicalTuples(colQueryToNaive(q))
	stats, err := r.Reduce(q)
	if err != nil {
		t.Fatalf("%s: Reduce failed: %v", name, err)
	}
	dangling, err := r.VerifyZeroDangling()
	if err != nil {
		t.Fatalf("%s: VerifyZeroDangling failed: %v", name, err)
	}
	if dangling != 0 {
		t.Fatalf("%s: expected 0 dangling tuples, got %d", name, dangling)
	}
	var gotRaw [][]int
	count, err := r.Enumerate(func(rows []int) bool {
		cp := make([]int, len(rows))
		copy(cp, rows)
		gotRaw = append(gotRaw, cp)
		return true
	})
	if err != nil {
		t.Fatalf("%s: Enumerate failed: %v", name, err)
	}
	if count != len(gotRaw) {
		t.Fatalf("%s: count=%d != len=%d", name, count, len(gotRaw))
	}
	got := canonicalTuples(gotRaw)
	if !slices.Equal(got, want) {
		t.Fatalf("%s: multiset mismatch got=%d want=%d\n  got =%v\n  want=%v",
			name, len(got), len(want), got[:min(len(got), 10)], want[:min(len(want), 10)])
	}
	return stats
}

func TestYannakakisLiveColviewParityAndErrors(t *testing.T) {
	var r YannakakisLiveRunner

	// 4-way snowflake mixing ColInt64 and ColDictText with NULLs, duplicates, and skew.
	fact := colview.NewTableView([]colview.ColView{
		makeColInt64("d1_id", []int64{1, 2, 3, 1, 99, 2, 1}, makeNullBitset(7, 4)),
		makeColDictText("region", []string{"us", "eu", "us", "ap", "eu", "us", "xx"}, makeNullBitset(7, 5)),
	}, 7)
	dim1 := colview.NewTableView([]colview.ColView{
		makeColInt64("id", []int64{1, 2, 1, 88}, nil),
		makeColDictText("tier", []string{"gold", "silver", "gold", "bronze"}, nil),
	}, 4)
	dim2 := colview.NewTableView([]colview.ColView{
		makeColDictText("region", []string{"eu", "us", "us", "zz"}, makeNullBitset(4, 3)),
	}, 4)
	dim1a := colview.NewTableView([]colview.ColView{
		makeColDictText("tier", []string{"gold", "platinum", "gold"}, nil),
	}, 3)

	q4 := &YannakakisColQuery{
		Root:   0,
		Tables: []colview.TableView{fact, dim1, dim2, dim1a},
		Edges: []YannakakisColEdge{
			{Parent: 0, Child: 1, ParentCol: 0, ChildCol: 0},
			{Parent: 0, Child: 2, ParentCol: 1, ChildCol: 0},
			{Parent: 1, Child: 3, ParentCol: 1, ChildCol: 0},
		},
	}
	assertLiveParity(t, "snowflake4-mixed", &r, q4)

	// Disjoint dict text.
	tA := colview.NewTableView([]colview.ColView{makeColDictText("k", []string{"a", "b"}, nil)}, 2)
	tB := colview.NewTableView([]colview.ColView{makeColDictText("k", []string{"c", "d"}, nil)}, 2)
	qDis := &YannakakisColQuery{
		Root:   0,
		Tables: []colview.TableView{tA, tB},
		Edges:  []YannakakisColEdge{{Parent: 0, Child: 1, ParentCol: 0, ChildCol: 0}},
	}
	stDis := assertLiveParity(t, "disjoint-dict", &r, qDis)
	if !stDis.Empty {
		t.Fatalf("expected Empty=true, got %+v", stDis)
	}

	// Base Active filter bitset.
	act0 := []uint64{0b0101011}
	q4Act := *q4
	q4Act.Active = [][]uint64{act0, nil, nil, nil}
	assertLiveParity(t, "snowflake4-active", &r, &q4Act)

	// Unsupported kind & mismatched kinds must fail closed.
	tF := colview.NewTableView([]colview.ColView{{Name: "f", Kind: colview.ColFloat64, RowCount: 2, Floats: []float64{1, 2}}}, 2)
	qBadKind := &YannakakisColQuery{
		Root:   0,
		Tables: []colview.TableView{tF, tF},
		Edges:  []YannakakisColEdge{{Parent: 0, Child: 1, ParentCol: 0, ChildCol: 0}},
	}
	if _, err := r.Reduce(qBadKind); !errors.Is(err, ErrYannakakisUnsupportedColKind) {
		t.Fatalf("expected ErrYannakakisUnsupportedColKind, got %v", err)
	}
	qMismatch := &YannakakisColQuery{
		Root:   0,
		Tables: []colview.TableView{tA, colview.NewTableView([]colview.ColView{makeColInt64("k", []int64{1, 2}, nil)}, 2)},
		Edges:  []YannakakisColEdge{{Parent: 0, Child: 1, ParentCol: 0, ChildCol: 0}},
	}
	if _, err := r.Reduce(qMismatch); !errors.Is(err, ErrYannakakisUnsupportedColKind) {
		t.Fatalf("expected ErrYannakakisUnsupportedColKind on mismatch, got %v", err)
	}
}

func buildLiveSkewedSnowflake5(rootRows, dimRows int) *YannakakisColQuery {
	rng := rand.New(rand.NewSource(303))
	const domain = 256
	d1p, d1c := make([]int64, rootRows), make([]int64, dimRows)
	d2p, d2c := make([]int64, rootRows), make([]int64, dimRows)
	d3p, d3c := make([]string, rootRows), make([]string, dimRows)
	d4p, d4c := make([]int64, dimRows), make([]int64, dimRows)
	names := make([]string, domain)
	for i := range domain {
		names[i] = fmt.Sprintf("reg-%03d", i)
	}
	for i := range rootRows {
		d1p[i] = int64(rng.Intn(domain))
		d2p[i] = int64(rng.Intn(domain))
		d3p[i] = names[rng.Intn(domain)]
	}
	for i := range dimRows {
		d1c[i] = int64(i % domain)
		d2c[i] = int64(i % domain)
		d3c[i] = names[i%domain]
		d4p[i] = int64(i % domain)
		d4c[i] = int64(i % 2) // keeps ~0.8% of keys
	}
	fact := colview.NewTableView([]colview.ColView{
		makeColInt64("d1", d1p, nil),
		makeColInt64("d2", d2p, nil),
		makeColDictText("reg", d3p, nil),
	}, rootRows)
	d1 := colview.NewTableView([]colview.ColView{
		makeColInt64("id", d1c, nil),
		makeColInt64("d4", d4p, nil),
	}, dimRows)
	d2 := colview.NewTableView([]colview.ColView{makeColInt64("id", d2c, nil)}, dimRows)
	d3 := colview.NewTableView([]colview.ColView{makeColDictText("reg", d3c, nil)}, dimRows)
	d4 := colview.NewTableView([]colview.ColView{makeColInt64("id", d4c, nil)}, dimRows)
	return &YannakakisColQuery{
		Root:   0,
		Tables: []colview.TableView{fact, d1, d2, d3, d4},
		Edges: []YannakakisColEdge{
			{Parent: 0, Child: 1, ParentCol: 0, ChildCol: 0},
			{Parent: 0, Child: 2, ParentCol: 1, ChildCol: 0},
			{Parent: 0, Child: 3, ParentCol: 2, ChildCol: 0},
			{Parent: 1, Child: 4, ParentCol: 1, ChildCol: 0},
		},
	}
}

func TestYannakakisLiveZeroAllocsWarm(t *testing.T) {
	if testRaceEnabled() {
		t.Skip("skipping AllocsPerRun check under -race")
	}
	q := buildLiveSkewedSnowflake5(2048, 512)
	var r YannakakisLiveRunner
	if _, err := r.Reduce(q); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Enumerate(nil); err != nil {
		t.Fatal(err)
	}
	aRed := alloctest.PerRun(100, func() {
		if _, err := r.Reduce(q); err != nil {
			t.Fatal(err)
		}
	})
	aEnum := alloctest.PerRun(100, func() {
		if _, err := r.Enumerate(nil); err != nil {
			t.Fatal(err)
		}
	})
	if aRed != 0 || aEnum != 0 {
		t.Fatalf("live warm allocs: reduce=%.2f enum=%.2f, want 0/0", aRed, aEnum)
	}
}

func BenchmarkYannakakisLiveColview5Way(b *testing.B) {
	q := buildLiveSkewedSnowflake5(8192, 1024)
	want := len(colQueryToNaive(q))
	b.Run("YannakakisLive", func(b *testing.B) {
		var r YannakakisLiveRunner
		_, _ = r.Reduce(q)
		_, _ = r.Enumerate(nil)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := r.Reduce(q); err != nil {
				b.Fatal(err)
			}
			n, err := r.Enumerate(nil)
			if err != nil || n != want {
				b.Fatalf("n=%d want=%d err=%v", n, want, err)
			}
		}
	})
	b.Run("PairwiseHashJoin", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if n := len(colQueryToNaive(q)); n != want {
				b.Fatalf("n=%d want=%d", n, want)
			}
		}
	})
}
