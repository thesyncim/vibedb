package query

import (
	"bytes"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/colview"
	"github.com/thesyncim/vibedb-ext/alloctest"
)

func allOrderSpecs() []OrderSpec {
	specs := make([]OrderSpec, 0, 8)
	for _, desc := range []bool{false, true} {
		for _, nullsLast := range []bool{false, true} {
			for _, tieAsc := range []bool{false, true} {
				specs = append(specs, OrderSpec{
					Desc:        desc,
					NullsLast:   nullsLast,
					TieBreakAsc: tieAsc,
				})
			}
		}
	}
	return specs
}

func makeTopKNullBitmap(n int, fn func(i int) bool) []uint64 {
	bm := make([]uint64, colview.NullBitmapWords(n))
	for i := range n {
		if fn(i) {
			bm[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	return bm
}

func refSortInt64(col colview.ColView, k int, spec OrderSpec) []uint32 {
	if k <= 0 || col.RowCount == 0 {
		return nil
	}
	ids := make([]uint32, col.RowCount)
	for i := range ids {
		ids[i] = uint32(i)
	}
	slices.SortFunc(ids, func(a, b uint32) int {
		av, aOk := col.Int64(int(a))
		bv, bOk := col.Int64(int(b))
		if intOutranks(topKIntEntry{key: av, rowID: a, valid: aOk}, topKIntEntry{key: bv, rowID: b, valid: bOk}, spec) {
			return -1
		}
		return 1
	})
	if k > len(ids) {
		k = len(ids)
	}
	return ids[:k]
}

func refSortFloat64(col colview.ColView, k int, spec OrderSpec) []uint32 {
	if k <= 0 || col.RowCount == 0 {
		return nil
	}
	ids := make([]uint32, col.RowCount)
	for i := range ids {
		ids[i] = uint32(i)
	}
	slices.SortFunc(ids, func(a, b uint32) int {
		av, aOk := col.Float64(int(a))
		bv, bOk := col.Float64(int(b))
		if fltOutranks(topKFltEntry{key: av, rowID: a, valid: aOk}, topKFltEntry{key: bv, rowID: b, valid: bOk}, spec) {
			return -1
		}
		return 1
	})
	if k > len(ids) {
		k = len(ids)
	}
	return ids[:k]
}

func refSortDictText(col colview.ColView, k int, spec OrderSpec) []uint32 {
	if k <= 0 || col.RowCount == 0 {
		return nil
	}
	ids := make([]uint32, col.RowCount)
	for i := range ids {
		ids[i] = uint32(i)
	}
	slices.SortFunc(ids, func(a, b uint32) int {
		av, aOk := col.DictBytes(int(a))
		bv, bOk := col.DictBytes(int(b))
		if aOk != bOk {
			if spec.NullsLast {
				if aOk {
					return -1
				}
				return 1
			}
			if !aOk {
				return -1
			}
			return 1
		}
		if aOk {
			if c := bytes.Compare(av, bv); c != 0 {
				if spec.Desc {
					return -c
				}
				return c
			}
		}
		if spec.TieBreakAsc {
			if a < b {
				return -1
			}
			return 1
		}
		if a > b {
			return -1
		}
		return 1
	})
	if k > len(ids) {
		k = len(ids)
	}
	return ids[:k]
}

func assertRowIDsEqual(t *testing.T, got, want []uint32, label string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len(got)=%d want=%d\ngot =%v\nwant=%v", label, len(got), len(want), got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: mismatch at %d: got=%v want=%v", label, i, got, want)
		}
	}
}

func TestDynamicTopKInt64Parity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const n = 257
	vals := make([]int64, n)
	for i := range vals {
		switch i % 11 {
		case 0:
			vals[i] = math.MinInt64
		case 1:
			vals[i] = math.MaxInt64
		case 2, 3, 4:
			vals[i] = 7 // heavy ties across blocks
		default:
			vals[i] = int64(rng.Intn(40) - 20)
		}
	}
	datasets := []struct {
		name  string
		nulls []uint64
	}{
		{"dense", nil},
		{"sparse_nulls", makeTopKNullBitmap(n, func(i int) bool { return i%9 == 0 })},
		{"all_null", makeTopKNullBitmap(n, func(int) bool { return true })},
		{"block_null_mix", makeTopKNullBitmap(n, func(i int) bool { return (i/16)%2 == 0 })},
	}

	var scanner DynamicTopKScanner
	var dst []uint32
	for _, ds := range datasets {
		col := colview.ColView{
			Name:     "score",
			Kind:     colview.ColInt64,
			RowCount: n,
			Ints:     vals,
			Nulls:    ds.nulls,
		}
		for _, bs := range []int{1, 7, 16, 64, 1024} {
			zm, err := BuildZoneMapIndex(col, bs)
			if err != nil {
				t.Fatalf("%s bs=%d build: %v", ds.name, bs, err)
			}
			for _, spec := range allOrderSpecs() {
				for _, k := range []int{0, 1, 5, 20, n - 1, n, n + 25} {
					got, stats, err := scanner.ScanInt64(dst, col, &zm, k, spec)
					if err != nil {
						t.Fatalf("scan: %v", err)
					}
					dst = got
					want := refSortInt64(col, k, spec)
					assertRowIDsEqual(t, got, want, ds.name)
					if stats.BlocksVisited+stats.BlocksSkipped != stats.TotalBlocks {
						t.Fatalf("stats accounting broken: %+v", stats)
					}
				}
			}
		}
	}
}

func TestDynamicTopKFloat64Parity(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	const n = 193
	vals := make([]float64, n)
	for i := range vals {
		switch i % 13 {
		case 0:
			vals[i] = math.NaN()
		case 1:
			vals[i] = math.Copysign(math.NaN(), -1)
		case 2:
			vals[i] = math.Inf(1)
		case 3:
			vals[i] = math.Inf(-1)
		case 4:
			vals[i] = math.Copysign(0, -1) // -0.0
		case 5:
			vals[i] = 0.0 // +0.0
		case 6:
			vals[i] = 3.5
		default:
			vals[i] = float64(rng.Intn(20)-10) * 0.25
		}
	}
	// Make one block exclusively NaNs and one block exclusively NULLs.
	for i := 32; i < 48; i++ {
		vals[i] = math.NaN()
	}
	nulls := makeTopKNullBitmap(n, func(i int) bool {
		return (i >= 64 && i < 80) || i%17 == 0
	})
	col := colview.ColView{
		Name:     "metric",
		Kind:     colview.ColFloat64,
		RowCount: n,
		Floats:   vals,
		Nulls:    nulls,
	}

	var scanner DynamicTopKScanner
	var dst []uint32
	for _, bs := range []int{1, 5, 16, 64, 512} {
		zm, err := BuildZoneMapIndex(col, bs)
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		for _, spec := range allOrderSpecs() {
			for _, k := range []int{0, 1, 7, 20, n, n + 10} {
				got, stats, err := scanner.ScanFloat64(dst, col, &zm, k, spec)
				if err != nil {
					t.Fatalf("scan: %v", err)
				}
				dst = got
				want := refSortFloat64(col, k, spec)
				assertRowIDsEqual(t, got, want, "float64")
				if stats.BlocksVisited+stats.BlocksSkipped != stats.TotalBlocks {
					t.Fatalf("stats accounting broken: %+v", stats)
				}
			}
		}
	}
}

func TestDynamicTopKDictTextParity(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	const n = 211
	dicts := []struct {
		name       string
		dict       [][]byte
		wantSorted bool
	}{
		{
			name:       "sorted",
			dict:       [][]byte{[]byte("alpha"), []byte("beta"), []byte("delta"), []byte("gamma"), []byte("omega")},
			wantSorted: true,
		},
		{
			name:       "unsorted",
			dict:       [][]byte{[]byte("zeta"), []byte("alpha"), []byte("mid"), []byte("beta")},
			wantSorted: false,
		},
		{
			name:       "duplicate_entries",
			dict:       [][]byte{[]byte("alpha"), []byte("alpha"), []byte("beta"), []byte("beta")},
			wantSorted: false,
		},
	}

	var scanner DynamicTopKScanner
	var dst []uint32
	for _, tc := range dicts {
		codes := make([]uint32, n)
		for i := range codes {
			codes[i] = uint32(rng.Intn(len(tc.dict)))
		}
		nulls := makeTopKNullBitmap(n, func(i int) bool { return i%13 == 0 })
		col := colview.ColView{
			Name:      "tag",
			Kind:      colview.ColDictText,
			RowCount:  n,
			DictCodes: codes,
			Dict:      tc.dict,
			Nulls:     nulls,
		}
		for _, bs := range []int{1, 8, 16, 64} {
			zm, err := BuildZoneMapIndex(col, bs)
			if err != nil {
				t.Fatalf("%s build: %v", tc.name, err)
			}
			if zm.DictSorted != tc.wantSorted {
				t.Fatalf("%s: DictSorted=%v want=%v", tc.name, zm.DictSorted, tc.wantSorted)
			}
			for _, spec := range allOrderSpecs() {
				for _, k := range []int{0, 1, 5, 20, n} {
					got, stats, err := scanner.ScanDictText(dst, col, &zm, k, spec)
					if err != nil {
						t.Fatalf("%s scan: %v", tc.name, err)
					}
					dst = got
					want := refSortDictText(col, k, spec)
					assertRowIDsEqual(t, got, want, tc.name)
					if stats.BlocksVisited+stats.BlocksSkipped != stats.TotalBlocks {
						t.Fatalf("stats accounting broken: %+v", stats)
					}
				}
			}
		}
	}
}

func TestDynamicTopKEmptyAndValidation(t *testing.T) {
	var scanner DynamicTopKScanner
	empty := colview.ColView{Name: "x", Kind: colview.ColInt64, RowCount: 0}
	zm, err := BuildZoneMapIndex(empty, 0)
	if err != nil {
		t.Fatalf("empty build: %v", err)
	}
	got, stats, err := scanner.Scan(nil, empty, &zm, 10, OrderSpec{Desc: true})
	if err != nil || len(got) != 0 || stats.TotalBlocks != 0 {
		t.Fatalf("empty scan: got=%v stats=%+v err=%v", got, stats, err)
	}

	col := colview.ColView{Name: "x", Kind: colview.ColInt64, RowCount: 4, Ints: []int64{1, 2, 3, 4}}
	if _, _, err := scanner.Scan(nil, col, nil, 2, OrderSpec{}); err != ErrTopKInvalidZoneMap {
		t.Fatalf("nil zm err = %v, want ErrTopKInvalidZoneMap", err)
	}
	wrongKind := colview.ColView{Name: "b", Kind: colview.ColBool, RowCount: 4, Bools: []bool{true, false, true, false}}
	if _, err := BuildZoneMapIndex(wrongKind, 16); err != ErrTopKUnsupportedKind {
		t.Fatalf("bool build err = %v, want ErrTopKUnsupportedKind", err)
	}
	badDict := colview.ColView{Name: "s", Kind: colview.ColDictText, RowCount: 2, DictCodes: []uint32{0, 5}, Dict: [][]byte{[]byte("a")}}
	if _, err := BuildZoneMapIndex(badDict, 16); err != colview.ErrInvalidShape {
		t.Fatalf("bad dict code err = %v, want ErrInvalidShape", err)
	}
}

func TestDynamicTopKSkipRateAndLateMaterialize(t *testing.T) {
	const n = 100_000
	const blockSize = 1024
	rng := rand.New(rand.NewSource(1234))

	// Realistic time-ordered append-log column with minor jitter.
	ts := make([]int64, n)
	prices := make([]float64, n)
	flags := make([]bool, n)
	dict := [][]byte{[]byte("eu"), []byte("us"), []byte("ap")}
	regions := make([]uint32, n)
	for i := range n {
		ts[i] = int64(i*10 + rng.Intn(500))
		prices[i] = float64(i) * 0.5
		flags[i] = i&1 == 0
		regions[i] = uint32(i % len(dict))
	}

	cols := []colview.ColView{
		{Name: "ts", Kind: colview.ColInt64, RowCount: n, Ints: ts},
		{Name: "price", Kind: colview.ColFloat64, RowCount: n, Floats: prices},
		{Name: "active", Kind: colview.ColBool, RowCount: n, Bools: flags},
		{Name: "region", Kind: colview.ColDictText, RowCount: n, DictCodes: regions, Dict: dict},
	}
	tbl := colview.NewTableView(cols, n)
	zm, err := BuildZoneMapIndex(cols[0], blockSize)
	if err != nil {
		t.Fatalf("build zm: %v", err)
	}

	var scanner DynamicTopKScanner
	var ids []uint32
	payloadDst := make([][]TopKResultRow, 3)
	spec := OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: true}
	ids, payloadDst, stats, err := scanner.ScanAndMaterialize(ids, tbl, 0, &zm, []int{1, 2, 3}, payloadDst, 20, spec)
	if err != nil {
		t.Fatalf("ScanAndMaterialize: %v", err)
	}
	if !stats.EarlyStopped || stats.SkipRate() < 0.90 {
		t.Fatalf("expected >90%% skip rate with early stop, got %+v (skip=%.2f%%)", stats, stats.SkipRate()*100)
	}
	want := refSortInt64(cols[0], 20, spec)
	assertRowIDsEqual(t, ids, want, "materialize_ids")
	for i, rid := range ids {
		if payloadDst[0][i].FltVal != prices[rid] || payloadDst[1][i].BoolVal != flags[rid] || !bytes.Equal(payloadDst[2][i].TextVal, dict[regions[rid]]) {
			t.Fatalf("payload mismatch at rank %d row %d", i, rid)
		}
	}
	t.Logf("100k time-ordered Top-20 DESC: visited=%d/%d skipped=%d (%.2f%%) rows=%d",
		stats.BlocksVisited, stats.TotalBlocks, stats.BlocksSkipped, stats.SkipRate()*100, stats.RowsScanned)
}

func TestDynamicTopKZeroAllocsWarm(t *testing.T) {
	const n = 32_768
	rng := rand.New(rand.NewSource(2026))
	ints := make([]int64, n)
	flts := make([]float64, n)
	codes := make([]uint32, n)
	flags := make([]bool, n)
	sortedDict := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e")}
	unsortedDict := [][]byte{[]byte("e"), []byte("b"), []byte("d"), []byte("a"), []byte("c")}
	for i := range n {
		ints[i] = int64(i*4 + rng.Intn(20))
		flts[i] = float64(i*4 + rng.Intn(20))
		codes[i] = uint32(rng.Intn(len(sortedDict)))
		flags[i] = i%3 == 0
	}
	intCol := colview.ColView{Name: "i", Kind: colview.ColInt64, RowCount: n, Ints: ints}
	fltCol := colview.ColView{Name: "f", Kind: colview.ColFloat64, RowCount: n, Floats: flts}
	txtSCol := colview.ColView{Name: "ts", Kind: colview.ColDictText, RowCount: n, DictCodes: codes, Dict: sortedDict}
	txtUCol := colview.ColView{Name: "tu", Kind: colview.ColDictText, RowCount: n, DictCodes: codes, Dict: unsortedDict}
	boolCol := colview.ColView{Name: "b", Kind: colview.ColBool, RowCount: n, Bools: flags}

	zmI, _ := BuildZoneMapIndex(intCol, 1024)
	zmF, _ := BuildZoneMapIndex(fltCol, 1024)
	zmTS, _ := BuildZoneMapIndex(txtSCol, 1024)
	zmTU, _ := BuildZoneMapIndex(txtUCol, 1024)

	tbl := colview.NewTableView([]colview.ColView{intCol, fltCol, boolCol, txtSCol}, n)
	payloadCols := []int{1, 2, 3}
	payloadDst := make([][]TopKResultRow, len(payloadCols))
	spec := OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: true}

	var scanner DynamicTopKScanner
	ids := make([]uint32, 0, 20)

	checkZero := func(name string, fn func()) {
		t.Helper()
		fn() // warm
		allocs := alloctest.PerRun(50, fn)
		if allocs != 0 {
			t.Fatalf("%s: allocs/run = %.2f, want 0", name, allocs)
		}
	}
	checkZero("ScanInt64", func() {
		var err error
		ids, _, err = scanner.ScanInt64(ids, intCol, &zmI, 20, spec)
		if err != nil {
			t.Fatal(err)
		}
	})
	checkZero("ScanFloat64", func() {
		var err error
		ids, _, err = scanner.ScanFloat64(ids, fltCol, &zmF, 20, spec)
		if err != nil {
			t.Fatal(err)
		}
	})
	checkZero("ScanDictText_sorted", func() {
		var err error
		ids, _, err = scanner.ScanDictText(ids, txtSCol, &zmTS, 20, spec)
		if err != nil {
			t.Fatal(err)
		}
	})
	checkZero("ScanDictText_unsorted", func() {
		var err error
		ids, _, err = scanner.ScanDictText(ids, txtUCol, &zmTU, 20, spec)
		if err != nil {
			t.Fatal(err)
		}
	})
	checkZero("ScanAndMaterialize", func() {
		var err error
		ids, payloadDst, _, err = scanner.ScanAndMaterialize(ids, tbl, 0, &zmI, payloadCols, payloadDst, 20, spec)
		if err != nil {
			t.Fatal(err)
		}
	})
}

type topKIntEntry struct {
	key   int64
	rowID uint32
	valid bool
}

type topKFltEntry struct {
	key   float64
	rowID uint32
	valid bool
}

func topKOutranksTest(aValid, bValid bool, aRowID, bRowID uint32, spec OrderSpec, keyCmp int) bool {
	if !aValid || !bValid {
		if aValid != bValid {
			if spec.NullsLast {
				return aValid
			}
			return !aValid
		}
		if spec.TieBreakAsc {
			return aRowID < bRowID
		}
		return aRowID > bRowID
	}
	if keyCmp != 0 {
		if spec.Desc {
			return keyCmp > 0
		}
		return keyCmp < 0
	}
	if spec.TieBreakAsc {
		return aRowID < bRowID
	}
	return aRowID > bRowID
}

func intOutranks(a, b topKIntEntry, spec OrderSpec) bool {
	var c int
	if a.key < b.key {
		c = -1
	} else if a.key > b.key {
		c = 1
	}
	return topKOutranksTest(a.valid, b.valid, a.rowID, b.rowID, spec, c)
}

func fltOutranks(a, b topKFltEntry, spec OrderSpec) bool {
	an, bn := math.IsNaN(a.key), math.IsNaN(b.key)
	var c int
	switch {
	case an && bn:
		c = 0
	case an:
		c = 1
	case bn:
		c = -1
	case a.key < b.key:
		c = -1
	case a.key > b.key:
		c = 1
	}
	return topKOutranksTest(a.valid, b.valid, a.rowID, b.rowID, spec, c)
}

func siftUpInt(h []topKIntEntry, i int, _ OrderSpec) {
	for i > 0 {
		p := (i - 1) >> 1
		if !(h[i].key < h[p].key || (h[i].key == h[p].key && h[i].rowID > h[p].rowID)) {
			break
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
}

func siftDownInt(h []topKIntEntry, i int, _ OrderSpec) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && (h[r].key < h[l].key || (h[r].key == h[l].key && h[r].rowID > h[l].rowID)) {
			worst = r
		}
		if !(h[worst].key < h[i].key || (h[worst].key == h[i].key && h[worst].rowID > h[i].rowID)) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func drainIntRowIDs(dst []uint32, h []topKIntEntry, _ OrderSpec) []uint32 {
	dst = dst[:0]
	for _, e := range h {
		dst = append(dst, e.rowID)
	}
	return dst
}

func fullScanHeapInt64(dst []uint32, heap []topKIntEntry, col colview.ColView, k int, spec OrderSpec) ([]uint32, []topKIntEntry) {
	vals := col.Ints[:col.RowCount]
	heap = heap[:0]
	for r, v := range vals {
		if len(heap) == k {
			w := heap[0]
			if v < w.key || (v == w.key && uint32(r) >= w.rowID) {
				continue
			}
			heap[0] = topKIntEntry{key: v, rowID: uint32(r), valid: true}
			siftDownInt(heap, 0, spec)
		} else {
			heap = append(heap, topKIntEntry{key: v, rowID: uint32(r), valid: true})
			siftUpInt(heap, len(heap)-1, spec)
		}
	}
	return drainIntRowIDs(dst, heap, spec), heap
}

func BenchmarkDynamicTopKVsFullHeap(b *testing.B) {
	spec := OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: true}
	for _, n := range []int{100_000, 1_000_000} {
		rng := rand.New(rand.NewSource(42))
		vals := make([]int64, n)
		for i := range n {
			vals[i] = int64(i*10 + rng.Intn(500))
		}
		col := colview.ColView{Name: "ts", Kind: colview.ColInt64, RowCount: n, Ints: vals}
		zm, err := BuildZoneMapIndex(col, 1024)
		if err != nil {
			b.Fatal(err)
		}
		name := "100k"
		if n == 1_000_000 {
			name = "1M"
		}
		b.Run("FullHeap/"+name, func(b *testing.B) {
			dst := make([]uint32, 0, 20)
			h := make([]topKIntEntry, 0, 20)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				dst, h = fullScanHeapInt64(dst, h, col, 20, spec)
			}
		})
		b.Run("DynamicPrune/"+name, func(b *testing.B) {
			var scanner DynamicTopKScanner
			dst := make([]uint32, 0, 20)
			var lastStats TopKStats
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var err error
				dst, lastStats, err = scanner.ScanInt64(dst, col, &zm, 20, spec)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(lastStats.SkipRate()*100, "skip%")
		})
	}
}
