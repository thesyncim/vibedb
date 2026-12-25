package query

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestSwissMatchSIMDMatchesSWAR(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	var ctrl [16]byte
	// All empty.
	for i := range ctrl {
		ctrl[i] = swissCtrlEmpty
	}
	if got, want := swissMatchEmpty(&ctrl), swissMatchEmptySWAR(&ctrl); got != want || got != 0xffff {
		t.Fatalf("all-empty: got %#x, swar %#x, want 0xffff", got, want)
	}
	for h2 := range byte(128) {
		if got, want := swissMatchH2(&ctrl, h2), swissMatchH2SWAR(&ctrl, h2); got != want || got != 0 {
			t.Fatalf("all-empty h2=%d: got %#x, swar %#x", h2, got, want)
		}
	}
	// Single-bit sweeps across all 16 positions.
	for pos := range 16 {
		for i := range ctrl {
			ctrl[i] = swissCtrlEmpty
		}
		ctrl[pos] = byte((pos * 9) & 0x7f)
		if got, want := swissMatchEmpty(&ctrl), swissMatchEmptySWAR(&ctrl); got != want {
			t.Fatalf("pos=%d empty: got %#x swar %#x", pos, got, want)
		}
		for h2 := range byte(128) {
			if got, want := swissMatchH2(&ctrl, h2), swissMatchH2SWAR(&ctrl, h2); got != want {
				t.Fatalf("pos=%d h2=%d: got %#x swar %#x", pos, h2, got, want)
			}
		}
	}
	// Randomized control groups.
	for range 2000 {
		for i := range ctrl {
			if rng.Intn(4) == 0 {
				ctrl[i] = swissCtrlEmpty
			} else {
				ctrl[i] = byte(rng.Intn(128))
			}
		}
		if got, want := swissMatchEmpty(&ctrl), swissMatchEmptySWAR(&ctrl); got != want {
			t.Fatalf("rand empty: ctrl=%v got %#x swar %#x", ctrl, got, want)
		}
		for range 8 {
			h2 := byte(rng.Intn(128))
			if got, want := swissMatchH2(&ctrl, h2), swissMatchH2SWAR(&ctrl, h2); got != want {
				t.Fatalf("rand h2=%d: ctrl=%v got %#x swar %#x", h2, ctrl, got, want)
			}
		}
	}
}

func refUpdate(m map[int64]SwissAgg, k, v int64) {
	a, ok := m[k]
	if !ok {
		m[k] = SwissAgg{Count: 1, ValCount: 1, Sum: v, Min: v, Max: v}
		return
	}
	a.Count++
	a.ValCount++
	a.Sum += v
	if v < a.Min {
		a.Min = v
	}
	if v > a.Max {
		a.Max = v
	}
	m[k] = a
}

func refUpdateStr(m map[string]SwissAgg, k string, v int64) {
	a, ok := m[k]
	if !ok {
		m[k] = SwissAgg{Count: 1, ValCount: 1, Sum: v, Min: v, Max: v}
		return
	}
	a.Count++
	a.ValCount++
	a.Sum += v
	if v < a.Min {
		a.Min = v
	}
	if v > a.Max {
		a.Max = v
	}
	m[k] = a
}

func buildFlatBytes(keys [][]byte) (data []byte, ends []uint32) {
	total := 0
	for _, k := range keys {
		total += len(k)
	}
	data = make([]byte, 0, total)
	ends = make([]uint32, len(keys))
	for i, k := range keys {
		data = append(data, k...)
		ends[i] = uint32(len(data))
	}
	return data, ends
}

func TestSwissTableAggEquivalence(t *testing.T) {
	sizes := []int{1, 14, 15, 16, 64, 4096, 65536}
	if !testing.Short() {
		sizes = append(sizes, 250000)
	}
	for _, groups := range sizes {
		t.Run(fmt.Sprintf("int64_g%d", groups), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(groups) + 101))
			rows := groups * 2
			if rows > 300000 {
				rows = groups + 4096
			}
			keys := make([]int64, rows)
			vals := make([]int64, rows)
			for i := range rows {
				if i < groups {
					keys[i] = int64(i)*1315423911 - 5000
				} else {
					keys[i] = int64(rng.Intn(groups))*1315423911 - 5000
				}
				vals[i] = int64(rng.Intn(2001) - 1000)
			}
			ref := make(map[int64]SwissAgg, groups)
			// Deliberately start tiny to exercise multiple growths/rehashes.
			tbl := NewSwissInt64Agg(0, true)
			tblNoMM := NewSwissInt64Agg(0, false)
			for i := range rows {
				refUpdate(ref, keys[i], vals[i])
			}
			tbl.AddInt64Batch(keys, vals, nil)
			tblNoMM.AddInt64Batch(keys, vals, nil)
			if tbl.Len() != len(ref) || tblNoMM.Len() != len(ref) {
				t.Fatalf("len=%d/%d want=%d", tbl.Len(), tblNoMM.Len(), len(ref))
			}
			for k, want := range ref {
				got, ok := tbl.LookupInt64(k)
				if !ok || got != want {
					t.Fatalf("key %d: got %+v ok=%v, want %+v", k, got, ok, want)
				}
				gotNM, ok := tblNoMM.LookupInt64(k)
				if !ok || gotNM.Count != want.Count || gotNM.Sum != want.Sum {
					t.Fatalf("noMM key %d: got %+v ok=%v, want %+v", k, gotNM, ok, want)
				}
			}
			if _, ok := tbl.LookupInt64(-999999999999); ok {
				t.Fatal("unexpected hit on missing key")
			}
			// Reset + selection vector reuse.
			sel := make([]uint32, 0, rows/2)
			refSel := make(map[int64]SwissAgg)
			for i := 0; i < rows; i += 2 {
				sel = append(sel, uint32(i))
				refUpdate(refSel, keys[i], vals[i])
			}
			tbl.Reset()
			if tbl.Len() != 0 {
				t.Fatalf("after Reset len=%d", tbl.Len())
			}
			tbl.AddInt64Batch(keys, vals, sel)
			if tbl.Len() != len(refSel) {
				t.Fatalf("sel len=%d want=%d", tbl.Len(), len(refSel))
			}
			for k, want := range refSel {
				if got, ok := tbl.LookupInt64(k); !ok || got != want {
					t.Fatalf("sel key %d: got %+v ok=%v, want %+v", k, got, ok, want)
				}
			}
		})

		t.Run(fmt.Sprintf("bytes_g%d", groups), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(groups) + 202))
			rows := groups * 2
			if rows > 300000 {
				rows = groups + 4096
			}
			keys := make([][]byte, rows)
			vals := make([]int64, rows)
			for i := range rows {
				g := i
				if i >= groups {
					g = rng.Intn(groups)
				}
				if g == 0 {
					keys[i] = []byte{} // empty key
				} else {
					keys[i] = fmt.Appendf(nil, "grp-%07d-k%d", g, g%37)
				}
				vals[i] = int64(rng.Intn(2001) - 1000)
			}
			data, ends := buildFlatBytes(keys)
			ref := make(map[string]SwissAgg, groups)
			for i := range rows {
				refUpdateStr(ref, string(keys[i]), vals[i])
			}
			tbl := NewSwissBytesAgg(0, 16, true)
			if err := tbl.AddFlatBytesBatch(data, ends, vals, nil); err != nil {
				t.Fatal(err)
			}
			if tbl.Len() != len(ref) {
				t.Fatalf("len=%d want=%d", tbl.Len(), len(ref))
			}
			for k, want := range ref {
				got, ok := tbl.LookupBytes([]byte(k))
				if !ok || got != want {
					t.Fatalf("key %q: got %+v ok=%v, want %+v", k, got, ok, want)
				}
			}
			// Reset + AddBytesBatch + sel + distinct (vals == nil).
			sel := make([]uint32, 0, rows/3)
			refDist := make(map[string]uint64)
			for i := 0; i < rows; i += 3 {
				sel = append(sel, uint32(i))
				refDist[string(keys[i])]++
			}
			tbl.Reset()
			if err := tbl.AddBytesBatch(keys, nil, sel); err != nil {
				t.Fatal(err)
			}
			if tbl.Len() != len(refDist) {
				t.Fatalf("distinct len=%d want=%d", tbl.Len(), len(refDist))
			}
			for k, wantCnt := range refDist {
				if got, ok := tbl.LookupBytes([]byte(k)); !ok || got.Count != wantCnt {
					t.Fatalf("distinct key %q: got %+v ok=%v, want count=%d", k, got, ok, wantCnt)
				}
			}
		})
	}

	// NULL keys and NULL values (both int64 and flat bytes).
	t.Run("nullable", func(t *testing.T) {
		intKeys := []int64{1, 2, 1, 99, 1, 2, 99}
		vals := []int64{10, 20, 30, 40, 50, 60, 70}
		keyNulls := []uint64{(1 << 3) | (1 << 6)}
		valNulls := []uint64{(1 << 1) | (1 << 4) | (1 << 6)}
		it := NewSwissInt64Agg(4, true)
		it.AddInt64BatchNullable(intKeys, vals, keyNulls, valNulls, nil)
		// Group 1: rows 0(+10), 2(+30), 4(NULL val) -> Count=3, ValCount=2, Sum=40, Min=10, Max=30
		if got, ok := it.LookupInt64(1); !ok || got != (SwissAgg{Count: 3, ValCount: 2, Sum: 40, Min: 10, Max: 30}) {
			t.Fatalf("int64 grp 1: got %+v ok=%v", got, ok)
		}
		// Group 2: rows 1(NULL val), 5(+60) -> Count=2, ValCount=1, Sum=60, Min=60, Max=60
		if got, ok := it.LookupInt64(2); !ok || got != (SwissAgg{Count: 2, ValCount: 1, Sum: 60, Min: 60, Max: 60}) {
			t.Fatalf("int64 grp 2: got %+v ok=%v", got, ok)
		}
		// NULL group: rows 3(+40), 6(NULL val) -> Count=2, ValCount=1, Sum=40, Min=40, Max=40
		if got, ok := it.LookupNull(); !ok || got != (SwissAgg{Count: 2, ValCount: 1, Sum: 40, Min: 40, Max: 40}) {
			t.Fatalf("int64 NULL: got %+v ok=%v", got, ok)
		}
		if it.Len() != 3 {
			t.Fatalf("int64 len=%d want 3", it.Len())
		}

		bKeys := [][]byte{[]byte("a"), []byte("b"), []byte("a"), []byte("x"), []byte("a"), []byte("b"), []byte("y")}
		data, ends := buildFlatBytes(bKeys)
		bt := NewSwissBytesAgg(4, 4, true)
		if err := bt.AddFlatBytesBatchNullable(data, ends, vals, keyNulls, valNulls, nil); err != nil {
			t.Fatal(err)
		}
		if got, ok := bt.LookupBytes([]byte("a")); !ok || got != (SwissAgg{Count: 3, ValCount: 2, Sum: 40, Min: 10, Max: 30}) {
			t.Fatalf("bytes grp a: got %+v ok=%v", got, ok)
		}
		if got, ok := bt.LookupBytes([]byte("b")); !ok || got != (SwissAgg{Count: 2, ValCount: 1, Sum: 60, Min: 60, Max: 60}) {
			t.Fatalf("bytes grp b: got %+v ok=%v", got, ok)
		}
		if got, ok := bt.LookupNull(); !ok || got != (SwissAgg{Count: 2, ValCount: 1, Sum: 40, Min: 40, Max: 40}) {
			t.Fatalf("bytes NULL: got %+v ok=%v", got, ok)
		}
		if bt.Len() != 3 {
			t.Fatalf("bytes len=%d want 3", bt.Len())
		}
	})
}

func TestSwissTableAggZeroAllocs(t *testing.T) {
	const groups = 4096
	const rows = 16384
	rng := rand.New(rand.NewSource(7))

	intKeys := make([]int64, rows)
	byteKeys := make([][]byte, rows)
	vals := make([]int64, rows)
	sel := make([]uint32, 0, rows/2)
	for i := range rows {
		g := rng.Intn(groups)
		intKeys[i] = int64(g)
		byteKeys[i] = fmt.Appendf(nil, "key-%06d", g)
		vals[i] = int64(rng.Intn(1000))
		if i&1 == 0 {
			sel = append(sel, uint32(i))
		}
	}
	flatData, flatEnds := buildFlatBytes(byteKeys)

	it := NewSwissInt64Agg(groups, true)
	it.AddInt64Batch(intKeys, vals, nil)
	if n := alloctest.PerRun(20, func() {
		it.Reset()
		it.AddInt64Batch(intKeys, vals, nil)
	}); n != 0 {
		t.Fatalf("SwissInt64Agg Reset+AddInt64Batch allocs/run = %v, want 0", n)
	}
	if n := alloctest.PerRun(20, func() {
		it.Reset()
		it.AddInt64Batch(intKeys, vals, sel)
	}); n != 0 {
		t.Fatalf("SwissInt64Agg Reset+AddInt64Batch(sel) allocs/run = %v, want 0", n)
	}
	if n := alloctest.PerRun(50, func() {
		if _, ok := it.LookupInt64(intKeys[0]); !ok {
			t.Fatal("missing key")
		}
	}); n != 0 {
		t.Fatalf("SwissInt64Agg LookupInt64 allocs/run = %v, want 0", n)
	}

	bt := NewSwissBytesAgg(groups, 12, true)
	if err := bt.AddFlatBytesBatch(flatData, flatEnds, vals, nil); err != nil {
		t.Fatal(err)
	}
	if n := alloctest.PerRun(20, func() {
		bt.Reset()
		if err := bt.AddFlatBytesBatch(flatData, flatEnds, vals, nil); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("SwissBytesAgg Reset+AddFlatBytesBatch allocs/run = %v, want 0", n)
	}
	if n := alloctest.PerRun(20, func() {
		bt.Reset()
		if err := bt.AddBytesBatch(byteKeys, vals, sel); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("SwissBytesAgg Reset+AddBytesBatch(sel) allocs/run = %v, want 0", n)
	}
	if n := alloctest.PerRun(50, func() {
		if _, ok := bt.LookupBytes(byteKeys[0]); !ok {
			t.Fatal("missing key")
		}
	}); n != 0 {
		t.Fatalf("SwissBytesAgg LookupBytes allocs/run = %v, want 0", n)
	}
}

func FuzzSwissTableAgg(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 17, 1, 2})
	f.Add([]byte{0x80, 0x80, 0x00, 0x7f, 0x42, 0x10, 0x20, 0x30})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 {
			return
		}
		var ctrl [16]byte
		for i := range 16 {
			b := data[i%len(data)]
			if b&0x80 != 0 {
				ctrl[i] = swissCtrlEmpty
			} else {
				ctrl[i] = b
			}
		}
		if swissMatchEmpty(&ctrl) != swissMatchEmptySWAR(&ctrl) {
			t.Fatalf("matchEmpty mismatch ctrl=%v", ctrl)
		}
		h2 := data[0] & 0x7f
		if swissMatchH2(&ctrl, h2) != swissMatchH2SWAR(&ctrl, h2) {
			t.Fatalf("matchH2 mismatch ctrl=%v h2=%d", ctrl, h2)
		}

		// Differential fuzz for SwissInt64Agg and SwissBytesAgg.
		it := NewSwissInt64Agg(0, true)
		bt := NewSwissBytesAgg(0, 4, true)
		refI := make(map[int64]SwissAgg)
		refB := make(map[string]SwissAgg)
		for i := 0; i < len(data); i += 2 {
			k := int64(int8(data[i]))
			v := int64(int8(data[(i+1)%len(data)]))
			refUpdate(refI, k, v)
			it.AddInt64(k, v)
			kLen := int(data[i] % 7)
			end := min(len(data), i+kLen)
			bk := data[i:end]
			refUpdateStr(refB, string(bk), v)
			if err := bt.AddBytes(bk, v); err != nil {
				t.Fatal(err)
			}
		}
		if it.Len() != len(refI) {
			t.Fatalf("int len=%d want=%d", it.Len(), len(refI))
		}
		for k, want := range refI {
			if got, ok := it.LookupInt64(k); !ok || got != want {
				t.Fatalf("int key %d: got %+v ok=%v want %+v", k, got, ok, want)
			}
		}
		if bt.Len() != len(refB) {
			t.Fatalf("bytes len=%d want=%d", bt.Len(), len(refB))
		}
		for k, want := range refB {
			if got, ok := bt.LookupBytes([]byte(k)); !ok || got != want {
				t.Fatalf("bytes key %q: got %+v ok=%v want %+v", k, got, ok, want)
			}
		}
	})
}

func TestSwissTableAggGCPauseAndRAM(t *testing.T) {
	if testing.Short() {
		t.Skip("GC pause & RAM benchmark runs in full mode")
	}
	const groups = 200000
	keys := make([][]byte, groups)
	for i := range groups {
		keys[i] = fmt.Appendf(nil, "tenant-%06d-bucket-%d", i, i%97)
	}
	flatData, flatEnds := buildFlatBytes(keys)
	vals := make([]int64, groups)
	for i := range groups {
		vals[i] = int64(i)
	}
	measureGC := func(label string, build func() any) (liveBytes, totalBytes uint64, gcWallAvg, stwMax time.Duration) {
		runtime.GC()
		var m0, m1 runtime.MemStats
		runtime.ReadMemStats(&m0)
		keep := build()
		runtime.ReadMemStats(&m1)
		totalBytes = m1.TotalAlloc - m0.TotalAlloc
		runtime.GC()
		runtime.ReadMemStats(&m1)
		if m1.HeapAlloc > m0.HeapAlloc {
			liveBytes = m1.HeapAlloc - m0.HeapAlloc
		}
		var sum time.Duration
		var ms runtime.MemStats
		const runs = 10
		for range runs {
			t0 := time.Now()
			runtime.GC()
			sum += time.Since(t0)
			runtime.ReadMemStats(&ms)
			p := time.Duration(ms.PauseNs[(ms.NumGC+255)%256])
			if p > stwMax {
				stwMax = p
			}
		}
		runtime.KeepAlive(keep)
		gcWallAvg = sum / runs
		t.Logf("%s: live=%d B (%.1f B/grp), total_alloc=%d B (%.1f B/grp), gc_wall_avg=%v, stw_max=%v",
			label, liveBytes, float64(liveBytes)/groups, totalBytes, float64(totalBytes)/groups, gcWallAvg, stwMax)
		return liveBytes, totalBytes, gcWallAvg, stwMax
	}
	mapLive, mapTotal, mapAvg, _ := measureGC("map[string]SwissAgg (200k)", func() any {
		m := make(map[string]SwissAgg, groups)
		for i := range groups {
			refUpdateStr(m, string(keys[i]), vals[i])
		}
		return m
	})
	var swissUsed int
	swissLive, swissTotal, swissAvg, _ := measureGC("SwissBytesAgg (200k, noscan)", func() any {
		st := NewSwissBytesAgg(groups, 24, true)
		if err := st.AddFlatBytesBatch(flatData, flatEnds, vals, nil); err != nil {
			t.Fatal(err)
		}
		swissUsed = st.BytesUsed()
		return st
	})
	t.Logf("SwissBytesAgg BytesUsed=%d B (%.1f B/grp), live_ratio=%.2fx, total_ratio=%.2fx, gc_wall_speedup=%.2fx",
		swissUsed, float64(swissUsed)/groups,
		float64(mapLive)/float64(max(1, swissLive)),
		float64(mapTotal)/float64(max(1, swissTotal)),
		float64(mapAvg)/float64(max(1, swissAvg)))
	// Also verify map[int64] vs SwissInt64Agg (sum+count).
	intKeys := make([]int64, groups)
	for i := range groups {
		intKeys[i] = int64(i)
	}
	iMapLive, iMapTotal, iMapAvg, _ := measureGC("map[int64]SwissAgg (200k)", func() any {
		m := make(map[int64]SwissAgg, groups)
		for i := range groups {
			refUpdate(m, intKeys[i], vals[i])
		}
		return m
	})
	var iSwissUsed int
	iSwissLive, iSwissTotal, iSwissAvg, _ := measureGC("SwissInt64Agg (200k, sumcnt, noscan)", func() any {
		st := NewSwissInt64Agg(groups, false)
		st.AddInt64Batch(intKeys, vals, nil)
		iSwissUsed = st.BytesUsed()
		return st
	})
	t.Logf("SwissInt64Agg BytesUsed=%d B (%.1f B/grp), live_ratio=%.2fx, total_ratio=%.2fx, gc_wall_speedup=%.2fx",
		iSwissUsed, float64(iSwissUsed)/groups,
		float64(iMapLive)/float64(max(1, iSwissLive)),
		float64(iMapTotal)/float64(max(1, iSwissTotal)),
		float64(iMapAvg)/float64(max(1, iSwissAvg)))
}

func BenchmarkSwissTableAgg(b *testing.B) {
	for _, groups := range []int{64, 4096, 65536, 250000} {
		rows := groups * 4
		if rows > 250000 {
			rows = 250000
		}
		rng := rand.New(rand.NewSource(int64(groups)))
		intKeys := make([]int64, rows)
		byteKeys := make([][]byte, rows)
		strKeys := make([]string, rows)
		vals := make([]int64, rows)
		for i := range rows {
			g := rng.Intn(groups)
			intKeys[i] = int64(g)
			bk := fmt.Appendf(nil, "grp-%07d-x", g)
			byteKeys[i] = bk
			strKeys[i] = string(bk)
			vals[i] = int64(i)
		}
		flatData, flatEnds := buildFlatBytes(byteKeys)

		b.Run(fmt.Sprintf("g%d/int64_gomap", groups), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				m := make(map[int64]SwissAgg, groups)
				for i, k := range intKeys {
					refUpdate(m, k, vals[i])
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(rows)), "ns/row")
		})
		b.Run(fmt.Sprintf("g%d/int64_swiss_warm", groups), func(b *testing.B) {
			tbl := NewSwissInt64Agg(groups, true)
			tbl.AddInt64Batch(intKeys, vals, nil)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Reset()
				tbl.AddInt64Batch(intKeys, vals, nil)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(rows)), "ns/row")
			b.ReportMetric(float64(tbl.BytesUsed())/float64(groups), "B/group")
		})
		b.Run(fmt.Sprintf("g%d/int64_swiss_sumcnt_warm", groups), func(b *testing.B) {
			tbl := NewSwissInt64Agg(groups, false)
			tbl.AddInt64Batch(intKeys, vals, nil)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Reset()
				tbl.AddInt64Batch(intKeys, vals, nil)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(rows)), "ns/row")
			b.ReportMetric(float64(tbl.BytesUsed())/float64(groups), "B/group")
		})
		b.Run(fmt.Sprintf("g%d/bytes_gomap", groups), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				m := make(map[string]SwissAgg, groups)
				for i, k := range strKeys {
					refUpdateStr(m, k, vals[i])
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(rows)), "ns/row")
		})
		b.Run(fmt.Sprintf("g%d/bytes_swiss_flat_warm", groups), func(b *testing.B) {
			tbl := NewSwissBytesAgg(groups, 14, true)
			_ = tbl.AddFlatBytesBatch(flatData, flatEnds, vals, nil)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Reset()
				_ = tbl.AddFlatBytesBatch(flatData, flatEnds, vals, nil)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(rows)), "ns/row")
			b.ReportMetric(float64(tbl.BytesUsed())/float64(groups), "B/group")
		})
	}
}

func TestSwissInt64AggHyperParityAndZeroAllocs(t *testing.T) {
	const rows = 100_000
	const groups = 40_000
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	ref := make(map[int64]SwissAgg, groups)
	for i := range rows {
		k := int64(i % groups)
		v := int64((i%199)-99) * 3
		keys[i] = k
		vals[i] = v
		refUpdate(ref, k, v)
	}

	tbl := NewSwissInt64Agg(groups, true)
	tbl.AddInt64Batch(keys, vals, nil)
	if !tbl.hyperMode {
		t.Fatalf("expected AddInt64Batch on %d rows to route through HyperExecAgg", rows)
	}
	if tbl.Len() != len(ref) {
		t.Fatalf("Len=%d, want %d", tbl.Len(), len(ref))
	}
	// Check ForEachInt64 without flushing.
	seen := 0
	tbl.ForEachInt64(func(k int64, got SwissAgg) {
		want := ref[k]
		if got != want {
			t.Fatalf("ForEach key %d: got %+v want %+v", k, got, want)
		}
		seen++
	})
	if seen != len(ref) {
		t.Fatalf("ForEach visited %d, want %d", seen, len(ref))
	}
	// Check LookupInt64 (triggers lazy flushHyper) + exact parity.
	for k, want := range ref {
		got, ok := tbl.LookupInt64(k)
		if !ok || got != want {
			t.Fatalf("Lookup key %d: got (%+v,%v) want %+v", k, got, ok, want)
		}
	}

	// Zero-alloc warm gate for AddInt64BatchHyper (1w) and AddInt64Batch (1w).
	tbl.Reset()
	if _, err := tbl.AddInt64BatchHyper(keys, vals, HyperConfig{Workers: 1}); err != nil {
		t.Fatal(err)
	}
	allocs := alloctest.PerRun(5, func() {
		if _, err := tbl.AddInt64BatchHyper(keys, vals, HyperConfig{Workers: 1}); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("AddInt64BatchHyper warm 1w allocs = %.2f, want 0.00", allocs)
	}
	allocsBatch := alloctest.PerRun(5, func() {
		tbl.Reset()
		tbl.AddInt64Batch(keys, vals, nil)
	})
	if allocsBatch != 0 {
		t.Fatalf("AddInt64Batch (hyper 1w) warm allocs = %.2f, want 0.00", allocsBatch)
	}
}

func BenchmarkSwissInt64AggHyperVsDirect(b *testing.B) {
	const rows = 200_000
	const groups = 100_000
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	for i := range rows {
		keys[i] = int64(i % groups)
		vals[i] = int64(i%1000) - 500
	}

	b.Run("HyperBatch_1w", func(b *testing.B) {
		tbl := NewSwissInt64Agg(groups, true)
		_, _ = tbl.AddInt64BatchHyper(keys, vals, HyperConfig{Workers: 1})
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := tbl.AddInt64BatchHyper(keys, vals, HyperConfig{Workers: 1}); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("HyperBatch_4w", func(b *testing.B) {
		tbl := NewSwissInt64Agg(groups, true)
		_, _ = tbl.AddInt64BatchHyper(keys, vals, HyperConfig{Workers: 4})
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := tbl.AddInt64BatchHyper(keys, vals, HyperConfig{Workers: 4}); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}
