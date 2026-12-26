package graphwalk

import (
	"context"
	"encoding/binary"
	"math"
	"reflect"
	"testing"
)

func TestGraphWalkNoPointersInSlabs(t *testing.T) {
	checks := []struct {
		name string
		typ  reflect.Type
	}{
		{"label", reflect.TypeOf(label{})},
		{"seenDirty", reflect.TypeOf(Frontier{}.seenDirty)},
		{"slotDirty", reflect.TypeOf(routeState{}.slotDirty)},
		{"QueueElem", reflect.TypeOf(Frontier{}.Queue).Elem()},
		{"seenElem", reflect.TypeOf(Frontier{}.seen).Elem()},
		{"edgesElem", reflect.TypeOf(routeState{}.edges).Elem()},
		{"slotsElem", reflect.TypeOf(routeState{}.slots).Elem()},
		{"heapElem", reflect.TypeOf(routeState{}.heap).Elem()},
	}
	for _, c := range checks {
		if containsPointer(c.typ) {
			t.Fatalf("%s (%s) unexpectedly contains a Go pointer", c.name, c.typ)
		}
	}
}

func containsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map, reflect.Slice, reflect.String, reflect.Interface, reflect.Func, reflect.Chan:
		return true
	case reflect.Array:
		return containsPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if containsPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestGraphWalkDirtyResetExact(t *testing.T) {
	w := Frontier{Limit: 1 << 20}
	for _, count := range []int{0, 1, 7, 63, 64, 65, 500, 0, 1, 64, 12} {
		for i := range count {
			if err := w.Enqueue(uint32(i)*2654435761 + 1); err != nil {
				t.Fatal(count, i, err)
			}
		}
		w.Reset()
		if len(w.Queue) != 0 || w.seenDirty.n != 0 {
			t.Fatalf("count=%d len=%d dirtyN=%d", count, len(w.Queue), w.seenDirty.n)
		}
		for idx, v := range w.seen {
			if v != 0 {
				t.Fatalf("count=%d stale seen[%d]=%d", count, idx, v)
			}
		}
	}

	// Verify routeState dirty reset across sparse and overflow sizes.
	ctx := t.Context()
	for _, count := range []int{1, 8, 63, 64, 65, 256, 2, 16, 64} {
		s := routeSource{edges: make([][]testEdge, count+2)}
		s.work.Limit = 1 << 20
		// First grow slots large, then test sparse reset.
		for i := range count {
			s.edges[i] = append(s.edges[i], testEdge{uint32(i + 1), 1})
		}
		for pass := range 2 {
			if pass == 1 {
				// Smaller query after large table growth.
				s.edges = make([][]testEdge, 10)
				s.edges[0] = []testEdge{{1, 1}, {2, 1}}
			}
			dst := uint32(min(count, 1))
			if pass == 1 {
				dst = 2
			}
			s.work.Finish()
			_, _, ok, err := s.work.Search(ctx, &s, Route{Src: 0, Dst: dst})
			if err != nil || !ok {
				t.Fatalf("count=%d pass=%d ok=%v err=%v", count, pass, ok, err)
			}
		}
		s.work.Finish()
		s.work.routes.slotDirty.reset(s.work.routes.slots)
		for idx, v := range s.work.routes.slots {
			if v != 0 {
				t.Fatalf("count=%d stale slots[%d]=%d", count, idx, v)
			}
		}
	}
}

func TestGraphWalkSkipWeightsPairs(t *testing.T) {
	// Test stride < 64, stride > len(data), odd blocks, and hits in block 0 vs block 1.
	const stride = 96
	data := make([]byte, 5*stride)
	for blk := range 5 {
		for j := range 8 {
			binary.LittleEndian.PutUint64(data[blk*stride+j*8:], 100)
		}
	}
	if got := skipWeights(data, 10, 32); got != 0 {
		t.Fatalf("stride<64 got %d want 0", got)
	}
	if got := skipWeights(data[:stride-1], 10, stride); got != 0 {
		t.Fatalf("short got %d want 0", got)
	}
	if got := skipWeights(data, 10, stride); got != len(data) {
		t.Fatalf("all-skip got %d want %d", got, len(data))
	}
	for hitBlk := range 5 {
		for j := range 8 {
			off := hitBlk*stride + j*8
			binary.LittleEndian.PutUint64(data[off:], 5)
			got := skipWeights(data, 10, stride)
			want := skipWeightsScalar(data, 10, stride)
			if got != want || got != hitBlk*stride {
				t.Fatalf("hitBlk=%d j=%d got=%d want=%d", hitBlk, j, got, want)
			}
			binary.LittleEndian.PutUint64(data[off:], 100)
		}
	}
}

func TestGraphWalkUnitPageTieBreak(t *testing.T) {
	// Equal cost & hops: smaller parent ID must win in RelaxPage fast path.
	w1 := Frontier{Limit: 1 << 20}
	w2 := Frontier{Limit: 1 << 20}
	for _, w := range []*Frontier{&w1, &w2} {
		w.routes.last = Route{Src: 0, Dst: 999}
		if err := w.Relax(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := w.Relax(50, 1); err != nil {
			t.Fatal(err)
		}
		if err := w.Relax(10, 1); err != nil {
			t.Fatal(err)
		}
	}
	var page []byte
	for i := uint32(100); i < 120; i++ {
		page = binary.LittleEndian.AppendUint32(page, i)
	}
	// Expand parent 50 first (index 1), then parent 10 (index 2).
	for _, idx := range []uint32{1, 2} {
		w1.routes.current = idx
		if _, err := w1.RelaxPage(page, false); err != nil {
			t.Fatal(err)
		}
		w2.routes.current = idx
		for i := 0; i < len(page); i += 4 {
			if err := w2.RelaxEdge(binary.LittleEndian.Uint32(page[i:]), 1, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !reflect.DeepEqual(w1.routes.labels, w2.routes.labels) {
		t.Fatalf("labels mismatch:\n got: %+v\nwant: %+v", w1.routes.labels, w2.routes.labels)
	}
	// Also verify early page prune when cost > target cost.
	w1.routes.last = Route{Src: 0, Dst: 100}
	w1.routes.target = w1.routes.slots[w1.routes.bucket(100)]
	w1.routes.labels[w1.routes.target-1].cost = 1
	w1.routes.current = 1 // cost 1 -> candidate cost 2 > target cost 1
	hit, err := w1.RelaxPage(page, false)
	if err != nil || hit {
		t.Fatalf("expected early prune, got hit=%v err=%v", hit, err)
	}
}

func TestGraphWalkZeroAllocs(t *testing.T) {
	ctx := context.Background()
	w := Frontier{Limit: 1 << 20}
	// Warm Frontier sparse (<=64) and overflow (>64).
	for range 4 {
		w.Reset()
		for i := range uint32(128) {
			if err := w.Enqueue(i); err != nil {
				t.Fatal(err)
			}
		}
	}
	if a := testing.AllocsPerRun(50, func() {
		w.Reset()
		for i := range uint32(16) {
			_ = w.Enqueue(i)
		}
	}); a != 0 {
		t.Fatalf("Frontier sparse Reset+Enqueue: got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		w.Reset()
		for i := range uint32(128) {
			_ = w.Enqueue(i)
		}
	}); a != 0 {
		t.Fatalf("Frontier overflow Reset+Enqueue: got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		w.Reset()
	}); a != 0 {
		t.Fatalf("Frontier empty Reset: got %.2f allocs/run, want 0", a)
	}

	ids := make([]byte, 256*4)
	for i := range uint32(256) {
		binary.LittleEndian.PutUint32(ids[i*4:], i+1)
	}
	for _, n := range []int{4, 16, 64, 256} {
		sub := ids[:n*4]
		if a := testing.AllocsPerRun(50, func() {
			_ = Contains(sub, 0xffffffff)
		}); a != 0 {
			t.Fatalf("Contains(%d): got %.2f allocs/run, want 0", n, a)
		}
	}

	wpage := make([]byte, 64*12)
	for i := range 64 {
		binary.LittleEndian.PutUint64(wpage[i/8*96+i%8*8:], 50)
	}
	if a := testing.AllocsPerRun(50, func() {
		_ = skipWeights(wpage, 10, 96)
	}); a != 0 {
		t.Fatalf("skipWeights: got %.2f allocs/run, want 0", a)
	}

	// Warm unit & weighted Search and RelaxPage.
	s := routeSource{edges: make([][]testEdge, 128)}
	s.work.Limit = 1 << 20
	for i := range 127 {
		s.edges[i] = []testEdge{{uint32(i + 1), uint64(i%5 + 1)}}
		if i+2 < 128 {
			s.edges[i] = append(s.edges[i], testEdge{uint32(i + 2), 9})
		}
	}
	qUnit := Route{Src: 0, Dst: 64}
	qW := Route{Src: 0, Dst: 64, Weight: "w"}
	for range 4 {
		s.work.Finish()
		if _, _, ok, err := s.work.Search(ctx, &s, qUnit); err != nil || !ok {
			t.Fatal(ok, err)
		}
		s.work.Finish()
		if _, _, ok, err := s.work.Search(ctx, &s, qW); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	if a := testing.AllocsPerRun(50, func() {
		s.work.Finish()
		_, _, _, _ = s.work.Search(ctx, &s, qUnit)
	}); a != 0 {
		t.Fatalf("Search unit: got %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		s.work.Finish()
		_, _, _, _ = s.work.Search(ctx, &s, qW)
	}); a != 0 {
		t.Fatalf("Search weighted: got %.2f allocs/run, want 0", a)
	}

	// Warm RelaxPage unit miss & hit.
	rw := Frontier{Limit: 1 << 20}
	rw.routes.last = Route{Src: 0, Dst: 9999}
	_ = rw.Relax(0, 0)
	_, _ = rw.RelaxPage(ids[:64*4], false)
	if a := testing.AllocsPerRun(50, func() {
		rw.routes.labels = rw.routes.labels[:0]
		rw.routes.heap = rw.routes.heap[:0]
		rw.routes.slotDirty.reset(rw.routes.slots)
		rw.routes.current = 0
		rw.routes.target = 0
		_ = rw.Relax(0, 0)
		_, _ = rw.RelaxPage(ids[:64*4], false)
	}); a != 0 {
		t.Fatalf("RelaxPage unit miss: got %.2f allocs/run, want 0", a)
	}
}

func FuzzGraphWalkSIMD(f *testing.F) {
	f.Add(make([]byte, 16), uint32(0), int64(0), uint8(0))
	f.Add(make([]byte, 96*3+5), uint32(42), int64(7), uint8(1))
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 0xff, 0xff, 0xff, 0xff}, uint32(0xffffffff), int64(math.MaxInt64), uint8(2))
	f.Fuzz(func(t *testing.T, data []byte, target uint32, bound int64, mode uint8) {
		if got, want := Contains(data, target), containsScalar(data, target); got != want {
			t.Fatalf("Contains mismatch len=%d target=%d got=%v want=%v", len(data), target, got, want)
		}
		if len(data) > 1 {
			if got, want := Contains(data[1:], target), containsScalar(data[1:], target); got != want {
				t.Fatalf("Contains unaligned mismatch len=%d target=%d got=%v want=%v", len(data)-1, target, got, want)
			}
		}
		stride := 96
		if mode&1 != 0 {
			stride = 160
		}
		if mode&2 != 0 {
			bound = math.MinInt64
		}
		if got, want := skipWeights(data, bound, stride), skipWeightsScalar(data, bound, stride); got != want {
			t.Fatalf("skipWeights mismatch len=%d stride=%d bound=%d got=%d want=%d", len(data), stride, bound, got, want)
		}
	})
}

func BenchmarkGraphResetSparse(b *testing.B) {
	for _, tc := range []struct {
		name   string
		touch  int
		legacy bool
	}{
		{"dirty/0", 0, false},
		{"dirty/8", 8, false},
		{"dirty/64", 64, false},
		{"legacyClear/8", 8, true},
		{"legacyClear/64", 64, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			w := Frontier{Limit: 1 << 20}
			// Grow seen table to 65,536 uint32s (256 KB).
			for i := range uint32(20000) {
				if err := w.Enqueue(i); err != nil {
					b.Fatal(err)
				}
			}
			w.Reset()
			b.ReportAllocs()
			for b.Loop() {
				if tc.legacy {
					w.Queue = w.Queue[:0]
					clear(w.seen)
					w.seenDirty.n = 0
				} else {
					w.Reset()
				}
				for i := range uint32(tc.touch) {
					_ = w.Enqueue(i * 65537)
				}
			}
		})
	}
}

func BenchmarkRouteUnitPageMiss(b *testing.B) {
	page := make([]byte, 64*4)
	for i := range uint32(64) {
		binary.LittleEndian.PutUint32(page[i*4:], i+1)
	}
	w := Frontier{Limit: 1 << 20}
	w.routes.last = Route{Src: 0, Dst: 99999}
	if err := w.Relax(0, 0); err != nil {
		b.Fatal(err)
	}
	if _, err := w.RelaxPage(page, false); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		w.routes.labels = w.routes.labels[:0]
		w.routes.heap = w.routes.heap[:0]
		w.routes.slotDirty.reset(w.routes.slots)
		w.routes.current = 0
		w.routes.target = 0
		if err := w.Relax(0, 0); err != nil {
			b.Fatal(err)
		}
		if _, err := w.RelaxPage(page, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRouteSearchSparse(b *testing.B) {
	s := routeSource{edges: make([][]testEdge, 128)}
	s.work.Limit = 1 << 20
	for i := range 127 {
		s.edges[i] = []testEdge{{uint32(i + 1), uint64(i%5 + 1)}}
		if i+2 < 128 {
			s.edges[i] = append(s.edges[i], testEdge{uint32(i + 2), 9})
		}
	}
	ctx := b.Context()
	for _, tc := range []struct {
		name string
		q    Route
	}{
		{"unit_64", Route{Src: 0, Dst: 64}},
		{"weighted_64", Route{Src: 0, Dst: 64, Weight: "w"}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s.work.Finish()
				if _, _, ok, err := s.work.Search(ctx, &s, tc.q); err != nil || !ok {
					b.Fatal(ok, err)
				}
			}
		})
	}
}
