package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"unsafe"
)

func vli1TypeHasPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map, reflect.Slice,
		reflect.String, reflect.Interface, reflect.Func, reflect.Chan:
		return true
	case reflect.Array:
		return vli1TypeHasPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if vli1TypeHasPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestVLI1ModelPointerFreeAndSize(t *testing.T) {
	if got := unsafe.Sizeof(vli1Model{}); got != 24 {
		t.Fatalf("sizeof(vli1Model) = %d, want 24", got)
	}
	if vli1TypeHasPointer(reflect.TypeOf(vli1Model{})) {
		t.Fatal("vli1Model contains a Go pointer")
	}
}

func buildTestRouterFromFences(t testing.TB, fences [][]byte) *ResidentPrimaryRouter {
	t.Helper()
	entries := make([]residentRouteEntry, len(fences))
	for i, fence := range fences {
		tabletID := uint32(i / (TabletLocalIdentityLocalCount - 4))
		localID := uint32(i % (TabletLocalIdentityLocalCount - 4))
		bucketU, ok := MakeTabletLocalIdentityBucket(tabletID, localID)
		if !ok {
			t.Fatalf("bucket %d", i)
		}
		bucket := BucketID(bucketU)
		id, _ := CommonPrimaryLeafLogicalID(bucket)
		entries[i] = newResidentRouteEntry(
			fence,
			PageRef{Offset: uint64(i+1) * 4096, LogicalID: id, Generation: 1, Length: 4096, Kind: PagePrimaryLeaf},
			bucket,
		)
	}
	tree := buildResidentRouteTree(entries)
	buckets := tree.denseBuckets()
	if buckets == nil {
		var err error
		buckets, err = residentBucketBuild(entries)
		if err != nil {
			t.Fatal(err)
		}
	}
	r := &ResidentPrimaryRouter{
		storeID:   [16]byte{0x56, 0x4c, 0x49, 0x31},
		tree:      tree,
		treeBytes: tree.bytes,
		buckets:   buckets,
	}
	r.generation.Store(1)
	r.refreshTreeFloor()
	return r
}

func vli1RefFloor(fences [][]byte, key []byte) int {
	want := sort.Search(len(fences), func(i int) bool { return bytes.Compare(fences[i], key) > 0 }) - 1
	if want < 0 {
		return 0
	}
	return want
}

func makeDistFences(dist string, count int) ([][]byte, int) {
	fences := make([][]byte, count)
	fences[0] = nil
	rng := rand.New(rand.NewSource(0x51a7))
	activeExpect := 0
	switch dist {
	case "seq_u64":
		for i := 1; i < count; i++ {
			b := make([]byte, 8)
			binary.BigEndian.PutUint64(b, uint64(i))
			fences[i] = b
		}
		activeExpect = 1
	case "timestamps":
		const base = uint64(1_700_000_000_000_000_000)
		for i := 1; i < count; i++ {
			b := make([]byte, 8)
			binary.BigEndian.PutUint64(b, base+uint64(i)*1_000_000)
			fences[i] = b
		}
		activeExpect = 1
	case "jittered_ts":
		const base = uint64(1_700_000_000_000_000_000)
		for i := 1; i < count; i++ {
			b := make([]byte, 8)
			jitter := uint64(rng.Intn(500_000))
			binary.BigEndian.PutUint64(b, base+uint64(i)*1_000_000+jitter)
			fences[i] = b
		}
		activeExpect = 1
	case "random_u64":
		vals := make([]uint64, count-1)
		for i := range vals {
			vals[i] = rng.Uint64()
		}
		sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
		for i, v := range vals {
			b := make([]byte, 8)
			binary.BigEndian.PutUint64(b, v)
			fences[i+1] = b
		}
		activeExpect = -1 // depends on sample variance
	case "uuid_prefix":
		prefix := []byte("tenant-0042/org-99/resource/")
		vals := make([]uint64, count-1)
		for i := range vals {
			vals[i] = uint64(i+1) * 100
		}
		for i, v := range vals {
			b := make([]byte, len(prefix)+8)
			copy(b, prefix)
			binary.BigEndian.PutUint64(b[len(prefix):], v)
			fences[i+1] = b
		}
		activeExpect = 1
	case "zipfian":
		zipf := rand.NewZipf(rng, 1.35, 1.0, uint64(1<<40))
		vals := make([]uint64, count-1)
		for i := range vals {
			vals[i] = zipf.Uint64()
		}
		sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
		for i, v := range vals {
			b := make([]byte, 8)
			binary.BigEndian.PutUint64(b, v)
			fences[i+1] = b
		}
		activeExpect = -1 // expected to fail closed to binary search
	case "dup_prefix_ties":
		prefix := []byte("aaaaaaaabbbbbbbb")
		for i := 1; i < count; i++ {
			b := make([]byte, len(prefix)+4)
			copy(b, prefix)
			binary.BigEndian.PutUint32(b[len(prefix):], uint32(i))
			fences[i] = b
		}
		activeExpect = 1
	case "long_ties_same_window":
		// First 8 bytes after shared prefix are identical across > vli1MaxError entries.
		prefix := []byte("same8byt")
		for i := 1; i < count; i++ {
			b := make([]byte, len(prefix)+12)
			copy(b, prefix)
			binary.BigEndian.PutUint32(b[len(prefix)+8:], uint32(i))
			fences[i] = b
		}
		activeExpect = -1
	case "ascii_decimal":
		for i := 1; i < count; i++ {
			fences[i] = fmt.Appendf(nil, "f%06d", i)
		}
		activeExpect = 1
	case "prefix_doc_8digit":
		for i := 1; i < count; i++ {
			fences[i] = fmt.Appendf(nil, "doc:%08d", i)
		}
		activeExpect = 1
	case "pure_digits":
		for i := 1; i < count; i++ {
			fences[i] = fmt.Appendf(nil, "%06d", i)
		}
		activeExpect = 1
	}
	return fences, activeExpect
}

func TestVLI1RouterParityAcrossDistributionsAndSizes(t *testing.T) {
	dists := []string{
		"seq_u64", "timestamps", "jittered_ts", "random_u64",
		"uuid_prefix", "zipfian", "dup_prefix_ties", "long_ties_same_window",
		"ascii_decimal", "prefix_doc_8digit", "pure_digits",
	}
	sizes := []int{1, 2, 16, 17, 100, 128, 129, 1024, 8320}
	for _, dist := range dists {
		for _, count := range sizes {
			t.Run(fmt.Sprintf("%s/n=%d", dist, count), func(t *testing.T) {
				fences, expectActive := makeDistFences(dist, count)
				router := buildTestRouterFromFences(t, fences)
				if expectActive == 1 && count >= vli1MinKeys+1 {
					// Root (or single leaf) must activate VLI1 on linear distributions.
					n := router.tree
					for len(n.children) != 0 {
						n = &n.children[0]
					}
					if n.vli1.active != 1 {
						t.Fatalf("expected VLI1 active on %s n=%d leaf (len=%d)", dist, count, len(n.leaves))
					}
				}
				// Verify exact floor routing on empty, min, max, every boundary, and between keys.
				check := func(probe []byte) {
					want := vli1RefFloor(fences, probe)
					route, ok := router.Route(probe)
					if !ok || route.Rank() != want {
						t.Fatalf("probe=%x got rank=%d ok=%v, want rank=%d", probe, route.Rank(), ok, want)
					}
				}
				check(nil)
				check([]byte{0})
				check([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
				step := max(1, count/128)
				for i := 0; i < count; i += step {
					f := fences[i]
					check(f)
					if len(f) > 0 {
						// One byte shorter prefix, +0x00 suffix, and +0xff suffix.
						check(f[:len(f)-1])
						ext0 := append(append([]byte(nil), f...), 0x00)
						extF := append(append([]byte(nil), f...), 0xff)
						check(ext0)
						check(extF)
						if f[len(f)-1] > 0 {
							prev := append([]byte(nil), f...)
							prev[len(prev)-1]--
							check(prev)
						}
					}
				}
			})
		}
	}
}

func TestVLI1RouterZeroAllocsWarm(t *testing.T) {
	for _, dist := range []string{"seq_u64", "jittered_ts", "uuid_prefix", "zipfian", "ascii_decimal", "prefix_doc_8digit", "pure_digits"} {
		fences, _ := makeDistFences(dist, 16384)
		router := buildTestRouterFromFences(t, fences)
		probe := fences[8191]
		if _, ok := router.Route(probe); !ok {
			t.Fatalf("%s: route missed", dist)
		}
		allocs := testing.AllocsPerRun(100, func() {
			if _, ok := router.Route(probe); !ok {
				panic("route missed")
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: warm Route allocated %.2f times, want 0", dist, allocs)
		}
	}
}

func TestVLI1ExactModelEdgeCases(t *testing.T) {
	// Test maxErr == 0 sequential uint64 including underflow/overflow extremes.
	keys := make([]uint64, 128)
	keys[0] = 0
	for i := 1; i < 128; i++ {
		keys[i] = uint64(i) * 10
	}
	var m vli1Model
	m.build(keys, 1)
	if m.active != 1 || m.maxErr != 0 {
		t.Fatalf("expected active maxErr=0, got %+v", m)
	}
	for _, probe := range []uint64{0, 1, 9, 10, 11, 15, 19, 20, 1269, 1270, 1271, math.MaxUint64} {
		want := vli1UpperBoundScalar(keys, 0, len(keys)-1, probe) - 1
		if want < 0 {
			want = 0
		}
		got, tie := vli1SearchFloor(keys, &m, probe)
		if got != want || tie != (keys[want] == probe) {
			t.Fatalf("probe=%d got=(%d,%v) want=(%d,%v)", probe, got, tie, want, keys[want] == probe)
		}
	}

	// Test full 64-bit span (0 to math.MaxUint64) without overflow.
	wide := make([]uint64, 64)
	step := uint64(math.MaxUint64) / 63
	for i := range 64 {
		wide[i] = uint64(i) * step
	}
	var mw vli1Model
	mw.build(wide, 0)
	if mw.active != 1 {
		t.Fatalf("expected active model on full 64-bit span, got %+v", mw)
	}
	for i := range 64 {
		for _, off := range []uint64{0, 1, step / 2} {
			probe := wide[i] + off
			if probe < wide[i] {
				continue
			}
			want := vli1UpperBoundScalar(wide, 0, len(wide)-1, probe) - 1
			got, tie := vli1SearchFloor(wide, &mw, probe)
			if got != want || tie != (wide[want] == probe) {
				t.Fatalf("wide i=%d off=%d probe=%d got=(%d,%v) want=(%d,%v)", i, off, probe, got, tie, want, wide[want] == probe)
			}
		}
	}

	// Test unsorted input fails closed cleanly.
	bad := []uint64{0, 10, 20, 15, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120, 130, 140, 150}
	var mb vli1Model
	mb.build(bad, 1)
	if mb.active != 0 {
		t.Fatalf("unsorted keys unexpectedly activated VLI1: %+v", mb)
	}
}

func TestVLI1RouterRace(t *testing.T) {
	fences, _ := makeDistFences("seq_u64", 4096)
	router := buildTestRouterFromFences(t, fences)
	errs := make(chan error, 8)
	for g := range 8 {
		go func(id int) {
			for i := range 2000 {
				idx := (id*409 + i*7) % len(fences)
				r, ok := router.Route(fences[idx])
				if !ok || r.Rank() != idx {
					errs <- fmt.Errorf("g=%d i=%d got=(%d,%v) want=%d", id, i, r.Rank(), ok, idx)
					return
				}
			}
			errs <- nil
		}(g)
	}
	for range 8 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func FuzzVLI1SearchFloor(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18}, uint64(42))
	f.Add([]byte{0, 0, 1, 1, 2, 2, 5, 9, 10, 10, 11, 20, 30, 40, 50, 60, 70, 80}, uint64(10))
	f.Fuzz(func(t *testing.T, data []byte, probe uint64) {
		if len(data) < 2 || len(data) > 128 {
			return
		}
		keys := make([]uint64, len(data))
		var cur uint64
		for i, b := range data {
			cur += uint64(b)
			keys[i] = cur
		}
		// Keep optional empty sentinel at index 0 half the time.
		start := 0
		if data[0]&1 != 0 {
			keys[0] = 0
			start = 1
		}
		var m vli1Model
		m.build(keys, start)
		got, tie := vli1SearchFloor(keys, &m, probe)
		want := vli1UpperBoundScalar(keys, 0, len(keys)-1, probe) - 1
		if want < 0 {
			want = 0
		}
		if got != want || tie != (keys[want] == probe) {
			t.Fatalf("start=%d m=%+v probe=%d got=(%d,%v) want=(%d,%v) keys=%v",
				start, m, probe, got, tie, want, keys[want] == probe, keys)
		}
	})
}

func (n *residentRouteNode) clearVLI1Recursive() {
	if n == nil {
		return
	}
	if n.vli1.mode == vli1ModeASCIIDecimal {
		skip := len(n.searchPrefix)
		if len(n.children) != 0 {
			for i := range n.children {
				f := n.children[i].first
				if len(f) >= skip {
					n.searchKeys[i] = packLexicalWindow(f[skip:])
				} else {
					n.searchKeys[i] = 0
				}
			}
		} else {
			for i := range n.leaves {
				f := n.leaves[i].fence
				if len(f) >= skip {
					n.searchKeys[i] = packLexicalWindow(f[skip:])
				} else {
					n.searchKeys[i] = 0
				}
			}
		}
	}
	n.vli1 = vli1Model{}
	for i := range n.children {
		n.children[i].clearVLI1Recursive()
	}
}

func TestVLI1ASCIIDecimalSWARAndEdges(t *testing.T) {
	// Validate lengths 1..19 including single SWAR (8), dual SWAR (16), and max (19).
	digits := []byte("1234567890123456789")
	var want uint64
	for n := 1; n <= 19; n++ {
		want = want*10 + uint64(digits[n-1]-'0')
		got, ok := parseASCIIDecimal(digits[:n])
		if !ok || got != want {
			t.Fatalf("len=%d got=(%d,%v) want=(%d,true)", n, got, ok, want)
		}
		// Flip every byte position to non-digits spanning boundary bytes.
		buf := append([]byte(nil), digits[:n]...)
		for pos := range n {
			orig := buf[pos]
			for _, bad := range []byte{0x00, '/', ':', '@', 'a', 0x7f, 0x80, 0xb0, 0xff} {
				buf[pos] = bad
				if _, ok := parseASCIIDecimal(buf); ok {
					t.Fatalf("len=%d pos=%d bad=0x%02x unexpectedly accepted", n, pos, bad)
				}
			}
			buf[pos] = orig
		}
	}
	if _, ok := parseASCIIDecimal(nil); ok {
		t.Fatal("empty slice unexpectedly accepted")
	}
	if _, ok := parseASCIIDecimal([]byte("12345678901234567890")); ok {
		t.Fatal("20-digit slice unexpectedly accepted")
	}

	// Verify consecutive ASCII-decimal leaves activate unit-slope (slope==0, maxErr==0)
	// across multi-level trees and exact routing on non-conforming probes.
	for _, tc := range []struct {
		name string
		gen  func(i int) []byte
	}{
		{"doc_8", func(i int) []byte { return fmt.Appendf(nil, "doc:%08d", i) }},
		{"user_5", func(i int) []byte { return fmt.Appendf(nil, "user:%05d", i) }},
		{"order_16", func(i int) []byte { return fmt.Appendf(nil, "order:%016d", i) }},
		{"max_19", func(i int) []byte { return fmt.Appendf(nil, "k:%019d", i) }},
		{"pure_6", func(i int) []byte { return fmt.Appendf(nil, "%06d", i) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const count = 4096
			fences := make([][]byte, count)
			fences[0] = nil
			for i := 1; i < count; i++ {
				fences[i] = tc.gen(i)
			}
			router := buildTestRouterFromFences(t, fences)
			n := router.tree
			for len(n.children) != 0 {
				if n.vli1.active != 1 || n.vli1.mode != vli1ModeASCIIDecimal {
					t.Fatalf("branch did not activate ASCII-decimal VLI1: %+v", n.vli1)
				}
				n = &n.children[0]
			}
			if n.vli1.active != 1 || n.vli1.mode != vli1ModeASCIIDecimal || n.vli1.maxErr != 0 || n.vli1.slope != 0 {
				t.Fatalf("leaf did not activate unit-slope ASCII-decimal VLI1: %+v", n.vli1)
			}
			probes := [][]byte{
				nil, []byte(""), []byte("0"), []byte("a"), []byte("z"),
				fences[1][:len(fences[1])-1],
				append(append([]byte(nil), fences[1]...), '0'),
				append(append([]byte(nil), fences[1]...), 'a'),
				append(append([]byte(nil), fences[512][:len(fences[512])-1]...), 'x'),
				append(append([]byte(nil), fences[512]...), 'z'),
				fences[1], fences[127], fences[128], fences[512], fences[count-1],
			}
			for _, p := range probes {
				want := vli1RefFloor(fences, p)
				route, ok := router.Route(p)
				if !ok || route.Rank() != want {
					t.Fatalf("probe=%q got rank=%d ok=%v want=%d", p, route.Rank(), ok, want)
				}
			}
		})
	}

	// Verify variable-length, non-digit, skewed, and >19-digit-span nodes fail closed cleanly.
	failClosedCases := []struct {
		name string
		gen  func(i int) []byte
	}{
		{"varlen", func(i int) []byte { return fmt.Appendf(nil, "doc:%d", i) }},
		{"nondigit_suffix", func(i int) []byte { return fmt.Appendf(nil, "doc:%06dx", i) }},
		{"20_digits_wide", func(i int) []byte { return fmt.Appendf(nil, "k:%d%019d", i%10, i) }},
		{"skewed", func(i int) []byte { return fmt.Appendf(nil, "f%08d", i*i*i) }},
	}
	for _, tc := range failClosedCases {
		t.Run("fail_closed/"+tc.name, func(t *testing.T) {
			const count = 128
			fences := make([][]byte, count)
			fences[0] = nil
			for i := 1; i < count; i++ {
				fences[i] = tc.gen(i)
			}
			sort.Slice(fences[1:], func(i, j int) bool { return bytes.Compare(fences[i+1], fences[j+1]) < 0 })
			router := buildTestRouterFromFences(t, fences)
			if router.tree.vli1.mode == vli1ModeASCIIDecimal {
				t.Fatalf("%s unexpectedly activated ASCII-decimal VLI1: %+v", tc.name, router.tree.vli1)
			}
			for i := 1; i < count; i++ {
				route, ok := router.Route(fences[i])
				if !ok || route.Rank() != i {
					t.Fatalf("%s i=%d got=(%d,%v) want=%d", tc.name, i, route.Rank(), ok, i)
				}
			}
		})
	}
}

func BenchmarkVLI1RouterLookup(b *testing.B) {
	for _, dist := range []string{"seq_u64", "jittered_ts", "random_u64", "zipfian", "ascii_decimal", "prefix_doc_8digit"} {
		for _, count := range []int{1024, 16384, 65536} {
			b.Run(fmt.Sprintf("%s/leaves=%d", dist, count), func(b *testing.B) {
				fences, _ := makeDistFences(dist, count)
				routerVLI := buildTestRouterFromFences(b, fences)
				routerBin := buildTestRouterFromFences(b, fences)
				routerBin.tree.clearVLI1Recursive()
				keys := make([][]byte, 1024)
				ranks := make([]int, 1024)
				rng := rand.New(rand.NewSource(42))
				for i := range keys {
					idx := rng.Intn(count)
					keys[i] = fences[idx]
					// Zipfian fences intentionally contain duplicate keys; floor
					// routing returns the highest matching rank.
					ranks[i] = vli1RefFloor(fences, fences[idx])
				}
				b.Run("bsearch", func(b *testing.B) {
					b.ReportAllocs()
					at := 0
					for b.Loop() {
						var found bool
						residentPrimaryRouterScalingRouteSink, found = routerBin.Route(keys[at&1023])
						if !found || residentPrimaryRouterScalingRouteSink.Rank() != ranks[at&1023] {
							b.Fatalf("bsearch mismatch at=%d got=%d want=%d", at, residentPrimaryRouterScalingRouteSink.Rank(), ranks[at&1023])
						}
						at++
					}
				})
				b.Run("vli1", func(b *testing.B) {
					b.ReportAllocs()
					at := 0
					for b.Loop() {
						var found bool
						residentPrimaryRouterScalingRouteSink, found = routerVLI.Route(keys[at&1023])
						if !found || residentPrimaryRouterScalingRouteSink.Rank() != ranks[at&1023] {
							b.Fatalf("vli1 mismatch at=%d got=%d want=%d", at, residentPrimaryRouterScalingRouteSink.Rank(), ranks[at&1023])
						}
						at++
					}
				})
			})
		}
	}
}
