package storeio

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/thesyncim/vibecodec/vkl1"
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

func TestVKL1LeafModelPointerFree(t *testing.T) {
	if vli1TypeHasPointer(reflect.TypeOf(vkl1.LeafModel{})) {
		t.Fatal("vkl1.LeafModel contains a Go pointer")
	}
}

func makeVKL1Records(dist string, n int) []CommonPrimaryLeafRecord {
	recs := make([]CommonPrimaryLeafRecord, n)
	rng := rand.New(rand.NewSource(0x564b4c31))
	switch dist {
	case "seq_u64":
		for i := range n {
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(i)*2)
			recs[i] = CommonPrimaryLeafRecord{Key: k, Value: CommonPrimaryLeafValue{Inline: []byte(`{"v":1}`)}}
		}
	case "ascii_decimal":
		for i := range n {
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "doc:%08d", i*2),
				Value: CommonPrimaryLeafValue{Inline: []byte(`{"v":1}`)},
			}
		}
	case "ascii_decimal_jitter":
		cur := uint64(1000)
		for i := range n {
			cur += uint64(1 + rng.Intn(3))
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "doc:%08d", cur),
				Value: CommonPrimaryLeafValue{Inline: []byte(`{"v":1}`)},
			}
		}
	case "uuid_prefix":
		for i := range n {
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "tenant-0042/org-99/res/%08d", i*2),
				Value: CommonPrimaryLeafValue{Inline: []byte(`{"v":1}`)},
			}
		}
	case "front_mixed":
		// Wide alphabet + variable length selects compactStreamFront restart blocks.
		for i := range n {
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "org/%06d/item:%c%c%s", i*2, 'a'+byte(i%26), 'A'+byte((i/3)%26), "xyz_!@#"[0:1+(i%4)]),
				Value: CommonPrimaryLeafValue{Inline: []byte(`{"v":1}`)},
			}
		}
	case "front_varlen":
		for i := range n {
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "acct-%06d-p-%d", i*2, i%10),
				Value: CommonPrimaryLeafValue{Inline: []byte(`{"v":1}`)},
			}
		}
	case "skewed":
		vals := make([]uint64, n)
		var cur uint64
		for i := range n {
			step := uint64(1)
			if i > n*3/4 {
				step = uint64(1 << min(20, (i-n*3/4)/16+1))
			} else if rng.Intn(8) == 0 {
				step = 3
			}
			cur += step
			vals[i] = cur
		}
		sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
		for i, v := range vals {
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "s%010d", v),
				Value: CommonPrimaryLeafValue{Inline: []byte(`{"v":1}`)},
			}
		}
	}
	return recs
}

func TestVKL1ParityAcrossDistributionsAndSizes(t *testing.T) {
	dists := []string{"seq_u64", "ascii_decimal", "ascii_decimal_jitter", "uuid_prefix", "front_varlen", "front_mixed", "skewed"}
	sizes := []int{1, 64, 65, 512, 1024, 2048}
	for _, dist := range dists {
		for _, n := range sizes {
			t.Run(fmt.Sprintf("%s/n=%d", dist, n), func(t *testing.T) {
				recs := makeVKL1Records(dist, n)
				view := compactProjectionTestView(t, recs)
				var sc CompactPointScratch
				check := func(probe []byte) {
					wantR, wantOK := view.FindKey(probe)
					gotR, gotOK := view.FindKeyPointScratch(probe, &sc)
					if gotR != wantR || gotOK != wantOK {
						t.Fatalf("kind=%d width=%d dictCount=%d dictDir=%x dictData=%q probe=%q got=(%d,%v) want=(%d,%v) state=%d mode=%d", view.key.kind, view.key.width, view.key.dictCount, view.key.dictDir, view.key.dictData, probe, gotR, gotOK, wantR, wantOK, sc.vkl1.State, sc.vkl1.Mode)
					}
				}
				check(nil)
				check([]byte{0})
				check([]byte{0xff, 0xff, 0xff, 0xff})
				step := max(1, n/64)
				for i := 0; i < n; i += step {
					k := recs[i].Key
					check(k)
					if len(k) > 0 {
						check(k[:len(k)-1])
						ext := append(append([]byte(nil), k...), '0')
						check(ext)
						if k[len(k)-1] > 0 {
							prev := append([]byte(nil), k...)
							prev[len(prev)-1]--
							check(prev)
						}
						if k[len(k)-1] < 0xff {
							next := append([]byte(nil), k...)
							next[len(next)-1]++
							check(next)
						}
					}
				}
				// Verify exact last row and first row of every restart block.
				for i := 0; i < n; i += compactStreamRestart {
					check(recs[i].Key)
				}
				check(recs[n-1].Key)

				if n >= vkl1.MinBlocks*compactStreamRestart && (view.key.kind == compactStreamAlphabet || view.key.kind == compactStreamFront) && (dist == "ascii_decimal_jitter" || dist == "uuid_prefix" || dist == "front_mixed" || dist == "seq_u64") {
					// compactprimary.PointLookupScratch keeps its fitted vkl1.LeafModel
					// unexported, leaving CompactPointScratch.vkl1 zero after #2679.
					// Verify VKL1 activation directly against the stream's key bytes.
					var m vkl1.LeafModel
					data := view.key.data
					numBlocks := (n + compactStreamRestart - 1) / compactStreamRestart
					firstOff := binary.LittleEndian.Uint32(data[0:])
					lastOff := binary.LittleEndian.Uint32(data[(numBlocks-1)*4:])
					if view.key.kind == compactStreamFront {
						m.FitFront(data, n, numBlocks, firstOff, lastOff)
					} else {
						symWidth := int(view.key.width)
						symMask := uint64(1<<uint(symWidth)) - 1
						alphaLen := uint64(binary.LittleEndian.Uint16(view.key.dictDir[0:]))
						m.FitAlpha(data, len(data)*8, n, numBlocks, symWidth, symMask, alphaLen, firstOff, lastOff)
					}
					if m.State != vkl1.StateActive {
						t.Fatalf("expected VKL1 active for %s n=%d (kind=%d width=%d dictCount=%d dictDir=%x dictData=%q), got %+v", dist, n, view.key.kind, view.key.width, view.key.dictCount, view.key.dictDir, view.key.dictData, m)
					}
				}
			})
		}
	}

	// Verify stale/cross-leaf scratch reuse stays 100% exact.
	va := compactProjectionTestView(t, makeVKL1Records("ascii_decimal", 1024))
	vb := compactProjectionTestView(t, makeVKL1Records("skewed", 1024))
	var sc CompactPointScratch
	if r, ok := va.FindKeyPointScratch([]byte("doc:00001024"), &sc); !ok || r != 512 {
		t.Fatalf("leaf A mismatch: (%d,%v)", r, ok)
	}
	for i := 0; i < 1024; i += 17 {
		k := makeVKL1Records("skewed", 1024)[i].Key
		wr, wok := vb.FindKey(k)
		gr, gok := vb.FindKeyPointScratch(k, &sc)
		if gr != wr || gok != wok {
			t.Fatalf("cross-leaf stale mismatch i=%d: got=(%d,%v) want=(%d,%v)", i, gr, gok, wr, wok)
		}
	}
}

func TestVKL1ZeroAllocsWarm(t *testing.T) {
	for _, dist := range []string{"seq_u64", "ascii_decimal", "ascii_decimal_jitter", "uuid_prefix", "front_varlen", "front_mixed", "skewed"} {
		t.Run(dist, func(t *testing.T) {
			recs := makeVKL1Records(dist, 2048)
			view := compactProjectionTestView(t, recs)
			var sc CompactPointScratch
			probe := recs[1337].Key
			miss := append(append([]byte(nil), recs[1337].Key...), 'z')
			if r, ok := view.FindKeyPointScratch(probe, &sc); !ok || r != 1337 {
				t.Fatalf("warmup hit failed: (%d,%v)", r, ok)
			}
			if allocs := testing.AllocsPerRun(200, func() {
				r, ok := view.FindKeyPointScratch(probe, &sc)
				if !ok || r != 1337 {
					t.Fatalf("hit mismatch: (%d,%v)", r, ok)
				}
			}); allocs != 0 {
				t.Fatalf("%s hit allocs/run = %.2f, want 0", dist, allocs)
			}
			if allocs := testing.AllocsPerRun(200, func() {
				_, ok := view.FindKeyPointScratch(miss, &sc)
				if ok {
					t.Fatal("unexpected miss hit")
				}
			}); allocs != 0 {
				t.Fatalf("%s miss allocs/run = %.2f, want 0", dist, allocs)
			}
		})
	}
}

func FuzzVKL1LeafLocator(f *testing.F) {
	f.Add([]byte("doc:00001000"), uint16(512), uint8(1))
	f.Add([]byte("acct-000123-p-3"), uint16(512), uint8(3))
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 42}, uint16(600), uint8(0))
	// Prebuild 4 representative leaves once outside the fuzz loop for >100k execs/s.
	views := make([]CompactPrimaryStripeView, 4)
	recsByDist := make([][]CommonPrimaryLeafRecord, 4)
	names := []string{"seq_u64", "ascii_decimal_jitter", "uuid_prefix", "front_mixed"}
	for i, name := range names {
		recsByDist[i] = makeVKL1Records(name, 1024)
		views[i] = compactProjectionTestView(f, recsByDist[i])
	}
	f.Fuzz(func(t *testing.T, probe []byte, idx uint16, kind uint8) {
		vi := int(kind & 3)
		view := &views[vi]
		recs := recsByDist[vi]
		var sc CompactPointScratch
		// Warm up on a different row to exercise active VKL1 model + galloping.
		warmIdx := int(idx) % len(recs)
		view.FindKeyPointScratch(recs[warmIdx].Key, &sc)

		// Probe arbitrary fuzz bytes AND nearby real key mutations.
		wr, wok := view.FindKey(probe)
		gr, gok := view.FindKeyPointScratch(probe, &sc)
		if gr != wr || gok != wok {
			t.Fatalf("dist=%s probe=%x got=(%d,%v) want=(%d,%v) vkl1=%+v", names[vi], probe, gr, gok, wr, wok, sc.vkl1)
		}
		target := recs[int(idx)%len(recs)].Key
		wr, wok = view.FindKey(target)
		gr, gok = view.FindKeyPointScratch(target, &sc)
		if gr != wr || gok != wok {
			t.Fatalf("dist=%s hit=%x got=(%d,%v) want=(%d,%v)", names[vi], target, gr, gok, wr, wok)
		}
	})
}

var vkl1BenchSink int

func BenchmarkVKL1LeafLocator(b *testing.B) {
	for _, dist := range []string{"seq_u64", "ascii_decimal_jitter", "uuid_prefix", "front_mixed", "skewed"} {
		for _, n := range []int{512, 2048, 4096} {
			b.Run(fmt.Sprintf("%s/rows=%d", dist, n), func(b *testing.B) {
				recs := makeVKL1Records(dist, n)
				view := compactProjectionTestView(b, recs)
				rng := rand.New(rand.NewSource(42))
				probes := make([][]byte, 256)
				wantRanks := make([]int, 256)
				for i := range probes {
					idx := rng.Intn(n)
					probes[i] = recs[idx].Key
					wantRanks[i] = idx
				}
				// Warm binary-only scratch (vkl1 disabled) vs warm VKL1 scratch.
				var scBin, scVKL CompactPointScratch
				view.FindKeyPointScratch(probes[0], &scBin)
				scBin.vkl1.State = vkl1.StateDisabled
				view.FindKeyPointScratch(probes[0], &scVKL)

				b.Run("bsearch", func(b *testing.B) {
					b.ReportAllocs()
					at := 0
					for b.Loop() {
						r, ok := view.FindKeyPointScratch(probes[at&255], &scBin)
						if !ok || r != wantRanks[at&255] {
							b.Fatalf("bsearch mismatch: got=(%d,%v) want=%d", r, ok, wantRanks[at&255])
						}
						vkl1BenchSink += r
						at++
					}
				})
				b.Run("vkl1", func(b *testing.B) {
					b.ReportAllocs()
					at := 0
					for b.Loop() {
						r, ok := view.FindKeyPointScratch(probes[at&255], &scVKL)
						if !ok || r != wantRanks[at&255] {
							b.Fatalf("vkl1 mismatch: got=(%d,%v) want=%d", r, ok, wantRanks[at&255])
						}
						vkl1BenchSink += r
						at++
					}
				})
			})
		}
	}
}
