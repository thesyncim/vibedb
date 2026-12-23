package index

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sort"
	"testing"
)

func TestARTMatchByte8AllBytes(t *testing.T) {
	var buf [8]byte
	for target := 0; target < 256; target++ {
		for lane := 0; lane < 8; lane++ {
			for i := range buf {
				buf[i] = byte((target + 1 + i*37) & 0xff)
			}
			buf[lane] = byte(target)
			word := uint64(buf[0]) | uint64(buf[1])<<8 | uint64(buf[2])<<16 | uint64(buf[3])<<24 |
				uint64(buf[4])<<32 | uint64(buf[5])<<40 | uint64(buf[6])<<48 | uint64(buf[7])<<56
			m := artMatchByte8(word, byte(target))
			want := uint64(0x80) << (lane * 8)
			if m != want {
				t.Fatalf("target=%#x lane=%d: mask=%#x want=%#x", target, lane, m, want)
			}
		}
	}
	// Verify high bytes (0x80..0xFF) never trigger false carry matches.
	word := uint64(0x81828384FFFEFD80)
	if m := artMatchByte8(word, 0x00); m != 0 {
		t.Fatalf("false match on 0x00: %#x", m)
	}
	if m := artMatchByte8(word, 0x7f); m != 0 {
		t.Fatalf("false match on 0x7f: %#x", m)
	}
}

func TestARTNodeTransitionsAndEdgeCases(t *testing.T) {
	art := NewART(0)

	// Empty key + prefix chains + binary 0x00 / 0xFF keys.
	special := []string{
		"",
		"\x00",
		"\x00\x00",
		"\x00\xff",
		"\xff",
		"\xff\xff",
		"a",
		"ab",
		"abc",
		"abcd",
		"abcdefghijklmno",
		"abcdefghijklmnop",
		"abcdefghijklmnopq",
		"abcdefghijklmnox",
	}
	ref := make(map[string]uint64, len(special))
	for i, k := range special {
		v := uint64(i + 1)
		if _, rep := art.Put([]byte(k), v); rep {
			t.Fatalf("unexpected replace for %q", k)
		}
		ref[k] = v
	}
	for k, want := range ref {
		got, ok := art.Get([]byte(k))
		if !ok || got != want {
			t.Fatalf("Get(%q) = (%d, %v), want (%d, true)", k, got, ok, want)
		}
	}

	// Drive full grow 4 -> 16 -> 48 -> 256 and shrink 256 -> 48 -> 16 -> 4.
	for i := 0; i < 256; i++ {
		k := []byte{'z', byte(i)}
		v := uint64(1000 + i)
		art.Put(k, v)
		ref[string(k)] = v
	}
	for i := 0; i < 256; i++ {
		k := []byte{'z', byte(i)}
		got, ok := art.Get(k)
		if !ok || got != uint64(1000+i) {
			t.Fatalf("Get(z,%d) = (%d, %v)", i, got, ok)
		}
	}
	for i := 0; i < 256; i++ {
		k := []byte{'z', byte(i)}
		val, del := art.Delete(k)
		if !del || val != uint64(1000+i) {
			t.Fatalf("Delete(z,%d) = (%d, %v)", i, val, del)
		}
		delete(ref, string(k))
	}
	for k, want := range ref {
		got, ok := art.Get([]byte(k))
		if !ok || got != want {
			t.Fatalf("post-shrink Get(%q) = (%d, %v), want (%d, true)", k, got, ok, want)
		}
	}
}

func TestARTDifferentialParity50K(t *testing.T) {
	rng := rand.New(rand.NewPCG(0xA4705FA4, 0x20261223))
	art := NewART(128)
	ref := make(map[string]uint64)

	prefixes := []string{
		"",
		"/",
		"/api/v1/tenants/",
		"/api/v1/tenants/00001/orders/",
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", // > artInlinePrefixCap
		"\x00\x00\x01",
		"\xff\xfe",
	}
	genKey := func() []byte {
		switch rng.IntN(6) {
		case 0:
			// Empty or very short binary key.
			n := rng.IntN(4)
			b := make([]byte, n)
			for i := range b {
				b[i] = byte(rng.IntN(256))
			}
			return b
		case 1:
			// Shared long prefix + short suffix (hits optimistic path compression + splits).
			p := prefixes[rng.IntN(len(prefixes))]
			sufLen := rng.IntN(8)
			b := make([]byte, len(p)+sufLen)
			copy(b, p)
			for i := 0; i < sufLen; i++ {
				b[len(p)+i] = byte(rng.IntN(256))
			}
			return b
		case 2:
			// Prefix-of-another-key stress.
			n := 1 + rng.IntN(16)
			return []byte("prefix-chain-0123456789"[:n])
		case 3:
			// Wide fanout byte under shared root (exercises Node4/16/48/256).
			return []byte{'m', byte(rng.IntN(256)), byte(rng.IntN(4))}
		default:
			// Variable binary key up to 128 bytes.
			n := 1 + rng.IntN(128)
			b := make([]byte, n)
			for i := range b {
				b[i] = byte(rng.IntN(256))
			}
			return b
		}
	}

	var keysBuf []string
	sortedRef := func() []string {
		keysBuf = keysBuf[:0]
		for k := range ref {
			keysBuf = append(keysBuf, k)
		}
		slices.Sort(keysBuf)
		return keysBuf
	}

	const ops = 50_000
	for step := 0; step < ops; step++ {
		r := rng.IntN(100)
		switch {
		case r < 42: // Put
			k := genKey()
			v := rng.Uint64()
			wantPrev, wantRep := ref[string(k)]
			gotPrev, gotRep := art.Put(k, v)
			ref[string(k)] = v
			if gotRep != wantRep || (wantRep && gotPrev != wantPrev) {
				t.Fatalf("step %d Put(%x): got (%d,%v) want (%d,%v)", step, k, gotPrev, gotRep, wantPrev, wantRep)
			}
		case r < 64: // Get
			k := genKey()
			wantVal, wantOK := ref[string(k)]
			gotVal, gotOK := art.Get(k)
			if gotOK != wantOK || (wantOK && gotVal != wantVal) {
				t.Fatalf("step %d Get(%x): got (%d,%v) want (%d,%v)", step, k, gotVal, gotOK, wantVal, wantOK)
			}
		case r < 82: // Delete
			var k []byte
			if len(ref) > 0 && rng.IntN(2) == 0 {
				for rk := range ref {
					k = []byte(rk)
					break
				}
			} else {
				k = genKey()
			}
			wantVal, wantOK := ref[string(k)]
			gotVal, gotOK := art.Delete(k)
			delete(ref, string(k))
			if gotOK != wantOK || (wantOK && gotVal != wantVal) {
				t.Fatalf("step %d Delete(%x): got (%d,%v) want (%d,%v)", step, k, gotVal, gotOK, wantVal, wantOK)
			}
		case r < 92: // SeekGE
			k := genKey()
			sk := sortedRef()
			idx := sort.Search(len(sk), func(i int) bool { return sk[i] >= string(k) })
			gk, gv, gok := art.SeekGE(k)
			if idx == len(sk) {
				if gok {
					t.Fatalf("step %d SeekGE(%x): got (%x,%d,true), want false", step, k, gk, gv)
				}
			} else if !gok || string(gk) != sk[idx] || gv != ref[sk[idx]] {
				t.Fatalf("step %d SeekGE(%x): got (%x,%d,%v), want (%x,%d,true)",
					step, k, gk, gv, gok, sk[idx], ref[sk[idx]])
			}
		default: // RangeScan
			lo := genKey()
			hi := genKey()
			if bytes.Compare(lo, hi) > 0 {
				lo, hi = hi, lo
			}
			if rng.IntN(5) == 0 {
				lo = nil
			}
			if rng.IntN(5) == 0 {
				hi = nil
			}
			sk := sortedRef()
			var want []string
			for _, k := range sk {
				if lo != nil && k < string(lo) {
					continue
				}
				if hi != nil && k > string(hi) {
					break
				}
				want = append(want, k)
			}
			gotIdx := 0
			art.RangeScan(lo, hi, func(k []byte, v uint64) bool {
				if gotIdx >= len(want) || string(k) != want[gotIdx] || v != ref[want[gotIdx]] {
					t.Fatalf("step %d RangeScan(%x,%x) mismatch at %d: got (%x,%d)", step, lo, hi, gotIdx, k, v)
				}
				gotIdx++
				return true
			})
			if gotIdx != len(want) {
				t.Fatalf("step %d RangeScan(%x,%x): got %d items, want %d", step, lo, hi, gotIdx, len(want))
			}
		}

		if art.Len() != len(ref) {
			t.Fatalf("step %d Len mismatch: art=%d ref=%d", step, art.Len(), len(ref))
		}
	}
}

func TestARTWarmZeroAllocs(t *testing.T) {
	art := NewART(256)
	keys := make([][]byte, 200)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("/api/v1/item/%06d", i))
		art.Put(keys[i], uint64(i))
	}

	var sink uint64
	if allocs := testing.AllocsPerRun(200, func() {
		v, ok := art.Get(keys[100])
		if ok {
			sink += v
		}
	}); allocs != 0 {
		t.Fatalf("Get warm allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		art.Put(keys[100], sink)
	}); allocs != 0 {
		t.Fatalf("Put (overwrite) warm allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_, v, ok := art.SeekGE([]byte("/api/v1/item/000099"))
		if ok {
			sink += v
		}
	}); allocs != 0 {
		t.Fatalf("SeekGE warm allocs = %.2f, want 0", allocs)
	}
	lo := []byte("/api/v1/item/000050")
	hi := []byte("/api/v1/item/000100")
	if allocs := testing.AllocsPerRun(200, func() {
		art.RangeScan(lo, hi, func(_ []byte, v uint64) bool {
			sink += v
			return true
		})
	}); allocs != 0 {
		t.Fatalf("RangeScan warm allocs = %.2f, want 0", allocs)
	}
	delKey := keys[150]
	if allocs := testing.AllocsPerRun(200, func() {
		art.Delete(delKey)
		art.Put(delKey, 150)
	}); allocs != 0 {
		t.Fatalf("Delete+Put warm allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		art.Reset()
	}); allocs != 0 {
		t.Fatalf("Reset warm allocs = %.2f, want 0", allocs)
	}
	if sink == 0 {
		t.Fatal("unexpected zero sink")
	}
}

func BenchmarkART100K(b *testing.B) {
	const N = 100_000
	keys := make([][]byte, N)
	strKeys := make([]string, N)
	for i := 0; i < N; i++ {
		s := fmt.Sprintf("/api/v1/tenants/%04d/orders/%08d", i%1000, i)
		strKeys[i] = s
		keys[i] = []byte(s)
	}
	sortedKeys := slices.Clone(strKeys)
	slices.Sort(sortedKeys)

	// Measure mallocs at 100k keys.
	var ms1, ms2 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms1)
	art := NewART(N)
	for i := 0; i < N; i++ {
		art.Put(keys[i], uint64(i))
	}
	runtime.ReadMemStats(&ms2)
	artMallocs := ms2.Mallocs - ms1.Mallocs
	artBytes := ms2.TotalAlloc - ms1.TotalAlloc

	runtime.GC()
	runtime.ReadMemStats(&ms1)
	gomap := make(map[string]uint64, N)
	for i := 0; i < N; i++ {
		gomap[string(keys[i])] = uint64(i)
	}
	runtime.ReadMemStats(&ms2)
	mapMallocs := ms2.Mallocs - ms1.Mallocs
	mapBytes := ms2.TotalAlloc - ms1.TotalAlloc
	b.Logf("Build 100k keys: ART=%d mallocs (%d B) | gomap=%d mallocs (%d B) [%.1fx fewer mallocs]",
		artMallocs, artBytes, mapMallocs, mapBytes, float64(mapMallocs)/float64(max(uint64(1), artMallocs)))

	const Q = 4096
	probes := make([][]byte, Q)
	rng := rand.New(rand.NewPCG(42, 99))
	for i := 0; i < Q; i++ {
		probes[i] = keys[rng.IntN(N)]
	}
	lo := []byte(sortedKeys[50_000])
	hi := []byte(sortedKeys[50_255])

	b.Run("Get/art", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, _ := art.Get(probes[i&(Q-1)])
			sink += v
		}
		artBenchSink = sink
	})
	b.Run("Get/gomap", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sink += gomap[string(probes[i&(Q-1)])]
		}
		artBenchSink = sink
	})
	b.Run("Get/sort.Search", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			q := string(probes[i&(Q-1)])
			idx := sort.SearchStrings(sortedKeys, q)
			if idx < len(sortedKeys) && sortedKeys[idx] == q {
				sink += uint64(idx)
			}
		}
		artBenchSink = sink
	})
	b.Run("Range256/art", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			art.RangeScan(lo, hi, func(_ []byte, v uint64) bool {
				sink += v
				return true
			})
		}
		artBenchSink = sink
	})
	b.Run("Range256/sort.Search", func(b *testing.B) {
		var sink uint64
		loS, hiS := string(lo), string(hi)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx := sort.SearchStrings(sortedKeys, loS)
			for j := idx; j < len(sortedKeys) && sortedKeys[j] <= hiS; j++ {
				sink += uint64(j)
			}
		}
		artBenchSink = sink
	})
}

var artBenchSink uint64
