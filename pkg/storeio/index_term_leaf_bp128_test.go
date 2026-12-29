package storeio

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"reflect"
	"testing"
)

func TestIndexTermLeafBP128PackUnpackAllWidths(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	var dst [2048]byte
	var got [300]uint32
	for bw := uint8(0); bw <= 32; bw++ {
		var maxVal uint64
		if bw > 0 {
			maxVal = (uint64(1) << bw) - 1
		}
		for _, n := range []int{0, 1, 2, 7, 8, 15, 16, 17, 31, 32, 63, 64, 127, 128, 129, 257} {
			vals := make([]uint32, n)
			for i := range vals {
				if bw == 0 {
					vals[i] = 0
				} else if bw == 32 {
					vals[i] = rng.Uint32()
				} else {
					vals[i] = uint32(rng.Int63n(int64(maxVal + 1)))
				}
			}
			// Always exercise the maximum representable value when n > 0.
			if n > 0 && bw > 0 {
				vals[n-1] = uint32(maxVal)
			}
			packedLen := bp128PackedBytes(n, bw)
			written := bp128Pack(dst[:packedLen], vals, bw)
			if written != packedLen {
				t.Fatalf("bw=%d n=%d wrote %d, want %d", bw, n, written, packedLen)
			}
			if !bp128ValidatePadding(dst[:packedLen], n, bw) {
				t.Fatalf("bw=%d n=%d failed canonical padding check", bw, n)
			}
			// Full unpack.
			bp128UnpackSlice(dst[:packedLen], got[:n], 0, n, bw)
			for i := range n {
				if got[i] != vals[i] {
					t.Fatalf("bw=%d n=%d full[%d]=%d want %d", bw, n, i, got[i], vals[i])
				}
			}
			// Sub-slice unpack at several offsets including odd starts.
			for _, start := range []int{0, 1, 3, 7, 16, n / 2} {
				if start >= n {
					continue
				}
				cnt := min(n-start, 19)
				bp128UnpackSlice(dst[:packedLen], got[:cnt], start, cnt, bw)
				for i := range cnt {
					if got[i] != vals[start+i] {
						t.Fatalf("bw=%d n=%d sub[%d+%d]=%d want %d", bw, n, start, i, got[i], vals[start+i])
					}
				}
			}
		}
	}
}

func makeBP128TestFixture(t testing.TB, count int, gapFn func(i int) uint32, mode string) indexTermLeafFixture {
	t.Helper()
	fixture := indexTermLeafFixture{
		terms:    make([]IndexTermLeafTerm, 1),
		live:     make(map[uint32]*[TermPostingTileChunks]uint64, count),
		expected: make(map[string]map[uint32][TermPostingTileChunks]uint64, 1),
	}
	key := mustIndexTermLeafKey(t, "bp128/postings/"+mode)
	fixture.terms[0].Key = key
	fixture.terms[0].Postings = make([]IndexTermLeafPosting, count)
	expected := make(map[uint32][TermPostingTileChunks]uint64, count)
	tileID := uint32(17)
	for i := range count {
		if i > 0 {
			tileID += 1 + gapFn(i)
		}
		var posting, live [TermPostingTileChunks]uint64
		switch mode {
		case "direct1_same_row":
			row := 42
			posting[row>>6] = uint64(1) << uint(row&63)
			live[row>>6] = ^uint64(0)
		case "direct1_narrow_rows":
			row := 100 + (i % 16)
			posting[row>>6] = uint64(1) << uint(row&63)
			live[row>>6] = ^uint64(0)
		case "direct1_byte_rows":
			row := (i * 7) % 256
			posting[row>>6] = uint64(1) << uint(row&63)
			live[row>>6] = ^uint64(0)
		case "direct1_wide_rows":
			row := (i * 37) % TermPostingTileRows
			posting[row>>6] = uint64(1) << uint(row&63)
			live[row>>6] = ^uint64(0)
		case "directn1_same_mask":
			posting[2] = 0x0f0f0f0f
			live[2] = ^uint64(0)
		case "directn1_same_chunk":
			posting[3] = uint64(0x1111)<<uint(i%16) | 0x3
			live[3] = ^uint64(0)
		case "directn1_multi_chunk":
			ch := i % 8
			posting[ch] = uint64(0x55)<<uint(i%16) | 0x11
			live[ch] = ^uint64(0)
		default:
			t.Fatalf("unknown mode %q", mode)
		}
		input := buildIndexTermLeafPosting(t, tileID, &posting, &live)
		fixture.terms[0].Postings[i] = input
		fixture.live[tileID] = input.Live
		expected[tileID] = posting
	}
	fixture.expected[string(key.Canonical)] = expected
	return fixture
}

func TestIndexTermLeafBP128RoundTripParityAndZeroAllocs(t *testing.T) {
	assertPointerFree(t, reflect.TypeFor[bp128IterCursor]())
	modes := []string{
		"direct1_same_row",
		"direct1_narrow_rows",
		"direct1_byte_rows",
		"direct1_wide_rows",
		"directn1_same_mask",
		"directn1_same_chunk",
		"directn1_multi_chunk",
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			fixture := makeBP128TestFixture(t, 257, func(i int) uint32 {
				return uint32(1 + (i % 7))
			}, mode)
			encoded, err := AppendIndexTermLeaf(nil, indexTermLeafTestStoreID(), fixture.terms)
			if err != nil {
				t.Fatalf("AppendIndexTermLeaf: %v", err)
			}
			view, err := OpenIndexTermLeaf(encoded, indexTermLeafTestStoreID(), fixture.lookup)
			if err != nil {
				t.Fatalf("OpenIndexTermLeaf: %v", err)
			}
			key := fixture.terms[0].Key
			match, ok := view.LookupRecord(key)
			if !ok {
				t.Fatalf("LookupRecord missed")
			}
			assertIndexTermLeafMatch(t, key.Canonical, match, fixture.expected[string(key.Canonical)])

			block, directOK := view.LookupDirectBlock(key)
			if !directOK || !isIndexTermLeafBP128Block(block.kind) {
				t.Fatalf("expected BP128 block for %s, got ok=%t kind=%d", mode, directOK, block.kind)
			}

			// Verify ForEachBP128 matches exact expected postings.
			var tileBuf, rowBuf [128]uint32
			seen := 0
			var maskSum uint64
			if !block.ForEachBP128(&tileBuf, &rowBuf, func(tileID uint32, mask TermPostingMask) bool {
				wantTile, ok := fixture.expected[string(key.Canonical)][tileID]
				if !ok || wantTile[mask.Chunk] != mask.Bits {
					t.Fatalf("ForEachBP128 mismatch tile=%d ch=%d bits=%x", tileID, mask.Chunk, mask.Bits)
				}
				seen++
				maskSum += mask.Bits
				return true
			}) {
				t.Fatalf("ForEachBP128 returned false")
			}
			if seen != 257 || maskSum == 0 {
				t.Fatalf("ForEachBP128 seen=%d", seen)
			}

			// Verify DirectBlock.Iterator matches and allocates zero.
			if allocs := testing.AllocsPerRun(100, func() {
				it := block.Iterator()
				cnt := 0
				for {
					_, _, more := it.Next()
					if !more {
						break
					}
					cnt++
				}
				if cnt != 257 {
					t.Fatalf("DirectBlock.Iterator count=%d want 257", cnt)
				}
			}); allocs != 0 {
				t.Fatalf("DirectBlock.Iterator allocs=%.2f want 0", allocs)
			}

			// Verify ForEachBP128 allocates zero.
			if allocs := testing.AllocsPerRun(100, func() {
				cnt := 0
				block.ForEachBP128(&tileBuf, &rowBuf, func(tileID uint32, mask TermPostingMask) bool {
					cnt++
					return true
				})
				if cnt != 257 {
					t.Fatalf("ForEachBP128 count=%d want 257", cnt)
				}
			}); allocs != 0 {
				t.Fatalf("ForEachBP128 allocs=%.2f want 0", allocs)
			}

			// Verify Match.MaskIterator allocates zero.
			if allocs := testing.AllocsPerRun(100, func() {
				it := match.MaskIterator()
				cnt := 0
				for {
					_, _, more := it.Next()
					if !more {
						break
					}
					cnt++
				}
				if cnt != 257 {
					t.Fatalf("MaskIterator count=%d want 257", cnt)
				}
			}); allocs != 0 {
				t.Fatalf("MaskIterator allocs=%.2f want 0", allocs)
			}
			t.Logf("%s: leaf=%d B (%.2f B/posting) kind=%d", mode, len(encoded), float64(len(encoded))/257.0, block.kind)
		})
	}
}

func TestIndexTermLeafBP128FailClosedCorruption(t *testing.T) {
	fixture := makeBP128TestFixture(t, 64, func(i int) uint32 {
		return uint32(1 + (i % 5))
	}, "direct1_narrow_rows")
	encoded, err := AppendIndexTermLeaf(nil, indexTermLeafTestStoreID(), fixture.terms)
	if err != nil {
		t.Fatal(err)
	}
	postingAt := int(binary.LittleEndian.Uint16(encoded[20:22]))
	if encoded[postingAt] != indexTermLeafDirect1BP128 {
		t.Fatalf("expected Direct1BP128, got kind=%d", encoded[postingAt])
	}
	reCRC := func(b []byte) []byte {
		out := append([]byte(nil), b...)
		binary.LittleEndian.PutUint32(out[28:32], indexTermLeafChecksum(out))
		return out
	}
	// 1. Corrupt tileBW to 0 (contiguous forbidden inside BP128).
	bad0 := append([]byte(nil), encoded...)
	bad0[postingAt+2] = 0
	if _, err := OpenIndexTermLeaf(reCRC(bad0), indexTermLeafTestStoreID(), fixture.lookup); err == nil {
		t.Fatal("accepted tileBW=0 BP128 block")
	}
	// 2. Corrupt rowBW to 13 (> 12).
	bad1 := append([]byte(nil), encoded...)
	bad1[postingAt+3] = 13
	if _, err := OpenIndexTermLeaf(reCRC(bad1), indexTermLeafTestStoreID(), fixture.lookup); err == nil {
		t.Fatal("accepted rowBW=13 BP128 block")
	}
	// 3. Flip a single payload byte without updating CRC.
	bad2 := append([]byte(nil), encoded...)
	bad2[postingAt+6] ^= 0x01
	if _, err := OpenIndexTermLeaf(bad2, indexTermLeafTestStoreID(), fixture.lookup); err == nil {
		t.Fatal("accepted CRC-corrupt BP128 leaf")
	}
	// 4. Truncated leaf.
	if _, err := OpenIndexTermLeaf(encoded[:len(encoded)-1], indexTermLeafTestStoreID(), fixture.lookup); err == nil {
		t.Fatal("accepted truncated BP128 leaf")
	}
}

func FuzzIndexTermLeafBP128(f *testing.F) {
	f1 := makeBP128TestFixture(f, 32, func(i int) uint32 { return uint32(1 + i%4) }, "direct1_narrow_rows")
	e1, err := AppendIndexTermLeaf(nil, indexTermLeafTestStoreID(), f1.terms)
	if err != nil {
		f.Fatal(err)
	}
	f2 := makeBP128TestFixture(f, 32, func(i int) uint32 { return uint32(1 + i%4) }, "directn1_same_chunk")
	e2, err := AppendIndexTermLeaf(nil, indexTermLeafTestStoreID(), f2.terms)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(e1)
	f.Add(e2)
	f.Fuzz(func(t *testing.T, data []byte) {
		view, err := OpenIndexTermLeaf(data, indexTermLeafTestStoreID(), f1.lookup)
		if err != nil {
			_, _ = OpenIndexTermLeaf(data, indexTermLeafTestStoreID(), f2.lookup)
			return
		}
		it := view.Ordered()
		var prev []byte
		for {
			key, match, ok := it.Next()
			if !ok {
				break
			}
			if !ValidIndexTermKey(key) || (prev != nil && bytes.Compare(prev, key) >= 0) || match.Len() == 0 {
				t.Fatalf("admitted invalid term %x", key)
			}
			prev = append(prev[:0], key...)
			mit := match.MaskIterator()
			cnt := 0
			for {
				_, _, ok := mit.Next()
				if !ok {
					break
				}
				cnt++
			}
			if cnt == 0 {
				t.Fatalf("empty admitted match")
			}
		}
	})
}

func BenchmarkIndexTermLeafBP128NonContiguous(b *testing.B) {
	for _, tc := range []struct {
		name string
		mode string
		gap  func(int) uint32
	}{
		{"Direct1_gap1to8_narrowRow", "direct1_narrow_rows", func(i int) uint32 { return uint32(1 + i%7) }},
		{"Direct1_gap1to8_sameRow", "direct1_same_row", func(i int) uint32 { return uint32(1 + i%7) }},
		{"Direct1_gap1to200_byteRow", "direct1_byte_rows", func(i int) uint32 { return uint32(1 + (i*17)%200) }},
		{"DirectN1_gap1to8_sameMask", "directn1_same_mask", func(i int) uint32 { return uint32(1 + i%7) }},
		{"DirectN1_gap1to8_sameChunk", "directn1_same_chunk", func(i int) uint32 { return uint32(1 + i%7) }},
	} {
		fixture := makeBP128TestFixture(b, 512, tc.gap, tc.mode)
		view := mustOpenIndexTermLeafBenchmark(b, fixture)
		key := fixture.terms[0].Key
		block, _ := view.LookupDirectBlock(key)

		b.Run("ForEach/"+tc.name, func(b *testing.B) {
			var tileBuf, rowBuf [128]uint32
			var sink uint64
			b.ReportMetric(float64(view.EncodedBytes()), "leaf-B")
			b.ReportMetric(float64(view.EncodedBytes())/512.0, "B/posting")
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				block.ForEachBP128(&tileBuf, &rowBuf, func(tileID uint32, mask TermPostingMask) bool {
					sink += uint64(tileID) + mask.Bits
					return true
				})
			}
			indexTermLeafBenchRows = sink
		})

		b.Run("MaskIter/"+tc.name, func(b *testing.B) {
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				match, ok := view.LookupRecord(key)
				if !ok {
					b.Fatal("miss")
				}
				it := match.MaskIterator()
				for {
					tile, mask, ok := it.Next()
					if !ok {
						break
					}
					sink += uint64(tile) + mask.Bits
				}
			}
			indexTermLeafBenchRows = sink
		})
	}
}

func TestIndexTermLeafBP128LargePackZeroAllocs(t *testing.T) {
	storeID := indexTermLeafTestStoreID()
	for _, tc := range []struct {
		name string
		kind byte
		mode string
	}{
		{"Direct1", indexTermLeafDirect1BP128, "direct1_narrow_rows"},
		{"DirectN1", indexTermLeafDirectN1BP128, "directn1_same_chunk"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := makeBP128TestFixture(t, 512, func(i int) uint32 { return uint32(1 + i%7) }, tc.mode)
			var b IndexTermLeafBuilder
			// Warm builder and pooled BP128 scratch.
			encoded, err := b.Append(nil, storeID, fixture.terms)
			if err != nil {
				t.Fatal(err)
			}
			view, err := OpenIndexTermLeaf(encoded, storeID, fixture.lookup)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := view.LookupDirectBlock(fixture.terms[0].Key); !ok {
				t.Fatal("missing direct block")
			}
			dst := make([]byte, 0, len(encoded)+256)
			allocs := testing.AllocsPerRun(20, func() {
				var err error
				dst, err = b.Append(dst[:0], storeID, fixture.terms)
				if err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s Append(n=512) allocs = %.2f, want 0", tc.name, allocs)
			}
			if !bytes.Equal(dst, encoded) {
				t.Fatalf("%s non-deterministic BP128 output", tc.name)
			}
		})
	}
}
