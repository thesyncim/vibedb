package index

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"sort"
	"testing"
)

const testLeafCount = 250_000 // 250k leaves * 4,096 rows/leaf = 1B logical rows

func genUniformFences(n int) []uint64 {
	keys := make([]uint64, n)
	for i := range n {
		keys[i] = uint64(i) * 4096
	}
	return keys
}

func genClusteredFences(n int) []uint64 {
	keys := make([]uint64, n)
	cur := uint64(1000)
	for i := range n {
		if i > 0 && i%25_000 == 0 {
			cur += 50_000_000 // large sparse cluster gap
		} else {
			cur += 4096
		}
		keys[i] = cur
	}
	return keys
}

func genTimestampBurstFences(n int) []uint64 {
	keys := make([]uint64, n)
	cur := uint64(1_700_000_000_000_000_000) // Unix ns
	x := uint64(0x9e3779b97f4a7c15)
	for i := range n {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		if (i/10_000)%3 == 0 {
			cur += 1_000 + (x & 31) // bursty hot minute
		} else {
			cur += 10_000 + (x & 63) // steady traffic
		}
		keys[i] = cur
	}
	return keys
}

func genZipfFences(n int) []uint64 {
	keys := make([]uint64, n)
	cur := uint64(0)
	for i := range n {
		// Smooth power-law gap curve mimicking skewed key density.
		t := float64(i) / float64(n)
		gap := uint64(100 + 20_000*math.Pow(t, 3))
		cur += gap
		keys[i] = cur
	}
	return keys
}

func refFindLeaf(keys []uint64, key uint64) int {
	if len(keys) == 0 || key < keys[0] {
		return -1
	}
	return sort.Search(len(keys), func(i int) bool { return keys[i] > key }) - 1
}

func TestLCI1ExactParityAndFootprint(t *testing.T) {
	dists := []struct {
		name string
		gen  func(int) []uint64
	}{
		{"uniform", genUniformFences},
		{"clustered", genClusteredFences},
		{"timestamp_burst", genTimestampBurstFences},
		{"zipf", genZipfFences},
	}
	for _, d := range dists {
		t.Run(d.name, func(t *testing.T) {
			keys := d.gen(testLeafCount)
			idx, err := BuildLearnedCDF(keys, 4)
			if err != nil {
				t.Fatal(err)
			}
			dirBytes := idx.IndexBytes()
			rawBytes := len(keys) * 8
			t.Logf("%s: segs=%d radix=%d dir=%d B (%.2f KiB vs %d KiB raw, %.1fx smaller)",
				d.name, idx.SegmentCount(), len(idx.radix), dirBytes, float64(dirBytes)/1024, rawBytes/1024, float64(rawBytes)/float64(dirBytes))
			if dirBytes >= 64*1024 {
				t.Fatalf("%s directory %d bytes >= 64 KiB target", d.name, dirBytes)
			}

			// Verify error bound across EVERY fence key and midpoint miss.
			for i := 0; i < len(keys); i++ {
				pred := idx.Predict(keys[i])
				diff := pred - i
				if diff < 0 {
					diff = -diff
				}
				if diff > idx.Epsilon() {
					t.Fatalf("error bound violated at i=%d key=%d pred=%d diff=%d eps=%d",
						i, keys[i], pred, diff, idx.Epsilon())
				}
				if got := idx.FindLeaf(keys[i], keys); got != i {
					t.Fatalf("exact hit i=%d got=%d", i, got)
				}
				if i+1 < len(keys) && keys[i+1]-keys[i] > 1 {
					mid := keys[i] + (keys[i+1]-keys[i])/2
					if got := idx.FindLeaf(mid, keys); got != i {
						t.Fatalf("mid miss i=%d key=%d got=%d", i, mid, got)
					}
				}
			}
			// Boundary checks: below min, max, above max.
			if keys[0] > 0 {
				if got := idx.FindLeaf(keys[0]-1, keys); got != -1 {
					t.Fatalf("below min got=%d, want -1", got)
				}
			}
			if got := idx.FindLeaf(keys[len(keys)-1]+1, keys); got != len(keys)-1 {
				t.Fatalf("above max got=%d, want %d", got, len(keys)-1)
			}
		})
	}
}

func TestLCI1SignedInt64AndExtremeKeys(t *testing.T) {
	signed := []int64{math.MinInt64, -1_000_000, -1, 0, 1, 1_000_000, math.MaxInt64}
	idx, err := BuildLearnedCDFInt64(signed, 4)
	if err != nil {
		t.Fatal(err)
	}
	orderFences := make([]uint64, len(signed))
	for i, k := range signed {
		orderFences[i] = Int64ToOrderKey(k)
	}
	for i, k := range signed {
		if got := idx.FindLeafInt64(k, orderFences); got != i {
			t.Fatalf("signed key %d: got=%d want=%d", k, got, i)
		}
	}
	if got := idx.FindLeafInt64(-500, orderFences); got != 1 {
		t.Fatalf("signed gap -500: got=%d want=1", got)
	}
}

func TestLCI1DynamicDeltaAndRebuild(t *testing.T) {
	keys := []uint64{100, 200, 300, 400, 500}
	idx, err := BuildLearnedCDF(keys, 4)
	if err != nil {
		t.Fatal(err)
	}
	// Split leaves inline using delta buffer.
	if err := idx.InsertFence(250, 10); err != nil {
		t.Fatal(err)
	}
	if err := idx.InsertFence(275, 11); err != nil {
		t.Fatal(err)
	}
	if err := idx.InsertFence(250, 12); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected ErrDuplicate, got %v", err)
	}
	lid, fromDelta, ok := idx.FindWithDelta(260, keys)
	if !ok || !fromDelta || lid != 10 {
		t.Fatalf("FindWithDelta(260) = (%d,%v,%v), want (10,true,true)", lid, fromDelta, ok)
	}
	lid, fromDelta, ok = idx.FindWithDelta(350, keys)
	if !ok || fromDelta || lid != 2 {
		t.Fatalf("FindWithDelta(350) = (%d,%v,%v), want (2,false,true)", lid, fromDelta, ok)
	}
	// Fill delta to 64 entries and verify ErrDeltaFull.
	for i := idx.DeltaLen(); i < lciMaxDelta; i++ {
		if err := idx.InsertFence(10_000+uint64(i)*10, uint32(100+i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.InsertFence(999_999, 999); !errors.Is(err, ErrDeltaFull) {
		t.Fatalf("expected ErrDeltaFull, got %v", err)
	}
	// Synchronous rebuild clears delta.
	if err := idx.Rebuild(append(keys, 600)); err != nil {
		t.Fatal(err)
	}
	if idx.DeltaLen() != 0 || idx.NumKeys() != 6 {
		t.Fatalf("unexpected post-rebuild state: delta=%d keys=%d", idx.DeltaLen(), idx.NumKeys())
	}
}

func TestLCI1SerializationFailClosed(t *testing.T) {
	keys := genTimestampBurstFences(10_000)
	idx, err := BuildLearnedCDF(keys, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.InsertFence(keys[5]+1, 7777); err != nil {
		t.Fatal(err)
	}
	raw := idx.MarshalInto(nil)
	got, err := OpenLCI1(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.IndexBytes() != idx.IndexBytes() || got.SegmentCount() != idx.SegmentCount() || got.DeltaLen() != 1 {
		t.Fatalf("round-trip metadata mismatch")
	}
	for i := 0; i < len(keys); i += 37 {
		if a, b := idx.FindLeaf(keys[i], keys), got.FindLeaf(keys[i], keys); a != b {
			t.Fatalf("round-trip mismatch at i=%d: %d vs %d", i, a, b)
		}
	}

	reCRC := func(b []byte) []byte {
		cp := append([]byte(nil), b...)
		binary.LittleEndian.PutUint32(cp[len(cp)-4:], crc32.Checksum(cp[:len(cp)-4], lciCRCTable))
		return cp
	}
	cases := []struct {
		name string
		cor  func([]byte) []byte
	}{
		{"bad_magic", func(b []byte) []byte { c := append([]byte(nil), b...); c[0] = 'X'; return c }},
		{"bad_version", func(b []byte) []byte { c := append([]byte(nil), b...); c[4] = 99; return reCRC(c) }},
		{"truncated", func(b []byte) []byte { return b[:len(b)-3] }},
		{"trailing", func(b []byte) []byte { return append(append([]byte(nil), b...), 0xFF) }},
		{"bitflip_crc", func(b []byte) []byte { c := append([]byte(nil), b...); c[lciHdrLen+2] ^= 1; return c }},
		{"bad_epsilon", func(b []byte) []byte { c := append([]byte(nil), b...); c[5] = 0; return reCRC(c) }},
		{"nan_slope", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint64(c[lciHdrLen+8:lciHdrLen+16], math.Float64bits(math.NaN()))
			return reCRC(c)
		}},
		{"neg_slope", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint64(c[lciHdrLen+8:lciHdrLen+16], math.Float64bits(-1.0))
			return reCRC(c)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := OpenLCI1(tc.cor(raw)); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: got %v, want ErrCorrupt", tc.name, err)
			}
		})
	}
}

func TestLCI1ZeroAllocWarm(t *testing.T) {
	keys := genZipfFences(testLeafCount)
	idx, err := BuildLearnedCDF(keys, 4)
	if err != nil {
		t.Fatal(err)
	}
	probe := keys[testLeafCount/2] + 5
	if a := testing.AllocsPerRun(500, func() {
		_ = idx.FindLeaf(probe, keys)
	}); a != 0 {
		t.Fatalf("FindLeaf allocs/run = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(500, func() {
		_ = idx.Predict(probe)
	}); a != 0 {
		t.Fatalf("Predict allocs/run = %.2f, want 0", a)
	}
}

func BenchmarkLCI1VsBinarySearch(b *testing.B) {
	dists := []struct {
		name string
		gen  func(int) []uint64
	}{
		{"uniform", genUniformFences},
		{"clustered", genClusteredFences},
		{"timestamp_burst", genTimestampBurstFences},
		{"zipf", genZipfFences},
	}
	const qCount = 4096 // power of two
	for _, d := range dists {
		keys := d.gen(testLeafCount)
		idx, err := BuildLearnedCDF(keys, 4)
		if err != nil {
			b.Fatal(err)
		}
		queries := make([]uint64, qCount)
		x := uint64(0x123456789abcdef)
		for i := range queries {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			queries[i] = keys[int(x%uint64(len(keys)))] + (x & 3)
		}
		mask := uint64(qCount - 1)
		b.Run(d.name+"/LCI1", func(b *testing.B) {
			b.ReportMetric(float64(idx.IndexBytes()), "idxB")
			b.ReportAllocs()
			var sink int
			for i := range b.N {
				sink += idx.FindLeaf(queries[uint64(i)&mask], keys)
			}
			_ = sink
		})
		b.Run(d.name+"/LCI1Predict", func(b *testing.B) {
			b.ReportMetric(float64(idx.IndexBytes()), "idxB")
			b.ReportAllocs()
			var sink int
			for i := range b.N {
				sink += idx.Predict(queries[uint64(i)&mask])
			}
			_ = sink
		})
		b.Run(d.name+"/BinSearch", func(b *testing.B) {
			b.ReportMetric(float64(len(keys)*8), "idxB")
			b.ReportAllocs()
			var sink int
			for i := range b.N {
				sink += refFindLeaf(keys, queries[uint64(i)&mask])
			}
			_ = sink
		})
		// Simple fanout-64 B-tree baseline over 250k fences.
		bt := buildSimpleBTree(keys, 64)
		b.Run(d.name+"/BTree64", func(b *testing.B) {
			b.ReportMetric(float64(bt.bytes()), "idxB")
			b.ReportAllocs()
			var sink int
			for i := range b.N {
				sink += bt.find(queries[uint64(i)&mask], keys)
			}
			_ = sink
		})
	}
}

type simpleBTree struct {
	levels [][]uint64
	fanout int
}

func buildSimpleBTree(leaves []uint64, fanout int) simpleBTree {
	var levels [][]uint64
	cur := leaves
	for len(cur) > fanout {
		nextLen := (len(cur) + fanout - 1) / fanout
		next := make([]uint64, nextLen)
		for i := range nextLen {
			next[i] = cur[i*fanout]
		}
		levels = append(levels, next)
		cur = next
	}
	return simpleBTree{levels: levels, fanout: fanout}
}

func (bt simpleBTree) bytes() int {
	n := 0
	for _, lv := range bt.levels {
		n += len(lv) * 8
	}
	return n
}

func (bt simpleBTree) find(key uint64, leaves []uint64) int {
	pos := 0
	for l := len(bt.levels) - 1; l >= 0; l-- {
		lv := bt.levels[l]
		lo := pos
		hi := min(len(lv)-1, pos+bt.fanout-1)
		if l == len(bt.levels)-1 {
			lo, hi = 0, len(lv)-1
		}
		for lo < hi {
			mid := lo + (hi-lo+1)>>1
			if lv[mid] <= key {
				lo = mid
			} else {
				hi = mid - 1
			}
		}
		pos = lo * bt.fanout
	}
	lo, hi := pos, min(len(leaves)-1, pos+bt.fanout-1)
	size := hi - lo + 1
	for size > 1 {
		half := size >> 1
		mid := lo + half
		if leaves[mid] <= key {
			lo = mid
		}
		size -= half
	}
	_ = bits.Len(0)
	return lo
}
