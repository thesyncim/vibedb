package storeio

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
)

func TestStripeBloomLayout(t *testing.T) {
	typ := reflect.TypeOf(stripeBloomFilter{})
	if typ.Size() > 128 {
		t.Fatalf("stripeBloomFilter size = %d bytes, want <= 128", typ.Size())
	}
	if typeContainsPointer(typ) {
		t.Fatal("stripeBloomFilter must contain zero Go pointers")
	}
	t.Logf("stripeBloomFilter size=%d bytes (words=%d, bits=%d)",
		typ.Size(), stripeBloomWords, stripeBloomTotalBits)
}

func TestStripeBloomZeroFalseNegatives(t *testing.T) {
	var zero stripeBloomFilter
	if !zero.MayContainKey([]byte("anything")) {
		t.Fatal("uninitialized filter must fail open")
	}
	var nilFilter *stripeBloomFilter
	if !nilFilter.MayContainKey([]byte("anything")) {
		t.Fatal("nil filter must fail open")
	}
	if got := buildStripeBloomFilter(nil); got.valid() {
		t.Fatal("empty build must be invalid")
	}
	if _, ok := buildStripeBloomFromStripe(nil); ok {
		t.Fatal("nil stripe must return ok=false")
	}

	dists := []string{
		"sequential",
		"signed_int64",
		"uniform_random",
		"zipf_skewed",
		"clustered_gap",
		"identical_prefix_short",
		"identical_prefix_long",
		"identical_8byte_middle",
		"identical_tail_run",
	}
	rowCounts := []int{1, 2, 16, 32, 64, 80, 128, 256, 512}

	for _, dist := range dists {
		for _, rows := range rowCounts {
			keys := makeLearnedTestKeys(dist, rows)
			f := buildStripeBloomFilter(keys)
			if !f.valid() {
				t.Fatalf("dist=%s rows=%d: filter invalid", dist, rows)
			}
			for i, k := range keys {
				if !f.MayContainKey(k) {
					t.Fatalf("dist=%s rows=%d: false negative on key[%d]=%x", dist, rows, i, k)
				}
			}

			// Unsorted input order must produce an equally sound filter.
			shuffled := make([][]byte, len(keys))
			copy(shuffled, keys)
			rng := rand.New(rand.NewSource(int64(rows) + 99))
			rng.Shuffle(len(shuffled), func(i, j int) {
				shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
			})
			fs := buildStripeBloomFilter(shuffled)
			for i, k := range shuffled {
				if !fs.MayContainKey(k) {
					t.Fatalf("dist=%s rows=%d shuffled: false negative on key[%d]=%x", dist, rows, i, k)
				}
			}

			// Build directly from CompactPrimaryStripeView.
			if rows <= 256 {
				view := buildLearnedTestStripe(t, keys)
				fv, ok := buildStripeBloomFromStripe(&view)
				if !ok || !fv.valid() {
					t.Fatalf("dist=%s rows=%d: stripe bloom build failed", dist, rows)
				}
				if fv != f {
					t.Fatalf("dist=%s rows=%d: stripe bloom differs from slice bloom", dist, rows)
				}
				for i, k := range keys {
					if !fv.MayContainKey(k) {
						t.Fatalf("dist=%s rows=%d stripe: false negative on key[%d]=%x", dist, rows, i, k)
					}
				}
			}
		}
	}
}

func TestStripeBloomFalsePositiveRate(t *testing.T) {
	// Out-of-range keys are rejected exactly by min/max 8-byte BE prefix bounds.
	var keys [][]byte
	var buf [8]byte
	for i := range 128 {
		binary.BigEndian.PutUint64(buf[:], 1_000_000+uint64(i)*10)
		cp := make([]byte, 8)
		copy(cp, buf[:])
		keys = append(keys, cp)
	}
	f := buildStripeBloomFilter(keys)
	outRangeFP := 0
	const outProbes = 50_000
	for i := range outProbes {
		binary.BigEndian.PutUint64(buf[:], uint64(i))
		if f.MayContainKey(buf[:]) {
			outRangeFP++
		}
		binary.BigEndian.PutUint64(buf[:], 2_000_000+uint64(i))
		if f.MayContainKey(buf[:]) {
			outRangeFP++
		}
	}
	if outRangeFP != 0 {
		t.Fatalf("out-of-range false positives = %d, want 0", outRangeFP)
	}

	// In-range negative probes: verify < 1% FPR for n <= 80 and measure through n = 256.
	rng := rand.New(rand.NewSource(20261229))
	const inProbes = 100_000
	cases := []struct {
		n      int
		maxFPR float64
	}{
		{16, 0.01},
		{32, 0.01},
		{64, 0.01},
		{80, 0.01},
		{128, 0.06}, // 104B bitmap (832b) theoretical Bloom FPR ≈ 4.44% for 128 in-range keys
		{256, 0.25}, // 104B bitmap theoretical Bloom FPR ≈ 21.2% for 256 in-range keys
	}
	for _, tc := range cases {
		inserted := make([][]byte, tc.n)
		seen := make(map[string]struct{}, tc.n)
		for i := range tc.n {
			k := []byte(fmt.Sprintf("k/%04d/%016x", 0, rng.Uint64()))
			inserted[i] = k
			seen[string(k)] = struct{}{}
		}
		bf := buildStripeBloomFilter(inserted)
		fps := 0
		tested := 0
		for tested < inProbes {
			k := []byte(fmt.Sprintf("k/%04d/%016x", 0, rng.Uint64()))
			if _, ok := seen[string(k)]; ok {
				continue
			}
			tested++
			if bf.MayContainKey(k) {
				fps++
			}
		}
		fpr := float64(fps) / float64(tested)
		t.Logf("in-range n=%d probes=%d numProbes=%d fp=%d fpr=%.4f%%",
			tc.n, tested, bf.numProbes, fps, fpr*100)
		if fpr >= tc.maxFPR {
			t.Fatalf("in-range n=%d FPR = %.4f%%, want < %.2f%%", tc.n, fpr*100, tc.maxFPR*100)
		}
	}

	// Multi-stripe negative lookup across 16 sorted stripes of 128 keys each: < 1% FPR overall.
	const numStripes = 16
	const keysPerStripe = 128
	filters := make([]stripeBloomFilter, numStripes)
	for s := range numStripes {
		sk := make([][]byte, keysPerStripe)
		for i := range keysPerStripe {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], uint64(s*100_000+i*10))
			sk[i] = b[:]
		}
		filters[s] = buildStripeBloomFilter(sk)
	}
	totalChecks := 0
	totalFP := 0
	for i := range 20_000 {
		var b [8]byte
		// Probe absent odd values spanning all 16 stripe ranges.
		binary.BigEndian.PutUint64(b[:], uint64(i*79+1)%uint64(numStripes*100_000))
		if b[7]%10 == 0 {
			b[7]++
		}
		for s := range filters {
			totalChecks++
			if filters[s].MayContainKey(b[:]) {
				totalFP++
			}
		}
	}
	multiFPR := float64(totalFP) / float64(totalChecks)
	t.Logf("multi-stripe (16x128) checks=%d fp=%d fpr=%.4f%%", totalChecks, totalFP, multiFPR*100)
	if multiFPR >= 0.01 {
		t.Fatalf("multi-stripe FPR = %.4f%%, want < 1%%", multiFPR*100)
	}
}

func TestStripeBloomZeroAllocs(t *testing.T) {
	keys := makeLearnedTestKeys("sequential", 64)
	f := buildStripeBloomFilter(keys)
	hitKey := keys[32]
	outKey := make([]byte, 8)
	binary.BigEndian.PutUint64(outKey, 999_999_999)
	midKey := make([]byte, 8)
	binary.BigEndian.PutUint64(midKey, 100+32*3+1)

	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"hit", hitKey},
		{"bounds_reject", outKey},
		{"bloom_reject", midKey},
	} {
		allocs := testing.AllocsPerRun(1000, func() {
			_ = f.MayContainKey(tc.key)
		})
		if allocs != 0 {
			t.Fatalf("%s: allocs = %.1f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkStripeBloomSkip(b *testing.B) {
	keys := makeLearnedTestKeys("sequential", 64)
	f := buildStripeBloomFilter(keys)

	var outKey [8]byte
	binary.BigEndian.PutUint64(outKey[:], 999_999_999)

	var missKey [8]byte
	binary.BigEndian.PutUint64(missKey[:], 100+32*3+1)

	hitKey := keys[32]

	b.Run("BoundsReject", func(b *testing.B) {
		b.ReportAllocs()
		var sink bool
		for b.Loop() {
			sink = f.MayContainKey(outKey[:])
		}
		if sink {
			b.Fatal("unexpected hit")
		}
	})
	b.Run("InRangeBloomReject", func(b *testing.B) {
		b.ReportAllocs()
		var sink bool
		for b.Loop() {
			sink = f.MayContainKey(missKey[:])
		}
		if sink {
			b.Fatal("unexpected hit")
		}
	})
	b.Run("Hit", func(b *testing.B) {
		b.ReportAllocs()
		var sink bool
		for b.Loop() {
			sink = f.MayContainKey(hitKey)
		}
		if !sink {
			b.Fatal("unexpected miss")
		}
	})
	b.Run("MultiStripe16Scan", func(b *testing.B) {
		const numStripes = 16
		filters := make([]stripeBloomFilter, numStripes)
		for s := range numStripes {
			sk := make([][]byte, 64)
			for i := range 64 {
				var buf [8]byte
				binary.BigEndian.PutUint64(buf[:], uint64(s*1000+i*10))
				sk[i] = buf[:]
			}
			filters[s] = buildStripeBloomFilter(sk)
		}
		var probe [8]byte
		binary.BigEndian.PutUint64(probe[:], 7501)
		b.ReportAllocs()
		var kept int
		for b.Loop() {
			kept = 0
			for s := range filters {
				if filters[s].MayContainKey(probe[:]) {
					kept++
				}
			}
		}
		if kept > 1 {
			b.Fatalf("expected <= 1 candidate stripe, got %d", kept)
		}
	})
}
