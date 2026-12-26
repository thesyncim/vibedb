package extent

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
)

// makeStructuredPage generates a realistic 4 KiB columnar/JSON-style page
// that compresses ~6x-10x with LZ4/VRA1.
func makeStructuredPage(pageID uint64, size int) []byte {
	buf := make([]byte, size)
	pos := 0
	for row := 0; pos+64 <= size; row++ {
		copy(buf[pos:], `{"t":"us-east","s":"ok","v":`)
		pos += 28
		binary.LittleEndian.PutUint32(buf[pos:], uint32((pageID*31+uint64(row/8))&0xff))
		pos += 4
		copy(buf[pos:], `,"k":"alpha","g":"p0"}          `)
		pos += 32
	}
	// Embed pageID signature so every page is unique and verifiable.
	binary.LittleEndian.PutUint64(buf[size-8:], pageID^0x5A5A5A5AA5A5A5A5)
	return buf
}

// flatClockCache is a minimal flat uncompressed CLOCK cache used for head-to-head
// comparison inside the exact same ResidentBytes cap.
type flatClockCache struct {
	pageSize int
	cap      int
	used     int
	hand     int
	slab     []byte
	ids      []uint64
	lens     []uint32
	ref      []uint8
	inUse    []uint8
	index    map[uint64]int
	hits     uint64
	misses   uint64
}

func newFlatClockCache(residentBytes, pageSize int) *flatClockCache {
	n := residentBytes / pageSize
	return &flatClockCache{
		pageSize: pageSize,
		cap:      n,
		slab:     make([]byte, n*pageSize),
		ids:      make([]uint64, n),
		lens:     make([]uint32, n),
		ref:      make([]uint8, n),
		inUse:    make([]uint8, n),
		index:    make(map[uint64]int, n),
	}
}

func (c *flatClockCache) get(pageID uint64) bool {
	if idx, ok := c.index[pageID]; ok {
		c.ref[idx] = 1
		c.hits++
		return true
	}
	c.misses++
	return false
}

func (c *flatClockCache) put(pageID uint64, page []byte) {
	if idx, ok := c.index[pageID]; ok {
		copy(c.slab[idx*c.pageSize:], page)
		c.lens[idx] = uint32(len(page))
		c.ref[idx] = 1
		return
	}
	var slot int
	if c.used < c.cap {
		slot = c.used
		c.used++
	} else {
		for {
			if c.ref[c.hand] == 0 {
				slot = c.hand
				delete(c.index, c.ids[slot])
				c.hand = (c.hand + 1) % c.cap
				break
			}
			c.ref[c.hand] = 0
			c.hand = (c.hand + 1) % c.cap
		}
	}
	copy(c.slab[slot*c.pageSize:], page)
	c.ids[slot] = pageID
	c.lens[slot] = uint32(len(page))
	c.ref[slot] = 1
	c.inUse[slot] = 1
	c.index[pageID] = slot
}

type zipfGen struct {
	cdf []float64
	rng *rand.Rand
}

func newZipfGen(n int, s float64, seed uint64) *zipfGen {
	cdf := make([]float64, n)
	var sum float64
	for i := range n {
		sum += 1.0 / math.Pow(float64(i+1), s)
		cdf[i] = sum
	}
	for i := range n {
		cdf[i] /= sum
	}
	return &zipfGen{cdf: cdf, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b9))}
}

func (z *zipfGen) next() uint64 {
	u := z.rng.Float64()
	lo, hi := 0, len(z.cdf)-1
	for lo < hi {
		mid := (lo + hi) >> 1
		if z.cdf[mid] < u {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return uint64(lo)
}

func TestCompressedCacheFidelityAndZeroAllocs(t *testing.T) {
	const (
		pageSize = 4096
		budget   = 1 << 20 // 1 MiB total RAM
		numPages = 512     // 2 MiB working set (2x RAM)
	)
	for _, tc := range []struct {
		name  string
		codec WarmCodec
	}{
		{"auto", CodecAuto},
		{"lz4", CodecLZ4},
		{"rans", CodecRANS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, err := NewCompressedCache(Config{
				ResidentBytes: budget,
				PageSize:      pageSize,
				HotFraction:   0.35,
				Codec:         tc.codec,
			})
			if err != nil {
				t.Fatalf("NewCompressedCache: %v", err)
			}
			pages := make([][]byte, numPages)
			for i := range numPages {
				pages[i] = makeStructuredPage(uint64(i), pageSize)
			}
			dst := make([]byte, pageSize)
			for i := range numPages {
				if err := cache.Put(uint64(i), pages[i]); err != nil {
					t.Fatalf("Put(%d): %v", i, err)
				}
			}
			for i := range numPages {
				got, hit, err := cache.GetInto(dst[:0], uint64(i))
				if err != nil {
					t.Fatalf("GetInto(%d): %v", i, err)
				}
				if hit && !bytes.Equal(got, pages[i]) {
					t.Fatalf("page %d byte mismatch", i)
				}
			}
			st := cache.Stats()
			if st.AllocatedBytes > budget {
				t.Fatalf("allocated %d > budget %d", st.AllocatedBytes, budget)
			}
			if st.WarmHits == 0 && st.HotHits == 0 {
				t.Fatalf("expected cache hits, got %+v", st)
			}

			// Warm zero-alloc gate on hot hit.
			if err := cache.Put(0, pages[0]); err != nil {
				t.Fatal(err)
			}
			_, _, _ = cache.GetInto(dst[:0], 0)
			allocs := testing.AllocsPerRun(500, func() {
				out, hit, gErr := cache.GetInto(dst[:0], 0)
				if gErr != nil || !hit || len(out) != pageSize {
					t.Fatalf("warm hot hit failed: hit=%v len=%d err=%v", hit, len(out), gErr)
				}
			})
			if allocs != 0 {
				t.Fatalf("warm hot hit allocs = %.2f, want 0", allocs)
			}
		})
	}
}

func TestCompressedCacheOutOfRAMZipfAndScanPollution(t *testing.T) {
	const (
		pageSize = 4096
		numPages = 2048                    // 8 MiB dataset
		budget   = numPages * pageSize / 8 // 1 MiB RAM = data / 8
		ops      = 25_000
	)
	pages := make([][]byte, numPages)
	for i := range numPages {
		pages[i] = makeStructuredPage(uint64(i), pageSize)
	}

	t.Run("zipf_0.99", func(t *testing.T) {
		cpc, err := NewCompressedCache(Config{
			ResidentBytes: budget,
			PageSize:      pageSize,
			HotFraction:   0.25,
			Codec:         CodecAuto,
		})
		if err != nil {
			t.Fatal(err)
		}
		clock := newFlatClockCache(budget, pageSize)
		zg := newZipfGen(numPages, 0.99, 42)
		dst := make([]byte, pageSize)

		for range ops {
			id := zg.next()
			out, hit, err := cpc.GetInto(dst[:0], id)
			if err != nil {
				t.Fatal(err)
			}
			if !hit {
				if err := cpc.Put(id, pages[id]); err != nil {
					t.Fatal(err)
				}
			} else if !bytes.Equal(out, pages[id]) {
				t.Fatalf("zipf page %d mismatch", id)
			}
			if !clock.get(id) {
				clock.put(id, pages[id])
			}
		}
		st := cpc.Stats()
		ratio := float64(clock.misses) / float64(max(st.Misses, 1))
		t.Logf("RAM=data/8 Zipf(0.99): CPC1 misses=%d (hot=%d warm=%d evict=%d promo=%d demo=%d warmUsed=%d/%d ratio=%.2fx) vs CLOCK misses=%d -> %.2fx fewer misses",
			st.Misses, st.HotHits, st.WarmHits, st.WarmEvictions, st.HotPromotions, st.WarmDemotions,
			st.WarmBytesUsed, st.WarmCapacity,
			float64(st.WarmOrigBytes)/float64(max(st.WarmBytesUsed, 1)),
			clock.misses, ratio)
		if st.Misses >= clock.misses {
			t.Fatalf("CPC1 did not beat CLOCK: cpc=%d clock=%d", st.Misses, clock.misses)
		}
	})

	t.Run("zipf_0.99_plus_scan_pollution", func(t *testing.T) {
		cpc, err := NewCompressedCache(Config{
			ResidentBytes: budget,
			PageSize:      pageSize,
			HotFraction:   0.25,
			Codec:         CodecAuto,
		})
		if err != nil {
			t.Fatal(err)
		}
		clock := newFlatClockCache(budget, pageSize)
		zg := newZipfGen(numPages, 0.99, 99)
		dst := make([]byte, pageSize)
		scanCursor := uint64(0)

		for i := range ops {
			var id uint64
			// 50% interleaved full sequential scan pollution.
			if i%2 == 0 {
				id = scanCursor % numPages
				scanCursor++
			} else {
				id = zg.next()
			}
			out, hit, err := cpc.GetInto(dst[:0], id)
			if err != nil {
				t.Fatal(err)
			}
			if !hit {
				if err := cpc.Put(id, pages[id]); err != nil {
					t.Fatal(err)
				}
			} else if !bytes.Equal(out, pages[id]) {
				t.Fatalf("scan-polluted page %d mismatch", id)
			}
			if !clock.get(id) {
				clock.put(id, pages[id])
			}
		}
		st := cpc.Stats()
		ratio := float64(clock.misses) / float64(max(st.Misses, 1))
		t.Logf("RAM=data/8 Zipf(0.99)+50%%Scan: CPC1 misses=%d (hot=%d warm=%d scanRej=%d evict=%d promo=%d demo=%d warmUsed=%d/%d ratio=%.2fx) vs CLOCK misses=%d -> %.2fx fewer misses",
			st.Misses, st.HotHits, st.WarmHits, st.ScanRejections, st.WarmEvictions, st.HotPromotions, st.WarmDemotions,
			st.WarmBytesUsed, st.WarmCapacity,
			float64(st.WarmOrigBytes)/float64(max(st.WarmBytesUsed, 1)),
			clock.misses, ratio)
		if st.Misses >= clock.misses {
			t.Fatalf("CPC1 did not beat CLOCK under scan pollution: cpc=%d clock=%d", st.Misses, clock.misses)
		}
	})
}

func TestCompressedCacheConcurrentRace(t *testing.T) {
	const (
		pageSize = 4096
		budget   = 1 << 20
		numPages = 512
	)
	cache, err := NewCompressedCache(Config{
		ResidentBytes: budget,
		PageSize:      pageSize,
		Codec:         CodecLZ4,
	})
	if err != nil {
		t.Fatal(err)
	}
	pages := make([][]byte, numPages)
	for i := range numPages {
		pages[i] = makeStructuredPage(uint64(i), pageSize)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, seed+1))
			dst := make([]byte, pageSize)
			for range 1000 {
				id := uint64(rng.IntN(numPages))
				out, hit, gErr := cache.GetInto(dst[:0], id)
				if gErr != nil {
					t.Errorf("GetInto: %v", gErr)
					return
				}
				if hit && !bytes.Equal(out, pages[id]) {
					t.Errorf("concurrent mismatch for page %d", id)
					return
				}
				if !hit {
					if pErr := cache.Put(id, pages[id]); pErr != nil {
						t.Errorf("Put: %v", pErr)
						return
					}
				}
			}
		}(uint64(g + 1))
	}
	wg.Wait()
}

func BenchmarkCompressedCacheHotHit(b *testing.B) {
	const pageSize = 4096
	cache, err := NewCompressedCache(Config{
		ResidentBytes: 1 << 20,
		PageSize:      pageSize,
		Codec:         CodecAuto,
	})
	if err != nil {
		b.Fatal(err)
	}
	page := makeStructuredPage(7, pageSize)
	if err := cache.Put(7, page); err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, pageSize)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, hit, err := cache.GetInto(dst[:0], 7); err != nil || !hit {
			b.Fatal(err, hit)
		}
	}
}

func TestCompressedCacheConfigAndMaxUint64Ghost(t *testing.T) {
	if _, err := NewCompressedCache(Config{
		ResidentBytes: 1 << 20,
		PageSize:      4096,
		HotFraction:   math.NaN(),
	}); err == nil {
		t.Fatal("expected error for NaN HotFraction")
	}
	if _, err := NewCompressedCache(Config{
		ResidentBytes: 1 << 20,
		PageSize:      4096,
		HotFraction:   math.Inf(1),
	}); err == nil {
		t.Fatal("expected error for Inf HotFraction")
	}
	if _, err := NewCompressedCache(Config{
		ResidentBytes: 1 << 20,
		PageSize:      4096,
		Codec:         WarmCodec(99),
	}); err == nil {
		t.Fatal("expected error for invalid WarmCodec")
	}

	cache, err := NewCompressedCache(Config{
		ResidentBytes: 1 << 20,
		PageSize:      4096,
		Codec:         CodecLZ4,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cache.Stats().AllocatedBytes > 1<<20 {
		t.Fatalf("allocated %d > budget %d", cache.Stats().AllocatedBytes, 1<<20)
	}
	// Consuming a real ghost entry must never cause math.MaxUint64 to look present.
	cache.pushGhost(42)
	if !cache.consumeGhost(42) {
		t.Fatal("expected ghost hit for 42")
	}
	if cache.consumeGhost(math.MaxUint64) {
		t.Fatal("unexpected ghost hit for math.MaxUint64 sentinel")
	}
	cache.pushGhost(math.MaxUint64)
	if !cache.consumeGhost(math.MaxUint64) {
		t.Fatal("expected real ghost hit for math.MaxUint64")
	}
	if cache.consumeGhost(math.MaxUint64) {
		t.Fatal("expected second consume of math.MaxUint64 to miss")
	}
}
