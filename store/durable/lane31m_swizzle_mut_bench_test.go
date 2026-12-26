package durable

import (
	"encoding/binary"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestSWARByteRangeMaskExhaustive(t *testing.T) {
	const swarLSB = uint64(0x0101010101010101)
	bounds := []uint8{0, 1, 2, 126, 127, 128, 129, 253, 254, 255}
	for _, loU := range bounds {
		lo7 := uint64(loU&0x7f) * swarLSB
		notLo8 := ^(uint64(loU) * swarLSB)
		for _, spanU := range bounds {
			span7 := uint64(spanU&0x7f) * swarLSB
			spanHigh := spanU >= 128
			for start := 0; start < 256; start += 8 {
				var buf [8]byte
				wantCount := 0
				var wantMask uint64
				for k := range 8 {
					b := uint8(start + k)
					buf[k] = b
					if b-loU <= spanU {
						wantCount++
						wantMask |= uint64(0x80) << uint(k*8)
					}
				}
				x := binary.LittleEndian.Uint64(buf[:])
				got := swarByteRangeMask(x, lo7, notLo8, span7, spanHigh)
				if got != wantMask || bits.OnesCount64(got) != wantCount {
					t.Fatalf("lo=%d span=%d start=%d: got=%#x (%d) want=%#x (%d)",
						loU, spanU, start, got, bits.OnesCount64(got), wantMask, wantCount)
				}
			}
		}
	}
}

func TestSwizzleLeafCacheDomainAndO1Evict(t *testing.T) {
	type node struct{ id uint64 }
	c := NewSwizzleLeafCache[node](16, 16*64, nil)

	special := []uint64{0, 1, 42, math.MaxUint64 - 1, math.MaxUint64}
	handles := make([]storeio.SwizzleHandle, len(special))
	for i, pid := range special {
		h, err := c.Install(pid, &node{id: pid}, 64)
		if err != nil {
			t.Fatalf("Install(%d): %v", pid, err)
		}
		handles[i] = h
	}
	for i, pid := range special {
		n, h, ok := c.LookupByPageID(pid)
		if !ok || n.id != pid || h != handles[i] {
			t.Fatalf("LookupByPageID(%d): ok=%v n=%+v h=%+v want=%+v", pid, ok, n, h, handles[i])
		}
	}
	if a := alloctest.PerRun(200, func() {
		if n, _, ok := c.LookupByPageID(math.MaxUint64); !ok || n.id != math.MaxUint64 {
			panic("unexpected miss")
		}
	}); a != 0 {
		t.Fatalf("LookupByPageID warm allocs = %.2f, want 0", a)
	}

	// O(1) explicit EvictHandle clears pageID mapping.
	ev, ok := c.EvictHandle(handles[0])
	if !ok || ev.id != 0 {
		t.Fatalf("EvictHandle(0): ok=%v ev=%+v", ok, ev)
	}
	if _, _, ok := c.LookupByPageID(0); ok {
		t.Fatal("expected evicted pageID 0 to miss")
	}

	// Concurrent 16-goroutine stress across LookupByPageID + Install + EvictHandle.
	var wg sync.WaitGroup
	var stop atomic.Bool
	for r := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := uint64(id)
			for !stop.Load() {
				pid := special[int(i)%len(special)]
				_, _, _ = c.LookupByPageID(pid)
				i++
			}
		}(r)
	}
	for i := range 200 {
		pid := special[i%len(special)]
		h, err := c.Install(pid, &node{id: pid}, 64)
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("concurrent Install: %v", err)
		}
		if i%5 == 0 {
			c.EvictHandle(h)
		}
	}
	stop.Store(true)
	wg.Wait()
}

func TestSOTAEngineTombstoneLSNPointerFree(t *testing.T) {
	var m sotaPKMap
	m.init(64)

	// Out-of-order delete/put LSN enforcement without Go map.
	if ok, _ := m.delete(10, 50); !ok {
		t.Fatal("delete(10, 50) failed")
	}
	if _, lsn, tag := m.getAny(10); tag != 2 || lsn != 50 {
		t.Fatalf("getAny(10) = (lsn=%d tag=%d), want (50, 2)", lsn, tag)
	}
	if updated, _ := m.put(10, 1, 40); updated {
		t.Fatal("stale put(10, 40) must not override tombstone LSN 50")
	}
	if applied, _ := m.delete(10, 45); applied {
		t.Fatal("stale delete(10, 45) must not override tombstone LSN 50")
	}
	if applied, _ := m.delete(10, 60); !applied {
		t.Fatal("newer delete(10, 60) should advance tombstone LSN")
	}
	if _, lsn, tag := m.getAny(10); tag != 2 || lsn != 60 {
		t.Fatalf("getAny(10) = (lsn=%d tag=%d), want (60, 2)", lsn, tag)
	}
	if updated, added := m.put(10, 2, 70); !updated || !added {
		t.Fatalf("put(10, 70) = (%v,%v), want (true,true)", updated, added)
	}
	if slot, lsn, ok := m.get(10); !ok || slot != 2 || lsn != 70 {
		t.Fatalf("get(10) = (slot=%d lsn=%d ok=%v), want (2, 70, true)", slot, lsn, ok)
	}
}

func BenchmarkSwizzleLeafCache_LookupByPageIDParallel(b *testing.B) {
	type dummyLeaf struct{ v uint64 }
	const n = 256
	cache := NewSwizzleLeafCache[dummyLeaf](n, n*64, nil)
	for i := range n {
		pid := uint64(i + 1)
		if _, err := cache.Install(pid, &dummyLeaf{v: pid}, 64); err != nil {
			b.Fatal(err)
		}
	}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := seq.Add(1) * 131
		for pb.Next() {
			idx++
			p, _, ok := cache.LookupByPageID(1 + (idx & (n - 1)))
			if !ok || p == nil {
				b.Fatal("unexpected miss")
			}
		}
	})
}

func BenchmarkSOTAEngine_ColumnarFilterSum_Uniform(b *testing.B) {
	const rows = 131_072
	schema := storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "id", Kind: storeio.VPK1Int64},
			{Name: "cat", Kind: storeio.VPK1Int64},
			{Name: "val16", Kind: storeio.VPK1Int64},
			{Name: "val32", Kind: storeio.VPK1Int64},
		},
	}
	sotaRows := make([]SOTARow, rows)
	state := uint64(0x9e3779b97f4a7c15)
	for i := range rows {
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		r := state * 0x2545f4914f6cdd1d
		sr := &sotaRows[i]
		sr.SetInt64(0, int64(i+1))
		sr.SetInt64(1, int64(r&255))
		sr.SetInt64(2, int64((r>>8)&0xffff))
		sr.SetInt64(3, int64((r>>24)&0xffffff))
	}
	hf := buildSotaHotFast(schema, sotaRows)

	b.Run("8x16_sel10", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			c, s := hf.filterSumInt64(1, 20, 45, 2)
			sink += c + s
		}
		if sink == -1 {
			b.Fatal("impossible")
		}
	})
	b.Run("8x32_sel10", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			c, s := hf.filterSumInt64(1, 20, 45, 3)
			sink += c + s
		}
		if sink == -1 {
			b.Fatal("impossible")
		}
	})
	b.Run("16x16_sel10", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			c, s := hf.filterSumInt64(2, 10000, 16553, 2)
			sink += c + s
		}
		if sink == -1 {
			b.Fatal("impossible")
		}
	})
}

func BenchmarkSOTAEngine_Checkpoint(b *testing.B) {
	const rows = 4096
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dir := b.TempDir()
		eng, err := OpenSOTAEngine(SOTAEngineOptions{Dir: dir, Schema: testSOTASchema(), SyncMode: SOTASyncBuffered})
		if err != nil {
			b.Fatal(err)
		}
		var r SOTARow
		for k := int64(1); k <= rows; k++ {
			fillTestSOTARow(&r, k)
			if _, err := eng.Put(&r); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		if err := eng.Checkpoint(); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		_ = eng.Close()
	}
}
