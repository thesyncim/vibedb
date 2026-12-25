package query

import (
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// Compare the production dispatch with the original full signature, including
// overflowing uint32 products, both sign bits, empty/full blocks, and every lane.
func TestJoinBloomKernelDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(19, 73))
	var bloom joinBloom
	for i := range 10000 {
		low := rng.Uint32()
		if i < 64 {
			low = uint32(1) << (i % 32)
			if i >= 32 {
				low = ^low
			}
		}
		if i == 64 {
			low = 0
		}
		if i == 65 {
			low = ^uint32(0)
		}
		_, signature := bloom.signature(uint64(low))
		for mode := range 4 {
			var block joinBloomBlock
			for lane := range block {
				switch mode {
				case 1:
					block[lane] = ^uint32(0)
				case 2:
					block[lane] = rng.Uint32()
				case 3:
					block[lane] = signature[lane]
				}
			}
			want := true
			for lane := range block {
				want = want && block[lane]&signature[lane] != 0
			}
			if got := joinBloomTestBlock(&block, low); got != want {
				t.Fatalf("test low=%08x mode=%d got=%v want=%v", low, mode, got, want)
			}
			if mode == 3 {
				for lane := range block {
					without := block
					without[lane] = 0
					if joinBloomTestBlock(&without, low) {
						t.Fatalf("missing lane %d admitted", lane)
					}
				}
			}
			expected := block
			for lane := range block {
				expected[lane] |= signature[lane]
			}
			joinBloomInsertBlock(&block, low)
			if block != expected {
				t.Fatalf("insert low=%08x mode=%d", low, mode)
			}
		}
	}
}

// The reference retains the pre-change signature materialization and counters.
func bloomAdmitsReference(b *joinBloom, hash uint64, pr *joinProbe) bool {
	index, word := b.signature(hash)
	block := &b.blocks[index]
	pr.tested++
	for i := range word {
		if block[i]&word[i] == 0 {
			return false
		}
	}
	pr.admitted++
	return true
}

func BenchmarkJoinBloomKernel(b *testing.B) {
	var filter joinBloom
	filter.reset(20000)
	rng := rand.New(rand.NewPCG(11, 31))
	hashes := make([]uint64, 32768)
	for i := range hashes {
		hashes[i] = rng.Uint64()
	}
	for _, hash := range hashes[:20000] {
		filter.insert(hash)
	}
	for _, hit := range []bool{false, true} {
		name, start := "miss", 20000
		if hit {
			name, start = "hit", 0
		}
		for _, reference := range []bool{true, false} {
			impl := "dispatch"
			if reference {
				impl = "original"
			}
			b.Run(name+"/"+impl, func(b *testing.B) {
				var probe joinProbe
				b.ReportAllocs()
				if reference {
					for i := range b.N {
						bloomAdmitsReference(&filter, hashes[start+(i&1023)], &probe)
					}
				} else {
					for i := range b.N {
						filter.admits(hashes[start+(i&1023)], &probe)
					}
				}
				if probe.tested != uint64(b.N) {
					b.Fatal("dispatch was not exercised")
				}
			})
		}
	}
	for _, reference := range []bool{true, false} {
		impl := "dispatch"
		if reference {
			impl = "original"
		}
		b.Run("insert/"+impl, func(b *testing.B) {
			b.ReportAllocs()
			if reference {
				for i := range b.N {
					index, word := filter.signature(hashes[i&1023])
					block := &filter.blocks[index]
					for lane := range word {
						block[lane] |= word[lane]
					}
					filter.inserted++
				}
			} else {
				for i := range b.N {
					filter.insert(hashes[i&1023])
				}
			}
		})
	}
}

// Original scalar signature, retained as a differential and benchmark oracle.
func (b *joinBloom) signature(hash uint64) (int, joinBloomBlock) {
	var word joinBloomBlock
	low := uint32(hash)
	for i := range word {
		word[i] = uint32(1) << ((low * joinBloomSalt[i]) >> 27)
	}
	return int(uint32(hash>>32) & b.mask), word
}

// TestJoinBloomBatchMatchesScalar checks insertBatch and admitsBatch against
// scalar insert and test across every tail length and selectivity pattern.
func TestJoinBloomBatchMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewPCG(91, 207))
	sizes := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 129, 1024}
	all := make([]uint64, 2048)
	for i := range all {
		all[i] = rng.Uint64()
	}
	var scalar, batch joinBloom
	scalar.reset(1024)
	batch.reset(1024)
	for _, h := range all[:1024] {
		scalar.insert(h)
	}
	batch.insertBatch(all[:1024])
	if scalar.inserted != batch.inserted || scalar.mask != batch.mask || len(scalar.blocks) != len(batch.blocks) {
		t.Fatalf("insert metadata mismatch: scalar=(%d,%x,%d) batch=(%d,%x,%d)",
			scalar.inserted, scalar.mask, len(scalar.blocks), batch.inserted, batch.mask, len(batch.blocks))
	}
	for i := range scalar.blocks {
		if scalar.blocks[i] != batch.blocks[i] {
			t.Fatalf("block %d mismatch after insertBatch: got %x want %x", i, batch.blocks[i], scalar.blocks[i])
		}
	}
	for _, mode := range []struct {
		name  string
		build func(int) []uint64
	}{
		{"all-miss", func(n int) []uint64 { return all[1024 : 1024+n] }},
		{"all-hit", func(n int) []uint64 { return all[:n] }},
		{"mixed", func(n int) []uint64 {
			out := make([]uint64, n)
			for i := range n {
				if i%10 == 0 {
					out[i] = all[i%1024]
				} else {
					out[i] = all[1024+i%1024]
				}
			}
			return out
		}},
		{"every-lane-mask", func(n int) []uint64 {
			out := make([]uint64, n)
			for i := range n {
				if i%5 == 0 {
					out[i] = all[i%1024]
				} else {
					out[i] = all[1024+i%1024]
				}
			}
			return out
		}},
	} {
		for _, n := range sizes {
			hashes := mode.build(n)
			want := make([]bool, n)
			got := make([]bool, n)
			var prWant, prGot joinProbe
			wantHits := joinBloomTestBatchScalar(scalar.blocks, scalar.mask, hashes, want)
			prWant.tested = uint64(n)
			prWant.admitted = uint64(wantHits)
			gotHits := batch.admitsBatch(hashes, got, &prGot)
			if gotHits != wantHits || prGot.tested != prWant.tested || prGot.admitted != prWant.admitted {
				t.Fatalf("%s n=%d: hits got=%d want=%d probe got=%+v want=%+v", mode.name, n, gotHits, wantHits, prGot, prWant)
			}
			for i := range n {
				if got[i] != want[i] {
					t.Fatalf("%s n=%d idx=%d hash=%016x: got=%v want=%v", mode.name, n, i, hashes[i], got[i], want[i])
				}
			}
		}
	}
}

func TestJoinBloomBatchZeroAllocs(t *testing.T) {
	var filter joinBloom
	filter.reset(2048)
	rng := rand.New(rand.NewPCG(7, 13))
	hashes := make([]uint64, 1024)
	admitted := make([]bool, 1024)
	for i := range hashes {
		hashes[i] = rng.Uint64()
	}
	var pr joinProbe
	if n := alloctest.PerRun(50, func() {
		filter.insertBatch(hashes)
	}); n != 0 {
		t.Fatalf("insertBatch allocated %.2f times per run, want 0", n)
	}
	if n := alloctest.PerRun(50, func() {
		filter.admitsBatch(hashes, admitted, &pr)
	}); n != 0 {
		t.Fatalf("admitsBatch allocated %.2f times per run, want 0", n)
	}
	selected := make([]uint32, len(hashes))
	if n := alloctest.PerRun(50, func() {
		filter.selectAdmitted(hashes, selected, &pr)
	}); n != 0 {
		t.Fatalf("selectAdmitted allocated %.2f times per run, want 0", n)
	}
}

func TestJoinBloomSelectBatchMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewPCG(131, 419))
	sizes := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 129, 1024}
	all := make([]uint64, 2048)
	for i := range all {
		all[i] = rng.Uint64()
	}
	var filter joinBloom
	filter.reset(1024)
	filter.insertBatch(all[:1024])
	for _, pct := range []int{0, 1, 10, 50, 100} {
		for _, n := range sizes {
			hashes := make([]uint64, n)
			for i := range n {
				if (i*37)%100 < pct {
					hashes[i] = all[i%1024]
				} else {
					hashes[i] = all[1024+i%1024]
				}
			}
			wantIdx := make([]uint32, n)
			gotIdx := make([]uint32, n)
			wantHits := joinBloomTestSelectBatchScalar(filter.blocks, filter.mask, hashes, wantIdx)
			var pr joinProbe
			got := filter.selectAdmitted(hashes, gotIdx, &pr)
			if len(got) != wantHits || pr.tested != uint64(n) || pr.admitted != uint64(wantHits) {
				t.Fatalf("pct=%d n=%d: got=%d want=%d probe=%+v", pct, n, len(got), wantHits, pr)
			}
			for i := range wantHits {
				if got[i] != wantIdx[i] {
					t.Fatalf("pct=%d n=%d pos=%d: got=%d want=%d", pct, n, i, got[i], wantIdx[i])
				}
			}
		}
	}
}

func BenchmarkJoinBloomBatch(b *testing.B) {
	var filter joinBloom
	filter.reset(20000)
	rng := rand.New(rand.NewPCG(11, 31))
	keys := make([]uint64, 32768)
	for i := range keys {
		keys[i] = rng.Uint64()
	}
	filter.insertBatch(keys[:20000])
	const batchLen = 1024
	admitted := make([]bool, batchLen)
	for _, tc := range []struct {
		name string
		pct  int
	}{
		{"sel=1pct", 1},
		{"sel=10pct", 10},
		{"sel=100pct", 100},
		{"small=8", 10},
	} {
		n := batchLen
		if tc.name == "small=8" {
			n = 8
		}
		probeKeys := make([]uint64, n)
		for i := range n {
			if (i*37)%100 < tc.pct {
				probeKeys[i] = keys[i%20000]
			} else {
				probeKeys[i] = keys[20000+i%12000]
			}
		}
		for _, impl := range []string{"scalar", "dispatch", "select"} {
			b.Run(tc.name+"/"+impl, func(b *testing.B) {
				var pr joinProbe
				selected := make([]uint32, n)
				b.ReportAllocs()
				switch impl {
				case "scalar":
					for b.Loop() {
						joinBloomTestBatchScalar(filter.blocks, filter.mask, probeKeys, admitted[:n])
					}
				case "dispatch":
					for b.Loop() {
						filter.admitsBatch(probeKeys, admitted[:n], &pr)
					}
				case "select":
					for b.Loop() {
						filter.selectAdmitted(probeKeys, selected, &pr)
					}
				}
			})
		}
	}
	for _, impl := range []string{"scalar", "dispatch"} {
		b.Run("insert/"+impl, func(b *testing.B) {
			b.ReportAllocs()
			if impl == "scalar" {
				for b.Loop() {
					joinBloomInsertBatchScalar(filter.blocks, filter.mask, keys[:batchLen])
				}
			} else {
				for b.Loop() {
					filter.insertBatch(keys[:batchLen])
				}
			}
		})
	}
}
