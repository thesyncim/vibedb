package query

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestHeavyKeeperZipfianPrecisionAndL1Size(t *testing.T) {
	// Verify default L1-resident matrix is <= 4 KiB.
	def, err := NewHeavyKeeper(HeavyKeeperConfig{})
	if err != nil {
		t.Fatalf("NewHeavyKeeper default: %v", err)
	}
	if def.MatrixBytes() > 4096 {
		t.Fatalf("default matrix size %d > 4096 B", def.MatrixBytes())
	}

	// Verify >99% precision@100 under Zipfian skew (s=1.25).
	const (
		nItems = 250000
		domain = 20000
		k      = 100
	)
	rng := rand.New(rand.NewPCG(42, 99))
	zipf := rand.NewZipf(rng, 1.25, 1.0, domain-1)
	hk, err := NewHeavyKeeper(HeavyKeeperConfig{TopK: k, Depth: 2, Width: 2048, Seed: 777})
	if err != nil {
		t.Fatal(err)
	}
	exact := make(map[uint64]int32, domain)
	for range nItems {
		key := zipf.Uint64() + 1
		exact[key]++
		hk.Add(key)
	}

	type kv struct {
		key uint64
		cnt int32
	}
	truth := make([]kv, 0, len(exact))
	for key, cnt := range exact {
		truth = append(truth, kv{key: key, cnt: cnt})
	}
	slices.SortFunc(truth, func(a, b kv) int {
		if a.cnt > b.cnt {
			return -1
		}
		if a.cnt < b.cnt {
			return 1
		}
		if a.key < b.key {
			return -1
		}
		if a.key > b.key {
			return 1
		}
		return 0
	})
	topSet := make(map[uint64]struct{}, k)
	for _, it := range truth[:k] {
		topSet[it.key] = struct{}{}
	}
	got := hk.TopKInto(nil)
	hits := 0
	for _, it := range got {
		if _, ok := topSet[it.Key]; ok {
			hits++
		}
	}
	precision := float64(hits) / float64(k)
	t.Logf("Zipfian(s=1.25) precision@100 = %.2f%% (%d/%d), matrix=%d B", precision*100, hits, k, hk.MatrixBytes())
	if precision < 0.99 {
		t.Fatalf("precision@100 = %.2f%% < 99%%", precision*100)
	}
}

func TestHeavyKeeperSignedDeletionMergeAndCRC(t *testing.T) {
	hk, err := NewHeavyKeeper(HeavyKeeperConfig{TopK: 8, Depth: 2, Width: 256, Seed: 13})
	if err != nil {
		t.Fatal(err)
	}
	hk.AddSigned(101, 50)
	hk.AddSigned(202, 30)
	hk.AddSigned(303, 10)
	if est := hk.Estimate(101); est != 50 {
		t.Fatalf("est(101)=%d want 50", est)
	}
	// Delete key 101 completely and verify eviction from Top-K.
	hk.AddSigned(101, -50)
	if est := hk.Estimate(101); est != 0 {
		t.Fatalf("post-delete est(101)=%d want 0", est)
	}
	top := hk.TopKInto(nil)
	if len(top) == 0 || top[0].Key != 202 {
		t.Fatalf("expected 202 promoted to top after deleting 101, got %+v", top)
	}
	// Over-delete must saturate cleanly at 0.
	hk.AddSigned(303, -999)
	if est := hk.Estimate(303); est != 0 {
		t.Fatalf("over-delete est(303)=%d want 0", est)
	}

	// Merge two independent shards.
	shardB, err := NewHeavyKeeper(HeavyKeeperConfig{TopK: 8, Depth: 2, Width: 256, Seed: 13})
	if err != nil {
		t.Fatal(err)
	}
	shardB.AddSigned(202, 40)
	shardB.AddSigned(404, 120)
	if err := hk.Merge(shardB); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	merged := hk.TopKInto(nil)
	if merged[0].Key != 404 || merged[0].Count != 120 || merged[1].Key != 202 || merged[1].Count != 70 {
		t.Fatalf("unexpected merged top-K: %+v", merged)
	}

	// Incompatible merge must fail closed.
	otherCfg, _ := NewHeavyKeeper(HeavyKeeperConfig{TopK: 8, Depth: 4, Width: 256, Seed: 13})
	if err := hk.Merge(otherCfg); !errors.Is(err, ErrHeavyKeeperMismatch) {
		t.Fatalf("expected ErrHeavyKeeperMismatch, got %v", err)
	}

	// Snapshot round-trip & fail-closed corruption checks.
	raw := hk.MarshalAppend(nil)
	restored, err := UnmarshalHeavyKeeper(raw)
	if err != nil {
		t.Fatalf("UnmarshalHeavyKeeper: %v", err)
	}
	rTop := restored.TopKInto(nil)
	if !slices.Equal(merged, rTop) {
		t.Fatalf("round-trip mismatch: got=%+v want=%+v", rTop, merged)
	}
	for _, pos := range []int{0, 6, 12, hkHeaderSize + 1, len(raw) - 1} {
		bad := slices.Clone(raw)
		bad[pos] ^= 0x01
		if _, err := UnmarshalHeavyKeeper(bad); !errors.Is(err, ErrHeavyKeeperCorrupt) {
			t.Fatalf("bitflip(%d): err=%v want ErrHeavyKeeperCorrupt", pos, err)
		}
	}
	if _, err := UnmarshalHeavyKeeper(raw[:len(raw)-1]); !errors.Is(err, ErrHeavyKeeperCorrupt) {
		t.Fatalf("truncated snapshot err=%v want ErrHeavyKeeperCorrupt", err)
	}
	if _, err := UnmarshalHeavyKeeper(append(slices.Clone(raw), 0)); !errors.Is(err, ErrHeavyKeeperCorrupt) {
		t.Fatalf("trailing byte snapshot err=%v want ErrHeavyKeeperCorrupt", err)
	}
}

func TestHeavyKeeperZeroAllocsWarm(t *testing.T) {
	hk, err := NewHeavyKeeper(HeavyKeeperConfig{TopK: 32, Depth: 2, Width: 256, Seed: 5})
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]HeavyKeeperItem, 0, 32)
	snap := make([]byte, 0, 4096)
	for i := range uint64(512) {
		hk.Add(i & 31)
	}
	dst = hk.TopKInto(dst)
	snap = hk.MarshalAppend(snap[:0])

	allocs := alloctest.PerRun(50, func() {
		hk.Add(7)
		hk.Delete(7)
		_ = hk.Estimate(7)
		dst = hk.TopKInto(dst)
		snap = hk.MarshalAppend(snap[:0])
	})
	if allocs != 0 {
		t.Fatalf("HeavyKeeper warm allocs=%.2f, want 0", allocs)
	}
}

func BenchmarkHeavyKeeperThroughput(b *testing.B) {
	hk, err := NewHeavyKeeper(HeavyKeeperConfig{TopK: 32, Depth: 2, Width: 256, Seed: 2026})
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]uint64, 4096)
	rng := rand.New(rand.NewPCG(1, 2))
	zipf := rand.NewZipf(rng, 1.2, 1.0, 10000)
	for i := range keys {
		keys[i] = zipf.Uint64() + 1
	}

	b.Run("Add_Zipfian_4KiB_L1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			hk.Add(keys[i&4095])
		}
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds()/1e6, "Mkeys/s")
	})

	hk.Reset()
	b.Run("Add_Uniform_HotHit_4KiB_L1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			hk.Add(uint64(i & 15))
		}
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds()/1e6, "Mkeys/s")
	})
}
