package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func openBloatCertTable(tb testing.TB, path string) *Table {
	tb.Helper()
	opts := Options{
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
		InlineValueBytes:   512,
		MaxDocumentBytes:   4096,
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })
	return tbl
}

func makeBloatCertDoc(seed int) []byte {
	pad := make([]byte, 768)
	for i := range pad {
		pad[i] = 'a' + byte((i+seed)%26)
	}
	return fmt.Appendf(nil, `{"id":%d,"pad":%q}`, seed, string(pad))
}

// TestTailRelocateLeafBudgetProportionalToWaste verifies the waste-proportional
// inline relocation budget: 0 below 10% (and below 25%), scaling up in [25%, 50%),
// and 16 leaves/pass when waste >= 50%.
func TestTailRelocateLeafBudgetProportionalToWaste(t *testing.T) {
	const fileEnd = uint64(8 << 20)
	cases := []struct {
		name  string
		waste uint64
		want  int
	}{
		{"zero", 0, 0},
		{"below_10pct", fileEnd * 9 / 100, 0},
		{"normal_20pct", fileEnd * 20 / 100, 0},
		{"quarter_25pct", fileEnd * 25 / 100, tailRelocateMaxLeavesBase},
		{"mid_38pct", fileEnd * 38 / 100, 5},
		{"half_50pct", fileEnd * 50 / 100, tailRelocateMaxLeavesHigh},
		{"storm_80pct", fileEnd * 80 / 100, tailRelocateMaxLeavesHigh},
	}
	for _, tc := range cases {
		if got := tailRelocateLeafBudget(tc.waste, fileEnd); got != tc.want {
			t.Fatalf("%s: tailRelocateLeafBudget(%d, %d) = %d, want %d",
				tc.name, tc.waste, fileEnd, got, tc.want)
		}
	}
}

// TestLiveTableZeroBloatUnderChurnAndDeleteStorm certifies on a real on-disk
// durable.Table (measured strictly via os.Stat().Size()) that:
//
//	(a) an 80% delete storm over the low key range (worst case, surviving 20%
//	    sit at the file tail) shrinks the real .vdb file by >= 65% purely
//	    inline without VACUUM or any background goroutine;
//	(b) 100,000 continuous overwrite/churn mutations keep .vdb size bounded;
//	(c) surviving keys remain 100% intact across Close + Open.
func TestLiveTableZeroBloatUnderChurnAndDeleteStorm(t *testing.T) {
	t.Run("DeleteStorm80PctShrinks65PctInline", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "delete_storm.vdb")
		tbl := openBloatCertTable(t, path)

		const totalDocs = 3000
		doc := makeBloatCertDoc(1)
		for i := range totalDocs {
			key := fmt.Appendf(nil, "k-%06d", i)
			if _, err := tbl.Put(key, doc); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		beforeInfo, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		beforeSize := beforeInfo.Size()

		// Delete the LOW 80% of keys so surviving 20% pin the high file tail.
		const delDocs = 2400
		for i := range delDocs {
			key := fmt.Appendf(nil, "k-%06d", i)
			if _, err := tbl.Delete(key); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		afterFlush1, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		// Allow a second inline checkpoint boundary if pending retirements lift on flush 2.
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		afterInfo, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		afterSize := afterInfo.Size()
		shrinkPct := 100.0 * float64(beforeSize-afterSize) / float64(beforeSize)
		t.Logf("80%% delete storm: before=%d B | flush1=%d B | flush2=%d B | shrink=%.2f%%",
			beforeSize, afterFlush1.Size(), afterSize, shrinkPct)
		if shrinkPct < 65.0 {
			t.Fatalf("inline shrink %.2f%% < required 65.00%% (before=%d after=%d)",
				shrinkPct, beforeSize, afterSize)
		}

		// Verify all surviving 600 keys remain readable after Close + Open.
		if err := tbl.Close(); err != nil {
			t.Fatal(err)
		}
		rf, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer rf.Close()
		reopened, err := Open(rf, Options{
			Durability:         DurabilityBufferedVisible,
			Backend:            BackendPortable,
			CheckpointStrength: CheckpointFilesystem,
			InlineValueBytes:   512,
			MaxDocumentBytes:   4096,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		for i := range totalDocs {
			key := fmt.Appendf(nil, "k-%06d", i)
			ok, err := reopened.ContainsKey(key)
			if err != nil {
				t.Fatalf("ContainsKey(%s): %v", key, err)
			}
			want := i >= delDocs
			if ok != want {
				t.Fatalf("key %s present=%v want %v", key, ok, want)
			}
		}
	})

	t.Run("ContinuousChurn100kBounded", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "churn_100k.vdb")
		tbl := openBloatCertTable(t, path)

		const workingSet = 1000
		const totalOps = 100_000
		docs := [4][]byte{
			makeBloatCertDoc(10),
			makeBloatCertDoc(11),
			makeBloatCertDoc(12),
			makeBloatCertDoc(13),
		}
		for i := range workingSet {
			key := fmt.Appendf(nil, "c-%06d", i)
			if _, err := tbl.Put(key, docs[0]); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		initInfo, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		initSize := initInfo.Size()

		var peakSize int64 = initSize
		for op := range totalOps {
			key := fmt.Appendf(nil, "c-%06d", op%workingSet)
			if _, err := tbl.Put(key, docs[(op/workingSet)&3]); err != nil {
				t.Fatal(err)
			}
			if (op+1)%25_000 == 0 {
				if err := tbl.Flush(); err != nil {
					t.Fatal(err)
				}
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if info.Size() > peakSize {
					peakSize = info.Size()
				}
				t.Logf("churn op=%d: size=%d B (%.2fx initial)",
					op+1, info.Size(), float64(info.Size())/float64(initSize))
			}
		}
		finalInfo, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		finalSize := finalInfo.Size()
		ratio := float64(finalSize) / float64(initSize)
		t.Logf("100k churn complete: init=%d B | peak=%d B | final=%d B (%.2fx init)",
			initSize, peakSize, finalSize, ratio)
		// 100k overwrites (100x working set!) must stay tightly bounded (no runaway bloat).
		if ratio > 3.5 {
			t.Fatalf("100k churn bloated file to %.2fx initial (%d B -> %d B)",
				ratio, initSize, finalSize)
		}
	})
}

func BenchmarkLiveTableNormalWorkload(b *testing.B) {
	path := filepath.Join(b.TempDir(), "normal_bench.vdb")
	tbl := openBloatCertTable(b, path)
	doc := makeBloatCertDoc(42)
	const prefill = 1000
	for i := range prefill {
		key := fmt.Appendf(nil, "n-%06d", i)
		if _, err := tbl.Put(key, doc); err != nil {
			b.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := range b.N {
		key := fmt.Appendf(nil, "n-%06d", i%prefill)
		if _, err := tbl.Put(key, doc); err != nil {
			b.Fatal(err)
		}
		if (i+1)%256 == 0 {
			if err := tbl.Flush(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
