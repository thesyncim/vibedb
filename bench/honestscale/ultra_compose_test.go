package honestscale

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/compose"
	"github.com/thesyncim/vibedb/internal/sim"
)

func buildHonestUltraFixture(rows int) (compose.Config, [][]uint64) {
	cfg := compose.Config{
		Rows:        rows,
		ColWidths:   []uint8{16, 16, 16, 8},
		CacheBytes:  64 << 10,
		WALCapBytes: 2 << 20,
		WELCapacity: max(rows, 1024),
	}
	cols := make([][]uint64, 4)
	for c := range 4 {
		cols[c] = make([]uint64, rows)
	}
	for r := range rows {
		sub := uint64(100 + (r*17)%10000)
		tax := sub / 10
		tot := sub + tax
		cols[0][r] = sub
		cols[1][r] = tax
		cols[2][r] = tot
		cols[3][r] = uint64(r % 16)
	}
	return cfg, cols
}

// BenchmarkUltraComposeFullStack measures the composed WEL1+CWL1+IPM1+MBS1+MVB1+CPC1+BFF1+FRL1
// engine honestly end-to-end: WAL B/tx, disk B/row, bloat %, cache miss ratio,
// Get/Update/Scan/Flush latency, and FRL1 cold archive compression ratio.
func BenchmarkUltraComposeFullStack(b *testing.B) {
	const rows = 16_384
	cfg, cols := buildHonestUltraFixture(rows)
	disk := sim.NewDisk(4 << 20)
	eng, err := compose.NewUltraEngine(cfg, cols, disk)
	if err != nil {
		b.Fatal(err)
	}

	// Measure realistic hot-key + no-op update batch (WEL1 + CWL1).
	const batchOps = 2000
	const hotKeys = 200
	for i := range batchOps {
		r := i % hotKeys
		if i%4 == 0 {
			// Idempotent ORM no-op.
			same := []uint64{cols[0][r], cols[1][r], cols[2][r], cols[3][r]}
			_, _ = eng.Update(r, same)
			continue
		}
		sub := uint64(500 + (i*13)%9000)
		_, _ = eng.Update(r, []uint64{sub, sub / 10, sub + sub/10, uint64(r % 16)})
	}
	fst, err := eng.Flush(disk)
	if err != nil {
		b.Fatal(err)
	}
	_, _ = eng.AdvanceHorizon(eng.Stats(disk).CommitTS)
	rawArch, archB, _, err := eng.ArchiveCold()
	if err != nil {
		b.Fatal(err)
	}
	st := eng.Stats(disk)

	// Probe 10,000 non-existent keys for honest BFF1 short-circuit stats.
	for k := uint64(rows); k < uint64(rows+10_000); k++ {
		_, _ = eng.GetAt(k, st.CommitTS)
	}
	stAfterProbe := eng.Stats(disk)
	pageDst := make([]byte, 4096)
	for i := range 2000 {
		pageDst, _, _ = eng.ReadPageInto(pageDst[:0], uint64(i%((st.LeafBytes+4095)/4096)), disk)
	}
	stCache := eng.Stats(disk)
	cacheMissRate := 0.0
	if stCache.CacheReads > 0 {
		cacheMissRate = 100.0 * float64(stCache.DiskMisses) / float64(stCache.CacheReads)
	}

	b.Logf("FULL-STACK AUDIT (%d rows, %d cols):", rows, len(cfg.ColWidths))
	b.Logf("  WEL1 submitted=%d noOp=%d hotCollapsed=%d rawFull=%d B -> WEL=%d B (%.2fx)",
		st.WEL.Submitted, st.WEL.NoOpElided, st.WEL.HotCollapsed, st.WEL.RawFullRowBytes,
		fst.WELBytes, float64(st.WEL.RawFullRowBytes)/float64(max(fst.WELBytes, 1)))
	b.Logf("  CWL1 batch: dirty=%d raw=%d B -> CWL=%d B (%.2f B/submitted-tx, %.2f B/dirty-row)",
		fst.DirtyRows, fst.RawWALBytes, fst.CWLBytes,
		float64(fst.CWLBytes)/float64(batchOps),
		float64(fst.CWLBytes)/float64(max(fst.DirtyRows, 1)))
	b.Logf("  IPM1 leaf=%d B (%.2f B/row) | bloat=%.3f%% | MVB1 hdr=%d B",
		st.LeafBytes, float64(st.LeafBytes)/float64(rows), st.BloatPct, st.MVCC.HeaderBytes)
	b.Logf("  CPC1 cache: budget=%d B hotHits=%d warmHits=%d diskMisses=%d (%.2f%% miss)",
		stCache.Cache.BudgetBytes, stCache.Cache.HotHits, stCache.Cache.WarmHits, stCache.DiskMisses, cacheMissRate)
	b.Logf("  BFF1 filter: %.2f b/key | miss short-circuits=%d/10000",
		stAfterProbe.BFFBitsPerKey, stAfterProbe.FilterMisses)
	b.Logf("  FRL1 cold archive: raw=%d B -> archive=%d B (%.2fx)",
		rawArch, archB, float64(rawArch)/float64(archB))

	b.Run("Get_Hit", func(b *testing.B) {
		ts := eng.Stats(disk).CommitTS
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_, _ = eng.GetAt(uint64(i%rows), ts)
		}
	})
	b.Run("Get_Miss_BFF1", func(b *testing.B) {
		ts := eng.Stats(disk).CommitTS
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_, _ = eng.GetAt(uint64(rows+i), ts)
		}
	})
	b.Run("Update_InPlace_IPM1_WEL1", func(b *testing.B) {
		upd := []uint64{1000, 100, 1100, 3}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			sub := uint64(1000 + (i & 1))
			upd[0], upd[1], upd[2] = sub, sub/10, sub+sub/10
			_, _ = eng.Update(i%rows, upd)
			if (i+1)%256 == 0 {
				_, _ = eng.AdvanceHorizon(eng.Stats(disk).CommitTS)
			}
		}
	})
	b.Run("Scan_MBS1_ZoneMap", func(b *testing.B) {
		var dst []uint32
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, _ = eng.ScanBetweenInto(500, 1000, dst[:0])
		}
	})
	b.Run("ScanSum_MVB1", func(b *testing.B) {
		ts := eng.Stats(disk).CommitTS
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = eng.ScanSumAt(ts)
		}
	})
}
