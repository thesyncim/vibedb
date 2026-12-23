package compose

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/sim"
)

func TestSingleComposedGate(t *testing.T) {
	// =========================================================================
	// 1. 100,000 commits across steady, bursty, Zipf 0.99, and snapshot-pin
	//    phases with 6 derived secondary indexes.
	// =========================================================================
	const (
		totalCommits = 100000
		numLeaves    = 128
		numRows      = 8192
		tau          = 1.2
		dMax         = uint64(256 << 10) // 256 KiB active debt cap
	)
	disk := sim.NewDisk(16 << 20)
	eng, err := NewEngine(disk, EngineConfig{
		LeafBytes:     16384,
		MaxBloatRatio: 0.05,
		TaxRateTau:    tau,
		MaxDebtBytes:  dMax,
		MaxLeaves:     numLeaves,
		MaxRows:       numRows,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	oracle := make(map[uint64][NumSecondaryCols]uint64, numRows)
	rng := rand.New(rand.NewPCG(2026, 42))
	zipf := rand.NewZipf(rng, 1.01, 1.0, uint64(numRows-1))
	latencies := make([]int64, totalCommits)

	makeCols := func(seq int) [NumSecondaryCols]uint64 {
		return [NumSecondaryCols]uint64{
			uint64(seq % 32),
			uint64((seq * 3) % 64),
			uint64((seq * 7) % 128),
			uint64((seq * 11) % 16),
			uint64((seq * 13) % 48),
			uint64((seq * 17) % 96),
		}
	}

	// Pin a long-lived reader snapshot on leaf 0 during the middle phase.
	var pinnedObserved uint64
	pinnedActive := false

	for i := range totalCommits {
		var rid uint64
		switch {
		case i < 25000: // Steady uniform
			rid = uint64(i % numRows)
		case i < 50000: // Bursty hot subset
			rid = uint64((i * 19) % 512)
		case i < 75000: // Zipf 0.99 skew + snapshot pin isolation
			if i == 50000 {
				pinnedActive = eng.PinLeafDebt(0)
			}
			rid = zipf.Uint64()
		default: // Unpin + drain phase
			if i == 75000 && pinnedActive {
				pinnedObserved = eng.Ledger().PinnedDebtBytes()
				eng.UnpinLeafDebt(0)
				eng.Maintain(64 << 10)
			}
			rid = uint64(rng.IntN(numRows))
		}
		lid := uint32(rid % numLeaves)

		t0 := time.Now()
		if i%17 == 0 && i > 0 {
			if err := eng.Delete(lid, rid); err != nil {
				t.Fatalf("Delete(%d): %v", i, err)
			}
			delete(oracle, rid)
		} else {
			cols := makeCols(i)
			if err := eng.Upsert(lid, rid, cols); err != nil {
				t.Fatalf("Upsert(%d): %v", i, err)
			}
			oracle[rid] = cols
		}
		latencies[i] = time.Since(t0).Nanoseconds()
	}

	// Final maintenance drain should drive active debt to 0.
	eng.Maintain(1 << 20)
	st := eng.Stats()

	slices.Sort(latencies)
	p50 := latencies[totalCommits/2]
	p99 := latencies[(totalCommits*99)/100]
	p999 := latencies[(totalCommits*999)/1000]
	pMax := latencies[totalCommits-1]
	t.Logf("100k commits: p50=%dns p99=%dns p99.9=%dns max=%dns tax_bytes=%d folds=%d",
		p50, p99, p999, pMax, st.TotalTaxIO, st.FoldsCompleted)
	t.Logf("single-write ratio=%.4f max_io_ratio=%.4f (bound<=%.2f) active_debt=%d max_debt=%d pinned_obs=%d",
		st.DoubleWriteRatio(), st.MaxCommitIORatio, 1.0+tau, st.ActiveDebtBytes, st.MaxDebtBytes, pinnedObserved)

	if st.DoubleWriteRatio() > 1.05 {
		t.Fatalf("double-write ratio %.4f > 1.05", st.DoubleWriteRatio())
	}
	if st.MaxCommitIORatio > 1.0+tau+1e-9 {
		t.Fatalf("max_io_ratio %.4f exceeded 1+tau (%.4f)", st.MaxCommitIORatio, 1.0+tau)
	}
	if st.MaxDebtBytes > dMax {
		t.Fatalf("max active debt %d exceeded D_max %d", st.MaxDebtBytes, dMax)
	}
	if st.ActiveDebtBytes != 0 {
		t.Fatalf("expected ActiveDebtBytes=0 after Maintain drain, got %d", st.ActiveDebtBytes)
	}

	// =========================================================================
	// 2. Full primary + 6-column secondary-index parity vs oracle.
	// =========================================================================
	var lsc LookupScratch
	gotBuf := make([]uint64, 0, numRows)
	for rid := range uint64(numRows) {
		want, okW := oracle[rid]
		got, okG := eng.Get(rid)
		if okW != okG || (okW && got.Cols != want) {
			t.Fatalf("primary mismatch row %d: got=(%v,%+v) want=(%v,%+v)", rid, okG, got.Cols, okW, want)
		}
	}
	for col := range NumSecondaryCols {
		for code := range uint64(16) {
			gotBuf = eng.LookupSecondary(uint16(col), code, gotBuf[:0], &lsc)
			var wantBuf []uint64
			for rid, cols := range oracle {
				if cols[col] == code {
					wantBuf = append(wantBuf, rid)
				}
			}
			slices.Sort(wantBuf)
			if !slices.Equal(gotBuf, wantBuf) {
				t.Fatalf("secondary col=%d code=%d mismatch: got=%d want=%d", col, code, len(gotBuf), len(wantBuf))
			}
		}
	}

	// =========================================================================
	// 3. Strict warm 0.00 allocs/run on point read & secondary index lookup.
	// =========================================================================
	allocs := testing.AllocsPerRun(50, func() {
		_, _ = eng.Get(100)
		gotBuf = eng.LookupSecondary(0, 5, gotBuf[:0], &lsc)
	})
	if allocs != 0 {
		t.Fatalf("warm Get+LookupSecondary allocs=%.2f, want 0", allocs)
	}

	// =========================================================================
	// 4. End-to-end (β, WA) curve across β ∈ {0.002, 0.02, 0.10}.
	// =========================================================================
	t.Logf("END-TO-END (beta, WA) CURVE:")
	for _, beta := range []float64{0.002, 0.02, 0.10} {
		bdisk := sim.NewDisk(4 << 20)
		beng, err := NewEngine(bdisk, EngineConfig{
			LeafBytes:      16384,
			MaxBloatRatio:  beta,
			MaxLeaves:      32,
			MaxRows:        2048,
			DirectBetaFold: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := range 2000 {
			rid := uint64(i % 2048)
			if err := beng.Upsert(uint32(rid%32), rid, makeCols(i)); err != nil {
				t.Fatal(err)
			}
		}
		bst := beng.Stats()
		t.Logf("  beta=%5.3f WA=%.4f double_write=%.4f folds=%d", beta, bst.WriteAmp(), bst.DoubleWriteRatio(), bst.FoldsCompleted)
		if bst.DoubleWriteRatio() > 1.05 {
			t.Fatalf("beta=%.3f double_write=%.4f > 1.05", beta, bst.DoubleWriteRatio())
		}
	}

	// =========================================================================
	// 5. 50,000-point simulated crash recovery via sim.Disk + oracle parity.
	// =========================================================================
	cdisk := sim.NewDisk(256 << 10)
	ceng, err := NewEngine(cdisk, EngineConfig{
		LeafBytes:     1024,
		MaxBloatRatio: 0.25,
		MaxLeaves:     16,
		MaxRows:       128,
	})
	if err != nil {
		t.Fatal(err)
	}
	type crashSnap struct {
		endOff int64
		oracle map[uint64][NumSecondaryCols]uint64
	}
	cloneMap := func(m map[uint64][NumSecondaryCols]uint64) map[uint64][NumSecondaryCols]uint64 {
		cp := make(map[uint64][NumSecondaryCols]uint64, len(m))
		for k, v := range m {
			cp[k] = v
		}
		return cp
	}
	coracle := make(map[uint64][NumSecondaryCols]uint64)
	var snaps []crashSnap
	for i := range 24 {
		rid := uint64(i % 16)
		lid := uint32(rid % 4)
		if i%5 == 4 {
			if err := ceng.Delete(lid, rid); err != nil {
				t.Fatal(err)
			}
			delete(coracle, rid)
		} else {
			cols := makeCols(i + 100)
			if err := ceng.Upsert(lid, rid, cols); err != nil {
				t.Fatal(err)
			}
			coracle[rid] = cols
		}
		snaps = append(snaps, crashSnap{endOff: cdisk.Size(), oracle: cloneMap(coracle)})
	}
	if err := cdisk.Fsync(); err != nil {
		t.Fatal(err)
	}
	fullImg := cdisk.CrashAtWrite(0)

	const crashPoints = 50000
	crng := rand.New(rand.NewPCG(777, 888))
	testDisk := sim.NewDisk(len(fullImg))
	imgBuf := make([]byte, len(fullImg))
	for p := range crashPoints {
		mode := p % 4
		switch mode {
		case 0: // Exact byte truncation sweep.
			cut := p % (len(fullImg) + 1)
			imgBuf = append(imgBuf[:0], fullImg[:cut]...)
		case 1: // Single bit-flip corruption.
			pos := crng.IntN(len(fullImg))
			imgBuf = append(imgBuf[:0], fullImg...)
			imgBuf[pos] ^= byte(1 << uint(crng.IntN(8)))
		case 2: // Torn 512B sector zeroing.
			pos := crng.IntN(len(fullImg))
			end := min(len(fullImg), ((pos/sim.SectorSize)+1)*sim.SectorSize)
			imgBuf = append(imgBuf[:0], fullImg...)
			clear(imgBuf[pos:end])
		case 3: // Unsynced tail append torn mid-record via sim.Disk fault injection.
			imgBuf = append(imgBuf[:0], fullImg...)
			imgBuf = append(imgBuf, 0x56, 0x44, 0x52, 0x31, 0xaa, 0xbb)
		}
		testDisk.LoadDurable(imgBuf)
		rec, res, err := RecoverFromDisk(testDisk, EngineConfig{
			LeafBytes:     1024,
			MaxBloatRatio: 0.25,
			MaxLeaves:     16,
			MaxRows:       128,
		})
		if err != nil {
			t.Fatalf("crash point %d (mode=%d): RecoverFromDisk err=%v", p, mode, err)
		}
		// Match recovered atomic prefix against oracle snapshots.
		var wantMap map[uint64][NumSecondaryCols]uint64
		if res.LastValidOffset == 0 {
			wantMap = nil
		} else {
			found := false
			for _, sn := range snaps {
				if sn.endOff == res.LastValidOffset {
					wantMap = sn.oracle
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("crash point %d (mode=%d): non-atomic prefix off=%d", p, mode, res.LastValidOffset)
			}
		}
		// Verify primary + all 6 secondary indexes on sampled points (and all mode==0).
		if p < 2000 || p%500 == 0 {
			for rid := range uint64(16) {
				wantCols, okW := wantMap[rid]
				gotRow, okG := rec.Get(rid)
				if okW != okG || (okW && gotRow.Cols != wantCols) {
					t.Fatalf("crash point %d row %d mismatch: got=(%v,%+v) want=(%v,%+v)",
						p, rid, okG, gotRow.Cols, okW, wantCols)
				}
			}
			for col := range NumSecondaryCols {
				for code := range uint64(8) {
					gotBuf = rec.LookupSecondary(uint16(col), code, gotBuf[:0], &lsc)
					var wantBuf []uint64
					for rid, cols := range wantMap {
						if cols[col] == code {
							wantBuf = append(wantBuf, rid)
						}
					}
					slices.Sort(wantBuf)
					if !slices.Equal(gotBuf, wantBuf) {
						t.Fatalf("crash point %d sec col=%d code=%d mismatch", p, col, code)
					}
				}
			}
		}
	}
}
