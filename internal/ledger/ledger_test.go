package ledger

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func percentileU64(sorted []uint64, p float64) uint64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func TestLedgerInvariantSimulation100kCommits(t *testing.T) {
	const (
		totalCommits = 100_000
		tau          = 1.25
		g            = 1.0
		rho          = 1.0
		maxDebt      = uint64(512 << 10) // 512 KiB D_max bound
	)
	cfg := Config{
		TaxRateTau:        tau,
		MaxDebtBytes:      maxDebt,
		DebtGenPerWrite:   g,
		RetireCostPerDebt: rho,
		InitialCapacity:   4096,
	}
	if !cfg.InvariantHolds() {
		t.Fatalf("expected invariant tau >= g*rho to hold")
	}
	l, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewPCG(42, 2026))
	taxBytes := make([]uint64, totalCommits)
	var nextID uint64 = 1
	var pinnedID uint64
	retireFn := func(_ Class, _ uint64, budget uint64) (retired uint64, ioSpent uint64) {
		// Exact cost rho = 1.0 I/O byte per retired debt byte.
		return budget, budget
	}

	for c := range totalCommits {
		var writeBytes uint64
		var id uint64
		class := Class(c % int(ClassCount))
		switch {
		case c < 25_000:
			// Phase 1: Steady writes.
			writeBytes = 4096
			id = nextID
			nextID++
		case c < 50_000:
			// Phase 2: Bursty writes (alternating 16 KiB bursts and 1 KiB lulls).
			if (c/200)%2 == 0 {
				writeBytes = 16384
			} else {
				writeBytes = 1024
			}
			id = nextID
			nextID++
		case c < 75_000:
			// Phase 3: Zipf-like hot-key overwrites (idempotent upsert pressure).
			writeBytes = 4096
			if rng.IntN(10) < 8 {
				id = uint64(1 + rng.IntN(32))
			} else {
				id = nextID
				nextID++
			}
		default:
			// Phase 4: Long-lived snapshot pinning one large obsolete MVCC chain.
			writeBytes = 4096
			if c == 75_000 {
				pinnedID = 9_999_999
				l.ReportDebt(ClassMVCCHorizon, pinnedID, 2<<20, uint64(c))
				if !l.PinDebt(ClassMVCCHorizon, pinnedID) {
					t.Fatalf("failed to pin MVCC debt")
				}
				if l.PinnedDebtBytes() != 2<<20 {
					t.Fatalf("PinnedDebtBytes=%d want %d", l.PinnedDebtBytes(), 2<<20)
				}
				if l.ActiveDebtBytes() > maxDebt {
					t.Fatalf("pinned debt leaked into ActiveDebtBytes: %d", l.ActiveDebtBytes())
				}
			}
			if c == 95_000 {
				if !l.UnpinDebt(ClassMVCCHorizon, pinnedID) {
					t.Fatalf("failed to unpin MVCC debt")
				}
				if l.PinnedDebtBytes() != 0 {
					t.Fatalf("expected PinnedDebtBytes=0 after unpin, got %d", l.PinnedDebtBytes())
				}
			}
			id = nextID
			nextID++
		}

		// Generate debt equal to g * writeBytes (skip overwrite inflation if existing < new).
		debtGen := uint64(math.Round(g * float64(writeBytes)))
		l.ReportDebt(class, id, debtGen, uint64(c))

		res := l.RecordCommit(writeBytes, retireFn)
		taxBytes[c] = res.IOSpent

		// Hard bound 1: worst-case commit I/O <= (1 + tau) * writeBytes.
		maxAllowedIO := float64(writeBytes) * (1.0 + tau)
		if float64(writeBytes+res.IOSpent) > maxAllowedIO+1e-6 {
			t.Fatalf("commit %d exceeded I/O bound: got %d want <= %.1f", c, writeBytes+res.IOSpent, maxAllowedIO)
		}
		// Hard bound 2: before unpinning the 2 MiB snapshot entry at c=95000,
		// reclaimable ActiveDebtBytes must stay strictly <= D_max.
		if c < 95_000 && res.ActiveDebtBytes > maxDebt {
			t.Fatalf("commit %d violated D_max: active=%d > max=%d", c, res.ActiveDebtBytes, maxDebt)
		}
	}

	// Idle maintenance hook drains all remaining debt (including unpinned 2 MiB entry) to 0.
	l.Maintain(math.MaxUint64, retireFn)
	if l.ActiveDebtBytes() != 0 || l.PinnedDebtBytes() != 0 {
		t.Fatalf("Maintain did not drain debt: active=%d pinned=%d", l.ActiveDebtBytes(), l.PinnedDebtBytes())
	}

	st := l.Stats()
	slices.Sort(taxBytes)
	t.Logf("100k commits (tau=%.2f, g=%.2f, rho=%.2f): max_active=%d B, max_io_ratio=%.4f (bound %.2f), retired=%d B, backpressure=%d",
		tau, g, rho, st.MaxObservedDebtBytes, st.MaxObservedCommitIORatio, 1.0+tau, st.TotalRetiredBytes, st.TotalBackpressureEvents)
	t.Logf("commit tax bytes: p50=%d p99=%d p99.9=%d max=%d",
		percentileU64(taxBytes, 0.50),
		percentileU64(taxBytes, 0.99),
		percentileU64(taxBytes, 0.999),
		taxBytes[len(taxBytes)-1],
	)
}

func TestLedgerBackpressureWhenUnderTaxed(t *testing.T) {
	cfg := Config{
		TaxRateTau:        0.5, // violates tau >= g*rho (0.5 < 1.0)
		MaxDebtBytes:      64 << 10,
		DebtGenPerWrite:   1.0,
		RetireCostPerDebt: 1.0,
		InitialCapacity:   256,
	}
	if cfg.InvariantHolds() {
		t.Fatalf("expected invariant to fail when tau < g*rho")
	}
	l, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	retireFn := func(_ Class, _ uint64, budget uint64) (uint64, uint64) {
		return budget, budget
	}
	sawBackpressure := false
	for c := range 100 {
		l.ReportDebt(ClassDeltaFold, uint64(c+1), 4096, uint64(c))
		res := l.RecordCommit(4096, retireFn)
		if res.OverBudget && res.DelayBytes > 0 {
			sawBackpressure = true
		}
	}
	if !sawBackpressure {
		t.Fatalf("expected deterministic backpressure when tau < g*rho")
	}
	if l.Stats().TotalBackpressureEvents == 0 {
		t.Fatalf("expected TotalBackpressureEvents > 0")
	}
}

func TestLedgerOrderingUpsertAndZeroProgress(t *testing.T) {
	l, err := New(Config{
		TaxRateTau:        2.0,
		MaxDebtBytes:      1 << 20,
		DebtGenPerWrite:   1.0,
		RetireCostPerDebt: 1.0,
		InitialCapacity:   64,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Out-of-order deadlines and tie-break by (deadline, class, id).
	l.ReportDebt(ClassIndexMerge, 2, 100, 50)
	l.ReportDebt(ClassDeltaFold, 1, 100, 50)  // earlier class at same deadline
	l.ReportDebt(ClassTailShrink, 9, 100, 10) // oldest deadline
	l.ReportDebt(ClassLeafCoalesce, 5, 100, 120)
	// Update existing entry's deadline earlier and bytes larger.
	l.ReportDebt(ClassLeafCoalesce, 5, 250, 5)
	// Zero bytes removes entry cleanly.
	l.ReportDebt(ClassTailShrink, 9, 0, 10)

	var order []uint64
	l.Maintain(10_000, func(_ Class, id uint64, budget uint64) (uint64, uint64) {
		order = append(order, id)
		return budget, 10
	})
	want := []uint64{5, 1, 2}
	if !slices.Equal(order, want) {
		t.Fatalf("retire order=%v want %v", order, want)
	}

	// Zero-progress retireFn must terminate immediately without losing debt.
	l.ReportDebt(ClassDeltaFold, 77, 500, 1)
	res := l.Maintain(1000, func(_ Class, _ uint64, _ uint64) (uint64, uint64) {
		return 0, 0
	})
	if res.RetiredBytes != 0 || l.ActiveDebtBytes() != 500 {
		t.Fatalf("zero-progress retire mutated debt: res=%+v active=%d", res, l.ActiveDebtBytes())
	}
	if _, ok := l.Lookup(ClassDeltaFold, 77); !ok {
		t.Fatalf("expected entry 77 to remain tracked")
	}
	if _, err := New(Config{TaxRateTau: -1}); err != ErrInvalidConfig {
		t.Fatalf("expected ErrInvalidConfig for negative tau, got %v", err)
	}
}

func TestLedgerZeroAllocsWarm(t *testing.T) {
	l, err := New(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	retireFn := func(_ Class, _ uint64, budget uint64) (uint64, uint64) {
		return budget, budget
	}
	var seq uint64
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"ReportDebt_upsert", func() {
			l.ReportDebt(ClassDeltaFold, 1, 4096, 100)
		}},
		{"RecordCommit_cycle", func() {
			seq++
			l.ReportDebt(ClassDeltaFold, seq, 1024, seq)
			_ = l.RecordCommit(1024, retireFn)
		}},
		{"Maintain_cycle", func() {
			seq++
			l.ReportDebt(ClassLeafCoalesce, seq, 1024, seq)
			_ = l.Maintain(1024, retireFn)
		}},
	} {
		for range 10 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(200, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkLedgerReportDebt(b *testing.B) {
	l, err := New(Config{
		TaxRateTau:        1.2,
		MaxDebtBytes:      1 << 30,
		DebtGenPerWrite:   1.0,
		RetireCostPerDebt: 1.0,
		InitialCapacity:   4096,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		id := uint64(i & 2047)
		l.ReportDebt(Class(i%int(ClassCount)), id, uint64(4096+(i&255)), uint64(i))
	}
}

func BenchmarkLedgerRecordCommit(b *testing.B) {
	l, err := New(Config{
		TaxRateTau:        1.2,
		MaxDebtBytes:      1 << 30,
		DebtGenPerWrite:   1.0,
		RetireCostPerDebt: 1.0,
		InitialCapacity:   4096,
	})
	if err != nil {
		b.Fatal(err)
	}
	retireFn := func(_ Class, _ uint64, budget uint64) (uint64, uint64) {
		return budget, budget
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		l.ReportDebt(Class(i%int(ClassCount)), uint64(i+1), 4096, uint64(i))
		_ = l.RecordCommit(4096, retireFn)
	}
}
