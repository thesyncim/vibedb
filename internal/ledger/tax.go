package ledger

import (
	"errors"
	"math"
)

// ErrInvalidConfig reports invalid tax or capacity parameters passed to New.
var ErrInvalidConfig = errors.New("ledger: invalid config")

// Config defines the explicit deamortized maintenance tax policy.
//
// Stability invariant: TaxRateTau >= DebtGenPerWrite * RetireCostPerDebt (τ ≥ g·ρ).
// When the invariant holds, every commit spends at most τ·writeBytes (capped at
// MaxCommitTaxBytes when non-zero) on oldest-deadline unpinned debt, keeping
// ActiveDebtBytes bounded by MaxDebtBytes and worst-case commit I/O bounded by
// (1 + τ)·writeBytes.
type Config struct {
	TaxRateTau        float64 // τ: maintenance I/O bytes per commit write byte
	MaxDebtBytes      uint64  // D_max: target upper bound on reclaimable unpinned debt
	DebtGenPerWrite   float64 // g: expected debt bytes generated per commit write byte
	RetireCostPerDebt float64 // ρ: I/O bytes required to retire one debt byte
	MaxCommitTaxBytes uint64  // optional hard per-commit cap (0 = no extra cap)
	InitialCapacity   int     // preallocated entry slab capacity (default 1024)
}

// DefaultConfig returns a balanced policy satisfying τ ≥ g·ρ.
func DefaultConfig() Config {
	return Config{
		TaxRateTau:        1.2,
		MaxDebtBytes:      64 << 20, // 64 MiB
		DebtGenPerWrite:   1.0,
		RetireCostPerDebt: 1.0,
		InitialCapacity:   1024,
	}
}

// Validate checks that c contains finite, non-negative parameters.
func (c Config) Validate() error {
	if math.IsNaN(c.TaxRateTau) || math.IsInf(c.TaxRateTau, 0) || c.TaxRateTau < 0 {
		return ErrInvalidConfig
	}
	if math.IsNaN(c.DebtGenPerWrite) || math.IsInf(c.DebtGenPerWrite, 0) || c.DebtGenPerWrite < 0 {
		return ErrInvalidConfig
	}
	if math.IsNaN(c.RetireCostPerDebt) || math.IsInf(c.RetireCostPerDebt, 0) || c.RetireCostPerDebt < 0 {
		return ErrInvalidConfig
	}
	if c.InitialCapacity < 0 {
		return ErrInvalidConfig
	}
	return nil
}

// InvariantHolds reports whether τ ≥ g·ρ holds under c.
func (c Config) InvariantHolds() bool {
	if c.Validate() != nil {
		return false
	}
	return c.TaxRateTau+1e-12 >= c.DebtGenPerWrite*c.RetireCostPerDebt
}

// CommitBudget returns the maximum maintenance I/O bytes charged to a commit
// writing writeBytes.
func (c Config) CommitBudget(writeBytes uint64) uint64 {
	if writeBytes == 0 || c.TaxRateTau <= 0 {
		return 0
	}
	raw := math.Floor(c.TaxRateTau * float64(writeBytes))
	var budget uint64
	if raw >= float64(math.MaxUint64) {
		budget = math.MaxUint64
	} else {
		budget = uint64(raw)
	}
	if c.MaxCommitTaxBytes > 0 && budget > c.MaxCommitTaxBytes {
		budget = c.MaxCommitTaxBytes
	}
	return budget
}

// CommitTaxResult summarizes maintenance work executed and backpressure state
// after RecordCommit or Maintain.
type CommitTaxResult struct {
	BudgetBytes     uint64
	IOSpent         uint64
	RetiredBytes    uint64
	RetiredCount    int
	ActiveDebtBytes uint64
	PinnedDebtBytes uint64
	DelayBytes      uint64
	OverBudget      bool
}

// Stats is a snapshot of cumulative ledger metrics.
type Stats struct {
	ActiveDebtBytes          uint64
	PinnedDebtBytes          uint64
	MaxObservedDebtBytes     uint64
	MaxObservedCommitIORatio float64
	TotalBackpressureEvents  uint64
	TotalRetiredBytes        uint64
	TotalIOSpent             uint64
	TotalCommits             uint64
	ActiveEntries            uint64
	PinnedEntries            uint64
	ClassActive              [ClassCount]uint64
	ClassPinned              [ClassCount]uint64
}
