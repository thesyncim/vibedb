package rf3bench

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultSoakSeed               = uint64(0x51a7f00d12345678)
	DefaultSoakInitialRanges      = 16
	DefaultSoakWorkers            = 8
	DefaultSoakInitialBalance     = int64(10_000)
	DefaultSoakRecoveryTimeout    = 20 * time.Second
	DefaultSoakMaxGoroutineGrowth = 64
	DefaultSoakMaxHeapGrowthBytes = uint64(256 << 20)
	DefaultSoakMaxDiskGrowthBytes = uint64(512 << 20)
)

var (
	// ErrSoakConfig reports an invalid soak configuration.
	ErrSoakConfig = errors.New("rf3bench: invalid soak configuration")
	// ErrSoakInvariantViolation reports a zero-tolerance data or conservation invariant failure.
	ErrSoakInvariantViolation = errors.New("rf3bench: soak invariant violation")
	// ErrSoakLeakDetected reports unbounded goroutine or heap growth past configured bounds.
	ErrSoakLeakDetected = errors.New("rf3bench: soak resource leak detected")
	// ErrSoakSpaceBoundExceeded reports on-disk growth or space-amplification past configured bounds.
	ErrSoakSpaceBoundExceeded = errors.New("rf3bench: soak disk space bound exceeded")
	// ErrSoakRecoveryTimeout reports that the cluster failed to regain quorum/liveness within RecoveryTimeout.
	ErrSoakRecoveryTimeout = errors.New("rf3bench: soak cluster recovery timeout")
)

// SoakConfig configures a deterministic multi-range RF3 chaos & endurance soak run.
type SoakConfig struct {
	Duration             time.Duration `json:"duration"`
	Warmup               time.Duration `json:"warmup"`
	InitialRanges        int           `json:"initial_ranges"`
	MaxRanges            int           `json:"max_ranges"`
	Workers              int           `json:"workers"`
	Accounts             int           `json:"accounts"`
	Customers            int           `json:"customers"`
	InitialBalance       int64         `json:"initial_balance"`
	Seed                 uint64        `json:"seed"`
	FaultInterval        time.Duration `json:"fault_interval"`
	SplitInterval        time.Duration `json:"split_interval"`
	BackupInterval       time.Duration `json:"backup_interval"`
	InvariantInterval    time.Duration `json:"invariant_interval"`
	SampleInterval       time.Duration `json:"sample_interval"`
	RecoveryTimeout      time.Duration `json:"recovery_timeout"`
	MaxGoroutineGrowth   int           `json:"max_goroutine_growth"`
	MaxHeapGrowthBytes   uint64        `json:"max_heap_growth_bytes"`
	MaxDiskGrowthBytes   uint64        `json:"max_disk_growth_bytes"`
	MaxDiskAmpRatio      float64       `json:"max_disk_amp_ratio,omitempty"`
	StopAfterFaultEvents int           `json:"stop_after_fault_events,omitempty"`
	FailFast             bool          `json:"fail_fast"`
	EnabledFaults        []FaultKind   `json:"enabled_faults"`
}

// DefaultSoakConfig returns a sane endurance soak configuration.
func DefaultSoakConfig() SoakConfig {
	return SoakConfig{
		Duration:           10 * time.Minute,
		Warmup:             15 * time.Second,
		InitialRanges:      DefaultSoakInitialRanges,
		MaxRanges:          DefaultSoakInitialRanges * 2,
		Workers:            DefaultSoakWorkers,
		Accounts:           DefaultSoakInitialRanges * 8,
		Customers:          DefaultSoakInitialRanges * 4,
		InitialBalance:     DefaultSoakInitialBalance,
		Seed:               DefaultSoakSeed,
		FaultInterval:      15 * time.Second,
		SplitInterval:      45 * time.Second,
		BackupInterval:     90 * time.Second,
		InvariantInterval:  20 * time.Second,
		SampleInterval:     5 * time.Second,
		RecoveryTimeout:    DefaultSoakRecoveryTimeout,
		MaxGoroutineGrowth: DefaultSoakMaxGoroutineGrowth,
		MaxHeapGrowthBytes: DefaultSoakMaxHeapGrowthBytes,
		MaxDiskGrowthBytes: DefaultSoakMaxDiskGrowthBytes,
		FailFast:           true,
		EnabledFaults:      DefaultFaultMatrix(),
	}
}

// Normalize fills defaults for zero-valued fields and validates every bound.
func (cfg SoakConfig) Normalize() (SoakConfig, error) {
	if cfg.Duration <= 0 {
		cfg.Duration = 10 * time.Second
	}
	if cfg.InitialRanges == 0 {
		cfg.InitialRanges = DefaultSoakInitialRanges
	}
	if cfg.InitialRanges < 3 || cfg.InitialRanges > 512 {
		return SoakConfig{}, fmt.Errorf("%w: initial_ranges=%d must be in [3, 512]", ErrSoakConfig, cfg.InitialRanges)
	}
	if cfg.MaxRanges == 0 {
		cfg.MaxRanges = max(cfg.InitialRanges*2, cfg.InitialRanges+16)
	}
	if cfg.MaxRanges < cfg.InitialRanges || cfg.MaxRanges > 1024 {
		return SoakConfig{}, fmt.Errorf("%w: max_ranges=%d must be in [%d, 1024]", ErrSoakConfig, cfg.MaxRanges, cfg.InitialRanges)
	}
	if cfg.Workers == 0 {
		cfg.Workers = DefaultSoakWorkers
	}
	if cfg.Workers < 1 || cfg.Workers > 256 {
		return SoakConfig{}, fmt.Errorf("%w: workers=%d must be in [1, 256]", ErrSoakConfig, cfg.Workers)
	}
	if cfg.Accounts == 0 {
		cfg.Accounts = max(cfg.InitialRanges*4, 24)
	}
	if cfg.Accounts < 4 {
		return SoakConfig{}, fmt.Errorf("%w: accounts=%d must be >= 4", ErrSoakConfig, cfg.Accounts)
	}
	if cfg.Customers == 0 {
		cfg.Customers = max(cfg.Accounts/2, 4)
	}
	if cfg.Customers < 2 {
		return SoakConfig{}, fmt.Errorf("%w: customers=%d must be >= 2", ErrSoakConfig, cfg.Customers)
	}
	if cfg.InitialBalance == 0 {
		cfg.InitialBalance = DefaultSoakInitialBalance
	}
	if cfg.InitialBalance <= 0 {
		return SoakConfig{}, fmt.Errorf("%w: initial_balance=%d must be > 0", ErrSoakConfig, cfg.InitialBalance)
	}
	if cfg.Seed == 0 {
		cfg.Seed = DefaultSoakSeed
	}
	if cfg.Warmup <= 0 {
		cfg.Warmup = min(cfg.Duration/5, 30*time.Second)
	}
	if cfg.Warmup >= cfg.Duration {
		cfg.Warmup = cfg.Duration / 4
	}
	if cfg.FaultInterval < 0 || cfg.SplitInterval < 0 || cfg.BackupInterval < 0 ||
		cfg.InvariantInterval < 0 || cfg.SampleInterval < 0 {
		return SoakConfig{}, fmt.Errorf("%w: intervals cannot be negative", ErrSoakConfig)
	}
	if cfg.FaultInterval == 0 {
		cfg.FaultInterval = max(cfg.Duration/6, 500*time.Millisecond)
	}
	if cfg.InvariantInterval == 0 {
		cfg.InvariantInterval = max(cfg.Duration/4, 500*time.Millisecond)
	}
	if cfg.SampleInterval == 0 {
		cfg.SampleInterval = max(cfg.Duration/10, 250*time.Millisecond)
	}
	if cfg.RecoveryTimeout <= 0 {
		cfg.RecoveryTimeout = DefaultSoakRecoveryTimeout
	}
	if cfg.MaxGoroutineGrowth <= 0 {
		cfg.MaxGoroutineGrowth = DefaultSoakMaxGoroutineGrowth
	}
	if cfg.MaxHeapGrowthBytes == 0 {
		cfg.MaxHeapGrowthBytes = DefaultSoakMaxHeapGrowthBytes
	}
	if cfg.MaxDiskGrowthBytes == 0 {
		cfg.MaxDiskGrowthBytes = DefaultSoakMaxDiskGrowthBytes
	}
	if cfg.MaxDiskAmpRatio < 0 {
		return SoakConfig{}, fmt.Errorf("%w: max_disk_amp_ratio=%f cannot be negative", ErrSoakConfig, cfg.MaxDiskAmpRatio)
	}
	if cfg.StopAfterFaultEvents < 0 {
		return SoakConfig{}, fmt.Errorf("%w: stop_after_fault_events=%d cannot be negative", ErrSoakConfig, cfg.StopAfterFaultEvents)
	}
	if len(cfg.EnabledFaults) == 0 {
		cfg.EnabledFaults = DefaultFaultMatrix()
	} else {
		for _, kind := range cfg.EnabledFaults {
			if !kind.Valid() {
				return SoakConfig{}, fmt.Errorf("%w: unknown fault kind %q", ErrSoakConfig, kind)
			}
		}
		cfg.EnabledFaults = slices.Clone(cfg.EnabledFaults)
	}
	return cfg, nil
}

// ExpectedTotalBalance returns the exact conserved monetary total across all accounts.
func (cfg SoakConfig) ExpectedTotalBalance() int64 {
	return int64(cfg.Accounts) * cfg.InitialBalance
}

// SoakCluster is the real RF3 multi-range cluster surface driven by SoakRunner.
// Keeping this boundary in rf3bench avoids any import cycle with sql/driver tests
// while allowing rf3cluster and bench/rf3chaos to plug in the full VibeDB RF3 stack.
type SoakCluster interface {
	RangeCount() int
	TableRangeCounts() map[string]int
	RangeIDs() []string
	NodeCount() int

	// Initial dataset seeding across all ranges.
	SeedData(ctx context.Context, customers []CustomerRecord, accounts []AccountRecord) error

	// OLTP workload operations.
	ExecuteTransfer(ctx context.Context, transfer TransferOp) (TransferOutcome, error)
	CheckLedgerCommitted(ctx context.Context, transferID string) (bool, error)
	PointReadAccount(ctx context.Context, accountID string) (AccountRecord, bool, error)
	RangeScanAccounts(ctx context.Context, limit int) ([]AccountRecord, error)
	SecondaryIndexReadAccountsByCustomer(ctx context.Context, customerID string) ([]AccountRecord, error)
	SecondaryIndexReadCustomersByTier(ctx context.Context, tier string) ([]CustomerRecord, error)
	BatchUpsertCustomers(ctx context.Context, customers []CustomerRecord) error

	// Linearizable end-to-end state snapshot across every active range for
	// conservation-of-money and ledger reconciliation checks.
	SnapshotTotals(ctx context.Context) (ConsistencySnapshot, error)

	// Production fault injection hooks.
	TransferLeader(ctx context.Context, rangeHint int) (FaultTargetInfo, error)
	CrashAndRestartNode(ctx context.Context, nodeIdx int, hold time.Duration) (FaultTargetInfo, error)
	SplitRange(ctx context.Context, table string, rangeIdx int) (FaultTargetInfo, error)
	FailoverGateway(ctx context.Context) (FaultTargetInfo, error)
	BackupAndVerifyRestore(ctx context.Context, expectedTotal int64, expectedAccounts int, initialBalance int64) (BackupVerifyInfo, error)
	InjectLatencyAndCancelStorm(ctx context.Context, nodeIdx int, delay time.Duration, cancelOps int) (FaultTargetInfo, error)
	InjectDiskPressureENOSPC(ctx context.Context, hold time.Duration) (FaultTargetInfo, error)
	CrashWithTornWALAndRestartNode(ctx context.Context, nodeIdx int, hold time.Duration, seq uint64) (FaultTargetInfo, error)

	// Space-efficiency & disk-guard telemetry.
	MeasureDiskFootprint() (DiskFootprintSample, error)
	DiskGuardStats() DiskGuardTelemetry

	// Health & lifecycle.
	WaitClusterHealthy(ctx context.Context) error
	Close() error
}

// SoakRunner orchestrates a deterministic seeded multi-range chaos & soak run.
type SoakRunner struct {
	config  SoakConfig
	cluster SoakCluster
}

// NewSoakRunner validates cfg and binds it to cluster.
func NewSoakRunner(cfg SoakConfig, cluster SoakCluster) (*SoakRunner, error) {
	if cluster == nil {
		return nil, fmt.Errorf("%w: nil soak cluster", ErrSoakConfig)
	}
	normalized, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	return &SoakRunner{
		config:  normalized,
		cluster: cluster,
	}, nil
}

// Run executes the complete seeded soak lifecycle:
//  1. Deterministic customer/account dataset generation & seeding across all ranges.
//  2. Baseline conservation-of-money invariant check.
//  3. Concurrent multi-relation OLTP workers + periodic fault matrix + live splits +
//     live HLC-consistent backup/restore checks + periodic invariant checks + resource sampling.
//  4. Worker quiesce, final linearizable conservation/ledger/read-your-writes audit,
//     post-GC goroutine & heap leak evaluation, and report generation.
func (r *SoakRunner) Run(ctx context.Context) (*SoakReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	report := &SoakReport{
		SchemaVersion:   SoakReportSchemaVersion,
		StartedAt:       started.UTC(),
		Config:          r.config,
		InitialRanges:   r.cluster.RangeCount(),
		InitialByTable:  cloneRangeMap(r.cluster.TableRangeCounts()),
		GoVersion:       runtime.Version(),
		GOOS:            runtime.GOOS,
		GOARCH:          runtime.GOARCH,
		GOMAXPROCS:      runtime.GOMAXPROCS(0),
		ErrorBreakdown:  make(map[string]uint64),
		OpBreakdown:     make(map[string]uint64),
		FaultEvents:     make([]FaultEvent, 0, 16),
		InvariantChecks: make([]InvariantResult, 0, 16),
		BackupChecks:    make([]BackupVerifyInfo, 0, 8),
		ResourceSamples: make([]ResourceSample, 0, 32),
	}

	// 1. Deterministically generate and seed customers & accounts across all ranges.
	seedRNG := newDeterministicRNG(r.config.Seed, 0)
	customers, accounts := generateInitialDataset(seedRNG, r.config)
	if err := r.cluster.SeedData(ctx, customers, accounts); err != nil {
		report.FinishedAt = time.Now().UTC()
		report.ElapsedMS = time.Since(started).Milliseconds()
		report.FailureReasons = append(report.FailureReasons, fmt.Sprintf("seed data: %v", err))
		return report, fmt.Errorf("rf3bench soak seed: %w", err)
	}

	tracker := newWorkloadTracker(r.config, customers, accounts)
	invScratch := newInvariantCheckScratch(r.config.Accounts)
	initialCheck := r.runInvariantCheck(ctx, tracker, &invScratch, "baseline", started)
	report.InvariantChecks = append(report.InvariantChecks, initialCheck)
	if !initialCheck.Passed {
		report.FinishedAt = time.Now().UTC()
		report.ElapsedMS = time.Since(started).Milliseconds()
		report.FailureReasons = append(report.FailureReasons, "baseline invariant failed: "+initialCheck.Summary)
		if initialCheck.Unobserved {
			return report, fmt.Errorf("%w: baseline: %s", ErrSoakRecoveryTimeout, initialCheck.Summary)
		}
		return report, fmt.Errorf("%w: baseline: %s", ErrSoakInvariantViolation, initialCheck.Summary)
	}

	soakCtx, cancelSoak := context.WithTimeout(ctx, r.config.Duration)
	defer cancelSoak()

	var (
		failFastTriggered atomic.Bool
		reportMu          sync.Mutex
		workerWG          sync.WaitGroup
		loopWG            sync.WaitGroup
	)
	triggerFailFast := func(reason string) {
		reportMu.Lock()
		report.FailureReasons = append(report.FailureReasons, reason)
		reportMu.Unlock()
		if r.config.FailFast && failFastTriggered.CompareAndSwap(false, true) {
			cancelSoak()
		}
	}

	// 2. Start concurrent OLTP workers with per-worker deterministic PCG seeds.
	for workerID := 0; workerID < r.config.Workers; workerID++ {
		workerWG.Add(1)
		go func(id int) {
			defer workerWG.Done()
			r.runWorker(soakCtx, id, tracker)
		}(workerID)
	}

	// 3. Wait for warmup (or early cancel), then capture post-warmup resource baseline.
	warmupTimer := time.NewTimer(r.config.Warmup)
	select {
	case <-warmupTimer.C:
	case <-soakCtx.Done():
	}
	warmupTimer.Stop()

	baselineSample := captureResourceSample(started, tracker, r.cluster, true)
	reportMu.Lock()
	report.BaselineResource = baselineSample
	report.ResourceSamples = append(report.ResourceSamples, baselineSample)
	reportMu.Unlock()

	// 4. Start periodic resource sampler.
	loopWG.Add(1)
	go func() {
		defer loopWG.Done()
		ticker := time.NewTicker(r.config.SampleInterval)
		defer ticker.Stop()
		prevOps := tracker.totalOps()
		prevTime := time.Now()
		for {
			select {
			case <-soakCtx.Done():
				return
			case now := <-ticker.C:
				curOps := tracker.totalOps()
				dt := now.Sub(prevTime).Seconds()
				sample := captureResourceSample(started, tracker, r.cluster, false)
				if dt > 0 && curOps >= prevOps {
					sample.WindowTPS = float64(curOps-prevOps) / dt
				}
				prevOps, prevTime = curOps, now
				reportMu.Lock()
				report.ResourceSamples = append(report.ResourceSamples, sample)
				reportMu.Unlock()
			}
		}
	}()

	// 5. Start periodic conservation-of-money invariant checker.
	loopWG.Add(1)
	go func() {
		defer loopWG.Done()
		ticker := time.NewTicker(r.config.InvariantInterval)
		defer ticker.Stop()
		seq := 0
		for {
			select {
			case <-soakCtx.Done():
				return
			case <-ticker.C:
				seq++
				checkCtx, cancel := context.WithTimeout(ctx, r.config.RecoveryTimeout)
				check := r.runInvariantCheck(checkCtx, tracker, &invScratch, fmt.Sprintf("periodic-%d", seq), started)
				cancel()
				reportMu.Lock()
				report.InvariantChecks = append(report.InvariantChecks, check)
				reportMu.Unlock()
				if !check.Passed {
					triggerFailFast(fmt.Sprintf("invariant %s failed: %s", check.Phase, check.Summary))
					return
				}
			}
		}
	}()

	// 6. Start deterministic fault injector loop.
	schedule := NewFaultSchedule(r.config.Seed, r.config.EnabledFaults, r.cluster.NodeCount())
	loopWG.Add(1)
	go func() {
		defer loopWG.Done()
		r.runFaultLoop(soakCtx, ctx, started, schedule, &reportMu, report, triggerFailFast, cancelSoak)
	}()

	// Wait for soak duration (or fail-fast cancellation) and quiesce all goroutines.
	<-soakCtx.Done()
	workerWG.Wait()
	loopWG.Wait()

	// 7. Ensure cluster is healthy post-soak, run a final backup/restore verification
	// if enabled and not yet executed during a short window, then run final invariant audit.
	finalHealthCtx, cancelFinalHealth := context.WithTimeout(ctx, r.config.RecoveryTimeout)
	finalHealthErr := r.cluster.WaitClusterHealthy(finalHealthCtx)
	cancelFinalHealth()
	if finalHealthErr != nil {
		reportMu.Lock()
		report.FailureReasons = append(report.FailureReasons, fmt.Sprintf("final cluster health check failed: %v", finalHealthErr))
		reportMu.Unlock()
	}

	reportMu.Lock()
	needFinalBackup := finalHealthErr == nil &&
		slices.Contains(r.config.EnabledFaults, FaultLiveBackupRestore) &&
		len(report.BackupChecks) == 0
	reportMu.Unlock()
	if needFinalBackup {
		planned := schedule.Next()
		planned.Kind = FaultLiveBackupRestore
		ev, bkInfo, fatalReason := r.executePlannedFault(ctx, started, planned)
		reportMu.Lock()
		report.FaultEvents = append(report.FaultEvents, ev)
		if bkInfo != nil {
			report.BackupChecks = append(report.BackupChecks, *bkInfo)
		}
		if fatalReason != "" {
			report.FailureReasons = append(report.FailureReasons, fatalReason)
		}
		reportMu.Unlock()
	}

	finalCheckCtx, cancelFinalCheck := context.WithTimeout(ctx, max(r.config.RecoveryTimeout, 30*time.Second))
	finalCheck := r.runInvariantCheck(finalCheckCtx, tracker, &invScratch, "final", started)
	cancelFinalCheck()
	reportMu.Lock()
	report.InvariantChecks = append(report.InvariantChecks, finalCheck)
	if !finalCheck.Passed {
		report.FailureReasons = append(report.FailureReasons, "final invariant failed: "+finalCheck.Summary)
	}
	reportMu.Unlock()

	// 8. Finalize stats, capture post-quiesce GC resource & disk footprint sample,
	// and run heap/goroutine leak + disk space-amplification watchdogs.
	finalSample := captureResourceSample(started, tracker, r.cluster, true)
	reportMu.Lock()
	report.FinalResource = finalSample
	report.ResourceSamples = append(report.ResourceSamples, finalSample)
	report.FinalRanges = r.cluster.RangeCount()
	report.FinalByTable = cloneRangeMap(r.cluster.TableRangeCounts())
	report.FinishedAt = time.Now().UTC()
	report.ElapsedMS = time.Since(started).Milliseconds()
	tracker.populateReport(report, time.Since(started))

	leakEval := EvaluateLeaks(
		report.BaselineResource,
		report.FinalResource,
		report.ResourceSamples,
		r.config.MaxGoroutineGrowth,
		r.config.MaxHeapGrowthBytes,
	)
	report.LeakEvaluation = leakEval
	if !leakEval.Passed {
		report.FailureReasons = append(report.FailureReasons, leakEval.Reasons...)
	}

	diskEval := EvaluateDiskSpace(
		report.BaselineResource,
		report.FinalResource,
		report.ResourceSamples,
		r.config.MaxDiskGrowthBytes,
		r.config.MaxDiskAmpRatio,
	)
	report.DiskSpace = diskEval
	if !diskEval.Passed {
		report.FailureReasons = append(report.FailureReasons, diskEval.Reasons...)
	}

	report.FailureReasons = append(report.FailureReasons, tracker.unknownFailures()...)

	report.ENOSPCSurvivability = summarizeENOSPCSurvivability(
		report.FaultEvents,
		r.cluster.DiskGuardStats(),
		tracker.diskFullRejections.Load(),
	)

	report.Passed = len(report.FailureReasons) == 0
	var retErr error
	if !report.Passed {
		if hasInvariantFailure(report.InvariantChecks) {
			retErr = fmt.Errorf("%w: %s", ErrSoakInvariantViolation, report.FailureReasons[0])
		} else if hasUnobservedInvariant(report.InvariantChecks) {
			retErr = fmt.Errorf("%w: %s", ErrSoakRecoveryTimeout, report.FailureReasons[0])
		} else if !leakEval.Passed {
			retErr = fmt.Errorf("%w: %s", ErrSoakLeakDetected, report.FailureReasons[0])
		} else if !diskEval.Passed {
			retErr = fmt.Errorf("%w: %s", ErrSoakSpaceBoundExceeded, report.FailureReasons[0])
		} else if finalHealthErr != nil {
			retErr = fmt.Errorf("%w: %v", ErrSoakRecoveryTimeout, finalHealthErr)
		} else {
			retErr = errors.New(report.FailureReasons[0])
		}
	}
	reportMu.Unlock()
	return report, retErr
}

func newDeterministicRNG(seed, stream uint64) *rand.Rand {
	s1 := seed ^ (stream * 0x9e3779b97f4a7c15) ^ 0xbf58476d1ce4e5b9
	s2 := (seed * 0x94d049bb133111eb) ^ ((stream + 1) * 0x517cc1b727220a95)
	if s1 == 0 && s2 == 0 {
		s1 = 1
	}
	return rand.New(rand.NewPCG(s1, s2))
}

func cloneRangeMap(src map[string]int) map[string]int {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]int, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

// hasInvariantFailure reports an observed snapshot that violated an invariant.
func hasInvariantFailure(checks []InvariantResult) bool {
	for i := range checks {
		if !checks[i].Passed && !checks[i].Unobserved {
			return true
		}
	}
	return false
}

// hasUnobservedInvariant reports a check that could not observe the cluster
// within its recovery budget.
func hasUnobservedInvariant(checks []InvariantResult) bool {
	for i := range checks {
		if checks[i].Unobserved {
			return true
		}
	}
	return false
}
