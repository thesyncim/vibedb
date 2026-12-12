package rf3bench_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3bench"
	"github.com/thesyncim/vibedb/internal/rf3bench/rf3cluster"
)

func TestMultiRangeChaosSoakShort(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	runtime.GC()
	preTestGoroutines := runtime.NumGoroutine()

	const initialRanges = 4
	cluster, err := rf3cluster.New(ctx, rf3cluster.Config{
		InitialRanges: initialRanges,
		MaxRanges:     initialRanges + 1,
		LanesPerNode:  2,
		TickInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("start real RF3 multi-range cluster: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			if closeErr := cluster.Close(); closeErr != nil {
				t.Errorf("close cluster: %v", closeErr)
			}
		}
	}()

	if got := cluster.RangeCount(); got != initialRanges {
		t.Fatalf("initial range count = %d, want %d", got, initialRanges)
	}

	cfg := rf3bench.SoakConfig{
		Duration:             25 * time.Second,
		Warmup:               150 * time.Millisecond,
		InitialRanges:        initialRanges,
		MaxRanges:            initialRanges + 1,
		Workers:              4,
		Accounts:             32,
		Customers:            16,
		InitialBalance:       10_000,
		Seed:                 0x51a7f00d00000003,
		FaultInterval:        40 * time.Millisecond,
		InvariantInterval:    2200 * time.Millisecond,
		SampleInterval:       500 * time.Millisecond,
		RecoveryTimeout:      15 * time.Second,
		MaxGoroutineGrowth:   96,
		MaxHeapGrowthBytes:   384 << 20,
		MaxDiskGrowthBytes:   256 << 20,
		StopAfterFaultEvents: len(rf3bench.DefaultFaultMatrix()),
		FailFast:             true,
		EnabledFaults:        rf3bench.DefaultFaultMatrix(),
	}

	runner, err := rf3bench.NewSoakRunner(cfg, cluster)
	if err != nil {
		t.Fatalf("NewSoakRunner: %v", err)
	}
	report, runErr := runner.Run(ctx)
	if report == nil {
		t.Fatalf("Run returned nil report, err=%v", runErr)
	}

	var md bytes.Buffer
	_ = rf3bench.RenderSoakReportMarkdown(&md, report)
	t.Logf("\n%s", md.String())

	if runErr != nil {
		t.Fatalf("multi-range RF3 soak failed: %v (reasons=%v)", runErr, report.FailureReasons)
	}
	if !report.Passed {
		t.Fatalf("report.Passed=false reasons=%v", report.FailureReasons)
	}
	if report.TotalOps == 0 || report.CommittedTransfers == 0 {
		t.Fatalf("expected live OLTP progress: total_ops=%d committed_transfers=%d",
			report.TotalOps, report.CommittedTransfers)
	}
	seenFaults := make(map[rf3bench.FaultKind]bool, len(rf3bench.DefaultFaultMatrix()))
	for _, ev := range report.FaultEvents {
		if !ev.Success {
			t.Fatalf("fault %d (%s on %s) failed: %s", ev.Sequence, ev.Kind, ev.Target, ev.Error)
		}
		seenFaults[ev.Kind] = true
	}
	for _, want := range rf3bench.DefaultFaultMatrix() {
		if !seenFaults[want] {
			t.Fatalf("expected fault kind %q to execute during soak; got events=%+v", want, report.FaultEvents)
		}
	}
	if report.FinalRanges <= report.InitialRanges {
		t.Fatalf("expected live range split to grow ranges: initial=%d final=%d faults=%+v",
			report.InitialRanges, report.FinalRanges, report.FaultEvents)
	}
	if len(report.BackupChecks) == 0 {
		t.Fatalf("expected live HLC-consistent backup & restore integrity check")
	}
	for i, bk := range report.BackupChecks {
		if !bk.PermitVerified || !bk.ConservationOK || !bk.LedgerReconciled {
			t.Fatalf("backup check %d failed: %+v", i, bk)
		}
	}
	for i, inv := range report.InvariantChecks {
		if !inv.Passed {
			t.Fatalf("invariant check %d (%s) failed: %s", i, inv.Phase, inv.Summary)
		}
	}
	if !report.LeakEvaluation.Passed {
		t.Fatalf("leak watchdog failed: %+v", report.LeakEvaluation)
	}
	if !report.DiskSpace.Passed || report.DiskSpace.FinalDiskBytes == 0 ||
		report.DiskSpace.PeakDiskBytes < report.DiskSpace.FinalDiskBytes ||
		report.DiskSpace.LogicalDataBytes == 0 || report.DiskSpace.DiskSpaceAmpRatio <= 0 ||
		report.DiskSpace.WALSegmentCount == 0 {
		t.Fatalf("disk space watchdog invalid: %+v", report.DiskSpace)
	}
	if report.ENOSPCSurvivability.Injections == 0 ||
		report.ENOSPCSurvivability.SuccessfulRecoveries != report.ENOSPCSurvivability.Injections ||
		report.ENOSPCSurvivability.CriticalWALChecksPassed == 0 ||
		report.ENOSPCSurvivability.TornWALRecoveries == 0 ||
		report.ENOSPCSurvivability.TornWALBytesTruncated == 0 {
		t.Fatalf("ENOSPC/torn-WAL survivability counters incomplete: %+v", report.ENOSPCSurvivability)
	}

	// Shut down cluster and verify goroutines reclaim cleanly back near pre-test baseline.
	if err := cluster.Close(); err != nil {
		t.Fatalf("close cluster: %v", err)
	}
	closed = true
	runtime.GC()
	runtime.Gosched()
	postCloseGoroutines := runtime.NumGoroutine()
	if postCloseGoroutines > preTestGoroutines+16 {
		t.Fatalf("post-close goroutine leak: pre=%d post=%d (delta=%+d)",
			preTestGoroutines, postCloseGoroutines, postCloseGoroutines-preTestGoroutines)
	}
}

func TestSoakDiskPressureENOSPCAndSpaceWatchdog(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	runtime.GC()
	preTestGoroutines := runtime.NumGoroutine()

	const initialRanges = 4
	cluster, err := rf3cluster.New(ctx, rf3cluster.Config{
		InitialRanges: initialRanges,
		MaxRanges:     initialRanges,
		LanesPerNode:  2,
		TickInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("start real RF3 cluster: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			if closeErr := cluster.Close(); closeErr != nil {
				t.Errorf("close cluster: %v", closeErr)
			}
		}
	}()

	cfg := rf3bench.SoakConfig{
		Duration:             20 * time.Second,
		Warmup:               150 * time.Millisecond,
		InitialRanges:        initialRanges,
		MaxRanges:            initialRanges,
		Workers:              4,
		Accounts:             16,
		Customers:            8,
		InitialBalance:       10_000,
		Seed:                 0x53100e05c0000001,
		FaultInterval:        50 * time.Millisecond,
		InvariantInterval:    1200 * time.Millisecond,
		SampleInterval:       250 * time.Millisecond,
		RecoveryTimeout:      15 * time.Second,
		MaxGoroutineGrowth:   96,
		MaxHeapGrowthBytes:   384 << 20,
		MaxDiskGrowthBytes:   128 << 20,
		StopAfterFaultEvents: 2,
		FailFast:             true,
		EnabledFaults: []rf3bench.FaultKind{
			rf3bench.FaultDiskPressureENOSPC,
			rf3bench.FaultTornWALCrashRestart,
		},
	}

	runner, err := rf3bench.NewSoakRunner(cfg, cluster)
	if err != nil {
		t.Fatalf("NewSoakRunner: %v", err)
	}
	report, runErr := runner.Run(ctx)
	if report == nil {
		t.Fatalf("Run returned nil report, err=%v", runErr)
	}

	var md bytes.Buffer
	_ = rf3bench.RenderSoakReportMarkdown(&md, report)
	t.Logf("\n%s", md.String())

	if runErr != nil || !report.Passed {
		t.Fatalf("ENOSPC/torn-WAL soak failed: err=%v reasons=%v", runErr, report.FailureReasons)
	}
	if report.TotalOps == 0 || report.CommittedTransfers == 0 {
		t.Fatalf("expected live OLTP commits around ENOSPC cycles: total_ops=%d committed=%d",
			report.TotalOps, report.CommittedTransfers)
	}
	if report.ENOSPCSurvivability.Injections == 0 ||
		report.ENOSPCSurvivability.SuccessfulRecoveries != report.ENOSPCSurvivability.Injections {
		t.Fatalf("expected ENOSPC transition recovery: %+v", report.ENOSPCSurvivability)
	}
	if report.ENOSPCSurvivability.UserWritesRejected53100 == 0 ||
		report.ENOSPCSurvivability.BulkWritesRejected53100 == 0 ||
		report.ENOSPCSurvivability.ReclaimTriggers == 0 ||
		report.ENOSPCSurvivability.CriticalWALChecksPassed == 0 {
		t.Fatalf("expected 53100 user/bulk rejections, reclaim hooks, and critical WAL survival: %+v",
			report.ENOSPCSurvivability)
	}
	if report.ENOSPCSurvivability.TornWALRecoveries == 0 ||
		report.ENOSPCSurvivability.TornWALBytesTruncated == 0 {
		t.Fatalf("expected torn-WAL crash recovery and tail truncation: %+v", report.ENOSPCSurvivability)
	}
	if !report.DiskSpace.Passed ||
		report.DiskSpace.PeakDiskBytes == 0 ||
		report.DiskSpace.FinalDiskBytes == 0 ||
		report.DiskSpace.LogicalDataBytes == 0 ||
		report.DiskSpace.DiskSpaceAmpRatio <= 0 ||
		report.DiskSpace.WALSegmentCount < 3 ||
		report.DiskSpace.FinalRaftWALBytes == 0 {
		t.Fatalf("disk space watchdog reporting incomplete: %+v", report.DiskSpace)
	}
	for i, inv := range report.InvariantChecks {
		if !inv.Passed {
			t.Fatalf("invariant check %d (%s) failed: %s", i, inv.Phase, inv.Summary)
		}
	}

	if err := cluster.Close(); err != nil {
		t.Fatalf("close cluster: %v", err)
	}
	closed = true
	runtime.GC()
	runtime.Gosched()
	if post := runtime.NumGoroutine(); post > preTestGoroutines+16 {
		t.Fatalf("post-close goroutine leak: pre=%d post=%d", preTestGoroutines, post)
	}
}

func TestSoakDiskSpaceWatchdogUnit(t *testing.T) {
	// 1. Categorized filesystem footprint measurement across all VibeDB storage file classes.
	root := t.TempDir()
	mustWrite := func(rel string, n int) {
		t.Helper()
		full := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, bytes.Repeat([]byte("x"), n), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite("node-1/shards/acct.vdb.tables/base.vjc", 4096)
	mustWrite("node-1/shards/acct.vdb.tables/base.vjc.rjournal", 1024)
	mustWrite("node-1/nodestore/log/segment-0123456789abcdef0123456789abcdef.dat", 16384)
	mustWrite("node-1/nodestore/checkpoints/0000000000000001-0123456789abcdef0123456789abcdef.chk", 2048)
	mustWrite("node-1/snapshots/snap-1.snap", 512)
	mustWrite("node-1/nodestore/NODEMETA", 256)
	if err := os.Symlink(filepath.Join(root, "node-1/nodestore/NODEMETA"), filepath.Join(root, "node-1/ignored.link")); err != nil {
		t.Fatal(err)
	}

	fp, err := rf3bench.MeasureClusterDiskFootprint(filepath.Join(root, "node-1"))
	if err != nil {
		t.Fatalf("MeasureClusterDiskFootprint: %v", err)
	}
	wantTotal := uint64(4096 + 1024 + 16384 + 2048 + 512 + 256)
	if fp.TotalBytes != wantTotal || fp.VJCBytes != 4096 || fp.RecoveryJournalBytes != 1024 ||
		fp.RaftWALBytes != 16384 || fp.CheckpointBytes != 2048 || fp.SnapshotBytes != 512 ||
		fp.OtherBytes != 256 || fp.WALSegmentCount != 1 || fp.CheckpointFileCount != 1 || fp.FileCount != 6 {
		t.Fatalf("unexpected categorized disk footprint: %+v", fp)
	}

	// 2. EvaluateDiskSpace handles reclamation shrinkage without uint64 underflow.
	base := rf3bench.ResourceSample{
		DiskBytes: 100 << 20, DiskAllocatedBytes: 80 << 20,
		WALSegmentCount: 6, LogicalDataBytes: 10 << 20,
	}
	reclaimed := rf3bench.ResourceSample{
		DiskBytes: 80 << 20, DiskAllocatedBytes: 70 << 20,
		WALSegmentCount: 4, LogicalDataBytes: 10 << 20,
		VJCBytes: 20 << 20, RaftWALBytes: 50 << 20, CheckpointBytes: 10 << 20,
	}
	okEval := rf3bench.EvaluateDiskSpace(base, reclaimed, []rf3bench.ResourceSample{base, reclaimed}, 64<<20, 12.0)
	if !okEval.Passed || okEval.DiskGrowthBytes != 0 || okEval.PeakDiskBytes != 100<<20 ||
		okEval.FinalDiskBytes != 80<<20 || okEval.DiskSpaceAmpRatio != 8.0 || okEval.WALSegmentCount != 4 {
		t.Fatalf("reclaimed disk eval = %+v", okEval)
	}

	// 3. Growth bound violation caught cleanly.
	grown := rf3bench.ResourceSample{
		DiskBytes: 220 << 20, WALSegmentCount: 12, LogicalDataBytes: 10 << 20,
	}
	samples := []rf3bench.ResourceSample{
		base,
		{DiskBytes: 140 << 20, WALSegmentCount: 8},
		{DiskBytes: 180 << 20, WALSegmentCount: 10},
		grown,
	}
	growthFail := rf3bench.EvaluateDiskSpace(base, grown, samples, 64<<20, 0)
	if growthFail.Passed || growthFail.DiskGrowthBytes != 120<<20 || growthFail.MonotonicDiskStreak != 3 ||
		growthFail.PeakWALSegmentCount != 12 {
		t.Fatalf("growth fail eval = %+v", growthFail)
	}

	// 4. Space-amplification ratio bound violation caught cleanly.
	ampFail := rf3bench.EvaluateDiskSpace(base, grown, samples, 512<<20, 10.0)
	if ampFail.Passed || ampFail.DiskSpaceAmpRatio != 22.0 {
		t.Fatalf("amp ratio fail eval = %+v", ampFail)
	}

	// 5. High-range 50-range config normalization & negative amp ratio rejection.
	cfg50, err := (rf3bench.SoakConfig{
		Duration:        time.Minute,
		InitialRanges:   50,
		MaxRanges:       64,
		MaxDiskAmpRatio: 8.5,
	}).Normalize()
	if err != nil {
		t.Fatalf("50-range Normalize failed: %v", err)
	}
	if cfg50.InitialRanges != 50 || cfg50.MaxRanges != 64 || cfg50.MaxDiskGrowthBytes == 0 || cfg50.MaxDiskAmpRatio != 8.5 {
		t.Fatalf("unexpected 50-range normalized config: %+v", cfg50)
	}
	if _, err := (rf3bench.SoakConfig{InitialRanges: 16, MaxDiskAmpRatio: -1}).Normalize(); !errors.Is(err, rf3bench.ErrSoakConfig) {
		t.Fatalf("negative max_disk_amp_ratio err=%v, want ErrSoakConfig", err)
	}
}

func TestSoakDeterministicSeedReplay(t *testing.T) {
	const seed = uint64(0xdeadbeefcafebabe)
	enabled := rf3bench.DefaultFaultMatrix()

	first := rf3bench.NewFaultSchedule(seed, enabled, 3).PlanN(24)
	second := rf3bench.NewFaultSchedule(seed, enabled, 3).PlanN(24)
	if len(first) != 24 || len(second) != 24 {
		t.Fatalf("plan lengths = %d / %d, want 24", len(first), len(second))
	}
	for i := range first {
		if first[i] != second[i] {
			t.Fatalf("seed replay diverged at step %d: first=%+v second=%+v", i, first[i], second[i])
		}
	}

	// Verify the first cycle covers every enabled fault kind exactly once.
	seen := make(map[rf3bench.FaultKind]int, len(enabled))
	for i := 0; i < len(enabled); i++ {
		seen[first[i].Kind]++
	}
	for _, kind := range enabled {
		if seen[kind] != 1 {
			t.Fatalf("first cycle fault %q count = %d, want 1", kind, seen[kind])
		}
	}

	// Verify a different seed produces a distinct plan.
	other := rf3bench.NewFaultSchedule(seed+1, enabled, 3).PlanN(24)
	identical := true
	for i := range first {
		if first[i] != other[i] {
			identical = false
			break
		}
	}
	if identical {
		t.Fatalf("distinct seeds %d and %d produced identical schedules", seed, seed+1)
	}
}

func TestSoakConservationInvariantDetection(t *testing.T) {
	baseSnap := func() rf3bench.ConsistencySnapshot {
		return rf3bench.ConsistencySnapshot{
			ActiveRanges:   16,
			PendingIntents: 0,
			Accounts: []rf3bench.AccountRecord{
				{ID: "acct-0", CustomerID: "cust-0", Balance: 900, Version: 2},
				{ID: "acct-1", CustomerID: "cust-1", Balance: 1100, Version: 2},
				{ID: "acct-2", CustomerID: "cust-0", Balance: 1000, Version: 1},
			},
			LedgerEntries: []rf3bench.LedgerRecord{
				{ID: "tx-1", FromAccount: "acct-0", ToAccount: "acct-1", Amount: 100, Seq: 1},
			},
		}
	}

	okRes := rf3bench.EvaluateConsistencySnapshot("unit", 100, baseSnap(), 3, 1000, []string{"tx-1"}, []string{"tx-aborted"})
	if !okRes.Passed || !okRes.LedgerReconciled || !okRes.ZeroLostCommits || !okRes.ZeroPhantomCommits {
		t.Fatalf("valid snapshot rejected: %+v", okRes)
	}

	cases := []struct {
		name      string
		mutate    func(*rf3bench.ConsistencySnapshot)
		committed []string
		aborted   []string
		wantSub   string
	}{
		{
			name:    "torn write / conservation violation",
			mutate:  func(s *rf3bench.ConsistencySnapshot) { s.Accounts[0].Balance = 950 },
			wantSub: "conservation violation",
		},
		{
			name: "negative balance",
			mutate: func(s *rf3bench.ConsistencySnapshot) {
				s.Accounts[0].Balance = -10
				s.Accounts[1].Balance = 2010
			},
			wantSub: "negative balance",
		},
		{
			name: "ledger mismatch",
			mutate: func(s *rf3bench.ConsistencySnapshot) {
				s.LedgerEntries[0].Amount = 50
			},
			wantSub: "ledger_delta",
		},
		{
			name:    "orphaned pending intents",
			mutate:  func(s *rf3bench.ConsistencySnapshot) { s.PendingIntents = 2 },
			wantSub: "orphaned pending intents",
		},
		{
			name:    "missing account after split",
			mutate:  func(s *rf3bench.ConsistencySnapshot) { s.Accounts = s.Accounts[:2] },
			wantSub: "account count=2 want=3",
		},
		{
			name:      "lost committed transfer",
			mutate:    func(s *rf3bench.ConsistencySnapshot) {},
			committed: []string{"tx-1", "tx-missing"},
			wantSub:   "lost committed transfer",
		},
		{
			name:    "phantom aborted transfer",
			mutate:  func(s *rf3bench.ConsistencySnapshot) {},
			aborted: []string{"tx-1"},
			wantSub: "phantom aborted transfer",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap := baseSnap()
			tc.mutate(&snap)
			res := rf3bench.EvaluateConsistencySnapshot("unit", 100, snap, 3, 1000, tc.committed, tc.aborted)
			if res.Passed {
				t.Fatalf("expected invariant failure (%s), got PASS: %+v", tc.wantSub, res)
			}
			if !strings.Contains(res.Summary, tc.wantSub) {
				t.Fatalf("summary=%q missing %q", res.Summary, tc.wantSub)
			}
		})
	}
}

func TestSoakLeakDetectorUnit(t *testing.T) {
	baseline := rf3bench.ResourceSample{
		ElapsedMS:      1000,
		HeapAllocBytes: 64 << 20,
		Goroutines:     40,
		OpenFDs:        120,
	}

	// Reclamation shrinks heap & goroutines stay within bound: must pass without underflow.
	reclaimed := rf3bench.ResourceSample{
		ElapsedMS:      60000,
		HeapAllocBytes: 48 << 20,
		Goroutines:     52,
		OpenFDs:        122,
	}
	okEval := rf3bench.EvaluateLeaks(baseline, reclaimed, []rf3bench.ResourceSample{baseline, reclaimed}, 32, 64<<20)
	if !okEval.Passed || okEval.HeapGrowthBytes != 0 || okEval.GoroutineGrowth != 12 {
		t.Fatalf("reclaimed eval = %+v, want pass with 0 heap growth", okEval)
	}

	// Goroutine leak past bound.
	leakedG := rf3bench.ResourceSample{
		ElapsedMS:      60000,
		HeapAllocBytes: 64 << 20,
		Goroutines:     120,
		OpenFDs:        120,
	}
	samplesG := []rf3bench.ResourceSample{
		baseline,
		{ElapsedMS: 20000, HeapAllocBytes: 64 << 20, Goroutines: 70},
		{ElapsedMS: 40000, HeapAllocBytes: 64 << 20, Goroutines: 95},
		leakedG,
	}
	gEval := rf3bench.EvaluateLeaks(baseline, leakedG, samplesG, 32, 64<<20)
	if gEval.Passed || gEval.GoroutineGrowth != 80 || gEval.MonotonicGoroutineStreak != 3 {
		t.Fatalf("goroutine leak eval = %+v", gEval)
	}

	// Heap leak past bound.
	leakedH := rf3bench.ResourceSample{
		ElapsedMS:      60000,
		HeapAllocBytes: 200 << 20,
		Goroutines:     42,
		OpenFDs:        120,
	}
	hEval := rf3bench.EvaluateLeaks(baseline, leakedH, []rf3bench.ResourceSample{baseline, leakedH}, 32, 64<<20)
	if hEval.Passed || hEval.HeapGrowthBytes != 136<<20 {
		t.Fatalf("heap leak eval = %+v", hEval)
	}
}

func TestSoakReportRendering(t *testing.T) {
	cfg, err := rf3bench.DefaultSoakConfig().Normalize()
	if err != nil {
		t.Fatal(err)
	}
	report := &rf3bench.SoakReport{
		SchemaVersion:        rf3bench.SoakReportSchemaVersion,
		StartedAt:            time.Unix(1_700_000_000, 0).UTC(),
		FinishedAt:           time.Unix(1_700_000_060, 0).UTC(),
		ElapsedMS:            60_000,
		GoVersion:            "go1.27",
		GOOS:                 "linux",
		GOARCH:               "amd64",
		GOMAXPROCS:           8,
		Config:               cfg,
		InitialRanges:        16,
		FinalRanges:          20,
		TotalOps:             12_500,
		CommittedTransfers:   5_400,
		AbortedConflicts:     120,
		AmbiguousVerified:    4,
		AmbiguousCommitted:   3,
		AmbiguousAborted:     1,
		ReadYourWritesChecks: 1_300,
		ThroughputOpsPerSec:  208.3,
		LatencyP50MS:         3.2,
		LatencyP95MS:         14.8,
		LatencyP99MS:         29.5,
		LatencyMaxMS:         88.0,
		OpBreakdown:          map[string]uint64{"transfer": 5524, "point_read": 3200},
		ErrorBreakdown:       map[string]uint64{"conflict_40001": 120},
		InvariantChecks: []rf3bench.InvariantResult{
			{
				Phase: "final", ElapsedMS: 59_500, ActiveRanges: 20, AccountCount: 128,
				LedgerCount: 5400, TotalBalance: 1_280_000, ExpectedBalance: 1_280_000,
				MinBalance: 2500, PendingIntents: 0, LedgerReconciled: true,
				ZeroLostCommits: true, ZeroPhantomCommits: true, Passed: true, Summary: "OK",
			},
		},
		FaultEvents: []rf3bench.FaultEvent{
			{
				Sequence: 1, Kind: rf3bench.FaultLiveRangeSplit, ElapsedOffsetMS: 10_000,
				Target: "accounts-r0001", DurationMS: 180, RecoveryLatencyMS: 22,
				RangesBefore: 16, RangesAfter: 17, Success: true,
			},
		},
		BackupChecks: []rf3bench.BackupVerifyInfo{
			{
				OperationHex: "deadbeef01020304", RangesBackedUp: 20, ArtifactBytes: 409600,
				RestoredAccounts: 128, RestoredLedger: 5400, RestoredTotal: 1_280_000,
				ExpectedTotal: 1_280_000, ConservationOK: true, LedgerReconciled: true,
				PermitVerified: true, ElapsedMS: 210, Summary: "OK",
			},
		},
		LeakEvaluation: rf3bench.LeakEvaluation{
			BaselineGoroutines: 60, FinalGoroutines: 64, PeakGoroutines: 92,
			GoroutineGrowth: 4, MaxGoroutineGrowth: 64,
			BaselineHeapAllocBytes: 64 << 20, FinalHeapAllocBytes: 72 << 20,
			PeakHeapAllocBytes: 96 << 20, HeapGrowthBytes: 8 << 20,
			MaxHeapGrowthBytes: 256 << 20, Passed: true,
		},
		DiskSpace: rf3bench.DiskSpaceEvaluation{
			BaselineDiskBytes: 40 << 20, PeakDiskBytes: 56 << 20, FinalDiskBytes: 48 << 20,
			DiskGrowthBytes: 8 << 20, MaxDiskGrowthBytes: 512 << 20,
			LogicalDataBytes: 2 << 20, DiskSpaceAmpRatio: 24.0,
			BaselineWALSegmentCount: 9, PeakWALSegmentCount: 12, WALSegmentCount: 9,
			FinalVJCBytes: 8 << 20, FinalRaftWALBytes: 36 << 20, FinalCheckpointBytes: 4 << 20,
			Passed: true,
		},
		ENOSPCSurvivability: rf3bench.ENOSPCSurvivability{
			Injections: 2, SuccessfulRecoveries: 2,
			UserWritesRejected53100: 19, BulkWritesRejected53100: 2, ReclaimTriggers: 4,
			CriticalWALChecksPassed: 2, TornWALInjections: 1, TornWALRecoveries: 1,
			TornWALBytesTruncated: 512,
		},
		Passed: true,
	}

	var jsonBuf bytes.Buffer
	if err := rf3bench.RenderSoakReportJSON(&jsonBuf, report); err != nil {
		t.Fatalf("RenderSoakReportJSON: %v", err)
	}
	var decoded rf3bench.SoakReport
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("json.Unmarshal rendered report: %v", err)
	}
	if !decoded.Passed || decoded.FinalRanges != 20 || decoded.CommittedTransfers != 5_400 {
		t.Fatalf("decoded JSON mismatch: %+v", decoded)
	}

	var mdBuf bytes.Buffer
	if err := rf3bench.RenderSoakReportMarkdown(&mdBuf, report); err != nil {
		t.Fatalf("RenderSoakReportMarkdown: %v", err)
	}
	md := mdBuf.String()
	for _, token := range []string{
		"# VibeDB RF3 Multi-Range Chaos & Soak Report (PASS)",
		"## Invariant Checks (Zero-Tolerance)",
		"## Fault Injection Timeline (1 events)",
		"## Live Backup & Restore Integrity Checks",
		"## Resource & Leak Watchdog (PASS)",
		"## Space-Amplification & Reclamation Watchdog (PASS)",
		"## ENOSPC & Torn-WAL Durability Survivability",
		"accounts-r0001",
		"deadbeef01020304",
	} {
		if !strings.Contains(md, token) {
			t.Fatalf("markdown report omits %q:\n%s", token, md)
		}
	}

	if err := rf3bench.RenderSoakReportJSON(nil, report); !errors.Is(err, rf3bench.ErrInvalidReport) {
		t.Fatalf("nil writer json err=%v", err)
	}
	if err := rf3bench.RenderSoakReportMarkdown(nil, report); !errors.Is(err, rf3bench.ErrInvalidReport) {
		t.Fatalf("nil writer md err=%v", err)
	}
}
