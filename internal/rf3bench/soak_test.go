package rf3bench_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

	const initialRanges = 8
	cluster, err := rf3cluster.New(ctx, rf3cluster.Config{
		InitialRanges: initialRanges,
		MaxRanges:     initialRanges + 1,
		LanesPerNode:  4,
		TickInterval:  20 * time.Millisecond,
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
		Duration:           5500 * time.Millisecond,
		Warmup:             250 * time.Millisecond,
		InitialRanges:      initialRanges,
		MaxRanges:          initialRanges + 1,
		Workers:            4,
		Accounts:           32,
		Customers:          16,
		InitialBalance:     10_000,
		Seed:               0x51a7f00d00000003,
		FaultInterval:      80 * time.Millisecond,
		InvariantInterval:  2 * time.Second,
		SampleInterval:     500 * time.Millisecond,
		RecoveryTimeout:    15 * time.Second,
		MaxGoroutineGrowth: 96,
		MaxHeapGrowthBytes: 384 << 20,
		FailFast:           true,
		EnabledFaults:      rf3bench.DefaultFaultMatrix(),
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
