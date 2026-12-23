package rf3bench_test

import (
	"bytes"
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3bench"
	"github.com/thesyncim/vibedb/internal/rf3bench/rf3cluster"
)

// TestRF3ChaosFailoverSoak exercises concurrent reads and writes across a real
// 3-node multi-range RF3 cluster under leader transfer, node crash/restart,
// gateway failover, and latency/cancel storms. It verifies zero-tolerance
// conservation and data-integrity invariants alongside bounded memory, disk,
// and goroutine reclamation after shutdown.
func TestRF3ChaosFailoverSoak(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	runtime.GC()
	preTestGoroutines := runtime.NumGoroutine()
	var preMem runtime.MemStats
	runtime.ReadMemStats(&preMem)

	const initialRanges = 3
	cluster, err := rf3cluster.New(ctx, rf3cluster.Config{
		InitialRanges: initialRanges,
		MaxRanges:     initialRanges + 1,
		LanesPerNode:  2,
		TickInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("start RF3 cluster: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			if closeErr := cluster.Close(); closeErr != nil {
				t.Errorf("close cluster: %v", closeErr)
			}
		}
	}()

	failoverFaults := []rf3bench.FaultKind{
		rf3bench.FaultLeaderTransfer,
		rf3bench.FaultNodeCrashRestart,
		rf3bench.FaultGatewayFailover,
		rf3bench.FaultLatencyCancelStorm,
	}
	cfg := rf3bench.SoakConfig{
		Duration:             25 * time.Second,
		Warmup:               100 * time.Millisecond,
		InitialRanges:        initialRanges,
		MaxRanges:            initialRanges + 1,
		Workers:              4,
		Accounts:             24,
		Customers:            12,
		InitialBalance:       10_000,
		Seed:                 0x51a7f00d0000cafe,
		FaultInterval:        40 * time.Millisecond,
		InvariantInterval:    2 * time.Second,
		SampleInterval:       500 * time.Millisecond,
		RecoveryTimeout:      15 * time.Second,
		MaxGoroutineGrowth:   96,
		MaxHeapGrowthBytes:   384 << 20,
		MaxDiskGrowthBytes:   256 << 20,
		StopAfterFaultEvents: len(failoverFaults),
		FailFast:             true,
		EnabledFaults:        failoverFaults,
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
		t.Fatalf("RF3 chaos failover soak failed: %v (reasons=%v)", runErr, report.FailureReasons)
	}
	if !report.Passed {
		t.Fatalf("report.Passed=false reasons=%v", report.FailureReasons)
	}
	if report.TotalOps == 0 || report.CommittedTransfers == 0 {
		t.Fatalf("expected concurrent progress: total_ops=%d committed_transfers=%d",
			report.TotalOps, report.CommittedTransfers)
	}

	seen := make(map[rf3bench.FaultKind]bool, len(failoverFaults))
	for _, ev := range report.FaultEvents {
		if !ev.Success {
			t.Fatalf("fault %d (%s on %s) failed: %s", ev.Sequence, ev.Kind, ev.Target, ev.Error)
		}
		seen[ev.Kind] = true
	}
	for _, want := range failoverFaults {
		if !seen[want] {
			t.Fatalf("missing failover fault %q in events=%+v", want, report.FaultEvents)
		}
	}
	if len(report.InvariantChecks) == 0 {
		t.Fatal("expected at least one invariant verification pass")
	}
	for i, inv := range report.InvariantChecks {
		if !inv.Passed {
			t.Fatalf("invariant check %d (%s) failed: %s", i, inv.Phase, inv.Summary)
		}
	}
	if !report.LeakEvaluation.Passed {
		t.Fatalf("leak watchdog failed: %+v", report.LeakEvaluation)
	}
	if !report.DiskSpace.Passed || report.DiskSpace.FinalDiskBytes == 0 {
		t.Fatalf("disk watchdog failed: %+v", report.DiskSpace)
	}

	if err := cluster.Close(); err != nil {
		t.Fatalf("close cluster: %v", err)
	}
	closed = true
	runtime.GC()
	runtime.Gosched()
	postGoroutines := runtime.NumGoroutine()
	if postGoroutines > preTestGoroutines+16 {
		t.Fatalf("post-close goroutine leak: pre=%d post=%d (delta=%+d)",
			preTestGoroutines, postGoroutines, postGoroutines-preTestGoroutines)
	}
	var postMem runtime.MemStats
	runtime.ReadMemStats(&postMem)
	const maxPostCloseHeapGrowth = 128 << 20
	if postMem.HeapAlloc > preMem.HeapAlloc+maxPostCloseHeapGrowth {
		t.Fatalf("post-close heap leak: pre=%d post=%d (delta=%d)",
			preMem.HeapAlloc, postMem.HeapAlloc, postMem.HeapAlloc-preMem.HeapAlloc)
	}
}
