package rf3bench_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3bench"
)

// TestRF3ChaosFailoverSoak exercises concurrent reads and writes across a real
// 3-node multi-range RF3 cluster under leader transfer, node crash/restart,
// gateway failover, and latency/cancel storms. It verifies zero-tolerance
// conservation and data-integrity invariants alongside bounded memory, disk,
// and goroutine reclamation after shutdown.
func TestRF3ChaosFailoverSoak(t *testing.T) {
	const initialRanges = 3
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

	runSoakScenario(t, "RF3 chaos failover soak", 90*time.Second, cfg, func(t *testing.T, report *rf3bench.SoakReport) {
		assertAllFaultsSucceeded(t, report, failoverFaults)
		if len(report.InvariantChecks) == 0 {
			t.Fatal("expected at least one invariant verification pass")
		}
		if !report.LeakEvaluation.Passed {
			t.Fatalf("leak watchdog failed: %+v", report.LeakEvaluation)
		}
		if !report.DiskSpace.Passed || report.DiskSpace.FinalDiskBytes == 0 {
			t.Fatalf("disk watchdog failed: %+v", report.DiskSpace)
		}
	}, func(t *testing.T, _ int, preMem runtime.MemStats) {
		var postMem runtime.MemStats
		runtime.ReadMemStats(&postMem)
		const maxPostCloseHeapGrowth = 128 << 20
		if postMem.HeapAlloc > preMem.HeapAlloc+maxPostCloseHeapGrowth {
			t.Fatalf("post-close heap leak: pre=%d post=%d (delta=%d)",
				preMem.HeapAlloc, postMem.HeapAlloc, postMem.HeapAlloc-preMem.HeapAlloc)
		}
	})
}
