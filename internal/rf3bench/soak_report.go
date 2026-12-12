package rf3bench

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"strings"
	"time"
)

const SoakReportSchemaVersion = 1

// ResourceSample is one point-in-time memory, goroutine, FD, and throughput cut.
type ResourceSample struct {
	ElapsedMS      int64   `json:"elapsed_ms"`
	HeapAllocBytes uint64  `json:"heap_alloc_bytes"`
	HeapInuseBytes uint64  `json:"heap_inuse_bytes"`
	HeapObjects    uint64  `json:"heap_objects"`
	SysBytes       uint64  `json:"sys_bytes"`
	NumGC          uint32  `json:"num_gc"`
	Goroutines     int     `json:"goroutines"`
	OpenFDs        int     `json:"open_fds"`
	CommittedOps   uint64  `json:"committed_ops"`
	WindowTPS      float64 `json:"window_tps"`
	P50MS          float64 `json:"p50_ms"`
	P95MS          float64 `json:"p95_ms"`
	P99MS          float64 `json:"p99_ms"`
	ActiveRanges   int     `json:"active_ranges"`
}

// LeakEvaluation captures the post-quiesce goroutine and heap leak verdict.
type LeakEvaluation struct {
	BaselineGoroutines       int      `json:"baseline_goroutines"`
	FinalGoroutines          int      `json:"final_goroutines"`
	PeakGoroutines           int      `json:"peak_goroutines"`
	GoroutineGrowth          int      `json:"goroutine_growth"`
	MaxGoroutineGrowth       int      `json:"max_goroutine_growth"`
	BaselineHeapAllocBytes   uint64   `json:"baseline_heap_alloc_bytes"`
	FinalHeapAllocBytes      uint64   `json:"final_heap_alloc_bytes"`
	PeakHeapAllocBytes       uint64   `json:"peak_heap_alloc_bytes"`
	HeapGrowthBytes          uint64   `json:"heap_growth_bytes"`
	MaxHeapGrowthBytes       uint64   `json:"max_heap_growth_bytes"`
	BaselineOpenFDs          int      `json:"baseline_open_fds"`
	FinalOpenFDs             int      `json:"final_open_fds"`
	MonotonicGoroutineStreak int      `json:"monotonic_goroutine_streak"`
	MonotonicHeapStreak      int      `json:"monotonic_heap_streak"`
	Passed                   bool     `json:"passed"`
	Reasons                  []string `json:"reasons,omitempty"`
}

// SoakReport is the complete structured evidence record of a multi-range chaos soak run.
type SoakReport struct {
	SchemaVersion        int                `json:"schema_version"`
	StartedAt            time.Time          `json:"started_at"`
	FinishedAt           time.Time          `json:"finished_at"`
	ElapsedMS            int64              `json:"elapsed_ms"`
	GoVersion            string             `json:"go_version"`
	GOOS                 string             `json:"goos"`
	GOARCH               string             `json:"goarch"`
	GOMAXPROCS           int                `json:"gomaxprocs"`
	Config               SoakConfig         `json:"config"`
	InitialRanges        int                `json:"initial_ranges"`
	FinalRanges          int                `json:"final_ranges"`
	InitialByTable       map[string]int     `json:"initial_ranges_by_table,omitempty"`
	FinalByTable         map[string]int     `json:"final_ranges_by_table,omitempty"`
	TotalOps             uint64             `json:"total_ops"`
	CommittedTransfers   uint64             `json:"committed_transfers"`
	AbortedConflicts     uint64             `json:"aborted_conflicts"`
	AbortedTransient     uint64             `json:"aborted_transient"`
	AmbiguousVerified    uint64             `json:"ambiguous_verified"`
	AmbiguousCommitted   uint64             `json:"ambiguous_committed"`
	AmbiguousAborted     uint64             `json:"ambiguous_aborted"`
	ReadYourWritesChecks uint64             `json:"read_your_writes_checks"`
	ThroughputOpsPerSec  float64            `json:"throughput_ops_per_sec"`
	LatencyP50MS         float64            `json:"latency_p50_ms"`
	LatencyP95MS         float64            `json:"latency_p95_ms"`
	LatencyP99MS         float64            `json:"latency_p99_ms"`
	LatencyMaxMS         float64            `json:"latency_max_ms"`
	OpBreakdown          map[string]uint64  `json:"op_breakdown"`
	ErrorBreakdown       map[string]uint64  `json:"error_breakdown"`
	InvariantChecks      []InvariantResult  `json:"invariant_checks"`
	FaultEvents          []FaultEvent       `json:"fault_events"`
	BackupChecks         []BackupVerifyInfo `json:"backup_checks"`
	BaselineResource     ResourceSample     `json:"baseline_resource"`
	FinalResource        ResourceSample     `json:"final_resource"`
	ResourceSamples      []ResourceSample   `json:"resource_samples"`
	LeakEvaluation       LeakEvaluation     `json:"leak_evaluation"`
	Passed               bool               `json:"passed"`
	FailureReasons       []string           `json:"failure_reasons,omitempty"`
}

func captureResourceSample(started time.Time, tracker *workloadTracker, activeRanges int, forceGC bool) ResourceSample {
	if forceGC {
		runtime.GC()
		// Allow brief scheduler yield for closing goroutines to exit cleanly.
		runtime.Gosched()
		runtime.GC()
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	p50, p95, p99, _ := tracker.hist.percentilesMS()
	return ResourceSample{
		ElapsedMS:      time.Since(started).Milliseconds(),
		HeapAllocBytes: ms.HeapAlloc,
		HeapInuseBytes: ms.HeapInuse,
		HeapObjects:    ms.HeapObjects,
		SysBytes:       ms.Sys,
		NumGC:          ms.NumGC,
		Goroutines:     runtime.NumGoroutine(),
		OpenFDs:        countOpenFDs(),
		CommittedOps:   tracker.totalOps(),
		P50MS:          p50,
		P95MS:          p95,
		P99MS:          p99,
		ActiveRanges:   activeRanges,
	}
}

// countOpenFDs returns a best-effort open file descriptor count using /proc/self/fd
// (Linux) or /dev/fd (macOS/BSD). Returns -1 if neither path is available.
func countOpenFDs() int {
	for _, dir := range []string{"/proc/self/fd", "/dev/fd"} {
		entries, err := os.ReadDir(dir)
		if err == nil {
			// Subtract 1 for the directory handle opened by os.ReadDir itself.
			if len(entries) > 0 {
				return len(entries) - 1
			}
			return 0
		}
	}
	return -1
}

// EvaluateLeaks evaluates post-quiesce goroutine and live-heap growth against
// configured bounds without unsigned underflow when reclamation shrinks heap.
func EvaluateLeaks(
	baseline ResourceSample,
	final ResourceSample,
	samples []ResourceSample,
	maxGoroutineGrowth int,
	maxHeapGrowthBytes uint64,
) LeakEvaluation {
	eval := LeakEvaluation{
		BaselineGoroutines:     baseline.Goroutines,
		FinalGoroutines:        final.Goroutines,
		PeakGoroutines:         max(baseline.Goroutines, final.Goroutines),
		GoroutineGrowth:        final.Goroutines - baseline.Goroutines,
		MaxGoroutineGrowth:     maxGoroutineGrowth,
		BaselineHeapAllocBytes: baseline.HeapAllocBytes,
		FinalHeapAllocBytes:    final.HeapAllocBytes,
		PeakHeapAllocBytes:     max(baseline.HeapAllocBytes, final.HeapAllocBytes),
		MaxHeapGrowthBytes:     maxHeapGrowthBytes,
		BaselineOpenFDs:        baseline.OpenFDs,
		FinalOpenFDs:           final.OpenFDs,
		Passed:                 true,
	}
	if final.HeapAllocBytes > baseline.HeapAllocBytes {
		eval.HeapGrowthBytes = final.HeapAllocBytes - baseline.HeapAllocBytes
	}

	gStreak, maxGStreak := 0, 0
	hStreak, maxHStreak := 0, 0
	for i, s := range samples {
		if s.Goroutines > eval.PeakGoroutines {
			eval.PeakGoroutines = s.Goroutines
		}
		if s.HeapAllocBytes > eval.PeakHeapAllocBytes {
			eval.PeakHeapAllocBytes = s.HeapAllocBytes
		}
		if i > 0 {
			prev := samples[i-1]
			if s.Goroutines > prev.Goroutines {
				gStreak++
				if gStreak > maxGStreak {
					maxGStreak = gStreak
				}
			} else {
				gStreak = 0
			}
			if s.HeapAllocBytes > prev.HeapAllocBytes {
				hStreak++
				if hStreak > maxHStreak {
					maxHStreak = hStreak
				}
			} else {
				hStreak = 0
			}
		}
	}
	eval.MonotonicGoroutineStreak = maxGStreak
	eval.MonotonicHeapStreak = maxHStreak

	if eval.GoroutineGrowth > maxGoroutineGrowth {
		eval.Passed = false
		eval.Reasons = append(eval.Reasons, fmt.Sprintf(
			"goroutine leak: growth=%d (baseline=%d final=%d) exceeds max=%d",
			eval.GoroutineGrowth, baseline.Goroutines, final.Goroutines, maxGoroutineGrowth,
		))
	}
	if eval.HeapGrowthBytes > maxHeapGrowthBytes {
		eval.Passed = false
		eval.Reasons = append(eval.Reasons, fmt.Sprintf(
			"heap leak: growth=%d bytes (baseline=%d final=%d) exceeds max=%d bytes",
			eval.HeapGrowthBytes, baseline.HeapAllocBytes, final.HeapAllocBytes, maxHeapGrowthBytes,
		))
	}
	return eval
}

// RenderSoakReportJSON encodes report as deterministic indented JSON.
func RenderSoakReportJSON(w io.Writer, report *SoakReport) error {
	if w == nil || report == nil {
		return ErrInvalidReport
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(report)
}

// RenderSoakReportMarkdown writes a structured human-readable Markdown summary
// suitable for CI job summaries and artifact inspection.
func RenderSoakReportMarkdown(w io.Writer, report *SoakReport) error {
	if w == nil || report == nil {
		return ErrInvalidReport
	}
	var b strings.Builder
	verdict := "PASS"
	if !report.Passed {
		verdict = "FAIL"
	}
	fmt.Fprintf(&b, "# VibeDB RF3 Multi-Range Chaos & Soak Report (%s)\n\n", verdict)
	fmt.Fprintf(&b, "## Summary\n\n")
	fmt.Fprintf(&b, "| Metric | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Verdict | **%s** |\n", verdict)
	fmt.Fprintf(&b, "| Seed | `0x%016x` (%d) |\n", report.Config.Seed, report.Config.Seed)
	fmt.Fprintf(&b, "| Duration | `%dms` (configured `%s`) |\n", report.ElapsedMS, report.Config.Duration)
	fmt.Fprintf(&b, "| Ranges | `%d` -> `%d` |\n", report.InitialRanges, report.FinalRanges)
	fmt.Fprintf(&b, "| Workers | `%d` |\n", report.Config.Workers)
	fmt.Fprintf(&b, "| Runtime | `%s` (`%s/%s`, GOMAXPROCS=%d) |\n", report.GoVersion, report.GOOS, report.GOARCH, report.GOMAXPROCS)
	fmt.Fprintf(&b, "| Total Ops | `%d` (`%.1f ops/s`) |\n", report.TotalOps, report.ThroughputOpsPerSec)
	fmt.Fprintf(&b, "| Committed Transfers | `%d` (RYW checks: `%d`) |\n", report.CommittedTransfers, report.ReadYourWritesChecks)
	fmt.Fprintf(&b, "| Retriable Aborts | conflicts=`%d`, transient=`%d`, ambiguous_verified=`%d` (committed=`%d`, aborted=`%d`) |\n",
		report.AbortedConflicts, report.AbortedTransient, report.AmbiguousVerified, report.AmbiguousCommitted, report.AmbiguousAborted)
	fmt.Fprintf(&b, "| Latency (ms) | p50=`%.2f` p95=`%.2f` p99=`%.2f` max=`%.2f` |\n\n",
		report.LatencyP50MS, report.LatencyP95MS, report.LatencyP99MS, report.LatencyMaxMS)

	if len(report.FailureReasons) > 0 {
		fmt.Fprintf(&b, "## Failure Reasons\n\n")
		for _, reason := range report.FailureReasons {
			fmt.Fprintf(&b, "- %s\n", reason)
		}
		fmt.Fprintf(&b, "\n")
	}

	if len(report.OpBreakdown) > 0 {
		fmt.Fprintf(&b, "## Operation & Error Breakdown\n\n")
		fmt.Fprintf(&b, "| Category | Count |\n|---|---|\n")
		opKeys := sortedStringKeys(report.OpBreakdown)
		for _, k := range opKeys {
			fmt.Fprintf(&b, "| op:%s | `%d` |\n", k, report.OpBreakdown[k])
		}
		errKeys := sortedStringKeys(report.ErrorBreakdown)
		for _, k := range errKeys {
			fmt.Fprintf(&b, "| err:%s | `%d` |\n", k, report.ErrorBreakdown[k])
		}
		fmt.Fprintf(&b, "\n")
	}

	fmt.Fprintf(&b, "## Invariant Checks (Zero-Tolerance)\n\n")
	fmt.Fprintf(&b, "| Phase | Offset (ms) | Ranges | Accounts | Ledger | Total / Expected | Min Bal | Pending Intents | Result |\n")
	fmt.Fprintf(&b, "|---|---:|---:|---:|---:|---|---:|---:|---|\n")
	for _, chk := range report.InvariantChecks {
		status := "PASS"
		if !chk.Passed {
			status = "FAIL: " + chk.Summary
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %d / %d | %d | %d | %s |\n",
			chk.Phase, chk.ElapsedMS, chk.ActiveRanges, chk.AccountCount, chk.LedgerCount,
			chk.TotalBalance, chk.ExpectedBalance, chk.MinBalance, chk.PendingIntents, status)
	}
	fmt.Fprintf(&b, "\n")

	fmt.Fprintf(&b, "## Fault Injection Timeline (%d events)\n\n", len(report.FaultEvents))
	if len(report.FaultEvents) == 0 {
		fmt.Fprintf(&b, "_No faults executed._\n\n")
	} else {
		fmt.Fprintf(&b, "| Seq | Offset (ms) | Kind | Target | Duration (ms) | Recovery (ms) | Ranges | Outcome |\n")
		fmt.Fprintf(&b, "|---:|---:|---|---|---:|---:|---|---|\n")
		for _, ev := range report.FaultEvents {
			outcome := "OK"
			if !ev.Success {
				outcome = "ERR: " + ev.Error
			}
			fmt.Fprintf(&b, "| %d | %d | `%s` | `%s` | %d | %d | %d->%d | %s |\n",
				ev.Sequence, ev.ElapsedOffsetMS, ev.Kind, ev.Target,
				ev.DurationMS, ev.RecoveryLatencyMS, ev.RangesBefore, ev.RangesAfter, outcome)
		}
		fmt.Fprintf(&b, "\n")
	}

	if len(report.BackupChecks) > 0 {
		fmt.Fprintf(&b, "## Live Backup & Restore Integrity Checks\n\n")
		fmt.Fprintf(&b, "| Operation | Ranges | Artifact Bytes | Restored Total / Expected | Permit | Conservation | Elapsed (ms) |\n")
		fmt.Fprintf(&b, "|---|---:|---:|---|---|---|---:|\n")
		for _, bk := range report.BackupChecks {
			fmt.Fprintf(&b, "| `%s` | %d | %d | %d / %d | %t | %t | %d |\n",
				bk.OperationHex, bk.RangesBackedUp, bk.ArtifactBytes,
				bk.RestoredTotal, bk.ExpectedTotal, bk.PermitVerified, bk.ConservationOK && bk.LedgerReconciled, bk.ElapsedMS)
		}
		fmt.Fprintf(&b, "\n")
	}

	leak := report.LeakEvaluation
	leakVerdict := "PASS"
	if !leak.Passed {
		leakVerdict = "FAIL"
	}
	fmt.Fprintf(&b, "## Resource & Leak Watchdog (%s)\n\n", leakVerdict)
	fmt.Fprintf(&b, "| Resource | Baseline | Final | Peak | Delta | Limit |\n")
	fmt.Fprintf(&b, "|---|---:|---:|---:|---:|---:|\n")
	fmt.Fprintf(&b, "| Goroutines | %d | %d | %d | %+d | <= %d |\n",
		leak.BaselineGoroutines, leak.FinalGoroutines, leak.PeakGoroutines,
		leak.GoroutineGrowth, leak.MaxGoroutineGrowth)
	fmt.Fprintf(&b, "| HeapAlloc (MiB) | %.2f | %.2f | %.2f | +%.2f | <= %.2f |\n",
		bytesToMiB(leak.BaselineHeapAllocBytes), bytesToMiB(leak.FinalHeapAllocBytes),
		bytesToMiB(leak.PeakHeapAllocBytes), bytesToMiB(leak.HeapGrowthBytes),
		bytesToMiB(leak.MaxHeapGrowthBytes))
	fmt.Fprintf(&b, "| Open FDs | %d | %d | - | %+d | informational |\n",
		leak.BaselineOpenFDs, leak.FinalOpenFDs, leak.FinalOpenFDs-leak.BaselineOpenFDs)

	_, err := io.WriteString(w, b.String())
	return err
}

func bytesToMiB(n uint64) float64 {
	return float64(n) / (1024 * 1024)
}

func sortedStringKeys(m map[string]uint64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
