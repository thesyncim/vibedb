package rf3bench

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

const SoakReportSchemaVersion = 2

// ResourceSample is one point-in-time memory, goroutine, FD, disk-footprint,
// and throughput cut.
type ResourceSample struct {
	ElapsedMS            int64   `json:"elapsed_ms"`
	HeapAllocBytes       uint64  `json:"heap_alloc_bytes"`
	HeapInuseBytes       uint64  `json:"heap_inuse_bytes"`
	HeapObjects          uint64  `json:"heap_objects"`
	SysBytes             uint64  `json:"sys_bytes"`
	NumGC                uint32  `json:"num_gc"`
	Goroutines           int     `json:"goroutines"`
	OpenFDs              int     `json:"open_fds"`
	DiskBytes            uint64  `json:"disk_bytes"`
	DiskAllocatedBytes   uint64  `json:"disk_allocated_bytes"`
	VJCBytes             uint64  `json:"vjc_bytes"`
	VJCFiles             int     `json:"vjc_files"`
	LargestVJCBytes      uint64  `json:"largest_vjc_bytes"`
	RecoveryJournalBytes uint64  `json:"recovery_journal_bytes"`
	RaftWALBytes         uint64  `json:"raft_wal_bytes"`
	CheckpointBytes      uint64  `json:"checkpoint_bytes"`
	SnapshotBytes        uint64  `json:"snapshot_bytes"`
	WALSegmentCount      int     `json:"wal_segment_count"`
	LogicalDataBytes     uint64  `json:"logical_data_bytes"`
	CommittedOps         uint64  `json:"committed_ops"`
	WindowTPS            float64 `json:"window_tps"`
	P50MS                float64 `json:"p50_ms"`
	P95MS                float64 `json:"p95_ms"`
	P99MS                float64 `json:"p99_ms"`
	ActiveRanges         int     `json:"active_ranges"`
}

// DiskGuardTelemetry exposes live resourceguard.DiskSpaceGuard counters from the cluster.
type DiskGuardTelemetry struct {
	Tier            string `json:"tier"`
	UserRejections  uint64 `json:"user_rejections"`
	BulkRejections  uint64 `json:"bulk_rejections"`
	ReclaimTriggers uint64 `json:"reclaim_triggers"`
}

// DiskSpaceEvaluation captures on-disk growth, space amplification, and live
// WAL/checkpoint reclamation verification across all RF3 node data directories.
type DiskSpaceEvaluation struct {
	BaselineDiskBytes         uint64   `json:"baseline_disk_bytes"`
	PeakDiskBytes             uint64   `json:"peak_disk_bytes"`
	FinalDiskBytes            uint64   `json:"final_disk_bytes"`
	DiskGrowthBytes           uint64   `json:"disk_growth_bytes"`
	MaxDiskGrowthBytes        uint64   `json:"max_disk_growth_bytes"`
	BaselineAllocatedBytes    uint64   `json:"baseline_allocated_bytes"`
	PeakAllocatedBytes        uint64   `json:"peak_allocated_bytes"`
	FinalAllocatedBytes       uint64   `json:"final_allocated_bytes"`
	LogicalDataBytes          uint64   `json:"logical_data_bytes"`
	DiskSpaceAmpRatio         float64  `json:"disk_space_amp_ratio"`
	MaxDiskAmpRatio           float64  `json:"max_disk_amp_ratio,omitempty"`
	BaselineWALSegmentCount   int      `json:"baseline_wal_segment_count"`
	PeakWALSegmentCount       int      `json:"peak_wal_segment_count"`
	WALSegmentCount           int      `json:"wal_segment_count"`
	FinalVJCBytes             uint64   `json:"final_vjc_bytes"`
	FinalRecoveryJournalBytes uint64   `json:"final_recovery_journal_bytes"`
	FinalRaftWALBytes         uint64   `json:"final_raft_wal_bytes"`
	FinalCheckpointBytes      uint64   `json:"final_checkpoint_bytes"`
	FinalSnapshotBytes        uint64   `json:"final_snapshot_bytes"`
	MonotonicDiskStreak       int      `json:"monotonic_disk_streak"`
	Passed                    bool     `json:"passed"`
	Reasons                   []string `json:"reasons,omitempty"`
}

// ENOSPCSurvivability summarizes ENOSPC disk-pressure tier survivability and
// power-loss torn-WAL crash-restart durability outcomes across the soak run.
type ENOSPCSurvivability struct {
	Injections              int    `json:"injections"`
	SuccessfulRecoveries    int    `json:"successful_recoveries"`
	UserWritesRejected53100 uint64 `json:"user_writes_rejected_53100"`
	BulkWritesRejected53100 uint64 `json:"bulk_writes_rejected_53100"`
	ReclaimTriggers         uint64 `json:"reclaim_triggers"`
	CriticalWALChecksPassed int    `json:"critical_wal_checks_passed"`
	TornWALInjections       int    `json:"torn_wal_injections"`
	TornWALRecoveries       int    `json:"torn_wal_recoveries"`
	TornWALBytesTruncated   uint64 `json:"torn_wal_bytes_truncated"`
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
	SchemaVersion        int                 `json:"schema_version"`
	StartedAt            time.Time           `json:"started_at"`
	FinishedAt           time.Time           `json:"finished_at"`
	ElapsedMS            int64               `json:"elapsed_ms"`
	GoVersion            string              `json:"go_version"`
	GOOS                 string              `json:"goos"`
	GOARCH               string              `json:"goarch"`
	GOMAXPROCS           int                 `json:"gomaxprocs"`
	Config               SoakConfig          `json:"config"`
	InitialRanges        int                 `json:"initial_ranges"`
	FinalRanges          int                 `json:"final_ranges"`
	InitialByTable       map[string]int      `json:"initial_ranges_by_table,omitempty"`
	FinalByTable         map[string]int      `json:"final_ranges_by_table,omitempty"`
	TotalOps             uint64              `json:"total_ops"`
	CommittedTransfers   uint64              `json:"committed_transfers"`
	AbortedConflicts     uint64              `json:"aborted_conflicts"`
	AbortedTransient     uint64              `json:"aborted_transient"`
	AbortedDiskFull      uint64              `json:"aborted_disk_full"`
	AmbiguousVerified    uint64              `json:"ambiguous_verified"`
	AmbiguousCommitted   uint64              `json:"ambiguous_committed"`
	AmbiguousAborted     uint64              `json:"ambiguous_aborted"`
	ReadYourWritesChecks uint64              `json:"read_your_writes_checks"`
	ThroughputOpsPerSec  float64             `json:"throughput_ops_per_sec"`
	LatencyP50MS         float64             `json:"latency_p50_ms"`
	LatencyP95MS         float64             `json:"latency_p95_ms"`
	LatencyP99MS         float64             `json:"latency_p99_ms"`
	LatencyMaxMS         float64             `json:"latency_max_ms"`
	OpBreakdown          map[string]uint64   `json:"op_breakdown"`
	ErrorBreakdown       map[string]uint64   `json:"error_breakdown"`
	InvariantChecks      []InvariantResult   `json:"invariant_checks"`
	FaultEvents          []FaultEvent        `json:"fault_events"`
	BackupChecks         []BackupVerifyInfo  `json:"backup_checks"`
	BaselineResource     ResourceSample      `json:"baseline_resource"`
	FinalResource        ResourceSample      `json:"final_resource"`
	ResourceSamples      []ResourceSample    `json:"resource_samples"`
	LeakEvaluation       LeakEvaluation      `json:"leak_evaluation"`
	DiskSpace            DiskSpaceEvaluation `json:"disk_space"`
	ENOSPCSurvivability  ENOSPCSurvivability `json:"enospc_survivability"`
	Passed               bool                `json:"passed"`
	FailureReasons       []string            `json:"failure_reasons,omitempty"`
}

func captureResourceSample(started time.Time, tracker *workloadTracker, cluster SoakCluster, forceGC bool) ResourceSample {
	if forceGC {
		runtime.GC()
		// Allow brief scheduler yield for closing goroutines to exit cleanly.
		runtime.Gosched()
		runtime.GC()
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	p50, p95, p99, _ := tracker.hist.percentilesMS()
	var disk DiskFootprintSample
	if cluster != nil {
		if measured, err := cluster.MeasureDiskFootprint(); err == nil {
			disk = measured
		}
	}
	logicalBytes := tracker.logicalDataBytes()
	if disk.LogicalDataBytes > logicalBytes {
		logicalBytes = disk.LogicalDataBytes
	}
	activeRanges := 0
	if cluster != nil {
		activeRanges = cluster.RangeCount()
	}
	return ResourceSample{
		ElapsedMS:            time.Since(started).Milliseconds(),
		HeapAllocBytes:       ms.HeapAlloc,
		HeapInuseBytes:       ms.HeapInuse,
		HeapObjects:          ms.HeapObjects,
		SysBytes:             ms.Sys,
		NumGC:                ms.NumGC,
		Goroutines:           runtime.NumGoroutine(),
		OpenFDs:              countOpenFDs(),
		DiskBytes:            disk.TotalBytes,
		DiskAllocatedBytes:   disk.AllocatedBytes,
		VJCBytes:             disk.VJCBytes,
		VJCFiles:             disk.VJCFiles,
		LargestVJCBytes:      disk.LargestVJCBytes,
		RecoveryJournalBytes: disk.RecoveryJournalBytes,
		RaftWALBytes:         disk.RaftWALBytes,
		CheckpointBytes:      disk.CheckpointBytes,
		SnapshotBytes:        disk.SnapshotBytes,
		WALSegmentCount:      disk.WALSegmentCount,
		LogicalDataBytes:     logicalBytes,
		CommittedOps:         tracker.totalOps(),
		P50MS:                p50,
		P95MS:                p95,
		P99MS:                p99,
		ActiveRanges:         activeRanges,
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

// EvaluateDiskSpace evaluates on-disk growth, space amplification, and WAL
// segment reclamation bounds across all sampled RF3 node data directories
// without unsigned underflow when live reclamation shrinks disk footprint.
func EvaluateDiskSpace(
	baseline ResourceSample,
	final ResourceSample,
	samples []ResourceSample,
	maxDiskGrowthBytes uint64,
	maxDiskAmpRatio float64,
) DiskSpaceEvaluation {
	eval := DiskSpaceEvaluation{
		BaselineDiskBytes:         baseline.DiskBytes,
		PeakDiskBytes:             max(baseline.DiskBytes, final.DiskBytes),
		FinalDiskBytes:            final.DiskBytes,
		MaxDiskGrowthBytes:        maxDiskGrowthBytes,
		BaselineAllocatedBytes:    baseline.DiskAllocatedBytes,
		PeakAllocatedBytes:        max(baseline.DiskAllocatedBytes, final.DiskAllocatedBytes),
		FinalAllocatedBytes:       final.DiskAllocatedBytes,
		LogicalDataBytes:          final.LogicalDataBytes,
		MaxDiskAmpRatio:           maxDiskAmpRatio,
		BaselineWALSegmentCount:   baseline.WALSegmentCount,
		PeakWALSegmentCount:       max(baseline.WALSegmentCount, final.WALSegmentCount),
		WALSegmentCount:           final.WALSegmentCount,
		FinalVJCBytes:             final.VJCBytes,
		FinalRecoveryJournalBytes: final.RecoveryJournalBytes,
		FinalRaftWALBytes:         final.RaftWALBytes,
		FinalCheckpointBytes:      final.CheckpointBytes,
		FinalSnapshotBytes:        final.SnapshotBytes,
		Passed:                    true,
	}
	if final.DiskBytes > baseline.DiskBytes {
		eval.DiskGrowthBytes = final.DiskBytes - baseline.DiskBytes
	}
	if eval.FinalDiskBytes > 0 && eval.LogicalDataBytes > 0 {
		eval.DiskSpaceAmpRatio = float64(eval.FinalDiskBytes) / float64(eval.LogicalDataBytes)
	}

	dStreak, maxDStreak := 0, 0
	for i, s := range samples {
		if s.DiskBytes > eval.PeakDiskBytes {
			eval.PeakDiskBytes = s.DiskBytes
		}
		if s.DiskAllocatedBytes > eval.PeakAllocatedBytes {
			eval.PeakAllocatedBytes = s.DiskAllocatedBytes
		}
		if s.WALSegmentCount > eval.PeakWALSegmentCount {
			eval.PeakWALSegmentCount = s.WALSegmentCount
		}
		if i > 0 {
			if s.DiskBytes > samples[i-1].DiskBytes {
				dStreak++
				if dStreak > maxDStreak {
					maxDStreak = dStreak
				}
			} else {
				dStreak = 0
			}
		}
	}
	eval.MonotonicDiskStreak = maxDStreak

	if maxDiskGrowthBytes > 0 && eval.DiskGrowthBytes > maxDiskGrowthBytes {
		eval.Passed = false
		eval.Reasons = append(eval.Reasons, fmt.Sprintf(
			"disk growth bound exceeded: growth=%d bytes (baseline=%d final=%d peak=%d) exceeds max=%d bytes",
			eval.DiskGrowthBytes, baseline.DiskBytes, final.DiskBytes, eval.PeakDiskBytes, maxDiskGrowthBytes,
		))
	}
	if maxDiskAmpRatio > 0 && eval.DiskSpaceAmpRatio > maxDiskAmpRatio {
		eval.Passed = false
		eval.Reasons = append(eval.Reasons, fmt.Sprintf(
			"disk space amplification exceeded: ratio=%.2fx (final=%d logical=%d) exceeds max=%.2fx",
			eval.DiskSpaceAmpRatio, eval.FinalDiskBytes, eval.LogicalDataBytes, maxDiskAmpRatio,
		))
	}
	return eval
}

func summarizeENOSPCSurvivability(
	events []FaultEvent,
	guardStats DiskGuardTelemetry,
	workerDiskFullRejections uint64,
) ENOSPCSurvivability {
	out := ENOSPCSurvivability{
		UserWritesRejected53100: max(guardStats.UserRejections, workerDiskFullRejections),
		BulkWritesRejected53100: guardStats.BulkRejections,
		ReclaimTriggers:         guardStats.ReclaimTriggers,
	}
	for _, ev := range events {
		switch ev.Kind {
		case FaultDiskPressureENOSPC:
			out.Injections++
			if ev.Success {
				out.SuccessfulRecoveries++
				if ev.Details["critical_wal_alive"] == "true" {
					out.CriticalWALChecksPassed++
				}
			}
		case FaultTornWALCrashRestart:
			out.TornWALInjections++
			if ev.Success {
				out.TornWALRecoveries++
				if raw := ev.Details["torn_bytes"]; raw != "" {
					if n, err := strconv.ParseUint(raw, 10, 64); err == nil {
						out.TornWALBytesTruncated += n
					}
				}
			}
		}
	}
	return out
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
	fmt.Fprintf(&b, "| Retriable Aborts | conflicts=`%d`, transient=`%d`, disk_full_53100=`%d`, ambiguous_verified=`%d` (committed=`%d`, aborted=`%d`) |\n",
		report.AbortedConflicts, report.AbortedTransient, report.AbortedDiskFull, report.AmbiguousVerified, report.AmbiguousCommitted, report.AmbiguousAborted)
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
		switch {
		case chk.Unobserved:
			status = "UNOBSERVED: " + chk.Summary
		case !chk.Passed:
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
	fmt.Fprintf(&b, "| Open FDs | %d | %d | - | %+d | informational |\n\n",
		leak.BaselineOpenFDs, leak.FinalOpenFDs, leak.FinalOpenFDs-leak.BaselineOpenFDs)

	disk := report.DiskSpace
	diskVerdict := "PASS"
	if !disk.Passed {
		diskVerdict = "FAIL"
	}
	ampLimit := "informational"
	if disk.MaxDiskAmpRatio > 0 {
		ampLimit = fmt.Sprintf("<= %.2fx", disk.MaxDiskAmpRatio)
	}
	growthLimit := "informational"
	if disk.MaxDiskGrowthBytes > 0 {
		growthLimit = fmt.Sprintf("<= %.2f MiB", bytesToMiB(disk.MaxDiskGrowthBytes))
	}
	fmt.Fprintf(&b, "## Space-Amplification & Reclamation Watchdog (%s)\n\n", diskVerdict)
	fmt.Fprintf(&b, "| Storage Metric | Baseline | Final | Peak | Delta / Ratio | Limit |\n")
	fmt.Fprintf(&b, "|---|---:|---:|---:|---:|---:|\n")
	fmt.Fprintf(&b, "| Total Disk (MiB) | %.2f | %.2f | %.2f | +%.2f MiB | %s |\n",
		bytesToMiB(disk.BaselineDiskBytes), bytesToMiB(disk.FinalDiskBytes),
		bytesToMiB(disk.PeakDiskBytes), bytesToMiB(disk.DiskGrowthBytes), growthLimit)
	fmt.Fprintf(&b, "| Allocated Blocks (MiB) | %.2f | %.2f | %.2f | - | informational |\n",
		bytesToMiB(disk.BaselineAllocatedBytes), bytesToMiB(disk.FinalAllocatedBytes),
		bytesToMiB(disk.PeakAllocatedBytes))
	fmt.Fprintf(&b, "| Logical Data / Space Amp | - | %.2f KiB | - | %.2fx | %s |\n",
		float64(disk.LogicalDataBytes)/1024.0, disk.DiskSpaceAmpRatio, ampLimit)
	fmt.Fprintf(&b, "| Raft WAL Segments | %d | %d | %d | %+d | bounded |\n",
		disk.BaselineWALSegmentCount, disk.WALSegmentCount, disk.PeakWALSegmentCount,
		disk.WALSegmentCount-disk.BaselineWALSegmentCount)
	fmt.Fprintf(&b, "| Breakdown (Final MiB) | `.vjc`=%.2f | `.rjournal`=%.2f | `WAL`=%.2f | `chk`=%.2f | `snap`=%.2f |\n\n",
		bytesToMiB(disk.FinalVJCBytes), bytesToMiB(disk.FinalRecoveryJournalBytes),
		bytesToMiB(disk.FinalRaftWALBytes), bytesToMiB(disk.FinalCheckpointBytes),
		bytesToMiB(disk.FinalSnapshotBytes))

	fmt.Fprintf(&b, "| Elapsed (s) | Ops | Ranges | Disk (MiB) | Allocated (MiB) | `.vjc` (MiB) | `.vjc` files | Largest `.vjc` (MiB) | WAL (MiB) | WAL segments |\n")
	fmt.Fprintf(&b, "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	step := max(len(report.ResourceSamples)/16, 1)
	for i, sample := range report.ResourceSamples {
		if i%step != 0 && i != len(report.ResourceSamples)-1 {
			continue
		}
		fmt.Fprintf(&b, "| %d | %d | %d | %.2f | %.2f | %.2f | %d | %.2f | %.2f | %d |\n",
			sample.ElapsedMS/1000, sample.CommittedOps, sample.ActiveRanges, bytesToMiB(sample.DiskBytes),
			bytesToMiB(sample.DiskAllocatedBytes), bytesToMiB(sample.VJCBytes), sample.VJCFiles,
			bytesToMiB(sample.LargestVJCBytes), bytesToMiB(sample.RaftWALBytes), sample.WALSegmentCount)
	}
	fmt.Fprintf(&b, "\n")

	enospc := report.ENOSPCSurvivability
	fmt.Fprintf(&b, "## ENOSPC & Torn-WAL Durability Survivability\n\n")
	fmt.Fprintf(&b, "| Durability Metric | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| ENOSPC Disk-Pressure Cycles | `%d/%d` recovered (`Normal -> SoftPressure -> HardReserve -> Normal`) |\n",
		enospc.SuccessfulRecoveries, enospc.Injections)
	fmt.Fprintf(&b, "| Clean `53100` Rejections | user=`%d`, bulk=`%d`, reclaim_triggers=`%d` |\n",
		enospc.UserWritesRejected53100, enospc.BulkWritesRejected53100, enospc.ReclaimTriggers)
	fmt.Fprintf(&b, "| Critical Raft WAL Liveness During HardReserve | `%d` verified |\n",
		enospc.CriticalWALChecksPassed)
	fmt.Fprintf(&b, "| Torn-WAL Crash-Restart Recoveries | `%d/%d` recovered (`%d` torn tail bytes truncated) |\n",
		enospc.TornWALRecoveries, enospc.TornWALInjections, enospc.TornWALBytesTruncated)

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
