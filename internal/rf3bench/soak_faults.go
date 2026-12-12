package rf3bench

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// FaultKind identifies one class of production chaos fault in the soak matrix.
type FaultKind string

const (
	FaultLeaderTransfer      FaultKind = "leader_transfer"
	FaultNodeCrashRestart    FaultKind = "node_crash_restart"
	FaultLiveRangeSplit      FaultKind = "live_range_split"
	FaultGatewayFailover     FaultKind = "gateway_failover"
	FaultLiveBackupRestore   FaultKind = "live_backup_restore"
	FaultLatencyCancelStorm  FaultKind = "latency_cancel_storm"
	FaultDiskPressureENOSPC  FaultKind = "disk_pressure_enospc"
	FaultTornWALCrashRestart FaultKind = "torn_wal_crash_restart"
)

var allFaultKinds = []FaultKind{
	FaultLeaderTransfer,
	FaultNodeCrashRestart,
	FaultLiveRangeSplit,
	FaultGatewayFailover,
	FaultLiveBackupRestore,
	FaultLatencyCancelStorm,
	FaultDiskPressureENOSPC,
	FaultTornWALCrashRestart,
}

var splitCandidateTables = []string{"accounts", "ledger_entries", "customers"}

// DefaultFaultMatrix returns the complete production fault injection matrix.
func DefaultFaultMatrix() []FaultKind {
	return slices.Clone(allFaultKinds)
}

// Valid reports whether k is a supported fault kind.
func (k FaultKind) Valid() bool {
	return slices.Contains(allFaultKinds, k)
}

// FaultTargetInfo carries structured metadata about the target affected by an injected fault.
type FaultTargetInfo struct {
	Target  string            `json:"target"`
	Details map[string]string `json:"details,omitempty"`
}

// BackupVerifyInfo captures the outcome of a live HLC-consistent backup plus
// out-of-band restore integrity verification.
type BackupVerifyInfo struct {
	OperationHex     string `json:"operation_hex"`
	SnapshotHLCWall  int64  `json:"snapshot_hlc_wall"`
	SnapshotHLCLogic int32  `json:"snapshot_hlc_logical"`
	RangesBackedUp   int    `json:"ranges_backed_up"`
	ArtifactBytes    uint64 `json:"artifact_bytes"`
	RestoredAccounts int    `json:"restored_accounts"`
	RestoredLedger   int    `json:"restored_ledger"`
	RestoredTotal    int64  `json:"restored_total"`
	ExpectedTotal    int64  `json:"expected_total"`
	ConservationOK   bool   `json:"conservation_ok"`
	LedgerReconciled bool   `json:"ledger_reconciled"`
	PermitVerified   bool   `json:"permit_verified"`
	ElapsedMS        int64  `json:"elapsed_ms"`
	Summary          string `json:"summary"`
}

// FaultEvent is one immutable record in the structured fault timeline.
type FaultEvent struct {
	Sequence          uint64            `json:"sequence"`
	Kind              FaultKind         `json:"kind"`
	StartedAt         time.Time         `json:"started_at"`
	ElapsedOffsetMS   int64             `json:"elapsed_offset_ms"`
	Target            string            `json:"target"`
	DurationMS        int64             `json:"duration_ms"`
	RecoveryLatencyMS int64             `json:"recovery_latency_ms"`
	RangesBefore      int               `json:"ranges_before"`
	RangesAfter       int               `json:"ranges_after"`
	Success           bool              `json:"success"`
	Error             string            `json:"error,omitempty"`
	Details           map[string]string `json:"details,omitempty"`
}

// PlannedFault is a deterministic fault action produced by FaultSchedule.
type PlannedFault struct {
	Sequence     uint64        `json:"sequence"`
	Kind         FaultKind     `json:"kind"`
	NodeIdx      int           `json:"node_idx"`
	RangeHint    int           `json:"range_hint"`
	Table        string        `json:"table"`
	HoldDuration time.Duration `json:"hold_duration"`
	LatencyDelay time.Duration `json:"latency_delay"`
	CancelOps    int           `json:"cancel_ops"`
}

// FaultSchedule deterministically generates PlannedFault events from a seed so
// any chaos scenario can be reproduced identically across runs.
type FaultSchedule struct {
	rng       *rand.Rand
	enabled   []FaultKind
	nodeCount int
	seq       uint64
	cycle     []FaultKind
	cyclePos  int
}

// NewFaultSchedule constructs a deterministic fault schedule seeded from seed.
func NewFaultSchedule(seed uint64, enabled []FaultKind, nodeCount int) *FaultSchedule {
	if len(enabled) == 0 {
		enabled = DefaultFaultMatrix()
	} else {
		enabled = slices.Clone(enabled)
	}
	if nodeCount <= 0 {
		nodeCount = 3
	}
	s := &FaultSchedule{
		rng:       newDeterministicRNG(seed, 0xfa017),
		enabled:   enabled,
		nodeCount: nodeCount,
	}
	s.refillCycle()
	return s
}

func (s *FaultSchedule) refillCycle() {
	s.cycle = slices.Clone(s.enabled)
	// Fisher-Yates shuffle driven by deterministic PCG so every cycle covers
	// every enabled fault class once in a reproducible order.
	for i := len(s.cycle) - 1; i > 0; i-- {
		j := s.rng.IntN(i + 1)
		s.cycle[i], s.cycle[j] = s.cycle[j], s.cycle[i]
	}
	s.cyclePos = 0
}

// Next returns the next deterministic fault action.
func (s *FaultSchedule) Next() PlannedFault {
	if s.cyclePos >= len(s.cycle) {
		s.refillCycle()
	}
	kind := s.cycle[s.cyclePos]
	s.cyclePos++
	s.seq++
	return PlannedFault{
		Sequence:     s.seq,
		Kind:         kind,
		NodeIdx:      s.rng.IntN(s.nodeCount),
		RangeHint:    s.rng.IntN(1024),
		Table:        splitCandidateTables[s.rng.IntN(len(splitCandidateTables))],
		HoldDuration: time.Duration(80+s.rng.IntN(170)) * time.Millisecond,
		LatencyDelay: time.Duration(25+s.rng.IntN(60)) * time.Millisecond,
		CancelOps:    4 + s.rng.IntN(8),
	}
}

// PlanN returns the next n deterministic faults (useful for replay verification).
func (s *FaultSchedule) PlanN(n int) []PlannedFault {
	out := make([]PlannedFault, 0, max(n, 0))
	for i := 0; i < n; i++ {
		out = append(out, s.Next())
	}
	return out
}

func (r *SoakRunner) runFaultLoop(
	soakCtx context.Context,
	parentCtx context.Context,
	started time.Time,
	schedule *FaultSchedule,
	reportMu *sync.Mutex,
	report *SoakReport,
	triggerFailFast func(reason string),
	stopSoak context.CancelFunc,
) {
	if len(r.config.EnabledFaults) == 0 {
		return
	}
	var faultMu sync.Mutex
	var splitTimer <-chan time.Time
	var splitTicker *time.Ticker
	if r.config.SplitInterval > 0 && slices.Contains(r.config.EnabledFaults, FaultLiveRangeSplit) {
		splitTicker = time.NewTicker(r.config.SplitInterval)
		defer splitTicker.Stop()
		splitTimer = splitTicker.C
	}

	var backupTimer <-chan time.Time
	var backupTicker *time.Ticker
	if r.config.BackupInterval > 0 && slices.Contains(r.config.EnabledFaults, FaultLiveBackupRestore) {
		backupTicker = time.NewTicker(r.config.BackupInterval)
		defer backupTicker.Stop()
		backupTimer = backupTicker.C
	}

	faultTicker := time.NewTicker(r.config.FaultInterval)
	defer faultTicker.Stop()

	executedFaults := 0
	execute := func(planned PlannedFault) bool {
		faultMu.Lock()
		defer faultMu.Unlock()
		if soakCtx.Err() != nil {
			return true
		}
		event, backupInfo, fatalReason := r.executePlannedFault(parentCtx, started, planned)
		reportMu.Lock()
		report.FaultEvents = append(report.FaultEvents, event)
		if backupInfo != nil {
			report.BackupChecks = append(report.BackupChecks, *backupInfo)
		}
		reportMu.Unlock()
		if fatalReason != "" {
			triggerFailFast(fatalReason)
			return true
		}
		executedFaults++
		if r.config.StopAfterFaultEvents > 0 && executedFaults >= r.config.StopAfterFaultEvents {
			if stopSoak != nil {
				stopSoak()
			}
			return true
		}
		return false
	}

	for {
		select {
		case <-soakCtx.Done():
			return
		case <-faultTicker.C:
			planned := schedule.Next()
			// If dedicated split/backup timers are configured and we already hit MaxRanges,
			// gracefully skip excess splits by picking the next scheduled action.
			if planned.Kind == FaultLiveRangeSplit && r.cluster.RangeCount() >= r.config.MaxRanges {
				continue
			}
			if execute(planned) {
				return
			}
		case <-splitTimer:
			if r.cluster.RangeCount() >= r.config.MaxRanges {
				continue
			}
			planned := schedule.Next()
			planned.Kind = FaultLiveRangeSplit
			if execute(planned) {
				return
			}
		case <-backupTimer:
			planned := schedule.Next()
			planned.Kind = FaultLiveBackupRestore
			if execute(planned) {
				return
			}
		}
	}
}

func (r *SoakRunner) executePlannedFault(
	parentCtx context.Context,
	soakStarted time.Time,
	planned PlannedFault,
) (FaultEvent, *BackupVerifyInfo, string) {
	faultStart := time.Now()
	rangesBefore := r.cluster.RangeCount()
	event := FaultEvent{
		Sequence:        planned.Sequence,
		Kind:            planned.Kind,
		StartedAt:       faultStart.UTC(),
		ElapsedOffsetMS: faultStart.Sub(soakStarted).Milliseconds(),
		RangesBefore:    rangesBefore,
	}

	opBudget := max(r.config.RecoveryTimeout, 15*time.Second)
	faultCtx, cancel := context.WithTimeout(parentCtx, opBudget)
	defer cancel()

	var (
		targetInfo  FaultTargetInfo
		backupInfo  *BackupVerifyInfo
		faultErr    error
		fatalReason string
	)

	switch planned.Kind {
	case FaultLeaderTransfer:
		targetInfo, faultErr = r.cluster.TransferLeader(faultCtx, planned.RangeHint)
	case FaultNodeCrashRestart:
		targetInfo, faultErr = r.cluster.CrashAndRestartNode(faultCtx, planned.NodeIdx, planned.HoldDuration)
	case FaultLiveRangeSplit:
		if rangesBefore < r.config.MaxRanges {
			targetInfo, faultErr = r.cluster.SplitRange(faultCtx, planned.Table, planned.RangeHint)
		} else {
			targetInfo = FaultTargetInfo{Target: "max_ranges_reached"}
		}
	case FaultGatewayFailover:
		targetInfo, faultErr = r.cluster.FailoverGateway(faultCtx)
	case FaultLiveBackupRestore:
		var info BackupVerifyInfo
		info, faultErr = r.cluster.BackupAndVerifyRestore(
			faultCtx,
			r.config.ExpectedTotalBalance(),
			r.config.Accounts,
			r.config.InitialBalance,
		)
		backupInfo = &info
		targetInfo = FaultTargetInfo{
			Target: fmt.Sprintf("backup:%s", info.OperationHex),
			Details: map[string]string{
				"ranges":          fmt.Sprintf("%d", info.RangesBackedUp),
				"artifact_bytes":  fmt.Sprintf("%d", info.ArtifactBytes),
				"conservation_ok": fmt.Sprintf("%t", info.ConservationOK),
				"permit_verified": fmt.Sprintf("%t", info.PermitVerified),
			},
		}
		if faultErr == nil && (!info.ConservationOK || !info.LedgerReconciled || !info.PermitVerified) {
			fatalReason = fmt.Sprintf("backup/restore integrity failure: %s", info.Summary)
			faultErr = fmt.Errorf("%w: %s", ErrSoakInvariantViolation, info.Summary)
		}
	case FaultLatencyCancelStorm:
		targetInfo, faultErr = r.cluster.InjectLatencyAndCancelStorm(faultCtx, planned.NodeIdx, planned.LatencyDelay, planned.CancelOps)
	case FaultDiskPressureENOSPC:
		targetInfo, faultErr = r.cluster.InjectDiskPressureENOSPC(faultCtx, planned.HoldDuration)
		if faultErr != nil {
			fatalReason = fmt.Sprintf("disk_pressure_enospc survivability failure: %v", faultErr)
		}
	case FaultTornWALCrashRestart:
		targetInfo, faultErr = r.cluster.CrashWithTornWALAndRestartNode(faultCtx, planned.NodeIdx, planned.HoldDuration, planned.Sequence)
		if faultErr != nil {
			fatalReason = fmt.Sprintf("torn_wal_crash_restart durability failure: %v", faultErr)
		}
	default:
		faultErr = fmt.Errorf("unsupported fault kind %q", planned.Kind)
	}

	event.DurationMS = time.Since(faultStart).Milliseconds()
	event.Target = targetInfo.Target
	event.Details = targetInfo.Details
	event.RangesAfter = r.cluster.RangeCount()

	// Measure cluster quorum/liveness recovery right after every fault.
	recStart := time.Now()
	recCtx, recCancel := context.WithTimeout(parentCtx, r.config.RecoveryTimeout)
	recErr := r.cluster.WaitClusterHealthy(recCtx)
	recCancel()
	event.RecoveryLatencyMS = time.Since(recStart).Milliseconds()

	if recErr != nil {
		if faultErr == nil {
			faultErr = fmt.Errorf("%w: after %s: %v", ErrSoakRecoveryTimeout, planned.Kind, recErr)
		}
		if fatalReason == "" {
			fatalReason = fmt.Sprintf("cluster failed recovery after %s within %s: %v",
				planned.Kind, r.config.RecoveryTimeout, recErr)
		}
	}

	if faultErr != nil {
		event.Success = false
		event.Error = faultErr.Error()
	} else {
		event.Success = true
	}
	return event, backupInfo, fatalReason
}
