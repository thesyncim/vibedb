package resourceguard

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// SQLStateDiskFull is PostgreSQL's disk_full SQLSTATE (class 53,
// insufficient_resources).
const SQLStateDiskFull = "53100"

// ErrDiskProbeUnsupported is returned on platforms without Statfs support.
var ErrDiskProbeUnsupported = errors.New("resourceguard: free disk sampling unsupported on this platform")

type diskPressureError struct {
	msg string
}

func (e *diskPressureError) Error() string    { return e.msg }
func (e *diskPressureError) Unwrap() error    { return ErrDiskWatermarkExceeded }
func (e *diskPressureError) SQLState() string { return SQLStateDiskFull }
func (e *diskPressureError) Retryable() bool  { return true }

var (
	// ErrDiskSoftPressure is returned for background bulk/backup writes when
	// free disk space falls below the soft pressure headroom threshold.
	ErrDiskSoftPressure error = &diskPressureError{
		msg: "vibedb: disk soft pressure threshold reached; rejecting background bulk write to trigger reclamation",
	}
	// ErrDiskHardReserve is returned for user DML/DDL writes when free disk
	// space enters the emergency reserve band. Critical system writes (Raft
	// WAL, checkpoints, compaction, deletes/GC) remain admitted so the node
	// never wedges permanently on ENOSPC.
	ErrDiskHardReserve error = &diskPressureError{
		msg: "vibedb: disk hard reserve headroom reached; rejecting user write to preserve emergency space for WAL, compaction, and deletes",
	}
)

// DiskStat is one filesystem space reading from Statfs.
type DiskStat struct {
	TotalBytes     uint64
	AvailableBytes uint64
	FreeBytes      uint64
}

// DiskTier classifies disk headroom pressure across monitored directories.
type DiskTier uint8

const (
	// DiskTierNormal admits all write classes.
	DiskTierNormal DiskTier = iota
	// DiskTierSoftPressure triggers compaction/reclaim hooks and rejects
	// background bulk/backup writes while continuing to admit user DML/DDL and
	// critical writes.
	DiskTierSoftPressure
	// DiskTierHardReserve rejects both background bulk writes and user DML/DDL
	// writes cleanly with a retryable disk-pressure error while preserving
	// emergency headroom for Raft WAL, checkpoints, compaction, and deletes/GC.
	DiskTierHardReserve
)

// String returns the stable metric label for tier.
func (tier DiskTier) String() string {
	switch tier {
	case DiskTierSoftPressure:
		return "soft_pressure"
	case DiskTierHardReserve:
		return "hard_reserve"
	default:
		return "normal"
	}
}

// WriteClass distinguishes write priority for ENOSPC headroom survivability.
type WriteClass uint8

const (
	// WriteClassUser covers normal user DML/DDL writes. Rejected in
	// DiskTierHardReserve.
	WriteClassUser WriteClass = iota
	// WriteClassBulk covers background bulk loads, COPY bulk imports, backups,
	// and non-essential batch writes. Rejected in DiskTierSoftPressure and
	// DiskTierHardReserve.
	WriteClassBulk
	// WriteClassCritical covers Raft WAL appends, checkpoints, compaction,
	// tombstones/deletes, and GC/reclaim. Always admitted so a node never
	// wedges permanently on ENOSPC.
	WriteClassCritical
)

// String returns the stable label for class.
func (class WriteClass) String() string {
	switch class {
	case WriteClassBulk:
		return "bulk"
	case WriteClassCritical:
		return "critical"
	default:
		return "user"
	}
}

// DiskPressureEvent describes the worst monitored directory at the time of a
// tier transition or reclaim trigger.
type DiskPressureEvent struct {
	PreviousTier   DiskTier
	Tier           DiskTier
	Path           string
	AvailableBytes uint64
	TotalBytes     uint64
	SoftThreshold  uint64
	HardThreshold  uint64
}

// DiskDirSnapshot is the latest cached headroom observation for one directory.
type DiskDirSnapshot struct {
	Path           string
	TotalBytes     uint64
	AvailableBytes uint64
	FreeBytes      uint64
	SoftThreshold  uint64
	HardThreshold  uint64
	Tier           DiskTier
	ProbeOK        bool
}

// DiskSpaceSnapshot is an atomic summary of DiskSpaceGuard state and counters.
type DiskSpaceSnapshot struct {
	Tier              DiskTier
	MinAvailableBytes uint64
	HardReserveBytes  uint64
	SoftReserveBytes  uint64
	HysteresisBytes   uint64
	BulkRejections    uint64
	UserRejections    uint64
	ReclaimTriggers   uint64
	ProbeErrors       uint64
	MonitoredDirs     int
}

// DiskSpaceOptions configures a DiskSpaceGuard monitoring one or more data,
// WAL, or temporary directories.
type DiskSpaceOptions struct {
	// Paths lists directories (e.g., data dir, WAL dir) to probe periodically.
	// Empty strings and duplicates are ignored.
	Paths []string
	// HardReserveBytes is the minimum free-space emergency reserve for Raft
	// WAL, checkpoints, compaction, and deletes/GC. User DML/DDL writes are
	// rejected when available bytes drop below this floor.
	HardReserveBytes uint64
	// SoftReserveBytes is the free-space threshold below which soft pressure
	// activates (triggering OnReclaim and rejecting WriteClassBulk). When zero
	// or below HardReserveBytes, it defaults to 2*HardReserveBytes (saturated).
	SoftReserveBytes uint64
	// HardReservePercent and SoftReservePercent optionally enforce percentage
	// floors of each filesystem's total size (0..99). The effective threshold
	// per directory is max(fixedBytes, totalBytes*percent/100).
	HardReservePercent uint8
	SoftReservePercent uint8
	// HysteresisBytes widens the exit threshold above the enter threshold to
	// prevent tier flapping during compaction/WAL rotation. When zero and
	// DisableHysteresis is false, a proportional default of
	// min(HardReserveBytes/16, (Soft-Hard)/2) is used.
	HysteresisBytes   uint64
	DisableHysteresis bool
	// SampleInterval bounds how often Statfs probes run (default 250ms).
	SampleInterval time.Duration
	// FailClosedOnProbeError transitions a directory to DiskTierHardReserve if
	// its filesystem probe fails (for example on an unmounted or errored disk).
	FailClosedOnProbeError bool
	// OnPressure is called outside locks on DiskTier transitions (panic-safe).
	OnPressure func(DiskPressureEvent)
	// OnReclaim is called outside locks (non-reentrantly and panic-safe) when
	// probing observes SoftPressure or HardReserve to drive compaction/GC.
	OnReclaim func(DiskPressureEvent)
	// Probe overrides platform Statfs probing (nil uses statDiskSpace).
	Probe func(path string) (DiskStat, error)
	// now overrides the nanosecond clock for deterministic tests.
	now func() int64
}

const (
	diskPackedTierMask  = uint64(0x3)
	diskPackedTimeShift = 4
)

type diskDirEntry struct {
	path string
	stat DiskDirSnapshot
}

// DiskSpaceGuard enforces tiered ENOSPC headroom survivability across data and
// WAL directories with cached periodic probing and zero-allocation, zero-syscall
// hot-path admission checks.
type DiskSpaceGuard struct {
	// Hot read-only / rarely-written admission cache line (128B isolated).
	enabled          bool
	useCoarseClock   bool
	sampleIntervalNS int64
	sampleIntervalUS int64
	packedState      atomic.Uint64 // bits 4..63: lastSampleMicros, bits 0..1: DiskTier
	_                [88]byte

	// Cold / refresh configuration & counters (isolated from hot read line).
	hardReserveBytes   uint64
	softReserveBytes   uint64
	hardReservePercent uint8
	softReservePercent uint8
	hysteresisBytes    uint64
	failClosed         bool

	probe      func(path string) (DiskStat, error)
	now        func() int64
	onPressure func(DiskPressureEvent)
	onReclaim  func(DiskPressureEvent)

	refreshMu   sync.Mutex
	dirs        []diskDirEntry
	lastSample  atomic.Int64 // exact ns clock when !useCoarseClock
	minAvail    atomic.Uint64
	bulkRejects atomic.Uint64
	userRejects atomic.Uint64
	reclaims    atomic.Uint64
	probeErrors atomic.Uint64
	reclaiming  atomic.Bool
}

// NewDiskSpaceGuard builds a DiskSpaceGuard and runs one initial probe so
// disk headroom tiers are active immediately.
func NewDiskSpaceGuard(opts DiskSpaceOptions) *DiskSpaceGuard {
	interval := opts.SampleInterval
	if interval <= 0 {
		interval = defaultSampleInterval
	}
	hard := opts.HardReserveBytes
	soft := opts.SoftReserveBytes
	if soft < hard {
		if hard > math.MaxUint64/2 {
			soft = math.MaxUint64
		} else {
			soft = hard * 2
		}
	}
	hardPct := min(opts.HardReservePercent, 99)
	softPct := min(opts.SoftReservePercent, 99)
	if softPct < hardPct {
		softPct = min(hardPct*2, 99)
	}
	hysteresis := opts.HysteresisBytes
	if hysteresis == 0 && !opts.DisableHysteresis && hard > 0 {
		hysteresis = hard / 16
		if soft > hard {
			if halfBand := (soft - hard) / 2; halfBand < hysteresis {
				hysteresis = halfBand
			}
		}
	}

	// Deduplicate non-empty paths while preserving order.
	dirs := make([]diskDirEntry, 0, len(opts.Paths))
	for _, p := range opts.Paths {
		if p == "" {
			continue
		}
		dup := false
		for i := range dirs {
			if dirs[i].path == p {
				dup = true
				break
			}
		}
		if !dup {
			dirs = append(dirs, diskDirEntry{
				path: p,
				stat: DiskDirSnapshot{Path: p},
			})
		}
	}

	probeFn := opts.Probe
	if probeFn == nil {
		probeFn = statDiskSpace
	}
	useCoarse := opts.now == nil && interval >= coarseClockMinInterval
	if useCoarse {
		ensureCoarseClock()
	}
	nowFn := opts.now
	if nowFn == nil {
		nowFn = func() int64 { return time.Now().UnixNano() }
	}
	enabled := len(dirs) > 0 && (hard > 0 || soft > 0 || hardPct > 0 || softPct > 0)

	g := &DiskSpaceGuard{
		enabled:            enabled,
		useCoarseClock:     useCoarse,
		sampleIntervalNS:   interval.Nanoseconds(),
		sampleIntervalUS:   interval.Microseconds(),
		hardReserveBytes:   hard,
		softReserveBytes:   soft,
		hardReservePercent: hardPct,
		softReservePercent: softPct,
		hysteresisBytes:    hysteresis,
		failClosed:         opts.FailClosedOnProbeError,
		probe:              probeFn,
		now:                nowFn,
		onPressure:         opts.OnPressure,
		onReclaim:          opts.OnReclaim,
		dirs:               dirs,
	}
	if enabled {
		g.Refresh()
	}
	return g
}

// Admit checks whether a write of class is allowed under the current disk
// headroom tier. WriteClassCritical (Raft WAL, checkpoints, compaction,
// deletes/GC) is always admitted. Hot-path checks perform only atomic loads
// and allocate nothing.
func (g *DiskSpaceGuard) Admit(class WriteClass) error {
	if g == nil || !g.enabled || class == WriteClassCritical {
		return nil
	}
	packed := g.packedState.Load()
	if !g.useCoarseClock || coarseNowMicros()-int64(packed>>diskPackedTimeShift) >= g.sampleIntervalUS {
		packed = g.refreshPackedSlow()
	}
	if tier := DiskTier(packed & diskPackedTierMask); tier != DiskTierNormal {
		return g.admitPressure(class, tier)
	}
	return nil
}

func (g *DiskSpaceGuard) admitPressure(class WriteClass, tier DiskTier) error {
	if tier == DiskTierHardReserve {
		if class == WriteClassBulk {
			g.bulkRejects.Add(1)
		} else {
			g.userRejects.Add(1)
		}
		return ErrDiskHardReserve
	}
	if class == WriteClassBulk {
		g.bulkRejects.Add(1)
		return ErrDiskSoftPressure
	}
	return nil
}

func (g *DiskSpaceGuard) refreshPackedSlow() uint64 {
	if g.useCoarseClock {
		g.maybeRefreshCoarse()
	} else {
		g.maybeRefreshExact()
	}
	return g.packedState.Load()
}

// AdmitUserWrite admits normal user DML/DDL writes unless DiskTierHardReserve
// is active.
func (g *DiskSpaceGuard) AdmitUserWrite() error { return g.Admit(WriteClassUser) }

// AdmitBulkWrite admits background bulk/backup writes only in DiskTierNormal.
func (g *DiskSpaceGuard) AdmitBulkWrite() error { return g.Admit(WriteClassBulk) }

// AdmitCriticalWrite always admits emergency system writes (Raft WAL,
// checkpoints, compaction, deletes/GC).
func (g *DiskSpaceGuard) AdmitCriticalWrite() error { return nil }

// Tier returns the latest cached disk pressure tier.
func (g *DiskSpaceGuard) Tier() DiskTier {
	if g == nil || !g.enabled {
		return DiskTierNormal
	}
	return DiskTier(g.packedState.Load() & diskPackedTierMask)
}

// HardClearBytes returns the fixed available-byte level required to exit
// DiskTierHardReserve (HardReserveBytes + HysteresisBytes).
func (g *DiskSpaceGuard) HardClearBytes() uint64 {
	if g == nil {
		return 0
	}
	return addSatUint64(g.hardReserveBytes, g.hysteresisBytes)
}

// SoftClearBytes returns the fixed available-byte level required to exit
// DiskTierSoftPressure (SoftReserveBytes + HysteresisBytes).
func (g *DiskSpaceGuard) SoftClearBytes() uint64 {
	if g == nil {
		return 0
	}
	return addSatUint64(g.softReserveBytes, g.hysteresisBytes)
}

// MaybeRefresh probes monitored directories when the sample interval has
// elapsed and no other goroutine is currently probing.
func (g *DiskSpaceGuard) MaybeRefresh() {
	if g == nil || !g.enabled {
		return
	}
	if g.useCoarseClock {
		packed := g.packedState.Load()
		if coarseNowMicros()-int64(packed>>diskPackedTimeShift) < g.sampleIntervalUS {
			return
		}
		g.maybeRefreshCoarse()
		return
	}
	g.maybeRefreshExact()
}

func (g *DiskSpaceGuard) maybeRefreshCoarse() {
	nowUS := coarseNowMicros()
	if !g.refreshMu.TryLock() {
		return
	}
	if nowUS-int64(g.packedState.Load()>>diskPackedTimeShift) < g.sampleIntervalUS {
		g.refreshMu.Unlock()
		return
	}
	transitioned, event, triggerReclaim := g.refreshLocked(nowUS, 0)
	g.refreshMu.Unlock()
	g.dispatchHooks(transitioned, event, triggerReclaim)
}

func (g *DiskSpaceGuard) maybeRefreshExact() {
	nowNS := g.now()
	if nowNS-g.lastSample.Load() < g.sampleIntervalNS {
		return
	}
	if !g.refreshMu.TryLock() {
		return
	}
	if nowNS-g.lastSample.Load() < g.sampleIntervalNS {
		g.refreshMu.Unlock()
		return
	}
	transitioned, event, triggerReclaim := g.refreshLocked(0, nowNS)
	g.refreshMu.Unlock()
	g.dispatchHooks(transitioned, event, triggerReclaim)
}

// Refresh forces an immediate synchronous probe of all monitored directories.
func (g *DiskSpaceGuard) Refresh() {
	if g == nil || !g.enabled {
		return
	}
	g.refreshMu.Lock()
	var nowUS, nowNS int64
	if g.useCoarseClock {
		nowUS = monotonicMicros()
		coarseClockRef.micros.Store(nowUS)
	} else {
		nowNS = g.now()
	}
	transitioned, event, triggerReclaim := g.refreshLocked(nowUS, nowNS)
	g.refreshMu.Unlock()
	g.dispatchHooks(transitioned, event, triggerReclaim)
}

func (g *DiskSpaceGuard) effectiveThresholds(totalBytes uint64) (hard, soft uint64) {
	hard = g.hardReserveBytes
	if g.hardReservePercent > 0 && totalBytes > 0 {
		pctBytes := totalBytes / 100 * uint64(g.hardReservePercent)
		if pctBytes > hard {
			hard = pctBytes
		}
	}
	soft = g.softReserveBytes
	if g.softReservePercent > 0 && totalBytes > 0 {
		pctBytes := totalBytes / 100 * uint64(g.softReservePercent)
		if pctBytes > soft {
			soft = pctBytes
		}
	}
	if soft < hard {
		soft = hard
	}
	return hard, soft
}

func (g *DiskSpaceGuard) evaluateDirTier(prev DiskTier, avail, hard, soft uint64) DiskTier {
	hardClear := addSatUint64(hard, g.hysteresisBytes)
	softClear := addSatUint64(soft, g.hysteresisBytes)
	switch {
	case hard > 0 && avail < hard:
		return DiskTierHardReserve
	case prev == DiskTierHardReserve && hard > 0 && avail < hardClear:
		return DiskTierHardReserve
	case soft > 0 && avail < soft:
		return DiskTierSoftPressure
	case prev >= DiskTierSoftPressure && soft > 0 && avail < softClear:
		return DiskTierSoftPressure
	default:
		return DiskTierNormal
	}
}

func (g *DiskSpaceGuard) refreshLocked(nowUS, nowNS int64) (transitioned bool, event DiskPressureEvent, triggerReclaim bool) {
	prevOverall := DiskTier(g.packedState.Load() & diskPackedTierMask)
	worstTier := DiskTierNormal
	worstIdx := -1
	minAvail := uint64(math.MaxUint64)
	sawAnyAvail := false

	for i := range g.dirs {
		entry := &g.dirs[i]
		stat, err := g.probe(entry.path)
		if err != nil {
			g.probeErrors.Add(1)
			entry.stat.ProbeOK = false
			if g.failClosed {
				entry.stat.Tier = DiskTierHardReserve
				if entry.stat.Tier > worstTier || worstIdx == -1 {
					worstTier = entry.stat.Tier
					worstIdx = i
				}
			}
			continue
		}
		hard, soft := g.effectiveThresholds(stat.TotalBytes)
		tier := g.evaluateDirTier(entry.stat.Tier, stat.AvailableBytes, hard, soft)
		entry.stat = DiskDirSnapshot{
			Path:           entry.path,
			TotalBytes:     stat.TotalBytes,
			AvailableBytes: stat.AvailableBytes,
			FreeBytes:      stat.FreeBytes,
			SoftThreshold:  soft,
			HardThreshold:  hard,
			Tier:           tier,
			ProbeOK:        true,
		}
		if stat.AvailableBytes < minAvail {
			minAvail = stat.AvailableBytes
		}
		sawAnyAvail = true
		if worstIdx == -1 || tier > worstTier || (tier == worstTier && stat.AvailableBytes < g.dirs[worstIdx].stat.AvailableBytes) {
			worstTier = tier
			worstIdx = i
		}
	}

	if sawAnyAvail {
		g.minAvail.Store(minAvail)
	}
	if g.useCoarseClock {
		g.packedState.Store((uint64(nowUS) << diskPackedTimeShift) | uint64(worstTier))
	} else {
		g.packedState.Store(uint64(worstTier))
		g.lastSample.Store(nowNS)
	}

	if worstIdx >= 0 {
		s := g.dirs[worstIdx].stat
		event = DiskPressureEvent{
			PreviousTier:   prevOverall,
			Tier:           worstTier,
			Path:           s.Path,
			AvailableBytes: s.AvailableBytes,
			TotalBytes:     s.TotalBytes,
			SoftThreshold:  s.SoftThreshold,
			HardThreshold:  s.HardThreshold,
		}
	} else {
		event = DiskPressureEvent{
			PreviousTier: prevOverall,
			Tier:         worstTier,
		}
	}
	transitioned = worstTier != prevOverall
	triggerReclaim = worstTier >= DiskTierSoftPressure && g.onReclaim != nil
	return transitioned, event, triggerReclaim
}

func (g *DiskSpaceGuard) dispatchHooks(transitioned bool, event DiskPressureEvent, triggerReclaim bool) {
	if transitioned && g.onPressure != nil {
		invokeDiskHookSafe(g.onPressure, event)
	}
	if triggerReclaim && g.reclaiming.CompareAndSwap(false, true) {
		g.reclaims.Add(1)
		invokeDiskReclaimSafe(g.onReclaim, event, &g.reclaiming)
	}
}

func invokeDiskHookSafe(fn func(DiskPressureEvent), event DiskPressureEvent) {
	defer func() { _ = recover() }()
	fn(event)
}

func invokeDiskReclaimSafe(fn func(DiskPressureEvent), event DiskPressureEvent, reclaiming *atomic.Bool) {
	defer func() {
		_ = recover()
		reclaiming.Store(false)
	}()
	fn(event)
}

// Snapshot returns the latest summary metrics of the disk space guard.
func (g *DiskSpaceGuard) Snapshot() DiskSpaceSnapshot {
	if g == nil {
		return DiskSpaceSnapshot{}
	}
	return DiskSpaceSnapshot{
		Tier:              g.Tier(),
		MinAvailableBytes: g.minAvail.Load(),
		HardReserveBytes:  g.hardReserveBytes,
		SoftReserveBytes:  g.softReserveBytes,
		HysteresisBytes:   g.hysteresisBytes,
		BulkRejections:    g.bulkRejects.Load(),
		UserRejections:    g.userRejects.Load(),
		ReclaimTriggers:   g.reclaims.Load(),
		ProbeErrors:       g.probeErrors.Load(),
		MonitoredDirs:     len(g.dirs),
	}
}

// DirSnapshots appends per-directory headroom snapshots into dst. Passing a
// slice with capacity >= len(Paths) allocates nothing.
func (g *DiskSpaceGuard) DirSnapshots(dst []DiskDirSnapshot) []DiskDirSnapshot {
	if g == nil {
		return dst
	}
	g.refreshMu.Lock()
	for i := range g.dirs {
		dst = append(dst, g.dirs[i].stat)
	}
	g.refreshMu.Unlock()
	return dst
}

func addSatUint64(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}
