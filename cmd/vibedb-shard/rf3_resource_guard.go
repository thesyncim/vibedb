package main

import (
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/resourceguard"
)

const (
	// Safe production defaults for tiered ENOSPC headroom survivability on shard nodes:
	//   - Soft pressure: 85% disk used (15% free reserve) or < 512 MiB free
	//   - Hard reserve:  92% disk used ( 8% free reserve) or < 256 MiB free
	defaultDiskSoftPressurePct   = 85
	defaultDiskHardReservePct    = 92
	defaultDiskMinFreeBytes      = uint64(256 << 20) // 256 MiB hard reserve
	defaultDiskSoftMinFreeBytes  = uint64(512 << 20) // 512 MiB soft pressure
	defaultDiskGuardPollInterval = time.Second
)

// rf3DiskGuardConfig configures a shard's tiered ENOSPC DiskSpaceGuard.
type rf3DiskGuardConfig struct {
	Paths            []string
	SoftPressurePct  int
	HardReservePct   int
	MinFreeBytes     uint64
	SoftMinFreeBytes uint64
	SampleInterval   time.Duration
	Probe            func(path string) (resourceguard.DiskStat, error)
	OnPressure       func(resourceguard.DiskPressureEvent)
	OnReclaim        func(resourceguard.DiskPressureEvent)
}

func validateRF3DiskGuardPercentages(softPct, hardPct int) error {
	if softPct < 0 || softPct > 99 {
		return fmt.Errorf("disk-soft-pressure-pct %d must be in [0, 99]", softPct)
	}
	if hardPct < 0 || hardPct > 99 {
		return fmt.Errorf("disk-hard-reserve-pct %d must be in [0, 99]", hardPct)
	}
	if softPct > 0 && hardPct > 0 && softPct > hardPct {
		return fmt.Errorf("disk-soft-pressure-pct (%d) must be <= disk-hard-reserve-pct (%d)", softPct, hardPct)
	}
	return nil
}

// newRF3DiskSpaceGuard builds a resourceguard.DiskSpaceGuard from used-space
// pressure percentages and minimum free-byte floors. Used percentages (for
// example 85% soft / 92% hard) are converted to DiskSpaceOptions free-space
// reserve percentages (15% soft / 8% hard).
func newRF3DiskSpaceGuard(cfg rf3DiskGuardConfig) (*resourceguard.DiskSpaceGuard, error) {
	if err := validateRF3DiskGuardPercentages(cfg.SoftPressurePct, cfg.HardReservePct); err != nil {
		return nil, err
	}
	if len(cfg.Paths) == 0 {
		return nil, nil
	}
	var softReservePct, hardReservePct uint8
	if cfg.SoftPressurePct > 0 {
		softReservePct = uint8(100 - cfg.SoftPressurePct)
	}
	if cfg.HardReservePct > 0 {
		hardReservePct = uint8(100 - cfg.HardReservePct)
	}
	hardBytes := cfg.MinFreeBytes
	softBytes := cfg.SoftMinFreeBytes
	if softBytes == 0 && hardBytes > 0 {
		if hardBytes > math.MaxUint64/2 {
			softBytes = math.MaxUint64
		} else {
			softBytes = hardBytes * 2
		}
	}
	if hardBytes == 0 && softBytes == 0 && hardReservePct == 0 && softReservePct == 0 {
		return nil, nil
	}

	onPressure := cfg.OnPressure
	if onPressure == nil {
		onPressure = func(ev resourceguard.DiskPressureEvent) {
			fmt.Fprintf(os.Stderr,
				"vibedb-shard disk_guard transition prev=%s tier=%s path=%q avail=%d total=%d soft_floor=%d hard_floor=%d\n",
				ev.PreviousTier, ev.Tier, ev.Path, ev.AvailableBytes, ev.TotalBytes, ev.SoftThreshold, ev.HardThreshold,
			)
		}
	}
	onReclaim := cfg.OnReclaim
	if onReclaim == nil {
		onReclaim = func(ev resourceguard.DiskPressureEvent) {
			fmt.Fprintf(os.Stderr,
				"vibedb-shard disk_guard reclaim_triggered tier=%s path=%q avail=%d soft_floor=%d\n",
				ev.Tier, ev.Path, ev.AvailableBytes, ev.SoftThreshold,
			)
		}
	}

	return resourceguard.NewDiskSpaceGuard(resourceguard.DiskSpaceOptions{
		Paths:              cfg.Paths,
		HardReserveBytes:   hardBytes,
		SoftReserveBytes:   softBytes,
		HardReservePercent: hardReservePct,
		SoftReservePercent: softReservePct,
		SampleInterval:     cfg.SampleInterval,
		OnPressure:         onPressure,
		OnReclaim:          onReclaim,
		Probe:              cfg.Probe,
	}), nil
}

// rf3DiskGuardPaths collects the deduplicated data and WAL root directories
// owned by manifest (plus any explicit override path and manifest parent dir).
func rf3DiskGuardPaths(manifest *rf3Manifest, manifestPath, overridePath string) []string {
	var paths []string
	seen := make(map[string]struct{}, 8)
	add := func(p string) {
		if p == "" {
			return
		}
		clean := filepath.Clean(p)
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		paths = append(paths, clean)
	}

	add(overridePath)
	if manifest != nil {
		if manifest.NodeLog != nil && manifest.NodeLog.Path != "" {
			add(filepath.Dir(manifest.NodeLog.Path))
		}
		if manifest.ReplicaControl.SourceDataRoot != "" {
			add(manifest.ReplicaControl.SourceDataRoot)
		}
		for _, g := range manifest.groupBundles() {
			if g.WAL.Path != "" {
				add(filepath.Dir(g.WAL.Path))
			}
			if g.SQL.Path != "" {
				add(filepath.Dir(g.SQL.Path))
			}
		}
	}
	if len(paths) == 0 && manifestPath != "" {
		add(filepath.Dir(manifestPath))
	}
	return paths
}

// rf3DiskGuardMonitor periodically refreshes a shard's DiskSpaceGuard so tier
// transitions and reclaim hooks fire proactively even when client traffic is
// idle. Close stops and joins the monitor goroutine cleanly on shutdown.
type rf3DiskGuardMonitor struct {
	guard    *resourceguard.Guard
	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
}

func startRF3DiskGuardMonitor(guard *resourceguard.Guard, interval time.Duration) *rf3DiskGuardMonitor {
	if guard == nil || guard.DiskGuard() == nil {
		return nil
	}
	if interval <= 0 {
		interval = defaultDiskGuardPollInterval
	}
	dg := guard.DiskGuard()
	m := &rf3DiskGuardMonitor{
		guard:  guard,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go func() {
		defer close(m.doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-m.stopCh:
				return
			case <-ticker.C:
				dg.MaybeRefresh()
			}
		}
	}()
	return m
}

func (m *rf3DiskGuardMonitor) Close() {
	if m == nil {
		return
	}
	m.stopOnce.Do(func() {
		close(m.stopCh)
		<-m.doneCh
		if resourceguard.InstalledGuard() == m.guard {
			resourceguard.InstallGuard(nil)
		}
	})
}

// rf3ResourceFlags are the process resource watermark and DiskSpaceGuard flags
// shared by serve-rf3 and serve-node.
type rf3ResourceFlags struct {
	fs                  *flag.FlagSet
	maxMemoryBytes      *uint64
	minFreeDiskBytes    *uint64
	diskWatermarkPath   *string
	diskSoftPressurePct *int
	diskHardReservePct  *int
	diskMinFreeBytes    *uint64
}

func registerRF3ResourceFlags(fs *flag.FlagSet) *rf3ResourceFlags {
	return &rf3ResourceFlags{
		fs:                  fs,
		maxMemoryBytes:      fs.Uint64("max-memory-bytes", 0, resourceguard.MaxMemoryFlagUsage),
		minFreeDiskBytes:    fs.Uint64("min-free-disk-bytes", 0, "optional legacy alias for -disk-min-free-bytes (hard minimum free filesystem bytes)"),
		diskWatermarkPath:   fs.String("disk-watermark-path", "", "filesystem path sampled by DiskSpaceGuard (defaults to manifest data/WAL root directories)"),
		diskSoftPressurePct: fs.Int("disk-soft-pressure-pct", defaultDiskSoftPressurePct, "filesystem utilization percentage (0..99) activating DiskSpaceGuard soft pressure (0 disables percentage check)"),
		diskHardReservePct:  fs.Int("disk-hard-reserve-pct", defaultDiskHardReservePct, "filesystem utilization percentage (0..99) activating DiskSpaceGuard hard reserve (0 disables percentage check)"),
		diskMinFreeBytes:    fs.Uint64("disk-min-free-bytes", defaultDiskMinFreeBytes, "minimum free bytes floor for DiskSpaceGuard hard reserve; soft pressure defaults to 2x (0 disables byte floor)"),
	}
}

func (flags *rf3ResourceFlags) flagWasSet(name string) bool {
	if flags == nil || flags.fs == nil {
		return false
	}
	set := false
	flags.fs.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}

func (flags *rf3ResourceFlags) validate() error {
	if flags == nil {
		return nil
	}
	return validateRF3DiskGuardPercentages(*flags.diskSoftPressurePct, *flags.diskHardReservePct)
}

func (flags *rf3ResourceFlags) effectiveDiskMinFreeBytes() uint64 {
	if flags.flagWasSet("disk-min-free-bytes") {
		return *flags.diskMinFreeBytes
	}
	if flags.flagWasSet("min-free-disk-bytes") {
		return *flags.minFreeDiskBytes
	}
	return *flags.diskMinFreeBytes
}

// configure is the command-entry memory and DiskSpaceGuard admission setup for
// callers that do not pass a parsed rf3Manifest.
func (flags *rf3ResourceFlags) configure(manifestPath string) (*resourceguard.Guard, resourceguard.MemoryPlan, string) {
	guard, plan, diskPath, _ := flags.configureForManifest(manifestPath, nil)
	return guard, plan, diskPath
}

// configureForManifest resolves the process memory plan, wires a tiered
// resourceguard.DiskSpaceGuard over the node's data and WAL root directories,
// installs the node memory ledger and process guard, and returns the bound
// Guard (or nil only when both memory and DiskSpaceGuard are explicitly
// disabled).
func (flags *rf3ResourceFlags) configureForManifest(manifestPath string, manifest *rf3Manifest) (*resourceguard.Guard, resourceguard.MemoryPlan, string, error) {
	if err := flags.validate(); err != nil {
		return nil, resourceguard.MemoryPlan{}, "", err
	}
	plan := resourceguard.ConfigureProcessMemory(*flags.maxMemoryBytes, flags.flagWasSet("max-memory-bytes"))
	if line := plan.Describe(); line != "" {
		fmt.Fprintf(os.Stderr, "RF3 %s\n", line)
	}
	if !plan.Node.Finite() {
		fmt.Fprintf(os.Stderr, "RF3 %s\n", plan.Node.Describe())
	}

	paths := rf3DiskGuardPaths(manifest, manifestPath, *flags.diskWatermarkPath)
	hardMinFree := flags.effectiveDiskMinFreeBytes()
	diskGuard, err := newRF3DiskSpaceGuard(rf3DiskGuardConfig{
		Paths:           paths,
		SoftPressurePct: *flags.diskSoftPressurePct,
		HardReservePct:  *flags.diskHardReservePct,
		MinFreeBytes:    hardMinFree,
	})
	if err != nil {
		return nil, plan, "", err
	}

	primaryDiskPath := ""
	if len(paths) > 0 && diskGuard != nil {
		primaryDiskPath = paths[0]
	}

	// Keep Options.MinFreeDiskBytes == 0 when DiskGuard is attached so tiered
	// DiskSpaceGuard admission is authoritative and rejects user writes cleanly
	// with retryable SQLSTATE 53100 while preserving WriteClassCritical writes.
	opts := resourceguard.Options{
		DiskPath:  primaryDiskPath,
		DiskGuard: diskGuard,
	}
	guard := resourceguard.StartNode(plan, opts)
	if guard == nil && diskGuard != nil {
		guard = resourceguard.New(opts)
		resourceguard.InstallGuard(guard)
	}
	return guard, plan, primaryDiskPath, nil
}
