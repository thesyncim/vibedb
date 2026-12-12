package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3bench"
	"github.com/thesyncim/vibedb/internal/rf3bench/rf3cluster"
)

type soakOptions struct {
	duration           time.Duration
	warmup             time.Duration
	ranges             int
	maxRanges          int
	workers            int
	accounts           int
	customers          int
	seedRaw            string
	faultInterval      time.Duration
	splitInterval      time.Duration
	backupInterval     time.Duration
	invariantInterval  time.Duration
	sampleInterval     time.Duration
	recoveryTimeout    time.Duration
	maxHeapGrowthMB    uint64
	maxDiskGrowthMB    uint64
	maxDiskAmpRatio    float64
	maxGoroutineGrowth int
	enableENOSPCFault  bool
	failFast           bool
	reportJSON         string
	reportMD           string
	dataDir            string
	lanesPerNode       int
}

func isSoakInvocation(arguments []string) ([]string, bool) {
	if len(arguments) == 0 {
		return nil, false
	}
	if arguments[0] == "soak" {
		return arguments[1:], true
	}
	for i := 0; i < len(arguments); i++ {
		arg := arguments[i]
		if arg == "--" {
			break
		}
		if arg == "-mode=soak" || arg == "--mode=soak" {
			filtered := make([]string, 0, len(arguments)-1)
			filtered = append(filtered, arguments[:i]...)
			filtered = append(filtered, arguments[i+1:]...)
			return filtered, true
		}
		if (arg == "-mode" || arg == "--mode") && i+1 < len(arguments) && arguments[i+1] == "soak" {
			filtered := make([]string, 0, len(arguments)-2)
			filtered = append(filtered, arguments[:i]...)
			filtered = append(filtered, arguments[i+2:]...)
			return filtered, true
		}
	}
	return nil, false
}

func parseSoakFlags(arguments []string) (soakOptions, error) {
	flags := flag.NewFlagSet("rf3chaos soak", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var opt soakOptions
	flags.DurationVar(&opt.duration, "duration", 5*time.Minute, "total soak duration")
	flags.DurationVar(&opt.warmup, "warmup", 0, "warmup window before baseline resource sample (default auto)")
	flags.IntVar(&opt.ranges, "ranges", 16, "initial range count across relations (3..512)")
	flags.IntVar(&opt.maxRanges, "max-ranges", 0, "maximum range count after live splits (default auto)")
	flags.IntVar(&opt.workers, "workers", 8, "concurrent OLTP worker goroutines")
	flags.IntVar(&opt.accounts, "accounts", 0, "account count (default auto)")
	flags.IntVar(&opt.customers, "customers", 0, "customer count (default auto)")
	flags.StringVar(&opt.seedRaw, "seed", strconv.FormatUint(rf3bench.DefaultSoakSeed, 10), "deterministic PCG seed (decimal or 0x hex)")
	flags.DurationVar(&opt.faultInterval, "fault-interval", 15*time.Second, "interval between scheduled fault injections")
	flags.DurationVar(&opt.splitInterval, "split-interval", 45*time.Second, "interval between dedicated live range splits (0 disables dedicated timer)")
	flags.DurationVar(&opt.backupInterval, "backup-interval", 90*time.Second, "interval between dedicated live backup+restore checks (0 disables dedicated timer)")
	flags.DurationVar(&opt.invariantInterval, "invariant-interval", 20*time.Second, "interval between periodic conservation-of-money checks")
	flags.DurationVar(&opt.sampleInterval, "sample-interval", 5*time.Second, "interval between heap/goroutine/FD resource samples")
	flags.DurationVar(&opt.recoveryTimeout, "recovery-timeout", 20*time.Second, "maximum cluster quorum recovery latency after each fault")
	flags.Uint64Var(&opt.maxHeapGrowthMB, "max-heap-growth-mb", 256, "maximum post-GC live heap growth in MiB")
	flags.Uint64Var(&opt.maxDiskGrowthMB, "max-disk-growth-mb", 512, "maximum on-disk growth across RF3 node data dirs in MiB")
	flags.Float64Var(&opt.maxDiskAmpRatio, "max-disk-amp-ratio", 0, "optional maximum final disk space-amplification ratio (0 = informational)")
	flags.IntVar(&opt.maxGoroutineGrowth, "max-goroutine-growth", 64, "maximum post-quiesce goroutine growth")
	flags.BoolVar(&opt.enableENOSPCFault, "enable-enospc-fault", true, "enable disk_pressure_enospc ENOSPC survivability fault injection")
	flags.BoolVar(&opt.failFast, "fail-fast", true, "stop soak immediately upon invariant or recovery failure")
	flags.StringVar(&opt.reportJSON, "report-json", "", "output path for machine-readable JSON soak report")
	flags.StringVar(&opt.reportMD, "report-md", "", "output path for human-readable Markdown soak report")
	flags.StringVar(&opt.dataDir, "data-dir", "", "optional storage directory (defaults to temporary directory)")
	flags.IntVar(&opt.lanesPerNode, "lanes-per-node", 4, "MultiRaft execution lanes per physical RF3 node")
	// Accept --mode=soak / -mode soak silently if passed alongside subcommand.
	var ignoredMode string
	flags.StringVar(&ignoredMode, "mode", "soak", "execution mode (chaos or soak)")

	if err := flags.Parse(arguments); err != nil || flags.NArg() != 0 {
		return soakOptions{}, errors.New("usage: rf3chaos soak [--duration D] [--ranges N] [--workers N] [--seed SEED] [--fault-interval D] [--split-interval D] [--backup-interval D] [--max-heap-growth-mb N] [--max-disk-growth-mb N] [--max-disk-amp-ratio F] [--max-goroutine-growth N] [--enable-enospc-fault=true|false] [--report-json PATH] [--report-md PATH]")
	}
	return opt, nil
}

func parseSoakSeed(raw string) (uint64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return rf3bench.DefaultSoakSeed, nil
	}
	v, err := strconv.ParseUint(raw, 0, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid seed %q: %w", raw, err)
	}
	return v, nil
}

func runSoak(arguments []string) error {
	opt, err := parseSoakFlags(arguments)
	if err != nil {
		return err
	}
	seed, err := parseSoakSeed(opt.seedRaw)
	if err != nil {
		return err
	}

	enabledFaults := soakFaultMatrix(opt.enableENOSPCFault)
	cfg := rf3bench.SoakConfig{
		Duration:           opt.duration,
		Warmup:             opt.warmup,
		InitialRanges:      opt.ranges,
		MaxRanges:          opt.maxRanges,
		Workers:            opt.workers,
		Accounts:           opt.accounts,
		Customers:          opt.customers,
		Seed:               seed,
		FaultInterval:      opt.faultInterval,
		SplitInterval:      opt.splitInterval,
		BackupInterval:     opt.backupInterval,
		InvariantInterval:  opt.invariantInterval,
		SampleInterval:     opt.sampleInterval,
		RecoveryTimeout:    opt.recoveryTimeout,
		MaxGoroutineGrowth: opt.maxGoroutineGrowth,
		MaxHeapGrowthBytes: opt.maxHeapGrowthMB << 20,
		MaxDiskGrowthBytes: opt.maxDiskGrowthMB << 20,
		MaxDiskAmpRatio:    opt.maxDiskAmpRatio,
		FailFast:           opt.failFast,
		EnabledFaults:      enabledFaults,
	}
	cfg, err = cfg.Normalize()
	if err != nil {
		return err
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	cluster, err := rf3cluster.New(ctx, rf3cluster.Config{
		InitialRanges: cfg.InitialRanges,
		MaxRanges:     cfg.MaxRanges,
		DataDir:       opt.dataDir,
		LanesPerNode:  opt.lanesPerNode,
		TickInterval:  25 * time.Millisecond,
	})
	if err != nil {
		return fmt.Errorf("start RF3 multi-range cluster: %w", err)
	}
	defer func() {
		if closeErr := cluster.Close(); closeErr != nil {
			fmt.Fprintf(os.Stderr, "rf3chaos soak: close cluster: %v\n", closeErr)
		}
	}()

	runner, err := rf3bench.NewSoakRunner(cfg, cluster)
	if err != nil {
		return err
	}
	report, runErr := runner.Run(ctx)
	if report != nil {
		if writeErr := writeSoakReports(report, opt.reportJSON, opt.reportMD); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		var summary bytes.Buffer
		if mdErr := rf3bench.RenderSoakReportMarkdown(&summary, report); mdErr == nil {
			_, _ = os.Stdout.Write(summary.Bytes())
		}
	}
	return runErr
}

func soakFaultMatrix(enableENOSPC bool) []rf3bench.FaultKind {
	base := rf3bench.DefaultFaultMatrix()
	if enableENOSPC {
		return base
	}
	filtered := make([]rf3bench.FaultKind, 0, len(base))
	for _, kind := range base {
		if kind == rf3bench.FaultDiskPressureENOSPC {
			continue
		}
		filtered = append(filtered, kind)
	}
	return filtered
}

func writeSoakReports(report *rf3bench.SoakReport, jsonPath, mdPath string) error {
	if jsonPath != "" {
		var buf bytes.Buffer
		if err := rf3bench.RenderSoakReportJSON(&buf, report); err != nil {
			return fmt.Errorf("render JSON report: %w", err)
		}
		if err := writeReportFile(jsonPath, buf.Bytes()); err != nil {
			return fmt.Errorf("write JSON report %q: %w", jsonPath, err)
		}
	}
	if mdPath != "" {
		var buf bytes.Buffer
		if err := rf3bench.RenderSoakReportMarkdown(&buf, report); err != nil {
			return fmt.Errorf("render Markdown report: %w", err)
		}
		if err := writeReportFile(mdPath, buf.Bytes()); err != nil {
			return fmt.Errorf("write Markdown report %q: %w", mdPath, err)
		}
	}
	return nil
}

func writeReportFile(path string, data []byte) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	writeErr := writeAndSync(file, data)
	closeErr := file.Close()
	return errors.Join(writeErr, closeErr)
}
