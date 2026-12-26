// Command pgcompare runs a live head-to-head benchmark over PGv3 TCP between
// VibeDB and an ephemeral native PostgreSQL instance.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/bench/pgcompare"
)

func main() {
	cfg := pgcompare.DefaultConfig()
	walSync := "auto"
	flag.IntVar(&cfg.Items, "items", cfg.Items, "number of items rows")
	flag.IntVar(&cfg.Groups, "groups", cfg.Groups, "number of groups rows")
	flag.IntVar(&cfg.Orders, "orders", cfg.Orders, "number of orders rows")
	flag.IntVar(&cfg.OLTPIters, "oltp-iters", cfg.OLTPIters, "OLTP query iterations")
	flag.IntVar(&cfg.OLAPIters, "olap-iters", cfg.OLAPIters, "OLAP query iterations")
	flag.IntVar(&cfg.FTSIters, "fts-iters", cfg.FTSIters, "FTS query iterations")
	flag.IntVar(&cfg.WriteOps, "write-ops", cfg.WriteOps, "durable write ops")
	flag.IntVar(&cfg.Conns, "conns", cfg.Conns, "parallel TCP connections for concurrent OLTP rows (0 disables, max 16)")
	flag.IntVar(&cfg.ConcOps, "conc-ops", cfg.ConcOps, "total ops per concurrent OLTP workload (0 uses 2000 for fsync, 400 for fsync_writethrough)")
	flag.IntVar(&cfg.Pipe, "pipe", cfg.Pipe, "PGv3 pipeline batch depth for pipelined OLTP rows (0 disables)")
	flag.BoolVar(&cfg.VDB1, "vdb1", cfg.VDB1, "also benchmark VibeDB native VDB1 binary wire over AF_UNIX and pipeline")
	flag.BoolVar(&cfg.PGVacuumFull, "pg-vacuum-full", true, "run PostgreSQL VACUUM (FULL, ANALYZE) + CHECKPOINT after seed and before final size check (VibeDB never runs VACUUM)")
	flag.StringVar(&walSync, "wal-sync", walSync, "PostgreSQL wal_sync_method mode: auto (both on darwin, fsync elsewhere), both, fsync, or fsync_writethrough")
	flag.Parse()

	if cfg.Conns < 0 || cfg.Conns > 16 {
		fmt.Fprintf(os.Stderr, "pgcompare: invalid -conns %d (want 0..16)\n", cfg.Conns)
		os.Exit(2)
	}
	if cfg.ConcOps < 0 {
		fmt.Fprintf(os.Stderr, "pgcompare: invalid -conc-ops %d (want >= 0)\n", cfg.ConcOps)
		os.Exit(2)
	}
	if cfg.Pipe < 0 {
		fmt.Fprintf(os.Stderr, "pgcompare: invalid -pipe %d (want >= 0)\n", cfg.Pipe)
		os.Exit(2)
	}

	if walSync == "auto" {
		if runtime.GOOS == "darwin" {
			walSync = "both"
		} else {
			walSync = "fsync"
		}
	}
	switch walSync {
	case "fsync", "fsync_writethrough", "both":
	default:
		fmt.Fprintf(os.Stderr, "pgcompare: invalid -wal-sync %q (want auto, both, fsync, or fsync_writethrough)\n", walSync)
		os.Exit(2)
	}
	if (walSync == "both" || walSync == "fsync_writethrough") && runtime.GOOS != "darwin" {
		fmt.Fprintf(os.Stderr, "pgcompare: -wal-sync=%s is only supported on darwin\n", walSync)
		os.Exit(2)
	}

	if _, _, err := pgcompare.FindPostgresBinaries(); err != nil {
		fmt.Fprintf(os.Stderr, "pgcompare: %v\n", err)
		os.Exit(1)
	}
	repoRoot, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgcompare: getwd: %v\n", err)
		os.Exit(1)
	}
	tmpDir, err := os.MkdirTemp("", "vibedb-pgcompare-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgcompare: mkdirtemp: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	vibeBin := filepath.Join(tmpDir, "vibesrv")
	if err := pgcompare.BuildVibeServerBinary(repoRoot, vibeBin); err != nil {
		fmt.Fprintf(os.Stderr, "pgcompare: %v\n", err)
		os.Exit(1)
	}

	uptimeOut, _ := exec.Command("uptime").Output()
	fmt.Printf("Dataset: items=%d groups=%d orders=%d (load: %s)\n",
		cfg.Items, cfg.Groups, cfg.Orders, strings.TrimSpace(string(uptimeOut)))
	if runtime.GOOS == "darwin" {
		fmt.Println("Durability note: VibeDB and PostgreSQL use matched wal_sync_method modes (fsync vs fsync; fsync_writethrough vs fsync_writethrough).")
	}
	fmt.Println()

	switch walSync {
	case "fsync":
		fsyncCfg := withDefaultConcOps(cfg, 2000)
		vibeRep, vdb1Rep, err := runEngine("VibeDB (fsync)", false, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartVibeDBServerWithSync(vibeBin, tmpDir, "fsync")
		}, fsyncCfg, cfg.VDB1)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare vibedb (fsync): %v\n", err)
			os.Exit(1)
		}
		pgRep, _, err := runEngine("PG (fsync)", true, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartNativePostgres(tmpDir)
		}, fsyncCfg, false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare postgres (fsync): %v\n", err)
			os.Exit(1)
		}
		fmt.Print(pgcompare.FormatComparisonTable(vibeRep, pgRep))
		printPGVacuumNote(pgRep)
		if cfg.VDB1 && len(vdb1Rep.Metrics) > 0 {
			fmt.Println()
			fmt.Println("=== Native VDB1 Binary Wire (VibeDB fsync) ===")
			fmt.Print(pgcompare.FormatSingleEngineTable(vdb1Rep))
		}
	case "fsync_writethrough":
		wtCfg := withDefaultConcOps(cfg, 400)
		vibeRep, vdb1Rep, err := runEngine("VibeDB (fsync_writethrough)", false, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartVibeDBServerWithSync(vibeBin, tmpDir, "fsync_writethrough")
		}, wtCfg, cfg.VDB1)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare vibedb (fsync_writethrough): %v\n", err)
			os.Exit(1)
		}
		pgRep, _, err := runEngine("PG (fsync_writethrough)", true, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartNativePostgresWithSync(tmpDir, "fsync_writethrough")
		}, wtCfg, false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare postgres (fsync_writethrough): %v\n", err)
			os.Exit(1)
		}
		fmt.Print(pgcompare.FormatComparisonTable(vibeRep, pgRep))
		printPGVacuumNote(pgRep)
		if cfg.VDB1 && len(vdb1Rep.Metrics) > 0 {
			fmt.Println()
			fmt.Println("=== Native VDB1 Binary Wire (VibeDB fsync_writethrough) ===")
			fmt.Print(pgcompare.FormatSingleEngineTable(vdb1Rep))
		}
	case "both":
		fsyncCfg := withDefaultConcOps(cfg, 2000)
		vibeDef, vdb1Def, err := runEngine("VibeDB (fsync)", false, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartVibeDBServerWithSync(vibeBin, tmpDir, "fsync")
		}, fsyncCfg, cfg.VDB1)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare vibedb (fsync): %v\n", err)
			os.Exit(1)
		}
		pgDef, _, err := runEngine("PG (fsync)", true, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartNativePostgres(tmpDir)
		}, fsyncCfg, false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare postgres (fsync): %v\n", err)
			os.Exit(1)
		}
		fmt.Println("=== Matched mode: fsync ===")
		fmt.Print(pgcompare.FormatComparisonTable(vibeDef, pgDef))
		printPGVacuumNote(pgDef)
		if cfg.VDB1 && len(vdb1Def.Metrics) > 0 {
			fmt.Println()
			fmt.Println("=== Native VDB1 Binary Wire (VibeDB fsync) ===")
			fmt.Print(pgcompare.FormatSingleEngineTable(vdb1Def))
		}
		fmt.Println()
		wtCfg := withDefaultConcOps(cfg, 400)
		vibeFull, vdb1Full, err := runEngine("VibeDB (fsync_writethrough)", false, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartVibeDBServerWithSync(vibeBin, tmpDir, "fsync_writethrough")
		}, wtCfg, cfg.VDB1)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare vibedb (fsync_writethrough): %v\n", err)
			os.Exit(1)
		}
		pgFull, _, err := runEngine("PG (fsync_writethrough)", true, func() (*pgcompare.ServerProcess, error) {
			return pgcompare.StartNativePostgresWithSync(tmpDir, "fsync_writethrough")
		}, wtCfg, false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgcompare postgres (fsync_writethrough): %v\n", err)
			os.Exit(1)
		}
		fmt.Println("=== Matched mode: fsync_writethrough (F_FULLFSYNC) ===")
		fmt.Print(pgcompare.FormatComparisonTable(vibeFull, pgFull))
		printPGVacuumNote(pgFull)
		if cfg.VDB1 && len(vdb1Full.Metrics) > 0 {
			fmt.Println()
			fmt.Println("=== Native VDB1 Binary Wire (VibeDB fsync_writethrough) ===")
			fmt.Print(pgcompare.FormatSingleEngineTable(vdb1Full))
		}
	}
}

func printPGVacuumNote(pgRep pgcompare.EngineReport) {
	if pgRep.PGVacuumDur > 0 {
		fmt.Printf("PG final VACUUM (FULL, ANALYZE) + CHECKPOINT: %s (VibeDB never runs VACUUM; peak memory sampled while it runs).\n",
			pgRep.PGVacuumDur.Round(time.Millisecond))
	}
}

func withDefaultConcOps(cfg pgcompare.Config, defaultOps int) pgcompare.Config {
	if cfg.Conns > 0 && cfg.ConcOps == 0 {
		cfg.ConcOps = defaultOps
	}
	return cfg
}

func runEngine(name string, isPostgres bool, start func() (*pgcompare.ServerProcess, error), cfg pgcompare.Config, runVDB1 bool) (pgcompare.EngineReport, pgcompare.EngineReport, error) {
	cfg.IsPostgres = isPostgres
	srv, err := start()
	if err != nil {
		return pgcompare.EngineReport{}, pgcompare.EngineReport{}, err
	}
	client, err := pgcompare.DialPG(srv.Addr, srv.User, srv.Database, 5*time.Second)
	if err != nil {
		_ = srv.Stop()
		return pgcompare.EngineReport{}, pgcompare.EngineReport{}, err
	}
	metrics, runErr := pgcompare.SeedAndBenchmark(name, client, cfg)
	if runErr == nil && cfg.Conns > 0 && cfg.ConcOps > 0 {
		concMetrics, concErr := pgcompare.RunConcurrentBenchmarks(name, srv.Addr, srv.User, srv.Database, client, cfg)
		if concErr != nil {
			runErr = concErr
		} else {
			metrics = append(metrics, concMetrics...)
		}
	}
	_ = client.Close()
	if runErr == nil && cfg.Conns > 0 && cfg.ConcOps > 0 && (srv.UnixSocket != "" || cfg.Pipe > 0) {
		upMetrics, upErr := pgcompare.RunUnixAndPipelineBenchmarks(name, srv.Addr, srv.UnixSocket, srv.User, srv.Database, cfg)
		if upErr != nil {
			runErr = upErr
		} else {
			metrics = append(metrics, upMetrics...)
		}
	}
	var vdb1Rep pgcompare.EngineReport
	if runErr == nil && runVDB1 && cfg.Conns > 0 && cfg.ConcOps > 0 {
		vMetrics, vErr := pgcompare.RunVDB1Benchmarks(name, srv.Addr, srv.UnixSocket, srv.User, srv.Database, cfg)
		if vErr != nil {
			runErr = vErr
		} else {
			vdb1Rep = pgcompare.EngineReport{Engine: name, Metrics: vMetrics}
		}
	}
	var preVacKB, postVacKB int64
	var vacDur time.Duration
	if runErr == nil && cfg.IsPostgres && cfg.PGVacuumFull {
		preVacKB, _ = pgcompare.DirSizeKB(srv.DataDir)
		vacClient, dialErr := pgcompare.DialPG(srv.Addr, srv.User, srv.Database, 5*time.Second)
		if dialErr != nil {
			runErr = fmt.Errorf("dial for final VACUUM FULL: %w", dialErr)
		} else {
			vacDur, runErr = pgcompare.VacuumFullAnalyzePG(vacClient)
			_ = vacClient.Close()
		}
	}
	_ = srv.Stop()
	if runErr != nil {
		return pgcompare.EngineReport{}, pgcompare.EngineReport{}, runErr
	}
	sizeKB, _ := pgcompare.DirSizeKB(srv.DataDir)
	if cfg.IsPostgres && cfg.PGVacuumFull {
		postVacKB = sizeKB
		sizeKB = preVacKB
	}
	return pgcompare.EngineReport{
		Engine:              name,
		Metrics:             metrics,
		DataDirKB:           sizeKB,
		DataDirPostVacuumKB: postVacKB,
		PGVacuumDur:         vacDur,
		PeakMemoryKB:        srv.PeakMemoryKB(),
	}, vdb1Rep, nil
}
