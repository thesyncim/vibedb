// Command pgcompare runs a live head-to-head benchmark over PGv3 TCP between
// VibeDB and an ephemeral native PostgreSQL instance.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/bench/pgcompare"
)

func main() {
	cfg := pgcompare.DefaultConfig()
	flag.IntVar(&cfg.Items, "items", cfg.Items, "number of items rows")
	flag.IntVar(&cfg.Groups, "groups", cfg.Groups, "number of groups rows")
	flag.IntVar(&cfg.Orders, "orders", cfg.Orders, "number of orders rows")
	flag.IntVar(&cfg.OLTPIters, "oltp-iters", cfg.OLTPIters, "OLTP query iterations")
	flag.IntVar(&cfg.OLAPIters, "olap-iters", cfg.OLAPIters, "OLAP query iterations")
	flag.IntVar(&cfg.FTSIters, "fts-iters", cfg.FTSIters, "FTS query iterations")
	flag.IntVar(&cfg.WriteOps, "write-ops", cfg.WriteOps, "durable write ops")
	flag.Parse()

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

	vibeRep, err := runEngine("vibedb", func() (*pgcompare.ServerProcess, error) {
		return pgcompare.StartVibeDBServer(vibeBin, tmpDir)
	}, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgcompare vibedb: %v\n", err)
		os.Exit(1)
	}
	pgRep, err := runEngine("postgres", func() (*pgcompare.ServerProcess, error) {
		return pgcompare.StartNativePostgres(tmpDir)
	}, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgcompare postgres: %v\n", err)
		os.Exit(1)
	}

	uptimeOut, _ := exec.Command("uptime").Output()
	fmt.Printf("Dataset: items=%d groups=%d orders=%d (load: %s)\n\n",
		cfg.Items, cfg.Groups, cfg.Orders, strings.TrimSpace(string(uptimeOut)))
	fmt.Print(pgcompare.FormatComparisonTable(vibeRep, pgRep))
}

func runEngine(name string, start func() (*pgcompare.ServerProcess, error), cfg pgcompare.Config) (pgcompare.EngineReport, error) {
	srv, err := start()
	if err != nil {
		return pgcompare.EngineReport{}, err
	}
	client, err := pgcompare.DialPG(srv.Addr, srv.User, srv.Database, 5*time.Second)
	if err != nil {
		_ = srv.Stop()
		return pgcompare.EngineReport{}, err
	}
	metrics, runErr := pgcompare.SeedAndBenchmark(name, client, cfg)
	_ = client.Close()
	_ = srv.Stop()
	if runErr != nil {
		return pgcompare.EngineReport{}, runErr
	}
	sizeKB, _ := pgcompare.DirSizeKB(srv.DataDir)
	return pgcompare.EngineReport{
		Engine:    name,
		Metrics:   metrics,
		DataDirKB: sizeKB,
		PeakRSSKB: srv.PeakRSSKB(),
	}, nil
}
