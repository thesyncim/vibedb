// Command logscompare runs a live head-to-head logs/time-series benchmark
// comparing VibeDB partitioned wide columnar storage against PostgreSQL 18.6.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/bench/logscompare"
)

func main() {
	rows := flag.Int("rows", 2_000_000, "number of structured log rows across 24 hourly partitions")
	iters := flag.Int("iters", 5, "measured iterations per query")
	warmup := flag.Int("warmup", 1, "warmup iterations per query")
	walSync := flag.String("wal-sync", "fsync", "matched wal_sync_method for VibeDB and PostgreSQL (fsync, fsync_writethrough, fdatasync, auto)")
	skipPG := flag.Bool("skip-pg", false, "run VibeDB only without launching PostgreSQL")
	flag.Parse()

	rep, err := logscompare.Run(logscompare.Config{
		Rows:          *rows,
		Iters:         *iters,
		Warmup:        *warmup,
		WALSyncMethod: *walSync,
		SkipPostgres:  *skipPG,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "logscompare: %v\n", err)
		os.Exit(1)
	}
	fmt.Print(rep.FormatMarkdown())
	if rep.PG != nil && !rep.ParityOK {
		os.Exit(1)
	}
}
