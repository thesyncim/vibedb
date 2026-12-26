package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/bench/complexpgcompare"
	"github.com/thesyncim/vibedb/bench/pgcompare"
	"github.com/thesyncim/vibedb/internal/pageio"
)

func main() {
	accounts := flag.Int("accounts", 600, "number of accounts")
	entities := flag.Int("entities", 2000, "number of entities")
	memberships := flag.Int("memberships", 8000, "number of memberships")
	events := flag.Int("events", 4000, "number of events")
	annotations := flag.Int("annotations", 2000, "number of annotations")
	readMarkers := flag.Int("read-markers", 2000, "number of read_markers")
	tenants := flag.Int("tenants", 2, "number of tenants")
	warmup := flag.Int("warmup", 3, "warmup iterations per pattern")
	iters := flag.Int("iters", 15, "measured iterations per pattern")
	churnOps := flag.Int("churn-ops", 1000, "number of mixed DML churn operations")
	walSyncMethod := flag.String("wal-sync-method", "auto", "matched WAL sync method: auto, fsync, fdatasync, or fsync_writethrough")
	pgVacuumFull := flag.Bool("pg-vacuum-full", true, "run PostgreSQL VACUUM (FULL, ANALYZE) + CHECKPOINT after seed and after churn (VibeDB never runs VACUUM)")
	flag.Parse()

	scale := complexpgcompare.Scale{
		Accounts:    *accounts,
		Entities:    *entities,
		Memberships: *memberships,
		Events:      *events,
		Annotations: *annotations,
		ReadMarkers: *readMarkers,
		Tenants:     *tenants,
		Seed:        20261223,
	}

	if err := run(*walSyncMethod, scale, *warmup, *iters, *churnOps, *pgVacuumFull); err != nil {
		fmt.Fprintf(os.Stderr, "complexpgcompare: %v\n", err)
		os.Exit(1)
	}
}

func run(syncMode string, scale complexpgcompare.Scale, warmup, iters, churnOps int, pgVacuumFull bool) error {
	if m, err := pageio.ParseWALSyncMethod(syncMode); err != nil {
		return fmt.Errorf("wal-sync-method: %w", err)
	} else {
		syncMode = m.String()
	}

	tmp, err := os.MkdirTemp("", "complexpgcompare-*")
	if err != nil {
		return fmt.Errorf("mkdtemp: %w", err)
	}
	defer os.RemoveAll(tmp)

	wd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("getwd: %w", err)
	}
	vibeBin := filepath.Join(tmp, "vibesrv")
	if err := pgcompare.BuildVibeServerBinary(wd, vibeBin); err != nil {
		return fmt.Errorf("build vibesrv: %w", err)
	}

	pgSrv, err := pgcompare.StartNativePostgresWithSync(tmp, syncMode)
	if err != nil {
		return fmt.Errorf("start postgres: %w", err)
	}
	defer pgSrv.Stop()

	vdbSrv, err := pgcompare.StartVibeDBServerWithSync(vibeBin, tmp, syncMode)
	if err != nil {
		return fmt.Errorf("start vibedb: %w", err)
	}
	defer vdbSrv.Stop()

	pgClient, err := complexpgcompare.DialSimple(pgSrv.Addr, pgSrv.User, pgSrv.Database, 5*time.Second)
	if err != nil {
		return fmt.Errorf("dial postgres: %w", err)
	}
	defer pgClient.Close()

	vdbClient, err := complexpgcompare.DialSimple(vdbSrv.Addr, vdbSrv.User, vdbSrv.Database, 5*time.Second)
	if err != nil {
		return fmt.Errorf("dial vibedb: %w", err)
	}
	defer vdbClient.Close()

	totalRows := scale.Accounts + scale.Entities + scale.Memberships + scale.Events + scale.Annotations + scale.ReadMarkers
	fmt.Printf("Host load: %s\n", complexpgcompare.HostLoadAvg())
	fmt.Printf("Dataset: accounts=%d entities=%d memberships=%d events=%d annotations=%d read_markers=%d total=%d tenants=%d (warmup=%d iters=%d churn_ops=%d)\n\n",
		scale.Accounts, scale.Entities, scale.Memberships, scale.Events, scale.Annotations, scale.ReadMarkers, totalRows, scale.Tenants, warmup, iters, churnOps)

	t0 := time.Now()
	pgWarns, err := complexpgcompare.Seed(pgClient, scale)
	if err != nil {
		return fmt.Errorf("seed postgres: %w", err)
	}
	pgSeed := time.Since(t0)

	t1 := time.Now()
	vdbWarns, err := complexpgcompare.Seed(vdbClient, scale)
	if err != nil {
		return fmt.Errorf("seed vibedb: %w", err)
	}
	vdbSeed := time.Since(t1)

	fmt.Printf("Seed time: postgres=%s  vibedb=%s\n", pgSeed.Round(time.Millisecond), vdbSeed.Round(time.Millisecond))
	for _, w := range pgWarns {
		fmt.Printf("PG warning: %s\n", w)
	}
	for _, w := range vdbWarns {
		fmt.Printf("VibeDB warning: %s\n", w)
	}
	fmt.Println()

	pgPostSeedRaw, err := captureStorage("post-seed (pre-VACUUM FULL)", pgClient, pgSrv.DataDir, vdbSrv.DataDir)
	if err != nil {
		return err
	}
	printStorageReport(pgPostSeedRaw)

	pgPostSeed := pgPostSeedRaw
	if pgVacuumFull {
		dur, err := complexpgcompare.VacuumFullAnalyzePG(pgClient)
		if err != nil {
			return fmt.Errorf("postgres post-seed VACUUM (FULL, ANALYZE) + CHECKPOINT: %w", err)
		}
		fmt.Printf("Postgres post-seed VACUUM (FULL, ANALYZE) + CHECKPOINT: %s\n\n", dur.Round(time.Millisecond))
		pgPostSeed, err = captureStorage("post-seed (PG after VACUUM FULL ANALYZE)", pgClient, pgSrv.DataDir, vdbSrv.DataDir)
		if err != nil {
			return err
		}
		printStorageReport(pgPostSeed)
	}

	fmt.Println("| Pattern | Rows | Parity | PG p50 (ms) | PG p95 (ms) | VibeDB p50 (ms) | VibeDB p95 (ms) | Ratio (PG/VDB) |")
	fmt.Println("|---|---:|---|---:|---:|---:|---:|---:|")

	for _, pat := range complexpgcompare.Patterns() {
		pgRows, pgErr := pgClient.QueryRows(pat.SQL)
		if pgErr != nil {
			fmt.Printf("| %s | - | PG_ERR | - | - | - | - | %v |\n", pat.Name, pgErr)
			continue
		}
		vdbRows, vdbErr := vdbClient.QueryRows(pat.SQL)
		if vdbErr != nil {
			fmt.Printf("| %s | %d | VDB_ERR | - | - | - | - | %v |\n", pat.Name, len(pgRows), vdbErr)
			continue
		}
		parity := "EXACT"
		if err := complexpgcompare.CheckParity(pat.Name, pgRows, vdbRows); err != nil {
			if unquotedParity(pgRows, vdbRows) {
				parity = "ID_MATCH (JSON-quoted)"
			} else {
				parity = "MISMATCH"
				fmt.Printf("<!-- %s -->\n", err.Error())
			}
		}
		for range warmup {
			if _, err := pgClient.QueryRows(pat.SQL); err != nil {
				return fmt.Errorf("pg warmup %s: %w", pat.Name, err)
			}
			if _, err := vdbClient.QueryRows(pat.SQL); err != nil {
				return fmt.Errorf("vdb warmup %s: %w", pat.Name, err)
			}
		}
		pgDurs := make([]time.Duration, 0, iters)
		vdbDurs := make([]time.Duration, 0, iters)
		for range iters {
			s := time.Now()
			if _, err := pgClient.QueryRows(pat.SQL); err != nil {
				return fmt.Errorf("pg bench %s: %w", pat.Name, err)
			}
			pgDurs = append(pgDurs, time.Since(s))

			s = time.Now()
			if _, err := vdbClient.QueryRows(pat.SQL); err != nil {
				return fmt.Errorf("vdb bench %s: %w", pat.Name, err)
			}
			vdbDurs = append(vdbDurs, time.Since(s))
		}
		pgS := complexpgcompare.SummarizeDurations(pgDurs)
		vdbS := complexpgcompare.SummarizeDurations(vdbDurs)
		ratio := 0.0
		if vdbS.P50MS > 0 {
			ratio = pgS.P50MS / vdbS.P50MS
		}
		fmt.Printf("| %s | %d | %s | %.2f | %.2f | %.2f | %.2f | %.2fx |\n",
			pat.Name, len(pgRows), parity, pgS.P50MS, pgS.P95MS, vdbS.P50MS, vdbS.P95MS, ratio)
	}

	if churnOps > 0 {
		ops := complexpgcompare.BuildChurnOps(scale, churnOps)
		fmt.Printf("\n## Write Churn (%d mixed DML ops)\n", len(ops))

		pgChurn := runChurn(pgClient, ops)
		vdbChurn := runChurn(vdbClient, ops)
		fmt.Printf("Postgres churn: elapsed=%s  throughput=%.1f ops/s  p50=%.2f ms  p95=%.2f ms  errors=%d\n",
			pgChurn.elapsed.Round(time.Millisecond), pgChurn.opsPerSec, pgChurn.summary.P50MS, pgChurn.summary.P95MS, pgChurn.errors)
		if pgChurn.firstErr != "" {
			fmt.Printf("  PG first churn error: %s\n", pgChurn.firstErr)
		}
		fmt.Printf("VibeDB churn:   elapsed=%s  throughput=%.1f ops/s  p50=%.2f ms  p95=%.2f ms  errors=%d\n",
			vdbChurn.elapsed.Round(time.Millisecond), vdbChurn.opsPerSec, vdbChurn.summary.P50MS, vdbChurn.summary.P95MS, vdbChurn.errors)
		if vdbChurn.firstErr != "" {
			fmt.Printf("  VibeDB first churn error: %s\n", vdbChurn.firstErr)
		}
		fmt.Println()

		pgPostChurnRaw, err := captureStorage("post-churn (pre-VACUUM FULL)", pgClient, pgSrv.DataDir, vdbSrv.DataDir)
		if err != nil {
			return err
		}
		printStorageReport(pgPostChurnRaw)
		printSizeDelta("Bloat delta (post-churn pre-VACUUM FULL - post-seed):", pgPostChurnRaw, pgPostSeed)
		if pgVacuumFull {
			printSizeDelta("Bloat delta (post-churn pre-VACUUM FULL - post-seed pre-VACUUM FULL):", pgPostChurnRaw, pgPostSeedRaw)
			fmt.Println()

			dur, err := complexpgcompare.VacuumFullAnalyzePG(pgClient)
			if err != nil {
				return fmt.Errorf("postgres post-churn VACUUM (FULL, ANALYZE) + CHECKPOINT: %w", err)
			}
			fmt.Printf("Postgres post-churn VACUUM (FULL, ANALYZE) + CHECKPOINT: %s\n\n", dur.Round(time.Millisecond))
			pgPostChurn, err := captureStorage("post-churn (PG after VACUUM FULL ANALYZE)", pgClient, pgSrv.DataDir, vdbSrv.DataDir)
			if err != nil {
				return err
			}
			printStorageReport(pgPostChurn)
			printSizeDelta("Compacted size delta (post-churn PG after VACUUM FULL vs post-seed; VibeDB zero VACUUM):", pgPostChurn, pgPostSeed)
			if pgPostChurn.vdbDirKB > 0 {
				fmt.Printf("  Final size ratio (compacted PG DataDir / VibeDB DataDir): %.2fx\n",
					float64(pgPostChurn.pgDirKB)/float64(pgPostChurn.vdbDirKB))
				fmt.Printf("  Final size ratio (compacted PG DB size / VibeDB DataDir): %.2fx\n",
					float64(pgPostChurn.pgDBBytes/1024)/float64(pgPostChurn.vdbDirKB))
			}
		}
	}
	return nil
}

func printSizeDelta(header string, after, before storageSnapshot) {
	fmt.Println(header)
	fmt.Printf("  Postgres DataDir: %+d KiB (%+.2f MiB)\n",
		after.pgDirKB-before.pgDirKB, float64(after.pgDirKB-before.pgDirKB)/1024)
	fmt.Printf("  Postgres DB size: %+d KiB (%+.2f MiB)\n",
		(after.pgDBBytes-before.pgDBBytes)/1024, float64(after.pgDBBytes-before.pgDBBytes)/(1024*1024))
	fmt.Printf("  VibeDB DataDir:   %+d KiB (%+.2f MiB)\n",
		after.vdbDirKB-before.vdbDirKB, float64(after.vdbDirKB-before.vdbDirKB)/1024)
}

type tableSize struct {
	name       string
	totalBytes int64
	tableBytes int64
	indexBytes int64
}

type storageSnapshot struct {
	phase     string
	pgDirKB   int64
	vdbDirKB  int64
	pgDBBytes int64
	tables    []tableSize
}

func captureStorage(phase string, pgClient *complexpgcompare.SimpleClient, pgDir, vdbDir string) (storageSnapshot, error) {
	pgKB, err := pgcompare.DirSizeKB(pgDir)
	if err != nil {
		return storageSnapshot{}, fmt.Errorf("measure postgres data dir (%s): %w", phase, err)
	}
	vdbKB, err := pgcompare.DirSizeKB(vdbDir)
	if err != nil {
		return storageSnapshot{}, fmt.Errorf("measure vibedb data dir (%s): %w", phase, err)
	}
	snap := storageSnapshot{
		phase:    phase,
		pgDirKB:  pgKB,
		vdbDirKB: vdbKB,
	}
	rows, err := pgClient.QueryRows(`SELECT pg_database_size(current_database())`)
	if err != nil {
		return storageSnapshot{}, fmt.Errorf("pg_database_size (%s): %w", phase, err)
	}
	if len(rows) == 1 && len(rows[0]) == 1 {
		snap.pgDBBytes, err = strconv.ParseInt(rows[0][0], 10, 64)
		if err != nil {
			return storageSnapshot{}, fmt.Errorf("parse pg_database_size %q: %w", rows[0][0], err)
		}
	}
	tblSQL := `SELECT c.relname,
		pg_total_relation_size(c.oid),
		pg_table_size(c.oid),
		pg_indexes_size(c.oid)
	FROM pg_class c
	JOIN pg_namespace n ON n.oid = c.relnamespace
	WHERE n.nspname = 'public' AND c.relkind = 'r'
	ORDER BY pg_total_relation_size(c.oid) DESC`
	tblRows, err := pgClient.QueryRows(tblSQL)
	if err != nil {
		return storageSnapshot{}, fmt.Errorf("table sizes (%s): %w", phase, err)
	}
	for _, r := range tblRows {
		if len(r) != 4 {
			continue
		}
		tot, err := strconv.ParseInt(r[1], 10, 64)
		if err != nil {
			return storageSnapshot{}, fmt.Errorf("parse total size for %s: %w", r[0], err)
		}
		tbl, err := strconv.ParseInt(r[2], 10, 64)
		if err != nil {
			return storageSnapshot{}, fmt.Errorf("parse table size for %s: %w", r[0], err)
		}
		idx, err := strconv.ParseInt(r[3], 10, 64)
		if err != nil {
			return storageSnapshot{}, fmt.Errorf("parse index size for %s: %w", r[0], err)
		}
		snap.tables = append(snap.tables, tableSize{
			name:       r[0],
			totalBytes: tot,
			tableBytes: tbl,
			indexBytes: idx,
		})
	}
	return snap, nil
}

func printStorageReport(s storageSnapshot) {
	fmt.Printf("## Storage (%s)\n", s.phase)
	dirRatio := 0.0
	if s.vdbDirKB > 0 {
		dirRatio = float64(s.pgDirKB) / float64(s.vdbDirKB)
	}
	dbKB := s.pgDBBytes / 1024
	dbRatio := 0.0
	if s.vdbDirKB > 0 {
		dbRatio = float64(dbKB) / float64(s.vdbDirKB)
	}
	fmt.Printf("  Postgres DataDir: %.2f MiB (%d KiB)\n", float64(s.pgDirKB)/1024, s.pgDirKB)
	fmt.Printf("  Postgres DB size: %.2f MiB (%d KiB)\n", float64(s.pgDBBytes)/(1024*1024), dbKB)
	fmt.Printf("  VibeDB DataDir:   %.2f MiB (%d KiB)\n", float64(s.vdbDirKB)/1024, s.vdbDirKB)
	fmt.Printf("  Ratio (PG DataDir / VibeDB DataDir): %.2fx\n", dirRatio)
	fmt.Printf("  Ratio (PG DB size / VibeDB DataDir): %.2fx\n", dbRatio)
	if len(s.tables) > 0 {
		fmt.Println("\n| PG Table | Total (KiB) | Table+TOAST (KiB) | Indexes (KiB) | Total (MiB) |")
		fmt.Println("|---|---:|---:|---:|---:|")
		var sumTot, sumTbl, sumIdx int64
		for _, t := range s.tables {
			sumTot += t.totalBytes
			sumTbl += t.tableBytes
			sumIdx += t.indexBytes
			fmt.Printf("| %s | %d | %d | %d | %.2f |\n",
				t.name, t.totalBytes/1024, t.tableBytes/1024, t.indexBytes/1024, float64(t.totalBytes)/(1024*1024))
		}
		fmt.Printf("| **TOTAL** | **%d** | **%d** | **%d** | **%.2f** |\n",
			sumTot/1024, sumTbl/1024, sumIdx/1024, float64(sumTot)/(1024*1024))
	}
	fmt.Println()
}

type churnStats struct {
	elapsed   time.Duration
	opsPerSec float64
	summary   complexpgcompare.LatencySummary
	errors    int
	firstErr  string
}

func runChurn(client *complexpgcompare.SimpleClient, ops []string) churnStats {
	durs := make([]time.Duration, 0, len(ops))
	var errs int
	var firstErr string
	t0 := time.Now()
	for _, sql := range ops {
		s := time.Now()
		if err := client.Exec(sql); err != nil {
			errs++
			if firstErr == "" {
				firstErr = err.Error()
			}
		}
		durs = append(durs, time.Since(s))
	}
	elapsed := time.Since(t0)
	var rate float64
	if elapsed > 0 {
		rate = float64(len(ops)-errs) / elapsed.Seconds()
	}
	return churnStats{
		elapsed:   elapsed,
		opsPerSec: rate,
		summary:   complexpgcompare.SummarizeDurations(durs),
		errors:    errs,
		firstErr:  firstErr,
	}
}

func unquotedParity(want, got [][]string) bool {
	if len(want) != len(got) {
		return false
	}
	for i := range want {
		if len(want[i]) != len(got[i]) {
			return false
		}
		for c := range want[i] {
			gv := got[i][c]
			if len(gv) >= 2 && gv[0] == '"' && gv[len(gv)-1] == '"' {
				gv = gv[1 : len(gv)-1]
			}
			if want[i][c] != gv {
				return false
			}
		}
	}
	return true
}
