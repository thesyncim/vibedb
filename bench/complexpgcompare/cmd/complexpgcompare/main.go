package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/bench/complexpgcompare"
	"github.com/thesyncim/vibedb/bench/pgcompare"
)

func main() {
	accounts := flag.Int("accounts", 600, "number of accounts")
	entities := flag.Int("entities", 2000, "number of entities")
	memberships := flag.Int("memberships", 8000, "number of memberships")
	tenants := flag.Int("tenants", 2, "number of tenants")
	warmup := flag.Int("warmup", 3, "warmup iterations per pattern")
	iters := flag.Int("iters", 15, "measured iterations per pattern")
	flag.Parse()

	scale := complexpgcompare.Scale{
		Accounts:    *accounts,
		Entities:    *entities,
		Memberships: *memberships,
		Tenants:     *tenants,
		Seed:        20261223,
	}

	tmp, err := os.MkdirTemp("", "complexpgcompare-*")
	if err != nil {
		fatalf("mkdtemp: %v", err)
	}
	defer os.RemoveAll(tmp)

	wd, err := os.Getwd()
	if err != nil {
		fatalf("getwd: %v", err)
	}
	vibeBin := filepath.Join(tmp, "vibesrv")
	if err := pgcompare.BuildVibeServerBinary(wd, vibeBin); err != nil {
		fatalf("build vibesrv: %v", err)
	}

	pgSrv, err := pgcompare.StartNativePostgres(tmp)
	if err != nil {
		fatalf("start postgres: %v", err)
	}
	defer pgSrv.Stop()

	vdbSrv, err := pgcompare.StartVibeDBServer(vibeBin, tmp)
	if err != nil {
		fatalf("start vibedb: %v", err)
	}
	defer vdbSrv.Stop()

	pgClient, err := complexpgcompare.DialSimple(pgSrv.Addr, pgSrv.User, pgSrv.Database, 5*time.Second)
	if err != nil {
		fatalf("dial postgres: %v", err)
	}
	defer pgClient.Close()

	vdbClient, err := complexpgcompare.DialSimple(vdbSrv.Addr, vdbSrv.User, vdbSrv.Database, 5*time.Second)
	if err != nil {
		fatalf("dial vibedb: %v", err)
	}
	defer vdbClient.Close()

	fmt.Printf("Host load: %s\n", complexpgcompare.HostLoadAvg())
	fmt.Printf("Dataset: accounts=%d entities=%d memberships=%d tenants=%d (warmup=%d iters=%d)\n\n",
		scale.Accounts, scale.Entities, scale.Memberships, scale.Tenants, *warmup, *iters)

	t0 := time.Now()
	pgWarns, err := complexpgcompare.Seed(pgClient, scale)
	if err != nil {
		fatalf("seed postgres: %v", err)
	}
	pgSeed := time.Since(t0)

	t1 := time.Now()
	vdbWarns, err := complexpgcompare.Seed(vdbClient, scale)
	if err != nil {
		fatalf("seed vibedb: %v", err)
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
		for range *warmup {
			_, _ = pgClient.QueryRows(pat.SQL)
			_, _ = vdbClient.QueryRows(pat.SQL)
		}
		pgDurs := make([]time.Duration, 0, *iters)
		vdbDurs := make([]time.Duration, 0, *iters)
		for range *iters {
			s := time.Now()
			if _, err := pgClient.QueryRows(pat.SQL); err != nil {
				fatalf("pg bench %s: %v", pat.Name, err)
			}
			pgDurs = append(pgDurs, time.Since(s))

			s = time.Now()
			if _, err := vdbClient.QueryRows(pat.SQL); err != nil {
				fatalf("vdb bench %s: %v", pat.Name, err)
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

	pgKB, _ := pgcompare.DirSizeKB(pgSrv.DataDir)
	vdbKB, _ := pgcompare.DirSizeKB(vdbSrv.DataDir)
	fmt.Printf("\nDisk usage: postgres=%.2f MiB (%d KiB)  vibedb=%.2f MiB (%d KiB)\n",
		float64(pgKB)/1024, pgKB, float64(vdbKB)/1024, vdbKB)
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

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "complexpgcompare: "+format+"\n", args...)
	os.Exit(1)
}
