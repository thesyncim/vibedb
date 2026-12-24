package complexpgcompare

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/bench/pgcompare"
)

func TestCheckParityAndSummaries(t *testing.T) {
	a := [][]string{{"ent-000001"}, {"ent-000002"}}
	b := [][]string{{"ent-000001"}, {"ent-000002"}}
	if err := CheckParity("ok", a, b); err != nil {
		t.Fatalf("expected parity match: %v", err)
	}
	if err := CheckParity("len", a, b[:1]); err == nil {
		t.Fatal("expected row count mismatch")
	}
	if err := CheckParity("val", a, [][]string{{"ent-000001"}, {"ent-000099"}}); err == nil {
		t.Fatal("expected row content mismatch")
	}
	sum := SummarizeDurations([]time.Duration{
		1 * time.Millisecond,
		3 * time.Millisecond,
		5 * time.Millisecond,
		9 * time.Millisecond,
	})
	if sum.MinMS != 1 || sum.P50MS != 5 || sum.P95MS != 9 || sum.MeanMS != 4.5 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	if len(Patterns()) != 14 {
		t.Fatalf("expected 14 query patterns (p1-p5 + p6-p13), got %d", len(Patterns()))
	}
	if ops := BuildChurnOps(DefaultScale(), 20); len(ops) != 20 {
		t.Fatalf("expected 20 churn ops, got %d", len(ops))
	}
	if len(SchemaStatements()) != 6 {
		t.Fatalf("expected 6 schema tables, got %d", len(SchemaStatements()))
	}
	if len(IndexStatements()) != 14 {
		t.Fatalf("expected 14 indexes, got %d", len(IndexStatements()))
	}
}

func TestVacuumFullAnalyzeStatements(t *testing.T) {
	want := []string{
		"VACUUM (FULL, ANALYZE) accounts",
		"VACUUM (FULL, ANALYZE) entities",
		"VACUUM (FULL, ANALYZE) memberships",
		"VACUUM (FULL, ANALYZE) events",
		"VACUUM (FULL, ANALYZE) annotations",
		"VACUUM (FULL, ANALYZE) read_markers",
		"CHECKPOINT",
	}
	got := VacuumFullAnalyzeStatements()
	if !slices.Equal(got, want) {
		t.Fatalf("VacuumFullAnalyzeStatements() = %v, want %v", got, want)
	}
}

func TestLiveComplexMultiTenantPGCompare(t *testing.T) {
	if _, _, err := pgcompare.FindPostgresBinaries(); err != nil {
		t.Skipf("postgres binaries unavailable: %v", err)
	}
	tmp := t.TempDir()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	vibeBin := filepath.Join(tmp, "vibesrv")
	if err := pgcompare.BuildVibeServerBinary(repoRoot, vibeBin); err != nil {
		t.Fatalf("build vibesrv: %v", err)
	}

	pgSrv, err := pgcompare.StartNativePostgres(tmp)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	defer pgSrv.Stop()

	vdbSrv, err := pgcompare.StartVibeDBServer(vibeBin, tmp)
	if err != nil {
		t.Fatalf("start vibedb: %v", err)
	}
	defer vdbSrv.Stop()

	pgClient, err := DialSimple(pgSrv.Addr, pgSrv.User, pgSrv.Database, 5*time.Second)
	if err != nil {
		t.Fatalf("dial postgres: %v", err)
	}
	defer pgClient.Close()

	vdbClient, err := DialSimple(vdbSrv.Addr, vdbSrv.User, vdbSrv.Database, 5*time.Second)
	if err != nil {
		t.Fatalf("dial vibedb: %v", err)
	}
	defer vdbClient.Close()

	scale := Scale{
		Accounts:    200,
		Entities:    600,
		Memberships: 2400,
		Events:      1200,
		Annotations: 600,
		ReadMarkers: 600,
		Tenants:     2,
		Seed:        42,
	}
	if warns, err := Seed(pgClient, scale); err != nil {
		t.Fatalf("seed postgres: %v", err)
	} else if len(warns) > 0 {
		t.Logf("postgres index/analyze warnings: %v", warns)
	}
	if warns, err := Seed(vdbClient, scale); err != nil {
		t.Fatalf("seed vibedb: %v", err)
	} else if len(warns) > 0 {
		t.Logf("vibedb index/analyze warnings: %v", warns)
	}

	for _, pat := range Patterns() {
		t.Run(pat.Name, func(t *testing.T) {
			pgRows, pgErr := pgClient.QueryRows(pat.SQL)
			if pgErr != nil {
				t.Fatalf("postgres query %s failed: %v", pat.Name, pgErr)
			}
			vdbRows, vdbErr := vdbClient.QueryRows(pat.SQL)
			if vdbErr != nil {
				t.Fatalf("vibedb query %s failed: %v", pat.Name, vdbErr)
			}
			if err := CheckParity(pat.Name, pgRows, vdbRows); err != nil {
				t.Fatalf("%v", err)
			}
			t.Logf("%s: exact parity (%d rows)", pat.Name, len(pgRows))
		})
	}
}
