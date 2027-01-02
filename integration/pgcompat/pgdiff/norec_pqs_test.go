package pgdiff_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

func openInProcVibeClient(t *testing.T, ctx context.Context, tag string) *pgdiff.Client {
	t.Helper()
	dir := t.TempDir()
	db, err := vibedriver.Open(filepath.Join(dir, tag+".vdb"))
	if err != nil {
		t.Fatalf("open vibedb (%s): %v", tag, err)
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:                pgwire.Trust(),
		DefaultTypedResults: true,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("pgwire.NewServer (%s): %v", tag, err)
	}
	cConn, sConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(sConn)
	}()
	t.Cleanup(func() {
		_ = cConn.Close()
		<-done
		_ = srv.Close()
		_ = db.Close()
	})
	client, err := pgdiff.NewClientFromConn(ctx, cConn, pgdiff.DSNConfig{
		User:            "postgres",
		Database:        "vibedb",
		ApplicationName: "norec-pqs",
	})
	if err != nil {
		t.Fatalf("NewClientFromConn (%s): %v", tag, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func dialPGOracle(t *testing.T, ctx context.Context) *pgdiff.Client {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN"))
	if dsn == "" {
		return nil
	}
	c, err := pgdiff.Dial(ctx, dsn)
	if err != nil {
		t.Fatalf("dial PG oracle %q: %v", dsn, err)
	}
	res, err := c.Exec(ctx, "SET search_path = pg_temp")
	if err != nil || res.Err != nil {
		_ = c.Close()
		t.Fatalf("isolate PG schema: err=%v pgErr=%v", err, res.Err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func predicateCountEnv(t *testing.T, def int) int {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv("VIBEDB_NOREC_PQS_COUNT"))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("invalid VIBEDB_NOREC_PQS_COUNT=%q", raw)
	}
	return n
}

func TestNoRECPQSPredicateGeneratorCoverage(t *testing.T) {
	rows := pgdiff.BuildStressRows(0x123456789abcdef0, 64)
	p1 := pgdiff.GeneratePredicates(0xdeadbeefcafebabe, rows, 400)
	p2 := pgdiff.GeneratePredicates(0xdeadbeefcafebabe, rows, 400)
	if len(p1) != len(p2) {
		t.Fatalf("length mismatch: %d vs %d", len(p1), len(p2))
	}
	var all strings.Builder
	for i := range p1 {
		if p1[i].SQL != p2[i].SQL || p1[i].Expected != p2[i].Expected {
			t.Fatalf("non-deterministic predicate at %d: %+v vs %+v", i, p1[i], p2[i])
		}
		all.WriteString(p1[i].SQL)
		all.WriteByte('\n')
	}
	corpus := all.String()
	for _, tok := range []string{
		" AND ", " OR ", "NOT (",
		"IS NULL", "IS NOT NULL",
		"IS TRUE", "IS FALSE", "IS NOT TRUE", "IS NOT FALSE",
		" LIKE ", " ILIKE ", "NOT LIKE ", "NOT ILIKE ",
		" IN (", "NOT IN (", "NULL)",
		"BETWEEN ", "NOT BETWEEN ",
		"CASE WHEN ", "COALESCE(", "CAST(",
		"IS DISTINCT FROM", "IS NOT DISTINCT FROM",
	} {
		if !strings.Contains(corpus, tok) {
			t.Errorf("generated predicate corpus missing %q", tok)
		}
	}
}

func TestMinimizeBooleanPredicate(t *testing.T) {
	pred := "((grp > 1) AND (host LIKE 'svc-%')) AND (i_val IS NOT NULL)"
	got := pgdiff.MinimizeBooleanPredicate(pred, func(cand string) bool {
		return strings.Contains(cand, "host LIKE 'svc-%'")
	})
	want := "host LIKE 'svc-%'"
	if got != want {
		t.Fatalf("MinimizeBooleanPredicate = %q, want %q", got, want)
	}
}

func TestNoRECAndPQSAcrossStorageModes(t *testing.T) {
	const (
		seed      uint64 = 0x51a7c3e902b4d6f1
		rowCount         = 512
		chunkSize        = 128
	)
	predCount := predicateCountEnv(t, 400)
	ctx := context.Background()
	rows := pgdiff.BuildStressRows(seed, rowCount)
	preds := pgdiff.GeneratePredicates(seed, rows, predCount)
	rawSQLs := make([]string, len(preds))
	for i, p := range preds {
		rawSQLs[i] = p.SQL
	}

	pgClient := dialPGOracle(t, ctx)
	if pgClient != nil {
		if err := pgdiff.SetupStressTable(ctx, pgClient, "norec_pqs_tbl", pgdiff.StorageDocument, rows, chunkSize, 30*time.Second); err != nil {
			t.Fatalf("setup PG reference table: %v", err)
		}
		res, err := pgClient.Exec(ctx, "SHOW lc_collate")
		if err == nil && res.Err == nil && len(res.Rows) == 1 && len(res.Rows[0]) == 1 {
			t.Logf("PG oracle lc_collate=%s", string(res.Rows[0][0].Raw))
		}
	}

	for _, mode := range pgdiff.AllStorageModes() {
		t.Run(string(mode), func(t *testing.T) {
			vibeClient := openInProcVibeClient(t, ctx, string(mode))
			tableName := "norec_pqs_tbl"
			if err := pgdiff.SetupStressTable(ctx, vibeClient, tableName, mode, rows, chunkSize, 60*time.Second); err != nil {
				t.Fatalf("setup VibeDB table (%s): %v", mode, err)
			}

			// Verify row count sanity.
			cntRes, err := vibeClient.Exec(ctx, "SELECT COUNT(*) FROM "+tableName)
			if err != nil || cntRes.Err != nil || len(cntRes.Rows) != 1 {
				t.Fatalf("COUNT(*) sanity failed: err=%v res=%+v", err, cntRes)
			}
			t.Logf("[%s] populated %s rows (table=%s, preds=%d, pg=%v)",
				mode, string(cntRes.Rows[0][0].Raw), tableName, predCount, pgClient != nil)

			// 1. NoREC
			norecRep, err := pgdiff.RunNoREC(ctx, vibeClient, pgdiff.NoRECConfig{
				Seed:          seed,
				Table:         tableName,
				PGTable:       tableName,
				Mode:          mode,
				Predicates:    rawSQLs,
				PGClient:      pgClient,
				Timeout:       15 * time.Second,
				MaxViolations: 25,
				Minimize:      true,
			})
			if err != nil {
				t.Fatalf("RunNoREC (%s): %v", mode, err)
			}
			t.Logf("[NoREC/%s] run=%d passed=%d both_errored=%d self_violations=%d pg_checked=%d pg_violations=%d",
				mode, norecRep.PredicatesRun, norecRep.Passed, norecRep.BothErrored,
				norecRep.SelfViolations, norecRep.PGChecked, norecRep.PGViolations)
			for i, v := range norecRep.Violations {
				t.Logf("[NoREC/%s] VIOLATION #%d kind=%s reason=%s\n  pred=%s\n  min =%s",
					mode, i+1, v.Kind, v.Reason, v.Predicate, v.Minimized)
			}

			// 2. PQS (full scan so WSK1 skip & compressed predicate paths execute)
			pqsRep, err := pgdiff.RunPQS(ctx, vibeClient, pgdiff.PQSConfig{
				Seed:          seed,
				Table:         tableName,
				PGTable:       tableName,
				Mode:          mode,
				Predicates:    preds,
				PGClient:      pgClient,
				Timeout:       15 * time.Second,
				MaxViolations: 25,
				Minimize:      true,
				CheckFullScan: true,
			})
			if err != nil {
				t.Fatalf("RunPQS (%s): %v", mode, err)
			}
			t.Logf("[PQS/%s] run=%d passed=%d both_errored=%d pivot_violations=%d model_mismatch=%d pg_checked=%d pg_violations=%d",
				mode, pqsRep.ChecksRun, pqsRep.Passed, pqsRep.BothErrored,
				pqsRep.PivotViolations, pqsRep.ModelMismatch, pqsRep.PGChecked, pqsRep.PGViolations)
			for i, v := range pqsRep.Violations {
				t.Logf("[PQS/%s] VIOLATION #%d kind=%s cat=%s pivot=%d expected=%s reason=%s\n  pred=%s\n  min =%s",
					mode, i+1, v.Kind, v.Category, v.PivotID, v.Expected, v.Reason, v.Predicate, v.Minimized)
			}

			// Report real bugs clearly without hiding them.
			if norecRep.ViolationCount > 0 || pqsRep.ViolationCount > 0 {
				t.Errorf("[%s] detected %d NoREC and %d PQS violation(s) (see logs above)",
					mode, norecRep.ViolationCount, pqsRep.ViolationCount)
			}
		})
	}
}

func TestNoRECSpecificEncodingAndNullEdgeCases(t *testing.T) {
	const (
		seed      uint64 = 0x9988776655443322
		rowCount         = 512
		chunkSize        = 64 // 8 chunks including all-NULL-odd & disjoint high/neg blocks
	)
	edgePreds := []string{
		"host = 'NULL'",
		"host = ''",
		"host <> ''",
		"host IS NULL",
		"host IS NOT NULL",
		"host NOT IN ('svc-00.edge.example.net', NULL)",
		"NOT (host IN ('svc-00.edge.example.net', NULL))",
		"host IN ('NULL', '', NULL)",
		"host LIKE 'svc-0_'",
		"host LIKE 'svc-0_.edge.example.net'",
		"host ILIKE 'Z-HIGH%'",
		"host NOT ILIKE '%EDGE%'",
		"url LIKE 'https://api.example.com/v2/items/%/detail?tab=overview'",
		"url LIKE '%?format=parquet'",
		"url ILIKE 'HTTPS://CDN.EXAMPLE.COM/%'",
		"url NOT LIKE 'https://api.%'",
		"req_uuid LIKE '%-%-%-%-%'",
		"req_uuid ILIKE '%A%'",
		"req_uuid NOT IN ('00000000-0000-0000-0000-000000000000', NULL)",
		"body LIKE '%quote''s%'",
		"body LIKE '%under_x%'",
		"body ILIKE '%STATUS=ERR'",
		"body NOT LIKE '%alpha-0%'",
		"i_val >= 500000",
		"i_val <= -5000",
		"i_val = 0",
		"i_val NOT BETWEEN 1000 AND 1160",
		"NOT (i_val BETWEEN 1000 AND NULL)",
		"grp IN (-20, 10, NULL)",
		"grp NOT IN (10, NULL)",
		"f_val = -0.0",
		"f_val = 0.0",
		"f_val >= 500.0",
		"f_val <= -500.0",
		"COALESCE(f_val, -1.0) >= 0.0",
		"active IS TRUE AND grp IS NULL",
		"(active IS FALSE) IS NOT TRUE",
		"NOT ((active) IS NULL)",
		"CAST(i_val AS TEXT) LIKE '50%'",
		"CAST(grp AS TEXT) IN ('-20', '10', NULL)",
		"CASE WHEN grp IS NULL THEN TRUE WHEN grp > 5 THEN FALSE ELSE NULL END",
		"(CASE WHEN grp IS NULL THEN TRUE WHEN grp > 5 THEN FALSE ELSE NULL END) IS NULL",
		"(i_val > 500000) OR (i_val < -5000) OR (i_val IS NULL)",
		"NOT ((i_val > 500000) OR (host = 'z-high.edge.example.net'))",
		"grp IS DISTINCT FROM NULL",
		"grp IS NOT DISTINCT FROM NULL",
		"host IS DISTINCT FROM 'NULL'",
		"host IS NOT DISTINCT FROM 'NULL'",
	}
	ctx := context.Background()
	rows := pgdiff.BuildStressRows(seed, rowCount)
	pgClient := dialPGOracle(t, ctx)
	if pgClient != nil {
		if err := pgdiff.SetupStressTable(ctx, pgClient, "norec_edge_tbl", pgdiff.StorageDocument, rows, chunkSize, 30*time.Second); err != nil {
			t.Fatalf("setup PG edge table: %v", err)
		}
	}
	for _, mode := range pgdiff.AllStorageModes() {
		t.Run(string(mode), func(t *testing.T) {
			vibeClient := openInProcVibeClient(t, ctx, "edge_"+string(mode))
			if err := pgdiff.SetupStressTable(ctx, vibeClient, "norec_edge_tbl", mode, rows, chunkSize, 60*time.Second); err != nil {
				t.Fatalf("setup VibeDB edge table (%s): %v", mode, err)
			}
			rep, err := pgdiff.RunNoREC(ctx, vibeClient, pgdiff.NoRECConfig{
				Seed:          seed,
				Table:         "norec_edge_tbl",
				PGTable:       "norec_edge_tbl",
				Mode:          mode,
				Predicates:    edgePreds,
				PGClient:      pgClient,
				Timeout:       15 * time.Second,
				MaxViolations: 50,
				Minimize:      true,
			})
			if err != nil {
				t.Fatalf("RunNoREC edge (%s): %v", mode, err)
			}
			t.Logf("[NoREC-edge/%s] run=%d passed=%d both_errored=%d self_violations=%d pg_checked=%d pg_violations=%d",
				mode, rep.PredicatesRun, rep.Passed, rep.BothErrored, rep.SelfViolations, rep.PGChecked, rep.PGViolations)
			for i, v := range rep.Violations {
				t.Logf("[NoREC-edge/%s] VIOLATION #%d kind=%s reason=%s\n  pred=%s\n  min =%s",
					mode, i+1, v.Kind, v.Reason, v.Predicate, v.Minimized)
			}
			if rep.ViolationCount > 0 {
				t.Errorf("[%s] detected %d edge violation(s)", mode, rep.ViolationCount)
			}
		})
	}
}
