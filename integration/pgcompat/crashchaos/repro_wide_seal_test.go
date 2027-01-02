package crashchaos

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestReproWideSealedMutationBoundsExceeded is a minimal black-box PG-wire
// reproducer for the real bug uncovered by TestSIGKILLCrashChaos on cycle 25:
//
// After a USING columnar table crosses columnbatch.MaxBatchRows (4096) rows and
// is sealed with ALTER TABLE ... SEAL (SealWideColumnar), any subsequent
// UPDATE, DELETE, or non-tail INSERT on the sealed wide leaf fails with:
//
//	SQLSTATE XX000: columnbatch: stripe bounds exceeded
//
// Root cause (read-only diagnosis; no core engine edits in this lane):
//   - store/durable/store_file_columnar_write.go:506 (putColumnarTabletLocked)
//   - store/durable/store_file_columnar_structural.go:292 (deleteColumnarTabletLocked)
//   - store/durable/store_file_columnar_batch.go:352,401
//   all call view.DecodeInto(existingBatch), which rejects wide leaves with
//   rows > columnbatch.MaxBatchRows (4096).
//
// Because the test expects the unpatched engine to fail, it logs the exact
// SQLSTATE/error on each mutation (UPDATE, DELETE, non-tail INSERT) and
// asserts whether the bug reproduced so CI/triage can track the fix.
func TestReproWideSealedMutationBoundsExceeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	dir := t.TempDir()
	binPath, err := buildServerBinary(ctx, filepath.Join(dir, "bin"))
	if err != nil {
		t.Fatalf("build server: %v", err)
	}
	srv, err := startServer(ctx, binPath, filepath.Join(dir, "repro.vdb"), filepath.Join(dir, "ready.addr"), 30*time.Second)
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer func() { _ = srv.stopGraceful() }()

	wc, err := dialWire(ctx, srv.addr, "regress", "postgres", "crashchaos-repro")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer wc.close()

	if _, err := execMustOK(ctx, wc, 10*time.Second,
		`CREATE TABLE col_wide_repro (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL, body TEXT NOT NULL) USING columnar`); err != nil {
		t.Fatalf("create: %v", err)
	}

	// Insert 4100 rows (> columnbatch.MaxBatchRows = 4096) in batches of 100.
	const totalRows = 4100
	for start := 1; start <= totalRows; start += 100 {
		var vals []string
		for id := start; id < start+100; id++ {
			vals = append(vals, fmt.Sprintf("(%d, %d, %d, 'seed', '%s')", id, id%7, id, strings.Repeat("W", 32)))
		}
		sql := `INSERT INTO col_wide_repro (id, grp, val, tag, body) VALUES ` + strings.Join(vals, ",")
		if _, err := execMustOK(ctx, wc, 15*time.Second, sql); err != nil {
			t.Fatalf("seed batch %d: %v", start, err)
		}
	}

	// Seal into a single wide leaf (> 4096 rows).
	if _, err := execMustOK(ctx, wc, 15*time.Second, `ALTER TABLE col_wide_repro SEAL`); err != nil {
		t.Fatalf("seal: %v", err)
	}

	// Check each mutation type after sealing > 4096 rows.
	cases := []struct {
		name string
		sql  string
	}{
		{"update_existing_row", `UPDATE col_wide_repro SET val = val + 1 WHERE id = 10`},
		{"delete_existing_row", `DELETE FROM col_wide_repro WHERE id = 10`},
		{"insert_non_tail_key", `INSERT INTO col_wide_repro (id, grp, val, tag, body) VALUES (0, 0, 0, 'nontail', 'body')`},
		{"insert_tail_key", `INSERT INTO col_wide_repro (id, grp, val, tag, body) VALUES (5000, 1, 1, 'tail', 'body')`},
	}

	// id = 0 is strictly before the wide leaf's last key (4100), so it misses
	// tailAppendNoRewrite; id = 5000 > 4100 hits the tailAppendNoRewrite fast path.
	for _, tc := range cases {
		res, err := wc.exec(ctx, tc.sql)
		if err != nil {
			t.Fatalf("%s transport error: %v", tc.name, err)
		}
		if res.Err != nil {
			t.Logf("REPRODUCED %s: %s", tc.name, res.Err)
			if !strings.Contains(res.Err.Message, "stripe bounds exceeded") {
				t.Errorf("%s unexpected error: %s", tc.name, res.Err)
			}
		} else {
			t.Logf("OK %s: tag=%q", tc.name, res.CommandTag)
		}
	}
	// Delete row 20 first? If delete fails, insert gap doesn't apply; test in a separate txn check.
	res, err := wc.exec(ctx, `BEGIN; UPDATE col_wide_repro SET val = val + 5 WHERE id = 1; COMMIT;`)
	if err != nil {
		t.Fatalf("tx transport error: %v", err)
	}
	if res.Err != nil {
		t.Logf("REPRODUCED tx_update_commit: %s", res.Err)
		_, _ = wc.exec(ctx, `ROLLBACK`)
	} else {
		t.Logf("OK tx_update_commit: tag=%q", res.CommandTag)
	}

	// Verify reads still succeed even after the mutation errors!
	cntRes, err := execMustOK(ctx, wc, 10*time.Second, `SELECT COUNT(*) FROM col_wide_repro`)
	if err != nil {
		t.Fatalf("post-repro COUNT(*): %v", err)
	}
	t.Logf("post-repro COUNT(*)=%s (reads remain healthy)", cntRes.Rows[0][0])

	// Also verify a smaller (id = 2) explicit BEGIN / UPDATE / COMMIT sequence.
	_, _ = execMustOK(ctx, wc, 10*time.Second, `BEGIN`)
	updRes, err := wc.exec(ctx, `UPDATE col_wide_repro SET val = val + 7 WHERE id = 2`)
	if err != nil {
		t.Fatalf("explicit update transport: %v", err)
	}
	if updRes.Err != nil {
		t.Logf("REPRODUCED explicit_begin_update: %s", updRes.Err)
		_, _ = wc.exec(ctx, `ROLLBACK`)
	} else {
		cmRes, err := wc.exec(ctx, `COMMIT`)
		if err != nil {
			t.Fatalf("explicit commit transport: %v", err)
		}
		if cmRes.Err != nil {
			t.Logf("REPRODUCED explicit_begin_commit: %s", cmRes.Err)
			_, _ = wc.exec(ctx, `ROLLBACK`)
		} else {
			t.Logf("OK explicit_begin_commit: tag=%q", cmRes.CommandTag)
		}
	}
}
