package pgclient_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestClusterLargeQueryProbe records, per query shape, whether a cluster
// SELECT over more data than one shard response completes. It runs when
// VIBEDB_TEST_CLUSTER_PROBE=1.
func TestClusterLargeQueryProbe(t *testing.T) {
	if os.Getenv("VIBEDB_TEST_CLUSTER_PROBE") != "1" {
		t.Skip("set VIBEDB_TEST_CLUSTER_PROBE=1")
	}
	dsn, _ := startDevCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if conn != nil {
			_ = conn.Close(context.Background())
		}
	}()
	mustExec(t, ctx, conn, `CREATE TABLE big (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v TEXT NOT NULL)`)
	mustExec(t, ctx, conn, `CREATE TABLE dim (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`)
	const rows = 120000
	pad := strings.Repeat("x", 40)
	started := time.Now()
	for base := 0; base < rows; base += 1000 {
		var b strings.Builder
		b.WriteString("INSERT INTO big (id, g, v) VALUES ")
		for i := base; i < base+1000; i++ {
			if i > base {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d,%d,'%s%d')", i, i%50000, pad, i)
		}
		probeExec(t, ctx, conn, b.String())
	}
	for base := 0; base < 50000; base += 1000 {
		var b strings.Builder
		b.WriteString("INSERT INTO dim (id, name) VALUES ")
		for i := base; i < base+1000; i++ {
			if i > base {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d,'n%d')", i, i)
		}
		probeExec(t, ctx, conn, b.String())
	}
	t.Logf("loaded in %s", time.Since(started))
	shapes := []string{
		`SELECT count(*) FROM big`,
		`SELECT id, v FROM big`,
		`SELECT id, v FROM big WHERE g >= 0`,
		`SELECT id, v FROM big ORDER BY v`,
		`SELECT id, v FROM big ORDER BY v LIMIT 10`,
		`SELECT g, count(*) FROM big GROUP BY g`,
		`SELECT g, count(*) FROM big GROUP BY g ORDER BY g`,
		`SELECT DISTINCT g FROM big`,
		`SELECT b.id, d.name FROM big b JOIN dim d ON b.g = d.id`,
		`SELECT d.name, count(*) FROM big b JOIN dim d ON b.g = d.id GROUP BY d.name`,
		`SELECT id, row_number() OVER (ORDER BY v) FROM big`,
		`SELECT g FROM big UNION SELECT id FROM dim`,
		`SELECT id FROM big WHERE g IN (SELECT id FROM dim WHERE id < 40000)`,
	}
	modes := []bool{false, true}
	switch os.Getenv("VIBEDB_TEST_CLUSTER_PROBE_TX") {
	case "only":
		modes = []bool{true}
	case "skip":
		modes = []bool{false}
	}
	for _, inTx := range modes {
		for _, shape := range shapes {
			start := time.Now()
			shapeCtx, cancelShape := context.WithTimeout(ctx, 45*time.Second)
			n, err := countRows(shapeCtx, conn, shape, inTx)
			timedOut := shapeCtx.Err() != nil
			cancelShape()
			if timedOut {
				// A canceled statement leaves the connection unusable.
				conn.Close(context.Background())
				if conn, err = pgx.Connect(ctx, dsn); err != nil {
					t.Fatal(err)
				}
				err = context.DeadlineExceeded
			}
			code := "ok"
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				code = pgErr.Code + " " + pgErr.Message
			} else if err != nil {
				code = err.Error()
			}
			t.Logf("PROBE tx=%t rows=%d %s | %s | %s", inTx, n, time.Since(start).Round(time.Millisecond), code, shape)
		}
	}
}

func countRows(ctx context.Context, conn *pgx.Conn, sql string, inTx bool) (int, error) {
	var (
		r   pgx.Rows
		err error
	)
	if inTx {
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			return 0, err
		}
		defer tx.Rollback(context.Background())
		r, err = tx.Query(ctx, sql)
		if err != nil {
			return 0, err
		}
	} else {
		r, err = conn.Query(ctx, sql)
		if err != nil {
			return 0, err
		}
	}
	defer r.Close()
	n := 0
	for r.Next() {
		n++
	}
	return n, r.Err()
}

// probeExec retries the catalog refresh refusal a development cluster can
// return right after DDL reloads its nodes.
func probeExec(t *testing.T, ctx context.Context, conn *pgx.Conn, sql string) {
	t.Helper()
	for attempt := 0; ; attempt++ {
		_, err := conn.Exec(ctx, sql)
		var pgErr *pgconn.PgError
		if err == nil {
			return
		}
		if attempt < 20 && errors.As(err, &pgErr) && pgErr.Code == "53100" {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		t.Fatalf("%.80s: %v", sql, err)
	}
}
