package pgclient_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestClusterStreamedReads reads results larger than the socket buffers from a
// live cluster: to the end, with a cancel, with an error after some rows, and
// with a client that pauses or leaves. It runs when VIBEDB_TEST_CLUSTER_PGX=1.
func TestClusterStreamedReads(t *testing.T) {
	if os.Getenv("VIBEDB_TEST_CLUSTER_PGX") != "1" {
		t.Skip("set VIBEDB_TEST_CLUSTER_PGX=1 to start a development cluster and stream from it")
	}
	dsn, _ := startDevCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	connect := func() *pgx.Conn {
		t.Helper()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close(context.Background()) })
		return conn
	}
	conn, other := connect(), connect()

	const n, batch = 4100, 100
	mustExec(t, ctx, conn, `CREATE TABLE streamed (id TEXT PRIMARY KEY, n INTEGER NOT NULL, pad TEXT NOT NULL)`)
	pad := strings.Repeat("x", 2048)
	for from := 0; from < n; from += batch {
		var sql strings.Builder
		sql.WriteString("INSERT INTO streamed (id, n, pad) VALUES ")
		for i := from; i < from+batch; i++ {
			if i > from {
				sql.WriteByte(',')
			}
			fmt.Fprintf(&sql, "('k%05d',%d,'%s')", i, i, pad)
		}
		mustExec(t, ctx, conn, sql.String())
	}

	// Each column list starts with an integer whose sum is n*(n-1)/2.
	const sum = int64(n) * (n - 1) / 2
	statements := []struct {
		name string
		sql  string
	}{
		{"scan", `SELECT n, pad FROM streamed`},
		{"order", `SELECT n, pad FROM streamed ORDER BY n DESC`},
		{"window", `SELECT n, ROW_NUMBER() OVER (), pad FROM streamed`},
		{"join", `SELECT a.n, b.pad FROM streamed a JOIN streamed b ON a.id = b.id`},
	}
	// read returns the rows and the sum of the first column. between runs
	// once, after ten rows.
	read := func(conn *pgx.Conn, sql string, between func()) (count int, total int64, err error) {
		rows, err := conn.Query(ctx, sql)
		if err != nil {
			return 0, 0, err
		}
		defer rows.Close()
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				return count, total, err
			}
			var v int64
			if _, err := fmt.Sscan(fmt.Sprint(values[0]), &v); err != nil {
				return count, total, err
			}
			total += v
			if count++; count == 10 && between != nil {
				between()
			}
		}
		return count, total, rows.Err()
	}
	complete := func(t *testing.T, conn *pgx.Conn, sql string, between func()) {
		t.Helper()
		if count, total, err := read(conn, sql, between); err != nil || count != n || total != sum {
			t.Fatalf("read %d rows with sum %d, %v; want %d with %d", count, total, err, n, sum)
		}
	}
	for _, st := range statements {
		name, sql := st.name, st.sql
		t.Run(name, func(t *testing.T) {
			complete(t, conn, sql, nil)

			count, _, err := read(conn, sql, func() {
				if err := conn.PgConn().CancelRequest(ctx); err != nil {
					t.Error(err)
				}
			})
			if count >= n {
				t.Errorf("the cancelled read returned all %d rows", count)
			}
			expectCode(t, "cancelled "+name, "57014", err)
			complete(t, conn, sql, nil)

			// A paused reader keeps its snapshot and blocks nobody.
			complete(t, conn, sql, func() {
				mustExec(t, ctx, other, `UPDATE streamed SET n = n + 1000000 WHERE id = 'k04000'`)
				time.Sleep(2 * time.Second)
				mustExec(t, ctx, other, `UPDATE streamed SET n = n - 1000000 WHERE id = 'k04000'`)
			})

			// A reader that leaves must not hold anything back.
			gone := connect()
			rows, err := gone.Query(ctx, sql)
			if err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				t.Fatal(rows.Err())
			}
			if err := gone.PgConn().Conn().Close(); err != nil {
				t.Fatal(err)
			}
			mustExec(t, ctx, other, `UPDATE streamed SET n = n WHERE id = 'k00001'`)
			complete(t, conn, sql, nil)
		})
	}
	t.Run("error", func(t *testing.T) {
		count, _, err := read(conn, `SELECT 1 / (n - 4000), pad FROM streamed`, nil)
		if count >= n {
			t.Errorf("the failed read returned all %d rows", count)
		}
		expectCode(t, "division by zero", "22012", err)
		complete(t, conn, statements[0].sql, nil)
	})
	mustExec(t, ctx, conn, `DROP TABLE streamed`)
}
