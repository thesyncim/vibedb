package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
)

type refreshBatches struct {
	rows, most int
	disorder   bool
	fail       error
}

func (w *refreshBatches) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	if w.fail != nil && w.rows > 0 {
		return 0, w.fail
	}
	w.most = max(w.most, c.Len())
	for i := range c.Len() {
		key, _ := c.New(i)
		w.disorder = w.disorder || string(key) != string(appendMatViewRowKey(nil, uint64(w.rows)))
		w.rows++
	}
	return c.Len(), nil
}

func (*refreshBatches) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return tableaccess.ErrUnsupported
}

func openRefreshTest(t *testing.T, rows int) *stdsql.DB {
	t.Helper()
	db, err := OpenPool(filepath.Join(t.TempDir(), "refresh.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	refreshExec(t, db, "CREATE TABLE src (id INTEGER PRIMARY KEY, n INTEGER)")
	refreshExec(t, db, fmt.Sprintf("INSERT INTO src SELECT g, g FROM generate_series(1, %d) g", rows))
	return db
}

func refreshExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func refreshCount(t *testing.T, db *stdsql.DB, want int) {
	t.Helper()
	var n, sum int
	if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*), SUM(n) FROM mv").Scan(&n, &sum); err != nil {
		t.Fatal(err)
	}
	if n != want || sum != want*(want+1)/2 {
		t.Fatalf("mv holds %d rows with sum %d, want %d and %d", n, sum, want, want*(want+1)/2)
	}
}

// A materialized view is stored as its query runs: no batch exceeds the
// table's limit, and a plain scan is never held whole.
func TestMaterializedViewStreamsBatches(t *testing.T) {
	const rows = 5000
	db := openRefreshTest(t, rows)
	sc, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	err = sc.Raw(func(raw any) error {
		c := raw.(*conn)
		read, err := c.BeginTx(t.Context(), sqldriver.TxOptions{})
		if err != nil {
			return err
		}
		defer read.Rollback()
		for _, q := range []string{"SELECT n FROM src", "SELECT n FROM src ORDER BY n", "SELECT COUNT(*) FROM src GROUP BY n"} {
			src := &matViewRows{conn: c, query: q, outputs: []string{"n"}, maxRows: 100, maxBytes: 1 << 20}
			var sink refreshBatches
			n, err := new(dml.Write).Run(t.Context(), src, dml.Target{Writer: &sink})
			if err != nil {
				return err
			}
			if src.changes != nil || src.emit != nil {
				t.Fatal("materialized view retained a completed statement")
			}
			if n != rows || sink.rows != rows || sink.most > 100 || sink.disorder {
				t.Errorf("%s: %d rows, %+v", q, n, sink)
			}
			if cap(src.batch) > 64<<10 {
				t.Errorf("%s: the batch buffer grew to %d bytes", q, cap(src.batch))
			}
		}
		// The connection stays usable when a batch fails half way.
		src := &matViewRows{conn: c, query: "SELECT n FROM src", outputs: []string{"n"}, maxRows: 100, maxBytes: 1 << 20}
		if _, err := new(dml.Write).Run(t.Context(), src, dml.Target{Writer: &refreshBatches{fail: context.Canceled}}); err == nil {
			t.Error("a failed batch did not fail the statement")
		}
		if src.changes != nil || src.emit != nil {
			t.Fatal("materialized view retained a failed statement")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.Close(); err != nil {
		t.Fatal(err)
	}
	refreshExec(t, db, "CREATE MATERIALIZED VIEW mv AS SELECT n FROM src")
	refreshCount(t, db, rows)
}

// Refreshes that overlap each other and other writes all succeed, and the
// view ends with the rows of the last one.
func TestMaterializedViewConcurrentRefresh(t *testing.T) {
	db := openRefreshTest(t, 1000)
	refreshExec(t, db, "CREATE MATERIALIZED VIEW mv AS SELECT n FROM src")
	refreshExec(t, db, "CREATE UNIQUE INDEX mv_n ON mv (n)")
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			if _, err := db.ExecContext(t.Context(), "INSERT INTO src VALUES (?, ?)", 1001+i, 1001+i); err != nil {
				t.Error(err)
			}
			if _, err := db.ExecContext(t.Context(), "REFRESH MATERIALIZED VIEW mv"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	refreshCount(t, db, 1004)
}
