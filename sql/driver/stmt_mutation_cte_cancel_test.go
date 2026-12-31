package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestMutationCTECancelContext(t *testing.T) {
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "mut_cte_cancel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INT PRIMARY KEY, val INT)`); err != nil {
		t.Fatal(err)
	}

	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cn.Close()

	if err := cn.Raw(func(dc any) error {
		c := dc.(*conn)
		ps, err := c.PrepareContext(ctx, `WITH ins AS (INSERT INTO items (id, val) VALUES (1, 10) RETURNING id) SELECT id FROM ins`)
		if err != nil {
			return err
		}
		defer ps.Close()
		st := ps.(*stmt)
		if !st.mutationCTE {
			t.Fatal("expected mutationCTE statement")
		}

		// Already-canceled context must fail immediately via beginContextCancellation.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if r, err := st.QueryContext(canceledCtx, nil); !errors.Is(err, context.Canceled) {
			if r != nil {
				_ = r.Close()
			}
			t.Fatalf("QueryContext(canceledCtx) = %v, want context.Canceled", err)
		}

		// Active cancellable context must succeed and release its cancel scope cleanly.
		liveCtx, liveCancel := context.WithCancel(ctx)
		defer liveCancel()
		r, err := st.QueryContext(liveCtx, nil)
		if err != nil {
			return err
		}
		if err := r.Close(); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("items count = %d, want 1", count)
	}
}
