package driver

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"
)

func TestComplexRouterRBACAndLifecycle(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "complex_rbac.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	stmts := []string{
		`CREATE TABLE items (
			tenant_id integer NOT NULL,
			item_id text NOT NULL,
			attrs jsonb NOT NULL,
			disabled boolean NOT NULL DEFAULT false,
			hidden boolean NOT NULL DEFAULT false,
			is_public boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			last_event_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, item_id)
		)`,
		`CREATE TABLE links (
			tenant_id integer NOT NULL,
			item_id text NOT NULL,
			owner_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, item_id, owner_id)
		)`,
		`INSERT INTO items VALUES (1, 'item-1', '{"tier":"gold"}', false, false, false, NULL, 500, 100)`,
		`INSERT INTO links VALUES (1, 'item-1', 'owner-a', NULL)`,
		`CREATE ROLE limited`,
	}
	for _, q := range stmts {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	p2SQL := `SELECT i.item_id
		FROM items i
		WHERE i.tenant_id = 1
		  AND i.deleted_at IS NULL
		  AND i.disabled IS NOT true
		  AND i.hidden IS NOT true
		  AND i.attrs @> '{"tier":"gold"}'::jsonb
		  AND EXISTS (
		    SELECT 1 FROM links l
		    WHERE l.tenant_id = i.tenant_id AND l.item_id = i.item_id AND l.owner_id = 'owner-a' AND l.deleted_at IS NULL
		  )
		ORDER BY GREATEST(i.last_event_at, i.created_at) DESC NULLS LAST, i.item_id ASC
		LIMIT 10`

	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cn.Close()

	if _, err := cn.ExecContext(ctx, `SET ROLE limited`); err != nil {
		t.Fatal(err)
	}

	// Enforce RBAC, usable(ctx), and conn.open on the complex router fast path.
	if err := cn.Raw(func(dc any) error {
		c := dc.(*conn)
		ps, err := c.PrepareContext(ctx, p2SQL)
		if err != nil {
			return err
		}
		defer ps.Close()
		st := ps.(*stmt)

		if _, handled, err := st.tryExecComplexRouterQuery(ctx, nil); !handled || !errors.Is(err, ErrPermissionDenied) {
			t.Fatalf("RBAC denied query = (handled=%v, err=%v), want (true, ErrPermissionDenied)", handled, err)
		}
		// Ensure database-wide cache was not populated by an unauthorized caller.
		if c.db.complexCache().snap.Load() != nil {
			t.Fatal("unauthorized complex router query populated cache")
		}

		// Canceled context must fail before reading cache/tables.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		savedRole := c.activeRole
		c.activeRole = ""
		if _, handled, err := st.tryExecComplexRouterQuery(canceledCtx, nil); !handled || !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled query = (handled=%v, err=%v), want (true, context.Canceled)", handled, err)
		}

		// Open connection must refuse before routing.
		c.open = true
		_, handled, err := st.tryExecComplexRouterQuery(ctx, nil)
		c.open = false
		c.activeRole = savedRole
		if !handled || err == nil {
			t.Fatalf("open conn query = (handled=%v, err=%v), want (true, non-nil error)", handled, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Verify semi-join FTS fast path enforces RBAC, usable(ctx), and conn.open.
	sjDB := seedSemiJoinFTSFixture(t, filepath.Join(t.TempDir(), "sj_rbac"), 2, 2, 5, true, false)
	defer sjDB.Close()
	sess, err := sjDB.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	execSQLTest(t, sess, `CREATE ROLE sj_limited`)
	execSQLTest(t, sess, `SET ROLE sj_limited`)

	sjSQL := `SELECT i.item_id, i.body
		FROM items i
		WHERE i.scope_id = 1
		  AND i.deleted_at IS NULL
		  AND i.body_tsv @@ to_tsquery('english', 'alpha')
		  AND EXISTS (
		    SELECT 1 FROM links l
		    WHERE l.scope_id = i.scope_id AND l.group_id = i.group_id AND l.member_id = 'm0' AND l.deleted_at IS NULL
		  )
		ORDER BY i.created_at DESC NULLS LAST, i.item_id ASC
		LIMIT 5`
	rawStmt, err := sess.conn.PrepareContext(ctx, sjSQL)
	if err != nil {
		t.Fatalf("prepare sjSQL: %v", err)
	}
	defer rawStmt.Close()
	st := rawStmt.(*stmt)
	if _, handled, err := st.tryExecComplexRouterQuery(ctx, nil); !handled || !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("semi-join FTS RBAC query = (handled=%v, err=%v), want (true, ErrPermissionDenied)", handled, err)
	}
	if st.complexPlan == nil || st.complexPlan.kind != complexKindSemiJoinFTSTopK {
		t.Fatalf("expected semi-join FTS plan, got %+v", st.complexPlan)
	}
}

func TestComplexRouterRowsNextAfterCloseAndConcurrentConns(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "complex_race.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE items (
			tenant_id integer NOT NULL,
			item_id text NOT NULL,
			attrs jsonb NOT NULL,
			disabled boolean NOT NULL DEFAULT false,
			hidden boolean NOT NULL DEFAULT false,
			is_public boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			last_event_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, item_id)
		)`,
		`CREATE TABLE links (
			tenant_id integer NOT NULL,
			item_id text NOT NULL,
			owner_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, item_id, owner_id)
		)`,
		`INSERT INTO items VALUES
			(1, 'item-1', '{"tier":"gold"}', false, false, false, NULL, 500, 100),
			(1, 'item-2', '{"tier":"gold"}', false, false, false, NULL, 400, 100)`,
		`INSERT INTO links VALUES
			(1, 'item-1', 'owner-a', NULL),
			(1, 'item-2', 'owner-a', NULL)`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	p2SQL := `SELECT i.item_id
		FROM items i
		WHERE i.tenant_id = 1
		  AND i.deleted_at IS NULL
		  AND i.disabled IS NOT true
		  AND i.hidden IS NOT true
		  AND i.attrs @> '{"tier":"gold"}'::jsonb
		  AND EXISTS (
		    SELECT 1 FROM links l
		    WHERE l.tenant_id = i.tenant_id AND l.item_id = i.item_id AND l.owner_id = 'owner-a' AND l.deleted_at IS NULL
		  )
		ORDER BY GREATEST(i.last_event_at, i.created_at) DESC NULLS LAST, i.item_id ASC
		LIMIT 10`

	// Next after Close must return io.EOF.
	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cn.Raw(func(dc any) error {
		c := dc.(*conn)
		ps, err := c.PrepareContext(ctx, p2SQL)
		if err != nil {
			return err
		}
		defer ps.Close()
		rs, err := ps.(*stmt).QueryContext(ctx, nil)
		if err != nil {
			return err
		}
		cr, ok := rs.(*complexRouterRows)
		if !ok {
			_ = rs.Close()
			t.Fatalf("unexpected row type %T", rs)
		}
		if err := cr.Close(); err != nil {
			return err
		}
		var dest [1]sqldriver.Value
		if err := cr.Next(dest[:]); err != io.EOF {
			t.Fatalf("Next after Close = %v, want io.EOF", err)
		}
		// sjRes variant must also return io.EOF after Close.
		sjRows := &complexRouterRows{
			closed: true,
			sjRes: &semiJoinFTSResult{
				numRows: 1,
				numCols: 1,
				vals:    []sqldriver.Value{"item-1"},
			},
		}
		if err := sjRows.Next(dest[:]); err != io.EOF {
			t.Fatalf("sjRes Next after Close = %v, want io.EOF", err)
		}
		if c.db.complexCache().rowSlot.Load() != nil {
			t.Fatal("complexDBCache.rowSlot must stay unused")
		}
		return nil
	}); err != nil {
		_ = cn.Close()
		t.Fatal(err)
	}
	_ = cn.Close()

	// Concurrent queries on distinct connections must never share or race on rowSlot.
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := db.Conn(ctx)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			for range 25 {
				rows, err := c.QueryContext(ctx, p2SQL)
				if err != nil {
					errs <- err
					return
				}
				n := 0
				for rows.Next() {
					var id string
					if err := rows.Scan(&id); err != nil {
						_ = rows.Close()
						errs <- err
						return
					}
					n++
				}
				if err := rows.Close(); err != nil {
					errs <- err
					return
				}
				if n != 2 {
					errs <- errors.New("unexpected row count")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
