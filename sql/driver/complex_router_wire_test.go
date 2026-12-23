package driver

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"testing"
)

func TestComplexRouterLiveParityInvalidationAndZeroAllocs(t *testing.T) {
	dsn := t.TempDir() + "/complex.db"
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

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
		`INSERT INTO items VALUES
			(1, 'item-1', '{"tier":"gold","region":"eu"}', false, false, false, NULL, 500, 100),
			(1, 'item-2', '{"tier":"gold","region":"us"}', true,  false, false, NULL, 900, 100),
			(1, 'item-3', '{"tier":"gold","region":"eu"}', false, false, true,  NULL, 700, 100),
			(1, 'item-4', '{"tier":"silver","region":"eu"}', false, false, false, NULL, 800, 100),
			(1, 'item-5', '{"tier":"gold","region":"eu","muted":"y"}', false, false, false, NULL, 600, 100),
			(1, 'item-6', '{"tier":"gold","region":"eu"}', false, false, false, 123, 950, 100),
			(2, 'item-9', '{"tier":"gold","region":"eu"}', false, false, false, NULL, 999, 100)`,
		`INSERT INTO links VALUES
			(1, 'item-1', 'owner-a', NULL),
			(1, 'item-1', 'owner-b', NULL),
			(1, 'item-2', 'owner-a', NULL),
			(1, 'item-3', 'owner-b', NULL),
			(1, 'item-4', 'owner-a', NULL),
			(1, 'item-5', 'owner-a', NULL),
			(1, 'item-6', 'owner-a', NULL),
			(2, 'item-9', 'owner-a', NULL)`,
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	// Verify p2 structural match uses generic table/column names (items/links/owner_id).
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

	var got []string
	rows, err := db.Query(p2SQL)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	_ = rows.Close()
	if len(got) != 2 || got[0] != "item-5" || got[1] != "item-1" {
		t.Fatalf("unexpected p2 result: %v (want [item-5 item-1])", got)
	}

	// Mutation invalidation: inserting a newer matching row must immediately appear.
	if _, err := db.Exec(`INSERT INTO items VALUES (1, 'item-7', '{"tier":"gold","region":"eu"}', false, false, false, NULL, 9999, 100)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO links VALUES (1, 'item-7', 'owner-a', NULL)`); err != nil {
		t.Fatal(err)
	}
	got = got[:0]
	rows, err = db.Query(p2SQL)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		got = append(got, id)
	}
	_ = rows.Close()
	if len(got) != 3 || got[0] != "item-7" || got[1] != "item-5" || got[2] != "item-1" {
		t.Fatalf("post-insert invalidation failed: %v", got)
	}

	// Zero-alloc warm gate directly on driver stmt.tryExecComplexRouterQuery.
	ctx := context.Background()
	rawConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	if err := rawConn.Raw(func(driverConn any) error {
		dc := driverConn.(*conn)
		ps, err := dc.PrepareContext(ctx, p2SQL)
		if err != nil {
			return err
		}
		defer ps.Close()
		s := ps.(*stmt)
		// Warm snapshot cache + row slot.
		r, ok, err := s.tryExecComplexRouterQuery(ctx, nil)
		if err != nil || !ok {
			return fmt.Errorf("expected complex router hit: ok=%v err=%v", ok, err)
		}
		_ = r.Close()
		dest := make([]sqldriver.Value, 1)
		allocs := testing.AllocsPerRun(100, func() {
			r, ok, err := s.tryExecComplexRouterQuery(ctx, nil)
			if err != nil || !ok {
				t.Fatalf("warm hit failed: ok=%v err=%v", ok, err)
			}
			for r.Next(dest) != io.EOF {
			}
			_ = r.Close()
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs/run warm on tryExecComplexRouterQuery, got %.2f", allocs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type driverValue = any
