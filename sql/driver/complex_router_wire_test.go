package driver

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"testing"

	"github.com/thesyncim/vibedb/query"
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

func BenchmarkComplexRouter(b *testing.B) {
	dsn := b.TempDir() + "/complex_bench.db"
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		b.Fatal(err)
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
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			b.Fatalf("exec %q: %v", q, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	for i := range 200 {
		id := fmt.Sprintf("item-with-long-prefix-for-heap-escape-%04d", i)
		if _, err := tx.Exec(`INSERT INTO items VALUES (1, ?, '{"tier":"gold","region":"eu"}', false, false, false, NULL, ?, 100)`, id, 1000+i); err != nil {
			b.Fatal(err)
		}
		if _, err := tx.Exec(`INSERT INTO links VALUES (1, ?, 'owner-with-long-tenant-identifier-0001', NULL)`, id); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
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
		    WHERE l.tenant_id = i.tenant_id AND l.item_id = i.item_id AND l.owner_id = 'owner-with-long-tenant-identifier-0001' AND l.deleted_at IS NULL
		  )
		ORDER BY GREATEST(i.last_event_at, i.created_at) DESC NULLS LAST, i.item_id ASC
		LIMIT 10`

	ctx := context.Background()
	rawConn, err := db.Conn(ctx)
	if err != nil {
		b.Fatal(err)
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
		// Prime once so s.complexPlan and cache are populated.
		r, ok, err := s.tryExecComplexRouterQuery(ctx, nil)
		if err != nil || !ok {
			return fmt.Errorf("expected complex router hit: ok=%v err=%v", ok, err)
		}
		_ = r.Close()
		cache := dc.db.complexCache()
		idx := cache.snap.Load()
		plan := s.complexPlan
		dest := make([]sqldriver.Value, 1)

		b.Run("ExecWarm", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rr := cache.execOnIndex(idx, plan, nil)
				for rr.Next(dest) != io.EOF {
				}
				_ = rr.Close()
			}
		})

		pt := dc.db.tables.get(plan.parentTable)
		mt := dc.db.tables.get(plan.memberTable)
		pSnap, err := pt.collection.Snapshot()
		if err != nil {
			return err
		}
		defer pSnap.Close()
		mSnap, err := mt.collection.Snapshot()
		if err != nil {
			return err
		}
		defer mSnap.Close()
		b.Run("BuildIndex", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := plan.buildSnapIndex(pt.meta, mt.meta, nil, idx.parentTok, idx.memberTok, complexTableToken{}, pSnap, mSnap, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}

func TestComplexRouterParameterizedParityAndZeroAllocs(t *testing.T) {
	db, err := sql.Open("vibedb", t.TempDir()+"/complex_param.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	stmts := []string{
		`CREATE TABLE accounts (
			tenant_id integer NOT NULL,
			account_id text NOT NULL,
			name text NOT NULL,
			name_tsv tsvector NOT NULL,
			PRIMARY KEY (tenant_id, account_id)
		)`,
		`CREATE TABLE entities (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			title text NOT NULL,
			title_tsv tsvector NOT NULL,
			attrs jsonb NOT NULL,
			disabled boolean NOT NULL DEFAULT false,
			hidden boolean NOT NULL DEFAULT false,
			is_public boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			last_event_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, entity_id)
		)`,
		`CREATE TABLE memberships (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, entity_id, account_id)
		)`,
		`INSERT INTO accounts VALUES
			(1, 'acct-1', 'person one', to_tsvector('simple', 'person one')),
			(1, 'acct-2', 'rareacct01', to_tsvector('simple', 'rareacct01')),
			(1, 'acct-3', 'bot three', to_tsvector('simple', 'bot three'))`,
		`INSERT INTO entities VALUES
			(1, 'ent-1', 'alpha topic', to_tsvector('simple', 'alpha topic'), '{"tier":"gold"}', false, false, false, NULL, 900, 100),
			(1, 'ent-2', 'rareterm01', to_tsvector('simple', 'rareterm01'), '{"tier":"gold"}', false, false, false, NULL, 800, 100),
			(1, 'ent-3', 'other item', to_tsvector('simple', 'other item'), '{"tier":"gold"}', false, false, true,  NULL, 700, 100),
			(1, 'ent-4', 'gamma item', to_tsvector('simple', 'gamma item'), '{"tier":"gold"}', false, false, false, NULL, 600, 100),
			(1, 'ent-5', 'alpha dead', to_tsvector('simple', 'alpha dead'), '{"tier":"gold"}', false, false, false, 55,   999, 100)`,
		`INSERT INTO memberships VALUES
			(1, 'ent-1', 'acct-1', NULL),
			(1, 'ent-3', 'acct-2', NULL),
			(1, 'ent-4', 'acct-1', NULL),
			(1, 'ent-4', 'acct-3', NULL),
			(1, 'ent-5', 'acct-1', NULL)`,
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	p1SQL := `SELECT e.entity_id
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.deleted_at IS NULL
		  AND (
		    e.title_tsv @@ to_tsquery(?, ?)
		    OR EXISTS (
		      SELECT 1
		      FROM memberships m
		      JOIN accounts a
		        ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
		      WHERE m.tenant_id = e.tenant_id
		        AND m.entity_id = e.entity_id
		        AND m.deleted_at IS NULL
		        AND a.name_tsv @@ to_tsquery(?, ?)
		    )
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT ?`

	p2SQL := `SELECT e.entity_id
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.deleted_at IS NULL
		  AND e.disabled IS NOT true
		  AND e.hidden IS NOT true
		  AND e.attrs @> '{"tier":"gold"}'::jsonb
		  AND EXISTS (
		    SELECT 1 FROM memberships m
		    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = ? AND m.deleted_at IS NULL
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT ?`

	p3SQL := `WITH filtered AS MATERIALIZED (
		SELECT e.entity_id, GREATEST(e.last_event_at, e.created_at) AS ord
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.deleted_at IS NULL
		  AND EXISTS (
		    SELECT 1 FROM memberships m
		    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = ? AND m.deleted_at IS NULL
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT ?
	)
	SELECT f.entity_id, lat.account_id
	FROM filtered f
	JOIN LATERAL (
		SELECT m.account_id FROM memberships m
		WHERE m.tenant_id = 1 AND m.entity_id = f.entity_id AND m.deleted_at IS NULL
		ORDER BY m.account_id ASC LIMIT 1
	) lat ON true
	ORDER BY f.ord DESC NULLS LAST, f.entity_id ASC`

	p4SQL := `SELECT e.entity_id
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.deleted_at IS NULL
		  AND EXISTS (
		    SELECT 1 FROM memberships m
		    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = ? AND m.deleted_at IS NULL
		  )
		  AND EXISTS (
		    SELECT 1 FROM memberships m
		    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = ? AND m.deleted_at IS NULL
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT ?`

	p5SQL := `SELECT e.entity_id
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.deleted_at IS NULL
		  AND (
		    e.is_public = true
		    OR EXISTS (
		      SELECT 1 FROM memberships m
		      WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = ? AND m.deleted_at IS NULL
		    )
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT ?`

	ctx := context.Background()
	rawConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	if err := rawConn.Raw(func(driverConn any) error {
		dc := driverConn.(*conn)
		check := func(name, q string, args []any, want []string, wantHit bool, zeroAlloc bool) {
			t.Helper()
			ps, err := dc.PrepareContext(ctx, q)
			if err != nil {
				t.Fatalf("%s prepare: %v", name, err)
			}
			defer ps.Close()
			s := ps.(*stmt)
			r, ok, err := s.tryExecComplexRouterQuery(ctx, args)
			if err != nil {
				t.Fatalf("%s exec: %v", name, err)
			}
			if ok != wantHit {
				t.Fatalf("%s handled=%v want %v", name, ok, wantHit)
			}
			if !wantHit {
				return
			}
			dest := make([]sqldriver.Value, len(r.Columns()))
			var got []string
			for r.Next(dest) != io.EOF {
				got = append(got, dest[0].(string))
			}
			_ = r.Close()
			if len(got) != len(want) {
				t.Fatalf("%s got %v want %v", name, got, want)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("%s got %v want %v", name, got, want)
				}
			}
			if zeroAlloc {
				allocs := testing.AllocsPerRun(50, func() {
					rr, ok2, err2 := s.tryExecComplexRouterQuery(ctx, args)
					if err2 != nil || !ok2 {
						t.Fatalf("%s warm hit failed: ok=%v err=%v", name, ok2, err2)
					}
					for rr.Next(dest) != io.EOF {
					}
					_ = rr.Close()
				})
				if allocs != 0 {
					t.Fatalf("%s expected 0 allocs warm, got %.2f", name, allocs)
				}
			}
		}

		// Warm p1 with both rare and common params, including pointer-backed args from pgwire.
		cfg := "simple"
		t1 := "alpha"
		t2 := "person"
		tenant := int64(1)
		lim := int64(30)
		check("p1_rare", p1SQL, []any{1, "simple", "rareterm01", "simple", "rareacct01", 30}, []string{"ent-2", "ent-3"}, true, true)
		check("p1_common", p1SQL, []any{&tenant, &cfg, &t1, &cfg, &t2, &lim}, []string{"ent-1", "ent-4"}, true, true)
		p1Shaped7SQL := `SELECT e.entity_id
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.deleted_at IS NULL
		  AND (
		    e.title_tsv @@ to_tsquery(?, ?)
		    OR EXISTS (
		      SELECT ?
		      FROM memberships m
		      JOIN accounts a
		        ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
		      WHERE m.tenant_id = e.tenant_id
		        AND m.entity_id = e.entity_id
		        AND m.deleted_at IS NULL
		        AND a.name_tsv @@ to_tsquery(?, ?)
		    )
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT ?`
		check("p1_shaped_7param", p1Shaped7SQL, []any{1, "simple", "alpha", 1, "simple", "person", 30}, []string{"ent-1", "ent-4"}, true, true)
		numTenant := query.Number("1")
		numLim := query.Number("30")
		check("p1_shaped_7param_qnum_ptr", p1Shaped7SQL, []any{&numTenant, &cfg, &t1, &numTenant, &cfg, &t2, &numLim}, []string{"ent-1", "ent-4"}, true, true)
		check("p1_shaped_7param_qnum_val", p1Shaped7SQL, []any{query.Number("1"), "simple", "alpha", query.Number("1"), "simple", "person", query.Number("30")}, []string{"ent-1", "ent-4"}, true, true)
		check("p1_qnum_frac_fallback", p1Shaped7SQL, []any{query.Number("1.5"), "simple", "alpha", query.Number("1"), "simple", "person", query.Number("30")}, nil, false, false)
		check("p1_qnum_neg_lim_fallback", p1Shaped7SQL, []any{query.Number("1"), "simple", "alpha", query.Number("1"), "simple", "person", query.Number("-1")}, nil, false, false)
		check("p1_compound_fallback", p1SQL, []any{1, "simple", "alpha & beta", "simple", "person", 30}, nil, false, false)
		check("p1_non_simple_fallback", p1SQL, []any{1, "english", "alpha", "simple", "person", 30}, nil, false, false)
		check("p1_null_fallback", p1SQL, []any{1, "simple", nil, "simple", "person", 30}, nil, false, false)
		check("p2_param", p2SQL, []any{1, "acct-1", 10}, []string{"ent-1", "ent-4"}, true, true)
		ps, err := dc.PrepareContext(ctx, p2SQL)
		if err != nil {
			return err
		}
		defer ps.Close()
		args := []sqldriver.NamedValue{
			{Ordinal: 1, Value: int64(1)}, {Ordinal: 2, Value: "acct-1"}, {Ordinal: 3, Value: int64(10)},
		}
		rows, err := ps.(*stmt).QueryContext(ctx, args)
		if err != nil {
			return err
		}
		if _, ok := rows.(*complexRouterRows); !ok {
			_ = rows.Close()
			t.Fatalf("unexpected result type %T", rows)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for i, arg := range dc.args {
			if arg != nil {
				t.Fatalf("retained argument %d after query", i)
			}
		}
		if idle := dc.complexRowSlot; idle == nil || idle.idx != nil || idle.headers != nil || !idle.closed {
			t.Fatal("idle router slot retained plan or snapshot")
		}
		if dc.db.complexCache().rowSlot.Load() != nil {
			t.Fatal("complex router rows must not be pooled database-wide")
		}
		check("p3_param", p3SQL, []any{1, "acct-1", 10}, []string{"ent-1", "ent-4"}, true, true)
		p3LatParamSQL := `WITH filtered AS MATERIALIZED (
		SELECT e.entity_id, GREATEST(e.last_event_at, e.created_at) AS ord
		FROM entities e
		WHERE e.tenant_id = ?
		  AND e.deleted_at IS NULL
		  AND EXISTS (
		    SELECT 1 FROM memberships m
		    WHERE m.tenant_id = e.tenant_id AND m.entity_id = e.entity_id AND m.account_id = ? AND m.deleted_at IS NULL
		  )
		ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
		LIMIT ?
	)
	SELECT f.entity_id, lat.account_id
	FROM filtered f
	JOIN LATERAL (
		SELECT m.account_id FROM memberships m
		WHERE m.tenant_id = 1 AND m.entity_id = f.entity_id AND m.deleted_at IS NULL
		ORDER BY m.account_id ASC LIMIT ?
	) lat ON true
	ORDER BY f.ord DESC NULLS LAST, f.entity_id ASC`
		check("p3_lat_param_hit", p3LatParamSQL, []any{1, "acct-1", 10, 1}, []string{"ent-1", "ent-4"}, true, true)
		check("p3_lat_param_fallback", p3LatParamSQL, []any{1, "acct-1", 10, 2}, nil, false, false)
		check("p4_param", p4SQL, []any{1, "acct-1", "acct-3", 10}, []string{"ent-4"}, true, true)
		check("p5_param", p5SQL, []any{1, "acct-1", 10}, []string{"ent-1", "ent-3", "ent-4"}, true, true)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
