package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

func TestExecSimpleInsertTemplateCacheParityAndInvalidation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "items.vdb")
	rawConn, err := (Driver{}).Open(dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	c := rawConn.(*conn)
	defer func() {
		if err := c.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	}()

	execMust := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q, nil); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	execMust(`CREATE TABLE items (
		id INT PRIMARY KEY,
		grp INT NOT NULL,
		val INT NOT NULL,
		body TEXT NOT NULL,
		tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
	)`)
	execMust(`CREATE INDEX items_grp_idx ON items (grp)`)
	execMust(`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`)

	// First insert misses and caches the template (a single table-init
	// layoutEpoch bump may occur on the first write); subsequent steady-state
	// inserts must all hit.
	for i := 1; i <= 10; i++ {
		q := fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'consensus raft node %d')`, i, i%2, i*10, i)
		res, err := c.ExecContext(ctx, q, nil)
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			t.Fatalf("insert %d rows affected = %d, err = %v", i, n, err)
		}
	}
	baseMisses := c.simpleInserts.misses
	baseHits := c.simpleInserts.hits
	if baseMisses == 0 || baseMisses > 2 || baseHits < 8 || baseHits+baseMisses != 10 {
		t.Fatalf("cache stats = (hits=%d, misses=%d), want hits>=8 misses in [1,2]", baseHits, baseMisses)
	}

	// Duplicate PK must still fail cleanly on a cache hit.
	if _, err := c.ExecContext(ctx, `INSERT INTO items (id, grp, val, body) VALUES (1, 0, 99, 'duplicate key')`, nil); err == nil {
		t.Fatal("expected duplicate primary key error")
	} else if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey, got %v", err)
	}
	if c.simpleInserts.hits != baseHits+1 {
		t.Fatalf("expected cache hit on duplicate pk insert, hits=%d, want %d", c.simpleInserts.hits, baseHits+1)
	}

	// Verify secondary index and generated tsvector queries reflect cached inserts.
	queryInt := func(q string) int64 {
		t.Helper()
		ps, err := c.PrepareContext(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer ps.Close()
		rows, err := ps.(*stmt).QueryContext(ctx, nil)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer rows.Close()
		var dst [1]sqldriver.Value
		if err := rows.Next(dst[:]); err != nil {
			t.Fatalf("next %q: %v", q, err)
		}
		switch v := dst[0].(type) {
		case int64:
			return v
		case int:
			return int64(v)
		default:
			t.Fatalf("unexpected value type %T (%v) for %q", dst[0], dst[0], q)
			return 0
		}
	}
	if got := queryInt(`SELECT COUNT(*) FROM items WHERE grp = 1`); got != 5 {
		t.Fatalf("grp=1 count = %d, want 5", got)
	}
	if got := queryInt(`SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus')`); got != 10 {
		t.Fatalf("tsv count = %d, want 10", got)
	}

	// DDL bumps layoutEpoch and must invalidate the cached template in place.
	execMust(`CREATE INDEX items_val_idx ON items (val)`)
	if _, err := c.ExecContext(ctx, `INSERT INTO items (id, grp, val, body) VALUES (11, 0, 110, 'after ddl')`, nil); err != nil {
		t.Fatalf("insert after ddl: %v", err)
	}
	if c.simpleInserts.misses != baseMisses+1 {
		t.Fatalf("expected cache invalidation after DDL, misses=%d, want %d", c.simpleInserts.misses, baseMisses+1)
	}
	if got := queryInt(`SELECT COUNT(*) FROM items WHERE val = 110`); got != 1 {
		t.Fatalf("val=110 count = %d, want 1", got)
	}

	// Release clears all cached statements cleanly.
	c.simpleInserts.release()
	for i := range c.simpleInserts.entries {
		if c.simpleInserts.entries[i].stmt != nil {
			t.Fatalf("entry %d not released", i)
		}
	}
}

func TestParseSimpleInsertLiteralAndZeroAllocs(t *testing.T) {
	var spec simpleInsertSpec
	const q = `INSERT INTO items (id, grp, val, body) VALUES (10001, 42, -7, 'distributed consensus raft')`
	if !parseSimpleInsertLiteral(q, &spec) {
		t.Fatalf("expected parse success for %q", q)
	}
	if spec.table != "items" || spec.nCols != 4 {
		t.Fatalf("unexpected header: table=%q nCols=%d", spec.table, spec.nCols)
	}
	if spec.cols[0] != "id" || spec.cols[1] != "grp" || spec.cols[2] != "val" || spec.cols[3] != "body" {
		t.Fatalf("unexpected cols: %v", spec.cols[:spec.nCols])
	}
	if spec.values[0].kind != simpleInsertLitInt || spec.values[0].i64 != 10001 ||
		spec.values[1].kind != simpleInsertLitInt || spec.values[1].i64 != 42 ||
		spec.values[2].kind != simpleInsertLitInt || spec.values[2].i64 != -7 ||
		spec.values[3].kind != simpleInsertLitText || spec.values[3].text != "distributed consensus raft" {
		t.Fatalf("unexpected values: %+v", spec.values[:spec.nCols])
	}

	// Trailing whitespace + semicolon accepted.
	if !parseSimpleInsertLiteral("  insert into t (a) values (1) ;  ", &spec) {
		t.Fatal("expected lowercase with semicolon to parse")
	}

	// Reject anything outside the narrow literal contract.
	for _, reject := range []string{
		`INSERT INTO s.t (a) VALUES (1)`,
		`INSERT INTO t (a) VALUES ($1)`,
		`INSERT INTO t (a) VALUES (NULL)`,
		`INSERT INTO t (a) VALUES (1), (2)`,
		`INSERT INTO t (a) VALUES (1) RETURNING a`,
		`INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING`,
		`INSERT INTO t (a) VALUES ('it''s')`,
		`INSERT INTO t (a) VALUES ('bad\esc')`,
		`INSERT INTO t (a) VALUES (1.5)`,
		`INSERT INTO t (a) VALUES (1e3)`,
		`INSERT INTO t (a, b) VALUES (1)`,
		`INSERT INTO t (a) VALUES (1, 2)`,
		`UPDATE t SET a = 1`,
	} {
		if parseSimpleInsertLiteral(reject, &spec) {
			t.Errorf("expected reject for %q", reject)
		}
	}

	allocs := testing.AllocsPerRun(200, func() {
		if !parseSimpleInsertLiteral(q, &spec) {
			t.Fatal("parse failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("parseSimpleInsertLiteral allocated %.2f allocs/run, want 0", allocs)
	}
}
