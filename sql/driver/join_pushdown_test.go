package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestJoinPrimaryKeyPushdownAvoidsFullTableMaterialization(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "pushdown.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	execStmt := func(sql string, args ...any) {
		t.Helper()
		p, err := sess.Prepare(ctx, sql)
		if err != nil {
			t.Fatalf("Prepare(%q): %v", sql, err)
		}
		defer p.Close()
		if _, err := p.Exec(ctx, args); err != nil {
			t.Fatalf("Exec(%q): %v", sql, err)
		}
	}

	execStmt(`CREATE TABLE users (id TEXT PRIMARY KEY, bio TEXT)`)
	execStmt(`CREATE TABLE orders (id TEXT PRIMARY KEY, user_id TEXT, total INTEGER)`)

	// Insert enough payload in users (~40 KB raw -> >640 KB at 16x expansion)
	// that full-table materialization would exceed the 64 KiB query budget.
	padding := strings.Repeat("x", 400)
	for i := 0; i < 100; i++ {
		execStmt(`INSERT INTO users (id, bio) VALUES (?, ?)`, fmt.Sprintf("u%03d", i), padding)
	}
	execStmt(`INSERT INTO orders (id, user_id, total) VALUES ('o1', 'u042', 99)`)

	if err := sess.SetMemoryLimit(driverMinimumQueryMemory); err != nil {
		t.Fatalf("SetMemoryLimit: %v", err)
	}

	// Point-filtered join on users.id = ? must succeed under the 64 KiB budget
	// because primary-key pushdown materializes only 1 user row.
	q, err := sess.Prepare(ctx, `SELECT u.id, o.total FROM users AS u JOIN orders AS o ON u.id = o.user_id WHERE u.id = ?`)
	if err != nil {
		t.Fatalf("Prepare join: %v", err)
	}
	defer q.Close()
	cur, err := q.Query(ctx, []any{"u042"})
	if err != nil {
		t.Fatalf("pushed-down join failed under tight memory budget: %v", err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("expected 1 joined row")
	}
	if cur.Cell(0).String() != `"u042"` || cur.Cell(1).String() != "99" {
		t.Fatalf("got row = (%s, %s), want (\"u042\", 99)", cur.Cell(0).String(), cur.Cell(1).String())
	}
	if cur.Next() {
		t.Fatal("expected only 1 joined row")
	}
}
