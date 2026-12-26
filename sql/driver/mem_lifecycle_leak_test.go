package driver

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
)

// ownProcess runs the test again in a process of its own, where no other test
// maps or frees memory. It reports whether this is that process.
func ownProcess(t *testing.T) bool {
	t.Helper()
	const env = "VIBEDB_TEST_OWN_PROCESS"
	if os.Getenv(env) == t.Name() {
		return true
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), env+"="+t.Name())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return false
}

func TestMemLifecycleSQLFullCycle(t *testing.T) {
	if !ownProcess(t) {
		return
	}
	if err := storeio.DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = storeio.DrainPooledArenas() }()

	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "sql-memlife.db")

	db, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewSession: %v", err)
	}

	if _, err := sess.Exec(ctx, `CREATE TABLE items (id INT PRIMARY KEY, name TEXT, score INT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := range 25 {
		if _, err := sess.Exec(ctx, `INSERT INTO items (id, name, score) VALUES (?, ?, ?)`, i, "item", i*10); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	if _, err := sess.Exec(ctx, `UPDATE items SET score = score + 5 WHERE id < 10`); err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	// Error path: duplicate primary key must fail cleanly without leaking.
	if _, err := sess.Exec(ctx, `INSERT INTO items (id, name, score) VALUES (0, 'dup', 999)`); err == nil {
		t.Fatal("duplicate PK INSERT succeeded unexpectedly")
	}

	rows, err := sess.Query(ctx, `SELECT id, score FROM items ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	count := 0
	for rows.Next() {
		count++
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close: %v", err)
	}
	if count != 25 {
		t.Fatalf("SELECT count = %d, want 25", count)
	}

	if err := sess.Close(); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen, query, delete (expire), drop (CloseDiscard path), and close.
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		_ = db2.Close()
		t.Fatalf("Reopen NewSession: %v", err)
	}
	rows2, err := sess2.Query(ctx, `SELECT COUNT(*) FROM items`)
	if err != nil {
		t.Fatalf("reopened SELECT: %v", err)
	}
	if !rows2.Next() {
		_ = rows2.Close()
		t.Fatal("expected COUNT(*) row")
	}
	_ = rows2.Close()
	if _, err := sess2.Exec(ctx, `DELETE FROM items WHERE id < 10`); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if _, err := sess2.Exec(ctx, `DROP TABLE items`); err != nil {
		t.Fatalf("DROP TABLE: %v", err)
	}
	if err := sess2.Close(); err != nil {
		t.Fatalf("sess2.Close: %v", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("db2.Close: %v", err)
	}

	if err := storeio.DrainPooledArenas(); err != nil {
		t.Fatalf("final DrainPooledArenas: %v", err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreMem, memlife.TagStoreIOArena, memlife.TagSpill, memlife.TagScratchLease)
	if got := storemem.MappedBytes(); got != 0 {
		t.Fatalf("storemem.MappedBytes() = %d, want 0", got)
	}
	if got := storeio.ArenaMappedBytes(); got != 0 {
		t.Fatalf("storeio.ArenaMappedBytes() = %d, want 0", got)
	}
}
