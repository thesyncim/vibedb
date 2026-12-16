package driver

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestMemorySequence(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	exec := func(q string, want error) {
		t.Helper()
		if _, err := db.Exec(q); !errors.Is(err, want) {
			t.Fatalf("%s: %v, want %v", q, err, want)
		}
	}
	value := func(q string, want int64) {
		t.Helper()
		if got := queryInt64(t, db, "SELECT "+q); got != want {
			t.Fatalf("%s: %d want %d", q, got, want)
		}
	}
	bad := func(q string, want error) {
		t.Helper()
		var v int64
		if err := db.QueryRow("SELECT " + q).Scan(&v); !errors.Is(err, want) {
			t.Fatalf("%s: %d, %v want %v", q, v, err, want)
		}
	}
	exec("CREATE SEQUENCE s AS SMALLINT START 3 INCREMENT BY 2 MAXVALUE 7 CYCLE", nil)
	exec("CREATE SEQUENCE IF NOT EXISTS s", nil)
	exec("CREATE SEQUENCE s", ErrSequenceExists)
	exec("CREATE TABLE s (id INTEGER)", ErrTableExists)
	exec("CREATE SEQUENCE bad INCREMENT 0", ErrInvalidSequenceDefinition)
	bad("currval('s')", ErrSequenceStateNotInitialized)
	bad("lastval()", ErrSequenceStateNotInitialized)
	value("nextval('public.s')", 3)
	value("currval('s')", 3)
	value("lastval()", 3)
	value("setval('s',7,false)", 7)
	value("currval('s')", 3)
	value("nextval('s')", 7)
	value("nextval('s')", 1)
	bad("setval('s',8)", ErrSequenceValueOutOfRange)
	exec("ALTER SEQUENCE s RESTART WITH 6 NO CYCLE", nil)
	value("currval('s')", 1)
	value("nextval('s')", 6)
	bad("nextval('s')", ErrSequenceExhausted)
	exec("ALTER SEQUENCE s RESTART", nil)
	exec("ALTER SEQUENCE s RESTART WITH 8", ErrInvalidSequenceDefinition)
	value("nextval('s')", 3)
	exec("DROP SEQUENCE s", nil)
	bad("nextval('s')", ErrSequenceNotFound)
	bad("lastval()", ErrSequenceStateNotInitialized)
	exec("DROP SEQUENCE s", ErrSequenceNotFound)
	exec("DROP SEQUENCE IF EXISTS s", nil)
	exec("ALTER SEQUENCE IF EXISTS s RESTART", nil)
	exec("CREATE SEQUENCE s", nil)
	bad("currval('s')", ErrSequenceStateNotInitialized)
	value("setval('s',10)", 10)
	value("currval('s')", 10)
	bad("lastval()", ErrSequenceStateNotInitialized)
	value("nextval('s')", 11)
	db.SetMaxIdleConns(0)
	bad("currval('s')", ErrSequenceStateNotInitialized)
	value("nextval('s')", 12)
}

func TestMemorySequenceTransactions(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	if _, err := db.Exec("CREATE SEQUENCE s"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if got := queryInt64(t, tx, "SELECT nextval('s')"); got != 1 {
		t.Fatal(got)
	}
	for _, q := range []string{"SAVEPOINT a", "ALTER SEQUENCE s RESTART WITH 10"} {
		if _, err = tx.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	if got := queryInt64(t, tx, "SELECT nextval('s')"); got != 10 {
		t.Fatal(got)
	}
	if _, err = tx.Exec("ROLLBACK TO SAVEPOINT a"); err != nil {
		t.Fatal(err)
	}
	if got := queryInt64(t, tx, "SELECT nextval('s')"); got != 2 {
		t.Fatal(got)
	}
	if _, err = tx.Exec("DROP SEQUENCE s"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := queryInt64(t, db, "SELECT nextval('s')"); got != 3 {
		t.Fatal(got)
	}
	ro, err := db.BeginTx(t.Context(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Rollback()
	var n int64
	if err = ro.QueryRow("SELECT nextval('s')").Scan(&n); !errors.Is(err, ErrReadOnlyTransaction) {
		t.Fatal(n, err)
	}
}

func TestMemorySequenceDefault(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	for _, q := range []string{"CREATE SEQUENCE s START 100", "CREATE TABLE items (id INTEGER DEFAULT nextval('s') PRIMARY KEY, label TEXT)", "ALTER SEQUENCE s OWNED BY items.id", "INSERT INTO items (label) VALUES ('one'),('two')"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	if got := queryInt64(t, db, "SELECT id FROM items WHERE label='two'"); got != 101 {
		t.Fatal(got)
	}
	if _, err := db.Exec("ALTER SEQUENCE s OWNED BY NONE"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DROP SEQUENCE s"); !errors.Is(err, ErrDependentObjects) {
		t.Fatal(err)
	}
	if _, err := db.Exec("ALTER SEQUENCE s OWNED BY items.id"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DROP TABLE items"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DROP SEQUENCE s"); !errors.Is(err, ErrSequenceNotFound) {
		t.Fatal(err)
	}
}

func BenchmarkMemorySequenceNextval(b *testing.B) {
	b.Run("Background", func(b *testing.B) { benchmarkMemorySequence(b, context.Background(), false) })
	b.Run("BoundCancel", func(b *testing.B) { benchmarkMemorySequence(b, b.Context(), true) })
	b.Run("Context", func(b *testing.B) { benchmarkMemorySequence(b, b.Context(), false) })
}

func benchmarkMemorySequence(b *testing.B, ctx context.Context, bind bool) {
	s := NewMemorySession()
	defer s.Close()
	if bind {
		var flag query.CancelFlag
		flag.BindDone(ctx.Done())
		if err := s.SetCancelFlag(&flag); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := s.Exec(ctx, "CREATE SEQUENCE s"); err != nil {
		b.Fatal(err)
	}
	p, err := s.Prepare(ctx, "SELECT nextval('s')")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var cur Cursor
	if err := p.QueryInto(ctx, nil, &cur); err != nil {
		b.Fatal(err)
	}
	if err := cur.Close(); err != nil {
		b.Fatal(err)
	}
	want := int64(1)
	b.ReportAllocs()
	for b.Loop() {
		want++
		if err := p.QueryInto(ctx, nil, &cur); err != nil {
			b.Fatal(err)
		}
		if !cur.Next() {
			b.Fatal("no row")
		}
		if n, ok := cur.Cell(0).Float64(); !ok || n != float64(want) || cur.Next() {
			b.Fatal(n, ok, want)
		}
		if err := cur.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestMemorySequenceOwnedColumn(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE records (id INTEGER PRIMARY KEY, version INTEGER)",
		"CREATE SEQUENCE revisions",
		"ALTER SEQUENCE revisions OWNED BY records.version",
		"ALTER TABLE records RENAME COLUMN version TO revision",
		"ALTER TABLE records DROP COLUMN revision",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec("DROP SEQUENCE revisions"); !errors.Is(err, ErrSequenceNotFound) {
		t.Fatal(err)
	}
}
