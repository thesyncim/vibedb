package driver

import (
	"database/sql"
	"errors"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
)

func TestMemoryExtensionCatalog(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	db.SetMaxIdleConns(0)
	_, err := db.Exec("CREATE EXTENSION missing_extension")
	requireExtSQLState(t, err, ext.SQLStateFeatureNotSupported)
	if _, err = db.Exec("CREATE EXTENSION pg_trgm"); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec("CREATE EXTENSION pg_trgm")
	requireExtSQLState(t, err, ext.SQLStateDuplicateObject)
	other := OpenMemory()
	defer other.Close()
	var n float64
	if err = other.QueryRow("SELECT similarity('abc','abc')").Scan(&n); err == nil {
		t.Fatal("extension leaked across databases")
	}
	ro, err := db.BeginTx(t.Context(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Rollback()
	if _, err = ro.Exec("DROP EXTENSION pg_trgm"); !errors.Is(err, ErrReadOnlyTransaction) {
		t.Fatalf("read-only DROP EXTENSION returned %v", err)
	}
	if err = ro.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRow("SELECT similarity('abc','abc')").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	var name string
	for _, q := range []string{"SELECT extname FROM pg_extension", "SELECT extname FROM pg_catalog.pg_extension", "SELECT name FROM pg_available_extensions WHERE installed_version IS NOT NULL"} {
		if err = db.QueryRow(q).Scan(&name); err != nil || name != "pg_trgm" {
			t.Fatal(q, name, err)
		}
	}
	for _, q := range []string{"SELECT * FROM pg_extension", "SELECT * FROM pg_roles"} {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		if err = rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, q := range []string{"SAVEPOINT a", "DROP EXTENSION pg_trgm", "ROLLBACK TO a"} {
		if _, err = tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.QueryRow("SELECT similarity('abc','abc')").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err = tx.Exec("DROP EXTENSION pg_trgm"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRow("SELECT extname FROM pg_extension").Scan(&name); err != nil || name != "pg_trgm" {
		t.Fatal(name, err)
	}
	if _, err = db.Exec("DROP EXTENSION pg_trgm"); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRow("SELECT similarity('abc','abc')").Scan(&n); err == nil {
		t.Fatal("dropped extension remained callable")
	}
}

func TestMemoryExtensionPreparedInvalidation(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	if _, err := db.Exec("CREATE EXTENSION pg_trgm"); err != nil {
		t.Fatal(err)
	}
	p, err := db.Prepare("SELECT extname FROM pg_extension")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var name string
	if err = p.QueryRow().Scan(&name); err != nil || name != "pg_trgm" {
		t.Fatal(name, err)
	}
	if _, err = db.Exec("DROP EXTENSION pg_trgm"); err != nil {
		t.Fatal(err)
	}
	if err = p.QueryRow().Scan(&name); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale pg_extension after drop: %q, %v", name, err)
	}
}

func TestMemoryCatalogIntrospection(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	for _, q := range []string{"CREATE TABLE things (id INTEGER PRIMARY KEY)", "CREATE VIEW names AS SELECT id FROM things", "CREATE SEQUENCE s", "ALTER SEQUENCE s OWNER TO analyst", "ALTER SEQUENCE s INCREMENT BY 2"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	for q, want := range map[string]string{"SELECT sequenceowner FROM pg_sequences WHERE sequencename='s'": "analyst", "SELECT table_name FROM information_schema.tables WHERE table_name='things'": "things", "SELECT viewname FROM pg_views WHERE viewname='names'": "names"} {
		var got string
		if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
			t.Fatal(q, got, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("ALTER SEQUENCE s OWNER TO another"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var got string
	if err = db.QueryRow("SELECT sequenceowner FROM pg_sequences").Scan(&got); err != nil || got != "analyst" {
		t.Fatal(got, err)
	}
	s := NewMemorySession()
	defer s.Close()
	memoryViewExec(t, s, "CREATE VIEW v AS SELECT 1 AS n")
	views, err := s.Views(t.Context())
	if err != nil || len(views) != 1 || views[0].Name != "v" {
		t.Fatal(views, err)
	}
}

func BenchmarkMemoryExtension(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	defer s.Close()
	if _, err := s.Exec(ctx, "CREATE EXTENSION pg_trgm"); err != nil {
		b.Fatal(err)
	}
	for _, item := range []struct{ name, q string }{{"scalar", "SELECT similarity('abc','abc')"}, {"catalog", "SELECT extname FROM pg_extension"}} {
		b.Run(item.name, func(b *testing.B) {
			p, err := s.Prepare(ctx, item.q)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var cur Cursor
			run := func() {
				if err := p.QueryInto(ctx, nil, &cur); err != nil {
					b.Fatal(err)
				}
				if !cur.Next() {
					b.Fatal("no row")
				}
				if err := cur.Close(); err != nil {
					b.Fatal(err)
				}
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
