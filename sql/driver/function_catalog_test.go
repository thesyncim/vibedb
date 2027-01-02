package driver

import (
	stdsql "database/sql"
	"errors"
	"math"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func isDriverRaceDetector() bool {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "-race" && s.Value == "true" {
				return true
			}
		}
	}
	return false
}

func TestPGExtensionCatalogAndLiveExtSQL(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "ext_live.db")
	db, err := stdsql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// 1. Before CREATE EXTENSION: pg_extension is empty, pg_available_extensions lists all built-ins with NULL installed_version.
	var installedCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_extension`).Scan(&installedCount); err != nil {
		t.Fatalf("COUNT pg_extension: %v", err)
	}
	if installedCount != 0 {
		t.Fatalf("initial pg_extension count = %d, want 0", installedCount)
	}

	rows, err := db.Query(`SELECT * FROM pg_catalog.pg_available_extensions ORDER BY name`)
	if err != nil {
		t.Fatalf("SELECT * FROM pg_available_extensions: %v", err)
	}
	avail := make(map[string]stdsql.NullString)
	for rows.Next() {
		var name, defVer, comment string
		var instVer stdsql.NullString
		if err := rows.Scan(&name, &defVer, &instVer, &comment); err != nil {
			rows.Close()
			t.Fatalf("Scan pg_available_extensions: %v", err)
		}
		avail[name] = instVer
	}
	rows.Close()
	for _, want := range []string{"citext", "pg_stat_statements", "pg_trgm", "pgcrypto", "uuid-ossp", "vector"} {
		iv, ok := avail[want]
		if !ok {
			t.Fatalf("pg_available_extensions missing %q (got %v)", want, avail)
		}
		if iv.Valid {
			t.Fatalf("pg_available_extensions[%q].installed_version = %q before CREATE EXTENSION, want NULL", want, iv.String)
		}
	}

	// 2. Calling extension function before CREATE EXTENSION fails with 42883.
	var dummy string
	if err := db.QueryRow(`SELECT uuid_generate_v4()`).Scan(&dummy); err == nil {
		t.Fatal("uuid_generate_v4() unexpectedly succeeded before CREATE EXTENSION")
	}

	// 3. Enable extensions and verify pg_catalog.pg_extension & pg_available_extensions reflect them live!
	for _, stmt := range []string{
		`CREATE EXTENSION "uuid-ossp"`,
		`CREATE EXTENSION pgcrypto`,
		`CREATE EXTENSION pg_trgm`,
		`CREATE EXTENSION citext`,
		`CREATE EXTENSION vector`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("Exec(%q): %v", stmt, err)
		}
	}

	rows, err = db.Query(`SELECT * FROM pg_catalog.pg_extension ORDER BY extname`)
	if err != nil {
		t.Fatalf("SELECT * FROM pg_extension: %v", err)
	}
	var installedNames []string
	for rows.Next() {
		var oid, owner, ns int64
		var extname, version string
		var reloc bool
		if err := rows.Scan(&oid, &extname, &owner, &ns, &reloc, &version); err != nil {
			rows.Close()
			t.Fatalf("Scan pg_extension: %v", err)
		}
		if oid < 16384 || owner != 10 || ns != 2200 || version == "" {
			rows.Close()
			t.Fatalf("unexpected pg_extension row: oid=%d name=%q owner=%d ns=%d ver=%q", oid, extname, owner, ns, version)
		}
		installedNames = append(installedNames, extname)
	}
	rows.Close()
	if strings.Join(installedNames, ",") != "citext,pg_trgm,pgcrypto,uuid-ossp,vector" {
		t.Fatalf("pg_extension names = %v", installedNames)
	}

	var instVer stdsql.NullString
	if err := db.QueryRow(`SELECT installed_version FROM pg_catalog.pg_available_extensions WHERE name = 'vector'`).Scan(&instVer); err != nil {
		t.Fatalf("SELECT installed_version: %v", err)
	}
	if !instVer.Valid || instVer.String == "" {
		t.Fatalf("vector installed_version = %+v, want non-null", instVer)
	}

	// 4. Execute live ext/ scalar functions over database/sql!
	var u4, sha string
	var sim, cos float64
	var cmp int64
	if err := db.QueryRow(`SELECT uuid_generate_v4(), digest('hello', 'sha256'), similarity('vibedb', 'vibedb'), citext_cmp('Abc', 'abc'), '[1,0]' <=> '[0,1]'`).
		Scan(&u4, &sha, &sim, &cmp, &cos); err != nil {
		t.Fatalf("live ext SQL query: %v", err)
	}
	if len(u4) != 36 || !strings.HasPrefix(sha, `\x2cf24dba`) || math.Abs(sim-1.0) > 1e-6 || cmp != 0 || math.Abs(cos-1.0) > 1e-6 {
		t.Fatalf("unexpected live ext outputs: u4=%q sha=%q sim=%v cmp=%d cos=%v", u4, sha, sim, cmp, cos)
	}

	// 5. DROP EXTENSION disables function immediately and removes row from pg_extension.
	if _, err := db.Exec(`DROP EXTENSION "uuid-ossp"`); err != nil {
		t.Fatalf("DROP EXTENSION: %v", err)
	}
	if err := db.QueryRow(`SELECT uuid_generate_v4()`).Scan(&dummy); err == nil {
		t.Fatal("uuid_generate_v4() unexpectedly succeeded after DROP EXTENSION")
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_extension`).Scan(&installedCount); err != nil {
		t.Fatalf("COUNT pg_extension after drop: %v", err)
	}
	if installedCount != 4 {
		t.Fatalf("pg_extension count after drop = %d, want 4", installedCount)
	}
}

func TestFunctionMemoryRejectsNonTrigger(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	src := `CREATE FUNCTION mem_scalar(x INTEGER) RETURNS INTEGER LANGUAGE sql AS $$ SELECT x + 1 $$`
	tree, err := sqlast.ParseStatement(src)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := s.conn.prepareFunctionDDL(src, tree)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.conn.execFunctionDDL(ctx, prepared)
	var wfErr *routineError
	if !errors.As(err, &wfErr) || wfErr.code != "0A000" {
		t.Fatalf("execFunctionDDL non-trigger in memory mode = %T %v, want 0A000", err, err)
	}
}
