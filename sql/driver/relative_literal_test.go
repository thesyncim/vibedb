package driver

import (
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// TestRulesRefuseRelativeLiterals declares rules that compare a column with
// 'today' or 'now'. Every process that compiled one would read the word at
// its own time, so replicas could accept different rows and a restart could
// move the limit. The DDL fails, and the table stays writable.
func TestRulesRefuseRelativeLiterals(t *testing.T) {
	const refusal = "relative to now"
	refused := []string{
		`d <= 'today'`, `d <= 'today'::date`, `d <= DATE 'tomorrow'`, `d > 'yesterday'`, `ts < 'now'`, `ts < 'now'::timestamp`,
		`daterange(d, d + 1) @> 'today'::date`,
	}
	for _, path := range []string{":memory:", t.TempDir() + "/rules.vdb"} {
		db, err := stdsql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		db.SetMaxOpenConns(1)
		if _, err := db.Exec(`CREATE TABLE kept (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP)`); err != nil {
			t.Fatal(err)
		}
		for _, check := range refused {
			for _, ddl := range []string{
				`CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP, CHECK (` + check + `))`,
				`ALTER TABLE kept ADD CONSTRAINT c CHECK (` + check + `)`,
			} {
				if _, err := db.Exec(ddl); err == nil || !strings.Contains(err.Error(), refusal) {
					t.Fatalf("%s: %s: %v", path, ddl, err)
				}
			}
		}
		if _, err := db.Exec(`INSERT INTO kept (id, d) VALUES (1, 'today')`); err != nil {
			t.Fatalf("%s: a refused constraint stayed on the table: %v", path, err)
		}
		if _, err := db.Exec(`CREATE FUNCTION late() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.d > 'today' THEN RAISE EXCEPTION 'late'; END IF; RETURN NEW; END; $$`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE TRIGGER late BEFORE INSERT ON kept FOR EACH ROW EXECUTE FUNCTION late()`); err == nil || !strings.Contains(err.Error(), refusal) {
			t.Fatalf("%s: trigger: %v", path, err)
		}
		if _, err := db.Exec(`CREATE TABLE named (id INTEGER PRIMARY KEY, s TEXT CHECK (s <> 'today'), d DATE CHECK (d <= CURRENT_DATE))`); err != nil {
			t.Fatalf("%s: 'today' is ordinary text here: %v", path, err)
		}
	}
	for _, check := range refused {
		create := `CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP, CHECK (` + check + `))`
		parsed, err := sqlast.ParseStatement(create)
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateClusterSchemaStatement(create, parsed, ClusterSchemaOnline); err == nil || !strings.Contains(err.Error(), refusal) {
			t.Fatalf("cluster: %s: %v", check, err)
		}
	}
}

// TestStoredRelativeLiteralOpens covers a table declared before DDL refused
// relative literals. It opens and serves reads. Every write the rule covers
// is refused, whatever the date, and dropping the rule allows writes again.
func TestStoredRelativeLiteralOpens(t *testing.T) {
	const check, drop = "d <= 'today'", `DROP CONSTRAINT "late"`
	declared, err := CompileClusterTableConstraints(`CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, CONSTRAINT late CHECK (` + check + `))`)
	if err != nil {
		t.Fatalf("a gateway must load the catalog: %v", err)
	}
	if err := declared.WriteRefusal(); !errors.Is(err, errRelativeLiteral) || !strings.Contains(err.Error(), drop) {
		t.Fatalf("gateway refusal: %v", err)
	}
	for _, day := range []string{"1999-01-01", "2999-01-01"} {
		row := []byte(`{"id":1,"d":"` + day + `"}`)
		if err := declared.ValidateCheck(row, query.Clock{}); !errors.Is(err, errRelativeLiteral) {
			t.Fatalf("gateway row %s: %v", day, err)
		}
		// A replica answers MutationValidationInvalid for any error that is
		// not a violated CHECK, a result it records like every other.
		if err := declared.meta.validateRowChecks(row, true, replayClockEnv(query.Clock{})); err == nil || errors.Is(err, ErrCheckViolation) {
			t.Fatalf("replica row %s: %v", day, err)
		}
	}

	path := t.TempDir() + "/stored.vdb"
	open := func() *stdsql.DB {
		db, err := stdsql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		return db
	}
	db := open()
	for _, text := range []string{
		`CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE)`,
		`INSERT INTO t VALUES (1, '2001-01-01')`,
	} {
		if _, err := db.Exec(text); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Raw(func(dc any) error {
		d := dc.(*conn).db
		d.mu.Lock()
		defer d.mu.Unlock()
		d.catalog.Tables.get("t").addCheckConstraint("late", check)
		_, err := d.persistCatalogLocked()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	db.Close()

	db = open()
	defer db.Close()
	var rows int
	if err := db.QueryRow(`SELECT count(*) FROM t`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("read after reopen: %d rows, %v", rows, err)
	}
	insert := `INSERT INTO t VALUES (2, '2001-01-01')`
	if _, err := db.Exec(insert); !errors.Is(err, errRelativeLiteral) || !strings.Contains(err.Error(), drop) {
		t.Fatalf("write under the stored rule: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE t DROP CONSTRAINT late`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(insert); err != nil {
		t.Fatalf("write after the rule is gone: %v", err)
	}
}

// TestLiteralsIgnoreSessionSettings pins that date and time text
// has one meaning for every session, so a rule that compares with it does
// too: dates read as ISO, then month first; a time without a zone is UTC.
// Comparing intervals is refused.
func TestLiteralsIgnoreSessionSettings(t *testing.T) {
	db, err := stdsql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	zone := time.Local
	defer func() { time.Local = zone }()
	if _, err := db.Exec(`CREATE TABLE s (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMPTZ)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO s VALUES (1, '2001-02-03', '2001-02-03 04:05:06+00')`); err != nil {
		t.Fatal(err)
	}
	for _, local := range []*time.Location{time.UTC, time.FixedZone("east", 9*3600)} {
		time.Local = local
		for _, where := range []string{`d = '02/03/2001'`, `ts = '2001-02-03 04:05:06'`} {
			var n int
			if err := db.QueryRow(`SELECT count(*) FROM s WHERE ` + where).Scan(&n); err != nil || n != 1 {
				t.Fatalf("%s with local zone %s: %d rows, %v", where, local, n, err)
			}
		}
	}
}

func TestCheckAllowsImmutableDateKeywords(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
	}{
		{"memory", ":memory:"},
		{"file", t.TempDir() + "/immutable_dates.vdb"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := stdsql.Open("vibedb", tc.path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec(`CREATE TABLE spans (
				id INTEGER PRIMARY KEY,
				d DATE CHECK (d >= 'epoch' AND d < 'infinity' AND d > '-infinity'),
				ts TIMESTAMPTZ CHECK (ts >= 'epoch' AND ts < 'infinity' AND ts > '-infinity')
			)`); err != nil {
				t.Fatalf("create table with immutable date keywords: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO spans VALUES (1, '1970-01-01', '1970-01-01 00:00:00+00')`); err != nil {
				t.Fatalf("insert epoch row: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO spans VALUES (2, '2026-06-01', '2026-06-01 12:00:00+00')`); err != nil {
				t.Fatalf("insert valid row: %v", err)
			}
			for _, bad := range []string{
				`INSERT INTO spans VALUES (3, '1969-12-31', '2026-06-01 12:00:00+00')`,
				`INSERT INTO spans VALUES (4, 'infinity', '2026-06-01 12:00:00+00')`,
				`INSERT INTO spans VALUES (5, '-infinity', '2026-06-01 12:00:00+00')`,
				`INSERT INTO spans VALUES (6, '2026-06-01', '1969-12-31 23:59:59+00')`,
				`INSERT INTO spans VALUES (7, '2026-06-01', 'infinity')`,
				`INSERT INTO spans VALUES (8, '2026-06-01', '-infinity')`,
			} {
				if _, err := db.Exec(bad); err == nil {
					t.Fatalf("expected CHECK violation for %s", bad)
				}
			}
		})
	}
}
