package driver

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// upsertSessionKinds runs a scenario where the target and the source are
// memory-session tables, temporary tables of a file session, or, for a file
// session, a durable target read from a temporary source.
type upsertSessionKind struct {
	name          string
	open          func(t *testing.T) *stdsql.DB
	target, input string // CREATE prefixes
}

func openMemoryUpsertDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db := OpenMemory()
	t.Cleanup(func() { db.Close() })
	return db
}

func openFileUpsertDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "upsert.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	// Temporary tables belong to one connection.
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

var upsertSessionKinds = []upsertSessionKind{
	{"memory", openMemoryUpsertDB, "CREATE TABLE", "CREATE TABLE"},
	{"temporary", openFileUpsertDB, "CREATE TEMP TABLE", "CREATE TEMP TABLE"},
	{"durable_from_temporary", openFileUpsertDB, "CREATE TABLE", "CREATE TEMP TABLE"},
}

func upsertExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// upsertRows returns each row as "a|b|c", sorted, so heap order does not
// matter.
func upsertRows(t *testing.T, db *stdsql.DB, q string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			parts[i] = strings.Trim(fmt.Sprint(v), `"`)
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	slices.Sort(out)
	return out
}

func wantUpsertRows(t *testing.T, db *stdsql.DB, q string, want []string, args ...any) {
	t.Helper()
	want = slices.Sorted(slices.Values(want))
	if got := upsertRows(t, db, q, args...); !slices.Equal(got, want) {
		t.Fatalf("%s\n got %q\nwant %q", q, got, want)
	}
}

// Expected results were read from PostgreSQL 16 running the same script.
func TestInsertSelectOnConflictSessionTables(t *testing.T) {
	for _, kind := range upsertSessionKinds {
		t.Run(kind.name, func(t *testing.T) {
			db := kind.open(t)
			upsertExec(t, db, kind.target+" t(id INT PRIMARY KEY, u TEXT UNIQUE, v INT)")
			upsertExec(t, db, kind.input+" s(id INT PRIMARY KEY, u TEXT, v INT)")
			upsertExec(t, db, "INSERT INTO t VALUES (1,'a',1)")
			upsertExec(t, db, "INSERT INTO s VALUES (10,'a',5),(11,'b',6)")

			wantUpsertRows(t, db,
				"INSERT INTO t SELECT id,u,v FROM s ON CONFLICT (u) DO UPDATE SET v = t.v + EXCLUDED.v RETURNING id,u,v",
				[]string{"1|a|6", "11|b|6"})
			wantUpsertRows(t, db,
				"INSERT INTO t SELECT id,u,v FROM s ON CONFLICT (u) DO NOTHING RETURNING id",
				[]string{})
			// An arbiter on the primary key does not cover the UNIQUE column.
			for _, q := range []string{
				"INSERT INTO t SELECT id+1,u,v FROM s WHERE id=11 ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
				"INSERT INTO t SELECT id+1,u,v FROM s WHERE id=11 ON CONFLICT (id) DO NOTHING",
			} {
				if _, err := db.Exec(q); !errors.Is(err, ErrUniqueConstraint) {
					t.Fatalf("%s: got %v, want unique violation", q, err)
				}
			}
			wantUpsertRows(t, db,
				"INSERT INTO t SELECT 1,'zz',v FROM s WHERE id=10 ON CONFLICT (id) DO UPDATE SET u = EXCLUDED.u RETURNING id,u,v",
				[]string{"1|zz|6"})
			upsertExec(t, db, "INSERT INTO s VALUES (12,'b',7)")
			q := "INSERT INTO t SELECT id,u,v FROM s WHERE u='b' ON CONFLICT (u) DO UPDATE SET v=EXCLUDED.v"
			if _, err := db.Exec(q); !errors.Is(err, ErrUpsertCardinality) {
				t.Fatalf("%s: got %v, want 21000", q, err)
			}
			if kind.target == kind.input {
				// The query reads the target as the statement found it.
				wantUpsertRows(t, db,
					"INSERT INTO t SELECT id+100, u, v FROM t ON CONFLICT (u) DO UPDATE SET v = t.v + EXCLUDED.v RETURNING id,u,v",
					[]string{"1|zz|12", "11|b|12"})
			} else {
				upsertExec(t, db, "UPDATE t SET v = 12")
			}
			// Parameters bind in the query and in the conflict action.
			wantUpsertRows(t, db,
				"INSERT INTO t SELECT id, 'zz', v + ? FROM s WHERE id = 10 ON CONFLICT (u) DO UPDATE SET v = ? + EXCLUDED.v RETURNING id,u,v",
				[]string{"1|zz|1006"}, 1, 1000)
			wantUpsertRows(t, db, "SELECT id,u,v FROM t", []string{"1|zz|1006", "11|b|12"})
		})
	}
}

const (
	upsertAddSource = "CREATE FUNCTION add_source() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO src(id, v) VALUES(2, 20); RETURN NULL; END; $$"
	upsertDupLog    = "CREATE FUNCTION dup_log() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log(id) VALUES(1); RETURN NULL; END; $$"
)

// A BEFORE STATEMENT trigger runs before the query: its error wins over one
// the query would raise. Its writes stay invisible to the query, which reads
// the tables as the statement found them. PostgreSQL 16 agrees on both.
func TestInsertSelectBeforeStatementTriggerPrecedesQuery(t *testing.T) {
	for _, kind := range upsertSessionKinds {
		t.Run(kind.name, func(t *testing.T) {
			db := kind.open(t)
			upsertExec(t, db, kind.input+" src(id INT PRIMARY KEY, v INT)")
			upsertExec(t, db, kind.target+" dst(id INT PRIMARY KEY, v INT)")
			upsertExec(t, db, kind.target+" log(id INT PRIMARY KEY)")
			upsertExec(t, db, "INSERT INTO src VALUES (1,10)")
			upsertExec(t, db, "INSERT INTO log VALUES (1)")
			if kind.target == "CREATE TEMP TABLE" {
				// Temporary-table triggers are a separate change.
				return
			}
			upsertExec(t, db, upsertAddSource)
			upsertExec(t, db, upsertDupLog)
			if kind.target == kind.input {
				upsertExec(t, db, "CREATE TRIGGER bs BEFORE INSERT ON dst FOR EACH STATEMENT EXECUTE FUNCTION add_source()")
				upsertExec(t, db, "INSERT INTO dst SELECT id, v FROM src")
				wantUpsertRows(t, db, "SELECT id, v FROM dst", []string{"1|10"})
				wantUpsertRows(t, db, "SELECT id, v FROM src", []string{"1|10", "2|20"})
				upsertExec(t, db, "DROP TRIGGER bs ON dst")
			}
			upsertExec(t, db, "CREATE TRIGGER bs BEFORE INSERT ON dst FOR EACH STATEMENT EXECUTE FUNCTION dup_log()")
			q := "INSERT INTO dst SELECT id + 10, 1/(v-10) FROM src WHERE id = 1"
			_, err := db.Exec(q)
			if errors.Is(err, query.ErrScalarDivisionByZero) || err == nil ||
				!errors.Is(err, ErrDuplicatePrimaryKey) && !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("%s: got %v, want the trigger's unique violation", q, err)
			}
			wantUpsertRows(t, db, "SELECT count(*) FROM dst WHERE id > 10", []string{"0"})
		})
	}
}
