package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// TestJSONNullIsAValue checks that a json null stored in a JSON or JSONB
// column stays a value, distinct from SQL NULL, through every read and write.
func TestJSONNullIsAValue(t *testing.T) {
	for _, engine := range []struct{ name, dsn string }{
		{"memory", ":memory:"}, {"file", filepath.Join(t.TempDir(), "db")},
	} {
		t.Run(engine.name, func(t *testing.T) {
			db, err := sql.Open("vibedb", engine.dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, table := range []string{
				`docs (id INTEGER PRIMARY KEY, a JSONB, js JSON, s TEXT)`,
				`docs_required (id INTEGER PRIMARY KEY, a JSONB NOT NULL)`,
				`docs_checked (id INTEGER PRIMARY KEY, a JSONB CHECK (a IS NOT NULL))`,
				`docs_default (id INTEGER PRIMARY KEY, a JSONB DEFAULT 'null')`,
			} {
				if _, err := db.Exec(`CREATE TABLE ` + table); err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			var run jsonNullRunner = conn
			var tx *sql.Tx
			for _, c := range jsonbNullScript {
				switch c.sql {
				case "BEGIN":
					if tx, err = conn.BeginTx(ctx, nil); err != nil {
						t.Fatal(err)
					}
					run = tx
					continue
				case "COMMIT":
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
					run = conn
					continue
				}
				// jsonb's text puts a space after a colon in PostgreSQL.
				c.want = strings.ReplaceAll(c.want, `": `, `":`)
				if got := strings.ReplaceAll(jsonbNullAnswer(ctx, run, c.sql), `": `, `":`); got != c.want {
					t.Errorf("%s: %s\n got %s\nwant %s", c.name, c.sql, got, c.want)
				}
			}
		})
	}
}

type jsonNullRunner interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// jsonbNullAnswer is the statement's rows, as psql prints them, or its
// SQLSTATE.
func jsonbNullAnswer(ctx context.Context, db jsonNullRunner, query string) string {
	failed := func(err error) string {
		var state interface{ SQLState() string }
		if errors.As(err, &state) {
			return state.SQLState()
		}
		// The pgwire server assigns these two codes.
		var schema *store.SchemaViolationError
		switch {
		case errors.As(err, &schema) && schema.Missing:
			return "23502"
		case errors.Is(err, ErrCheckViolation):
			return "23514"
		}
		return err.Error()
	}
	if !strings.HasPrefix(query, "SELECT") && !strings.Contains(query, "RETURNING") {
		if _, err := db.ExecContext(ctx, query); err != nil {
			return failed(err)
		}
		return ""
	}
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return failed(err)
	}
	defer rows.Close()
	names, _ := rows.Columns()
	cells, pointers := make([]any, len(names)), make([]any, len(names))
	for i := range cells {
		pointers[i] = &cells[i]
	}
	var out []string
	for rows.Next() {
		if err := rows.Scan(pointers...); err != nil {
			return failed(err)
		}
		texts := make([]string, len(cells))
		for i, cell := range cells {
			switch v := cell.(type) {
			case nil:
				texts[i] = "NULL"
			case bool:
				texts[i] = fmt.Sprint(v)[:1]
			case []byte:
				texts[i] = string(v)
			default:
				texts[i] = fmt.Sprint(v)
			}
		}
		out = append(out, strings.Join(texts, ","))
	}
	if err := rows.Err(); err != nil {
		return failed(err)
	}
	return strings.Join(out, ";")
}

// jsonbNullScript pins PostgreSQL 16: a SQLSTATE, or rows.
var jsonbNullScript = []struct{ name, sql, want string }{
	{"seed", `INSERT INTO docs (id, a, js, s) VALUES (1, 'null', 'null', NULL), (2, NULL, NULL, NULL), (3, '{"k": null}', '{"k": null}', 'x')`, ``},
	{"is null", `SELECT id FROM docs WHERE a IS NULL ORDER BY id`, `2`},
	{"is not null", `SELECT id FROM docs WHERE a IS NOT NULL ORDER BY id`, `1;3`},
	{"json is null", `SELECT id FROM docs WHERE js IS NULL ORDER BY id`, `2`},
	{"text is null", `SELECT id FROM docs WHERE s IS NULL ORDER BY id`, `1;2`},
	{"read", `SELECT id, a, js, s FROM docs ORDER BY id`, `1,null,null,NULL;2,NULL,NULL,NULL;3,{"k": null},{"k": null},x`},
	{"star", `SELECT * FROM docs ORDER BY id`, `1,null,null,NULL;2,NULL,NULL,NULL;3,{"k": null},{"k": null},x`},
	{"scalar is null", `SELECT id, a IS NULL, js IS NOT NULL FROM docs ORDER BY id`, `1,f,t;2,t,f;3,f,t`},
	{"case", `SELECT id, CASE WHEN a IS NULL THEN 'sql' ELSE 'value' END FROM docs ORDER BY id`, `1,value;2,sql;3,value`},
	{"coalesce", `SELECT id, COALESCE(a, '7'::jsonb) FROM docs ORDER BY id`, `1,null;2,7;3,{"k": null}`},
	{"count", `SELECT COUNT(a), COUNT(js), COUNT(*) FROM docs`, `2,2,3`},
	{"count distinct", `SELECT COUNT(DISTINCT a) FROM docs`, `2`},
	{"group", `SELECT a, COUNT(*) FROM docs GROUP BY a ORDER BY COUNT(*), MIN(id)`, `null,1;NULL,1;{"k": null},1`},
	{"order", `SELECT id FROM docs ORDER BY a NULLS LAST, id`, `1;3;2`},
	{"order nulls first", `SELECT id FROM docs ORDER BY a NULLS FIRST, id`, `2;1;3`},
	{"order desc", `SELECT id FROM docs ORDER BY a DESC NULLS FIRST, id`, `2;3;1`},
	{"member", `SELECT id, a -> 'k', a ->> 'k' FROM docs ORDER BY id`, `1,NULL,NULL;2,NULL,NULL;3,null,NULL`},
	{"member is null", `SELECT id FROM docs WHERE a -> 'k' IS NULL ORDER BY id`, `1;2`},
	{"member text is null", `SELECT id FROM docs WHERE a ->> 'k' IS NULL ORDER BY id`, `1;2;3`},
	{"typeof", `SELECT id, jsonb_typeof(a), jsonb_typeof(a -> 'k') FROM docs ORDER BY id`, `1,null,NULL;2,NULL,NULL;3,object,null`},
	{"text", `SELECT id, a::text FROM docs ORDER BY id`, `1,null;2,NULL;3,{"k": null}`},
	{"subquery", `SELECT id FROM (SELECT id, a AS x FROM docs) q WHERE x IS NULL ORDER BY id`, `2`},
	{"left join", `SELECT l.id, r.a, r.a IS NULL FROM docs l LEFT JOIN docs r ON r.id = l.id + 1 ORDER BY l.id`, `1,NULL,t;2,{"k": null},f;3,NULL,t`},
	{"returning", `UPDATE docs SET s = 'y' WHERE id = 1 RETURNING id, a, js, a IS NULL`, `1,null,null,f`},
	{"set null", `UPDATE docs SET a = NULL WHERE id = 1 RETURNING a IS NULL`, `t`},
	{"after set null", `SELECT id FROM docs WHERE a IS NULL ORDER BY id`, `1;2`},
	{"set json null", `UPDATE docs SET a = 'null' WHERE id = 1 RETURNING a IS NULL`, `f`},
	{"set typed null", `UPDATE docs SET js = 'null'::json WHERE id = 2 RETURNING js IS NULL`, `f`},
	{"copy column", `UPDATE docs SET js = a::json WHERE id = 2 RETURNING js IS NULL`, `t`},
	{"swap", `UPDATE docs SET a = NULL, js = NULL WHERE id = 3`, ``},
	{"after writes", `SELECT id, a IS NULL, js IS NULL FROM docs ORDER BY id`, `1,f,f;2,t,t;3,t,t`},
	{"upsert", `INSERT INTO docs (id, a) VALUES (1, NULL), (4, 'null') ON CONFLICT (id) DO UPDATE SET a = excluded.a`, ``},
	{"after upsert", `SELECT id, a IS NULL FROM docs ORDER BY id`, `1,t;2,t;3,t;4,f`},
	{"insert select", `INSERT INTO docs (id, a, js) SELECT id + 10, a, a::json FROM docs WHERE id IN (1, 4)`, ``},
	{"after insert select", `SELECT id, a IS NULL, js IS NULL FROM docs WHERE id > 10 ORDER BY id`, `11,t,t;14,f,f`},
	{"not null", `INSERT INTO docs_required (id, a) VALUES (1, 'null')`, ``},
	{"not null missing", `INSERT INTO docs_required (id, a) VALUES (2, NULL)`, `23502`},
	{"check", `INSERT INTO docs_checked (id, a) VALUES (1, 'null')`, ``},
	{"check missing", `INSERT INTO docs_checked (id, a) VALUES (2, NULL)`, `23514`},
	{"default", `INSERT INTO docs_default (id) VALUES (1) RETURNING a, a IS NULL`, `null,f`},
	{"add column", `ALTER TABLE docs_default ADD COLUMN b JSONB DEFAULT 'null'`, ``},
	{"add column plain", `ALTER TABLE docs_default ADD COLUMN c JSONB`, ``},
	{"after add column", `SELECT b IS NULL, c IS NULL FROM docs_default`, `f,t`},
	{"tx begin", `BEGIN`, ``},
	{"tx set", `UPDATE docs SET a = 'null' WHERE id = 3`, ``},
	{"tx clear", `UPDATE docs SET a = NULL WHERE id = 4`, ``},
	{"tx read", `SELECT id, a IS NULL FROM docs WHERE id < 10 ORDER BY id`, `1,t;2,t;3,f;4,t`},
	{"tx commit", `COMMIT`, ``},
	{"index", `CREATE INDEX docs_a ON docs (a)`, ``},
	{"indexed is null", `SELECT id FROM docs WHERE a IS NULL ORDER BY id`, `1;2;4;11`},
	{"indexed is not null", `SELECT id FROM docs WHERE a IS NOT NULL ORDER BY id`, `3;14`},
	{"delete null", `DELETE FROM docs WHERE a IS NULL`, ``},
	{"rows left", `SELECT id FROM docs ORDER BY id`, `3;14`},
}
