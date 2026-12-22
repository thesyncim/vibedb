package pgwire

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// upsertCase is one INSERT ... ON CONFLICT with what PostgreSQL 16.16
// returned for it, failed with, and left in the table.
type upsertCase struct {
	Name  string
	Setup []string
	Stmt  string
	Table string
	Code  string
	Rows  []string
	After []string
}

func readUpsertCases(t *testing.T) []upsertCase {
	t.Helper()
	raw, err := os.ReadFile("../internal/stmt/testdata/upsert_pg16.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []upsertCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	return cases
}

// upsertGaps are the cases vibedb refuses today, with what it lacks.
var upsertGaps = map[string]string{
	"set_default_subquery":          "scalar subqueries in SET",
	"subquery_sees_statement_start": "scalar subqueries in SET",
	"set_row":                       "SET (a, b) = ...",
	"on_constraint_pk":              "ON CONSTRAINT",
	"on_constraint_a":               "ON CONSTRAINT",
	"on_constraint_a_pk_violated":   "ON CONSTRAINT",
	"on_constraint_unknown":         "ON CONSTRAINT",
	"update_no_target":              "refusing DO UPDATE without a target",
	"expression_target":             "unique indexes on expressions",
	"expression_index_plain_target": "unique indexes on expressions",
	"partial_target":                "partial unique indexes",
	"partial_no_predicate":          "partial unique indexes",
	"partial_nothing":               "partial unique indexes",
	"partial_no_target":             "partial unique indexes",
	"before_trigger_changes_key":    "PL/pgSQL",
}

type sqlConn interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func upsertRows(ctx context.Context, db sqlConn, query string) ([]string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		cells, into := make([]any, len(columns)), make([]any, len(columns))
		for i := range cells {
			into[i] = &cells[i]
		}
		if err := rows.Scan(into...); err != nil {
			return nil, err
		}
		text := make([]string, len(cells))
		for i, cell := range cells {
			switch cell := cell.(type) {
			case nil:
				text[i] = "NULL"
			case bool:
				text[i] = fmt.Sprint(cell)[:1]
			case []byte:
				text[i] = string(cell)
			default:
				text[i] = fmt.Sprint(cell)
			}
		}
		out = append(out, strings.Join(text, "|"))
	}
	return out, rows.Err()
}

// TestUpsertMatchesPostgres runs every recorded case on memory and on a file,
// as one statement of its own and inside a transaction.
func TestUpsertMatchesPostgres(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"memory", "memory-tx", "file", "file-tx"} {
		t.Run(mode, func(t *testing.T) {
			for _, c := range readUpsertCases(t) {
				t.Run(c.Name, func(t *testing.T) {
					if gap := upsertGaps[c.Name]; gap != "" {
						t.Skip("needs " + gap)
					}
					engine, inTx := strings.CutSuffix(mode, "-tx")
					var db *sql.DB
					if engine == "memory" {
						db = sqldriver.OpenMemory()
					} else {
						var err error
						if db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "db")); err != nil {
							t.Fatal(err)
						}
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					conn, err := db.Conn(ctx)
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					var on sqlConn = conn
					var tx *sql.Tx
					begin := func() {
						if tx, err = conn.BeginTx(ctx, nil); err != nil {
							t.Fatal(err)
						}
						on = tx
					}
					run := func(q string) error { _, err := on.ExecContext(ctx, q); return err }
					for _, q := range c.Setup {
						if err := run(q); err != nil {
							t.Fatalf("%s: %v", q, err)
						}
					}
					stmt := c.Stmt
					if rest, ok := strings.CutPrefix(stmt, "begin; "); ok {
						first, second, _ := strings.Cut(strings.TrimSuffix(rest, "; commit"), "; ")
						stmt = second
						if !inTx {
							t.Skip("covered inside a transaction")
						}
						begin()
						if err := run(first); err != nil {
							t.Fatal(err)
						}
					} else if inTx {
						begin()
					}
					var got []string
					if strings.Contains(stmt, "returning") {
						got, err = upsertRows(ctx, on, stmt)
					} else {
						err = run(stmt)
					}
					code := ""
					if err != nil {
						code = asPGErrorIn(err, stmt).code
					}
					if code != c.Code {
						t.Errorf("SQLSTATE %q, PostgreSQL %q: %v", code, c.Code, err)
					}
					if err == nil && !slices.Equal(got, c.Rows) {
						t.Errorf("returned %v, PostgreSQL %v", got, c.Rows)
					}
					if inTx {
						end := tx.Commit
						if err != nil {
							end = tx.Rollback
						}
						if err := end(); err != nil {
							t.Fatal(err)
						}
					}
					after, err := upsertRows(ctx, conn, "select * from "+c.Table+" order by id")
					if err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(after, c.After) {
						t.Errorf("table holds %v, PostgreSQL %v", after, c.After)
					}
				})
			}
		})
	}
}
