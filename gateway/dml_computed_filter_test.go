package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// TestDistributedDMLComputedFilterSelectsOnlyMatchingRows checks the rows each
// write changes when its WHERE computes over a column. The row filter cannot
// evaluate such a predicate, so a write that ran without it would change every
// row of the table.
func TestDistributedDMLComputedFilterSelectsOnlyMatchingRows(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)
	keys := map[string]string{"a": h.leftKey, "b": h.rightKey, "c": "x1", "d": "x2"}
	expand := strings.NewReplacer("{a}", keys["a"], "{b}", keys["b"], "{c}", keys["c"], "{d}", keys["d"]).Replace

	for _, tc := range []struct {
		sql    string
		params []string
		// Rows as key=n in key order a, b, c, d; all four when unchanged.
		want string
	}{
		{sql: `DELETE FROM messages WHERE n % 2 = 1`, want: "b=-1 c=<NULL> d=42"},
		{sql: `DELETE FROM messages WHERE length(id) = 99`, want: "a=5 b=-1 c=<NULL> d=42"},
		{sql: `DELETE FROM messages WHERE n + 1 = $1`, params: []string{"43"}, want: "a=5 b=-1 c=<NULL>"},
		{sql: `DELETE FROM messages WHERE id = '{a}' AND n % 2 = 1`, want: "b=-1 c=<NULL> d=42"},
		{sql: `DELETE FROM messages WHERE id = '{d}' AND n % 2 = 1`, want: "a=5 b=-1 c=<NULL> d=42"},
		{sql: `DELETE FROM messages WHERE n > 0 AND n % 2 = 1`, want: "b=-1 c=<NULL> d=42"},
		{sql: `DELETE FROM messages WHERE id = '{d}' OR n % 2 = 1`, want: "b=-1 c=<NULL>"},
		{sql: `DELETE FROM messages WHERE NOT (n % 2 = 0)`, want: "c=<NULL> d=42"},
		{sql: `DELETE FROM messages WHERE id IN ('{a}', '{d}') AND abs(n) = 42`, want: "a=5 b=-1 c=<NULL>"},
		{sql: `UPDATE messages SET n = 7 WHERE abs(n) = 1`, want: "a=5 b=7 c=<NULL> d=42"},
		{sql: `UPDATE messages SET n = n + 1 WHERE length(id) = 99`, want: "a=5 b=-1 c=<NULL> d=42"},
		{sql: `UPDATE messages SET n = n + 1 WHERE n % 2 = 1`, want: "a=6 b=-1 c=<NULL> d=42"},
		{sql: `UPDATE messages SET n = 0 WHERE id = '{d}' AND n % 2 = 1`, want: "a=5 b=-1 c=<NULL> d=42"},
		{sql: `UPDATE messages SET n = 0 WHERE n > 0 AND n + 1 = $1`, params: []string{"6"}, want: "a=0 b=-1 c=<NULL> d=42"},
		{sql: `INSERT INTO messages (id, n) VALUES ('{a}', 1) ON CONFLICT (id) DO UPDATE SET n = 9 WHERE messages.n + 1 = 99`, want: "a=5 b=-1 c=<NULL> d=42"},
		{sql: `INSERT INTO messages (id, n) VALUES ('{a}', 1) ON CONFLICT (id) DO UPDATE SET n = 9 WHERE messages.n % 2 = 1`, want: "a=9 b=-1 c=<NULL> d=42"},
		{sql: `MERGE INTO messages t USING (SELECT '{a}' AS id UNION ALL SELECT '{d}') s ON t.id = s.id WHEN MATCHED AND t.n % 2 = 1 THEN DELETE`, want: "b=-1 c=<NULL> d=42"},
		{sql: `MERGE INTO messages t USING (SELECT 5 AS v) s ON t.n + 0 = s.v WHEN MATCHED THEN UPDATE SET n = 8`, want: "a=8 b=-1 c=<NULL> d=42"},
		// No WHERE at all still means every row.
		{sql: `UPDATE messages SET n = 3`, want: "a=3 b=3 c=3 d=3"},
		{sql: `DELETE FROM messages`, want: ""},
	} {
		for _, mode := range []string{"transaction", "autocommit"} {
			t.Run(mode+"/"+tc.sql, func(t *testing.T) {
				if e := c.query(t, `DELETE FROM messages`)['E']; len(e) != 0 {
					t.Fatalf("reset: %q", e)
				}
				for i, v := range []string{"5", "-1", "NULL", "42"} {
					seed := fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', %s)`, keys[string(rune('a'+i))], v)
					if e := c.query(t, seed)['E']; len(e) != 0 {
						t.Fatalf("seed: %q", e)
					}
				}
				if mode == "transaction" {
					c.query(t, `BEGIN`)
					defer c.query(t, `ROLLBACK`)
				}
				var reply map[byte][][]byte
				if tc.params != nil {
					reply = c.extendedQuery(t, expand(tc.sql), tc.params...)
				} else {
					reply = c.query(t, expand(tc.sql))
				}
				if len(reply['E']) != 0 {
					t.Fatalf("%s: %q", tc.sql, reply['E'])
				}
				var got []string
				rows := wireRows(t, c.query(t, `SELECT id, n FROM messages`))
				for _, name := range []string{"a", "b", "c", "d"} {
					for _, row := range rows {
						if row[0] == fmt.Sprintf("%q", keys[name]) {
							got = append(got, name+"="+row[1])
						}
					}
				}
				if strings.Join(got, " ") != tc.want {
					t.Errorf("rows after %s = %v, want %s", tc.sql, got, tc.want)
				}
			})
		}
	}
}

// TestStagedTableComputedFilterSelectsOnlyMatchingRows is the same check for a
// table the open transaction created, whose rows live in the session.
func TestStagedTableComputedFilterSelectsOnlyMatchingRows(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDLBatch:  func(context.Context, serviceauthz.Authority, uint64, []string) error { return nil },
		WriteBatch: func(context.Context, serviceauthz.Authority, []Query) (*Result, error) {
			return nil, errors.New("the test never commits")
		},
	}
	for _, tc := range []struct{ sql, want string }{
		{`DELETE FROM staged WHERE n % 2 = 1`, "[[-1] [42]]"},
		{`DELETE FROM staged WHERE id = 'd' AND n % 2 = 1`, "[[-1] [5] [42]]"},
		{`DELETE FROM staged WHERE n > 0`, "[[-1]]"},
		{`UPDATE staged SET n = 7 WHERE abs(n) = 1`, "[[5] [7] [42]]"},
		{`UPDATE staged SET n = n + 1 WHERE n + 1 = 6`, "[[-1] [6] [42]]"},
		{`DELETE FROM staged WHERE n < '6'`, "[[42]]"},
		{`UPDATE staged SET n = 7 WHERE n > '9'`, "[[-1] [5] [7]]"},
		{`DELETE FROM staged WHERE n <> 'x'`, "22P02"},
		{`DELETE FROM staged WHERE n IN (SELECT 5)`, "0A000"},
		{`DELETE FROM staged WHERE n > 0 LIMIT 1`, "0A000"},
		{`DELETE FROM staged`, "[]"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
				t.Fatal(err)
			}
			for _, sql := range []string{
				`CREATE TABLE staged (id TEXT PRIMARY KEY, n INTEGER)`,
				`INSERT INTO staged (id, n) VALUES ('a', 5), ('b', -1), ('d', 42)`,
			} {
				if _, err := execPGStmt(t, ctx, s, sql); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			if _, err := execPGStmt(t, ctx, s, tc.sql); err != nil {
				var unsupported *sqlast.FeatureNotSupportedError
				var input *sqlast.InputError
				if (tc.want != "0A000" || !errors.As(err, &unsupported)) && (!errors.As(err, &input) || input.Code != tc.want) {
					t.Fatalf("error %v, want %s", err, tc.want)
				}
				return
			}
			rows, err := queryPGRows(t, ctx, s, `SELECT n FROM staged ORDER BY n`)
			if err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprint(rows); got != tc.want {
				t.Errorf("rows = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestSelectForUpdateComputedFilterLocksOnlyMatchingRows checks that a locking
// read with a computed WHERE returns and locks the matching row alone.
func TestSelectForUpdateComputedFilterLocksOnlyMatchingRows(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	c, other := openSQLDiagnosticWireSession(t, h.server), openSQLDiagnosticWireSession(t, h.server)
	for key, n := range map[string]string{h.leftKey: "5", h.rightKey: "-1", "x2": "42"} {
		if e := c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', %s)`, key, n))['E']; len(e) != 0 {
			t.Fatalf("seed: %q", e)
		}
	}
	c.query(t, `BEGIN`)
	defer c.query(t, `ROLLBACK`)
	if got := fmt.Sprint(wireRows(t, c.query(t, `SELECT n FROM messages WHERE n % 2 = 1 FOR UPDATE`))); got != "[[5]]" {
		t.Fatalf("FOR UPDATE returned %s, want [[5]]", got)
	}
	for key, want := range map[string]string{h.leftKey: "55P03", h.rightKey: "", "x2": ""} {
		other.query(t, `BEGIN`)
		reply := other.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s' FOR UPDATE NOWAIT`, key))
		got := ""
		if len(reply['E']) != 0 {
			got = wireErrorSQLState(t, reply)
		}
		if got != want {
			t.Errorf("locking %s: SQLSTATE %q, want %q", key, got, want)
		}
		other.query(t, `ROLLBACK`)
	}
}
