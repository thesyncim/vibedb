package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
)

type sequenceStep struct {
	sql  string
	want int64 // a SELECT's only value
	err  error
}

// sequenceClient runs scripts, with BEGIN, COMMIT and ROLLBACK as the
// connection's own calls.
type sequenceClient struct {
	conn *stdsql.Conn
	tx   *stdsql.Tx
}

func newSequenceClient(t *testing.T, db *stdsql.DB) *sequenceClient {
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &sequenceClient{conn: conn}
}

func (c *sequenceClient) exec(text string) (err error) {
	switch {
	case text == "BEGIN":
		c.tx, err = c.conn.BeginTx(context.Background(), nil)
	case text == "COMMIT":
		err, c.tx = c.tx.Commit(), nil
	case text == "ROLLBACK":
		err, c.tx = c.tx.Rollback(), nil
	case c.tx != nil:
		_, err = c.tx.Exec(text)
	default:
		_, err = c.conn.ExecContext(context.Background(), text)
	}
	return err
}

func (c *sequenceClient) value(text string) (v int64, err error) {
	if c.tx != nil {
		err = c.tx.QueryRow(text).Scan(&v)
	} else {
		err = c.conn.QueryRowContext(context.Background(), text).Scan(&v)
	}
	return v, err
}

// Each expected value is what PostgreSQL 16 returns for the same script.
var sequenceScripts = map[string][]sequenceStep{
	"nextval outlives rollback": {
		{sql: "CREATE SEQUENCE s"},
		{sql: "BEGIN"},
		{sql: "SELECT nextval('s')", want: 1},
		{sql: "SAVEPOINT p"},
		{sql: "SELECT nextval('s')", want: 2},
		{sql: "ROLLBACK TO p"},
		{sql: "SELECT nextval('s')", want: 3},
		{sql: "ROLLBACK"},
		{sql: "SELECT nextval('s')", want: 4},
	},
	"altered in a transaction": {
		{sql: "CREATE SEQUENCE s"},
		{sql: "SELECT nextval('s')", want: 1},
		{sql: "BEGIN"},
		{sql: "ALTER SEQUENCE s MAXVALUE 1000"},
		{sql: "SELECT nextval('s')", want: 2},
		{sql: "SELECT nextval('s')", want: 3},
		{sql: "COMMIT"},
		{sql: "SELECT nextval('s')", want: 4},
		{sql: "BEGIN"},
		{sql: "ALTER SEQUENCE s RESTART WITH 500"},
		{sql: "SELECT nextval('s')", want: 500},
		{sql: "ROLLBACK"},
		{sql: "SELECT nextval('s')", want: 5},
	},
	"altered, dropped and created in a transaction": {
		{sql: "CREATE SEQUENCE s"},
		{sql: "SELECT nextval('s')", want: 1},
		{sql: "BEGIN"},
		{sql: "ALTER SEQUENCE s RESTART WITH 70"},
		{sql: "DROP SEQUENCE s"},
		{sql: "CREATE SEQUENCE s START 20"},
		{sql: "SELECT nextval('s')", want: 20},
		{sql: "COMMIT"},
		{sql: "SELECT nextval('s')", want: 21},
	},
	"values of a session": {
		{sql: "CREATE SEQUENCE a"},
		{sql: "CREATE SEQUENCE b START 50"},
		{sql: "SELECT nextval('a')", want: 1},
		{sql: "SELECT nextval('b')", want: 50},
		{sql: "SELECT setval('a', 9)", want: 9},
		{sql: "SELECT currval('a')", want: 9},
		{sql: "SELECT lastval()", want: 50},
		{sql: "DROP SEQUENCE b"},
		{sql: "SELECT lastval()", err: ErrSequenceStateNotInitialized},
		{sql: "CREATE SEQUENCE b"},
		{sql: "SELECT currval('b')", err: ErrSequenceStateNotInitialized},
	},
	"a failed insert keeps the rest of its values": {
		{sql: "CREATE SEQUENCE s"},
		{sql: "CREATE TABLE t (id BIGINT PRIMARY KEY DEFAULT nextval('s'), n INTEGER CHECK (n < 10))"},
		{sql: "INSERT INTO t (n) VALUES (1), (2), (3)"},
		{sql: "SELECT currval('s')", want: 3},
		{sql: "INSERT INTO t (n) VALUES (1), (2), (99), (4)", err: ErrCheckViolation},
		{sql: "SELECT nextval('s')", want: 7},
	},
	"owned by a column": {
		{sql: "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT)"},
		{sql: "CREATE SEQUENCE s OWNED BY t.n"},
		{sql: "SELECT nextval('s')", want: 1},
		{sql: "TRUNCATE t RESTART IDENTITY"},
		{sql: "SELECT nextval('s')", want: 1},
		{sql: "DROP TABLE t"},
		{sql: "SELECT nextval('s')", err: ErrSequenceNotFound},
	},
	"used by a default": {
		{sql: "CREATE SEQUENCE s"},
		{sql: "CREATE TABLE t (id BIGINT PRIMARY KEY DEFAULT nextval('s'))"},
		{sql: "DROP SEQUENCE s", err: ErrDependentObjects},
		{sql: "DROP TABLE t"},
		{sql: "DROP SEQUENCE s"},
	},
}

func TestSequenceEngines(t *testing.T) {
	engines := map[string]func(t *testing.T) *stdsql.DB{
		"file":   func(t *testing.T) *stdsql.DB { return openTestSequenceDB(t, t.TempDir()) },
		"memory": func(*testing.T) *stdsql.DB { return OpenMemory() },
	}
	for engine, open := range engines {
		for name, steps := range sequenceScripts {
			t.Run(engine+"/"+name, func(t *testing.T) {
				db := open(t)
				defer db.Close()
				c := newSequenceClient(t, db)
				for _, s := range steps {
					var got int64
					var err error
					if strings.HasPrefix(s.sql, "SELECT") {
						got, err = c.value(s.sql)
					} else {
						err = c.exec(s.sql)
					}
					if !errors.Is(err, s.err) || err == nil && got != s.want {
						t.Fatalf("%s = %d, %v, want %d, %v", s.sql, got, err, s.want, s.err)
					}
				}
			})
		}
	}
}

// sequenceAlterCases are the values PostgreSQL 16 gives a transaction that
// alters a sequence at 1, draws own values from it and commits, while another
// session draws others. PostgreSQL makes the other session wait; here its
// values count as drawn before the ALTER. next is nil where the COMMIT must
// fail, because both drew the same values.
var sequenceAlterCases = []struct {
	alter     string
	others    int
	own, next []int64
}{
	{"MAXVALUE 1000", 0, nil, []int64{2, 3}},
	{"MAXVALUE 1000", 0, []int64{2, 3}, []int64{4, 5}},
	{"MAXVALUE 1000", 2, nil, []int64{4, 5}},
	{"MAXVALUE 1000", 2, []int64{2, 3}, nil},
	{"INCREMENT 10", 0, nil, []int64{11, 21}},
	{"INCREMENT 10", 0, []int64{11, 21}, []int64{31, 41}},
	{"INCREMENT 10", 2, nil, []int64{13, 23}},
	{"INCREMENT 10", 2, []int64{11, 21}, nil},
	{"RESTART WITH 50", 0, nil, []int64{50, 51}},
	{"RESTART WITH 50", 0, []int64{50, 51}, []int64{52, 53}},
	{"RESTART WITH 50", 2, nil, []int64{50, 51}},
	{"RESTART WITH 50", 2, []int64{50, 51}, []int64{52, 53}},
	{"MAXVALUE 4 CYCLE", 0, nil, []int64{2, 3}},
	{"MAXVALUE 4 CYCLE", 0, []int64{2, 3}, []int64{4, 1}},
	{"MAXVALUE 4 CYCLE", 2, nil, []int64{4, 1}},
	{"MAXVALUE 4 CYCLE", 2, []int64{2, 3}, nil},
	{"INCREMENT 10 RESTART", 0, nil, []int64{1, 11}},
	{"INCREMENT 10 RESTART", 0, []int64{1, 11}, []int64{21, 31}},
	{"INCREMENT 10 RESTART", 2, nil, []int64{1, 11}},
	{"INCREMENT 10 RESTART", 2, []int64{1, 11}, []int64{21, 31}},
}

func TestSequenceAlterConcurrent(t *testing.T) {
	for _, tc := range sequenceAlterCases {
		for _, end := range []string{"COMMIT", "ROLLBACK"} {
			t.Run(fmt.Sprintf("%s/others=%d/own=%d/%s", tc.alter, tc.others, len(tc.own), end), func(t *testing.T) {
				db := openTestSequenceDB(t, t.TempDir())
				defer db.Close()
				draw := func(c *sequenceClient, want int64) {
					t.Helper()
					if got, err := c.value("SELECT nextval('s')"); err != nil || got != want {
						t.Fatalf("nextval = %d, %v, want %d", got, err, want)
					}
				}
				a, b := newSequenceClient(t, db), newSequenceClient(t, db)
				exec := func(text string) {
					t.Helper()
					if err := a.exec(text); err != nil {
						t.Fatal(text, err)
					}
				}
				exec("CREATE SEQUENCE s")
				draw(b, 1)
				exec("BEGIN")
				exec("ALTER SEQUENCE s " + tc.alter)
				for i := range 2 {
					if i < tc.others {
						draw(b, int64(2+i))
					}
					if i < len(tc.own) {
						draw(a, tc.own[i])
					}
				}
				next := []int64{int64(2 + tc.others), int64(3 + tc.others)}
				if end == "ROLLBACK" {
					exec(end)
				} else if tc.next != nil {
					exec(end)
					next = tc.next
				} else if err := a.exec(end); !errors.Is(err, ErrTransactionConflict) {
					t.Fatalf("COMMIT = %v, want a conflict", err)
				}
				draw(b, next[0])
				draw(a, next[1])
			})
		}
	}
}

// Whatever a killed process had handed out does not come up again.
func TestSequenceCrash(t *testing.T) {
	dir := t.TempDir()
	db := openTestSequenceDB(t, dir)
	defer db.Close()
	c := newSequenceClient(t, db)
	exec := func(text string) {
		t.Helper()
		if err := c.exec(text); err != nil {
			t.Fatal(text, err)
		}
	}
	highest := int64(0)
	draw := func() {
		t.Helper()
		var err error
		if highest, err = c.value("SELECT nextval('s')"); err != nil {
			t.Fatal(err)
		}
	}
	// check opens a copy of the files as a kill would leave them.
	check := func(at string) {
		t.Helper()
		left := t.TempDir()
		if err := os.CopyFS(left, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
		after := openTestSequenceDB(t, left)
		defer after.Close()
		if got := queryInt64(t, after, "SELECT nextval('s')"); got <= highest || got > highest+33 {
			t.Fatalf("%s: a crash after %d continues at %d", at, highest, got)
		}
	}
	exec("CREATE SEQUENCE s")
	check("before the first value")
	for range 70 {
		draw()
		if highest%16 <= 1 {
			check("after a value")
		}
	}
	exec("ALTER SEQUENCE s MAXVALUE 100000")
	check("after ALTER")
	draw()
	check("after ALTER and a value")
	exec("BEGIN")
	exec("ALTER SEQUENCE s RESTART WITH 1000")
	draw()
	exec("COMMIT")
	check("after ALTER in a transaction")
	exec("DROP SEQUENCE s")
	exec("CREATE SEQUENCE s")
	highest = 0
	check("after a new sequence took the name")
}
