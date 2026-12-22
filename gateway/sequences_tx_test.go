package gateway

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func seqQuery(t *testing.T, c sqlDiagnosticWireSession, text, want string) {
	t.Helper()
	if rows := wireRows(t, c.query(t, text)); len(rows) != 1 || rows[0][0] != want {
		t.Fatalf("%s = %v, want %s", text, rows, want)
	}
}

// Values drawn from a sequence that the transaction altered must not come
// up again after COMMIT.
func TestClusterSequenceAlterInTransaction(t *testing.T) {
	server, _ := newClusterSequenceTestServer(t, new(procedureTestStore))
	a, b := openSQLDiagnosticWireSession(t, server), openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, a.query(t, `CREATE SEQUENCE s`), 'I')
	seqQuery(t, a, `SELECT nextval('s')`, "1")

	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `ALTER SEQUENCE s MAXVALUE 1000`), 'T')
	seqQuery(t, a, `SELECT nextval('s')`, "2")
	seqQuery(t, a, `SELECT nextval('s')`, "3")
	wireRequireOK(t, a.query(t, `COMMIT`), 'I')
	seqQuery(t, b, `SELECT nextval('s')`, "4")

	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `ALTER SEQUENCE s RESTART WITH 500`), 'T')
	seqQuery(t, a, `SELECT nextval('s')`, "500")
	wireRequireOK(t, a.query(t, `COMMIT`), 'I')
	seqQuery(t, a, `SELECT nextval('s')`, "501")

	// A rolled back ALTER leaves the sequence where it was.
	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `ALTER SEQUENCE s RESTART WITH 7`), 'T')
	seqQuery(t, a, `SELECT nextval('s')`, "7")
	wireRequireOK(t, a.query(t, `ROLLBACK`), 'I')
	seqQuery(t, a, `SELECT nextval('s')`, "502")
}

// The values come from PostgreSQL 16, as in the driver's
// TestSequenceAlterConcurrent. The other session uses another gateway.
func TestClusterSequenceAlterConcurrent(t *testing.T) {
	for _, tc := range []struct {
		alter     string
		others    int
		own, next []string
	}{
		{"MAXVALUE 1000", 2, nil, []string{"4", "5"}},
		{"MAXVALUE 1000", 0, []string{"2", "3"}, []string{"4", "5"}},
		{"MAXVALUE 1000", 2, []string{"2", "3"}, nil},
		{"INCREMENT 10", 2, nil, []string{"13", "23"}},
		{"INCREMENT 10", 0, []string{"11", "21"}, []string{"31", "41"}},
		{"INCREMENT 10", 2, []string{"11", "21"}, nil},
		{"RESTART WITH 50", 2, nil, []string{"50", "51"}},
		{"RESTART WITH 50", 2, []string{"50", "51"}, []string{"52", "53"}},
		{"MAXVALUE 4 CYCLE", 2, nil, []string{"4", "1"}},
		{"MAXVALUE 4 CYCLE", 0, []string{"2", "3"}, []string{"4", "1"}},
		{"MAXVALUE 4 CYCLE", 2, []string{"2", "3"}, nil},
	} {
		for _, end := range []string{"COMMIT", "ROLLBACK"} {
			t.Run(fmt.Sprintf("%s/others=%d/own=%d/%s", tc.alter, tc.others, len(tc.own), end), func(t *testing.T) {
				catalog := new(procedureTestStore)
				server, _ := newClusterSequenceTestServer(t, catalog)
				other, _ := newClusterSequenceTestServer(t, catalog)
				a, b := openSQLDiagnosticWireSession(t, server), openSQLDiagnosticWireSession(t, other)
				wireRequireOK(t, a.query(t, `CREATE SEQUENCE s`), 'I')
				seqQuery(t, b, `SELECT nextval('s')`, "1")
				wireRequireOK(t, a.query(t, `BEGIN`), 'T')
				wireRequireOK(t, a.query(t, `ALTER SEQUENCE s `+tc.alter), 'T')
				for i := range 2 {
					if i < tc.others {
						seqQuery(t, b, `SELECT nextval('s')`, strconv.Itoa(2+i))
					}
					if i < len(tc.own) {
						seqQuery(t, a, `SELECT nextval('s')`, tc.own[i])
					}
				}
				next := []string{strconv.Itoa(2 + tc.others), strconv.Itoa(3 + tc.others)}
				if end == "COMMIT" && tc.next == nil {
					requireWireSQLState(t, "COMMIT after both drew", a.query(t, end), "40001")
				} else {
					wireRequireOK(t, a.query(t, end), 'I')
					if end == "COMMIT" {
						next = tc.next
					}
				}
				seqQuery(t, b, `SELECT nextval('s')`, next[0])
				seqQuery(t, a, `SELECT nextval('s')`, next[1])
			})
		}
	}
}

func TestClusterSequenceCreateAndDropInTransaction(t *testing.T) {
	catalog := new(procedureTestStore)
	server, _ := newClusterSequenceTestServer(t, catalog)
	other, _ := newClusterSequenceTestServer(t, catalog)
	a, b := openSQLDiagnosticWireSession(t, server), openSQLDiagnosticWireSession(t, other)

	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `CREATE SEQUENCE s START 5`), 'T')
	wireRequireOK(t, a.query(t, `SAVEPOINT p`), 'T')
	seqQuery(t, a, `SELECT nextval('s')`, "5")
	wireRequireOK(t, a.query(t, `ROLLBACK TO p`), 'T')
	seqQuery(t, a, `SELECT nextval('s')`, "6")
	requireWireSQLState(t, "nextval before COMMIT", b.query(t, `SELECT nextval('s')`), "42P01")
	wireRequireOK(t, a.query(t, `COMMIT`), 'I')
	seqQuery(t, b, `SELECT nextval('s')`, "7")

	// The other gateway's new sequence takes the name first.
	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `CREATE SEQUENCE taken`), 'T')
	wireRequireOK(t, b.query(t, `CREATE SEQUENCE taken START 30`), 'I')
	requireWireSQLState(t, "COMMIT of a taken name", a.query(t, `COMMIT`), "40001")
	seqQuery(t, a, `SELECT nextval('taken')`, "30")

	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `DROP SEQUENCE s`), 'T')
	requireWireSQLState(t, "nextval after DROP", a.query(t, `SELECT nextval('s')`), "42P01")
	wireRequireOK(t, a.query(t, `ROLLBACK`), 'I')
	seqQuery(t, a, `SELECT nextval('s')`, "8")

	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `DROP SEQUENCE s`), 'T')
	wireRequireOK(t, a.query(t, `CREATE SEQUENCE s START 100`), 'T')
	seqQuery(t, a, `SELECT nextval('s')`, "100")
	wireRequireOK(t, a.query(t, `COMMIT`), 'I')
	seqQuery(t, b, `SELECT nextval('s')`, "101")

	wireRequireOK(t, a.query(t, `BEGIN`), 'T')
	wireRequireOK(t, a.query(t, `DROP SEQUENCE s`), 'T')
	wireRequireOK(t, a.query(t, `COMMIT`), 'I')
	requireWireSQLState(t, "nextval after DROP", b.query(t, `SELECT nextval('s')`), "42P01")
}

func TestClusterSequenceSessionValues(t *testing.T) {
	server, _ := newClusterSequenceTestServer(t, new(procedureTestStore))
	c := openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, c.query(t, `CREATE SEQUENCE a`), 'I')
	wireRequireOK(t, c.query(t, `CREATE SEQUENCE b START 50`), 'I')
	seqQuery(t, c, `SELECT nextval('a')`, "1")
	seqQuery(t, c, `SELECT nextval('b')`, "50")
	seqQuery(t, c, `SELECT setval('a', 9)`, "9")
	seqQuery(t, c, `SELECT currval('a')`, "9")
	seqQuery(t, c, `SELECT lastval()`, "50")
	wireRequireOK(t, c.query(t, `DROP SEQUENCE b`), 'I')
	requireWireSQLState(t, "lastval of a dropped sequence", c.query(t, `SELECT lastval()`), "55000")
	wireRequireOK(t, c.query(t, `CREATE SEQUENCE b`), 'I')
	requireWireSQLState(t, "currval of a new sequence", c.query(t, `SELECT currval('b')`), "55000")

	wireRequireOK(t, c.query(t, `BEGIN READ ONLY`), 'T')
	requireWireSQLState(t, "nextval in a read-only transaction", c.query(t, `SELECT nextval('a')`), "25006")
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
	seqQuery(t, c, `SELECT nextval('a')`, "10")
}

// OWNED BY ties a sequence to its column.
func TestClusterSequenceOwnedBy(t *testing.T) {
	server, backend := newClusterSequenceTestServer(t, new(procedureTestStore))
	backend.DDLBatch = func(context.Context, serviceauthz.Authority, uint64, []string) error { return nil }
	c := openSQLDiagnosticWireSession(t, server)
	requireWireSQLState(t, "OWNED BY a missing table", c.query(t, `CREATE SEQUENCE s OWNED BY missing.id`), "42P01")
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `CREATE TABLE owner_t (id BIGINT PRIMARY KEY, n BIGINT)`), 'T')
	wireRequireOK(t, c.query(t, `CREATE SEQUENCE s OWNED BY owner_t.n`), 'T')
	seqQuery(t, c, `SELECT nextval('s')`, "1")
	wireRequireOK(t, c.query(t, `TRUNCATE owner_t RESTART IDENTITY`), 'T')
	seqQuery(t, c, `SELECT nextval('s')`, "1")
	wireRequireOK(t, c.query(t, `DROP TABLE owner_t`), 'T')
	requireWireSQLState(t, "nextval after its table went", c.query(t, `SELECT nextval('s')`), "42P01")
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
}
