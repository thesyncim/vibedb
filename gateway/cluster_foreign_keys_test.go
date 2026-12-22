package gateway

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Every expected value was read from PostgreSQL 16.
func TestClusterForeignKeyActionsMatchPostgreSQL(t *testing.T) {
	log := func(name string, event ast.TriggerEvent, body string) string {
		t.Helper()
		id, check, err := driver.ReplicatedTriggerCheck(driver.TriggerInfo{Name: name, Function: name, Body: body, Events: uint8(event), After: true})
		if err != nil {
			t.Fatal(err)
		}
		return ", CONSTRAINT " + quoteSQLIdentifier(id) + " CHECK (" + check + ")"
	}
	type step struct{ sql, want string } // rows, or an SQLSTATE
	for _, test := range []struct {
		name   string
		tables [][2]string
		steps  []step
	}{
		{"set default", [][2]string{
			{"p", `CREATE TABLE p (id INTEGER PRIMARY KEY)`},
			{"c", `CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER DEFAULT 7 REFERENCES p (id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT)`},
		}, []step{
			{`INSERT INTO p (id) VALUES (1), (2), (3), (7)`, ""},
			{`INSERT INTO c (id, p) VALUES (10, 1), (20, 2), (30, 3)`, ""},
			{`DELETE FROM p WHERE id = 1`, ""},
			{`UPDATE p SET id = 4 WHERE id = 2`, ""},
			{`SELECT id, p FROM c ORDER BY id`, "10,7;20,7;30,3"},
			{`DELETE FROM p WHERE id = 7`, "23503"},
			{`DELETE FROM c WHERE id < 30`, ""},
			{`DELETE FROM p WHERE id = 7`, ""},
			{`DELETE FROM p WHERE id = 3`, "23503"},
			{`SELECT id, p FROM c ORDER BY id`, "30,3"},
		}},
		{"set null on a required column", [][2]string{
			{"p", `CREATE TABLE p (id INTEGER PRIMARY KEY)`},
			{"c", `CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER NOT NULL REFERENCES p (id) ON DELETE SET NULL ON UPDATE SET NULL)`},
		}, []step{
			{`INSERT INTO p (id) VALUES (1)`, ""},
			{`INSERT INTO c (id, p) VALUES (10, 1)`, ""},
			{`DELETE FROM p WHERE id = 1`, "23502"},
			{`UPDATE p SET id = 2 WHERE id = 1`, "23502"},
			{`SELECT id, p FROM c`, "10,1"},
		}},
		{"a check refuses the cascade", [][2]string{
			{"p", `CREATE TABLE p (id INTEGER PRIMARY KEY)`},
			{"c", `CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id) ON UPDATE CASCADE CHECK (p < 5))`},
		}, []step{
			{`INSERT INTO p (id) VALUES (1)`, ""},
			{`INSERT INTO c (id, p) VALUES (10, 1)`, ""},
			{`UPDATE p SET id = 9 WHERE id = 1`, "23514"},
			{`UPDATE p SET id = 4 WHERE id = 1`, ""},
			{`SELECT id, p FROM c`, "10,4"},
		}},
		{"children that are their parent's key", [][2]string{
			{"p", `CREATE TABLE p (id INTEGER PRIMARY KEY)`},
			{"c", `CREATE TABLE c (id INTEGER PRIMARY KEY REFERENCES p (id) ON UPDATE CASCADE, v INTEGER)`},
			{"g", `CREATE TABLE g (id INTEGER PRIMARY KEY, c INTEGER REFERENCES c (id) ON UPDATE CASCADE ON DELETE CASCADE)`},
		}, []step{
			{`INSERT INTO p (id) VALUES (1), (2), (3)`, ""},
			{`INSERT INTO c (id, v) VALUES (1, 10), (2, 20), (3, 30)`, ""},
			{`INSERT INTO g (id, c) VALUES (1, 1), (2, 2), (3, 3)`, ""},
			{`UPDATE p SET id = id - 1`, ""},
			{`SELECT id, v FROM c ORDER BY id`, "0,10;1,20;2,30"},
			{`SELECT id, c FROM g ORDER BY id`, "1,0;2,1;3,2"},
			{`DELETE FROM p WHERE id = 1`, "23503"},
			{`DELETE FROM c WHERE id = 1`, ""},
			{`SELECT id, c FROM g ORDER BY id`, "1,0;3,2"},
		}},
		{"a tree", [][2]string{
			{"p", `CREATE TABLE p (id INTEGER PRIMARY KEY, up INTEGER REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE)`},
			{"r", `CREATE TABLE r (id INTEGER PRIMARY KEY, up INTEGER REFERENCES r (id))`},
		}, []step{
			{`INSERT INTO p (id, up) VALUES (3, 1), (1, NULL), (2, 1), (4, 2)`, ""},
			{`UPDATE p SET id = 5 WHERE id = 2`, ""},
			{`SELECT id, up FROM p ORDER BY id`, "1,<NULL>;3,1;4,5;5,1"},
			{`DELETE FROM p WHERE id = 5`, ""},
			{`SELECT id, up FROM p ORDER BY id`, "1,<NULL>;3,1"},
			{`DELETE FROM p WHERE id = 1`, ""},
			{`SELECT id, up FROM p`, ""},
			{`INSERT INTO r (id, up) VALUES (1, 1), (2, 1)`, ""},
			{`DELETE FROM r WHERE id = 1`, "23503"},
			{`DELETE FROM r`, ""},
		}},
		{"the statement's own triggers run first", [][2]string{
			{"audit_p", `CREATE TABLE audit_p (id INTEGER PRIMARY KEY)`},
			{"audit_c", `CREATE TABLE audit_c (id INTEGER PRIMARY KEY, p INTEGER REFERENCES audit_p (id))`},
			{"p", `CREATE TABLE p (id INTEGER PRIMARY KEY` +
				log("p_log", ast.TriggerDelete, "BEGIN INSERT INTO audit_p (id) VALUES (OLD.id); RETURN NULL; END;") + ")"},
			{"c", `CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id) ON DELETE CASCADE` +
				log("c_log", ast.TriggerDelete, "BEGIN INSERT INTO audit_c (id, p) VALUES (OLD.id, OLD.p); RETURN NULL; END;") + ")"},
		}, []step{
			{`INSERT INTO p (id) VALUES (1)`, ""},
			{`INSERT INTO c (id, p) VALUES (10, 1)`, ""},
			{`DELETE FROM p WHERE id = 1`, ""},
			{`SELECT id FROM audit_p`, "1"},
			{`SELECT id, p FROM audit_c`, "10,1"},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var tables []struct{ name, ddl string }
			for _, table := range test.tables {
				tables = append(tables, struct{ name, ddl string }{table[0], table[1]})
			}
			exec, _ := buildFKTestSnapshot(t, tables, false)
			coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
				Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
				Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
			})
			if err != nil {
				t.Fatal(err)
			}
			auth := serviceauthz.Authority{Generation: 1}
			auth.Node[0] = 2
			server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
				Executor: exec, DistributedTxn: coord,
				Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return auth, nil },
			}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			c := openSQLDiagnosticWireSession(t, server)
			for _, s := range test.steps {
				frames := c.query(t, s.sql)
				var got string
				if errs := frames['E']; len(errs) != 0 {
					got = wireErrorSQLState(t, frames)
				} else {
					var rows []string
					for _, row := range wireRows(t, frames) {
						rows = append(rows, strings.Join(row, ","))
					}
					got = strings.Join(rows, ";")
				}
				if got != s.want {
					t.Fatalf("%s: got %q, want %q", s.sql, got, s.want)
				}
			}
		})
	}
}
