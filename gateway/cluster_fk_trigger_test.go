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

func TestClusterForeignKeyCascadeTriggers(t *testing.T) {
	binding := func(name string, event ast.TriggerEvent, after bool, body string) string {
		t.Helper()
		id, check, err := driver.ReplicatedTriggerCheck(driver.TriggerInfo{Name: name, Function: name, Body: body, Events: uint8(event), After: after})
		if err != nil {
			t.Fatal(err)
		}
		return ", CONSTRAINT " + quoteSQLIdentifier(id) + " CHECK (" + check + ")"
	}
	children := "CREATE TABLE children (id TEXT PRIMARY KEY, code TEXT REFERENCES parents(code) ON DELETE CASCADE ON UPDATE CASCADE, n INTEGER" +
		binding("bump", ast.TriggerUpdate, false, "BEGIN NEW.n := OLD.n + 1; RETURN NEW; END;") +
		binding("log_update", ast.TriggerUpdate, true, "BEGIN INSERT INTO audit (id,n) VALUES (NEW.id, NEW.n); RETURN NULL; END;") +
		binding("log_delete", ast.TriggerDelete, true, "BEGIN INSERT INTO audit (id,n) VALUES (OLD.id, OLD.n); RETURN NULL; END;") + ")"
	exec, _ := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", "CREATE TABLE parents (id TEXT PRIMARY KEY, code TEXT)"},
		{"children", children},
		{"audit", "CREATE TABLE audit (id TEXT PRIMARY KEY, n INTEGER)"},
	}, false)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	auth := serviceauthz.Authority{Generation: 1}
	auth.Node[0] = 2
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{Executor: exec, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return auth, nil }, DistributedTxn: coord}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	c := openSQLDiagnosticWireSession(t, server)
	ok := func(q string) { t.Helper(); wireRequireOK(t, c.query(t, q), 'I') }
	want := func(q, value string) {
		t.Helper()
		frames := c.query(t, q)
		wireRequireOK(t, frames, 'I')
		rows := wireRows(t, frames)
		if value == "" && len(rows) == 0 {
			return
		}
		if len(rows) != 1 || len(rows[0]) != 1 || strings.Trim(rows[0][0], "\"") != value {
			t.Fatalf("%s got %v, want %q", q, rows, value)
		}
	}
	ok("INSERT INTO parents (id,code) VALUES ('p','v1')")
	ok("INSERT INTO children (id,code,n) VALUES ('c','v1',1)")
	ok("CREATE ROLE parent_writer")
	ok("GRANT UPDATE, SELECT, DELETE ON parents TO parent_writer")
	ok("SET ROLE parent_writer")
	const update = "UPDATE parents SET code='v2' WHERE id='p'"
	const del = "DELETE FROM parents WHERE id='p'"
	for _, q := range []string{update, del} {
		if f := sqlDiagnosticErrorFields(t, c.query(t, q)); f['C'] != "42501" || !strings.Contains(f['M'], "audit") {
			t.Fatalf("%s got %q", q, f)
		}
	}
	ok("RESET ROLE")
	want("SELECT code FROM parents WHERE id='p'", "v1")
	want("SELECT n FROM children WHERE id='c'", "1")
	want("SELECT n FROM audit WHERE id='c'", "")
	ok(update)
	want("SELECT code FROM children WHERE id='c'", "v2")
	want("SELECT n FROM children WHERE id='c'", "2")
	want("SELECT n FROM audit WHERE id='c'", "2")
	if code := wireErrorSQLState(t, c.query(t, del)); code != "23505" {
		t.Fatalf("expected duplicate from audit, got %q", code)
	}
	want("SELECT code FROM parents WHERE id='p'", "v2")
	want("SELECT n FROM children WHERE id='c'", "2")
	ok("DELETE FROM audit WHERE id='c'")
	ok(del)
	want("SELECT n FROM children WHERE id='c'", "")
	want("SELECT n FROM audit WHERE id='c'", "2")
}
