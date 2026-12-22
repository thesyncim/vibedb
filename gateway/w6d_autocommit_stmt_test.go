package gateway

import (
	"context"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func TestW6dAutocommitRoutingKeepsDirectPKAndMovesRangeToStmt(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	backend := &PostgreSQLBackend{
		Executor:       h.executor,
		DistributedTxn: h.coord,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1}, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return nil, ErrReplicatedSQLTransactionUnsupported
		},
	}
	session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	cases := []struct {
		sql  string
		want bool
	}{
		{`INSERT INTO messages (id, n) VALUES ('k1', 1)`, false},
		{`UPDATE messages SET n = 2 WHERE id = 'k1'`, false},
		{`DELETE FROM messages WHERE id = 'k1'`, false},
		{`DELETE FROM messages WHERE id IN ('k1', 'k2')`, false},
		{`UPDATE messages SET n = n + 1 WHERE n > 0`, true},
		{`UPDATE messages SET n = 5`, true},
		{`DELETE FROM messages WHERE n > 0`, true},
		{`DELETE FROM messages`, true},
	}
	for _, tc := range cases {
		stmt, err := session.Prepare(t.Context(), tc.sql)
		if err != nil {
			t.Fatalf("Prepare(%q): %v", tc.sql, err)
		}
		pw, ok := stmt.(*postgresWriteStatement)
		if !ok {
			stmt.Close()
			t.Fatalf("Prepare(%q): got %T, want *postgresWriteStatement", tc.sql, stmt)
		}
		got := pw.requireDistributedTx
		stmt.Close()
		if got != tc.want {
			t.Errorf("%q: requireDistributedTx = %v, want %v", tc.sql, got, tc.want)
		}
	}

	// Verify live RF3 range UPDATE and range DELETE work end-to-end on internal/stmt.
	c := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'I')
	updRows := wireRows(t, c.query(t, `UPDATE messages SET n = n + 5 WHERE n >= 10 RETURNING id, n`))
	if len(updRows) != 2 {
		t.Fatalf("range UPDATE RETURNING rows = %v, want 2 rows", updRows)
	}
	delRows := wireRows(t, c.query(t, `DELETE FROM messages WHERE n >= 20 RETURNING id, n`))
	if len(delRows) != 1 || delRows[0][1] != "25" {
		t.Fatalf("range DELETE RETURNING rows = %v, want [[..., 25]]", delRows)
	}
	rem := wireRows(t, c.query(t, `SELECT count(*) FROM messages`))
	if len(rem) != 1 || rem[0][0] != "1" {
		t.Fatalf("remaining count = %v, want 1", rem)
	}
}
