package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// TestPostgreSQLDDLRefusesPropertyGraphBeforeDispatch proves the cluster
// endpoint refuses property graph DDL at Prepare as an unsupported feature,
// without a statement, a coordinator dispatch, or a query.
func TestPostgreSQLDDLRefusesPropertyGraphBeforeDispatch(t *testing.T) {
	executor, transport := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	dispatches := 0
	backend := &PostgreSQLBackend{
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		DDL: func(context.Context, serviceauthz.Authority, string) error {
			dispatches++
			return nil
		},
	}
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	for _, tc := range []struct{ sql, reason string }{
		{`CREATE PROPERTY GRAPH social VERTEX TABLES (employees KEY (id)) EDGE TABLES (` +
			`employees AS reports_to SOURCE KEY (id) REFERENCES employees DESTINATION KEY (manager_id) REFERENCES employees (id))`,
			"CREATE PROPERTY GRAPH is not supported"},
		{`DROP PROPERTY GRAPH IF EXISTS social`, "DROP PROPERTY GRAPH is not supported"},
	} {
		prepared, err := session.Prepare(context.Background(), tc.sql)
		var unsupported *sqlast.FeatureNotSupportedError
		if !errors.As(err, &unsupported) || unsupported.Msg != tc.reason {
			t.Fatalf("Prepare %q error = %T %v, want feature refusal %q", tc.sql, err, err, tc.reason)
		}
		if prepared != nil {
			t.Fatalf("Prepare %q returned a prepared statement", tc.sql)
		}
	}
	if dispatches != 0 || transport.queries != 0 {
		t.Fatalf("refused property graph DDL dispatched DDL=%d queries=%d", dispatches, transport.queries)
	}
	if len(session.(*postgresSession).statements) != 0 {
		t.Fatal("refused property graph DDL leaked a session statement")
	}
}
