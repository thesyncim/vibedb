package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibegraph/graph"
)

// TestPostgreSQLDDLRefusesPropertyGraphBeforeDispatch proves the cluster
// endpoint refuses unsupported SQL/PGQ property graph clauses at Prepare
// without a statement, a coordinator dispatch, or a query, while accepting
// supported persistent CREATE/DROP PROPERTY GRAPH DDL.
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
			`employees AS reports_to SOURCE KEY (id) REFERENCES employees DESTINATION KEY (manager_id) REFERENCES employees (id) LABEL COLUMN kind)`,
			"CREATE PROPERTY GRAPH LABEL and PROPERTIES clauses are not supported"},
		{`CREATE PROPERTY GRAPH social VERTEX TABLES (employees WHERE id > 0) EDGE TABLES (` +
			`employees AS reports_to SOURCE KEY (id) REFERENCES employees DESTINATION KEY (manager_id) REFERENCES employees (id))`,
			"CREATE PROPERTY GRAPH vertex table WHERE filters are not supported"},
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

	// Supported persistent DDL prepares and dispatches cleanly.
	for _, validSQL := range []string{
		`CREATE PROPERTY GRAPH social VERTEX TABLES (employees KEY (id)) EDGE TABLES (` +
			`employees AS reports_to SOURCE KEY (id) REFERENCES employees DESTINATION KEY (manager_id) REFERENCES employees (id))`,
		`DROP PROPERTY GRAPH IF EXISTS social`,
	} {
		prepared, err := session.Prepare(context.Background(), validSQL)
		if err != nil {
			t.Fatalf("Prepare %q failed: %v", validSQL, err)
		}
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			t.Fatalf("Exec %q failed: %v", validSQL, err)
		}
		if err := prepared.Close(); err != nil {
			t.Fatalf("Close %q failed: %v", validSQL, err)
		}
	}
	if dispatches != 2 {
		t.Fatalf("dispatches = %d, want 2", dispatches)
	}
}

func TestGatewayGraphBinding(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	g := graph.NewDistanceReader(graph.EmptyReader{})
	defer g.Close()
	backend := &PostgreSQLBackend{Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		GraphForSession: func(id pgwire.SessionIdentity) query.GraphReader {
			if id.Database == "graphs" {
				return g
			}
			return nil
		}}
	for _, database := range []string{"graphs", "other"} {
		session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{Database: database})
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		p, err := session.Prepare(t.Context(), "SELECT graph_node_count()")
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		var rows pgwire.BackendRows
		err = p.QueryInto(t.Context(), nil, &rows)
		if database != "graphs" {
			if err == nil {
				t.Fatal("unbound query allowed")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if !rows.Next() {
			t.Fatal("missing row")
		}
		if n, ok := rows.Cell(0).Int64(); !ok || n != 0 {
			t.Fatal(n, ok)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
