//go:build !norepl

package driver

import (
	stdsql "database/sql"
	sqldriver "database/sql/driver"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/query"
)

// OpenClusterConnector opens the SQL database at dsn as a degenerate single-shard
// local cluster and returns a connector that routes every write through the full
// preflight before it reaches the one embedded store. cfg supplies the static
// distributions, placements, and one manifest per distribution; it is validated,
// and the uniqueness-locality invariant is checked against the opened schema,
// before the connector is returned. There is no network. It shares the ordinary
// driver's catalog ownership, so the returned connector must be closed, and it
// leaves Open, OpenConnector, and the default non-distributed behavior unchanged.
func OpenClusterConnector(dsn string, cfg distribution.ClusterConfig) (sqldriver.Connector, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	routing, err := newClusterRouting(cfg)
	if err != nil {
		return nil, err
	}
	connector, err := openConnector(dsn)
	if err != nil {
		return nil, err
	}
	connector.db.setClusterRoutingState(routing)
	if err := routing.ValidateOpenedSchema(connector.db.replDriverHost()); err != nil {
		_ = connector.Close()
		return nil, err
	}
	return connector, nil
}

// OpenCluster opens dsn as a degenerate single-shard local cluster and returns a
// *sql.DB whose writes route through the full router and write preflight before
// reaching the one embedded store, with no network. It is the opt-in distributed
// facade over the ordinary driver: absent a cluster configuration, sql.Open and
// the default non-distributed behavior are unchanged. See OpenClusterConnector.
func OpenCluster(dsn string, cfg distribution.ClusterConfig) (*stdsql.DB, error) {
	connector, err := OpenClusterConnector(dsn, cfg)
	if err != nil {
		return nil, err
	}
	return stdsql.OpenDB(connector), nil
}

// clusterBinding returns the placement binding for table when this connection
// runs under a cluster configuration and the table is placed, or nil otherwise.
// The nil-configuration fast path allocates nothing, keeping the default
// non-distributed write path unchanged.
func (c *conn) clusterBinding(table string) *placementBinding {
	if c.db == nil {
		return nil
	}
	return c.db.clusterRoutingState().Binding(table)
}

// clusterRouter returns this connection's Router, creating it on first use. One
// Router per connection is safe because database/sql never uses a connection
// concurrently, and the Router reuses scratch buffers across calls.
func (c *conn) clusterRouter() *distribution.Router {
	if r, ok := c.clusterRouterRaw().(*distribution.Router); ok && r != nil {
		return r
	}
	r := distribution.NewRouter()
	c.setClusterRouter(r)
	return r
}

func routeInsertDocsWithBinding[T any](c *conn, binding *placementBinding, items []T, docOf func(T) []byte) error {
	if binding == nil {
		return nil
	}
	state := insertPreflightState{Text: c.pointRaw[:0]}
	defer func() { c.pointRaw = state.Text[:0] }()
	for i := range items {
		if err := state.Add(binding, docOf(items[i]), i); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) routeInsertSeedsWithBinding(
	binding *placementBinding,
	seeds []seedDocument,
) error {
	return routeInsertDocsWithBinding(c, binding, seeds, func(s seedDocument) []byte { return s.document })
}

func (c *conn) routeInsertStagedWithBinding(
	binding *placementBinding,
	staged []stagedTxMutation,
) error {
	return routeInsertDocsWithBinding(c, binding, staged, func(s stagedTxMutation) []byte { return s.document })
}

// checkUpsertShardKeyImmutable proves that a conflicting INSERT post-image
// remains on the current row's physical shard.
func (c *conn) checkUpsertShardKeyImmutable(
	table string,
	current []byte,
	replacement []byte,
) error {
	binding := c.clusterBinding(table)
	if binding == nil {
		return nil
	}
	documents := [1][]byte{current}
	route, err := binding.InsertPreflight(documents[:])
	if err != nil {
		return err
	}
	return binding.CheckShardKeyImmutable(c.clusterRouter(), route, replacement)
}

// routeUpdate enforces the current write rules for a placed whole-document
// UPDATE: its predicate must resolve to exactly one physical shard, and the
// replacement document must not move the row to another shard.
func (c *conn) routeUpdate(statement *query.DMLStatement, args []any, document []byte) error {
	text, err := c.routeUpdateInto(
		statement, args, document, c.pointRaw[:0],
	)
	c.pointRaw = text[:0]
	return err
}

// routeUpdateInto is routeUpdate with caller-owned text scratch.
func (c *conn) routeUpdateInto(
	statement *query.DMLStatement,
	args []any,
	document []byte,
	text []byte,
) ([]byte, error) {
	binding := c.clusterBinding(statement.Table())
	if binding == nil {
		return text, nil
	}
	router := c.clusterRouter()
	program := binding.CompileBoundConstraintProgram(repldriver.MutationWhere(statement))
	route, err := program.SingleShardRoute(router, args)
	if err != nil {
		return text, err
	}
	return binding.CheckShardKeyImmutableInto(router, route, document, text[:0])
}

// routeDelete enforces the current single-shard-only rule for a placed DELETE:
// its predicate must resolve to exactly one physical shard.
func (c *conn) routeDelete(statement *query.DMLStatement, args []any) error {
	binding := c.clusterBinding(statement.Table())
	if binding == nil {
		return nil
	}
	program := binding.CompileBoundConstraintProgram(repldriver.MutationWhere(statement))
	_, err := program.SingleShardRoute(c.clusterRouter(), args)
	return err
}
