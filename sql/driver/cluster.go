//go:build !norepl

package driver

import (
	stdsql "database/sql"
	sqldriver "database/sql/driver"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
)

// OpenClusterConnector opens the SQL database at dsn as a degenerate single-shard
// local cluster and returns a connector that routes every write through the full
// preflight before it reaches the one embedded store.
func OpenClusterConnector(dsn string, cfg distribution.ClusterConfig) (sqldriver.Connector, error) {
	routing, err := replread.ValidateAndCompileCluster(cfg)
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
// reaching the one embedded store, with no network.
func OpenCluster(dsn string, cfg distribution.ClusterConfig) (*stdsql.DB, error) {
	connector, err := OpenClusterConnector(dsn, cfg)
	if err != nil {
		return nil, err
	}
	return stdsql.OpenDB(connector), nil
}

func (c *conn) clusterBinding(table string) *placementBinding {
	if c.db == nil {
		return nil
	}
	return c.db.clusterRoutingState().Binding(table)
}

func (c *conn) clusterRouter() *distribution.Router {
	if r, ok := c.clusterRouterRaw().(*distribution.Router); ok && r != nil {
		return r
	}
	r := distribution.NewRouter()
	c.setClusterRouter(r)
	return r
}

func (c *conn) routeInsertSeedsWithBinding(binding *placementBinding, seeds []seedDocument) error {
	text, err := replread.RouteInsertDocs(binding, seeds, c.pointRaw[:0], func(s seedDocument) []byte { return s.document })
	c.pointRaw = text[:0]
	return err
}

func (c *conn) routeInsertStagedWithBinding(binding *placementBinding, staged []stagedTxMutation) error {
	text, err := replread.RouteInsertDocs(binding, staged, c.pointRaw[:0], func(s stagedTxMutation) []byte { return s.document })
	c.pointRaw = text[:0]
	return err
}

func (c *conn) checkUpsertShardKeyImmutable(table string, current, replacement []byte) error {
	binding := c.clusterBinding(table)
	if binding == nil {
		return nil
	}
	return replread.CheckUpsertShardKeyImmutable(binding, c.clusterRouter(), current, replacement)
}

func (c *conn) routeUpdate(statement *query.DMLStatement, args []any, document []byte) error {
	text, err := c.routeUpdateInto(statement, args, document, c.pointRaw[:0])
	c.pointRaw = text[:0]
	return err
}

func (c *conn) routeUpdateInto(statement *query.DMLStatement, args []any, document, text []byte) ([]byte, error) {
	binding := c.clusterBinding(statement.Table())
	if binding == nil {
		return text, nil
	}
	return replread.RouteUpdateInto(binding, c.clusterRouter(), statement, args, document, text)
}

func (c *conn) routeDelete(statement *query.DMLStatement, args []any) error {
	binding := c.clusterBinding(statement.Table())
	if binding == nil {
		return nil
	}
	return replread.RouteDelete(binding, c.clusterRouter(), statement, args)
}
