package clusterdriver

import (
	stdsql "database/sql"
	stdsqldriver "database/sql/driver"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// OpenClusterConnector opens the SQL database at dsn as a degenerate single-shard
// local cluster and returns a connector that routes every write through the full
// preflight before it reaches the one embedded store.
func OpenClusterConnector(dsn string, cfg replread.ClusterConfig) (stdsqldriver.Connector, error) {
	routing, err := replread.ValidateAndCompileCluster(cfg)
	if err != nil {
		return nil, err
	}
	adapter := newRoutingAdapter(routing)
	return sqldriver.OpenConnectorWithSetup(dsn, func(host sqldriver.DriverHost) error {
		host.SetClusterRouting(adapter)
		return wrapShardErr(routing.ValidateOpenedSchema(driverHostAdapter{h: host}))
	})
}

// OpenCluster opens dsn as a degenerate single-shard local cluster and returns a
// *sql.DB whose writes route through the full router and write preflight before
// reaching the one embedded store, with no network.
func OpenCluster(dsn string, cfg replread.ClusterConfig) (*stdsql.DB, error) {
	connector, err := OpenClusterConnector(dsn, cfg)
	if err != nil {
		return nil, err
	}
	return stdsql.OpenDB(connector), nil
}
