package clusterdriver

import (
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Database wraps a standalone *sqldriver.Database so cluster and replication
// methods live exclusively in clusterdriver rather than on sql/driver.Database.
type Database struct {
	*sqldriver.Database
}

// WrapDatabase wraps db in a clusterdriver.Database handle.
func WrapDatabase(db *sqldriver.Database) *Database {
	if db == nil {
		return nil
	}
	return &Database{Database: db}
}

func wrapOpenedDatabase(ops sqldriver.DriverStoreOps) *Database {
	if ops == nil {
		return nil
	}
	return WrapDatabase(sqldriver.DatabaseFromStoreOps(ops))
}

// Core returns the underlying *sqldriver.Database.
func (d *Database) Core() *sqldriver.Database {
	if d == nil {
		return nil
	}
	return d.Database
}

// StoreOps returns the DriverStoreOps view of d's underlying database.
func (d *Database) StoreOps() (sqldriver.DriverStoreOps, bool) {
	if d == nil || d.Database == nil {
		return nil, false
	}
	return d.Database.StoreOps()
}

// ConnectorHost returns the ConnectorHost view of d's owning connector.
func (d *Database) ConnectorHost() sqldriver.ConnectorHost {
	if d == nil || d.Database == nil {
		return nil
	}
	return d.Database.ConnectorHost()
}

// Cluster schema constants and helpers re-exported from sql/driver.
const (
	ClusterSchemaOnline       = sqldriver.ClusterSchemaOnline
	ClusterSchemaProvisioning = sqldriver.ClusterSchemaProvisioning
)

func ClusterCoveringIndex(index *sqlast.CreateIndexStmt) bool {
	return sqldriver.ClusterCoveringIndex(index)
}

func CoveringIndexLocator(primaryKeys, include []string) ([]string, bool) {
	return sqldriver.CoveringIndexLocator(primaryKeys, include)
}

func ValidateClusterSchemaStatement(text string, statement *sqlast.Statement, path sqldriver.ClusterSchemaPath) error {
	return sqldriver.ValidateClusterSchemaStatement(text, statement, path)
}

func ReplicatedDeclaredTriggers(ct *sqlast.CreateTableStmt) ([]sqldriver.TriggerInfo, error) {
	return sqldriver.ReplicatedDeclaredTriggers(ct)
}

func BindConflictDefaults(action *sqlast.InsertConflictUpdate, constraints *sqldriver.ClusterTableConstraints, maxBytes int, env sqldriver.ExprEnv) (*sqlast.InsertConflictUpdate, error) {
	return sqldriver.BindConflictDefaults(action, constraints, maxBytes, env)
}

// Core aliases shared inside clusterdriver during the Lane C2 transition.
type (
	database               = sqldriver.DatabaseCore
	dbConnector            = sqldriver.ConnectorCore
	table                  = sqldriver.TableCore
	retiredTable           = sqldriver.RetiredTable
	tableMeta              = sqldriver.TableMeta
	schemaMeta             = sqldriver.SchemaMeta
	schemaFieldMeta        = sqldriver.SchemaFieldMeta
	indexMeta              = sqldriver.IndexMeta
	catalogFile            = sqldriver.CatalogFile
	catalogFileVibe        = sqldriver.CatalogFileVibe
	schemaDDLTransform     = sqldriver.SchemaDDLTransform
	graphPredicate         = sqldriver.GraphPredicate
	tx                     = sqldriver.TxCore
	txTable                = sqldriver.TxTableCore
	txMutation             = sqldriver.TxMutation
	stagedTxMutation       = sqldriver.StagedTxMutation
	transactionTableLayout = sqldriver.TransactionTableLayout
	catalogLayoutIdentity  = sqldriver.LayoutToken
	uint64Map[V any]       = sqldriver.Uint64Map[V]
)

// Core error aliases used inside clusterdriver.
var (
	ErrDatabaseClosed    = sqldriver.ErrDatabaseClosed
	errTriggerDependency = sqldriver.ErrTriggerDependency
	errGraphProjection   = sqldriver.ErrGraphProjection
	errGraphID           = sqldriver.ErrGraphID
	errGraphWeight       = sqldriver.ErrGraphWeight
	errGraphEdgeID       = sqldriver.ErrGraphEdgeID
)

// Core function aliases used inside clusterdriver.
var (
	unwrapCatalogEnvelope = sqldriver.UnwrapCatalogEnvelope
)

// Core constant aliases used inside clusterdriver.
const (
	clusterDefaultVirtualBucketBits = sqldriver.ClusterDefaultVirtualBucketBits
	clusterCurrentTupleVersion      = sqldriver.ClusterCurrentTupleVersion
	clusterNativeMapperVersion      = sqldriver.ClusterNativeMapperVersion
	clusterMaxRelationsPerBundle    = sqldriver.ClusterMaxRelationsPerBundle
)
