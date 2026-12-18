// Package driver runs SQL sessions and adapts them to database/sql.
// Most Go applications can start with the root vibedb package, which
// exposes the native [Session], [Prepared] and [Cursor] types directly.
//
// # Choose an owner
//
// Use [NewMemorySession] for a private database. For multiple sessions
// on one local catalog, call [Open] once and use [Database.NewSession].
// Each session serves one caller at a time. Close active cursors before
// reusing the session and close every session when finished.
//
// For database/sql, use [OpenPool] with a catalog path or [OpenMemory]
// for an isolated pool with one connection. Importing this package also
// registers the driver name "vibedb". The file DSN is a catalog path.
//
// # Writes and recovery
//
// A prepared statement binds values on each execution. The session owns
// transaction state, including staged changes and savepoints. For durable
// transactions spanning tables, the catalog records a decision that
// recovery can apply to all participants.
//
// Keep the catalog, lock, table directory and any job journal together.
// If persistence fails during commit, close the session, reopen the catalog
// and check whether the write took effect before trying again. Development
// builds can change the file format. See docs/format.md and docs/durability.md.
//
// # Shard integration
//
// [OpenCluster] and [OpenClusterConnector] check single-shard placement
// for an embedded catalog. They start no network service and add no replicas.
// The shard runtime uses [InitializeShardStore] and [OpenShardStore] to
// bind storage to a shard identity.
package driver
