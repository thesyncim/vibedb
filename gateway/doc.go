// Package gateway routes SQL to the shards that own the requested rows.
//
// A static deployment pins a routing [Snapshot] for a request. The snapshot
// identifies the endpoints and the operations that can span them.
//
// In a three-replica deployment, [ReplicatedExecutor] checks the generation
// of each route. Replicated request ledgers let the gateway recover a write
// whose reply was lost. Multi-group writes also need a transaction decision.
//
// Authenticate and authorize callers before passing work to an executor.
// See docs/reference/protocols.md for the two transports and
// docs/design/exactly-once-writes.md for the identity to preserve on retry.
package gateway
