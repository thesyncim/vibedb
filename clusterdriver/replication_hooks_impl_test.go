package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// ReplicationHooks defines the narrow boundary separating standalone SQL
// execution from replicated/cluster metadata, ownership cuts, and system tables.
//
// In default builds, defaultReplicationHooks delegates directly to the active
// replicatedstate implementation with zero allocations. In builds tagged
// -tags norepl, replication_hooks_norepl.go supplies a no-op stub with zero
// replication package imports.
type ReplicationHooks interface {
	// Enabled reports whether replication support is compiled into this binary.
	Enabled() bool
	// SystemTableName returns the reserved catalog table name for replication
	// metadata (empty when disabled).
	SystemTableName() string
	// TransitionCaptureTableName returns the reserved capture table name used
	// during schema transitions (empty when disabled).
	TransitionCaptureTableName() string
	// IsSystemTable reports whether name refers to a replication-owned internal
	// table that must stay hidden from user SQL queries.
	IsSystemTable(name string) bool
	// HasReplicatedApply reports whether d owns an active replicated apply table.
	HasReplicatedApply(d *database) bool
	// HasChildStageClaim reports whether d currently holds a child stage claim.
	HasChildStageClaim(d *database) bool
	// HasActiveReadCut reports whether state is bound to a replicated DataReadCut.
	HasActiveReadCut(state *txTable) bool
}

type activeReplicationHooks struct{}

var (
	defaultReplicationHooks ReplicationHooks = activeReplicationHooks{}
	_                       ReplicationHooks = activeReplicationHooks{}
)

func (activeReplicationHooks) Enabled() bool { return true }

func (activeReplicationHooks) SystemTableName() string {
	return replicatedstate.SystemTableName
}

func (activeReplicationHooks) TransitionCaptureTableName() string {
	return replicatedstate.TransitionCaptureTableName
}

func (activeReplicationHooks) IsSystemTable(name string) bool {
	return name == replicatedstate.SystemTableName ||
		name == replicatedstate.TransitionCaptureTableName
}

func (activeReplicationHooks) HasReplicatedApply(d *database) bool {
	return d != nil && sqldriver.DatabaseCoreStoreOps(d).ReplicatedApplyTable() != nil
}

func (activeReplicationHooks) HasChildStageClaim(d *database) bool {
	return d != nil && sqldriver.DatabaseCoreStoreOps(d).GetClusterSlot(sqldriver.ClusterSlotReplicatedChildStageClaim) != nil
}

func (activeReplicationHooks) HasActiveReadCut(state *txTable) bool {
	return state != nil
}
