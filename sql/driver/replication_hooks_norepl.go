//go:build norepl

package driver

// ReplicationHooks defines the narrow boundary separating standalone SQL
// execution from replicated/cluster metadata, ownership cuts, and system tables.
//
// Builds tagged -tags norepl supply disabledReplicationHooks with zero imports
// of replicatedstate, raftstore, rangesplit, requestledger, distributedtxn, or
// protobuf packages.
type ReplicationHooks interface {
	Enabled() bool
	SystemTableName() string
	TransitionCaptureTableName() string
	IsSystemTable(name string) bool
	HasReplicatedApply(d *database) bool
	HasChildStageClaim(d *database) bool
	HasActiveReadCut(state *txTable) bool
}

type disabledReplicationHooks struct{}

var (
	defaultReplicationHooks ReplicationHooks = disabledReplicationHooks{}
	_                       ReplicationHooks = disabledReplicationHooks{}
)

func (disabledReplicationHooks) Enabled() bool                      { return false }
func (disabledReplicationHooks) SystemTableName() string            { return "" }
func (disabledReplicationHooks) TransitionCaptureTableName() string { return "" }
func (disabledReplicationHooks) IsSystemTable(string) bool          { return false }
func (disabledReplicationHooks) HasReplicatedApply(*database) bool  { return false }
func (disabledReplicationHooks) HasChildStageClaim(*database) bool  { return false }
func (disabledReplicationHooks) HasActiveReadCut(*txTable) bool     { return false }
