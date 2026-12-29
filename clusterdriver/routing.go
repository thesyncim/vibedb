package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Type aliases and forwarders backed by internal/repldriver.
type (
	ClusterConfig         = repldriver.ClusterConfig
	ClusterRouting        = repldriver.ClusterRouting
	PlacementBinding      = repldriver.PlacementBinding
	InsertPreflightState  = repldriver.InsertPreflightState
	ConstraintProgram     = repldriver.ConstraintProgram
	ConstraintBindScratch = repldriver.ConstraintBindScratch
)

// CompileConstraintProgram delegates to repldriver.CompileConstraintProgram.
func CompileConstraintProgram(placementColumns []string, where *sqlast.Expr) *ConstraintProgram {
	return repldriver.CompileConstraintProgram(placementColumns, where)
}

// NewClusterRouting validates and compiles cfg into a ClusterRouting table map.
func NewClusterRouting(cfg ClusterConfig) (*ClusterRouting, error) {
	return repldriver.NewClusterRouting(cfg)
}

// DocumentShardKey extracts the shard key scalars for binding from document.
func DocumentShardKey(
	document []byte,
	binding *PlacementBinding,
	dst []repldriver.Scalar,
	textScratch []byte,
) ([]repldriver.Scalar, []byte, error) {
	return repldriver.DocumentShardKey(document, binding, dst, textScratch)
}
