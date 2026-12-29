//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Type aliases and thin forwarders backed by internal/repldriver.
type (
	clusterRouting        = repldriver.ClusterRouting
	placementBinding      = repldriver.PlacementBinding
	insertPreflightState  = repldriver.InsertPreflightState
	ConstraintProgram     = repldriver.ConstraintProgram
	ConstraintBindScratch = repldriver.ConstraintBindScratch
)

// CompileConstraintProgram delegates to repldriver.CompileConstraintProgram.
func CompileConstraintProgram(placementColumns []string, where *sqlast.Expr) *ConstraintProgram {
	return repldriver.CompileConstraintProgram(placementColumns, where)
}

func newClusterRouting(cfg distribution.ClusterConfig) (*clusterRouting, error) {
	return repldriver.NewClusterRouting(cfg)
}

func documentShardKey(
	document []byte,
	binding *placementBinding,
	dst []distribution.Scalar,
	textScratch []byte,
) ([]distribution.Scalar, []byte, error) {
	return repldriver.DocumentShardKey(document, binding, dst, textScratch)
}
