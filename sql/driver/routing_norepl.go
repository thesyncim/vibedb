//go:build norepl

package driver

import (
	"github.com/thesyncim/vibedb/distribution"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Minimal routing stubs for standalone norepl builds until cluster.go moves
// behind !norepl (owned by 4B-SEAM-DRIVER-PR3).

type placementBinding struct {
	placement distribution.TablePlacement
}

func newPlacementBinding(distribution.ClusterConfig, string) (placementBinding, bool, error) {
	return placementBinding{}, false, errNoReplBuild
}

func validateShardKeyLocality(string, []string, []string) error {
	return errNoReplBuild
}

func keyContainsShardColumns(keyColumns, shardColumns []string) bool {
	return false
}

type constraintProgram struct{}

func (*placementBinding) compileConstraintProgram(*sqlast.Expr) *constraintProgram {
	return &constraintProgram{}
}

func (*constraintProgram) singleShardRoute(*distribution.Router, []any) (distribution.Route, error) {
	return distribution.Route{}, errNoReplBuild
}

type insertPreflightState struct {
	text []byte
}

func (*insertPreflightState) add(*placementBinding, []byte, int) error {
	return errNoReplBuild
}

func (*placementBinding) insertPreflight([][]byte) (distribution.Route, error) {
	return distribution.Route{}, errNoReplBuild
}

func (*placementBinding) checkShardKeyImmutable(*distribution.Router, distribution.Route, []byte) error {
	return errNoReplBuild
}

func (*placementBinding) checkShardKeyImmutableInto(*distribution.Router, distribution.Route, []byte, []byte) ([]byte, error) {
	return nil, errNoReplBuild
}
