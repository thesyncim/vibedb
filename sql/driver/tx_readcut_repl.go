//go:build !norepl

package driver

type driverReadCut interface {
	FullOwnership() bool
	OwnsKey(relation uint16, key []byte) bool
}

type driverRelationID = uint16

const (
	driverSystemTableName            = clusterSystemTableName
	driverTransitionCaptureTableName = clusterTransitionCaptureTableName
)
