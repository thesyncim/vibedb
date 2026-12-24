//go:build norepl

package driver

type driverReadCut struct{}

func (*driverReadCut) FullOwnership() bool                   { return true }
func (*driverReadCut) OwnsKey(driverRelationID, []byte) bool { return true }

type driverRelationID uint16

type driverSourceRecovery struct{}

const (
	driverSystemTableName            = ""
	driverTransitionCaptureTableName = ""
)
