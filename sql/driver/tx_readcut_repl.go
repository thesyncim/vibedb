//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver"
)

type (
	driverReadCut        = repldriver.DataReadCut
	driverRelationID     = repldriver.RelationID
	driverSourceRecovery = repldriver.SchemaSourceRecoveryProof
)

const (
	driverSystemTableName            = repldriver.SystemTableName
	driverTransitionCaptureTableName = repldriver.TransitionCaptureTableName
)
