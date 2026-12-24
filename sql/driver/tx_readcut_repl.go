//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

type (
	driverReadCut        = replicatedstate.DataReadCut
	driverRelationID     = replication.RelationID
	driverSourceRecovery = replicatedstate.SchemaSourceRecoveryProof
)

const (
	driverSystemTableName            = replicatedstate.SystemTableName
	driverTransitionCaptureTableName = replicatedstate.TransitionCaptureTableName
)
