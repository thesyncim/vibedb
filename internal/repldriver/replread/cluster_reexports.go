package replread

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// Domain-owned re-exports allowing sql/driver (!norepl) to depend exclusively
// on internal/repldriver/replread rather than importing cluster packages directly.
const (
	KeyspaceWidth            = distribution.KeyspaceWidth
	MutationValidationAccept = replicatedstate.MutationValidationAccept
)

type (
	ClusterConfig           = distribution.ClusterConfig
	NativeMapper            = distribution.NativeMapper
	Router                  = distribution.Router
	DistributedTxnID        = distributedtxn.ID
	DistributedTxnJournal   = distributedtxn.Journal
	ExecutionPinGroupID     = executionpin.ID
	ExecutionPinID          = executionpin.PinID
	AsOfReadCut             = replicatedstate.AsOfReadCut
	DataReadCut             = replicatedstate.DataReadCut
	ExecutionPinReadResult  = replicatedstate.ExecutionPinReadResult
	ExecutionPinScanResult  = replicatedstate.ExecutionPinScanResult
	Machine                 = replicatedstate.Machine
	MutationValidation      = replicatedstate.MutationValidation
	PointReadBatchAdmission = replicatedstate.PointReadBatchAdmission
	PointReadBatchResult    = replicatedstate.PointReadBatchResult
	PointReadResult         = replicatedstate.PointReadResult
	RouteGateReadResult     = replicatedstate.RouteGateReadResult
	RelationID              = replication.RelationID
)

func NewNativeMapper(arity int) *NativeMapper { return distribution.NewNativeMapper(arity) }
func NewRouter() *Router                      { return distribution.NewRouter() }
