package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// FrontendDrainRuntimeCatalogRowReader is the local canonical source used
// during embedded-gateway recovery. It obtains the serving fence from the
// catalog owner itself and reads each call's fixed control-plane points as one
// linearizable point batch: one ReadIndex and one applied state of the owner's
// machine. It deliberately has no arbitrary relation or key escape hatch.
type FrontendDrainRuntimeCatalogRowReader struct {
	owner   frontendDrainRuntimeCatalogOwner
	group   FrontendDrainRuntimeCatalogRoute
	command raftservice.CommandFence
}

// frontendDrainRuntimeCatalogOwner is kept narrow so the row reader's
// serialization and fence rules can be tested without constructing a full
// peer. Production construction uses *raftservice.ExecutionOwners.
type frontendDrainRuntimeCatalogOwner interface {
	Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error)
	ReadPointBatch(context.Context, raftservice.PointReadBatchRequest) (raftservice.PointReadBatchResult, raftservice.PointReadLease, error)
}

// NewFrontendDrainRuntimeCatalogRowReader binds one local ExecutionOwners
// instance to the reserved catalog route. route must be the authenticated
// catalog route loaded from the immutable/active route seed; its command is
// used as the lower bound for owner command progression.
func NewFrontendDrainRuntimeCatalogRowReader(
	owners *raftservice.ExecutionOwners, route ReplicatedRoute, relation replication.RelationID,
) (*FrontendDrainRuntimeCatalogRowReader, error) {
	if owners == nil || !catalogBootstrapRoute(route) || relation == 0 || relation > replication.MaxRelationID ||
		!route.Command.Valid() || route.AllocationGeneration == 0 {
		return nil, ErrReplicatedCatalog
	}
	return newFrontendDrainRuntimeCatalogRowReader(owners, FrontendDrainRuntimeCatalogRoute{
		Group: route.Group, AllocationGeneration: route.AllocationGeneration,
		Command: route.Command, Relation: relation,
	})
}

// NewFrontendDrainRuntimeCatalogRowReaderForCatalogRoute binds the fixed
// control-plane row grammar directly to a certified catalog route. Physical
// storage startup has the retained RF3 group and command fence before it has a
// gateway manifest, so it must not manufacture the other public route digests
// merely to construct this reader.
func NewFrontendDrainRuntimeCatalogRowReaderForCatalogRoute(
	owners *raftservice.ExecutionOwners, route FrontendDrainRuntimeCatalogRoute,
) (*FrontendDrainRuntimeCatalogRowReader, error) {
	if owners == nil || !route.Valid() {
		return nil, ErrReplicatedCatalog
	}
	return newFrontendDrainRuntimeCatalogRowReader(owners, route)
}

func newFrontendDrainRuntimeCatalogRowReader(
	owner frontendDrainRuntimeCatalogOwner, route FrontendDrainRuntimeCatalogRoute,
) (*FrontendDrainRuntimeCatalogRowReader, error) {
	if owner == nil || !route.Valid() {
		return nil, ErrReplicatedCatalog
	}
	return &FrontendDrainRuntimeCatalogRowReader{owner: owner, group: route, command: route.Command}, nil
}

func (reader *FrontendDrainRuntimeCatalogRowReader) probe(
	ctx context.Context,
) (raftservice.ServingState, FrontendDrainRuntimeCatalogRoute, error) {
	if reader == nil || reader.owner == nil || ctx == nil || !reader.group.Valid() || !reader.command.Valid() {
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, ErrReplicatedCatalog
	}
	state, err := reader.owner.Probe(ctx, reader.group.Group)
	if err != nil {
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, err
	}
	fence := state.Fence()
	if fence.Group != reader.group.Group {
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, fmt.Errorf("%w: catalog row owner group mismatch want=%+v got=%+v", ErrReplicatedCatalogConflict, reader.group.Group, fence.Group)
	}
	if fence.AllocationGeneration != reader.group.AllocationGeneration {
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, fmt.Errorf("%w: catalog row owner allocation mismatch want=%d got=%d", ErrReplicatedCatalogConflict, reader.group.AllocationGeneration, fence.AllocationGeneration)
	}
	if !fence.Command.Valid() || fence.MemberID == 0 || fence.StoreID == ([16]byte{}) ||
		fence.NodeIncarnation == 0 || fence.Term == 0 {
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, fmt.Errorf("%w: catalog row owner fence incomplete fence=%+v", ErrReplicatedCatalogConflict, fence)
	}
	if state.Status.MemberID != state.Identity.MemberID {
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, fmt.Errorf("%w: catalog row owner member mismatch identity=%d status=%d", ErrReplicatedCatalogConflict, state.Identity.MemberID, state.Status.MemberID)
	}
	if state.Status.LeaderID != state.Identity.MemberID {
		// Leadership is transient owner state, not catalog corruption.
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, fmt.Errorf("%w: catalog row owner is not leader identity=%d leader=%d term=%d", raftmodel.ErrNotLeader, state.Identity.MemberID, state.Status.LeaderID, state.Status.Term)
	}
	if !catalogCommandProgression(reader.command, fence.Command) {
		return raftservice.ServingState{}, FrontendDrainRuntimeCatalogRoute{}, fmt.Errorf("%w: catalog row owner command regressed floor=%+v got=%+v", ErrReplicatedCatalogConflict, reader.command, fence.Command)
	}
	route := reader.group
	route.Command = fence.Command
	return state, route, nil
}

// ReadFrontendDrainRuntimeCatalogRoute returns the current owner command and
// exact catalog route. The command is refreshed from the serialized owner on
// every call; the constructor's command is only a monotonic lower bound.
func (reader *FrontendDrainRuntimeCatalogRowReader) ReadFrontendDrainRuntimeCatalogRoute(
	ctx context.Context,
) (FrontendDrainRuntimeCatalogRoute, error) {
	_, route, err := reader.probe(ctx)
	return route, err
}

// ReadFrontendDrainRuntimeRows reads every key in one linearizable point
// batch under one exact serving fence. The owner takes one ReadIndex and the
// machine copies every point under one hold of its publication lock, so all
// rows come from one applied state; separate point reads would each see the
// newest state and could straddle a commit in the same term. The caller
// receives detached bytes only after the batch has passed its final authority
// check. Owner and transport errors are returned unchanged.
func (reader *FrontendDrainRuntimeCatalogRowReader) ReadFrontendDrainRuntimeRows(
	ctx context.Context, keys []FrontendDrainRuntimeRowKey, dst []FrontendDrainRuntimeRow,
) error {
	if reader == nil || ctx == nil || len(keys) == 0 || len(dst) != len(keys) {
		return ErrReplicatedCatalog
	}
	state, route, err := reader.probe(ctx)
	if err != nil {
		return err
	}
	reads := make([]replicatedstate.PointRead, len(keys))
	// The batch result is the positional header plus every value. Each value is
	// bounded by its own canonical row envelope; the batch lane admits values
	// by exact length, so no relation document ceiling is reserved here.
	maxResultBytes := 4 + (len(keys)+7)/8 + 4*len(keys)
	for index, key := range keys {
		encoded, ok := key.EncodedKey()
		if !ok || len(encoded) == 0 || key.MaxValueBytes() == 0 {
			return ErrReplicatedCatalog
		}
		reads[index] = replicatedstate.PointRead{Relation: route.Relation, Key: encoded}
		maxResultBytes += key.MaxValueBytes()
	}
	if maxResultBytes > replicatedstate.MaxPointReadBatchBytes {
		return ErrReplicatedCatalog
	}
	packed, err := replicatedstate.AppendPointReadBatch(nil, reads)
	if err != nil {
		return errors.Join(err, ErrReplicatedCatalog)
	}
	fence := state.Fence()
	result, lease, err := reader.owner.ReadPointBatch(ctx, raftservice.PointReadBatchRequest{
		Fence: fence, Capability: serviceauthz.CapabilityDataRead, Packed: packed,
		MinimumApplied: 1, MaxResultBytes: maxResultBytes,
		Authorize: func(current raftservice.ServingState) bool {
			return current.Fence() == fence
		},
	})
	if lease != nil {
		defer lease.Release()
	}
	if err != nil {
		return err
	}
	if result.State.Fence() != fence {
		return fmt.Errorf("%w: catalog row batch served under a different fence", raftservice.ErrServingFence)
	}
	value, err := replicatedstate.OpenPointReadBatchValue(result.Data)
	if err != nil || result.Applied == 0 || value.Count() != len(keys) {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	cursor := value.Cursor()
	for index, key := range keys {
		raw, found, ok := cursor.Next()
		if !ok || (found && len(raw) == 0) || (!found && len(raw) != 0) {
			clear(dst)
			return ErrReplicatedCatalogConflict
		}
		if len(raw) > key.MaxValueBytes() {
			clear(dst)
			return ErrReplicatedCatalog
		}
		dst[index] = FrontendDrainRuntimeRow{
			Applied: result.Applied, Found: found, Value: bytes.Clone(raw), Fence: fence,
		}
	}
	return nil
}

var _ FrontendDrainRuntimeCutRowReader = (*FrontendDrainRuntimeCatalogRowReader)(nil)
