package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"go.etcd.io/raft/v3"
)

var ErrSourceOwnerRestore = errors.New("splitcontroller: invalid source owner restore")

// SplitSourceLeadership hands source leadership to another existing voter.
// The serialized owner admits it only from the exact current leader fence.
type SplitSourceLeadership interface {
	TransferSplitSourceLeadership(context.Context, raftservice.ServingFence, uint64) error
}

// SourceOwnerLeadership is the node-local capability a restore request uses:
// read the local member's serving state for a group, and hand leadership off.
type SourceOwnerLeadership interface {
	SplitSourceLeadership
	Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error)
}

// SourceOwnerRestore asks every source member to return leadership to the
// split's evidence owner. It is not journaled: it changes no durable state of
// the split, and a lost request is offered again on the next pass.
type SourceOwnerRestore struct {
	Operation  OperationID
	PlanDigest [32]byte
	Group      raftmember.GroupKey
	Owner      uint64
}

// SourceOwnerRestoreResult is what one source member did with a restore.
type SourceOwnerRestoreResult uint8

const (
	// SourceOwnerRestoreIdle: the member is not the leader, or it is the owner.
	SourceOwnerRestoreIdle SourceOwnerRestoreResult = iota + 1
	// SourceOwnerRestoreTransferred: the leader handed leadership to the owner.
	SourceOwnerRestoreTransferred
	// SourceOwnerRestoreRefused: the leader could not hand off now (the owner
	// is not a caught-up voter, or the fence moved); the next pass retries.
	SourceOwnerRestoreRefused
)

const (
	sourceOwnerRestoreRequestBytes  = 8 + 32 + 32 + 72 + 8 + 32
	sourceOwnerRestoreResponseBytes = 8 + 32 + 8 + 8 + 32
)

var (
	sourceOwnerRestoreRequestMagic  = [8]byte{'V', 'D', 'B', 'S', 'O', 'W', 'N', 0}
	sourceOwnerRestoreResponseMagic = [8]byte{'V', 'D', 'B', 'S', 'O', 'W', 'A', 0}
	sourceOwnerRestoreDomain        = []byte("vibedb/splitcontroller/source-owner-restore\x00")
)

func SourceOwnerRestoreRequestDiscriminator() [8]byte { return sourceOwnerRestoreRequestMagic }

func validSourceOwnerRestore(value SourceOwnerRestore) bool {
	group := value.Group
	return value.Operation != (OperationID{}) && value.PlanDigest != ([32]byte{}) && value.Owner != 0 &&
		group.ClusterID != ([16]byte{}) && group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) && group.GroupID != ([16]byte{})
}

// RestoreSourceOwner returns leadership to owner when the local member leads
// the group and is not the owner. A follower, the owner itself, or a node
// that does not host the group does nothing.
func RestoreSourceOwner(
	ctx context.Context, leadership SourceOwnerLeadership, request SourceOwnerRestore,
) (SourceOwnerRestoreResult, error) {
	if ctx == nil || leadership == nil || !validSourceOwnerRestore(request) {
		return 0, ErrSourceOwnerRestore
	}
	serving, err := leadership.Probe(ctx, request.Group)
	if err != nil {
		return SourceOwnerRestoreIdle, nil
	}
	status := serving.Status
	if status.MemberID == 0 || status.MemberID == request.Owner || status.LeaderID != status.MemberID ||
		status.RaftState != raft.StateLeader {
		return SourceOwnerRestoreIdle, nil
	}
	if err = leadership.TransferSplitSourceLeadership(ctx, serving.Fence(), request.Owner); err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return 0, cause
		}
		return SourceOwnerRestoreRefused, nil
	}
	return SourceOwnerRestoreTransferred, nil
}

// SourceOwnerRestoreService serves restore requests on a shard node.
type SourceOwnerRestoreService struct {
	leadership  SourceOwnerLeadership
	authorize   func(rafttransport.PeerIdentity, SourceOwnerRestore) bool
	read, write rafttransport.DeadlineFunc
	slots       chan struct{}
}

func NewSourceOwnerRestoreService(
	leadership SourceOwnerLeadership,
	authorize func(rafttransport.PeerIdentity, SourceOwnerRestore) bool,
	read, write rafttransport.DeadlineFunc,
) (*SourceOwnerRestoreService, error) {
	if leadership == nil || authorize == nil || read == nil || write == nil {
		return nil, ErrSourceOwnerRestore
	}
	return &SourceOwnerRestoreService{
		leadership: leadership, authorize: authorize, read: read, write: write,
		slots: make(chan struct{}, MaxPlanObservationEndpoints),
	}, nil
}

func (service *SourceOwnerRestoreService) Serve(
	ctx context.Context, connection rafttransport.PeerConnection,
) error {
	if service == nil || ctx == nil || connection == nil ||
		connection.TrafficClass() != rafttransport.TrafficShardControl {
		return ErrSourceOwnerRestore
	}
	defer connection.Close()
	select {
	case service.slots <- struct{}{}:
		defer func() { <-service.slots }()
	case <-ctx.Done():
		return errors.Join(ErrSourceOwnerRestore, ctx.Err())
	}
	if err := setPlanObservationReadDeadline(ctx, connection, service.read); err != nil {
		return err
	}
	var raw [sourceOwnerRestoreRequestBytes]byte
	if _, err := io.ReadFull(connection, raw[:]); err != nil {
		return err
	}
	request, err := openSourceOwnerRestore(raw[:])
	if err != nil || !service.authorize(connection.PeerIdentity(), request) {
		return errors.Join(ErrSourceOwnerRestore, err)
	}
	result, err := RestoreSourceOwner(ctx, service.leadership, request)
	if err != nil {
		return err
	}
	if err = setPlanObservationWriteDeadline(ctx, connection, service.write); err != nil {
		return err
	}
	return writePlanObservationFull(connection, appendSourceOwnerRestoreResponse(nil, request, result))
}

// SourceOwnerRestoreClient sends one restore request to one source node.
type SourceOwnerRestoreClient struct {
	opener      PlanObservationStreamOpener
	read, write rafttransport.DeadlineFunc
}

func NewSourceOwnerRestoreClient(
	opener PlanObservationStreamOpener, read, write rafttransport.DeadlineFunc,
) (*SourceOwnerRestoreClient, error) {
	if opener == nil || read == nil || write == nil {
		return nil, ErrSourceOwnerRestore
	}
	return &SourceOwnerRestoreClient{opener: opener, read: read, write: write}, nil
}

func (client *SourceOwnerRestoreClient) Restore(
	ctx context.Context, node rafttransport.NodeID, request SourceOwnerRestore,
) (SourceOwnerRestoreResult, error) {
	if client == nil || ctx == nil || node == (rafttransport.NodeID{}) || !validSourceOwnerRestore(request) {
		return 0, ErrSourceOwnerRestore
	}
	connection, err := client.opener.OpenShardControl(ctx, node)
	if err != nil {
		return 0, err
	}
	defer connection.Close()
	if err = setPlanObservationWriteDeadline(ctx, connection, client.write); err != nil {
		return 0, err
	}
	if err = writePlanObservationFull(connection, appendSourceOwnerRestore(nil, request)); err != nil {
		return 0, err
	}
	if err = setPlanObservationReadDeadline(ctx, connection, client.read); err != nil {
		return 0, err
	}
	var response [sourceOwnerRestoreResponseBytes]byte
	if _, err = io.ReadFull(connection, response[:]); err != nil {
		return 0, err
	}
	return openSourceOwnerRestoreResponse(response[:], request)
}

// SourceOwnerRestorer offers a restore to every source member of a plan.
type SourceOwnerRestorer interface {
	RestoreSourceOwner(context.Context, *gateway.Snapshot, *Plan, uint64) error
}

// RF3SourceOwnerRestorer sends a restore to each source replica in parallel.
type RF3SourceOwnerRestorer struct{ client *SourceOwnerRestoreClient }

func NewRF3SourceOwnerRestorer(client *SourceOwnerRestoreClient) (*RF3SourceOwnerRestorer, error) {
	if client == nil {
		return nil, ErrSourceOwnerRestore
	}
	return &RF3SourceOwnerRestorer{client: client}, nil
}

func (restorer *RF3SourceOwnerRestorer) RestoreSourceOwner(
	ctx context.Context, catalog *gateway.Snapshot, plan *Plan, owner uint64,
) error {
	if restorer == nil || ctx == nil || catalog == nil || plan == nil || owner == 0 {
		return ErrSourceOwnerRestore
	}
	request, nodes, err := sourceOwnerRestoreRequest(catalog, plan, owner)
	if err != nil {
		return err
	}
	failures := make([]error, len(nodes))
	var group sync.WaitGroup
	for index := range nodes {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			_, failures[index] = restorer.client.Restore(ctx, nodes[index], request)
		}(index)
	}
	group.Wait()
	return errors.Join(failures...)
}

func sourceOwnerRestoreRequest(
	catalog *gateway.Snapshot, plan *Plan, owner uint64,
) (SourceOwnerRestore, []rafttransport.NodeID, error) {
	intent, err := AppendPlanIntent(nil, catalog, plan)
	if err != nil {
		return SourceOwnerRestore{}, nil, errors.Join(ErrSourceOwnerRestore, err)
	}
	route, ok := catalog.ResolveReplicatedRoute(
		plan.source.Distribution, plan.source.Shard,
		make([]gateway.ReplicatedEndpoint, 0, gateway.ServingReplicaCount),
	)
	if !ok || len(route.Replicas) == 0 {
		return SourceOwnerRestore{}, nil, ErrSourceOwnerRestore
	}
	request := SourceOwnerRestore{
		Operation: plan.OperationID(), PlanDigest: sha256.Sum256(intent), Group: route.Group, Owner: owner,
	}
	nodes := make([]rafttransport.NodeID, 0, len(route.Replicas))
	for _, replica := range route.Replicas {
		if replica.Node == (rafttransport.NodeID{}) {
			return SourceOwnerRestore{}, nil, ErrSourceOwnerRestore
		}
		nodes = append(nodes, replica.Node)
	}
	return request, nodes, nil
}

func appendSourceOwnerRestore(dst []byte, value SourceOwnerRestore) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, sourceOwnerRestoreRequestBytes)...)
	raw := dst[start:]
	copy(raw[:8], sourceOwnerRestoreRequestMagic[:])
	copy(raw[8:40], value.Operation[:])
	copy(raw[40:72], value.PlanDigest[:])
	copy(raw[72:88], value.Group.ClusterID[:])
	copy(raw[88:104], value.Group.ClusterIncarnation[:])
	binary.LittleEndian.PutUint64(raw[104:112], value.Group.TopologyRecoveryEpoch)
	copy(raw[112:128], value.Group.ShardIncarnation[:])
	copy(raw[128:144], value.Group.GroupID[:])
	binary.LittleEndian.PutUint64(raw[144:152], value.Owner)
	digest := sourceOwnerRestoreDigest(raw[:152])
	copy(raw[152:], digest[:])
	return dst
}

func openSourceOwnerRestore(raw []byte) (SourceOwnerRestore, error) {
	var result SourceOwnerRestore
	if len(raw) != sourceOwnerRestoreRequestBytes || !bytes.Equal(raw[:8], sourceOwnerRestoreRequestMagic[:]) {
		return result, ErrSourceOwnerRestore
	}
	copy(result.Operation[:], raw[8:40])
	copy(result.PlanDigest[:], raw[40:72])
	copy(result.Group.ClusterID[:], raw[72:88])
	copy(result.Group.ClusterIncarnation[:], raw[88:104])
	result.Group.TopologyRecoveryEpoch = binary.LittleEndian.Uint64(raw[104:112])
	copy(result.Group.ShardIncarnation[:], raw[112:128])
	copy(result.Group.GroupID[:], raw[128:144])
	result.Owner = binary.LittleEndian.Uint64(raw[144:152])
	digest := sourceOwnerRestoreDigest(raw[:152])
	if !validSourceOwnerRestore(result) || !bytes.Equal(digest[:], raw[152:]) {
		return SourceOwnerRestore{}, ErrSourceOwnerRestore
	}
	return result, nil
}

func appendSourceOwnerRestoreResponse(dst []byte, value SourceOwnerRestore, result SourceOwnerRestoreResult) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, sourceOwnerRestoreResponseBytes)...)
	raw := dst[start:]
	copy(raw[:8], sourceOwnerRestoreResponseMagic[:])
	copy(raw[8:40], value.Operation[:])
	binary.LittleEndian.PutUint64(raw[40:48], value.Owner)
	raw[48] = byte(result)
	digest := sourceOwnerRestoreDigest(raw[:56])
	copy(raw[56:], digest[:])
	return dst
}

func openSourceOwnerRestoreResponse(raw []byte, value SourceOwnerRestore) (SourceOwnerRestoreResult, error) {
	if len(raw) != sourceOwnerRestoreResponseBytes || !bytes.Equal(raw[:8], sourceOwnerRestoreResponseMagic[:]) ||
		!bytes.Equal(raw[8:40], value.Operation[:]) || binary.LittleEndian.Uint64(raw[40:48]) != value.Owner ||
		!bytes.Equal(raw[49:56], make([]byte, 7)) {
		return 0, ErrSourceOwnerRestore
	}
	result := SourceOwnerRestoreResult(raw[48])
	digest := sourceOwnerRestoreDigest(raw[:56])
	if result < SourceOwnerRestoreIdle || result > SourceOwnerRestoreRefused || !bytes.Equal(digest[:], raw[56:]) {
		return 0, ErrSourceOwnerRestore
	}
	return result, nil
}

func sourceOwnerRestoreDigest(raw []byte) [32]byte {
	hash := sha256.New()
	_, _ = hash.Write(sourceOwnerRestoreDomain)
	_, _ = hash.Write(raw)
	var digest [32]byte
	_ = hash.Sum(digest[:0])
	return digest
}
