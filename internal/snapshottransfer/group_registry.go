package snapshottransfer

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func compareGroupKey(a, b raftmember.GroupKey) int {
	if c := bytes.Compare(a.ClusterID[:], b.ClusterID[:]); c != 0 {
		return c
	}
	if c := bytes.Compare(a.ClusterIncarnation[:], b.ClusterIncarnation[:]); c != 0 {
		return c
	}
	if c := cmp.Compare(a.TopologyRecoveryEpoch, b.TopologyRecoveryEpoch); c != 0 {
		return c
	}
	if c := bytes.Compare(a.ShardIncarnation[:], b.ShardIncarnation[:]); c != 0 {
		return c
	}
	return bytes.Compare(a.GroupID[:], b.GroupID[:])
}

const AbsoluteMaxGroupServices = 64

type groupServiceEntry[S any] struct {
	group   raftmember.GroupKey
	service *S
}

type groupRegistry[S any] struct {
	trustDomain  rafttransport.TrustDomain
	registry     *rafttransport.StaticRegistry
	services     []groupServiceEntry[S]
	resolve      func(raftmember.GroupKey) *S
	readDeadline rafttransport.DeadlineFunc
	slots        chan struct{}
}

func newGroupRegistry[E, S any](
	trustDomain rafttransport.TrustDomain, registry *rafttransport.StaticRegistry,
	raw []E, extract func(E) (raftmember.GroupKey, *S),
	resolve func(raftmember.GroupKey) *S, readDeadline rafttransport.DeadlineFunc,
	maxConnections, maxConnLimit int, invalidErr, authErr error, validate func(*S) bool,
) (groupRegistry[S], error) {
	if trustDomain == (rafttransport.TrustDomain{}) || readDeadline == nil ||
		(len(raw) == 0 && resolve == nil) || (len(raw) != 0 && resolve != nil) ||
		len(raw) > AbsoluteMaxGroupServices || maxConnections <= 0 || maxConnections > maxConnLimit {
		return groupRegistry[S]{}, invalidErr
	}
	var sorted []groupServiceEntry[S]
	if len(raw) > 0 {
		sorted = make([]groupServiceEntry[S], len(raw))
		for i, item := range raw {
			group, svc := extract(item)
			if svc == nil || (validate != nil && !validate(svc)) {
				return groupRegistry[S]{}, invalidErr
			}
			if registry != nil {
				if _, err := registry.LocalMember(group); err != nil {
					return groupRegistry[S]{}, authErr
				}
			} else if group == (raftmember.GroupKey{}) {
				return groupRegistry[S]{}, invalidErr
			} else if (rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}) != trustDomain {
				return groupRegistry[S]{}, authErr
			}
			sorted[i] = groupServiceEntry[S]{group: group, service: svc}
		}
		slices.SortFunc(sorted, func(a, b groupServiceEntry[S]) int { return compareGroupKey(a.group, b.group) })
		for i := 1; i < len(sorted); i++ {
			if compareGroupKey(sorted[i-1].group, sorted[i].group) == 0 {
				return groupRegistry[S]{}, invalidErr
			}
		}
	}
	return groupRegistry[S]{
		trustDomain: trustDomain, registry: registry, services: sorted,
		resolve: resolve, readDeadline: readDeadline, slots: make(chan struct{}, maxConnections),
	}, nil
}

func (r *groupRegistry[S]) lookupService(group raftmember.GroupKey) *S {
	if r.resolve != nil {
		return r.resolve(group)
	}
	idx, ok := slices.BinarySearchFunc(r.services, group, func(e groupServiceEntry[S], key raftmember.GroupKey) int {
		return compareGroupKey(e.group, key)
	})
	if !ok {
		return nil
	}
	return r.services[idx].service
}

func (r *groupRegistry[S]) admitStream(conn rafttransport.PeerConnection, class rafttransport.TrafficClass) bool {
	if r == nil || conn == nil || conn.TrafficClass() != class || conn.PeerIdentity().TrustDomain != r.trustDomain {
		closeIfNonNil(conn)
		return false
	}
	return true
}

func (r *groupRegistry[S]) readRequest(conn rafttransport.PeerConnection, dst []byte, invalidErr error) error {
	if err := setStreamDeadline(conn.SetReadDeadline, r.readDeadline, invalidErr); err != nil {
		return err
	}
	_, err := io.ReadFull(conn, dst)
	return err
}

func (r *groupRegistry[S]) serveFixed(
	ctx context.Context, conn rafttransport.PeerConnection,
	authErr, invalidErr error, buf []byte, dispatch func([]byte) error,
) error {
	if r == nil || ctx == nil || !r.admitStream(conn, rafttransport.TrafficShardControl) {
		closeIfNonNil(conn)
		return authErr
	}
	defer conn.Close()
	select {
	case r.slots <- struct{}{}:
		defer func() { <-r.slots }()
	default:
		return ErrBound
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if err := r.readRequest(conn, buf, invalidErr); err != nil {
		return err
	}
	return dispatch(buf)
}

func closeIfNonNil(conn rafttransport.PeerConnection) {
	if conn != nil {
		_ = conn.Close()
	}
}

type GroupDataService struct {
	Group   raftmember.GroupKey
	Service *Service
}

type GroupDataRegistryOptions struct {
	Registry         *rafttransport.StaticRegistry
	Services         []GroupDataService
	Resolve          func(raftmember.GroupKey) *Service
	ReadDeadline     rafttransport.DeadlineFunc
	MaxConnections   int
	MaxInflightBytes int64
}

// GroupDataRegistry routes a shared authenticated snapshot listener with a
// node-wide connection and inflight-byte ceiling.
type GroupDataRegistry struct {
	groupRegistry[Service]
	maxInflight int64
	inflight    atomic.Int64
}

func NewGroupDataRegistry(options GroupDataRegistryOptions) (*GroupDataRegistry, error) {
	if options.Registry == nil || options.MaxInflightBytes <= 0 ||
		options.MaxInflightBytes > int64(AbsoluteMaxChunkBytes)*int64(options.MaxConnections) {
		return nil, ErrBound
	}
	td := options.Registry.TrustDomain()
	core, err := newGroupRegistry(td, options.Registry, options.Services,
		func(e GroupDataService) (raftmember.GroupKey, *Service) { return e.Group, e.Service },
		options.Resolve, options.ReadDeadline, options.MaxConnections, 4096, ErrBound, ErrStaleFence,
		func(s *Service) bool { return s.registry != nil && s.registry.TrustDomain() == td })
	if err != nil {
		return nil, err
	}
	return &GroupDataRegistry{groupRegistry: core, maxInflight: options.MaxInflightBytes}, nil
}

// Serve routes exactly one chunk request, closing only after releasing admission.
func (registry *GroupDataRegistry) Serve(ctx context.Context, conn rafttransport.PeerConnection) error {
	if registry == nil || ctx == nil || !registry.admitStream(conn, rafttransport.TrafficSnapshot) {
		closeIfNonNil(conn)
		return ErrStaleFence
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	writeDeadline, responded, err := registry.answer(ctx, conn)
	return endStream(conn, writeDeadline, responded, err)
}

func (registry *GroupDataRegistry) answer(ctx context.Context, conn rafttransport.PeerConnection) (rafttransport.DeadlineFunc, bool, error) {
	select {
	case registry.slots <- struct{}{}:
		defer func() { <-registry.slots }()
	default:
		return nil, false, errAdmission
	}
	var request [requestBytes]byte
	if err := registry.readRequest(conn, request[:], ErrBound); err != nil {
		if err == ErrBound {
			return nil, false, err
		}
		return nil, false, fmt.Errorf("snapshottransfer: read chunk request: %w", err)
	}
	if !bytes.Equal(request[:8], requestMagic[:]) {
		return nil, false, ErrDescriptor
	}
	descriptor, err := OpenDescriptor(request[8 : 8+DescriptorBytes])
	if err != nil {
		return nil, false, err
	}
	if member, err := registry.registry.LocalMember(descriptor.Group); err != nil || member != descriptor.SourceMember {
		return nil, false, ErrStaleFence
	}
	service := registry.lookupService(descriptor.Group)
	if service == nil || service.registry == nil || service.registry.TrustDomain() != registry.trustDomain {
		return nil, false, ErrStaleFence
	}
	charge := int64(descriptor.ChunkBytes)
	if charge <= 0 || !tryAddBounded(&registry.inflight, registry.maxInflight, charge) {
		return service.writeDeadline, false, errAdmission
	}
	defer registry.inflight.Add(-charge)
	responded, err := service.answer(ctx, conn, request)
	return service.writeDeadline, responded, err
}

type GroupSourceControlService struct {
	Group   raftmember.GroupKey
	Service *SourceControlService
}

type GroupSourceControlRegistryOptions struct {
	Registry       *rafttransport.StaticRegistry
	Services       []GroupSourceControlService
	Resolve        func(raftmember.GroupKey) *SourceControlService
	ReadDeadline   rafttransport.DeadlineFunc
	MaxConnections int
}

// GroupSourceControlRegistry provides the control-plane dispatch matching
// GroupDataRegistry.
type GroupSourceControlRegistry struct {
	groupRegistry[SourceControlService]
}

func NewGroupSourceControlRegistry(options GroupSourceControlRegistryOptions) (*GroupSourceControlRegistry, error) {
	if options.Registry == nil {
		return nil, ErrSourceControl
	}
	core, err := newGroupRegistry(options.Registry.TrustDomain(), options.Registry, options.Services,
		func(e GroupSourceControlService) (raftmember.GroupKey, *SourceControlService) {
			return e.Group, e.Service
		},
		options.Resolve, options.ReadDeadline, options.MaxConnections, AbsoluteMaxSourceConcurrency,
		ErrSourceControl, ErrSourceUnauthorized, nil)
	if err != nil {
		return nil, err
	}
	return &GroupSourceControlRegistry{groupRegistry: core}, nil
}

func (registry *GroupSourceControlRegistry) Serve(ctx context.Context, conn rafttransport.PeerConnection) error {
	var raw [SourceControlRequestBytes]byte
	if registry == nil {
		closeIfNonNil(conn)
		return ErrSourceUnauthorized
	}
	return registry.serveFixed(ctx, conn, ErrSourceUnauthorized, ErrSourceControl, raw[:], func([]byte) error {
		command, request, err := openSourceControlCommand(raw)
		if err != nil {
			return err
		}
		if member, err := registry.registry.LocalMember(request.Group); err != nil || member != request.SourceMember {
			return ErrSourceUnauthorized
		}
		service := registry.lookupService(request.Group)
		if service == nil {
			return ErrSourceUnauthorized
		}
		if command == sourceControlAbandon {
			witness, witnessErr := readAbandonmentWitness(conn)
			if witnessErr != nil {
				return witnessErr
			}
			return service.serveAbandonCommand(ctx, conn, request, witness)
		}
		return service.serveCommand(ctx, conn, command, request)
	})
}
