package snapshottransfer

import (
	"context"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type GroupBootstrapControlService struct {
	Group   raftmember.GroupKey
	Service *BootstrapControlService
}

type GroupBootstrapControlRegistryOptions struct {
	TrustDomain    rafttransport.TrustDomain
	Services       []GroupBootstrapControlService
	ReadDeadline   rafttransport.DeadlineFunc
	MaxConnections int
	Complete       func(raftmember.GroupKey)
}

// GroupBootstrapControlRegistry routes one shared cold-target control listener
// after opening the complete fixed request while enforcing a process-wide
// connection ceiling.
type GroupBootstrapControlRegistry struct {
	groupRegistry[BootstrapControlService]
	complete func(raftmember.GroupKey)
}

func NewGroupBootstrapControlRegistry(options GroupBootstrapControlRegistryOptions) (*GroupBootstrapControlRegistry, error) {
	if len(options.Services) == 0 {
		return nil, ErrBootstrapControl
	}
	core, err := newGroupRegistry(options.TrustDomain, nil, options.Services,
		func(e GroupBootstrapControlService) (raftmember.GroupKey, *BootstrapControlService) {
			return e.Group, e.Service
		},
		nil, options.ReadDeadline, options.MaxConnections, AbsoluteMaxBootstrapConcurrency,
		ErrBootstrapControl, ErrBootstrapUnauthorized, nil)
	if err != nil {
		return nil, err
	}
	return &GroupBootstrapControlRegistry{groupRegistry: core, complete: options.Complete}, nil
}

func (registry *GroupBootstrapControlRegistry) Serve(ctx context.Context, connection rafttransport.PeerConnection) error {
	var raw [BootstrapRequestBytes]byte
	if registry == nil {
		closeIfNonNil(connection)
		return ErrBootstrapUnauthorized
	}
	return registry.serveFixed(ctx, connection, ErrBootstrapUnauthorized, ErrBootstrapControl, raw[:], func(b []byte) error {
		request, err := OpenBootstrapRequest(b)
		if err != nil {
			return err
		}
		service := registry.lookupService(request.Descriptor.Group)
		if service == nil {
			return ErrBootstrapUnauthorized
		}
		if err = service.serveRequest(ctx, connection, request); err != nil {
			return err
		}
		if registry.complete != nil {
			registry.complete(request.Descriptor.Group)
		}
		return nil
	})
}
