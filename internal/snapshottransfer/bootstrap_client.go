package snapshottransfer

import (
	"context"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// BootstrapControlStreamOpener is the narrow authenticated shard-control
// capability consumed by control clients. Implementations must open a fresh
// stream authenticated for TrafficShardControl and the requested node.
type BootstrapControlStreamOpener interface {
	OpenShardControl(context.Context, rafttransport.NodeID) (rafttransport.PeerConnection, error)
}

type BootstrapControlClientOptions struct {
	Opener        BootstrapControlStreamOpener
	ReadDeadline  rafttransport.DeadlineFunc
	WriteDeadline rafttransport.DeadlineFunc
}

// BootstrapControlClient performs one bounded command per authenticated
// stream. It deliberately has no retry loop: once request writing begins, any
// transport failure is outcome-unknown and must be resolved through durable
// observation or an exact caller-controlled replay.
type BootstrapControlClient struct {
	opener        BootstrapControlStreamOpener
	readDeadline  rafttransport.DeadlineFunc
	writeDeadline rafttransport.DeadlineFunc
}

func NewBootstrapControlClient(options BootstrapControlClientOptions) (*BootstrapControlClient, error) {
	if options.Opener == nil || options.ReadDeadline == nil || options.WriteDeadline == nil {
		return nil, ErrBootstrapControl
	}
	return &BootstrapControlClient{
		opener: options.Opener, readDeadline: options.ReadDeadline,
		writeDeadline: options.WriteDeadline,
	}, nil
}

// Execute sends the exact request once and accepts only a complete response
// that echoes operation, step, and descriptor and whose terminal runtime
// identity matches the requested learner fence.
func (client *BootstrapControlClient) Execute(
	ctx context.Context,
	target rafttransport.NodeID,
	request BootstrapRequest,
) (BootstrapRecord, error) {
	if client == nil || ctx == nil || target == (rafttransport.NodeID{}) ||
		!validBootstrapRequest(request) {
		return BootstrapRecord{}, ErrBootstrapControl
	}
	var raw [BootstrapRequestBytes]byte
	encoded, err := AppendBootstrapRequest(raw[:0], request)
	if err != nil {
		return BootstrapRecord{}, err
	}
	record, err := executeControlExchange(
		ctx, client.opener, client.readDeadline, client.writeDeadline,
		target, request.Descriptor.Group, encoded, ReadBootstrapResponse,
		ErrBootstrapControl, ErrBootstrapUnauthorized, ErrBootstrapOutcomeUnknown,
	)
	if err != nil {
		return BootstrapRecord{}, err
	}
	if record.Request != request || record.State != BootstrapComplete ||
		!runtimeMatchesDescriptor(record.Identity, request.Descriptor) {
		return BootstrapRecord{}, ErrBootstrapConflict
	}
	return record, nil
}
