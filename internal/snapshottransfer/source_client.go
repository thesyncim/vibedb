package snapshottransfer

import (
	"context"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type SourceControlStreamOpener = BootstrapControlStreamOpener

type SourceControlClientOptions struct {
	Opener        SourceControlStreamOpener
	ReadDeadline  rafttransport.DeadlineFunc
	WriteDeadline rafttransport.DeadlineFunc
}

type SourceControlClient struct {
	opener        SourceControlStreamOpener
	readDeadline  rafttransport.DeadlineFunc
	writeDeadline rafttransport.DeadlineFunc
}

func NewSourceControlClient(options SourceControlClientOptions) (*SourceControlClient, error) {
	if options.Opener == nil || options.ReadDeadline == nil || options.WriteDeadline == nil {
		return nil, ErrSourceControl
	}
	return &SourceControlClient{
		opener: options.Opener, readDeadline: options.ReadDeadline,
		writeDeadline: options.WriteDeadline,
	}, nil
}

// PrepareReplicaMoveSnapshot sends one exact command. Once request writing
// starts, transport failure is outcome-unknown: callers resolve it by replaying
// the same operation/step, which the source journal settles idempotently.
func (client *SourceControlClient) PrepareReplicaMoveSnapshot(
	ctx context.Context,
	request SourceControlRequest,
) (Descriptor, error) {
	var raw [SourceControlRequestBytes]byte
	encoded, err := AppendSourceControlRequest(raw[:0], request)
	if err != nil {
		return Descriptor{}, err
	}
	record, err := client.exchange(ctx, request, encoded)
	if err != nil {
		return Descriptor{}, err
	}
	if record.Request != request ||
		(record.State != SourceControlComplete && record.State != SourceControlReleased) ||
		!descriptorMatchesSourceRequest(record.Descriptor, request) {
		return Descriptor{}, ErrSourceConflict
	}
	return record.Descriptor, nil
}

// ReleaseReplicaMoveSnapshot asks the source to durably release the exact
// export after the controller has obtained the target's BootstrapComplete
// witness. Transport failure is outcome-unknown and is resolved by replaying
// the identical operation/step request.
func (client *SourceControlClient) ReleaseReplicaMoveSnapshot(
	ctx context.Context,
	request SourceControlRequest,
	descriptor Descriptor,
) error {
	if !descriptorMatchesSourceRequest(descriptor, request) {
		return ErrSourceConflict
	}
	var raw [SourceControlRequestBytes]byte
	encoded, err := appendSourceControlReleaseRequest(raw[:0], request)
	if err != nil {
		return err
	}
	record, err := client.exchange(ctx, request, encoded)
	if err != nil {
		return err
	}
	if record.State != SourceControlReleased || record.Request != request ||
		record.Descriptor != descriptor {
		return ErrSourceConflict
	}
	return nil
}

// AbandonReplicaMoveSnapshot routes an exact catalog-RF3 abandonment witness
// to its bound source node. Once writing begins, replay is required because
// repository deletion may already have crossed its durable rename boundary.
func (client *SourceControlClient) AbandonReplicaMoveSnapshot(
	ctx context.Context, request SourceControlRequest, witness ArtifactAbandonmentWitness,
) error {
	if !witness.matchesRequest(request) {
		return ErrAbandonment
	}
	var raw [SourceControlRequestBytes + AbandonmentWitnessBytes]byte
	encoded, err := appendSourceControlAbandonRequest(raw[:0], request, witness)
	if err != nil {
		return err
	}
	record, err := client.exchange(ctx, request, encoded)
	if err != nil {
		return err
	}
	if record.State != SourceControlReleased || record.Request != request ||
		record.Descriptor != witness.Descriptor {
		return ErrSourceConflict
	}
	return nil
}

func (client *SourceControlClient) exchange(
	ctx context.Context, request SourceControlRequest, encoded []byte,
) (SourceControlRecord, error) {
	source := request.SourceNode
	if client == nil || ctx == nil || source == (rafttransport.NodeID{}) ||
		!validSourceControlRequest(request) {
		return SourceControlRecord{}, ErrSourceControl
	}
	return executeControlExchange(
		ctx, client.opener, client.readDeadline, client.writeDeadline,
		source, request.Group, encoded, ReadSourceControlResponse,
		ErrSourceControl, ErrSourceUnauthorized, ErrSourceOutcomeUnknown,
	)
}
