package gateway

import (
	"context"
)

// BootstrapNodeDirectory installs a complete trusted provisioning cut in one
// catalog transaction. It never appends to or overwrites an existing directory.
func (authority *ReplicatedCatalogAuthority) BootstrapNodeDirectory(ctx context.Context, records []NodeRecord) error {
	if authority == nil || ctx == nil || len(records) == 0 || len(records) > MaxScalingNodes {
		return ErrInvalidScalingMetadata
	}
	return authority.withMutation(ctx, true, func(ctx context.Context) error {
		directory, err := authority.readRaw(ctx, scalingNodeDirectoryKey, maxScalingNodeDirectoryBytes)
		if err != nil {
			return err
		}
		if directory.Found {
			return nil
		}
		head, err := authority.readRaw(ctx, replicatedCatalogHeadKey, maxReplicatedCatalogBytes)
		if err != nil {
			return err
		}
		if !head.Found {
			return ErrReplicatedCatalogMissing
		}
		payload, err := openTypedControlPlaneDocument(head.Value, replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes)
		if err != nil {
			return err
		}
		snapshot, err := OpenSnapshotDocument(payload)
		if err != nil {
			return err
		}
		mutations, err := BuildReplicatedCatalogGenesisMutations(snapshot, records)
		if err != nil {
			return err
		}
		result, err := authority.session.MutateBatch(ctx, mutations)
		return scalingMutationError(result, err, authority.session)
	})
}

// EnsureFrontendDrainServiceDirectory installs the revision-1 empty drain
// index for an existing catalog that predates the frontend-drain row. The
// service row is created only after a committed physical directory and
// catalog head have been read, and the same immutable rows are digest-CASed in
// the batch. This is the narrow migration for a legitimate pre-first-drain
// state; it never grants a gateway or fabricates a source cut.
func (authority *ReplicatedCatalogAuthority) EnsureFrontendDrainServiceDirectory(ctx context.Context) error {
	if authority == nil || authority.session == nil || ctx == nil {
		return ErrReplicatedCatalog
	}
	return authority.withMutation(ctx, true, func(ctx context.Context) error {
		current, err := authority.readRaw(ctx, replicatedServiceDirectoryKey, maxReplicatedServiceDirectoryBytes)
		if err != nil {
			return err
		}
		if current.Found {
			_, err = openReplicatedServiceDirectory(current.Value)
			return err
		}
		nodeDirectory, err := authority.readRaw(ctx, scalingNodeDirectoryKey, maxScalingNodeDirectoryBytes)
		if err != nil {
			return err
		}
		if !nodeDirectory.Found {
			return ErrScalingNodeMissing
		}
		head, err := authority.readRaw(ctx, replicatedCatalogHeadKey, maxReplicatedCatalogBytes)
		if err != nil {
			return err
		}
		if !head.Found {
			return ErrReplicatedCatalogMissing
		}
		serviceRaw, err := appendReplicatedServiceDirectory(nil, replicatedServiceDirectory{Revision: 1})
		if err != nil {
			return err
		}
		mutations := []NativeMutation{
			scalingDirectoryMutation(ReplicatedPointResult{}, replicatedServiceDirectoryKey, serviceRaw),
			scalingPresenceFenceMutation(nodeDirectory, scalingNodeDirectoryKey, nil),
			scalingPresenceFenceMutation(head, replicatedCatalogHeadKey, nil),
		}
		result, err := authority.session.MutateBatch(ctx, mutations)
		return scalingMutationError(result, err, authority.session)
	})
}
