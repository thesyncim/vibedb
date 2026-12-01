package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

var errGatewayBackupOperator = errors.New("vibedb-gateway: backup operator unavailable")

type gatewayBackupOperatorRuntime struct {
	authority   *gateway.ReplicatedCatalogAuthority
	gate        *serviceauthz.Gate
	principal   serviceauthz.Authority
	repository  *clusterbackup.BackupRepository
	opener      *gatewayShardControlOpener
	observer    gatewayReplicaObservationClient
	read, write rafttransport.DeadlineFunc
}

type gatewayBackupCatalogAuthority struct {
	authority *gateway.ReplicatedCatalogAuthority
}

func (adapter gatewayBackupCatalogAuthority) ReadOperation(ctx context.Context, id [32]byte) (gateway.ReplicatedOperationRecord, error) {
	return adapter.authority.ReadOperation(ctx, id)
}
func (adapter gatewayBackupCatalogAuthority) SubmitOperation(ctx context.Context, record gateway.ReplicatedOperationRecord) error {
	return adapter.authority.SubmitOperation(ctx, record)
}
func (adapter gatewayBackupCatalogAuthority) AdvanceOperation(ctx context.Context, expected uint64,
	record gateway.ReplicatedOperationRecord,
) error {
	return adapter.authority.PublishOperation(ctx, expected, record)
}

func (runtime *gatewayBackupOperatorRuntime) Run(ctx context.Context, operation [sha256.Size]byte) (
	gateway.ReplicatedOperationRecord, clusterbackup.Certificate, error,
) {
	if runtime == nil || ctx == nil || operation == ([sha256.Size]byte{}) || runtime.authority == nil ||
		runtime.gate == nil || runtime.repository == nil || runtime.opener == nil || runtime.observer == nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, errGatewayBackupOperator
	}
	adapter := gatewayBackupCatalogAuthority{authority: runtime.authority}
	lifecycle, err := gateway.NewBackupOperationController(adapter, runtime.gate, runtime.principal)
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
	}
	coordinator, err := gateway.NewBackupRepositoryCoordinator(lifecycle, runtime.repository)
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
	}
	return runGatewayBackupAttempts(ctx, operation, runtime.authority, lifecycle, coordinator,
		func(routes []gateway.ReplicatedRoute) (gateway.BackupLeaderResolver, error) {
			return newGatewayBackupLeaderResolver(operation, runtime.opener, runtime.observer,
				runtime.read, runtime.write, routes)
		})
}

// gatewayBackupCatalogAttempts bounds how many fresh catalog inventories one
// backup request collects before it reports ErrBackupCatalogDrift.
const gatewayBackupCatalogAttempts = 3

type gatewayBackupCatalogReader interface {
	Read(context.Context) (*gateway.Snapshot, error)
	ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
}

// runGatewayBackupAttempts collects one backup from a catalog inventory and
// certifies it only if every exported cut still matches its catalog route and
// the catalog generation and digest are unchanged after collection. The
// replicated operation record is submitted only after that check, because its
// intent binds the inventory and can never change; a drifted attempt discards
// its drafts and starts again from a fresh inventory.
func runGatewayBackupAttempts(ctx context.Context, operation [sha256.Size]byte,
	catalog gatewayBackupCatalogReader, lifecycle *gateway.BackupOperationController,
	coordinator *gateway.BackupRepositoryCoordinator,
	resolve func([]gateway.ReplicatedRoute) (gateway.BackupLeaderResolver, error),
) (gateway.ReplicatedOperationRecord, clusterbackup.Certificate, error) {
	var drift error
	for attempt := 0; attempt < gatewayBackupCatalogAttempts; attempt++ {
		snapshot, err := catalog.Read(ctx)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
		}
		cut, routes, err := gateway.BackupCatalogCut(snapshot)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
		}
		record, err := gateway.NewBackupOperation(operation, cut)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
		}
		submitted := false
		stored, readErr := catalog.ReadOperation(ctx, operation)
		switch {
		case readErr == nil:
			if stored.ID != record.ID || stored.Kind != record.Kind {
				return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, gateway.ErrBackupOperation
			}
			if !stored.Equal(record) && (stored.CatalogGeneration != record.CatalogGeneration ||
				stored.IntentDigest != record.IntentDigest || !bytes.Equal(stored.Intent, record.Intent)) {
				if stored.Cursor[0] != record.Cursor[0] {
					return coordinator.ResumeExport(ctx, stored)
				}
				// A crashed run submitted this collection against an inventory
				// the catalog has since replaced.
				return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{},
					fmt.Errorf("%w: backup %x was submitted at catalog generation %d, now %d; use a new backup_id",
						gateway.ErrBackupCatalogDrift, operation[:], stored.CatalogGeneration, record.CatalogGeneration)
			}
			if !stored.Equal(record) {
				return coordinator.ResumeExport(ctx, stored)
			}
			record, submitted = stored, true
		case errors.Is(readErr, gateway.ErrReplicatedOperationMissing):
		default:
			return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, readErr
		}
		resolver, err := resolve(routes)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
		}
		certify := func(ctx context.Context, cuts []clusterbackup.GroupCut) error {
			if err := gateway.CheckBackupCutFences(snapshot, routes, cuts); err != nil {
				return err
			}
			again, err := catalog.Read(ctx)
			if err != nil {
				return err
			}
			digest, err := gateway.CatalogSnapshotDigest(again)
			if err != nil {
				return err
			}
			if again.Generation() != cut.Generation || digest != cut.Digest {
				return fmt.Errorf("%w: catalog generation %d became %d during collection",
					gateway.ErrBackupCatalogDrift, cut.Generation, again.Generation())
			}
			if submitted {
				return nil
			}
			return lifecycle.Submit(ctx, record)
		}
		result, certificate, err := coordinator.CollectFromLeaders(ctx, record, cut, resolver, certify)
		if !errors.Is(err, gateway.ErrBackupCatalogDrift) || submitted {
			return result, certificate, err
		}
		drift = errors.Join(drift, err)
	}
	return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{},
		fmt.Errorf("%w: %d attempts exhausted: %w", gateway.ErrBackupCatalogDrift, gatewayBackupCatalogAttempts, drift)
}

func (runtime *gatewayBackupOperatorRuntime) Status(ctx context.Context, operation [sha256.Size]byte) (gateway.ReplicatedOperationRecord, error) {
	if runtime == nil || ctx == nil || operation == ([sha256.Size]byte{}) || runtime.authority == nil ||
		runtime.gate == nil ||
		runtime.gate.CheckAuthority(runtime.principal, serviceauthz.CapabilityBackup) != serviceauthz.DecisionAllow {
		return gateway.ReplicatedOperationRecord{}, errGatewayBackupOperator
	}
	return runtime.authority.ReadOperation(ctx, operation)
}

func (runtime *gatewayBackupOperatorRuntime) authorized() bool {
	return runtime != nil && runtime.gate != nil && runtime.repository != nil &&
		runtime.gate.CheckAuthority(runtime.principal, serviceauthz.CapabilityBackup) == serviceauthz.DecisionAllow
}

// List reports every backup published in the server-local repository.
func (runtime *gatewayBackupOperatorRuntime) List(ctx context.Context) ([]clusterbackup.BackupSummary, error) {
	if ctx == nil || !runtime.authorized() {
		return nil, errGatewayBackupOperator
	}
	return runtime.repository.List()
}

// Release removes one published backup through the repository's crash-safe
// two-step release: the certificate is renamed to a deletion marker and
// synced before any artifact is unlinked, and recovery finishes a crashed
// release. A restore reads its own verified staging copy, and an artifact view
// opened before the release keeps its bytes, so release cannot tear a restore.
func (runtime *gatewayBackupOperatorRuntime) Release(ctx context.Context, operation [sha256.Size]byte) ([sha256.Size]byte, error) {
	if ctx == nil || operation == ([sha256.Size]byte{}) || !runtime.authorized() {
		return [sha256.Size]byte{}, errGatewayBackupOperator
	}
	return runtime.repository.ReleaseOperation(operation)
}
