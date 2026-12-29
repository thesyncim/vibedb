package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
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

func (runtime *gatewayBackupOperatorRuntime) prepareRun(
	ctx context.Context, operation [sha256.Size]byte, opName string,
) (context.Context, *dbjob.Job, *gateway.BackupOperationController, *gateway.BackupRepositoryCoordinator, error) {
	if runtime == nil || ctx == nil || operation == ([sha256.Size]byte{}) || runtime.authority == nil ||
		runtime.gate == nil || runtime.repository == nil || runtime.opener == nil || runtime.observer == nil {
		return nil, nil, nil, nil, errGatewayBackupOperator
	}
	if !runtime.authorized() {
		return nil, nil, nil, nil, gateway.ErrBackupOperation
	}
	registry := dbjob.Registry{Store: runtime.authority, Coordinator: hex.EncodeToString(runtime.principal.Node[:])}
	jobCtx, j, err := registry.Admit(ctx, "", dbjob.Spec{Kind: dbjob.Backup, Operation: opName})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	adapter := gatewayBackupCatalogAuthority{authority: runtime.authority}
	lifecycle, err := gateway.NewBackupOperationController(adapter, runtime.gate, runtime.principal)
	if err != nil {
		return jobCtx, j, nil, nil, err
	}
	coordinator, err := gateway.NewBackupRepositoryCoordinator(lifecycle, runtime.repository)
	if err != nil {
		return jobCtx, j, nil, nil, err
	}
	return jobCtx, j, lifecycle, coordinator, nil
}

func (runtime *gatewayBackupOperatorRuntime) Run(ctx context.Context, operation [sha256.Size]byte) (
	record gateway.ReplicatedOperationRecord, certificate clusterbackup.Certificate, resultErr error,
) {
	ctx, j, lifecycle, coordinator, err := runtime.prepareRun(ctx, operation, "BACKUP")
	if j != nil {
		defer func() { resultErr = j.Complete(ctx, resultErr) }()
	}
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
	}
	return runGatewayBackupAttempts(ctx, operation, runtime.authority, lifecycle, coordinator,
		func(routes []gateway.ReplicatedRoute) (gateway.BackupLeaderResolver, error) {
			return newGatewayBackupLeaderResolver(operation, runtime.opener, runtime.observer,
				runtime.read, runtime.write, routes)
		})
}

// RunConsistent coordinates a cluster-wide HLC-consistent live backup across
// the complete catalog inventory. When snapshotTimestamp is zero, every group's
// serving leader clock is probed and the maximum HLC timestamp is selected.
func (runtime *gatewayBackupOperatorRuntime) RunConsistent(
	ctx context.Context,
	operation [sha256.Size]byte,
	snapshotTimestamp hlc.Timestamp,
) (record gateway.ReplicatedOperationRecord, certificate clusterbackup.ConsistentCertificate, resultErr error) {
	ctx, j, lifecycle, coordinator, err := runtime.prepareRun(ctx, operation, "CONSISTENT BACKUP")
	if j != nil {
		defer func() { resultErr = j.Complete(ctx, resultErr) }()
	}
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, err
	}
	return runGatewayConsistentBackupAttempts(ctx, operation, snapshotTimestamp,
		runtime.authority, runtime.repository, lifecycle, coordinator,
		func(routes []gateway.ReplicatedRoute) (gateway.ConsistentBackupLeaderResolver, error) {
			return newGatewayBackupLeaderResolver(operation, runtime.opener, runtime.observer,
				runtime.read, runtime.write, routes)
		})
}

// ResolveConsistentBackupLeader resolves a group's serving leader to an
// HLC-consistent live backup client and clock probe reader.
func (resolver *gatewayBackupLeaderResolver) ResolveConsistentBackupLeader(
	ctx context.Context,
	group raftmember.GroupKey,
) (uint64, clusterbackup.ConsistentArtifactExporter, func(context.Context) (clusterbackup.ClockProbeResult, error), error) {
	member, client, err := resolver.resolveLeaderClient(ctx, group)
	if err != nil {
		return 0, nil, nil, err
	}
	operation := resolver.operation
	probeClock := func(probeCtx context.Context) (clusterbackup.ClockProbeResult, error) {
		return client.ProbeClock(probeCtx, clusterbackup.LiveRequest{
			Operation:    operation,
			Group:        group,
			SourceMember: member,
		})
	}
	return member, client, probeClock, nil
}

var _ gateway.ConsistentBackupLeaderResolver = (*gatewayBackupLeaderResolver)(nil)

// gatewayBackupCatalogAttempts bounds how many fresh catalog inventories one
// backup request collects before it reports ErrBackupCatalogDrift.
const gatewayBackupCatalogAttempts = 3

type gatewayBackupCatalogReader interface {
	Read(context.Context) (*gateway.Snapshot, error)
	ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
}

type gatewayBackupAttempt struct {
	snapshot  *gateway.Snapshot
	cut       clusterbackup.CatalogCut
	routes    []gateway.ReplicatedRoute
	record    gateway.ReplicatedOperationRecord
	submitted bool
}

func prepareGatewayBackupAttempt(
	ctx context.Context,
	operation [sha256.Size]byte,
	catalog gatewayBackupCatalogReader,
) (gatewayBackupAttempt, gateway.ReplicatedOperationRecord, bool, error) {
	snapshot, err := catalog.Read(ctx)
	if err != nil {
		return gatewayBackupAttempt{}, gateway.ReplicatedOperationRecord{}, false, err
	}
	cut, routes, err := gateway.BackupCatalogCut(snapshot)
	if err != nil {
		return gatewayBackupAttempt{}, gateway.ReplicatedOperationRecord{}, false, err
	}
	record, err := gateway.NewBackupOperation(operation, cut)
	if err != nil {
		return gatewayBackupAttempt{}, gateway.ReplicatedOperationRecord{}, false, err
	}
	attempt := gatewayBackupAttempt{snapshot: snapshot, cut: cut, routes: routes, record: record}
	stored, readErr := catalog.ReadOperation(ctx, operation)
	if errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
		return attempt, gateway.ReplicatedOperationRecord{}, false, nil
	}
	if readErr != nil {
		return gatewayBackupAttempt{}, gateway.ReplicatedOperationRecord{}, false, readErr
	}
	// Existing operations may already have published a certificate.
	if err := dbjob.Seal(ctx); err != nil {
		return gatewayBackupAttempt{}, gateway.ReplicatedOperationRecord{}, false, err
	}
	if stored.ID != record.ID || stored.Kind != record.Kind {
		return gatewayBackupAttempt{}, gateway.ReplicatedOperationRecord{}, false, gateway.ErrBackupOperation
	}
	attempt.submitted = true
	return attempt, stored, true, nil
}

func (a gatewayBackupAttempt) certify(
	ctx context.Context,
	catalog gatewayBackupCatalogReader,
	lifecycle *gateway.BackupOperationController,
	cuts []clusterbackup.GroupCut,
) error {
	if err := gateway.CheckBackupCutFences(a.snapshot, a.routes, cuts); err != nil {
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
	if again.Generation() != a.cut.Generation || digest != a.cut.Digest {
		return fmt.Errorf("%w: catalog generation %d became %d during collection",
			gateway.ErrBackupCatalogDrift, a.cut.Generation, again.Generation())
	}
	if a.submitted {
		return nil
	}
	if err := dbjob.Report(ctx, uint64(len(cuts))); err != nil {
		return err
	}
	if err := dbjob.Seal(ctx); err != nil {
		return err
	}
	return lifecycle.Submit(ctx, a.record)
}

func gatewayBackupOperationDrifted(stored, record gateway.ReplicatedOperationRecord) bool {
	return stored.CatalogGeneration != record.CatalogGeneration ||
		stored.IntentDigest != record.IntentDigest || !bytes.Equal(stored.Intent, record.Intent)
}

func checkExistingBackupAttempt(
	ctx context.Context,
	operation [sha256.Size]byte,
	state *gatewayBackupAttempt,
	stored gateway.ReplicatedOperationRecord,
	coordinator *gateway.BackupRepositoryCoordinator,
	requireUnconsistent bool,
	snapshotTimestamp hlc.Timestamp,
) (gateway.ReplicatedOperationRecord, clusterbackup.ConsistentCertificate, bool, error) {
	if stored.Cursor[0] == state.record.Cursor[0] {
		if next, published, found, err := coordinator.ResumePublishedCollection(ctx, stored, requireUnconsistent, snapshotTimestamp); err != nil || found {
			return next, published, true, err
		}
	}
	if !stored.Equal(state.record) {
		if gatewayBackupOperationDrifted(stored, state.record) && stored.Cursor[0] == state.record.Cursor[0] {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, true,
				fmt.Errorf("%w: backup %x was submitted at catalog generation %d, now %d; use a new backup_id",
					gateway.ErrBackupCatalogDrift, operation[:], stored.CatalogGeneration, state.record.CatalogGeneration)
		}
		return stored, clusterbackup.ConsistentCertificate{}, false, nil
	}
	state.record = stored
	return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, false, nil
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
		state, stored, exists, err := prepareGatewayBackupAttempt(ctx, operation, catalog)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
		}
		if exists {
			next, published, done, resumeErr := checkExistingBackupAttempt(ctx, operation, &state, stored, coordinator, true, hlc.Timestamp{})
			if done {
				return next, published.Certificate, resumeErr
			}
			if next.Cursor[0] != 0 || next.CatalogGeneration != 0 {
				return coordinator.ResumePartialExport(ctx, next)
			}
		}
		resolver, err := resolve(state.routes)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, err
		}
		certify := func(ctx context.Context, cuts []clusterbackup.GroupCut) error {
			return state.certify(ctx, catalog, lifecycle, cuts)
		}
		result, certificate, err := coordinator.CollectFromLeaders(ctx, state.record, state.cut, resolver, certify)
		if !errors.Is(err, gateway.ErrBackupCatalogDrift) || state.submitted {
			return result, certificate, err
		}
		drift = err
	}
	return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{},
		fmt.Errorf("%w (%d attempts exhausted)", drift, gatewayBackupCatalogAttempts)
}

// gatewayConsistentRefusalAttempts bounds how many coordinator-chosen
// timestamps one consistent backup tries when a group refuses the cut as not
// yet closed or below its history floor. Each refusal discards its drafts
// before anything is submitted, and the next attempt probes a fresh timestamp.
const gatewayConsistentRefusalAttempts = 4

// gatewayConsistentRefusalBackoff is the pause before the first retry; it
// doubles per refusal. A held closure is released by its prepared
// transaction's decision, which a short wait usually covers.
const gatewayConsistentRefusalBackoff = 20 * time.Millisecond

func gatewayConsistentRefusalRetryable(err error) bool {
	return errors.Is(err, clusterbackup.ErrConsistentTimestampNotClosed) ||
		errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable)
}

// runGatewayConsistentBackupAttempts collects one HLC-consistent backup across
// a catalog inventory with the same catalog-drift retry discipline as
// runGatewayBackupAttempts. When the coordinator chose the timestamp, a
// transient refusal retries at a fresh one; an explicit timestamp never moves.
func runGatewayConsistentBackupAttempts(
	ctx context.Context,
	operation [sha256.Size]byte,
	snapshotTimestamp hlc.Timestamp,
	catalog gatewayBackupCatalogReader,
	repository *clusterbackup.BackupRepository,
	lifecycle *gateway.BackupOperationController,
	coordinator *gateway.BackupRepositoryCoordinator,
	resolve func([]gateway.ReplicatedRoute) (gateway.ConsistentBackupLeaderResolver, error),
) (gateway.ReplicatedOperationRecord, clusterbackup.ConsistentCertificate, error) {
	var drift error
	explicitTimestamp := !snapshotTimestamp.IsEmpty()
	refusals := 0
	for attempt := 0; attempt < gatewayBackupCatalogAttempts; attempt++ {
		state, stored, exists, err := prepareGatewayBackupAttempt(ctx, operation, catalog)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, err
		}
		if exists {
			next, published, done, resumeErr := checkExistingBackupAttempt(ctx, operation, &state, stored, coordinator, false, snapshotTimestamp)
			if done {
				return next, published, resumeErr
			}
			if next.Cursor[0] != 0 || next.CatalogGeneration != 0 {
				return resumeConsistentGatewayExport(ctx, coordinator, repository, next, snapshotTimestamp, explicitTimestamp)
			}
		}
		resolver, err := resolve(state.routes)
		if err != nil {
			return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, err
		}
		certify := func(ctx context.Context, cuts []clusterbackup.GroupCut) error {
			return state.certify(ctx, catalog, lifecycle, cuts)
		}
		result, cc, err := coordinator.CollectConsistentFromLeaders(ctx, state.record, state.cut, snapshotTimestamp, resolver, certify)
		if err != nil && !state.submitted && !explicitTimestamp && gatewayConsistentRefusalRetryable(err) {
			refusals++
			if refusals >= gatewayConsistentRefusalAttempts {
				return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{},
					fmt.Errorf("%w (%d timestamps refused)", err, refusals)
			}
			if err := waitGatewayConsistentRetry(ctx, gatewayConsistentRefusalBackoff<<(refusals-1)); err != nil {
				return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, err
			}
			attempt-- // A refusal is not catalog drift.
			continue
		}
		if !errors.Is(err, gateway.ErrBackupCatalogDrift) || state.submitted {
			return result, cc, err
		}
		drift = err
	}
	return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{},
		fmt.Errorf("%w (%d attempts exhausted)", drift, gatewayBackupCatalogAttempts)
}

func waitGatewayConsistentRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

func resumeConsistentGatewayExport(
	ctx context.Context,
	coordinator *gateway.BackupRepositoryCoordinator,
	repository *clusterbackup.BackupRepository,
	stored gateway.ReplicatedOperationRecord,
	snapshotTimestamp hlc.Timestamp,
	explicitTimestamp bool,
) (gateway.ReplicatedOperationRecord, clusterbackup.ConsistentCertificate, error) {
	resumed, cert, err := coordinator.ResumeExport(ctx, stored)
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, err
	}
	if repository == nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, clusterbackup.ErrConsistentTimestamp
	}
	cc, ok, err := repository.VerifyConsistentSidecarIfPresent(cert)
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, err
	}
	if !ok {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{}, clusterbackup.PartialBackupModeError(stored.ID)
	}
	if explicitTimestamp && cc.SnapshotTimestamp != snapshotTimestamp {
		return gateway.ReplicatedOperationRecord{}, clusterbackup.ConsistentCertificate{},
			fmt.Errorf("%w: published snapshot timestamp %v differs from requested %v",
				clusterbackup.ErrConsistentTimestamp, cc.SnapshotTimestamp, snapshotTimestamp)
	}
	return resumed, cc, nil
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

func (runtime *gatewayBackupOperatorRuntime) findCertificate(operation [sha256.Size]byte) (clusterbackup.Certificate, bool, error) {
	summaries, err := runtime.repository.List()
	if err != nil {
		return clusterbackup.Certificate{}, false, err
	}
	for _, summary := range summaries {
		if summary.Operation != operation {
			continue
		}
		cert, certErr := runtime.repository.Certificate(summary.Certificate)
		if certErr != nil {
			return clusterbackup.Certificate{}, false, certErr
		}
		return cert, true, nil
	}
	return clusterbackup.Certificate{}, false, nil
}

// ConsistentMetadata loads and verifies the persisted consistency sidecar for
// record when present in the server-local backup repository.
func (runtime *gatewayBackupOperatorRuntime) ConsistentMetadata(
	ctx context.Context,
	record gateway.ReplicatedOperationRecord,
) (clusterbackup.ConsistentCertificate, bool, error) {
	if ctx == nil || !runtime.authorized() || record.ID == ([sha256.Size]byte{}) {
		return clusterbackup.ConsistentCertificate{}, false, nil
	}
	cert, found, err := runtime.findCertificate(record.ID)
	if err != nil || !found {
		return clusterbackup.ConsistentCertificate{}, false, err
	}
	return runtime.repository.VerifyConsistentSidecarIfPresent(cert)
}

// VerifyOperation verifies the published certificate and, when present, the
// cryptographic consistency sidecar for operation.
func (runtime *gatewayBackupOperatorRuntime) VerifyOperation(
	ctx context.Context,
	operation [sha256.Size]byte,
) (clusterbackup.Certificate, *clusterbackup.ConsistentCertificate, error) {
	if ctx == nil || operation == ([sha256.Size]byte{}) || !runtime.authorized() {
		return clusterbackup.Certificate{}, nil, errGatewayBackupOperator
	}
	cert, found, err := runtime.findCertificate(operation)
	if err != nil {
		return clusterbackup.Certificate{}, nil, err
	}
	if !found {
		return clusterbackup.Certificate{}, nil, clusterbackup.ErrNotFound
	}
	cc, ok, sidecarErr := runtime.repository.VerifyConsistentSidecarIfPresent(cert)
	if sidecarErr != nil {
		return clusterbackup.Certificate{}, nil, sidecarErr
	}
	if ok {
		return cert, &cc, nil
	}
	return cert, nil, nil
}

// List reports every backup published in the server-local repository, enriching
// each entry with verified HLC consistency metadata when a sidecar is present.
func (runtime *gatewayBackupOperatorRuntime) List(ctx context.Context) ([]clusterbackup.BackupSummary, error) {
	if ctx == nil || !runtime.authorized() {
		return nil, errGatewayBackupOperator
	}
	summaries, err := runtime.repository.List()
	if err != nil {
		return nil, err
	}
	for index := range summaries {
		cert, certErr := runtime.repository.Certificate(summaries[index].Certificate)
		if certErr != nil {
			return nil, certErr
		}
		cc, ok, sidecarErr := runtime.repository.VerifyConsistentSidecarIfPresent(cert)
		if sidecarErr != nil {
			return nil, sidecarErr
		}
		summaries[index].Consistent = ok
		if ok {
			summaries[index].SnapshotTimestamp = cc.SnapshotTimestamp
		}
	}
	return summaries, nil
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
