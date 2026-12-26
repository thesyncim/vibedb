package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func completeGatewayTableDropPostCommit(
	ctx context.Context,
	retire func(context.Context) (bool, error),
	refresh func(context.Context) error,
	release func(context.Context) error,
) (resultErr error) {
	if ctx == nil || retire == nil {
		return gateway.ErrSchemaRollout
	}
	committed, err := retire(ctx)
	if err != nil {
		if committed {
			return err
		}
		if release != nil {
			return errors.Join(err, release(ctx))
		}
		return err
	}
	if !committed {
		if release != nil {
			return errors.Join(gateway.ErrSchemaRollout, release(ctx))
		}
		return gateway.ErrSchemaRollout
	}
	if refresh == nil {
		return gateway.ErrSchemaRollout
	}
	return refresh(ctx)
}

// retryGatewayTableDropAfterCommit is the exact pending-witness path used by
// IF EXISTS and recovery. It retries the publication barrier without invoking
// the durable retirement or releasing the old route gates.
func retryGatewayTableDropAfterCommit(
	ctx context.Context, pending bool, refresh func(context.Context) error,
) error {
	if ctx == nil || !pending || refresh == nil {
		return gateway.ErrSchemaRollout
	}
	return refresh(ctx)
}

func gatewayTableDropOperation(snapshot *gateway.Snapshot, table string) ([32]byte, error) {
	placement, found := snapshot.Placement(table)
	if !found {
		return [32]byte{}, gateway.ErrSchemaRollout
	}
	h := sha256.New()
	_, _ = h.Write(gatewayTableDropOperationDomain)
	_, _ = h.Write([]byte(placement.Distribution))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(table))
	for _, descriptor := range snapshot.ReplicatedShardDescriptors() {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		_, _ = h.Write(descriptor.Group.ClusterID[:])
		_, _ = h.Write(descriptor.Group.ClusterIncarnation[:])
		_, _ = h.Write(descriptor.Group.ShardIncarnation[:])
		_, _ = h.Write(descriptor.Group.GroupID[:])
	}
	var result [32]byte
	h.Sum(result[:0])
	return result, nil
}

// retainedOperation resolves pre-v2 operation directories created before the
// operation identity was detached from the global catalog generation. It is
// also a bounded recovery index for a gateway restarted after replicas built
// but before the catalog operation row existed. Replica receipts—not directory
// names—authenticate the SQL and exact source schema.

func (r *gatewaySchemaDDLRuntime) DropTable(ctx context.Context, table string, ifExists bool) (resultErr error) {
	if r == nil || ctx == nil || table == "" {
		return gateway.ErrSchemaRollout
	}
	ctx, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return err
	}
	snap, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	if placement, ok := snap.Placement(table); ok {
		job, err := r.jobs.enter(ctx, placement.Distribution)
		if err != nil {
			return err
		}
		defer job.leave()
	}
	lane, err := r.enterPublication(ctx)
	if err != nil {
		return err
	}
	defer lane.leave()
	if err = gateway.SealSchemaJob(ctx); err != nil {
		return err
	}
	return r.dropTable(ctx, table, ifExists)
}
func (r *gatewaySchemaDDLRuntime) dropTable(ctx context.Context, table string, ifExists bool) (resultErr error) {
	current, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	placement, found := current.Placement(table)
	if !found {
		if pendingTable, _, pending := current.PendingProvisionedTableRetirement(); pending && pendingTable == table {
			if err := retryGatewayTableDropAfterCommit(ctx, true, r.refresh); err != nil {
				if r.refresh == nil {
					return fmt.Errorf("%w: refresh live control directory after pending table retirement %q is unavailable", gateway.ErrSchemaRollout, table)
				}
				return fmt.Errorf("refresh live control directory after pending table retirement retry: %w", err)
			}
			return nil
		}
		if ifExists {
			if r.refresh != nil {
				if err := r.refresh(ctx); err != nil {
					return fmt.Errorf("refresh live control directory after IF EXISTS table retirement retry: %w", err)
				}
			}
			return nil
		}
		return fmt.Errorf("%w: %s", sqldriver.ErrTableNotFound, table)
	}
	operation, err := gatewayTableDropOperation(current, table)
	if err != nil {
		return err
	}
	gates := make([]gatewaySchemaDDLGate, 0, 1)
	committed := false
	released := false
	releaseGates := func(releaseCtx context.Context) error {
		if released {
			return nil
		}
		released = true
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(releaseCtx), 30*time.Second)
		defer cancel()
		var releaseErr error
		for index := len(gates) - 1; index >= 0; index-- {
			releaseErr = errors.Join(releaseErr, r.releaseGate(releaseCtx, operation, gates[index], current))
		}
		return releaseErr
	}
	defer func() {
		if committed {
			return
		}
		resultErr = errors.Join(resultErr, releaseGates(ctx))
	}()
	for _, descriptor := range current.ReplicatedShardDescriptors() {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, ok := current.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
		if !ok || route.Group != descriptor.Group {
			return gateway.ErrReplicatedRoute
		}
		gate, acquireErr := r.acquireGate(ctx, operation, route)
		if acquireErr != nil {
			return acquireErr
		}
		gates = append(gates, gate)
	}
	if len(gates) == 0 {
		return gateway.ErrReplicatedRoute
	}
	retire := func(retireCtx context.Context) (bool, error) {
		if retireErr := r.authority.RetireProvisionedTable(retireCtx, table, operation); retireErr != nil {
			// RetireProvisionedTable can report an outcome-unknown catalog write
			// after the RF3 head has already committed. Preserve the old route
			// gates whenever the durable witness proves that this exact operation
			// owns the committed removal; the next IF EXISTS/recovery pass will
			// retry publication from that witness.
			if observed, readErr := r.authority.Read(retireCtx); readErr == nil {
				pendingTable, pendingOperation, pending := observed.PendingProvisionedTableRetirement()
				if pending && pendingTable == table && pendingOperation == operation {
					committed = true
					return true, retireErr
				}
			}
			return false, retireErr
		}
		// The durable catalog retirement is the commit point. Once it succeeds,
		// publication is a retryable postcommit barrier and the old route gates
		// must remain fenced until the exact current cut is installed.
		committed = true
		return true, nil
	}
	publish := func(publishCtx context.Context) error {
		if refreshErr := r.refresh(publishCtx); refreshErr != nil {
			return fmt.Errorf("refresh live control directory after table retirement: %w", refreshErr)
		}
		return nil
	}
	if err = completeGatewayTableDropPostCommit(ctx, retire, publish, releaseGates); err != nil {
		return err
	}
	return nil
}

func (r *gatewaySchemaDDLRuntime) discardShadows(ctx context.Context, token string) error {
	if len(token) <= 64 {
		return gateway.ErrSchemaRollout
	}
	var operation [32]byte
	if _, err := hex.Decode(operation[:], []byte(token[:64])); err != nil {
		return err
	}
	ctx, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return err
	}
	head, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	p, ok := head.Placement(token[64:])
	if !ok {
		return gateway.ErrSchemaRolloutConflict
	}
	count := 0
	var result error
	for _, descriptor := range head.ReplicatedShardDescriptors() {
		if descriptor.Distribution != p.Distribution {
			continue
		}
		req := schemainstall.BuildRequest{Operation: operation, Group: descriptor.Group,
			AllocationGeneration: descriptor.AllocationGeneration, FromSchemaGeneration: descriptor.Command.SchemaGeneration,
			FromRelationManifestDigest: descriptor.Command.RelationManifestDigest}
		for _, replica := range descriptor.Replicas {
			count++
			if err := r.client.DiscardShadow(ctx, replica.Node, req); err != nil {
				result = errors.Join(result, fmt.Errorf("member %d: %w", replica.Member, err))
			}
		}
	}
	if count == 0 {
		return gateway.ErrSchemaRollout
	}
	return result
}

// settleSealedShadow settles the shadow of a job that sealed and then ended
// before its change took effect. The durable schema operation record decides:
//
//   - Complete: activation consumed the shadow; the change took effect.
//   - Planned or Running: the rollout passed its point of no return; it is
//     resumed to completion from its plan.
//   - Cancelled, or no record: nothing was activated. If no replica has
//     built its target at the drained cut, the shadow is discarded. A built
//     target cannot be discarded (the replica refuses), so the rollout is
//     resumed exactly as the next DDL of the same plan would resume it.
//
// committed reports whether the change took effect.
func (r *gatewaySchemaDDLRuntime) settleSealedShadow(ctx context.Context, token, plan string) (committed bool, err error) {
	if len(token) <= 64 {
		return false, gateway.ErrSchemaRollout
	}
	var operation [32]byte
	if _, err := hex.Decode(operation[:], []byte(token[:64])); err != nil {
		return false, err
	}
	ctx, err = serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return false, err
	}
	resume := func() (bool, error) {
		if plan == "" {
			return false, fmt.Errorf("resume sealed schema operation %x without its plan: %w", operation, gateway.ErrSchemaRolloutConflict)
		}
		return true, r.Execute(ctx, plan)
	}
	record, readErr := r.authority.ReadOperation(ctx, operation)
	switch {
	case readErr != nil && !errors.Is(readErr, gateway.ErrReplicatedOperationMissing):
		return false, fmt.Errorf("read sealed schema operation %x: %w", operation, readErr)
	case readErr == nil && record.Kind == gateway.ReplicatedOperationSchema &&
		record.State == gateway.ReplicatedOperationComplete:
		return true, nil
	case readErr == nil && record.Kind == gateway.ReplicatedOperationSchema &&
		(record.State == gateway.ReplicatedOperationPlanned || record.State == gateway.ReplicatedOperationRunning):
		return resume()
	}
	head, err := r.authority.Read(ctx)
	if err != nil {
		return false, err
	}
	placement, ok := head.Placement(token[64:])
	if !ok {
		return false, gateway.ErrSchemaRolloutConflict
	}
	for _, descriptor := range head.ReplicatedShardDescriptors() {
		if descriptor.Distribution != placement.Distribution {
			continue
		}
		for _, replica := range descriptor.Replicas {
			_, _, _, _, buildErr := r.resumeBuild(ctx, replica.Node, operation, descriptor.Group)
			if buildErr == nil {
				return resume()
			}
			if !errors.Is(buildErr, schemainstall.ErrMissing) {
				return false, fmt.Errorf("observe sealed schema build member %d: %w", replica.Member, buildErr)
			}
		}
	}
	// The rollout is rolled back: no drain it began may outlive it. A drain
	// still pending behind a held transaction when its statement ended
	// becomes active once that transaction settles, and would refuse every
	// later DDL of the table.
	var releaseErr error
	for _, descriptor := range head.ReplicatedShardDescriptors() {
		if descriptor.Distribution == placement.Distribution {
			releaseErr = errors.Join(releaseErr, r.releaseAbandonedDrain(ctx, operation, descriptor.Group))
		}
	}
	if releaseErr != nil {
		return false, fmt.Errorf("release sealed schema drains: %w", releaseErr)
	}
	return false, r.discardShadows(ctx, token)
}

// resumeSchemaJob checks the exact source generation and canonical plan before
// re-entering the idempotent shadow builder on another gateway.
