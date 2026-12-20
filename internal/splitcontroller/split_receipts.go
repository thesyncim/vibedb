package splitcontroller

import (
	"context"
	"errors"
	"io"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/splitartifact"
)

// ReceiptHistory serves only the ancestor selected by an admitted source.
type ReceiptHistory func(context.Context, splitartifact.Identity, splitartifact.Identity, io.Writer) error

// ReceiptIdentity binds a child request to both its partitioning plan and
// the admitted operation. Unlike a base image the exact size is unknown
// until the source walks its sealed control prefix.
func (p *Plan) ReceiptIdentity(child uint8, admission [32]byte) splitartifact.Identity {
	return splitartifact.Identity{Operation: [32]byte(p.OperationID()), PlanDigest: p.partitioner.Digest(), Child: child, ArtifactDigest: admission, ArtifactBytes: splitartifact.ReceiptStreamMarker}
}

func (registry *DynamicSplitData) WriteSplitReceipts(ctx context.Context, id splitartifact.Identity, w io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	registry.mu.RLock()
	entry := registry.entries[OperationID(id.Operation)]
	if entry == nil || entry.source == nil || entry.sourceLease == nil || !entry.plan.validNonRetainedChild(id.Child) {
		registry.mu.RUnlock()
		return ErrRemoteExecution
	}
	plan, source, history := entry.plan, entry.source, entry.history
	base := plan.ReceiptIdentity(id.Child, entry.planDigest)
	check := id
	check.ArtifactDigest = base.ArtifactDigest
	if check != base || (id != base && history == nil) {
		registry.mu.RUnlock()
		return ErrRemoteExecution
	}
	registry.mu.RUnlock()
	runtime, ok := source.runtime.(interface {
		SplitReceiptCut() (*replicatedstate.SplitReceiptCut, error)
	})
	if !ok {
		return ErrRemoteExecution
	}
	cut, err := runtime.SplitReceiptCut()
	if err != nil {
		return err
	}
	if !plan.SourceAdmissionIsSealed(cut.State()) {
		return errors.Join(ErrTopologyConflict, cut.Close())
	}
	if id != base {
		if err := cut.Close(); err != nil {
			return err
		}
		return history(ctx, base, id, w)
	}
	return errors.Join(cut.WriteSplitReceipts(w), cut.Close())
}
