//go:build !norepl

package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
)

// ReplayReplicatedSchemaDDLShadow applies at most maxEntries (1..1024) captured
// publications, never chasing beyond the head observed at entry. Per-relation
// commits may survive independently; the cursor is published only after all
// effects of an entry are durable. Exact after-value comparisons make retries
// safe after a crash between those commits and cursor publication. Otherwise
// the fixed before witness must match, or the build fails without touching the
// source. Source serving locks are not held during target I/O.
func (a *ReplicatedApply) ReplayReplicatedSchemaDDLShadow(ctx context.Context, operation [32]byte, maxEntries int) (ReplicatedSchemaDDLShadow, error) {
	return schemaddl.ReplaySchemaDDLShadow(a.schemaDDLHost(), ctx, operation, maxEntries)
}

// FinalizeReplicatedSchemaDDLShadow catches an online target up to the exact
// externally fenced source cut, seals capture, audits the target and publishes
// the ordinary detached build receipt used by schema installation. Row work
// happened before the fence; this path is bounded by retained capture entries,
// catalog size and relation count. The caller must hold the distributed write
// fence from expectedApplied selection through return.
func (a *ReplicatedApply) FinalizeReplicatedSchemaDDLShadow(
	ctx context.Context, operation [32]byte, expectedApplied uint64,
) (ReplicatedSchemaDDLTarget, error) {
	committed, noOp, err := schemaddl.FinalizeSchemaDDLShadow(a.schemaDDLHost(), ctx, operation, expectedApplied)
	if err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	if noOp {
		return ReplicatedSchemaDDLTarget{NoOp: true}, nil
	}
	return committed.(ReplicatedSchemaDDLTarget), nil
}
