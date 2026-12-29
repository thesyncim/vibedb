package replread

import (
	"context"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// ValidatePrimaryPaths verifies the bounded non-empty primary-key path list
// required for reusable point-read leases.
func ValidatePrimaryPaths(primaryPaths [][]byte, maxPathBytes int, unsupportedErr error) error {
	if len(primaryPaths) == 0 || len(primaryPaths) > distribution.KeyspaceWidth {
		return unsupportedErr
	}
	for _, p := range primaryPaths {
		if len(p) == 0 || len(p) > maxPathBytes {
			return unsupportedErr
		}
	}
	return nil
}

// CheckTrustedPointFence validates that a trusted PointReadResult carries a
// non-zero applied fence matching the live relation manifest digest.
func CheckTrustedPointFence(
	point replicatedstate.PointReadResult,
	liveManifest [32]byte,
	mismatchErr error,
) error {
	if point.Fence.Applied == 0 || point.Fence.RelationManifestDigest == ([32]byte{}) ||
		point.Fence.RelationManifestDigest != liveManifest {
		return mismatchErr
	}
	return nil
}

// HasTrustedPointFence reports whether point carries a non-zero applied fence
// and manifest digest worth checking against the live machine.
func HasTrustedPointFence(point replicatedstate.PointReadResult) bool {
	return point.Fence.Applied != 0 && point.Fence.RelationManifestDigest != ([32]byte{})
}

// SetReadPreparationCancellation installs cooperative context and cancel-flag
// checks onto parser when either is active.
func SetReadPreparationCancellation(
	parser *sqlast.Parser,
	ctx context.Context,
	cancel *query.CancelFlag,
	checkpoint func(context.Context) error,
) {
	if ctx.Done() == nil && cancel == nil {
		return
	}
	parser.SetCancellationCheck(func() error {
		if err := checkpoint(ctx); err != nil {
			return err
		}
		if cancel != nil && cancel.Canceled() {
			return query.ErrCanceled
		}
		return nil
	})
}
