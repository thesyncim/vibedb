package raftmember

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// ErrApplyCapacity reports that an immutable-base WAL and its bounded apply
// store do not satisfy their shared format, cut, range, or session bounds.
var ErrApplyCapacity = errors.New(
	"raftmember: immutable-base WAL does not qualify bounded apply capacity",
)

// ValidateImmutableBaseApplyCapacity proves that one exact live WAL/apply pair
// has matching authority, a coherent durable cut, a sealed immutable-base WAL
// range, and bounded session state. Applying suffix entries does not consume
// immutable apply capacity: each session owns a fixed retry ring.
func ValidateImmutableBaseApplyCapacity(
	wal *raftstore.Store,
	apply *clusterdriver.ReplicatedApply,
) error {
	return validateLiveApplyCapacity(wal, apply, false)
}

func validateLiveCapacity(
	apply *clusterdriver.ReplicatedApply,
	profile raftstore.CapacityProfile,
	bindingFn func(clusterdriver.ReplicatedAuthorityProfile) (clusterdriver.ReplicatedShardStoreBinding, error),
	initialState func() (uint64, error),
	lastIndexFn func() (uint64, error),
	requireInitialBase bool,
	isNode bool,
) error {
	if apply == nil {
		return sqldriver.ErrReplicatedApplyClosed
	}
	applyProfile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return err
	}
	liveBinding, err := bindingFn(applyProfile.Binding.Authority)
	if err != nil {
		return err
	}
	if liveBinding != applyProfile.Binding {
		if isNode {
			return fmt.Errorf("%w: replicated apply claim belongs to another node group binding", ErrBindingMismatch)
		}
		return fmt.Errorf("%w: replicated apply claim belongs to another WAL binding", ErrBindingMismatch)
	}
	commit, err := initialState()
	if err != nil {
		return err
	}
	lastIndex, err := lastIndexFn()
	if err != nil {
		return err
	}
	if requireInitialBase && profile.LogBaseIndex != 1 {
		return fmt.Errorf("%w: require initial snapshot base 1, got %d", ErrApplyCapacity, profile.LogBaseIndex)
	}
	if isNode {
		return validateApplyCapacity(profile, applyProfile, max(commit, applyProfile.Applied), lastIndex)
	}
	return validateImmutableBaseApplyCapacity(profile, applyProfile, max(commit, applyProfile.Applied), lastIndex)
}

// ValidateNodeApplyCapacity proves the same bounded apply contract against one
// group in the authenticated node-wide log. Its per-segment index bound does
// not cap total history retained across segments.
func ValidateNodeApplyCapacity(
	group *raftstore.GroupView,
	apply *clusterdriver.ReplicatedApply,
) error {
	if group == nil {
		return ErrWALUnavailable
	}
	profile, err := group.CapacityProfile()
	if err != nil {
		return fmt.Errorf("%w: inspect node group capacity profile: %w", ErrWALUnavailable, err)
	}
	return validateLiveCapacity(
		apply, profile,
		func(auth clusterdriver.ReplicatedAuthorityProfile) (clusterdriver.ReplicatedShardStoreBinding, error) {
			return BindingFromNodeGroup(group, auth)
		},
		func() (uint64, error) {
			hard, _, err := group.InitialState()
			if err != nil {
				return 0, fmt.Errorf("%w: inspect node group hard state: %w", ErrWALUnavailable, err)
			}
			return hard.GetCommit(), nil
		},
		func() (uint64, error) {
			last, err := group.LastIndex()
			if err != nil {
				return 0, fmt.Errorf("%w: inspect node group last index: %w", ErrWALUnavailable, err)
			}
			return last, nil
		},
		false, true,
	)
}

func validateLiveApplyCapacity(
	wal *raftstore.Store,
	apply *clusterdriver.ReplicatedApply,
	requireInitialBase bool,
) error {
	if wal == nil {
		return ErrWALUnavailable
	}
	profile, err := wal.CapacityProfile()
	if err != nil {
		return fmt.Errorf("%w: inspect capacity profile: %w", ErrWALUnavailable, err)
	}
	if wal.RecoveredTornCurrentSlot() || wal.RecoveredTornFamilySlot() {
		return ErrWALQuarantined
	}
	return validateLiveCapacity(
		apply, profile,
		func(auth clusterdriver.ReplicatedAuthorityProfile) (clusterdriver.ReplicatedShardStoreBinding, error) {
			return BindingFromWAL(wal, auth)
		},
		func() (uint64, error) {
			hard, _, err := wal.InitialState()
			if err != nil {
				return 0, fmt.Errorf("%w: inspect hard state: %w", ErrWALUnavailable, err)
			}
			return hard.GetCommit(), nil
		},
		func() (uint64, error) {
			last, err := wal.LastIndex()
			if err != nil {
				return 0, fmt.Errorf("%w: inspect last index: %w", ErrWALUnavailable, err)
			}
			return last, nil
		},
		requireInitialBase, false,
	)
}

func validateImmutableBaseApplyCapacity(
	profile raftstore.CapacityProfile,
	apply clusterdriver.ReplicatedApplyCapacityProfile,
	commit uint64,
	last uint64,
) error {
	if profile.Format != raftstore.CapacityFormatImmutableBase {
		return ErrApplyCapacity
	}
	return validateApplyCapacity(profile, apply, commit, last)
}

func validateApplyCapacity(profile raftstore.CapacityProfile, apply clusterdriver.ReplicatedApplyCapacityProfile, commit, last uint64) error {
	if (profile.Format != raftstore.CapacityFormatImmutableBase && profile.Format != raftstore.CapacityFormatSegmentedNode) || profile.LogBaseIndex == 0 {
		return fmt.Errorf(
			"%w: unsupported immutable-base profile format=%d base=%d",
			ErrApplyCapacity, profile.Format, profile.LogBaseIndex,
		)
	}
	if apply.ApplyFormat != clusterdriver.ReplicatedApplyFormat {
		return fmt.Errorf(
			"%w: unsupported apply format %d",
			ErrApplyCapacity, apply.ApplyFormat,
		)
	}
	if profile.MaxEntries == 0 || apply.MaxSessions == 0 ||
		apply.MaxSessions > replicatedstate.MaxRetainedSessions ||
		apply.RetryWindow == 0 || apply.RetryWindow > replicatedstate.MaxSessionRetryWindow {
		return fmt.Errorf(
			"%w: WAL entries=%d sessions=%d retry-window=%d",
			ErrApplyCapacity, profile.MaxEntries, apply.MaxSessions, apply.RetryWindow,
		)
	}
	base := profile.LogBaseIndex
	if !apply.Initialized || apply.Applied < base || commit < base || last < base ||
		apply.CheckpointApplied > apply.Applied ||
		apply.SessionCount > apply.Applied-1 || apply.SessionSlotCount > apply.Applied-1 ||
		apply.SessionEpochHighWater > apply.Applied ||
		apply.SessionCount != 0 && apply.SessionEpochHighWater == 0 ||
		apply.Applied > commit || commit > last {
		return fmt.Errorf(
			"%w: invalid apply/WAL cut initialized=%t sessions=%d slots=%d epoch-high=%d C=%d A=%d commit=%d L=%d",
			ErrApplyCapacity, apply.Initialized, apply.SessionCount,
			apply.SessionSlotCount, apply.SessionEpochHighWater,
			apply.CheckpointApplied, apply.Applied, commit, last,
		)
	}
	if apply.SessionCount > apply.MaxSessions ||
		apply.SessionSlotCount > apply.SessionCount*uint64(apply.RetryWindow) {
		return fmt.Errorf(
			"%w: session state sessions=%d/%d slots=%d retry-window=%d",
			ErrApplyCapacity, apply.SessionCount, apply.MaxSessions,
			apply.SessionSlotCount, apply.RetryWindow,
		)
	}
	maxLast := base + profile.MaxEntries
	if maxLast < base {
		maxLast = ^uint64(0)
	}
	if profile.Format == raftstore.CapacityFormatImmutableBase && last > maxLast {
		return fmt.Errorf(
			"%w: WAL last=%d exceeds sealed range [%d,%d]",
			ErrApplyCapacity, last, base, maxLast,
		)
	}
	return nil
}
