//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibejson"
)

const (
	// ReplicatedUserRecoveryJournalBytes is the exact record region required by
	// the current replicated SQL user limits. The file also contains two
	// storeio header sectors.
	ReplicatedUserRecoveryJournalBytes = replapply.UserRecoveryJournalBytes
	// ReplicatedTransactionMarkerBytes is the exact fixed decision-log window.
	ReplicatedTransactionMarkerBytes = replapply.TransactionMarkerBytes
	// ReplicatedSystemRecoveryJournalBytes is the exact sealed decision suffix
	// retained by the hidden state table.
	ReplicatedSystemRecoveryJournalBytes = replapply.SystemRecoveryJournalBytes
)

// ReplicatedShardStoreSidecarProfile freezes the exact sealed sidecars owned
// by the base replicated SQL root.
type ReplicatedShardStoreSidecarProfile = replapply.ShardStoreSidecarProfile

// ReplicatedApplySidecarProfile freezes the exact sealed recovery journal of
// the hidden system table. The base identity already owns txn.vtm.
type ReplicatedApplySidecarProfile = replapply.ApplySidecarProfile

type replicatedShardStoreSidecarVibe ReplicatedShardStoreSidecarProfile
type replicatedApplySidecarVibe ReplicatedApplySidecarProfile

func canonicalReplicatedShardStoreSidecars() ReplicatedShardStoreSidecarProfile {
	return replapply.CanonicalShardStoreSidecars()
}

func canonicalReplicatedApplySidecars() ReplicatedApplySidecarProfile {
	return replapply.CanonicalApplySidecars()
}

func canonicalReplicatedLedgerApplySidecars() ReplicatedApplySidecarProfile {
	return replapply.CanonicalLedgerApplySidecars()
}

func replicatedCaptureRecoveryJournalBytes(limits ReplicatedShardStoreLimits) uint64 {
	return replapply.CaptureRecoveryJournalBytes(toReplLimits(limits))
}

func canonicalReplicatedApplySidecarsForLimits(limits ReplicatedShardStoreLimits) ReplicatedApplySidecarProfile {
	return replapply.CanonicalApplySidecarsForLimits(toReplLimits(limits))
}

func validateReplicatedShardStoreSidecarGrammar(profile ReplicatedShardStoreSidecarProfile) error {
	return replapply.ValidateShardStoreSidecarGrammar(profile, ErrReplicatedShardStoreProfile)
}

func validateReplicatedApplySidecarGrammar(profile ReplicatedApplySidecarProfile) error {
	return replapply.ValidateApplySidecarGrammar(profile, ErrReplicatedApplyMismatch)
}

func validateReplicatedShardStoreSidecarsForLimits(
	profile ReplicatedShardStoreSidecarProfile,
	limits ReplicatedShardStoreLimits,
) error {
	return replapply.ValidateShardStoreSidecarsForLimits(profile, toReplLimits(limits), ErrReplicatedShardStoreProfile)
}

func validateReplicatedApplySidecarsForLimits(
	profile ReplicatedApplySidecarProfile,
	limits ReplicatedShardStoreLimits,
) error {
	return replapply.ValidateApplySidecarsForLimits(profile, toReplLimits(limits), ErrReplicatedApplyMismatch)
}

func (profile *replicatedShardStoreSidecarVibe) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	return replapply.AppendShardStoreSidecars(w, ReplicatedShardStoreSidecarProfile(*profile))
}

func (profile *replicatedApplySidecarVibe) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	return replapply.AppendApplySidecars(w, ReplicatedApplySidecarProfile(*profile))
}

func (profile *replicatedShardStoreSidecarVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedShardStoreSidecarProfile
	if err := replapply.DecodeShardStoreSidecarsVibe(&c, &decoded, ErrReplicatedShardStoreProfile); err != nil {
		return c, err
	}
	*profile = replicatedShardStoreSidecarVibe(decoded)
	return c, nil
}

func (profile *replicatedApplySidecarVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedApplySidecarProfile
	if err := decodeReplicatedApplySidecarsVibe(&c, &decoded); err != nil {
		return c, err
	}
	*profile = replicatedApplySidecarVibe(decoded)
	return c, nil
}
