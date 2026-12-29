//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
)

func replicatedApplyProfileDigest(
	identity ReplicatedShardStoreIdentity,
	placement ReplicatedPlacementProfile,
) [32]byte {
	return replapply.ApplyProfileDigest(toReplStoreIdentity(identity), placement)
}

func newReplicatedApplyMeta(
	identity ReplicatedShardStoreIdentity,
	storage, captureStorage string,
	options ReplicatedApplyOptions,
) replicatedApplyMeta {
	return fromReplApplyMeta(replapply.NewApplyMeta(toReplStoreIdentity(identity), storage, captureStorage, options))
}

func validateReplicatedApplyOptions(
	identity ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) error {
	return replapply.ValidateApplyOptions(toReplStoreIdentity(identity), options, ErrReplicatedApplyMismatch)
}

func validateReplicatedRequestLedgerOptions(options ReplicatedApplyOptions) error {
	return replapply.ValidateRequestLedgerOptions(options, ErrReplicatedApplyMismatch)
}

func validateReplicatedPlacementProfile(
	profile ReplicatedPlacementProfile,
	identity ReplicatedShardStoreIdentity,
) error {
	return replapply.ValidatePlacementProfile(profile, toReplStoreIdentity(identity), ErrReplicatedApplyMismatch)
}

func validateReplicatedPlacementProfileGrammar(profile ReplicatedPlacementProfile) error {
	return replapply.ValidatePlacementProfileGrammar(profile, ErrReplicatedApplyMismatch)
}

func ownedReplicatedPlacementProfile(profile ReplicatedPlacementProfile) ReplicatedPlacementProfile {
	return replapply.OwnedPlacementProfile(profile)
}

func (meta *replicatedApplyMeta) matchesOptions(
	identity ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) bool {
	if meta == nil {
		return false
	}
	conv := toReplApplyMeta(*meta)
	return conv.MatchesOptions(toReplStoreIdentity(identity), options, ErrReplicatedApplyMismatch)
}

func (m replicatedApplyMeta) options() ReplicatedApplyOptions {
	return toReplApplyMeta(m).Options()
}

func (m replicatedApplyMeta) identity() ReplicatedApplyIdentity {
	return fromReplApplyIdentity(toReplApplyMeta(m).Identity())
}

func replicatedApplyMetaFromIdentity(identity ReplicatedApplyIdentity) replicatedApplyMeta {
	return fromReplApplyMeta(replapply.ApplyMetaFromIdentity(toReplApplyIdentity(identity)))
}

func validateReplicatedApplyIdentity(
	identity ReplicatedApplyIdentity,
	base ReplicatedShardStoreIdentity,
) error {
	return replapply.ValidateApplyIdentity(toReplApplyIdentity(identity), toReplStoreIdentity(base), ErrReplicatedApplyMismatch)
}

func (m *replicatedApplyMeta) validate(identity *ReplicatedShardStoreIdentity) error {
	if m == nil {
		return nil
	}
	var basePtr *replapply.StoreIdentity
	if identity != nil {
		base := toReplStoreIdentity(*identity)
		basePtr = &base
	}
	conv := toReplApplyMeta(*m)
	return conv.Validate(basePtr, ErrReplicatedApplyMismatch)
}
