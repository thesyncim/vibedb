package replapply

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

const (
	// UserRecoveryJournalBytes is the exact record region required by the
	// current replicated SQL user limits. The file also contains two storeio
	// header sectors.
	UserRecoveryJournalBytes = (uint64(16) << 20) + 135*storeio.RecoveryJournalMinSectorSize
	// TransactionMarkerBytes is the exact fixed decision-log window.
	TransactionMarkerBytes uint64 = 256 << 10
	// SystemRecoveryJournalBytes is the exact sealed decision suffix retained
	// by the hidden state table.
	SystemRecoveryJournalBytes uint64 = 2 << 20
)

// ShardStoreSidecarProfile freezes the exact sealed sidecars owned by the base
// replicated SQL root.
type ShardStoreSidecarProfile struct {
	UserRecoveryJournalBytes uint64
	TransactionMarkerBytes   uint64
}

// ApplySidecarProfile freezes the exact sealed recovery journal of the hidden
// system table. The base identity already owns txn.vtm.
type ApplySidecarProfile struct {
	SystemRecoveryJournalBytes uint64
}

type shardStoreSidecarVibe ShardStoreSidecarProfile
type applySidecarVibe ApplySidecarProfile

var shardStoreSidecarFields = vibejson.MakeFieldSet(
	"user_recovery_journal_bytes", "transaction_marker_bytes",
)

var shardStoreSidecarFieldNames = [...]string{
	"user_recovery_journal_bytes", "transaction_marker_bytes",
}

// CanonicalShardStoreSidecars returns the canonical sidecar profile for the
// base replicated SQL root.
func CanonicalShardStoreSidecars() ShardStoreSidecarProfile {
	return ShardStoreSidecarProfile{
		UserRecoveryJournalBytes: UserRecoveryJournalBytes,
		TransactionMarkerBytes:   TransactionMarkerBytes,
	}
}

// CanonicalApplySidecars returns the canonical sidecar profile for the hidden
// system table.
func CanonicalApplySidecars() ApplySidecarProfile {
	return ApplySidecarProfile{
		SystemRecoveryJournalBytes: SystemRecoveryJournalBytes,
	}
}

// CanonicalLedgerApplySidecars retains the legacy ledger geometry as a
// compatibility floor.
func CanonicalLedgerApplySidecars() ApplySidecarProfile {
	return ApplySidecarProfile{SystemRecoveryJournalBytes: 16838144}
}

// CaptureRecoveryJournalBytes returns the sealed recovery-journal size needed
// for a capture table with limits.
func CaptureRecoveryJournalBytes(limits Limits) uint64 {
	return uint64(storeio.RecoveryBatchRecordPaddedSizeForPayload(
		storeio.RecoveryJournalMinSectorSize,
		limits.MaxBatchDocuments,
		limits.MaxBatchBytes+storeio.RecoveryConditionalHeaderSize,
	))
}

// CanonicalApplySidecarsForLimits returns the canonical apply sidecar profile
// matching limits.
func CanonicalApplySidecarsForLimits(limits Limits) ApplySidecarProfile {
	if limits.MaxDocumentBytes == requestledger.MaxCommandBytes {
		legacy := CanonicalLedgerApplySidecars()
		required := uint64(
			storeio.RecoveryBatchRecordPaddedSizeForPayload(storeio.RecoveryJournalMinSectorSize,
				limits.MaxBatchDocuments, limits.MaxBatchBytes+storeio.RecoveryConditionalHeaderSize))
		if required > legacy.SystemRecoveryJournalBytes {
			return ApplySidecarProfile{SystemRecoveryJournalBytes: required}
		}
		return legacy
	}
	return CanonicalApplySidecars()
}

// ValidateShardStoreSidecarGrammar checks exact canonical shard-store sidecar geometry.
func ValidateShardStoreSidecarGrammar(profile ShardStoreSidecarProfile, errProfile error) error {
	if profile.UserRecoveryJournalBytes != UserRecoveryJournalBytes ||
		profile.TransactionMarkerBytes != TransactionMarkerBytes {
		return fmt.Errorf("%w: invalid sealed sidecar geometry", errProfile)
	}
	return nil
}

// ValidateApplySidecarGrammar checks exact canonical system-journal geometry.
func ValidateApplySidecarGrammar(profile ApplySidecarProfile, errMismatch error) error {
	if profile != CanonicalApplySidecars() &&
		profile != CanonicalLedgerApplySidecars() &&
		(profile.SystemRecoveryJournalBytes < CanonicalLedgerApplySidecars().SystemRecoveryJournalBytes ||
			profile.SystemRecoveryJournalBytes > storeio.RecoveryJournalMaxCapacityBytes ||
			profile.SystemRecoveryJournalBytes%storeio.RecoveryJournalMinSectorSize != 0) {
		return fmt.Errorf("%w: invalid sealed system-journal geometry", errMismatch)
	}
	return nil
}

// ValidateShardStoreSidecarsForLimits checks shard-store sidecars against frozen limits.
func ValidateShardStoreSidecarsForLimits(
	profile ShardStoreSidecarProfile,
	limits Limits,
	errProfile error,
) error {
	if err := ValidateShardStoreSidecarGrammar(profile, errProfile); err != nil {
		return err
	}
	required := storeio.RecoveryBatchRecordPaddedSizeForPayload(
		storeio.RecoveryJournalMinSectorSize,
		limits.MaxBatchDocuments,
		limits.MaxBatchBytes+storeio.RecoveryConditionalHeaderSize,
	)
	if required <= 0 || uint64(required) != profile.UserRecoveryJournalBytes {
		return fmt.Errorf(
			"%w: user journal does not exactly cover the frozen batch profile",
			errProfile,
		)
	}
	decisionBytes, ok := storeio.TxnDecisionRecordPaddedSize(2)
	if !ok || uint64(decisionBytes) > profile.TransactionMarkerBytes {
		return fmt.Errorf(
			"%w: transaction marker cannot hold one user/system decision",
			errProfile,
		)
	}
	return nil
}

// ValidateApplySidecarsForLimits checks apply sidecars against frozen system table limits.
func ValidateApplySidecarsForLimits(
	profile ApplySidecarProfile,
	limits Limits,
	errMismatch error,
) error {
	if err := ValidateApplySidecarGrammar(profile, errMismatch); err != nil {
		return err
	}
	if profile != CanonicalApplySidecarsForLimits(limits) ||
		profile.SystemRecoveryJournalBytes > storeio.RecoveryJournalMaxCapacityBytes {
		return fmt.Errorf("%w: system journal does not match the frozen table profile", errMismatch)
	}
	required := storeio.RecoveryBatchRecordPaddedSizeForPayload(
		storeio.RecoveryJournalMinSectorSize,
		limits.MaxBatchDocuments,
		limits.MaxBatchBytes+storeio.RecoveryConditionalHeaderSize,
	)
	if required <= 0 || uint64(required) > profile.SystemRecoveryJournalBytes {
		return fmt.Errorf(
			"%w: system journal cannot cover the frozen batch profile",
			errMismatch,
		)
	}
	return nil
}

// MarshalJSON encodes ShardStoreSidecarProfile with strict canonical grammar.
func (profile ShardStoreSidecarProfile) MarshalJSON() ([]byte, error) {
	if err := ValidateShardStoreSidecarGrammar(profile, defaultShardStoreProfileErr); err != nil {
		return nil, err
	}
	encoded := shardStoreSidecarVibe(profile)
	return vibejson.Marshal(&encoded)
}

// UnmarshalJSON decodes ShardStoreSidecarProfile with strict canonical grammar.
func (profile *ShardStoreSidecarProfile) UnmarshalJSON(data []byte) error {
	var decoded shardStoreSidecarVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*profile = ShardStoreSidecarProfile(decoded)
	return nil
}

// MarshalJSON encodes ApplySidecarProfile with strict canonical grammar.
func (profile ApplySidecarProfile) MarshalJSON() ([]byte, error) {
	if err := ValidateApplySidecarGrammar(profile, defaultMismatchErr); err != nil {
		return nil, err
	}
	encoded := applySidecarVibe(profile)
	return vibejson.Marshal(&encoded)
}

// UnmarshalJSON decodes ApplySidecarProfile with strict canonical grammar.
func (profile *ApplySidecarProfile) UnmarshalJSON(data []byte) error {
	var decoded applySidecarVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*profile = ApplySidecarProfile(decoded)
	return nil
}

// AppendShardStoreSidecars appends a ShardStoreSidecarProfile in canonical JSON form.
func AppendShardStoreSidecars(w vibejson.TrustedAppender, value ShardStoreSidecarProfile) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"user_recovery_journal_bytes":`).Uint(value.UserRecoveryJournalBytes)
	w = w.RawUnchecked(`,"transaction_marker_bytes":`).Uint(value.TransactionMarkerBytes)
	return w.RawByteUnchecked('}')
}

func (profile *shardStoreSidecarVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return AppendShardStoreSidecars(w, ShardStoreSidecarProfile(*profile))
}

func (profile *applySidecarVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return AppendApplySidecars(w, ApplySidecarProfile(*profile))
}

// DecodeShardStoreSidecarsVibe strictly decodes ShardStoreSidecarProfile from c.
func DecodeShardStoreSidecarsVibe(c *vibejson.DecodeCursor, dst *ShardStoreSidecarProfile, errProfile error) error {
	if err := c.BeginObject("replicated shard sidecars"); err != nil {
		return fmt.Errorf("vibedb: SQL catalog replicated shard sidecars must be a JSON object")
	}
	var decoded ShardStoreSidecarProfile
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := shardStoreSidecarFields.Lookup(name, true)
		if !known {
			return fmt.Errorf("vibedb: replicated shard sidecars contains unknown member %q", name)
		}
		if err := MarkCatalogField(&seen, index, "replicated shard sidecars", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = c.Uint(&decoded.UserRecoveryJournalBytes)
		case 1:
			err = c.Uint(&decoded.TransactionMarkerBytes)
		}
		if err != nil {
			return err
		}
	}
	for index, name := range shardStoreSidecarFieldNames {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: replicated shard sidecars are missing member %q", name)
		}
	}
	if err := ValidateShardStoreSidecarGrammar(decoded, errProfile); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func (profile *shardStoreSidecarVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded ShardStoreSidecarProfile
	if err := DecodeShardStoreSidecarsVibe(&c, &decoded, defaultShardStoreProfileErr); err != nil {
		return c, err
	}
	*profile = shardStoreSidecarVibe(decoded)
	return c, nil
}

func (profile *applySidecarVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded ApplySidecarProfile
	if err := DecodeApplySidecarsVibe(&c, &decoded, defaultMismatchErr); err != nil {
		return c, err
	}
	*profile = applySidecarVibe(decoded)
	return c, nil
}
