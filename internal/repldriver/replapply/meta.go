package replapply

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// ApplyProfileDigest computes the canonical SHA-256 digest binding store identity,
// placement profile, and portable logical relation manifest.
func ApplyProfileDigest(identity StoreIdentity, placement PlacementProfile) [32]byte {
	var scratch [512]byte
	buf := append(scratch[:0], ApplyProfileDomain...)
	buf = binary.LittleEndian.AppendUint16(buf, ApplyKeyProfile)
	buf = appendApplyProfileString(buf, identity.UserTable)
	buf = appendApplyProfileStrings(buf, identity.UserPrimaryKeys)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxKeyBytes))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxDocumentBytes))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxBatchDocuments))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxBatchBytes))
	buf = appendApplyProfileString(buf, string(identity.Binding.Distribution))
	buf = appendApplyProfileString(buf, string(identity.Binding.Shard))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.Binding.AllocationGeneration))
	buf = binary.LittleEndian.AppendUint16(buf, placement.Format)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(placement.TupleVersion))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(placement.MapperVersion))
	buf = appendApplyProfileStrings(buf, placement.ShardKeys)
	buf = append(buf, placement.Range.Start[:]...)
	buf = append(buf, placement.Range.End.Point[:]...)
	if placement.Range.End.Max {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = binary.LittleEndian.AppendUint16(buf, identity.RelationCount)
	buf = binary.LittleEndian.AppendUint64(buf, identity.RelationSchemaGeneration)
	logicalManifest := RelationApplyManifestDigest(identity)
	return sha256.Sum256(append(buf, logicalManifest[:]...))
}

func appendApplyProfileString(buf []byte, value string) []byte {
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(value)))
	return append(buf, value...)
}

func appendApplyProfileStrings(buf []byte, values []string) []byte {
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(values)))
	for _, value := range values {
		buf = appendApplyProfileString(buf, value)
	}
	return buf
}

// NewApplyMeta builds the canonical ApplyMeta for a newly activated apply target.
func NewApplyMeta(
	identity StoreIdentity,
	storage, captureStorage string,
	options ApplyOptions,
) ApplyMeta {
	captureLimits, _ := CaptureLimits(defaultMismatchErr)
	systemLimits := ApplyTransactionSystemLimits(identity, options.RetryWindow,
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), options.TxnLimits.MaxDocuments)
	return ApplyMeta{
		Format:                           ApplyFormat,
		Storage:                          strings.Clone(storage),
		CaptureStorage:                   strings.Clone(captureStorage),
		ValidationProfile:                uint8(replicatedstate.ValidationDeterministicMutation),
		ValidationDigest:                 ApplyProfileDigest(identity, options.Placement),
		SystemLimits:                     systemLimits,
		CaptureLimits:                    captureLimits,
		MaxSessions:                      options.MaxSessions,
		RetryWindow:                      options.RetryWindow,
		TxnMaxTables:                     options.TxnLimits.MaxTables,
		TxnMaxDocuments:                  options.TxnLimits.MaxDocuments,
		TxnMaxBytes:                      options.TxnLimits.MaxBytes,
		Placement:                        OwnedPlacementProfile(options.Placement),
		RequestLedgerCapacityBytes:       options.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: options.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          options.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            options.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       options.RequestLedgerRangeIdentity,
		Sidecars:                         CanonicalApplySidecarsForLimits(systemLimits),
	}
}

// ValidateApplyOptions validates options against identity.
func ValidateApplyOptions(
	identity StoreIdentity,
	options ApplyOptions,
	errMismatch error,
) error {
	if identity.UserTable == replicatedstate.SystemTableName ||
		identity.UserTable == replicatedstate.TransitionCaptureTableName {
		return fmt.Errorf("%w: user table uses the reserved system table name", errMismatch)
	}
	relationCount := int(identity.RelationCount)
	relationDocuments := 0
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		limits := identity.Relations[ordinal].Limits
		relationDocuments = min(replication.MaxMutations, relationDocuments+limits.MaxBatchDocuments)
	}
	maxTxnDocuments, err := replicatedstate.RequiredBundleTransactionDocuments(
		relationDocuments, options.RetryWindow, true,
	)
	if err != nil {
		return fmt.Errorf("%w: transaction document profile", errMismatch)
	}
	if options.MaxSessions == 0 ||
		options.MaxSessions > replicatedstate.MaxRetainedSessions ||
		options.RetryWindow == 0 ||
		options.RetryWindow > replicatedstate.MaxSessionRetryWindow ||
		options.TxnLimits.MaxTables < relationCount+2 ||
		options.TxnLimits.MaxDocuments < maxTxnDocuments ||
		options.TxnLimits.MaxBytes <= 0 {
		return fmt.Errorf("%w: invalid transaction or retention limits", errMismatch)
	}
	requiredBytes, err := ApplyTransactionByteFloor(identity, options.RetryWindow,
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), 0, errMismatch, options.TxnLimits.MaxDocuments)
	if err != nil || options.TxnLimits.MaxBytes < requiredBytes {
		return fmt.Errorf("%w: transaction byte limit does not cover apply and capture", errMismatch)
	}
	if err := ValidatePlacementProfile(options.Placement, identity, errMismatch); err != nil {
		return err
	}
	return ValidateRequestLedgerOptions(options, errMismatch)
}

// ValidateRequestLedgerOptions validates the optional request-ledger capacity and range fields.
func ValidateRequestLedgerOptions(options ApplyOptions, errMismatch error) error {
	enabled := options.RequestLedgerCapacityBytes != 0 ||
		options.RequestLedgerCleanupReserveBytes != 0 ||
		options.RequestLedgerRangeStart != ([sha256.Size]byte{}) ||
		options.RequestLedgerRangeEnd != ([sha256.Size]byte{}) ||
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{})
	if !enabled {
		return nil
	}
	if options.RequestLedgerCapacityBytes == 0 ||
		options.RequestLedgerCapacityBytes > math.MaxInt64 ||
		options.RequestLedgerCleanupReserveBytes == 0 ||
		options.RequestLedgerCleanupReserveBytes >= options.RequestLedgerCapacityBytes ||
		options.RequestLedgerRangeIdentity == ([sha256.Size]byte{}) ||
		(options.RequestLedgerRangeEnd != ([sha256.Size]byte{}) &&
			bytes.Compare(options.RequestLedgerRangeStart[:], options.RequestLedgerRangeEnd[:]) >= 0) {
		return fmt.Errorf("%w: invalid request-ledger capacity or range", errMismatch)
	}
	return nil
}

// ValidatePlacementProfile validates profile grammar and requires ShardKeys to match identity.UserPrimaryKeys.
func ValidatePlacementProfile(profile PlacementProfile, identity StoreIdentity, errMismatch error) error {
	if ValidatePlacementProfileGrammar(profile, errMismatch) != nil ||
		!slices.Equal(profile.ShardKeys, identity.UserPrimaryKeys) {
		return fmt.Errorf("%w: unsupported or non-canonical primary-key placement profile", errMismatch)
	}
	return nil
}

// ValidatePlacementProfileGrammar validates placement grammar independent of a store identity.
func ValidatePlacementProfileGrammar(profile PlacementProfile, errMismatch error) error {
	if profile.Format != PlacementProfileFormat ||
		ValidatePrimaryKeyPointers(profile.ShardKeys, errMismatch) != nil ||
		profile.TupleVersion != distribution.CurrentTupleVersion ||
		profile.MapperVersion != distribution.NativeMapperVersion ||
		!profile.Range.Valid() ||
		(profile.Range.End.Max && profile.Range.End.Point != (distribution.KeyspacePoint{})) {
		return fmt.Errorf("%w: unsupported or non-canonical primary-key placement profile", errMismatch)
	}
	return nil
}

// OwnedPlacementProfile returns a cloned PlacementProfile with owned ShardKeys.
func OwnedPlacementProfile(profile PlacementProfile) PlacementProfile {
	profile.ShardKeys = CloneStringSlice(profile.ShardKeys)
	return profile
}

// MatchesOptions checks whether meta matches identity and options, allowing
// frozen SystemLimits and Sidecars to remain valid across online schema rollouts.
func (meta *ApplyMeta) MatchesOptions(identity StoreIdentity, options ApplyOptions, errMismatch error) bool {
	if meta == nil || ValidateApplyOptions(identity, options, errMismatch) != nil {
		return false
	}
	want := NewApplyMeta(identity, meta.Storage, meta.CaptureStorage, options)
	if meta.Equal(want) {
		return true
	}
	if meta.Validate(&identity, errMismatch) == nil {
		want.SystemLimits = meta.SystemLimits
		want.Sidecars = meta.Sidecars
		return meta.Equal(want)
	}
	return false
}

// Options extracts ApplyOptions from ApplyMeta.
func (m ApplyMeta) Options() ApplyOptions {
	return ApplyOptions{
		MaxSessions: m.MaxSessions, RetryWindow: m.RetryWindow,
		TxnLimits: durable.TxnLimits{
			MaxTables:    m.TxnMaxTables,
			MaxDocuments: m.TxnMaxDocuments,
			MaxBytes:     m.TxnMaxBytes,
		},
		Placement:                        OwnedPlacementProfile(m.Placement),
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
	}
}

// Identity converts ApplyMeta into an owned ApplyIdentity.
func (m ApplyMeta) Identity() ApplyIdentity {
	return ApplyIdentity{
		Format: m.Format, Storage: strings.Clone(m.Storage), CaptureStorage: strings.Clone(m.CaptureStorage),
		ValidationProfile: m.ValidationProfile, ValidationDigest: m.ValidationDigest,
		SystemLimits: m.SystemLimits, CaptureLimits: m.CaptureLimits, MaxSessions: m.MaxSessions,
		RetryWindow: m.RetryWindow,
		TxnLimits:   m.Options().TxnLimits, Placement: OwnedPlacementProfile(m.Placement),
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
		Sidecars:                         m.Sidecars,
	}
}

// ApplyMetaFromIdentity converts ApplyIdentity into an owned ApplyMeta.
func ApplyMetaFromIdentity(identity ApplyIdentity) ApplyMeta {
	return ApplyMeta{
		Format: identity.Format, Storage: strings.Clone(identity.Storage), CaptureStorage: strings.Clone(identity.CaptureStorage),
		ValidationProfile: identity.ValidationProfile,
		ValidationDigest:  identity.ValidationDigest, SystemLimits: identity.SystemLimits,
		CaptureLimits:                    identity.CaptureLimits,
		MaxSessions:                      identity.MaxSessions,
		RetryWindow:                      identity.RetryWindow,
		TxnMaxTables:                     identity.TxnLimits.MaxTables,
		TxnMaxDocuments:                  identity.TxnLimits.MaxDocuments,
		TxnMaxBytes:                      identity.TxnLimits.MaxBytes,
		Placement:                        OwnedPlacementProfile(identity.Placement),
		RequestLedgerCapacityBytes:       identity.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: identity.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          identity.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            identity.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       identity.RequestLedgerRangeIdentity,
		Sidecars:                         identity.Sidecars,
	}
}

// Validate checks an ApplyMeta against its parent StoreIdentity.
func (m *ApplyMeta) Validate(identity *StoreIdentity, errMismatch error) error {
	if m == nil {
		return nil
	}
	if identity == nil {
		return fmt.Errorf("%w: replicated shard binding is missing", errMismatch)
	}
	if m.Format != ApplyFormat ||
		m.ValidationProfile != uint8(replicatedstate.ValidationDeterministicMutation) ||
		ValidatePlacementProfile(m.Placement, *identity, errMismatch) != nil ||
		m.ValidationDigest != ApplyProfileDigest(*identity, m.Placement) {
		return errMismatch
	}
	if err := ValidateStorageIdentityHex(m.Storage); err != nil || m.Storage == "" ||
		m.Storage == identity.UserStorage {
		return fmt.Errorf("%w: invalid or aliased system storage identity", errMismatch)
	}
	if err := ValidateStorageIdentityHex(m.CaptureStorage); err != nil ||
		m.CaptureStorage == "" || m.CaptureStorage == identity.UserStorage ||
		m.CaptureStorage == m.Storage {
		return fmt.Errorf("%w: invalid or aliased capture storage identity", errMismatch)
	}
	hasLedger := m.RequestLedgerRangeIdentity != ([sha256.Size]byte{})
	baseIdentity := *identity
	baseIdentity.RelationCount = 1
	baseIdentity.Relations = identity.Relations[:1]
	minLimits := ApplyTransactionSystemLimits(baseIdentity, m.RetryWindow, hasLedger, m.TxnMaxDocuments)
	maxLimits := ApplyTransactionSystemLimits(*identity, m.RetryWindow, hasLedger, m.TxnMaxDocuments)
	validSystemLimits := m.SystemLimits == maxLimits ||
		(m.SystemLimits.MaxBatchDocuments >= minLimits.MaxBatchDocuments &&
			m.SystemLimits.MaxBatchDocuments <= m.TxnMaxDocuments &&
			m.SystemLimits == ApplySystemLimitsForLedger(m.RetryWindow, hasLedger, m.SystemLimits.MaxBatchDocuments))
	if !validSystemLimits {
		return fmt.Errorf("%w: system table limits", errMismatch)
	}
	captureLimits, err := CaptureLimits(errMismatch)
	if err != nil || m.CaptureLimits != captureLimits {
		return fmt.Errorf("%w: capture table limits", errMismatch)
	}
	if err := ValidateApplySidecarsForLimits(m.Sidecars, m.SystemLimits, errMismatch); err != nil {
		return err
	}
	return ValidateApplyOptions(*identity, m.Options(), errMismatch)
}

// ValidateApplyIdentity validates an ApplyIdentity against base.
func ValidateApplyIdentity(identity ApplyIdentity, base StoreIdentity, errMismatch error) error {
	meta := ApplyMetaFromIdentity(identity)
	return meta.Validate(&base, errMismatch)
}
