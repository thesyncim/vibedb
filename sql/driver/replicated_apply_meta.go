//go:build !norepl

package driver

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

func replicatedApplyProfileDigest(
	identity ReplicatedShardStoreIdentity,
	placement ReplicatedPlacementProfile,
) [32]byte {
	// The profile consists only of names, key paths and fixed-width fields.
	// Encode the usual case on the stack, growing only for long key lists.
	var scratch [512]byte
	buf := append(scratch[:0], replicatedApplyProfileDomain...)
	buf = binary.LittleEndian.AppendUint16(buf, replicatedApplyKeyProfile)
	buf = appendApplyProfileString(buf, identity.UserTable)
	buf = appendApplyProfileStrings(buf, identity.UserPrimaryKeys)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxKeyBytes))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxDocumentBytes))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxBatchDocuments))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxBatchBytes))
	buf = appendApplyProfileString(buf, identity.Binding.Distribution)
	buf = appendApplyProfileString(buf, identity.Binding.Shard)
	// Routing and ownership are authenticated by the current command/state
	// fence. They do not change row validation and must not change the schema
	// contract when a replacement replica is prepared after an ownership move.
	buf = binary.LittleEndian.AppendUint64(buf, identity.Binding.AllocationGeneration)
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
	logicalManifest := replicatedRelationApplyManifestDigest(identity)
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

func newReplicatedApplyMeta(
	identity ReplicatedShardStoreIdentity,
	storage, captureStorage string,
	options ReplicatedApplyOptions,
) replicatedApplyMeta {
	captureLimits, _ := replicatedCaptureLimits()
	systemLimits := replicatedApplyTransactionSystemLimits(identity, options.RetryWindow,
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), options.TxnLimits.MaxDocuments)
	return replicatedApplyMeta{
		Format:                           ReplicatedApplyFormat,
		Storage:                          strings.Clone(storage),
		CaptureStorage:                   strings.Clone(captureStorage),
		ValidationProfile:                uint8(replicatedstate.ValidationDeterministicMutation),
		ValidationDigest:                 replicatedApplyProfileDigest(identity, options.Placement),
		SystemLimits:                     systemLimits,
		CaptureLimits:                    captureLimits,
		MaxSessions:                      options.MaxSessions,
		RetryWindow:                      options.RetryWindow,
		TxnMaxTables:                     options.TxnLimits.MaxTables,
		TxnMaxDocuments:                  options.TxnLimits.MaxDocuments,
		TxnMaxBytes:                      options.TxnLimits.MaxBytes,
		Placement:                        ownedReplicatedPlacementProfile(options.Placement),
		RequestLedgerCapacityBytes:       options.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: options.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          options.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            options.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       options.RequestLedgerRangeIdentity,
		Sidecars:                         canonicalReplicatedApplySidecarsForLimits(systemLimits),
	}
}

func validateReplicatedApplyOptions(
	identity ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) error {
	if identity.UserTable == replicatedstate.SystemTableName ||
		identity.UserTable == replicatedstate.TransitionCaptureTableName {
		return fmt.Errorf(
			"%w: user table uses the reserved system table name",
			ErrReplicatedApplyMismatch,
		)
	}
	relationCount := int(identity.RelationCount)
	relationDocuments := 0
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		limits := identity.Relations[ordinal].Limits
		relationDocuments = min(
			replication.MaxMutations, relationDocuments+limits.MaxBatchDocuments,
		)
	}
	maxTxnDocuments, err := replicatedstate.RequiredBundleTransactionDocuments(
		relationDocuments, options.RetryWindow, true,
	)
	if err != nil {
		return fmt.Errorf("%w: transaction document profile", ErrReplicatedApplyMismatch)
	}
	if options.MaxSessions == 0 ||
		options.MaxSessions > replicatedstate.MaxRetainedSessions ||
		options.RetryWindow == 0 ||
		options.RetryWindow > replicatedstate.MaxSessionRetryWindow ||
		options.TxnLimits.MaxTables < relationCount+2 ||
		options.TxnLimits.MaxDocuments < maxTxnDocuments ||
		options.TxnLimits.MaxBytes <= 0 {
		return fmt.Errorf("%w: invalid transaction or retention limits", ErrReplicatedApplyMismatch)
	}
	requiredBytes, err := replicatedApplyTransactionByteFloor(identity, options.RetryWindow,
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), options.TxnLimits.MaxDocuments)
	if err != nil || options.TxnLimits.MaxBytes < requiredBytes {
		return fmt.Errorf("%w: transaction byte limit does not cover apply and capture", ErrReplicatedApplyMismatch)
	}
	if err := validateReplicatedPlacementProfile(options.Placement, identity); err != nil {
		return err
	}
	if err := validateReplicatedRequestLedgerOptions(options); err != nil {
		return err
	}
	return nil
}

func validateReplicatedRequestLedgerOptions(options ReplicatedApplyOptions) error {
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
		return fmt.Errorf("%w: invalid request-ledger capacity or range", ErrReplicatedApplyMismatch)
	}
	return nil
}

func validateReplicatedPlacementProfile(
	profile ReplicatedPlacementProfile,
	identity ReplicatedShardStoreIdentity,
) error {
	if validateReplicatedPlacementProfileGrammar(profile) != nil ||
		!slices.Equal(profile.ShardKeys, identity.UserPrimaryKeys) {
		return fmt.Errorf(
			"%w: unsupported or non-canonical primary-key placement profile",
			ErrReplicatedApplyMismatch,
		)
	}
	return nil
}

func validateReplicatedPlacementProfileGrammar(profile ReplicatedPlacementProfile) error {
	if profile.Format != ReplicatedPlacementProfileFormat ||
		validateReplicatedPrimaryKeyPointers(profile.ShardKeys) != nil ||
		profile.TupleVersion != distribution.CurrentTupleVersion ||
		profile.MapperVersion != distribution.NativeMapperVersion ||
		!profile.Range.Valid() ||
		(profile.Range.End.Max && profile.Range.End.Point != (distribution.KeyspacePoint{})) {
		return fmt.Errorf(
			"%w: unsupported or non-canonical primary-key placement profile",
			ErrReplicatedApplyMismatch,
		)
	}
	return nil
}

func ownedReplicatedPlacementProfile(profile ReplicatedPlacementProfile) ReplicatedPlacementProfile {
	profile.ShardKeys = cloneStringSlice(profile.ShardKeys)
	return profile
}

func replicatedApplyMetaMatchesOptions(
	meta *replicatedApplyMeta,
	identity ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) bool {
	if meta == nil || validateReplicatedApplyOptions(identity, options) != nil {
		return false
	}
	want := newReplicatedApplyMeta(identity, meta.Storage, meta.CaptureStorage, options)
	if meta.equal(want) {
		return true
	}
	// SystemLimits and Sidecars are frozen at initial shard activation and stay
	// unchanged when an online schema rollout adds or drops a global-index
	// relation; allow them whenever validateReplicatedApplyMeta accepts them.
	if validateReplicatedApplyMeta(meta, &identity) == nil {
		want.SystemLimits = meta.SystemLimits
		want.Sidecars = meta.Sidecars
		return meta.equal(want)
	}
	return false
}

func (m replicatedApplyMeta) options() ReplicatedApplyOptions {
	return ReplicatedApplyOptions{
		MaxSessions: m.MaxSessions, RetryWindow: m.RetryWindow,
		TxnLimits: durable.TxnLimits{
			MaxTables:    m.TxnMaxTables,
			MaxDocuments: m.TxnMaxDocuments,
			MaxBytes:     m.TxnMaxBytes,
		},
		Placement:                        ownedReplicatedPlacementProfile(m.Placement),
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
	}
}

func (m replicatedApplyMeta) identity() ReplicatedApplyIdentity {
	return ReplicatedApplyIdentity{
		Format: m.Format, Storage: strings.Clone(m.Storage), CaptureStorage: strings.Clone(m.CaptureStorage),
		ValidationProfile: m.ValidationProfile, ValidationDigest: m.ValidationDigest,
		SystemLimits: m.SystemLimits, CaptureLimits: m.CaptureLimits, MaxSessions: m.MaxSessions,
		RetryWindow: m.RetryWindow,
		TxnLimits:   m.options().TxnLimits, Placement: ownedReplicatedPlacementProfile(m.Placement),
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
		Sidecars:                         m.Sidecars,
	}
}

func replicatedApplyMetaFromIdentity(identity ReplicatedApplyIdentity) replicatedApplyMeta {
	return replicatedApplyMeta{
		Format: identity.Format, Storage: strings.Clone(identity.Storage), CaptureStorage: strings.Clone(identity.CaptureStorage),
		ValidationProfile: identity.ValidationProfile,
		ValidationDigest:  identity.ValidationDigest, SystemLimits: identity.SystemLimits,
		CaptureLimits:                    identity.CaptureLimits,
		MaxSessions:                      identity.MaxSessions,
		RetryWindow:                      identity.RetryWindow,
		TxnMaxTables:                     identity.TxnLimits.MaxTables,
		TxnMaxDocuments:                  identity.TxnLimits.MaxDocuments,
		TxnMaxBytes:                      identity.TxnLimits.MaxBytes,
		Placement:                        ownedReplicatedPlacementProfile(identity.Placement),
		RequestLedgerCapacityBytes:       identity.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: identity.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          identity.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            identity.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       identity.RequestLedgerRangeIdentity,
		Sidecars:                         identity.Sidecars,
	}
}

func validateReplicatedApplyIdentity(
	identity ReplicatedApplyIdentity,
	base ReplicatedShardStoreIdentity,
) error {
	meta := replicatedApplyMetaFromIdentity(identity)
	return validateReplicatedApplyMeta(&meta, &base)
}

func validateReplicatedApplyMeta(
	m *replicatedApplyMeta,
	identity *ReplicatedShardStoreIdentity,
) error {
	if m == nil {
		return nil
	}
	if identity == nil {
		return fmt.Errorf("%w: replicated shard binding is missing", ErrReplicatedApplyMismatch)
	}
	if m.Format != ReplicatedApplyFormat ||
		m.ValidationProfile != uint8(replicatedstate.ValidationDeterministicMutation) ||
		validateReplicatedPlacementProfile(m.Placement, *identity) != nil ||
		m.ValidationDigest != replicatedApplyProfileDigest(*identity, m.Placement) {
		return ErrReplicatedApplyMismatch
	}
	if err := validateStorageIdentity(m.Storage); err != nil || m.Storage == "" ||
		m.Storage == identity.UserStorage {
		return fmt.Errorf("%w: invalid or aliased system storage identity", ErrReplicatedApplyMismatch)
	}
	if err := validateStorageIdentity(m.CaptureStorage); err != nil ||
		m.CaptureStorage == "" || m.CaptureStorage == identity.UserStorage ||
		m.CaptureStorage == m.Storage {
		return fmt.Errorf("%w: invalid or aliased capture storage identity", ErrReplicatedApplyMismatch)
	}
	hasLedger := m.RequestLedgerRangeIdentity != ([sha256.Size]byte{})
	baseIdentity := *identity
	baseIdentity.RelationCount = 1
	baseIdentity.Relations = identity.Relations[:1]
	minLimits := replicatedApplyTransactionSystemLimits(baseIdentity, m.RetryWindow, hasLedger, m.TxnMaxDocuments)
	maxLimits := replicatedApplyTransactionSystemLimits(*identity, m.RetryWindow, hasLedger, m.TxnMaxDocuments)
	validSystemLimits := m.SystemLimits == maxLimits ||
		(m.SystemLimits.MaxBatchDocuments >= minLimits.MaxBatchDocuments &&
			m.SystemLimits.MaxBatchDocuments <= m.TxnMaxDocuments &&
			m.SystemLimits == replicatedApplySystemLimitsForLedger(m.RetryWindow, hasLedger, m.SystemLimits.MaxBatchDocuments))
	if !validSystemLimits {
		return fmt.Errorf("%w: system table limits", ErrReplicatedApplyMismatch)
	}
	captureLimits, err := replicatedCaptureLimits()
	if err != nil || m.CaptureLimits != captureLimits {
		return fmt.Errorf("%w: capture table limits", ErrReplicatedApplyMismatch)
	}
	if err := validateReplicatedApplySidecarsForLimits(m.Sidecars, m.SystemLimits); err != nil {
		return err
	}
	options := m.options()
	if err := validateReplicatedApplyOptions(*identity, options); err != nil {
		return err
	}
	return nil
}
