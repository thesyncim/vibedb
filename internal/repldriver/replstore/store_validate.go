package replstore

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// ValidateCatalog validates cold catalogFile replicated metadata invariants.
func ValidateCatalog(h ValidationHost, c CatalogFileView, metaDigest func(name string) [32]byte) error {
	if c.ReplicatedErr != nil {
		return fmt.Errorf("%w: %v", h.Errors.StoreProfile, c.ReplicatedErr)
	}
	if c.ApplyErr != nil {
		return fmt.Errorf("%w: %v", h.Errors.ApplyMismatch, c.ApplyErr)
	}
	if c.ChildApplyErr != nil {
		return fmt.Errorf("%w: %v", h.Errors.ApplyMismatch, c.ChildApplyErr)
	}
	r := c.Replicated
	if r == nil {
		if c.ApplyPresent || c.ChildApplyPresent {
			return fmt.Errorf("%w: replicated apply requires a replicated shard binding", h.Errors.ApplyMismatch)
		}
		return nil
	}
	if err := ValidateStoreIdentity(h, *r); err != nil {
		return err
	}
	if c.ApplyPresent && c.ChildApplyPresent {
		return h.Errors.ApplyMismatch
	}
	if err := c.ChildApplyValid(r); err != nil {
		return err
	}
	if c.LocalErr != nil {
		return fmt.Errorf("%w: local shard identity: %v", h.Errors.StoreProfile, c.LocalErr)
	}
	if c.Local == nil {
		return fmt.Errorf("%w: local shard identity is missing", h.Errors.StoreProfile)
	}
	if c.HasShardStoreFence {
		return fmt.Errorf("%w: local serving fence is present", h.Errors.StoreProfile)
	}
	if r.LogID != c.Local.LogID || r.Binding.Distribution != string(c.Local.Distribution) ||
		r.Binding.Shard != string(c.Local.Shard) ||
		r.Binding.AllocationGeneration != uint64(c.Local.AllocationGeneration) {
		return h.Errors.StoreIdentity
	}
	wantTables := int(r.RelationCount)
	if c.TableCount != wantTables || c.ViewCount != 0 {
		return fmt.Errorf(
			"%w: relation manifest must name the complete table catalog",
			h.Errors.StoreProfile,
		)
	}
	for ordinal := 0; ordinal < int(r.RelationCount); ordinal++ {
		relation := r.Relations[ordinal]
		meta := c.TableMeta(relation.Table)
		if !meta.Exists || !meta.Materialized || !meta.TriggersValid ||
			metaDigest(relation.Table) != relation.SchemaDigest ||
			meta.Storage == "" || meta.Storage != relation.Storage ||
			meta.SealedRecoveryJournalBytes != r.Sidecars.UserRecoveryJournalBytes ||
			(relation.Kind == RelationGlobalIndex && len(meta.Indexes) != 0) {
			return fmt.Errorf(
				"%w: durable relation %q metadata differs",
				h.Errors.StoreProfile, relation.Table,
			)
		}
		if relation.Kind == RelationJSON &&
			(!slices.Equal(meta.PrimaryKeyPaths, r.UserPrimaryKeys) ||
				LocalIndexDigest(meta.Indexes) != relation.LocalIndexDigest) {
			return fmt.Errorf("%w: durable base relation metadata differs", h.Errors.StoreProfile)
		}
		if meta.NormalizeErr != nil {
			return fmt.Errorf("%w: %v", h.Errors.StoreProfile, meta.NormalizeErr)
		}
		if meta.NormalizedLimits != relation.Limits {
			return fmt.Errorf(
				"%w: durable relation %q limits differ",
				h.Errors.StoreProfile, relation.Table,
			)
		}
	}
	if err := c.ApplyValid(r); err != nil {
		return err
	}
	return nil
}

// ValidateOpenedCatalog verifies that an opened database's durable tables,
// sidecars, and transaction log match its retained replicated binding.
func ValidateOpenedCatalog(h ValidationHost, d OpenedDatabaseView, tableDigest func(name string) [32]byte) error {
	if d.Replicated == nil {
		return h.Errors.StoreUnbound
	}
	r := *d.Replicated
	t := d.Table(r.UserTable)
	actual, err := IdentityForTableWithDigest(
		h, r.Binding, r.LogID, r.UserTable, t, tableDigest(r.UserTable), r.Sidecars, false,
	)
	if err != nil {
		return err
	}
	if r.RelationCount > 1 {
		actual.RelationCount = r.RelationCount
		actual.RelationSchemaGeneration = r.RelationSchemaGeneration
		actual.RelationManifestDigest = r.RelationManifestDigest
		actual.Relations = make([]RelationIdentity, len(r.Relations))
		copy(actual.Relations, r.Relations)
	}
	if !actual.Equal(r) {
		return h.Errors.StoreIdentity
	}
	members := make([]durable.NamedTable, 0, int(r.RelationCount)+1)
	for ordinal := 0; ordinal < int(r.RelationCount); ordinal++ {
		relation := r.Relations[ordinal]
		tbl := d.Table(relation.Table)
		if !OpenedRelationMatches(tbl, tableDigest(relation.Table), relation, r.Sidecars, h.IndexMethodTin) {
			return fmt.Errorf(
				"%w: opened relation %q differs",
				h.Errors.StoreProfile, relation.Table,
			)
		}
		members = append(members, durable.NamedTable{
			Name: relation.Table, Table: tbl.Table,
		})
	}
	if d.HasApply {
		if err := d.ValidateApplyTable(); err != nil {
			return err
		}
		members = append(members, durable.NamedTable{
			Name:  replicatedstate.SystemTableName,
			Table: d.ApplyTable,
		})
		if capture := d.CaptureTable; capture != nil {
			limits := d.CaptureLimits
			if !capture.HasOpaqueValues() || !capture.HasSynchronousDurability() ||
				capture.MaxKeyBytes() != limits.MaxKeyBytes ||
				capture.MaxDocumentBytes() != limits.MaxDocumentBytes ||
				capture.MaxBatchDocuments() != limits.MaxBatchDocuments ||
				capture.MaxBatchBytes() != limits.MaxBatchBytes {
				return h.Errors.ApplyMismatch
			}
			members = append(members, durable.NamedTable{
				Name:  replicatedstate.TransitionCaptureTableName,
				Table: capture,
			})
		}
	}
	if err := d.ValidateTxnTables(members); err != nil {
		return fmt.Errorf("%w: transaction-log membership: %v", h.Errors.StoreProfile, err)
	}
	if d.TxnLogOptions != (durable.TxnLogOptions{
		Capacity: r.Sidecars.TransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
	}) {
		return fmt.Errorf(
			"%w: transaction-marker profile differs",
			h.Errors.StoreProfile,
		)
	}
	return nil
}

// OpenedRelationMatches compares one opened durable table against its manifest slot.
func OpenedRelationMatches(
	t TableValidationView,
	schemaDigest [32]byte,
	relation RelationIdentity,
	sidecars SidecarProfile,
	tinMethod string,
) bool {
	if !t.Exists || !t.CollectionPresent || !t.SchemaMatches ||
		t.CollectionHasSchema != t.HasSchema ||
		schemaDigest != relation.SchemaDigest ||
		t.Columnar != relation.Columnar ||
		t.CollectionIsColumnar != t.Columnar ||
		!t.CollectionSyncDurability || !t.CollectionSupportsUpdate ||
		t.CollectionSealedJournal != sidecars.UserRecoveryJournalBytes ||
		!t.Materialized || t.Storage != relation.Storage ||
		relation.Limits != (StoreLimits{
			MaxKeyBytes:       t.CollectionMaxKeyBytes,
			MaxDocumentBytes:  t.CollectionMaxDocBytes,
			MaxBatchDocuments: t.CollectionMaxBatchDocs,
			MaxBatchBytes:     t.CollectionMaxBatchBytes,
		}) {
		return false
	}
	switch relation.Kind {
	case RelationJSON:
		return CollectionIndexFamiliesMatch(t.Indexes, t.CollectionHasIndexes, t.CollectionHasTinIndexes, tinMethod) &&
			LocalIndexDigest(t.Indexes) == relation.LocalIndexDigest
	case RelationGlobalIndex:
		return !t.CollectionHasIndexes && !t.CollectionHasTinIndexes && len(t.Indexes) == 0
	default:
		return false
	}
}

// ValidateBinding verifies all binding identities, epochs, and names are valid.
func ValidateBinding(b StoreBinding) error {
	a := b.Authority
	if b.ClusterID == ([16]byte{}) || b.ClusterIncarnation == ([16]byte{}) ||
		b.ShardIncarnation == ([16]byte{}) || b.GroupID == ([16]byte{}) ||
		b.StoreID == ([16]byte{}) || b.TopologyRecoveryEpoch == 0 ||
		b.AllocationGeneration == 0 || b.MemberID == 0 ||
		b.MemberID == math.MaxUint64 || b.MemberID == math.MaxUint64-1 ||
		a.ActivePolicyGeneration == 0 || a.ProtectionEpoch == 0 ||
		a.OwnershipEpoch == 0 || a.SchemaGeneration == 0 ||
		a.RoutingVersion == 0 || a.RouteGeneration == 0 {
		return errors.New("vibedb: replicated shard store binding contains a zero identity or generation")
	}
	if err := ValidateBindingText("distribution", b.Distribution); err != nil {
		return err
	}
	if err := ValidateBindingText("shard", b.Shard); err != nil {
		return err
	}
	return nil
}

// ValidateBindingText validates a bounded non-empty UTF-8 identity string without NUL.
func ValidateBindingText(label, value string) error {
	if value == "" || len(value) > MaxIdentityBytes ||
		!utf8.ValidString(value) || strings.IndexByte(value, 0) >= 0 {
		return fmt.Errorf("vibedb: replicated %s is not a valid bounded identity", label)
	}
	return nil
}

// ValidateUserTableName validates a replicated user table name.
func ValidateUserTableName(h ValidationHost, name string) error {
	if err := h.ValidateCatalogTableName(name); err != nil {
		return fmt.Errorf("%w: %v", h.Errors.StoreProfile, err)
	}
	if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: table name contains NUL", h.Errors.StoreProfile)
	}
	return nil
}

// ValidateBundleRelationName validates a replicated bundle relation name.
func ValidateBundleRelationName(h ValidationHost, name string) error {
	if err := ValidateUserTableName(h, name); err != nil {
		return err
	}
	if len(name) > replication.MaxIdentityBytes {
		return fmt.Errorf(
			"%w: relation name is %d bytes, maximum %d",
			h.Errors.StoreProfile, len(name), replication.MaxIdentityBytes,
		)
	}
	return nil
}

// ValidateStoreIdentity verifies every field and digest of a StoreIdentity.
func ValidateStoreIdentity(h ValidationHost, i StoreIdentity) error {
	if i.Format != ReplicatedShardStoreFormat {
		return fmt.Errorf("vibedb: unsupported replicated shard store format %d", i.Format)
	}
	if err := ValidateBinding(i.Binding); err != nil {
		return err
	}
	if i.LogID == ([16]byte{}) {
		return errors.New("vibedb: SQL log id must be nonzero")
	}
	if err := ValidateUserTableName(h, i.UserTable); err != nil {
		return err
	}
	if i.UserStorage == "" {
		return fmt.Errorf("%w: user storage identity is empty", h.Errors.StoreProfile)
	}
	if err := h.ValidateStorageIdentity(i.UserStorage); err != nil {
		return fmt.Errorf("%w: user storage identity: %v", h.Errors.StoreProfile, err)
	}
	if err := ValidatePrimaryKeyPointers(h, i.UserPrimaryKeys); err != nil {
		return err
	}
	if err := ValidateStoreLimits(h, i.UserLimits); err != nil {
		return err
	}
	if err := h.ValidateSidecarsForLimits(i.Sidecars, i.UserLimits); err != nil {
		return err
	}
	if err := ValidateRelationManifest(h, i); err != nil {
		return err
	}
	return nil
}

// ValidateStoreLimits verifies limits stay within replicated bounds.
func ValidateStoreLimits(h ValidationHost, l StoreLimits) error {
	if l.MaxKeyBytes <= 0 || l.MaxKeyBytes > MaxKeyBytes ||
		l.MaxDocumentBytes <= 0 || l.MaxDocumentBytes > MaxDocumentBytes ||
		l.MaxBatchDocuments <= 0 || l.MaxBatchDocuments > MaxDistinctMutations ||
		l.MaxBatchBytes <= 0 || l.MaxBatchBytes > MaxBatchBytes {
		return fmt.Errorf("%w: user limits exceed replicated bounds", h.Errors.StoreProfile)
	}
	return nil
}

// ValidatePrimaryKeyPointers validates 1..KeyspaceWidth unique key pointers.
func ValidatePrimaryKeyPointers(h ValidationHost, keys []string) error {
	if len(keys) < 1 || len(keys) > distribution.KeyspaceWidth {
		return fmt.Errorf("%w: invalid user primary keys", h.Errors.StoreProfile)
	}
	for i, key := range keys {
		if !replication.ValidKeyPointer(key) {
			return fmt.Errorf("%w: invalid user primary key", h.Errors.StoreProfile)
		}
		for j := 0; j < i; j++ {
			if keys[j] == key {
				return fmt.Errorf("%w: duplicate user primary key", h.Errors.StoreProfile)
			}
		}
	}
	return nil
}
