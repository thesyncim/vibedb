//go:build !norepl

package driver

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

func validateReplicatedCatalog(catalog catalogFile) error {
	r, err := catalog.getReplicatedShardStoreErr()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrReplicatedShardStoreProfile, err)
	}
	apply, err := catalog.getReplicatedApplyErr()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrReplicatedApplyMismatch, err)
	}
	childApply, err := catalog.getReplicatedChildApplyErr()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrReplicatedApplyMismatch, err)
	}
	if r == nil {
		if apply != nil || childApply != nil {
			return fmt.Errorf("%w: replicated apply requires a replicated shard binding", ErrReplicatedApplyMismatch)
		}
		return nil
	}
	if err := validateReplicatedShardStoreIdentity(*r); err != nil {
		return err
	}
	if apply != nil && childApply != nil {
		return ErrReplicatedApplyMismatch
	}
	if err := childApply.validate(r); err != nil {
		return err
	}
	local, err := catalog.getShardStoreErr()
	if err != nil {
		return fmt.Errorf("%w: local shard identity: %v", ErrReplicatedShardStoreProfile, err)
	}
	if local == nil {
		return fmt.Errorf("%w: local shard identity is missing", ErrReplicatedShardStoreProfile)
	}
	if catalog.hasShardStoreFence() {
		return fmt.Errorf("%w: local serving fence is present", ErrReplicatedShardStoreProfile)
	}
	if r.LogID != local.LogID || r.Binding.Distribution != string(local.Distribution) ||
		r.Binding.Shard != string(local.Shard) ||
		r.Binding.AllocationGeneration != uint64(local.AllocationGeneration) {
		return ErrReplicatedShardStoreIdentityMismatch
	}
	wantTables := int(r.RelationCount)
	if catalog.Tables.len() != wantTables || catalog.Views.len() != 0 {
		return fmt.Errorf(
			"%w: relation manifest must name the complete table catalog",
			ErrReplicatedShardStoreProfile,
		)
	}
	validateRelation := func(relation ReplicatedShardRelationIdentity) error {
		meta := catalog.Tables.get(relation.Table)
		if meta == nil || !meta.Materialized || meta.validateReplicatedTriggers() != nil ||
			meta.replicatedDigest() != relation.SchemaDigest ||
			meta.Storage == "" || meta.Storage != relation.Storage ||
			meta.SealedRecoveryJournalBytes != r.Sidecars.UserRecoveryJournalBytes ||
			relation.Kind == ReplicatedShardRelationGlobalIndex && len(meta.Indexes) != 0 {
			return fmt.Errorf(
				"%w: durable relation %q metadata differs",
				ErrReplicatedShardStoreProfile, relation.Table,
			)
		}
		if relation.Kind == ReplicatedShardRelationJSON &&
			(!slices.Equal(meta.primaryKeyPaths(), r.UserPrimaryKeys) ||
				replicatedLocalIndexDigest(meta.Indexes) != relation.LocalIndexDigest) {
			return fmt.Errorf("%w: durable base relation metadata differs", ErrReplicatedShardStoreProfile)
		}
		normalized, err := durable.NormalizeOptions((&table{meta: meta}).durableOptions())
		if err != nil {
			return fmt.Errorf("%w: %v", ErrReplicatedShardStoreProfile, err)
		}
		limits := ReplicatedShardStoreLimits{
			MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
			MaxBatchDocuments: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
		}
		if limits != relation.Limits {
			return fmt.Errorf(
				"%w: durable relation %q limits differ",
				ErrReplicatedShardStoreProfile, relation.Table,
			)
		}
		return nil
	}
	for ordinal := 0; ordinal < int(r.RelationCount); ordinal++ {
		if err := validateRelation(r.Relations[ordinal]); err != nil {
			return err
		}
	}
	if err := catalog.getReplicatedApply().validate(r); err != nil {
		return err
	}
	return nil
}

func (d *database) validateReplicatedCatalog() error {
	if d == nil || d.catalog.getReplicatedShardStore() == nil {
		return ErrReplicatedShardStoreUnbound
	}
	r := *d.catalog.getReplicatedShardStore()
	t := d.tables.get(r.UserTable)
	actual, err := replicatedIdentityForTable(
		r.Binding, r.LogID, r.UserTable, t, r.Sidecars, false,
	)
	if err != nil {
		return err
	}
	if r.RelationCount > 1 {
		actual.RelationCount = r.RelationCount
		actual.RelationSchemaGeneration = r.RelationSchemaGeneration
		actual.RelationManifestDigest = r.RelationManifestDigest
		actual.Relations = make([]ReplicatedShardRelationIdentity, len(r.Relations))
		copy(actual.Relations, r.Relations)
	}
	if !actual.Equal(r) {
		return ErrReplicatedShardStoreIdentityMismatch
	}
	members := make([]durable.NamedTable, 0, int(r.RelationCount)+1)
	for ordinal := 0; ordinal < int(r.RelationCount); ordinal++ {
		relation := r.Relations[ordinal]
		table := d.tables.get(relation.Table)
		if !table.openedReplicatedRelationMatches(relation, r.Sidecars) {
			return fmt.Errorf(
				"%w: opened relation %q differs",
				ErrReplicatedShardStoreProfile, relation.Table,
			)
		}
		members = append(members, durable.NamedTable{
			Name: relation.Table, Table: table.collection,
		})
	}
	if apply := d.catalog.getReplicatedApply(); apply != nil {
		applyTable := d.getReplicatedApplyTable()
		if err := validateReplicatedApplyTable(
			applyTable, apply.SystemLimits,
			apply.Sidecars,
		); err != nil {
			return err
		}
		members = append(members, durable.NamedTable{
			Name:  replicatedstate.SystemTableName,
			Table: applyTable,
		})
		if capture := d.getReplicatedCaptureTable(); capture != nil {
			limits := apply.CaptureLimits
			if !capture.HasOpaqueValues() || !capture.HasSynchronousDurability() ||
				capture.MaxKeyBytes() != limits.MaxKeyBytes ||
				capture.MaxDocumentBytes() != limits.MaxDocumentBytes ||
				capture.MaxBatchDocuments() != limits.MaxBatchDocuments ||
				capture.MaxBatchBytes() != limits.MaxBatchBytes {
				return ErrReplicatedApplyMismatch
			}
			members = append(members, durable.NamedTable{
				Name:  replicatedstate.TransitionCaptureTableName,
				Table: capture,
			})
		}
	}
	if err := d.txnLog.ValidateTables(members); err != nil {
		return fmt.Errorf("%w: transaction-log membership: %v", ErrReplicatedShardStoreProfile, err)
	}
	if d.txnLog.Options() != (durable.TxnLogOptions{
		Capacity: r.Sidecars.TransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
	}) {
		return fmt.Errorf(
			"%w: transaction-marker profile differs",
			ErrReplicatedShardStoreProfile,
		)
	}
	return nil
}

func (t *table) openedReplicatedRelationMatches(
	relation ReplicatedShardRelationIdentity,
	sidecars ReplicatedShardStoreSidecarProfile,
) bool {
	if t == nil || t.meta == nil || t.collection == nil || !t.replicatedSchemaMatches() ||
		t.collection.HasSchema() != (t.schema != nil) ||
		t.meta.replicatedDigest() != relation.SchemaDigest ||
		t.meta.Columnar != relation.Columnar ||
		t.collection.IsColumnar() != t.meta.Columnar ||
		!t.collection.HasSynchronousDurability() || !t.collection.SupportsUpdate() ||
		t.collection.SealedRecoveryJournalBytes() != sidecars.UserRecoveryJournalBytes ||
		!t.meta.Materialized || t.meta.Storage != relation.Storage ||
		relation.Limits != (ReplicatedShardStoreLimits{
			MaxKeyBytes:       t.collection.MaxKeyBytes(),
			MaxDocumentBytes:  t.collection.MaxDocumentBytes(),
			MaxBatchDocuments: t.collection.MaxBatchDocuments(),
			MaxBatchBytes:     t.collection.MaxBatchBytes(),
		}) {
		return false
	}
	switch relation.Kind {
	case ReplicatedShardRelationJSON:
		return t.replicatedCollectionIndexFamiliesMatch() &&
			replicatedLocalIndexDigest(t.meta.Indexes) == relation.LocalIndexDigest
	case ReplicatedShardRelationGlobalIndex:
		return !t.collection.HasIndexes() && !t.collection.HasTinIndexes() && len(t.meta.Indexes) == 0
	default:
		return false
	}
}

func validateReplicatedShardStoreBinding(b ReplicatedShardStoreBinding) error {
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
	if err := validateReplicatedBindingText("distribution", b.Distribution); err != nil {
		return err
	}
	if err := validateReplicatedBindingText("shard", b.Shard); err != nil {
		return err
	}
	return nil
}

func validateReplicatedBindingText(label, value string) error {
	if value == "" || len(value) > replicatedMaxIdentityBytes ||
		!utf8.ValidString(value) || strings.IndexByte(value, 0) >= 0 {
		return fmt.Errorf("vibedb: replicated %s is not a valid bounded identity", label)
	}
	return nil
}

func validateReplicatedUserTableName(name string) error {
	if err := validateCatalogTableName(name); err != nil {
		return fmt.Errorf("%w: %v", ErrReplicatedShardStoreProfile, err)
	}
	if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("%w: table name contains NUL", ErrReplicatedShardStoreProfile)
	}
	return nil
}

func validateReplicatedBundleRelationName(name string) error {
	if err := validateReplicatedUserTableName(name); err != nil {
		return err
	}
	if len(name) > replication.MaxIdentityBytes {
		return fmt.Errorf(
			"%w: relation name is %d bytes, maximum %d",
			ErrReplicatedShardStoreProfile, len(name), replication.MaxIdentityBytes,
		)
	}
	return nil
}

func validateReplicatedShardStoreIdentity(i ReplicatedShardStoreIdentity) error {
	if i.Format != ReplicatedShardStoreFormat {
		return fmt.Errorf("vibedb: unsupported replicated shard store format %d", i.Format)
	}
	if err := validateReplicatedShardStoreBinding(i.Binding); err != nil {
		return err
	}
	if i.LogID == ([16]byte{}) {
		return errors.New("vibedb: SQL log id must be nonzero")
	}
	if err := validateReplicatedUserTableName(i.UserTable); err != nil {
		return err
	}
	if i.UserStorage == "" {
		return fmt.Errorf("%w: user storage identity is empty", ErrReplicatedShardStoreProfile)
	}
	if err := validateStorageIdentity(i.UserStorage); err != nil {
		return fmt.Errorf("%w: user storage identity: %v", ErrReplicatedShardStoreProfile, err)
	}
	if err := validateReplicatedPrimaryKeyPointers(i.UserPrimaryKeys); err != nil {
		return err
	}
	if err := validateReplicatedShardStoreLimits(i.UserLimits); err != nil {
		return err
	}
	if err := validateReplicatedShardStoreSidecarsForLimits(i.Sidecars, i.UserLimits); err != nil {
		return err
	}
	if err := validateReplicatedRelationManifest(i); err != nil {
		return err
	}
	return nil
}

func validateReplicatedShardStoreLimits(l ReplicatedShardStoreLimits) error {
	if l.MaxKeyBytes <= 0 || l.MaxKeyBytes > replicatedMaxKeyBytes ||
		l.MaxDocumentBytes <= 0 || l.MaxDocumentBytes > replicatedMaxDocumentBytes ||
		l.MaxBatchDocuments <= 0 || l.MaxBatchDocuments > replicatedMaxDistinctMutations ||
		l.MaxBatchBytes <= 0 || l.MaxBatchBytes > replicatedMaxBatchBytes {
		return fmt.Errorf("%w: user limits exceed replicated bounds", ErrReplicatedShardStoreProfile)
	}
	return nil
}

func ownedReplicatedShardStoreBinding(b ReplicatedShardStoreBinding) ReplicatedShardStoreBinding {
	b.Distribution = strings.Clone(b.Distribution)
	b.Shard = strings.Clone(b.Shard)
	return b
}

func ownedReplicatedShardStoreIdentity(i ReplicatedShardStoreIdentity) ReplicatedShardStoreIdentity {
	return i.Clone()
}

func validateReplicatedPrimaryKeyPointers(keys []string) error {
	if len(keys) < 1 || len(keys) > distribution.KeyspaceWidth {
		return fmt.Errorf(
			"%w: invalid user primary keys", ErrReplicatedShardStoreProfile,
		)
	}
	for i, key := range keys {
		if !replication.ValidKeyPointer(key) {
			return fmt.Errorf(
				"%w: invalid user primary key", ErrReplicatedShardStoreProfile,
			)
		}
		for j := 0; j < i; j++ {
			if keys[j] == key {
				return fmt.Errorf(
					"%w: duplicate user primary key", ErrReplicatedShardStoreProfile,
				)
			}
		}
	}
	return nil
}
