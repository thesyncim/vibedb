package replstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// BundleProvisioningMatches checks that identity's global relations match globalIndexes.
func BundleProvisioningMatches(identity StoreIdentity, globalIndexes []GlobalIndexRelation) bool {
	if int(identity.RelationCount) != len(globalIndexes)+1 {
		return false
	}
	for i := range globalIndexes {
		got := identity.Relations[i+1]
		want := globalIndexes[i]
		if got.Relation != want.Relation ||
			got.Kind != RelationGlobalIndex || got.Table != want.Table ||
			got.IndexID != want.IndexID || got.Incarnation != want.Incarnation ||
			got.LocatorCount != want.LocatorCount || got.Unique != want.Unique ||
			got.KeyEncoding != want.KeyEncoding || got.KeyArity != want.KeyArity ||
			got.TupleVersion != want.TupleVersion ||
			got.MapperVersion != want.MapperVersion || got.BucketBits != want.BucketBits {
			return false
		}
	}
	return true
}

// BindCore permanently binds a prepared local shard root into replicated mode.
func BindCore(
	h BindHost,
	binding StoreBinding,
	userTable string,
	globalIndexes []GlobalIndexRelation,
	expected *StoreIdentity,
	reservedUserStorage string,
	isBundle bool,
	hasCustomPersist bool,
) (StoreIdentity, error) {
	vh := h.ValidationHost()
	errs := h.Errors()
	if err := ValidateBinding(binding); err != nil {
		return StoreIdentity{}, err
	}
	if err := ValidateBundleRelationName(vh, userTable); err != nil {
		return StoreIdentity{}, err
	}
	if isBundle && ((len(globalIndexes) == 0 && expected == nil) || len(globalIndexes)+1 > replication.MaxRelationsPerBundle) {
		return StoreIdentity{}, fmt.Errorf("%w: global relation count", errs.StoreProfile)
	}
	var ownedGlobals []GlobalIndexRelation
	if isBundle {
		ownedGlobals = make([]GlobalIndexRelation, len(globalIndexes))
		for i := range globalIndexes {
			relation := globalIndexes[i]
			if relation.Relation != uint16(i+2) ||
				ValidateBundleRelationName(vh, relation.Table) != nil ||
				relation.IndexID == 0 || relation.Incarnation == 0 ||
				relation.LocatorCount == 0 || relation.LocatorCount > 8 ||
				!ValidGlobalIndexPlacement(
					relation.KeyEncoding, relation.KeyArity, relation.TupleVersion,
					relation.MapperVersion, relation.BucketBits,
				) {
				return StoreIdentity{}, fmt.Errorf("%w: invalid global relation slot %d", errs.StoreProfile, i+2)
			}
			duplicate := relation.Table == userTable
			for prior := 0; !duplicate && prior < i; prior++ {
				duplicate = relation.Table == ownedGlobals[prior].Table
			}
			if duplicate {
				return StoreIdentity{}, fmt.Errorf("%w: duplicate relation table", errs.StoreProfile)
			}
			relation.Table = strings.Clone(relation.Table)
			ownedGlobals[i] = relation
		}
	}
	sidecars := vh.CanonicalSidecars()
	binding = OwnedBinding(binding)
	userTable = strings.Clone(userTable)

	h.ConnectorLock()
	defer h.ConnectorUnlock()
	if h.ConnectorClosed() {
		return StoreIdentity{}, errs.DatabaseClosed
	}
	if refs := h.ConnectorRefs(); refs != 0 {
		return StoreIdentity{}, fmt.Errorf("%w: %d live SQL session(s)", errs.StoreBusy, refs)
	}
	h.CoreLock()
	defer h.CoreUnlock()
	if h.CoreClosed() {
		return StoreIdentity{}, errs.DatabaseClosed
	}
	bindLabel := "replicated"
	if isBundle {
		bindLabel = "replicated bundle"
	}
	if current := h.CurrentReplicated(); current != nil {
		mismatch := current.Binding != binding || current.UserTable != userTable || current.Sidecars != sidecars
		if isBundle {
			mismatch = mismatch || (expected != nil && !current.Equal(*expected)) || !BundleProvisioningMatches(*current, ownedGlobals)
		} else {
			mismatch = mismatch || (reservedUserStorage != "" && current.UserStorage != reservedUserStorage)
		}
		if mismatch {
			return StoreIdentity{}, fmt.Errorf("%w: catalog is already bound", errs.StoreIdentity)
		}
		if err := h.SettleCatalogLocked(); err != nil {
			return OwnedIdentity(*current), fmt.Errorf("vibedb: settle replicated shard store binding: %w", err)
		}
		if err := h.TxnLog().EnsureMinted(); err != nil {
			return OwnedIdentity(*current), fmt.Errorf("vibedb: qualify replicated transaction marker: %w", err)
		}
		return OwnedIdentity(*current), nil
	}
	if err := h.SettleCatalogLocked(); err != nil {
		return StoreIdentity{}, fmt.Errorf("vibedb: settle SQL catalog before %s bind: %w", bindLabel, err)
	}
	if h.HasServingClaimOrFenceOrRetired() {
		return StoreIdentity{}, fmt.Errorf(
			"%w: local serving, a durable serving fence, or table retirement is present",
			errs.StoreBusy,
		)
	}
	local := h.LocalShardStore()
	if local == nil {
		return StoreIdentity{}, errs.ShardStoreUnbound
	}
	if string(local.Distribution) != binding.Distribution ||
		string(local.Shard) != binding.Shard ||
		uint64(local.AllocationGeneration) != binding.AllocationGeneration {
		return StoreIdentity{}, errs.StoreIdentity
	}
	if h.CatalogTableCount() != len(ownedGlobals)+1 || h.CatalogViewCount() != 0 {
		if isBundle {
			return StoreIdentity{}, fmt.Errorf("%w: relation manifest must name the complete table catalog", errs.StoreProfile)
		}
		return StoreIdentity{}, fmt.Errorf("%w: require exactly one table and no views", errs.StoreProfile)
	}

	type pendingRelation struct {
		name      string
		candidate any
		coll      *durable.Table
		global    *GlobalIndexRelation
	}
	pending := make([]pendingRelation, 0, len(ownedGlobals)+1)
	appendInput := func(name string, global *GlobalIndexRelation) error {
		exists, _, materialized, hasColl, hasFile, hasIndexes, hasSchema, _, _, _, _ := h.TableInfoForBind(name)
		if !exists {
			if isBundle {
				return fmt.Errorf("%w: missing relation table %q", errs.StoreProfile, name)
			}
			return fmt.Errorf("%w: user table %q is not the sole catalog table", errs.StoreProfile, name)
		}
		if err := h.ValidateTableCatalogProfile(name); err != nil {
			return err
		}
		if global != nil && (hasIndexes || hasSchema) {
			return fmt.Errorf("%w: global relation %q must be locally unindexed", errs.StoreProfile, name)
		}
		if hasColl || hasFile || materialized {
			return fmt.Errorf("%w: relation table %q must be unmaterialized", errs.StoreProfile, name)
		}
		pending = append(pending, pendingRelation{name: name, global: global})
		return nil
	}
	if err := appendInput(userTable, nil); err != nil {
		return StoreIdentity{}, err
	}
	for i := range ownedGlobals {
		if err := appendInput(ownedGlobals[i].Table, &ownedGlobals[i]); err != nil {
			return StoreIdentity{}, err
		}
	}
	if expected != nil {
		if err := h.ValidateReservedBundleLocked(*expected, sidecars, local.LogID); err != nil {
			return StoreIdentity{}, err
		}
	}
	if err := h.CheckRetirementCapacityLocked(len(pending)); err != nil {
		return StoreIdentity{}, err
	}
	txnLog := h.TxnLog()
	if txnLog == nil {
		return StoreIdentity{}, fmt.Errorf("%w: transaction log is unavailable", errs.StoreProfile)
	}
	previousTxnOptions := txnLog.Options()
	sealedTxnOptions := durable.TxnLogOptions{
		Capacity: sidecars.TransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
	}
	if err := txnLog.ReconfigureUnminted(sealedTxnOptions); err != nil {
		return StoreIdentity{}, fmt.Errorf("%w: transaction marker must be absent before bind: %w", errs.StoreProfile, err)
	}
	if !isBundle && reservedUserStorage != "" {
		path := filepath.Join(h.CoreDataDir(), reservedUserStorage+".vjc")
		journal := durable.RecoveryJournalPath(path)
		if h.StoragePathInUseLocked(path) {
			return StoreIdentity{}, errors.Join(errs.StoreProfile, txnLog.ReconfigureUnminted(previousTxnOptions))
		}
		for _, candidate := range [...]string{path, journal} {
			if _, statErr := os.Lstat(candidate); statErr == nil || !os.IsNotExist(statErr) {
				return StoreIdentity{}, errors.Join(errs.StoreProfile, statErr, txnLog.ReconfigureUnminted(previousTxnOptions))
			}
		}
	}
	unpubTag := " (unpublished replicated bind)"
	if isBundle {
		unpubTag = " (unpublished replicated bundle bind)"
	}
	rollback := func(cause error) error {
		rollbackErrs := []error{cause}
		for i := len(pending) - 1; i >= 0; i-- {
			if pending[i].candidate == nil {
				continue
			}
			rollbackErrs = append(rollbackErrs, h.RollbackCandidate(pending[i].name, pending[i].candidate, unpubTag)...)
		}
		rollbackErrs = append(rollbackErrs, txnLog.ReconfigureUnminted(previousTxnOptions))
		return errors.Join(rollbackErrs...)
	}
	for i := range pending {
		var storage string
		switch {
		case expected != nil:
			storage = expected.Relations[i].Storage
		case !isBundle && reservedUserStorage != "":
			storage = reservedUserStorage
		}
		candidate, coll, err := h.PrepareCandidate(pending[i].name, storage, isBundle, sidecars)
		if err != nil {
			if candidate != nil {
				pending[i].candidate = candidate
				pending[i].coll = coll
			}
			return StoreIdentity{}, rollback(err)
		}
		pending[i].candidate = candidate
		pending[i].coll = coll
	}
	identity, err := h.IdentityForCandidate(binding, local.LogID, userTable, pending[0].candidate, sidecars)
	if err != nil {
		return StoreIdentity{}, rollback(err)
	}
	if isBundle {
		identity.RelationCount = uint16(len(pending))
		identity.RelationSchemaGeneration = binding.Authority.SchemaGeneration
		identity.Relations = make([]RelationIdentity, len(pending))
		for i := range pending {
			storage, limits, localIdxDigest, schemaDigest, columnar := h.CandidateRelationMeta(pending[i].candidate)
			relation := RelationIdentity{
				Relation: uint16(i + 1), Table: strings.Clone(pending[i].name),
				Storage: strings.Clone(storage),
				Limits:  limits,
			}
			if pending[i].global == nil {
				relation.Kind = RelationJSON
				relation.LocalIndexDigest = localIdxDigest
				relation.SchemaDigest = schemaDigest
				relation.Columnar = columnar
			} else {
				relation.Kind = RelationGlobalIndex
				relation.IndexID = pending[i].global.IndexID
				relation.Incarnation = pending[i].global.Incarnation
				relation.LocatorCount = pending[i].global.LocatorCount
				relation.Unique = pending[i].global.Unique
				relation.KeyEncoding = pending[i].global.KeyEncoding
				relation.KeyArity = pending[i].global.KeyArity
				relation.TupleVersion = pending[i].global.TupleVersion
				relation.MapperVersion = pending[i].global.MapperVersion
				relation.BucketBits = pending[i].global.BucketBits
			}
			identity.Relations[i] = relation
		}
		identity.RelationManifestDigest = RelationManifestDigest(identity)
		if err := ValidateStoreIdentity(vh, identity); err != nil {
			return StoreIdentity{}, rollback(err)
		}
		if expected != nil && !expected.Equal(identity) {
			return StoreIdentity{}, rollback(errs.StoreIdentity)
		}
	}
	members := make([]durable.NamedTable, len(pending))
	names := make([]string, len(pending))
	candidates := make([]any, len(pending))
	for i := range pending {
		members[i] = durable.NamedTable{Name: pending[i].name, Table: pending[i].coll}
		names[i] = pending[i].name
		candidates[i] = pending[i].candidate
	}
	if err := txnLog.ValidateTables(members); err != nil {
		return StoreIdentity{}, rollback(fmt.Errorf("%w: transaction-log bundle membership: %v", errs.StoreProfile, err))
	}
	stored := OwnedIdentity(identity)
	previousPending := h.ApplyPublished(names, candidates, stored)
	published, err := h.PersistCatalogLocked(hasCustomPersist)
	if err == nil && !published {
		err = errors.New("catalog persistence returned without publication")
	}
	if err != nil {
		pubErr := fmt.Errorf("vibedb: publish replicated shard store binding: %w", err)
		if isBundle {
			pubErr = fmt.Errorf("vibedb: publish replicated shard bundle binding: %w", err)
		}
		if !published && !errors.Is(err, errs.CommitOutcomeUnk) {
			h.RestorePrevious(names, previousPending)
			return StoreIdentity{}, rollback(pubErr)
		}
		if !published {
			h.MarkCatalogPending()
		}
		return OwnedIdentity(identity), pubErr
	}
	if err := txnLog.EnsureMinted(); err != nil {
		return OwnedIdentity(identity), fmt.Errorf("vibedb: qualify replicated transaction marker: %w", err)
	}
	return OwnedIdentity(identity), nil
}
