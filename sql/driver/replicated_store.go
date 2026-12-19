package driver

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

const (
	// ReplicatedShardStoreFormat is the current write-once SQL catalog binding
	// between a prepared local shard store and one replicated WAL/apply lineage.
	ReplicatedShardStoreFormat uint16 = 0

	replicatedMaxIdentityBytes     = 255
	replicatedMaxKeyBytes          = 256
	replicatedMaxDocumentBytes     = 4 << 20
	replicatedMaxDistinctMutations = 256
	replicatedMaxBatchBytes        = replication.MaxCommandBytes +
		replicatedMaxDistinctMutations*replicatedMaxKeyBytes
)

var (
	ErrReplicatedShardStoreUnbound          = errors.New("vibedb: SQL catalog is not bound to a replicated shard store")
	ErrReplicatedShardStoreIdentityMismatch = errors.New("vibedb: replicated shard store identity mismatch")
	ErrReplicatedShardStoreProfile          = errors.New("vibedb: SQL catalog does not satisfy the replicated shard store profile")
	ErrReplicatedShardStoreBusy             = errors.New("vibedb: SQL catalog cannot be bound while it has live users or pending retirement")
	// ErrDirectWriteFenced reports SQL DML or DDL refused because the catalog is
	// write-once bound to replicated apply. Reads and read-only transactions stay
	// available; a future trusted apply path must own a separate lower-level
	// capability boundary.
	ErrDirectWriteFenced = errors.New("vibedb: direct SQL writes are fenced by replicated mode")
)

// ReplicatedAuthorityProfile freezes the six topology authority generations
// that a future admission/apply adapter must match. None is a local serving
// lease.
type ReplicatedAuthorityProfile struct {
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	OwnershipEpoch         uint64
	SchemaGeneration       uint64
	RoutingVersion         uint64
	RouteGeneration        uint64
}

// ReplicatedShardStoreBinding is an exact WAL, placement, recovery, and
// authority lineage. Each prepared SQL root can bind to only one such tuple;
// this record does not prevent another root from naming the same tuple, so
// external orchestration and the retained full identity select the intended
// root. StoreID is a WAL identity, semantically distinct from GroupID and the
// SQL LogID carried by ReplicatedShardStoreIdentity.
type ReplicatedShardStoreBinding struct {
	ClusterID             [16]byte
	ClusterIncarnation    [16]byte
	TopologyRecoveryEpoch uint64
	Distribution          string
	Shard                 string
	AllocationGeneration  uint64
	ShardIncarnation      [16]byte
	GroupID               [16]byte
	MemberID              uint64
	StoreID               [16]byte
	Authority             ReplicatedAuthorityProfile
}

// ReplicatedShardStoreLimits is the exact durable admission profile frozen at
// bind. MaxBatchDocuments is the replicated state's distinct-mutation bound.
type ReplicatedShardStoreLimits struct {
	MaxKeyBytes       int
	MaxDocumentBytes  int
	MaxBatchDocuments int
	MaxBatchBytes     int
}

// ReplicatedShardRelationKind freezes the meaning of one dense physical slot
// in a catalog-owned replicated shard bundle. A bundle always has one JSON
// base relation at slot one followed by global-index relations.
type ReplicatedShardRelationKind uint8

const (
	ReplicatedShardRelationJSON ReplicatedShardRelationKind = iota + 1
	ReplicatedShardRelationGlobalIndex
)

// ReplicatedRelationKeyEncoding freezes the byte grammar used by one relation
// storage key. Global-index rows use the canonical placement tuple followed by
// a locator tuple only when the index is non-unique.
type ReplicatedRelationKeyEncoding uint8

const (
	ReplicatedRelationKeyCanonicalTuple ReplicatedRelationKeyEncoding = iota + 1
)

// ReplicatedGlobalIndexRelation is the cold provisioning input for one global
// exact-index image. Relation IDs must be dense from two; no table name or
// index identity is carried by replicated mutation commands.
type ReplicatedGlobalIndexRelation struct {
	Relation      uint16                        `json:"relation"`
	Table         string                        `json:"table"`
	IndexID       uint64                        `json:"index_id"`
	Incarnation   uint64                        `json:"incarnation"`
	LocatorCount  uint8                         `json:"locator_count"`
	Unique        bool                          `json:"unique"`
	KeyEncoding   ReplicatedRelationKeyEncoding `json:"key_encoding"`
	KeyArity      uint8                         `json:"key_arity"`
	TupleVersion  distribution.TupleVersion     `json:"tuple_version"`
	MapperVersion distribution.MapperVersion    `json:"mapper_version"`
	BucketBits    uint8                         `json:"bucket_bits"`
}

// ReplicatedShardRelationIdentity is one immutable, comparable manifest slot.
// Storage and limits name the exact local durable image. Global fields are
// zero for the base JSON relation and mandatory for a global-index relation.
type ReplicatedShardRelationIdentity struct {
	Relation         uint16
	Kind             ReplicatedShardRelationKind
	Table            string
	Storage          string
	Limits           ReplicatedShardStoreLimits
	LocalIndexDigest [sha256.Size]byte
	// SchemaDigest commits declared field types and requiredness. Zero retains
	// the original schema-free descriptor and on-disk encoding.
	SchemaDigest  [sha256.Size]byte
	Columnar      bool
	IndexID       uint64
	Incarnation   uint64
	LocatorCount  uint8
	Unique        bool
	KeyEncoding   ReplicatedRelationKeyEncoding
	KeyArity      uint8
	TupleVersion  distribution.TupleVersion
	MapperVersion distribution.MapperVersion
	BucketBits    uint8
}

// GlobalIndexStorageKeyPoint validates one stored global-index key against the
// retained schema-generation contract and maps its index tuple to an ownership
// point. For a non-unique index the appended locator tuple is validated too,
// but only the leading index tuple participates in placement. The operation is
// allocation-free and returns false for every non-global, stale-format, or
// malformed key.
func (r ReplicatedShardRelationIdentity) GlobalIndexStorageKeyPoint(
	key []byte,
) (distribution.KeyspacePoint, bool) {
	if r.Kind != ReplicatedShardRelationGlobalIndex {
		return distribution.KeyspacePoint{}, false
	}
	return r.globalIndexProfile().GlobalIndexStorageKeyPoint(key)
}

func validReplicatedGlobalIndexPlacement(
	encoding ReplicatedRelationKeyEncoding,
	arity uint8,
	tuple distribution.TupleVersion,
	mapper distribution.MapperVersion,
	bucketBits uint8,
) bool {
	return encoding == ReplicatedRelationKeyCanonicalTuple &&
		arity >= 1 && arity <= distribution.KeyspaceWidth &&
		tuple == distribution.CurrentTupleVersion &&
		mapper == distribution.NativeMapperVersion &&
		distribution.ValidVirtualBucketBits(bucketBits)
}

// ReplicatedShardStoreIdentity is the complete reopen identity. LogID is the
// already-durable SQL shard-store identity: callers must retain it and supply
// it to OpenReplicatedShardStore so a different SQL root bound to the same WAL
// tuple is rejected. It cannot distinguish or revoke a byte-identical SQL-root
// copy opened under that same WAL tuple; identity comparison alone likewise
// cannot revoke a byte-identical copy of the WAL root.
type ReplicatedShardStoreIdentity struct {
	Format          uint16
	Binding         ReplicatedShardStoreBinding
	LogID           [16]byte
	UserTable       string
	UserStorage     string
	UserPrimaryKeys []string
	UserLimits      ReplicatedShardStoreLimits
	Sidecars        ReplicatedShardStoreSidecarProfile

	// Every store carries the same dense relation manifest. Relations is an
	// exact-length, deeply owned cold slice: a singleton retains one descriptor,
	// not the maximum 59-slot capacity in every copied routing/control record.
	RelationCount            uint16
	RelationSchemaGeneration uint64
	RelationManifestDigest   [sha256.Size]byte
	Relations                []ReplicatedShardRelationIdentity
}

// Equal compares the complete logical identity, including every relation
// descriptor. Slice backing storage and capacity are deliberately irrelevant.
func (i ReplicatedShardStoreIdentity) Equal(other ReplicatedShardStoreIdentity) bool {
	return i.Format == other.Format && i.Binding == other.Binding && i.LogID == other.LogID &&
		i.UserTable == other.UserTable && i.UserStorage == other.UserStorage &&
		slices.Equal(i.UserPrimaryKeys, other.UserPrimaryKeys) && i.UserLimits == other.UserLimits &&
		i.Sidecars == other.Sidecars && i.RelationCount == other.RelationCount &&
		i.RelationSchemaGeneration == other.RelationSchemaGeneration &&
		i.RelationManifestDigest == other.RelationManifestDigest &&
		slices.Equal(i.Relations, other.Relations)
}

// IsZero reports whether no retained identity is present.
func (i ReplicatedShardStoreIdentity) IsZero() bool {
	return i.Equal(ReplicatedShardStoreIdentity{})
}

// Clone returns an independently owned identity suitable for retention across
// caller mutation or catalog publication.
func (i ReplicatedShardStoreIdentity) Clone() ReplicatedShardStoreIdentity {
	i.Binding = ownedReplicatedShardStoreBinding(i.Binding)
	i.UserTable = strings.Clone(i.UserTable)
	i.UserStorage = strings.Clone(i.UserStorage)
	i.UserPrimaryKeys = cloneStringSlice(i.UserPrimaryKeys)
	if len(i.Relations) == 0 {
		i.Relations = nil
		return i
	}
	relations := make([]ReplicatedShardRelationIdentity, len(i.Relations))
	copy(relations, i.Relations)
	for ordinal := range relations {
		relations[ordinal].Table = strings.Clone(relations[ordinal].Table)
		relations[ordinal].Storage = strings.Clone(relations[ordinal].Storage)
	}
	i.Relations = relations
	return i
}

// BindReplicatedShardStore permanently converts one opened, prepared local
// shard root into replicated mode. It requires no live Sessions, exactly one
// schema-free/view-free unmaterialized table, an absent transaction
// marker, and no prior local serving fence. Bind creates a fresh sealed user
// storage incarnation and publishes it with the complete identity in one
// catalog cut; already-materialized or marker-bearing roots are rejected rather
// than converted in place.
// Before calling, the orchestrator must call ShardStoreIdentity and durably
// retain its LogID together with binding and userTable; a crash after catalog
// publication but before this method returns can then be settled through
// OpenReplicatedShardStoreForSettlement. On success the returned full identity
// replaces or augments that pre-bind recovery record.
func (d *Database) BindReplicatedShardStore(
	binding ReplicatedShardStoreBinding,
	userTable string,
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStore(binding, userTable, nil)
}

// BindReplicatedShardStoreStorageIdentity is the topology-preparation form of
// BindReplicatedShardStore. The allocation authority supplies the exact user
// storage namespace before a split plan is published; this method never mints
// or substitutes that identity. An exact retry returns the durable binding.
func (d *Database) BindReplicatedShardStoreStorageIdentity(
	binding ReplicatedShardStoreBinding,
	userTable string,
	userStorage string,
) (ReplicatedShardStoreIdentity, error) {
	if err := validateStorageIdentity(userStorage); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: user storage identity: %v", ErrReplicatedShardStoreProfile, err,
		)
	}
	return d.bindReplicatedShardStoreExact(binding, userTable, strings.Clone(userStorage), nil)
}

// BindReplicatedShardStoreBundle permanently binds one base JSON table and a
// dense list of independently stored global-index relations to one replicated
// shard group. All named tables must be the complete, unmaterialized catalog;
// they are created, transaction-log adopted, and catalog-published as one
// activation.
func (d *Database) BindReplicatedShardStoreBundle(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreBundle(binding, userTable, globalIndexes, nil)
}

// BindReplicatedShardStoreBundleIdentity provisions a complete bundle using the
// retained identity of every relation. The identity and catalog schema must
// agree before any storage is created; an exact retry settles the same binding.
// An empty globalIndexes list provisions the base relation alone, including its
// exact local-index manifest.
func (d *Database) BindReplicatedShardStoreBundleIdentity(
	expected ReplicatedShardStoreIdentity,
	globalIndexes []ReplicatedGlobalIndexRelation,
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if !replicatedBundleProvisioningMatches(expected, globalIndexes) {
		return ReplicatedShardStoreIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	return d.bindReplicatedShardStoreBundleExact(
		expected.Binding, expected.UserTable, globalIndexes, &expected, nil,
	)
}

func (d *Database) bindReplicatedShardStoreBundle(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreBundleExact(binding, userTable, globalIndexes, nil, persist)
}

func (d *Database) bindReplicatedShardStoreBundleExact(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	expected *ReplicatedShardStoreIdentity,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreBinding(binding); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if err := validateReplicatedBundleRelationName(userTable); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if (len(globalIndexes) == 0 && expected == nil) || len(globalIndexes)+1 > replication.MaxRelationsPerBundle {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: global relation count", ErrReplicatedShardStoreProfile,
		)
	}
	ownedGlobals := make([]ReplicatedGlobalIndexRelation, len(globalIndexes))
	for i := range globalIndexes {
		relation := globalIndexes[i]
		if relation.Relation != uint16(i+2) ||
			validateReplicatedBundleRelationName(relation.Table) != nil ||
			relation.IndexID == 0 || relation.Incarnation == 0 ||
			relation.LocatorCount == 0 || relation.LocatorCount > 8 ||
			!validReplicatedGlobalIndexPlacement(
				relation.KeyEncoding, relation.KeyArity, relation.TupleVersion,
				relation.MapperVersion, relation.BucketBits,
			) {
			return ReplicatedShardStoreIdentity{}, fmt.Errorf(
				"%w: invalid global relation slot %d", ErrReplicatedShardStoreProfile, i+2,
			)
		}
		duplicate := relation.Table == userTable
		for prior := 0; !duplicate && prior < i; prior++ {
			duplicate = relation.Table == ownedGlobals[prior].Table
		}
		if duplicate {
			return ReplicatedShardStoreIdentity{}, fmt.Errorf(
				"%w: duplicate relation table", ErrReplicatedShardStoreProfile,
			)
		}
		relation.Table = strings.Clone(relation.Table)
		ownedGlobals[i] = relation
	}
	sidecars := canonicalReplicatedShardStoreSidecars()
	binding = ownedReplicatedShardStoreBinding(binding)
	userTable = strings.Clone(userTable)
	if d == nil || d.connector == nil {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}

	d.connector.mu.Lock()
	defer d.connector.mu.Unlock()
	if d.connector.closed || d.connector.db == nil {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	if d.connector.refs != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: %d live SQL session(s)", ErrReplicatedShardStoreBusy, d.connector.refs,
		)
	}
	core := d.connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	if current := core.catalog.ReplicatedShardStore; current != nil {
		if current.Binding != binding || current.UserTable != userTable ||
			current.Sidecars != sidecars ||
			(expected != nil && !current.Equal(*expected)) ||
			!replicatedBundleProvisioningMatches(*current, ownedGlobals) {
			return ReplicatedShardStoreIdentity{}, fmt.Errorf(
				"%w: catalog is already bound", ErrReplicatedShardStoreIdentityMismatch,
			)
		}
		if err := core.settleCatalogLocked(); err != nil {
			return ownedReplicatedShardStoreIdentity(*current), fmt.Errorf(
				"vibedb: settle replicated shard bundle binding: %w", err,
			)
		}
		if err := core.txnLog.EnsureMinted(); err != nil {
			return ownedReplicatedShardStoreIdentity(*current), fmt.Errorf(
				"vibedb: qualify replicated transaction marker: %w", err,
			)
		}
		return ownedReplicatedShardStoreIdentity(*current), nil
	}
	if err := core.settleCatalogLocked(); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"vibedb: settle SQL catalog before replicated bundle bind: %w", err,
		)
	}
	if core.servingClaim != nil || core.catalog.ShardStoreFence != nil || len(core.retired) != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: local serving, a durable serving fence, or table retirement is present",
			ErrReplicatedShardStoreBusy,
		)
	}
	if core.catalog.ShardStore == nil {
		return ReplicatedShardStoreIdentity{}, &ShardStoreError{
			Op: "bind replicated bundle", Path: core.path, Err: ErrShardStoreUnbound,
		}
	}
	local := *core.catalog.ShardStore
	if string(local.Distribution) != binding.Distribution ||
		string(local.Shard) != binding.Shard ||
		uint64(local.AllocationGeneration) != binding.AllocationGeneration {
		return ReplicatedShardStoreIdentity{}, &ShardStoreError{
			Op: "bind replicated bundle", Path: core.path,
			Expected: ShardStoreBinding{
				Distribution: distribution.DistributionName(binding.Distribution),
				Shard:        distribution.ShardID(binding.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(
					binding.AllocationGeneration,
				),
			},
			Actual: local, Err: ErrReplicatedShardStoreIdentityMismatch,
		}
	}
	if len(core.catalog.Tables) != len(ownedGlobals)+1 || len(core.catalog.Views) != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: relation manifest must name the complete table catalog",
			ErrReplicatedShardStoreProfile,
		)
	}
	type pendingRelation struct {
		name      string
		original  *table
		candidate *table
		global    *ReplicatedGlobalIndexRelation
	}
	pending := make([]pendingRelation, 0, len(ownedGlobals)+1)
	appendInput := func(name string, global *ReplicatedGlobalIndexRelation) error {
		t := core.tables[name]
		if t == nil || core.catalog.Tables[name] == nil {
			return fmt.Errorf("%w: missing relation table %q", ErrReplicatedShardStoreProfile, name)
		}
		if err := validateReplicatedTableCatalogProfile(name, t); err != nil {
			return err
		}
		if global != nil && (len(t.meta.Indexes) != 0 || t.meta.Schema != nil) {
			return fmt.Errorf(
				"%w: global relation %q must be locally unindexed",
				ErrReplicatedShardStoreProfile, name,
			)
		}
		if t.collection != nil || t.file != nil || t.meta.Materialized {
			return fmt.Errorf(
				"%w: relation table %q must be unmaterialized",
				ErrReplicatedShardStoreProfile, name,
			)
		}
		pending = append(pending, pendingRelation{name: name, original: t, global: global})
		return nil
	}
	if err := appendInput(userTable, nil); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	for i := range ownedGlobals {
		if err := appendInput(ownedGlobals[i].Table, &ownedGlobals[i]); err != nil {
			return ReplicatedShardStoreIdentity{}, err
		}
	}
	if expected != nil {
		if err := core.validateReservedReplicatedBundleLocked(*expected, sidecars, local.LogID); err != nil {
			return ReplicatedShardStoreIdentity{}, err
		}
	}
	if err := core.checkRetirementCapacityLocked(len(pending)); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if core.txnLog == nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: transaction log is unavailable", ErrReplicatedShardStoreProfile,
		)
	}
	previousTxnOptions := core.txnLog.Options()
	sealedTxnOptions := durable.TxnLogOptions{
		Capacity: sidecars.TransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
	}
	if err := core.txnLog.ReconfigureUnminted(sealedTxnOptions); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: transaction marker must be absent before bind: %w",
			ErrReplicatedShardStoreProfile, err,
		)
	}
	rollback := func(cause error) error {
		errs := []error{cause}
		for i := len(pending) - 1; i >= 0; i-- {
			candidate := pending[i].candidate
			if candidate == nil || candidate.collection == nil {
				continue
			}
			if detachErr := core.txnLog.DetachTable(candidate.collection); detachErr != nil {
				core.retired = append(core.retired, retiredTable{
					name:    pending[i].name + " (unpublished replicated bundle bind)",
					path:    core.tablePathForMeta(candidate.meta),
					journal: durable.RecoveryJournalPath(core.tablePathForMeta(candidate.meta)),
					file:    candidate.file, collection: candidate.collection,
				})
				candidate.file = nil
				candidate.collection = nil
				errs = append(errs, detachErr)
				continue
			}
			errs = append(errs, core.discardTableStorageLocked(pending[i].name, candidate))
		}
		errs = append(errs, core.txnLog.ReconfigureUnminted(previousTxnOptions))
		return errors.Join(errs...)
	}
	for i := range pending {
		var storage string
		if expected != nil {
			storage = expected.Relations[i].Storage
		} else {
			var err error
			storage, err = core.newStorageIdentityLocked()
			if err != nil {
				return ReplicatedShardStoreIdentity{}, rollback(err)
			}
		}
		meta := cloneTableMeta(pending[i].original.meta)
		if err := bindReplicatedTriggers(meta); err != nil {
			return ReplicatedShardStoreIdentity{}, rollback(err)
		}
		meta.Storage = storage
		meta.Materialized = false
		meta.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
		candidate := &table{
			meta: meta, schema: pending[i].original.schema, primary: pending[i].original.primary,
			primaries: pending[i].original.primaries,
		}
		pending[i].candidate = candidate
		if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
			return ReplicatedShardStoreIdentity{}, rollback(fmt.Errorf(
				"%w: relation %q sealed options: %v",
				ErrReplicatedShardStoreProfile, pending[i].name, err,
			))
		}
		if err := core.buildReplacementStorageLocked(
			context.Background(), pending[i].name, pending[i].original, candidate, false,
		); err != nil {
			return ReplicatedShardStoreIdentity{}, rollback(err)
		}
		if err := core.txnLog.AdoptTable(candidate.collection); err != nil {
			cleanupErr := core.discardTableStorageLocked(pending[i].name, candidate)
			candidate.collection = nil
			candidate.file = nil
			return ReplicatedShardStoreIdentity{}, rollback(errors.Join(err, cleanupErr))
		}
	}
	identity, err := replicatedIdentityForTable(
		binding, local.LogID, userTable, pending[0].candidate, sidecars, true,
	)
	if err != nil {
		return ReplicatedShardStoreIdentity{}, rollback(err)
	}
	identity.RelationCount = uint16(len(pending))
	identity.RelationSchemaGeneration = binding.Authority.SchemaGeneration
	identity.Relations = make([]ReplicatedShardRelationIdentity, len(pending))
	for i := range pending {
		candidate := pending[i].candidate
		relation := ReplicatedShardRelationIdentity{
			Relation: uint16(i + 1), Table: strings.Clone(pending[i].name),
			Storage: strings.Clone(candidate.meta.Storage),
			Limits: ReplicatedShardStoreLimits{
				MaxKeyBytes:       candidate.collection.MaxKeyBytes(),
				MaxDocumentBytes:  candidate.collection.MaxDocumentBytes(),
				MaxBatchDocuments: candidate.collection.MaxBatchDocuments(),
				MaxBatchBytes:     candidate.collection.MaxBatchBytes(),
			},
		}
		if pending[i].global == nil {
			relation.Kind = ReplicatedShardRelationJSON
			relation.LocalIndexDigest = replicatedLocalIndexDigest(candidate.meta.Indexes)
			relation.SchemaDigest = replicatedTableDigest(candidate.meta)
			relation.Columnar = candidate.meta.Columnar
		} else {
			relation.Kind = ReplicatedShardRelationGlobalIndex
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
	identity.RelationManifestDigest = replicatedRelationManifestDigest(identity)
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return ReplicatedShardStoreIdentity{}, rollback(err)
	}
	if expected != nil && !expected.Equal(identity) {
		return ReplicatedShardStoreIdentity{}, rollback(ErrReplicatedShardStoreIdentityMismatch)
	}
	members := make([]durable.NamedTable, len(pending))
	for i := range pending {
		members[i] = durable.NamedTable{
			Name: pending[i].name, Table: pending[i].candidate.collection,
		}
	}
	if err := core.txnLog.ValidateTables(members); err != nil {
		return ReplicatedShardStoreIdentity{}, rollback(fmt.Errorf(
			"%w: transaction-log bundle membership: %v",
			ErrReplicatedShardStoreProfile, err,
		))
	}
	previousPending := core.catalogWritePending
	for i := range pending {
		core.catalog.Tables[pending[i].name] = pending[i].candidate.meta
		core.tables[pending[i].name] = pending[i].candidate
	}
	stored := ownedReplicatedShardStoreIdentity(identity)
	core.catalog.ReplicatedShardStore = &stored
	core.catalogWritePending = true
	core.advanceLayoutEpochLocked()
	var published bool
	if persist != nil {
		published, err = persist(core)
	} else {
		published, err = core.persistCatalogLocked()
	}
	if err == nil && !published {
		err = errors.New("catalog persistence returned without publication")
	}
	if err != nil {
		if !published && !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			for i := range pending {
				core.catalog.Tables[pending[i].name] = pending[i].original.meta
				core.tables[pending[i].name] = pending[i].original
			}
			core.catalog.ReplicatedShardStore = nil
			core.catalogWritePending = previousPending
			core.advanceLayoutEpochLocked()
			return ReplicatedShardStoreIdentity{}, rollback(fmt.Errorf(
				"vibedb: publish replicated shard bundle binding: %w", err,
			))
		}
		if !published {
			core.catalogWritePending = true
		}
		return ownedReplicatedShardStoreIdentity(identity), fmt.Errorf(
			"vibedb: publish replicated shard bundle binding: %w", err,
		)
	}
	if err := core.txnLog.EnsureMinted(); err != nil {
		return ownedReplicatedShardStoreIdentity(identity), fmt.Errorf(
			"vibedb: qualify replicated transaction marker: %w", err,
		)
	}
	return ownedReplicatedShardStoreIdentity(identity), nil
}

// validateReservedReplicatedBundleLocked checks the schema-dependent identity
// fields and every reserved namespace before materializing the first relation.
// The public entry point already validates the manifest and global specs.
func (d *database) validateReservedReplicatedBundleLocked(
	expected ReplicatedShardStoreIdentity,
	sidecars ReplicatedShardStoreSidecarProfile,
	logID [16]byte,
) error {
	if expected.LogID != logID || expected.Sidecars != sidecars ||
		!slices.Equal(expected.UserPrimaryKeys, tableMetaPrimaryKeys(d.tables[expected.UserTable].meta)) {
		return ErrReplicatedShardStoreIdentityMismatch
	}
	for i, relation := range expected.Relations {
		t := d.tables[relation.Table]
		sealedOptions := durableOptions(t)
		sealedOptions.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
		sealedOptions.PortableSealedCapacity = true
		sealedOptions.MaxBatchDocuments = replicatedMaxDistinctMutations
		sealedOptions.MaxBatchBytes = replicatedMaxBatchBytes
		normalized, err := durable.NormalizeOptions(sealedOptions)
		if err != nil {
			return fmt.Errorf("%w: relation options: %v", ErrReplicatedShardStoreProfile, err)
		}
		limits := ReplicatedShardStoreLimits{
			MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
			MaxBatchDocuments: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
		}
		profile := t.meta
		for _, n := range profile.CheckNames {
			if strings.HasPrefix(n, ReplicatedTriggerPrefix) {
				profile = cloneTableMeta(profile)
				if err := bindReplicatedTriggers(profile); err != nil {
					return err
				}
				break
			}
		}
		if relation.Limits != limits || relation.SchemaDigest != replicatedTableDigest(profile) ||
			relation.Columnar != t.meta.Columnar ||
			i == 0 && relation.LocalIndexDigest != replicatedLocalIndexDigest(t.meta.Indexes) {
			return ErrReplicatedShardStoreIdentityMismatch
		}
		for prior := 0; prior < i; prior++ {
			if expected.Relations[prior].Storage == relation.Storage {
				return fmt.Errorf("%w: duplicate reserved relation storage", ErrReplicatedShardStoreIdentityMismatch)
			}
		}
		path := filepath.Join(d.dataDir, relation.Storage+".vjc")
		if d.storagePathInUseLocked(path) {
			return fmt.Errorf("%w: reserved relation storage is in use", ErrReplicatedShardStoreIdentityMismatch)
		}
		for _, candidate := range [...]string{path, durable.RecoveryJournalPath(path)} {
			if _, err := os.Lstat(candidate); err == nil || !os.IsNotExist(err) {
				return errors.Join(ErrReplicatedShardStoreIdentityMismatch, err)
			}
		}
	}
	return nil
}

func replicatedBundleProvisioningMatches(
	identity ReplicatedShardStoreIdentity,
	globalIndexes []ReplicatedGlobalIndexRelation,
) bool {
	if int(identity.RelationCount) != len(globalIndexes)+1 {
		return false
	}
	for i := range globalIndexes {
		got := identity.Relations[i+1]
		want := globalIndexes[i]
		if got.Relation != want.Relation ||
			got.Kind != ReplicatedShardRelationGlobalIndex || got.Table != want.Table ||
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

func (d *Database) bindReplicatedShardStore(
	binding ReplicatedShardStoreBinding,
	userTable string,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreExact(binding, userTable, "", persist)
}

func (d *Database) bindReplicatedShardStoreExact(
	binding ReplicatedShardStoreBinding,
	userTable string,
	reservedUserStorage string,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreBinding(binding); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if err := validateReplicatedBundleRelationName(userTable); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	sidecars := canonicalReplicatedShardStoreSidecars()
	binding = ownedReplicatedShardStoreBinding(binding)
	userTable = strings.Clone(userTable)
	if d == nil || d.connector == nil {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}

	// Keep connector.mu continuously through publication. Connect takes the same
	// lock, so either it establishes a live ref first (and bind returns Busy), or
	// it receives a connection whose immutable direct-write flag is fenced.
	d.connector.mu.Lock()
	defer d.connector.mu.Unlock()
	if d.connector.closed || d.connector.db == nil {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	if d.connector.refs != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: %d live SQL session(s)", ErrReplicatedShardStoreBusy, d.connector.refs,
		)
	}
	core := d.connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	if current := core.catalog.ReplicatedShardStore; current != nil {
		if current.Binding != binding || current.UserTable != userTable ||
			current.Sidecars != sidecars ||
			(reservedUserStorage != "" && current.UserStorage != reservedUserStorage) {
			return ReplicatedShardStoreIdentity{}, fmt.Errorf(
				"%w: catalog is already bound", ErrReplicatedShardStoreIdentityMismatch,
			)
		}
		if err := core.settleCatalogLocked(); err != nil {
			return ownedReplicatedShardStoreIdentity(*current), fmt.Errorf(
				"vibedb: settle replicated shard store binding: %w", err,
			)
		}
		if err := core.txnLog.EnsureMinted(); err != nil {
			return ownedReplicatedShardStoreIdentity(*current), fmt.Errorf(
				"vibedb: qualify replicated transaction marker: %w", err,
			)
		}
		return ownedReplicatedShardStoreIdentity(*current), nil
	}
	if err := core.settleCatalogLocked(); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"vibedb: settle SQL catalog before replicated bind: %w", err,
		)
	}
	if core.servingClaim != nil || core.catalog.ShardStoreFence != nil || len(core.retired) != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: local serving, a durable serving fence, or table retirement is present",
			ErrReplicatedShardStoreBusy,
		)
	}
	if core.catalog.ShardStore == nil {
		return ReplicatedShardStoreIdentity{}, &ShardStoreError{
			Op: "bind replicated", Path: core.path, Err: ErrShardStoreUnbound,
		}
	}
	local := *core.catalog.ShardStore
	if string(local.Distribution) != binding.Distribution ||
		string(local.Shard) != binding.Shard ||
		uint64(local.AllocationGeneration) != binding.AllocationGeneration {
		return ReplicatedShardStoreIdentity{}, &ShardStoreError{
			Op: "bind replicated", Path: core.path,
			Expected: ShardStoreBinding{
				Distribution: distribution.DistributionName(binding.Distribution),
				Shard:        distribution.ShardID(binding.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(
					binding.AllocationGeneration,
				),
			},
			Actual: local, Err: ErrReplicatedShardStoreIdentityMismatch,
		}
	}
	if len(core.catalog.Tables) != 1 || len(core.catalog.Views) != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: require exactly one table and no views", ErrReplicatedShardStoreProfile,
		)
	}
	t := core.tables[userTable]
	if t == nil || core.catalog.Tables[userTable] == nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: user table %q is not the sole catalog table",
			ErrReplicatedShardStoreProfile, userTable,
		)
	}
	if err := validateReplicatedTableCatalogProfile(userTable, t); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if t.collection != nil || t.file != nil || t.meta.Materialized {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: user table %q must be unmaterialized",
			ErrReplicatedShardStoreProfile, userTable,
		)
	}
	if err := core.checkRetirementCapacityLocked(1); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if core.txnLog == nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: transaction log is unavailable", ErrReplicatedShardStoreProfile,
		)
	}
	previousTxnOptions := core.txnLog.Options()
	sealedTxnOptions := durable.TxnLogOptions{
		Capacity: sidecars.TransactionMarkerBytes, SealedCapacity: true, PortableCapacity: true,
	}
	if err := core.txnLog.ReconfigureUnminted(sealedTxnOptions); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: transaction marker must be absent before bind: %w",
			ErrReplicatedShardStoreProfile, err,
		)
	}
	storage := reservedUserStorage
	if storage == "" {
		var err error
		storage, err = core.newStorageIdentityLocked()
		if err != nil {
			return ReplicatedShardStoreIdentity{}, errors.Join(
				err, core.txnLog.ReconfigureUnminted(previousTxnOptions),
			)
		}
	} else {
		path := filepath.Join(core.dataDir, storage+".vjc")
		journal := durable.RecoveryJournalPath(path)
		if core.storagePathInUseLocked(path) {
			return ReplicatedShardStoreIdentity{}, errors.Join(
				ErrReplicatedShardStoreProfile,
				core.txnLog.ReconfigureUnminted(previousTxnOptions),
			)
		}
		for _, candidate := range [...]string{path, journal} {
			if _, statErr := os.Lstat(candidate); statErr == nil || !os.IsNotExist(statErr) {
				return ReplicatedShardStoreIdentity{}, errors.Join(
					ErrReplicatedShardStoreProfile, statErr,
					core.txnLog.ReconfigureUnminted(previousTxnOptions),
				)
			}
		}
	}
	meta := cloneTableMeta(t.meta)
	meta.Storage = storage
	meta.Materialized = false
	meta.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
	candidate := &table{meta: meta, schema: t.schema, primary: t.primary, primaries: t.primaries}
	rollbackProfile := func(cause error) error {
		return errors.Join(cause, core.txnLog.ReconfigureUnminted(previousTxnOptions))
	}
	if err := bindReplicatedTriggers(meta); err != nil {
		return ReplicatedShardStoreIdentity{}, rollbackProfile(err)
	}
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return ReplicatedShardStoreIdentity{}, rollbackProfile(fmt.Errorf(
			"%w: sealed user storage options: %v",
			ErrReplicatedShardStoreProfile, err,
		))
	}
	if err := core.buildReplacementStorageLocked(
		context.Background(), userTable, t, candidate, false,
	); err != nil {
		return ReplicatedShardStoreIdentity{}, rollbackProfile(err)
	}
	if err := core.txnLog.AdoptTable(candidate.collection); err != nil {
		return ReplicatedShardStoreIdentity{}, rollbackProfile(errors.Join(
			err, core.discardTableStorageLocked(userTable, candidate),
		))
	}
	rollbackCandidate := func(cause error) error {
		detachErr := core.txnLog.DetachTable(candidate.collection)
		if detachErr != nil {
			core.retired = append(core.retired, retiredTable{
				name: userTable + " (unpublished replicated bind)",
				path: core.tablePathForMeta(candidate.meta),
				journal: durable.RecoveryJournalPath(
					core.tablePathForMeta(candidate.meta),
				),
				file: candidate.file, collection: candidate.collection,
			})
			candidate.file = nil
			candidate.collection = nil
			return rollbackProfile(errors.Join(cause, detachErr))
		}
		return rollbackProfile(errors.Join(
			cause, core.discardTableStorageLocked(userTable, candidate),
		))
	}
	identity, err := replicatedIdentityForTable(
		binding, local.LogID, userTable, candidate, sidecars, true,
	)
	if err != nil {
		return ReplicatedShardStoreIdentity{}, rollbackCandidate(err)
	}
	if err := core.txnLog.ValidateTables([]durable.NamedTable{{
		Name: userTable, Table: candidate.collection,
	}}); err != nil {
		return ReplicatedShardStoreIdentity{}, rollbackCandidate(
			fmt.Errorf(
				"%w: transaction-log membership: %v",
				ErrReplicatedShardStoreProfile, err,
			),
		)
	}

	previousPending := core.catalogWritePending
	oldMeta := core.catalog.Tables[userTable]
	stored := ownedReplicatedShardStoreIdentity(identity)
	core.catalog.Tables[userTable] = meta
	core.tables[userTable] = candidate
	core.catalog.ReplicatedShardStore = &stored
	core.catalogWritePending = true
	core.advanceLayoutEpochLocked()
	var published bool
	if persist != nil {
		published, err = persist(core)
	} else {
		published, err = core.persistCatalogLocked()
	}
	if err == nil && !published {
		err = errors.New("catalog persistence returned without publication")
	}
	if err != nil {
		if !published && !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			core.catalog.Tables[userTable] = oldMeta
			core.tables[userTable] = t
			core.catalog.ReplicatedShardStore = nil
			core.catalogWritePending = previousPending
			core.advanceLayoutEpochLocked()
			detachErr := core.txnLog.DetachTable(candidate.collection)
			if detachErr != nil {
				core.retired = append(core.retired, retiredTable{
					name: userTable + " (unpublished replicated bind)",
					path: core.tablePathForMeta(candidate.meta),
					journal: durable.RecoveryJournalPath(
						core.tablePathForMeta(candidate.meta),
					),
					file: candidate.file, collection: candidate.collection,
				})
				candidate.file = nil
				candidate.collection = nil
				restoreErr := core.txnLog.ReconfigureUnminted(previousTxnOptions)
				return ReplicatedShardStoreIdentity{}, errors.Join(
					fmt.Errorf("vibedb: publish replicated shard store binding: %w", err),
					detachErr, restoreErr,
				)
			}
			cleanupErr := core.discardTableStorageLocked(userTable, candidate)
			restoreErr := core.txnLog.ReconfigureUnminted(previousTxnOptions)
			return ReplicatedShardStoreIdentity{}, errors.Join(
				fmt.Errorf("vibedb: publish replicated shard store binding: %w", err),
				cleanupErr, restoreErr,
			)
		} else if !published {
			core.catalogWritePending = true
		}
		publicationErr := fmt.Errorf(
			"vibedb: publish replicated shard store binding: %w", err,
		)
		if published || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			return ownedReplicatedShardStoreIdentity(identity), publicationErr
		}
		return ReplicatedShardStoreIdentity{}, publicationErr
	}
	if err := core.txnLog.EnsureMinted(); err != nil {
		return ownedReplicatedShardStoreIdentity(identity), fmt.Errorf(
			"vibedb: qualify replicated transaction marker: %w", err,
		)
	}
	return ownedReplicatedShardStoreIdentity(identity), nil
}

func validateReplicatedTableCatalogProfile(name string, t *table) error {
	if t == nil || t.meta == nil || !replicatedTableSchemaMatches(t) ||
		t.meta.Storage == "" {
		return fmt.Errorf(
			"%w: table %q catalog metadata must match its schema and have an explicit storage identity",
			ErrReplicatedShardStoreProfile, name,
		)
	}
	if err := validateReplicatedTriggers(t.meta); err != nil {
		return err
	}
	if err := validateReplicatedPrimaryKeyPointers(tableMetaPrimaryKeys(t.meta)); err != nil {
		return fmt.Errorf(
			"%w: table %q has an invalid primary key", ErrReplicatedShardStoreProfile, name,
		)
	}
	normalized, err := durable.NormalizeOptions(durableOptions(t))
	if err != nil {
		return fmt.Errorf("%w: table %q options: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	limits := ReplicatedShardStoreLimits{
		MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
		MaxBatchDocuments: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
	}
	if err := validateReplicatedShardStoreLimits(limits); err != nil {
		return fmt.Errorf("%w: table %q limits: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	return nil
}

// OpenReplicatedShardStore opens only the complete retained identity. The
// comparison, including SQL LogID and explicit table profile, occurs before
// namespace or transaction recovery.
func OpenReplicatedShardStore(
	path string,
	expected ReplicatedShardStoreIdentity,
) (*Database, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreUnbound, absolute)
		}
		return nil, err
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode:               shardStoreOpenReplicatedExisting,
		expectedReplicated: expected,
	})
	if err != nil {
		return nil, err
	}
	return &Database{connector: &dbConnector{db: core}}, nil
}

// OpenReplicatedShardStoreForSettlement recovers the narrow crash window in
// which the catalog rename published but BindReplicatedShardStore's full return
// value never reached its caller. Callers must have retained the preexisting
// SQL LogID before bind, as well as the intended WAL binding and user table.
// All three are compared before namespace or transaction recovery; a binding-
// only recovery is intentionally unavailable. On success the returned full
// identity becomes the exact input to future OpenReplicatedShardStore calls.
func OpenReplicatedShardStoreForSettlement(
	path string,
	expected ReplicatedShardStoreBinding,
	expectedLogID [16]byte,
	userTable string,
) (*Database, ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreBinding(expected); err != nil {
		return nil, ReplicatedShardStoreIdentity{}, err
	}
	if expectedLogID == ([16]byte{}) {
		return nil, ReplicatedShardStoreIdentity{}, errors.New(
			"vibedb: replicated settlement requires the retained SQL log id",
		)
	}
	if err := validateReplicatedUserTableName(userTable); err != nil {
		return nil, ReplicatedShardStoreIdentity{}, err
	}
	sidecars := canonicalReplicatedShardStoreSidecars()
	expected = ownedReplicatedShardStoreBinding(expected)
	userTable = strings.Clone(userTable)
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return nil, ReplicatedShardStoreIdentity{}, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, ReplicatedShardStoreIdentity{}, fmt.Errorf(
				"%w: %s", ErrReplicatedShardStoreUnbound, absolute,
			)
		}
		return nil, ReplicatedShardStoreIdentity{}, err
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode: shardStoreOpenReplicatedSettlement,
		expectedReplicated: ReplicatedShardStoreIdentity{
			Binding: expected, Sidecars: sidecars,
		},
		expectedReplicatedLogID:     expectedLogID,
		expectedReplicatedUserTable: userTable,
	})
	if err != nil {
		return nil, ReplicatedShardStoreIdentity{}, err
	}
	identity := ownedReplicatedShardStoreIdentity(*core.catalog.ReplicatedShardStore)
	return &Database{connector: &dbConnector{db: core}}, identity, nil
}

// ReplicatedShardStoreIdentity returns the complete immutable binding and
// explicit table profile. Ordinary/local shard catalogs are unbound.
func (d *Database) ReplicatedShardStoreIdentity() (ReplicatedShardStoreIdentity, error) {
	if d == nil || d.connector == nil {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	d.connector.mu.Lock()
	if d.connector.closed || d.connector.db == nil {
		d.connector.mu.Unlock()
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	core := d.connector.db
	d.connector.mu.Unlock()
	core.mu.RLock()
	defer core.mu.RUnlock()
	if core.closed {
		return ReplicatedShardStoreIdentity{}, ErrDatabaseClosed
	}
	if core.catalog.ReplicatedShardStore == nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: %s", ErrReplicatedShardStoreUnbound, core.path,
		)
	}
	return ownedReplicatedShardStoreIdentity(*core.catalog.ReplicatedShardStore), nil
}

// RequireReplicatedShardStore compares the entire retained identity, including
// SQL LogID and the explicit user table profile.
func (d *Database) RequireReplicatedShardStore(
	expected ReplicatedShardStoreIdentity,
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	actual, err := d.ReplicatedShardStoreIdentity()
	if err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if !actual.Equal(expected) {
		return ReplicatedShardStoreIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	return actual, nil
}

func replicatedIdentityForTable(
	binding ReplicatedShardStoreBinding,
	logID [16]byte,
	name string,
	t *table,
	sidecars ReplicatedShardStoreSidecarProfile,
	requireEmpty bool,
) (ReplicatedShardStoreIdentity, error) {
	if t == nil || t.meta == nil || t.collection == nil ||
		!replicatedTableSchemaMatches(t) || t.collection.HasSchema() != (t.schema != nil) ||
		!replicatedCollectionIndexFamiliesMatch(t) ||
		!t.collection.HasSynchronousDurability() || !t.collection.SupportsUpdate() ||
		t.collection.SealedRecoveryJournalBytes() != sidecars.UserRecoveryJournalBytes ||
		!t.meta.Materialized || t.meta.Storage == "" {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: table %q must be materialized, schema-matched, synchronously indexed, and exactly sealed",
			ErrReplicatedShardStoreProfile, name,
		)
	}
	if requireEmpty && t.collection.Len() != 0 {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: table %q must be empty at bind", ErrReplicatedShardStoreProfile, name,
		)
	}
	limits := ReplicatedShardStoreLimits{
		MaxKeyBytes:       t.collection.MaxKeyBytes(),
		MaxDocumentBytes:  t.collection.MaxDocumentBytes(),
		MaxBatchDocuments: t.collection.MaxBatchDocuments(),
		MaxBatchBytes:     t.collection.MaxBatchBytes(),
	}
	identity := ReplicatedShardStoreIdentity{
		Format:                   ReplicatedShardStoreFormat,
		Binding:                  binding,
		LogID:                    logID,
		UserTable:                strings.Clone(name),
		UserStorage:              strings.Clone(t.meta.Storage),
		UserPrimaryKeys:          cloneStringSlice(tableMetaPrimaryKeys(t.meta)),
		UserLimits:               limits,
		Sidecars:                 sidecars,
		RelationCount:            1,
		RelationSchemaGeneration: binding.Authority.SchemaGeneration,
		Relations:                make([]ReplicatedShardRelationIdentity, 1),
	}
	identity.Relations[0] = ReplicatedShardRelationIdentity{
		Relation: 1, Kind: ReplicatedShardRelationJSON,
		Table: identity.UserTable, Storage: identity.UserStorage, Limits: identity.UserLimits,
		LocalIndexDigest: replicatedLocalIndexDigest(t.meta.Indexes),
		SchemaDigest:     replicatedTableDigest(t.meta),
		Columnar:         t.meta.Columnar,
	}
	identity.RelationManifestDigest = replicatedRelationManifestDigest(identity)
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: %v", ErrReplicatedShardStoreProfile, err,
		)
	}
	return identity, nil
}

func validateReplicatedCatalog(catalog catalogFile) error {
	r := catalog.ReplicatedShardStore
	if r == nil {
		if catalog.ReplicatedApply != nil || catalog.ReplicatedChildApply != nil {
			return fmt.Errorf("%w: replicated apply requires a replicated shard binding", ErrReplicatedApplyMismatch)
		}
		return nil
	}
	if err := validateReplicatedShardStoreIdentity(*r); err != nil {
		return err
	}
	if catalog.ReplicatedApply != nil && catalog.ReplicatedChildApply != nil {
		return ErrReplicatedApplyMismatch
	}
	if err := validateReplicatedApplyMeta(catalog.ReplicatedChildApply, r); err != nil {
		return err
	}
	if catalog.ShardStore == nil {
		return fmt.Errorf("%w: local shard identity is missing", ErrReplicatedShardStoreProfile)
	}
	if catalog.ShardStoreFence != nil {
		return fmt.Errorf("%w: local serving fence is present", ErrReplicatedShardStoreProfile)
	}
	local := catalog.ShardStore
	if r.LogID != local.LogID || r.Binding.Distribution != string(local.Distribution) ||
		r.Binding.Shard != string(local.Shard) ||
		r.Binding.AllocationGeneration != uint64(local.AllocationGeneration) {
		return ErrReplicatedShardStoreIdentityMismatch
	}
	wantTables := int(r.RelationCount)
	if len(catalog.Tables) != wantTables || len(catalog.Views) != 0 {
		return fmt.Errorf(
			"%w: relation manifest must name the complete table catalog",
			ErrReplicatedShardStoreProfile,
		)
	}
	validateRelation := func(relation ReplicatedShardRelationIdentity) error {
		meta := catalog.Tables[relation.Table]
		if meta == nil || !meta.Materialized || validateReplicatedTriggers(meta) != nil ||
			replicatedTableDigest(meta) != relation.SchemaDigest ||
			meta.Storage == "" || meta.Storage != relation.Storage ||
			meta.SealedRecoveryJournalBytes != r.Sidecars.UserRecoveryJournalBytes ||
			relation.Kind == ReplicatedShardRelationGlobalIndex && len(meta.Indexes) != 0 {
			return fmt.Errorf(
				"%w: durable relation %q metadata differs",
				ErrReplicatedShardStoreProfile, relation.Table,
			)
		}
		if relation.Kind == ReplicatedShardRelationJSON &&
			(!slices.Equal(tableMetaPrimaryKeys(meta), r.UserPrimaryKeys) ||
				replicatedLocalIndexDigest(meta.Indexes) != relation.LocalIndexDigest) {
			return fmt.Errorf("%w: durable base relation metadata differs", ErrReplicatedShardStoreProfile)
		}
		normalized, err := durable.NormalizeOptions(durableOptions(&table{meta: meta}))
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
	if err := validateReplicatedApplyMeta(catalog.ReplicatedApply, r); err != nil {
		return err
	}
	return nil
}

func validateOpenedReplicatedCatalog(d *database) error {
	if d == nil || d.catalog.ReplicatedShardStore == nil {
		return ErrReplicatedShardStoreUnbound
	}
	r := *d.catalog.ReplicatedShardStore
	t := d.tables[r.UserTable]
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
		table := d.tables[relation.Table]
		if !openedReplicatedRelationMatches(table, relation, r.Sidecars) {
			return fmt.Errorf(
				"%w: opened relation %q differs",
				ErrReplicatedShardStoreProfile, relation.Table,
			)
		}
		members = append(members, durable.NamedTable{
			Name: relation.Table, Table: table.collection,
		})
	}
	if d.catalog.ReplicatedApply != nil {
		if err := validateReplicatedApplyTable(
			d.replicatedApplyTable, d.catalog.ReplicatedApply.SystemLimits,
			d.catalog.ReplicatedApply.Sidecars,
		); err != nil {
			return err
		}
		members = append(members, durable.NamedTable{
			Name:  replicatedstate.SystemTableName,
			Table: d.replicatedApplyTable,
		})
		if capture := d.replicatedCaptureTable; capture != nil {
			limits := d.catalog.ReplicatedApply.CaptureLimits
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

func openedReplicatedRelationMatches(
	t *table,
	relation ReplicatedShardRelationIdentity,
	sidecars ReplicatedShardStoreSidecarProfile,
) bool {
	if t == nil || t.meta == nil || t.collection == nil || !replicatedTableSchemaMatches(t) ||
		t.collection.HasSchema() != (t.schema != nil) ||
		replicatedTableDigest(t.meta) != relation.SchemaDigest ||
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
		return replicatedCollectionIndexFamiliesMatch(t) &&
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

var replicatedRelationManifestDomain = []byte(
	"vibedb/sql/replicated-relation-manifest\x00",
)

var replicatedLocalIndexManifestDomain = []byte(
	"vibedb/sql/replicated-local-index-manifest\x00",
)

var replicatedLocalIndexUniquenessDomain = []byte(
	"vibedb/sql/replicated-local-index-uniqueness/v1\x00",
)

var replicatedLocalIndexMethodDomain = []byte(
	"vibedb/sql/replicated-local-index-method/v1\x00",
)

func validateReplicatedRelationManifest(identity ReplicatedShardStoreIdentity) error {
	count := int(identity.RelationCount)
	if count < 1 || count > replication.MaxRelationsPerBundle ||
		len(identity.Relations) != count ||
		identity.RelationSchemaGeneration != identity.Binding.Authority.SchemaGeneration ||
		identity.RelationManifestDigest == ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: invalid relation manifest header", ErrReplicatedShardStoreProfile)
	}
	for ordinal := 0; ordinal < count; ordinal++ {
		relation := identity.Relations[ordinal]
		if relation.Relation != uint16(ordinal+1) ||
			validateReplicatedBundleRelationName(relation.Table) != nil ||
			relation.Storage == "" || validateStorageIdentity(relation.Storage) != nil ||
			validateReplicatedShardStoreLimits(relation.Limits) != nil {
			return fmt.Errorf("%w: invalid relation slot %d", ErrReplicatedShardStoreProfile, ordinal+1)
		}
		for prior := 0; prior < ordinal; prior++ {
			if relation.Table == identity.Relations[prior].Table {
				return fmt.Errorf("%w: duplicate relation table", ErrReplicatedShardStoreProfile)
			}
		}
		switch relation.Kind {
		case ReplicatedShardRelationJSON:
			if ordinal != 0 || relation.Table != identity.UserTable ||
				relation.Storage != identity.UserStorage || relation.Limits != identity.UserLimits ||
				relation.IndexID != 0 || relation.Incarnation != 0 ||
				relation.LocatorCount != 0 || relation.Unique || relation.KeyEncoding != 0 ||
				relation.KeyArity != 0 || relation.TupleVersion != 0 ||
				relation.MapperVersion != 0 || relation.BucketBits != 0 {
				return fmt.Errorf("%w: invalid base relation", ErrReplicatedShardStoreProfile)
			}
		case ReplicatedShardRelationGlobalIndex:
			if ordinal == 0 || relation.LocalIndexDigest != ([sha256.Size]byte{}) ||
				relation.SchemaDigest != ([sha256.Size]byte{}) ||
				relation.IndexID == 0 || relation.Incarnation == 0 ||
				relation.LocatorCount == 0 || relation.LocatorCount > 8 ||
				!validReplicatedGlobalIndexPlacement(
					relation.KeyEncoding, relation.KeyArity, relation.TupleVersion,
					relation.MapperVersion, relation.BucketBits,
				) {
				return fmt.Errorf("%w: invalid global-index relation", ErrReplicatedShardStoreProfile)
			}
		default:
			return fmt.Errorf("%w: unknown relation kind", ErrReplicatedShardStoreProfile)
		}
	}
	if replicatedRelationManifestDigest(identity) != identity.RelationManifestDigest {
		return fmt.Errorf("%w: relation manifest digest", ErrReplicatedShardStoreProfile)
	}
	return nil
}

func replicatedRelationManifestDigest(identity ReplicatedShardStoreIdentity) [sha256.Size]byte {
	return relationDescriptorDigest(replicatedRelationManifestDomain, identity, true)
}

// A descriptor digest is computed repeatedly for every bootstrap replica.
// Keep hashing streaming and bounded even with large multi-index catalogs.
// No identity or variable-length field survives the call.
type relationDigestScratch struct {
	hash.Hash
	fields [56]byte
}

var relationDigestPool = sync.Pool{New: func() any {
	return &relationDigestScratch{Hash: sha256.New()}
}}

// writeName hashes the length-prefixed name in bounded pieces.
func (h *relationDigestScratch) writeName(name string) {
	fixed := &h.fields
	binary.LittleEndian.PutUint64(fixed[:8], uint64(len(name)))
	_, _ = h.Write(fixed[:8])
	h.writeText(name)
}

func (h *relationDigestScratch) writeText(name string) {
	fixed := &h.fields
	for len(name) > 0 {
		n := copy(fixed[:], name)
		_, _ = h.Write(fixed[:n])
		name = name[n:]
	}
}

func (h *relationDigestScratch) finish() [sha256.Size]byte {
	var result [sha256.Size]byte
	copy(result[:], h.Sum(h.fields[:0]))
	h.Reset()
	relationDigestPool.Put(h)
	return result
}

// relationDescriptorDigest preserves the frozen field order shared by the
// local exact manifest and the portable replicated apply manifest. Physical
// image names are present only for the local identity.
func relationDescriptorDigest(domain []byte, identity ReplicatedShardStoreIdentity, includeStorage bool) [sha256.Size]byte {
	h := relationDigestPool.Get().(*relationDigestScratch)
	_, _ = h.Write(domain)
	fixed := &h.fields
	binary.LittleEndian.PutUint64(fixed[0:8], identity.RelationSchemaGeneration)
	binary.LittleEndian.PutUint64(fixed[8:16], uint64(identity.RelationCount))
	_, _ = h.Write(fixed[:16])
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		relation := &identity.Relations[ordinal]
		binary.LittleEndian.PutUint16(fixed[0:2], relation.Relation)
		fixed[2] = byte(relation.Kind)
		fixed[3] = relation.LocatorCount
		if relation.Unique {
			fixed[4] = 1
		} else {
			fixed[4] = 0
		}
		fixed[5] = byte(relation.KeyEncoding)
		fixed[6] = relation.KeyArity
		fixed[7] = relation.BucketBits
		binary.LittleEndian.PutUint64(fixed[8:16], relation.IndexID)
		binary.LittleEndian.PutUint64(fixed[16:24], relation.Incarnation)
		binary.LittleEndian.PutUint64(fixed[24:32], uint64(relation.Limits.MaxKeyBytes))
		binary.LittleEndian.PutUint64(fixed[32:40], uint64(relation.Limits.MaxDocumentBytes))
		binary.LittleEndian.PutUint32(fixed[40:44], uint32(relation.Limits.MaxBatchDocuments))
		binary.LittleEndian.PutUint32(fixed[44:48], uint32(relation.Limits.MaxBatchBytes))
		binary.LittleEndian.PutUint32(fixed[48:52], uint32(relation.TupleVersion))
		binary.LittleEndian.PutUint32(fixed[52:56], uint32(relation.MapperVersion))
		_, _ = h.Write(fixed[:])
		h.writeName(relation.Table)
		if includeStorage {
			h.writeName(relation.Storage)
		}
		_, _ = h.Write(relation.LocalIndexDigest[:])
	}
	// Append an explicitly tagged extension only for typed relations. Existing
	// schema-free identities retain their exact historical digest bytes.
	for ordinal := range identity.Relations {
		relation := &identity.Relations[ordinal]
		if relation.SchemaDigest != ([sha256.Size]byte{}) {
			n := copy(fixed[:], "vibedb/sql/declared-schema/v1\x00")
			_, _ = h.Write(fixed[:n])
			binary.LittleEndian.PutUint16(fixed[:2], relation.Relation)
			_, _ = h.Write(fixed[:2])
			_, _ = h.Write(relation.SchemaDigest[:])
		}
		if relation.Columnar {
			n := copy(fixed[:], "vibedb/sql/columnar-storage/v1\x00")
			_, _ = h.Write(fixed[:n])
			binary.LittleEndian.PutUint16(fixed[:2], relation.Relation)
			_, _ = h.Write(fixed[:2])
		}
	}
	return h.finish()
}

// Cold identity validation only: never called from a query or mutation loop.
// replicatedCollectionIndexFamiliesMatch reports whether the durable table
// declares an exact index exactly when the SQL catalog declares one, and a
// full-text (tin) index exactly when the SQL catalog declares one. The two
// families live in separate durable catalogs; comparing only the exact
// family made a tin-only table look like an index-less one.
func replicatedCollectionIndexFamiliesMatch(t *table) bool {
	exact, tin := false, false
	for i := range t.meta.Indexes {
		if t.meta.Indexes[i].Method == indexMethodTin {
			tin = true
		} else {
			exact = true
		}
	}
	return t.collection.HasIndexes() == exact && t.collection.HasTinIndexes() == tin
}

func replicatedTableSchemaMatches(t *table) bool {
	return (t.schema == nil) == (t.meta.Schema == nil) &&
		replicatedSchemaDigest(schemaMetaFrom(t.schema)) == replicatedSchemaDigest(t.meta.Schema)
}

func replicatedSchemaDigest(meta *schemaMeta) [sha256.Size]byte {
	if meta == nil {
		return [sha256.Size]byte{}
	}
	fields := meta.Fields
	byPath := func(a, b schemaFieldMeta) int { return strings.Compare(a.Path, b.Path) }
	if !slices.IsSortedFunc(fields, byPath) {
		fields = slices.Clone(fields)
		slices.SortFunc(fields, byPath)
	}
	h := relationDigestPool.Get().(*relationDigestScratch)
	fixed := h.fields[:8]
	n := copy(h.fields[:], "vibedb/sql/declared-schema-definition/v1\x00")
	_, _ = h.Write(h.fields[:n])
	binary.LittleEndian.PutUint16(fixed[:2], meta.Root)
	_, _ = h.Write(fixed[:2])
	binary.LittleEndian.PutUint64(fixed[:], uint64(len(fields)))
	_, _ = h.Write(fixed[:])
	for _, field := range fields {
		h.writeName(field.Path)
		binary.LittleEndian.PutUint16(fixed[:2], field.Types)
		fixed[2] = 0
		if field.Required {
			fixed[2] = 1
		}
		_, _ = h.Write(fixed[:3])
	}
	return h.finish()
}

func replicatedLocalIndexDigest(indexes []indexMeta) [sha256.Size]byte {
	if len(indexes) == 0 {
		return [sha256.Size]byte{}
	}
	canonical := indexes
	byName := func(left, right indexMeta) int { return strings.Compare(left.Name, right.Name) }
	if !slices.IsSortedFunc(indexes, byName) {
		canonical = slices.Clone(indexes)
		slices.SortFunc(canonical, byName)
	}
	h := relationDigestPool.Get().(*relationDigestScratch)
	_, _ = h.Write(replicatedLocalIndexManifestDomain)
	count := h.fields[:8]
	binary.LittleEndian.PutUint64(count[:], uint64(len(canonical)))
	_, _ = h.Write(count[:])
	hasUnique := false
	hasMethod := false
	for i := range canonical {
		h.writeName(canonical[i].Name)
		hasUnique = hasUnique || canonical[i].Unique
		hasMethod = hasMethod || canonical[i].Method != ""
		binary.LittleEndian.PutUint64(count[:], uint64(len(canonical[i].Paths)))
		_, _ = h.Write(count[:])
		for _, path := range canonical[i].Paths {
			h.writeName(path)
		}
	}
	if hasMethod {
		// Keep every method-less manifest byte-stable. The domain-separated
		// suffix extends only manifests that declare an access method; the
		// base stream already binds the canonical index count and order. A
		// tin-vs-exact difference over the same name and paths must digest
		// differently, or replication would treat them as the same image.
		_, _ = h.Write(replicatedLocalIndexMethodDomain)
		for i := range canonical {
			h.writeName(canonical[i].Method)
		}
	}
	if hasUnique {
		// Keep every pre-unique, all-non-unique manifest byte-stable. The
		// domain-separated suffix extends only manifests that use the new bit;
		// the base stream already binds the canonical index count and order.
		_, _ = h.Write(replicatedLocalIndexUniquenessDomain)
		for i := range canonical {
			unique := h.fields[:1]
			unique[0] = 0
			if canonical[i].Unique {
				unique[0] = 1
			}
			_, _ = h.Write(unique[:])
		}
	}
	return h.finish()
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

func tableMetaPrimaryKeys(meta *tableMeta) []string {
	if meta == nil {
		return nil
	}
	if len(meta.PrimaryKeys) > 1 {
		return meta.PrimaryKeys
	}
	if meta.PrimaryKey != "" {
		return []string{meta.PrimaryKey}
	}
	return nil
}

func validateReplicatedPrimaryKeyPointers(keys []string) error {
	if len(keys) < 1 || len(keys) > distribution.KeyspaceWidth {
		return fmt.Errorf(
			"%w: invalid user primary keys", ErrReplicatedShardStoreProfile,
		)
	}
	for i, key := range keys {
		primary, err := vibejson.CompilePointer(key)
		if err != nil || len(primary.Tokens) == 0 || primary.String() != key {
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

func cloneStringSlice(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	dst := make([]string, len(src))
	for i := range src {
		dst[i] = strings.Clone(src[i])
	}
	return dst
}
