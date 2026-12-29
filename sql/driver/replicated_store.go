//go:build !norepl

package driver

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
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
	identity := ownedReplicatedShardStoreIdentity(*core.catalog.getReplicatedShardStore())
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
	if core.catalog.getReplicatedShardStore() == nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: %s", ErrReplicatedShardStoreUnbound, core.path,
		)
	}
	return ownedReplicatedShardStoreIdentity(*core.catalog.getReplicatedShardStore()), nil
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
		!t.replicatedSchemaMatches() || t.collection.HasSchema() != (t.schema != nil) ||
		!t.replicatedCollectionIndexFamiliesMatch() ||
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
		UserPrimaryKeys:          cloneStringSlice(t.meta.primaryKeyPaths()),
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
		SchemaDigest:     t.meta.replicatedDigest(),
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
