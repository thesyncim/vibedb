package clusterdriver

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	// ReplicatedShardStoreFormat is the current write-once SQL catalog binding
	// between a prepared local shard store and one replicated WAL/apply lineage.
	ReplicatedShardStoreFormat uint16 = replstore.ReplicatedShardStoreFormat

	replicatedMaxIdentityBytes     = replstore.MaxIdentityBytes
	replicatedMaxKeyBytes          = replstore.MaxKeyBytes
	replicatedMaxDocumentBytes     = replstore.MaxDocumentBytes
	replicatedMaxDistinctMutations = replstore.MaxDistinctMutations
	replicatedMaxBatchBytes        = replstore.MaxBatchBytes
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
// authority lineage.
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

// ReplicatedShardStoreLimits is the exact durable admission profile frozen at bind.
type ReplicatedShardStoreLimits struct {
	MaxKeyBytes       int
	MaxDocumentBytes  int
	MaxBatchDocuments int
	MaxBatchBytes     int
}

// ReplicatedShardRelationKind freezes the meaning of one dense physical slot
// in a catalog-owned replicated shard bundle.
type ReplicatedShardRelationKind uint8

const (
	ReplicatedShardRelationJSON ReplicatedShardRelationKind = iota + 1
	ReplicatedShardRelationGlobalIndex
)

// ReplicatedRelationKeyEncoding freezes the byte grammar used by one relation
// storage key.
type ReplicatedRelationKeyEncoding uint8

const (
	ReplicatedRelationKeyCanonicalTuple ReplicatedRelationKeyEncoding = iota + 1
)

// ReplicatedGlobalIndexRelation is the cold provisioning input for one global
// exact-index image.
type ReplicatedGlobalIndexRelation struct {
	Relation      uint16                        `json:"relation"`
	Table         string                        `json:"table"`
	IndexID       uint64                        `json:"index_id"`
	Incarnation   uint64                        `json:"incarnation"`
	LocatorCount  uint8                         `json:"locator_count"`
	Unique        bool                          `json:"unique"`
	KeyEncoding   ReplicatedRelationKeyEncoding `json:"key_encoding"`
	KeyArity      uint8                         `json:"key_arity"`
	TupleVersion  replstore.TupleVersion        `json:"tuple_version"`
	MapperVersion replstore.MapperVersion       `json:"mapper_version"`
	BucketBits    uint8                         `json:"bucket_bits"`
}

// ReplicatedShardRelationIdentity is one immutable, comparable manifest slot.
type ReplicatedShardRelationIdentity struct {
	Relation         uint16
	Kind             ReplicatedShardRelationKind
	Table            string
	Storage          string
	Limits           ReplicatedShardStoreLimits
	LocalIndexDigest [sha256.Size]byte
	SchemaDigest     [sha256.Size]byte
	Columnar         bool
	IndexID          uint64
	Incarnation      uint64
	LocatorCount     uint8
	Unique           bool
	KeyEncoding      ReplicatedRelationKeyEncoding
	KeyArity         uint8
	TupleVersion     replstore.TupleVersion
	MapperVersion    replstore.MapperVersion
	BucketBits       uint8
}

// GlobalIndexStorageKeyPoint validates one stored global-index key against the
// retained schema-generation contract and maps its index tuple to an ownership
// point.
func (r ReplicatedShardRelationIdentity) GlobalIndexStorageKeyPoint(
	key []byte,
) (replstore.KeyspacePoint, bool) {
	if r.Kind != ReplicatedShardRelationGlobalIndex {
		return replstore.KeyspacePoint{}, false
	}
	return r.globalIndexProfile().GlobalIndexStorageKeyPoint(key)
}

func validReplicatedGlobalIndexPlacement(
	encoding ReplicatedRelationKeyEncoding,
	arity uint8,
	tuple replstore.TupleVersion,
	mapper replstore.MapperVersion,
	bucketBits uint8,
) bool {
	return replstore.ValidGlobalIndexPlacement(replstore.KeyEncoding(encoding), arity, tuple, mapper, bucketBits)
}

// ReplicatedShardStoreIdentity is the complete reopen identity.
type ReplicatedShardStoreIdentity struct {
	Format                   uint16
	Binding                  ReplicatedShardStoreBinding
	LogID                    [16]byte
	UserTable                string
	UserStorage              string
	UserPrimaryKeys          []string
	UserLimits               ReplicatedShardStoreLimits
	Sidecars                 ReplicatedShardStoreSidecarProfile
	RelationCount            uint16
	RelationSchemaGeneration uint64
	RelationManifestDigest   [sha256.Size]byte
	Relations                []ReplicatedShardRelationIdentity
}

// Equal compares the complete logical identity, including every relation descriptor.
func (i ReplicatedShardStoreIdentity) Equal(other ReplicatedShardStoreIdentity) bool {
	return toRSIdentity(i).Equal(toRSIdentity(other))
}

// IsZero reports whether no retained identity is present.
func (i ReplicatedShardStoreIdentity) IsZero() bool {
	return toRSIdentity(i).IsZero()
}

// Clone returns an independently owned identity suitable for retention across
// caller mutation or catalog publication.
func (i ReplicatedShardStoreIdentity) Clone() ReplicatedShardStoreIdentity {
	return fromRSIdentity(toRSIdentity(i).Clone())
}

// OpenReplicatedShardStore opens only the complete retained identity.
func OpenReplicatedShardStore(
	path string,
	expected ReplicatedShardStoreIdentity,
) (*Database, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	absolute, err := sqldriver.CanonicalCatalogPath(path)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedShardStoreUnbound, absolute)
		}
		return nil, err
	}
	// TODO(seam): switch to sqldriver.OpenWithPolicy once ShardStoreOpenPolicy fields/modes are exported.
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
// value never reached its caller.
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
	absolute, err := sqldriver.CanonicalCatalogPath(path)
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
	// TODO(seam): switch to sqldriver.OpenWithPolicy once ShardStoreOpenPolicy fields/modes are exported.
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
// explicit table profile.
func (d *Database) ReplicatedShardStoreIdentity() (ReplicatedShardStoreIdentity, error) {
	if d == nil || d.connector == nil {
		return ReplicatedShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}
	d.connector.mu.Lock()
	if d.connector.closed || d.connector.db == nil {
		d.connector.mu.Unlock()
		return ReplicatedShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}
	core := d.connector.db
	d.connector.mu.Unlock()
	core.mu.RLock()
	defer core.mu.RUnlock()
	if core.closed {
		return ReplicatedShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}
	if core.catalog.getReplicatedShardStore() == nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: %s", ErrReplicatedShardStoreUnbound, core.path,
		)
	}
	return ownedReplicatedShardStoreIdentity(*core.catalog.getReplicatedShardStore()), nil
}

// RequireReplicatedShardStore compares the entire retained identity.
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
	var schemaDigest [sha256.Size]byte
	if t != nil && t.meta != nil {
		schemaDigest = t.meta.replicatedDigest()
	}
	id, err := replstore.IdentityForTableWithDigest(
		replstoreValidationHost(),
		toRSBinding(binding), logID, name, toRSTableValidationView(t), schemaDigest, toRSSidecars(sidecars), requireEmpty,
	)
	if err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	return fromRSIdentity(id), nil
}
