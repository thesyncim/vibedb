package clusterdriver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// ShardStoreBinding is the topology-owned part of one local shard store's immutable identity.
type ShardStoreBinding = replapply.ShardStoreBinding

// ShardStoreIdentity is the write-once identity persisted in a shard SQL catalog.
type ShardStoreIdentity = replapply.ShardStoreIdentity

// ShardStoreFence is the durable local serving high-water for one immutable ShardStoreIdentity.
type ShardStoreFence = replapply.ShardStoreFence

// ShardStoreError retains structured expected and durable identities while supporting errors.Is.
type ShardStoreError = replapply.ShardStoreError

// ShardStoreFenceError reports a zero or regressed local serving coordinate.
type ShardStoreFenceError = replapply.ShardStoreFenceError

var (
	// ErrShardStoreUnbound reports a catalog that has no durable shard identity.
	ErrShardStoreUnbound = errors.New("vibedb: SQL catalog is not initialized as a shard store")
	// ErrShardStoreIdentityMismatch reports mismatched topology coordinates or rebind attempts.
	ErrShardStoreIdentityMismatch = errors.New("vibedb: shard store identity mismatch")
	// ErrShardStoreServingClaimed reports a second live in-process serving claim.
	ErrShardStoreServingClaimed = errors.New("vibedb: shard store already has a live serving claim")
)

// ShardStoreServingClaim is one exclusive, process-local permission to serve a shard Database.
type ShardStoreServingClaim struct {
	database sqldriver.DriverStoreOps
	identity ShardStoreIdentity
	fence    ShardStoreFence
	once     sync.Once
}

func (c *ShardStoreServingClaim) Identity() ShardStoreIdentity {
	if c == nil {
		return ShardStoreIdentity{}
	}
	return c.identity
}

func (c *ShardStoreServingClaim) Fence() ShardStoreFence {
	if c == nil {
		return ShardStoreFence{}
	}
	return c.fence
}

func (c *ShardStoreServingClaim) Close() error {
	if c == nil {
		return nil
	}
	c.once.Do(func() {
		core := c.database
		if core == nil {
			return
		}
		core.Lock()
		if cur, _ := core.GetClusterSlot(sqldriver.ClusterSlotServingClaim).(*ShardStoreServingClaim); cur == c {
			core.SetClusterSlot(sqldriver.ClusterSlotServingClaim, nil)
		}
		core.Unlock()
		c.database = nil
	})
	return nil
}

type shardStoreOpenMode = sqldriver.ShardStoreOpenMode

const (
	shardStoreOpenGeneric                    = sqldriver.ShardStoreOpenGeneric
	shardStoreOpenInitialize                 = sqldriver.ShardStoreOpenInitialize
	shardStoreOpenExisting                   = sqldriver.ShardStoreOpenExisting
	shardStoreOpenReplicatedExisting         = sqldriver.ShardStoreOpenReplicatedExisting
	shardStoreOpenReplicatedSettlement       = sqldriver.ShardStoreOpenReplicatedSettlement
	shardStoreOpenReplicatedApplyExisting    = sqldriver.ShardStoreOpenReplicatedApplyExisting
	shardStoreOpenReplicatedApplySettlement  = sqldriver.ShardStoreOpenReplicatedApplySettlement
	shardStoreOpenReplicatedChildStageResume = sqldriver.ShardStoreOpenReplicatedChildStageResume
	shardStoreOpenReplicatedSchemaTransition = sqldriver.ShardStoreOpenReplicatedSchemaTransition
	shardStoreOpenReplicatedSnapshotTarget   = sqldriver.ShardStoreOpenReplicatedSnapshotTarget
)

type shardStoreOpenPolicy struct {
	localOpenContext            context.Context
	openOptions                 ReplicatedOpenOptions
	mode                        shardStoreOpenMode
	expected                    ShardStoreBinding
	expectedIdentity            ShardStoreIdentity
	expectedReplicated          ReplicatedShardStoreIdentity
	expectedReplicatedLogID     [16]byte
	expectedReplicatedUserTable string
	expectedReplicatedApply     ReplicatedApplyIdentity
	expectedReplicatedOptions   ReplicatedApplyOptions
	persistIdentity             func(*database) (bool, error)
	schemaTransition            []byte
	schemaMembershipSelected    bool
	schemaMembership            durable.CheckpointMembershipWitness
	schemaCheckpointAuthority   [32]byte
	schemaAuthorization         [32]byte
	schemaCatalogCAS            [32]byte
	schemaSourceRecovery        *replapply.SchemaSourceRecoveryProof
}

func InitializeShardStore(path string, binding ShardStoreBinding) (*Database, error) {
	if err := validateShardStoreBinding(binding); err != nil {
		return nil, err
	}
	binding = ownedShardStoreBinding(binding)
	ops, err := sqldriver.OpenWithPolicySpec(path, nil, sqldriver.OpenPolicy{
		Mode:     sqldriver.ShardStoreOpenInitialize,
		Expected: binding,
	})
	if err != nil {
		return nil, err
	}
	return wrapOpenedDatabase(ops), nil
}

func InitializeShardStoreIdentity(path string, identity ShardStoreIdentity) (*Database, error) {
	if err := validateShardStoreIdentity(identity); err != nil {
		return nil, err
	}
	identity.Distribution = replapply.DistributionName(strings.Clone(string(identity.Distribution)))
	identity.Shard = replapply.ShardID(strings.Clone(string(identity.Shard)))
	ops, err := sqldriver.OpenWithPolicySpec(path, nil, sqldriver.OpenPolicy{
		Mode:             sqldriver.ShardStoreOpenInitialize,
		Expected:         identity.Binding(),
		ExpectedIdentity: identity,
	})
	if err != nil {
		return nil, err
	}
	return wrapOpenedDatabase(ops), nil
}

func OpenShardStore(path string, binding ShardStoreBinding) (*Database, error) {
	if err := validateShardStoreBinding(binding); err != nil {
		return nil, err
	}
	binding = ownedShardStoreBinding(binding)
	absolute, err := sqldriver.CanonicalCatalogPath(path)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, &ShardStoreError{
				Op: "open", Path: absolute, Expected: binding,
				Err: ErrShardStoreUnbound,
			}
		}
		return nil, err
	}
	ops, err := sqldriver.OpenWithPolicySpec(path, nil, sqldriver.OpenPolicy{
		Mode:     sqldriver.ShardStoreOpenExisting,
		Expected: binding,
	})
	if err != nil {
		return nil, err
	}
	return wrapOpenedDatabase(ops), nil
}

func (d *Database) ShardStoreIdentity() (ShardStoreIdentity, error) {
	connector := d.ConnectorHost()
	if connector == nil {
		return ShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	if connector.Closed() || connector.Driver() == nil {
		connector.Unlock()
		return ShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	connector.Unlock()
	if !ok {
		return ShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}

	core.RLock()
	defer core.RUnlock()
	if core.Closed() {
		return ShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}
	if core.Catalog().HasReplicatedShardStore() {
		return ShardStoreIdentity{}, fmt.Errorf(
			"vibedb: inspect local shard identity for replicated root %s: %w",
			core.Path(), ErrDirectWriteFenced,
		)
	}
	shardStore := catalogGetShardStore(core.Catalog())
	if shardStore == nil {
		return ShardStoreIdentity{}, &ShardStoreError{
			Op: "inspect", Path: core.Path(), Err: ErrShardStoreUnbound,
		}
	}
	return *shardStore, nil
}

func (d *Database) RequireShardStore(expected ShardStoreBinding) (ShardStoreIdentity, error) {
	if err := validateShardStoreBinding(expected); err != nil {
		return ShardStoreIdentity{}, err
	}
	expected = ownedShardStoreBinding(expected)
	identity, err := d.ShardStoreIdentity()
	if err != nil {
		return ShardStoreIdentity{}, err
	}
	if identity.Binding() != expected {
		return ShardStoreIdentity{}, &ShardStoreError{
			Op: "validate", Expected: expected, Actual: identity,
			Err: ErrShardStoreIdentityMismatch,
		}
	}
	return identity, nil
}

func (d *Database) ClaimShardStoreServing(expected ShardStoreBinding, fence ShardStoreFence) (*ShardStoreServingClaim, error) {
	return d.claimShardStoreServing(expected, fence, nil)
}

func (d *Database) claimShardStoreServing(
	expected ShardStoreBinding,
	fence ShardStoreFence,
	persist func(*database) (bool, error),
) (*ShardStoreServingClaim, error) {
	host := &replShardStoreHost{d: d.Core()}
	var custom func() (bool, error)
	if persist != nil {
		custom = func() (bool, error) {
			ops, _ := sqldriver.AsDriverStoreOps(host.core)
			return persist(ops.Core())
		}
	}
	if err := replapply.ClaimShardStoreServing(host, expected, fence, custom); err != nil {
		return nil, err
	}
	ops, _ := sqldriver.AsDriverStoreOps(host.core)
	claim, _ := ops.GetClusterSlot(sqldriver.ClusterSlotServingClaim).(*ShardStoreServingClaim)
	return claim, nil
}

func validateShardStoreBinding(binding ShardStoreBinding) error {
	return replapply.ValidateShardStoreBinding(binding)
}

func validateShardStoreIdentity(identity ShardStoreIdentity) error {
	return replapply.ValidateShardStoreIdentity(identity)
}

func validateShardStoreFence(fence ShardStoreFence) error {
	return replapply.ValidateShardStoreFence(fence)
}

func ownedShardStoreBinding(binding ShardStoreBinding) ShardStoreBinding {
	return replapply.OwnedShardStoreBinding(binding)
}

func randomShardStoreIdentity(binding ShardStoreBinding) (ShardStoreIdentity, error) {
	return replapply.RandomShardStoreIdentity(binding)
}
