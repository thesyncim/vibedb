package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"slices"
)

type devClusterManifest struct {
	genesisProof       *devGenesisProof
	promotionMember    func() error
	additionalCatalogs []string
	Format             uint16 `json:"format"`
	// Nodes retains the historical replication-factor spelling used by the
	// catalog and existing operator scripts. PhysicalNodes is the number of
	// serving OS processes and is independent from RF.
	Nodes               uint8              `json:"nodes"`
	Replicas            uint8              `json:"replicas,omitempty"`
	PhysicalNodes       uint8              `json:"physical_nodes,omitempty"`
	NodeLog             bool               `json:"node_log,omitempty"`
	ClientEndpoint      string             `json:"client_endpoint"`
	CatalogPath         string             `json:"catalog_path"`
	GatewayCertificate  string             `json:"gateway_certificate"`
	GatewayKey          string             `json:"gateway_key"`
	ClientCertificate   string             `json:"client_certificate"`
	ClientKey           string             `json:"client_key"`
	ClientNode          string             `json:"client_node"`
	Roots               string             `json:"roots"`
	AuthorizationPolicy string             `json:"authorization_policy"`
	HotShardCapacity    string             `json:"hot_shard_capacity"`
	ReplicaControl      string             `json:"replica_control"`
	DurableAckKey       string             `json:"durable_ack_key"`
	GatewayNode         string             `json:"gateway_node"`
	GatewayControl      string             `json:"gateway_control"`
	ReadAuthority       *devReadAuthority  `json:"read_authority,omitempty"`
	Members             []devClusterMember `json:"members"`
	LedgerMembers       []devClusterMember `json:"ledger_members"`
	DataMembers         []devClusterMember `json:"data_members"`
	NodeManifests       []devPhysicalNode  `json:"node_manifests,omitempty"`
}

// Scoped to a single supervisor pass over newly created, offline stores.
type devFreshProof struct {
	// Only fresh user-table voters retain the preparation until their split
	// source is built. A restart always decodes the persisted manifest.
	prepare             *devFreshPreparation
	catalog, sql, apply [32]byte
	image               sqldriver.ReplicatedSchemaCatalogImage
	store               sqldriver.ReplicatedShardStoreIdentity
	state               sqldriver.ReplicatedApplyIdentity
}

type devClusterMember struct {
	fresh         *devFreshProof
	Member        uint64 `json:"member"`
	Node          string `json:"node"`
	Store         string `json:"store"`
	PhysicalNode  string `json:"physical_node,omitempty"`
	GroupRoot     string `json:"group_root,omitempty"`
	Peer          string `json:"peer"`
	Native        string `json:"native"`
	Snapshot      string `json:"snapshot"`
	Control       string `json:"control"`
	ServeManifest string `json:"serve_manifest"`
}

// devReadAuthority is copied verbatim into every RF3 member preparation. The
// flag is opt-in; an absent section is the durable default-off contract.
type devReadAuthority struct {
	Enabled              bool                         `json:"enabled"`
	FeatureVersion       uint32                       `json:"feature_version"`
	PolicyVersion        uint32                       `json:"policy_version"`
	MaxGrantMillis       uint64                       `json:"max_grant_millis"`
	ClockRatePPM         uint32                       `json:"clock_rate_ppm"`
	RoundingMarginMillis uint64                       `json:"rounding_margin_millis"`
	Voters               []uint64                     `json:"voters"`
	Capabilities         []devReadAuthorityCapability `json:"capabilities"`
}

type devReadAuthorityCapability struct {
	MemberID      uint64 `json:"member_id"`
	PolicyVersion uint32 `json:"policy_version"`
	Enabled       bool   `json:"enabled"`
}

func newDevReadAuthority(enabled bool) *devReadAuthority {
	if !enabled {
		return nil
	}
	return devAuthorityForVersion(raftauthority.RF3PolicyVersion)
}

func devAuthorityForVersion(version uint32) *devReadAuthority {
	grant := raftauthority.RF3GrantMillis(version)
	if grant == 0 {
		return nil
	}
	return &devReadAuthority{
		Enabled: true, FeatureVersion: 1, PolicyVersion: version,
		MaxGrantMillis: grant, ClockRatePPM: 100000, RoundingMarginMillis: 1,
		Voters: []uint64{1, 2, 3},
		Capabilities: []devReadAuthorityCapability{
			{MemberID: 1, PolicyVersion: version, Enabled: true},
			{MemberID: 2, PolicyVersion: version, Enabled: true},
			{MemberID: 3, PolicyVersion: version, Enabled: true},
		},
	}
}

func validDevReadAuthority(config devReadAuthority) bool {
	want := devAuthorityForVersion(config.PolicyVersion)
	if want == nil || config.Enabled != want.Enabled || config.FeatureVersion != want.FeatureVersion ||
		config.PolicyVersion != want.PolicyVersion || config.MaxGrantMillis != want.MaxGrantMillis ||
		config.ClockRatePPM != want.ClockRatePPM || config.RoundingMarginMillis != want.RoundingMarginMillis ||
		!slices.Equal(config.Voters, want.Voters) || !slices.Equal(config.Capabilities, want.Capabilities) {
		return false
	}
	return true
}

func devReadAuthorityEqual(left, right *devReadAuthority) bool {
	if left == nil || right == nil {
		return left == right
	}
	leftRaw, leftErr := vibejson.Marshal(left)
	rightRaw, rightErr := vibejson.Marshal(right)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftRaw, rightRaw)
}

func cloneDevReadAuthority(config *devReadAuthority) *devReadAuthority {
	if config == nil {
		return nil
	}
	clone := *config
	clone.Voters = slices.Clone(config.Voters)
	clone.Capabilities = slices.Clone(config.Capabilities)
	return &clone
}

// validateDevReadAuthorityRaw keeps a cluster-level opt-in from being lost
// when an old prepared member or serve manifest is reused. The shard parser
// performs the complete strict grammar check; this launcher check binds every
// generated child artifact back to the cluster's immutable feature section.
func validateDevReadAuthorityRaw(raw []byte, expected *devReadAuthority) error {
	fields, err := devManifestFields(raw, nil)
	if err != nil {
		// Before the read-authority section was introduced, restart validation
		// retained opaque child artifacts as-is. Preserve that default-off
		// resume contract, while enabled clusters still require a structured
		// artifact below and therefore never accept an opaque replacement.
		if expected == nil {
			return nil
		}
		return errors.Join(errDevCluster, err)
	}
	return validateDevReadAuthorityFields(fields, expected)
}

func validateDevReadAuthorityFields(fields devManifestFieldMap, expected *devReadAuthority) error {
	encoded, present := fields.get("read_authority")
	if !present {
		if expected == nil {
			return nil
		}
		return fmt.Errorf("%w: prepared artifact omits enabled read authority", errDevCluster)
	}
	if len(encoded) == 0 || bytes.Equal(bytes.TrimSpace(encoded), []byte("null")) {
		return fmt.Errorf("%w: invalid read authority section", errDevCluster)
	}
	var actual devReadAuthority
	if err := vibejson.Unmarshal(encoded, &actual); err != nil {
		return errors.Join(errDevCluster, err)
	}
	if expected == nil || !validDevReadAuthority(actual) || !devReadAuthorityEqual(&actual, expected) {
		return fmt.Errorf("%w: prepared artifact read authority differs from cluster policy", errDevCluster)
	}
	return nil
}

func validateDevReadAuthorityFile(path string, expected *devReadAuthority) error {
	raw, err := readDevFile(path, 4<<20)
	if err != nil {
		return err
	}
	return validateDevReadAuthorityRaw(raw, expected)
}

// devPhysicalNode is the supervisor inventory for one serving process. The
// storage identity and gateway identity intentionally have separate keypairs.
// Groups remain listed in the node's canonical serve manifest; this inventory
// only supplies the stable process-level paths and listener endpoints needed
// by the development supervisor and diagnostics.
type devPhysicalNode struct {
	freshPlan             *devPhysicalPlan
	Node                  string   `json:"node"`
	Certificate           string   `json:"certificate"`
	Key                   string   `json:"key"`
	GatewayNode           string   `json:"gateway_node"`
	GatewayCertificate    string   `json:"gateway_certificate"`
	GatewayKey            string   `json:"gateway_key"`
	GatewayControl        string   `json:"gateway_control"`
	FrontendListen        string   `json:"frontend_listen"`
	ServeManifest         string   `json:"serve_manifest"`
	CatalogSessionJournal string   `json:"catalog_session_journal"`
	DirectIssuerJournal   string   `json:"direct_issuer_journal"`
	FallbackJournal       string   `json:"fallback_journal"`
	ExecutionPinJournal   string   `json:"execution_pin_journal"`
	Groups                []string `json:"groups"`
}

// devGatewayConfig is the serializable subset of gatewayruntime.Config that
// belongs in a prepared node manifest. Function, listener, and transport
// interfaces are assembled by serve-node; paths and scalar bounds remain
// explicit so startup can authenticate and validate each frontend before it
// starts public admission.
type devGatewayConfig struct {
	CatalogPath                 string                `json:"catalog_path"`
	CatalogRouteSeedPath        string                `json:"catalog_route_seed_path"`
	CatalogBootstrapIfMissing   bool                  `json:"catalog_bootstrap_if_missing"`
	CatalogRelation             uint64                `json:"catalog_relation"`
	CatalogAttempts             uint64                `json:"catalog_attempts"`
	CatalogAttemptTimeoutMillis uint64                `json:"catalog_attempt_timeout_millis"`
	CatalogSessionLeaseMillis   uint64                `json:"catalog_session_lease_millis"`
	CatalogSessionJournal       string                `json:"catalog_session_journal"`
	CatalogClientID             string                `json:"catalog_client_id"`
	CatalogRetryHome            string                `json:"catalog_retry_home"`
	DurableAckKey               string                `json:"durable_ack_key"`
	Listen                      string                `json:"listen"`
	PGListen                    string                `json:"pg_listen"`
	PGDDLSocket                 string                `json:"pg_ddl_socket"`
	TLS                         devGatewayTLS         `json:"tls"`
	TLSHandshakeTimeoutMillis   uint64                `json:"tls_handshake_timeout_millis"`
	AuthorizationPolicy         string                `json:"authorization_policy"`
	ShardPeers                  []devGatewayShardPeer `json:"shard_peers"`
	MaxConnections              uint64                `json:"max_connections"`
	MaxHandshakes               uint64                `json:"max_handshakes"`
	MaxShardConnections         uint64                `json:"max_shard_connections"`
	MaxShardHandshakes          uint64                `json:"max_shard_handshakes"`
	MaxNativeReadConcurrency    uint64                `json:"max_native_read_concurrency"`
	MaxNativeReadBytes          uint64                `json:"max_native_read_bytes"`
	MaxNativeScatterConcurrency uint64                `json:"max_native_scatter_concurrency"`
	TableCatalogs               []string              `json:"table_catalogs"`
	TableCatalogsPath           string                `json:"table_catalogs_path"`
	HotShardCapacity            string                `json:"hot_shard_capacity"`
	HotShardIntervalMillis      uint64                `json:"hot_shard_interval_millis"`
	ReplicaControlManifest      string                `json:"replica_control_manifest"`
	ControlParticipantOnly      bool                  `json:"control_participant_only"`
	DDLOwnerAddress             string                `json:"ddl_owner_address"`
	DDLOwnerNode                string                `json:"ddl_owner_node"`
	BackupRepository            string                `json:"backup_repository"`
	BackupMaxBackups            uint64                `json:"backup_max_backups"`
	BackupMaxArtifacts          uint64                `json:"backup_max_artifacts"`
	BackupMaxArtifactBytes      uint64                `json:"backup_max_artifact_bytes"`
	BackupMaxDiskBytes          uint64                `json:"backup_max_disk_bytes"`
	ControllerIntervalMillis    uint64                `json:"controller_interval_millis"`
	SchemaRolloutPlan           string                `json:"schema_rollout_plan"`
	SchemaRolloutOnce           bool                  `json:"schema_rollout_once"`
	InitialNodeDirectoryPath    string                `json:"initial_node_directory"`
}

// devCatalogGenesisConfig is the closed, physical-only provisioning lane for
// the reserved catalog relation. It is carried independently of Gateway so a
// storage-only catalog voter can publish the first complete cut before any
// frontend process opens. PlanPath is finalized after the catalog and initial
// node directory are written; startup validates that immutable sidecar before
// using this lane.
type devCatalogGenesisConfig struct {
	PlanPath                 string `json:"plan_path"`
	CatalogPath              string `json:"catalog_path"`
	InitialNodeDirectoryPath string `json:"initial_node_directory"`
	SessionJournal           string `json:"session_journal"`
	ClientID                 string `json:"client_id"`
	RetryHome                string `json:"retry_home"`
	Distribution             string `json:"distribution"`
	Shard                    string `json:"shard"`
	ClusterID                string `json:"cluster_id"`
	ClusterIncarnation       string `json:"cluster_incarnation"`
	TopologyRecoveryEpoch    uint64 `json:"topology_recovery_epoch"`
	AllocationGeneration     uint64 `json:"allocation_generation"`
	ShardIncarnation         string `json:"shard_incarnation"`
	GroupID                  string `json:"group_id"`
	MemberID                 uint64 `json:"member_id"`
	StoreID                  string `json:"store_id"`
	NodeID                   string `json:"node_id"`
	NodeIncarnation          uint64 `json:"node_incarnation"`
	Relation                 uint64 `json:"relation"`
}

type devGatewayTLS struct {
	Certificate string `json:"certificate"`
	Key         string `json:"key"`
	Roots       string `json:"roots"`
	IdentityOID string `json:"identity_oid"`
}

type devGatewayShardPeer struct {
	Address string `json:"address"`
	NodeID  string `json:"node_id"`
}

// These persisted types deliberately mirror the gateway's strict public
// replica-control grammar without importing command-local implementation.
// The gateway canonical-decodes this file again before granting authority.
type devReplicaControlManifest struct {
	Generation       uint64                       `json:"generation"`
	LocalGateway     devReplicaControlEndpoint    `json:"local_gateway"`
	TLS              devReplicaControlTLS         `json:"tls"`
	Bounds           devReplicaControlBounds      `json:"bounds"`
	ShardEndpoints   []devReplicaControlShard     `json:"shard_endpoints"`
	GatewayEndpoints []devReplicaControlEndpoint  `json:"gateway_endpoints"`
	Candidates       []devReplicaControlCandidate `json:"candidates"`
	SplitSources     []devReplicaSplitSource      `json:"split_sources"`
}

type devReplicaControlTLS struct {
	Certificate         string `json:"certificate"`
	Key                 string `json:"key"`
	Roots               string `json:"roots"`
	IdentityOID         string `json:"identity_oid"`
	AuthorizationPolicy string `json:"authorization_policy"`
}

type devReplicaControlBounds struct {
	MaxConnections      uint32 `json:"max_connections"`
	MaxHandshakes       uint32 `json:"max_handshakes"`
	MaxConcurrentDrains uint32 `json:"max_concurrent_drains"`
	ControllerInterval  uint64 `json:"controller_interval_millis"`
	ReadTimeout         uint64 `json:"read_timeout_millis"`
	WriteTimeout        uint64 `json:"write_timeout_millis"`
}

type devReplicaControlShard struct {
	Node                 string `json:"node"`
	ControlAddress       string `json:"control_address"`
	SplitSnapshotAddress string `json:"split_snapshot_address"`
}

type devReplicaSplitSource struct {
	ClusterID              [16]byte                               `json:"cluster_id"`
	ClusterIncarnation     [16]byte                               `json:"cluster_incarnation"`
	TopologyRecoveryEpoch  uint64                                 `json:"topology_recovery_epoch"`
	ShardIncarnation       [16]byte                               `json:"shard_incarnation"`
	GroupID                [16]byte                               `json:"group_id"`
	SchemaGeneration       uint64                                 `json:"schema_generation"`
	RelationManifestDigest [32]byte                               `json:"relation_manifest_digest"`
	Table                  string                                 `json:"table"`
	SQL                    sqldriver.ReplicatedShardStoreIdentity `json:"sql"`
	Placement              devReplicaSplitPlacement               `json:"placement"`
	LocalIndexes           []devReplicaSplitIndex                 `json:"local_indexes,omitempty"`
	Template               devReplicaSplitTemplate                `json:"template"`
	Replicas               []devReplicaSplitSourceReplica         `json:"replicas"`
	DescendantRoots        string                                 `json:"descendant_roots,omitempty"`
}

type devReplicaSplitPlacement struct {
	Format        uint16   `json:"format"`
	ShardKeys     []string `json:"shard_keys"`
	TupleVersion  uint16   `json:"tuple_version"`
	MapperVersion uint16   `json:"mapper_version"`
	RangeStart    [8]byte  `json:"range_start"`
	RangeEnd      [8]byte  `json:"range_end"`
	RangeEndMax   bool     `json:"range_end_max"`
}

type devReplicaSplitIndex struct {
	Name  string   `json:"name"`
	Paths []string `json:"paths"`
}

type devReplicaSplitSourceReplica struct {
	Node      string `json:"node"`
	ChildRoot string `json:"child_root"`
}

type devReplicaControlEndpoint struct {
	Node           string `json:"node"`
	Incarnation    uint64 `json:"incarnation"`
	ControlAddress string `json:"control_address"`
}

type devReplicaControlCandidate struct {
	Member          uint64 `json:"member"`
	Node            string `json:"node"`
	Store           string `json:"store"`
	NodeIncarnation uint64 `json:"node_incarnation"`
	Endpoint        string `json:"endpoint"`
	Load            uint64 `json:"load"`
}

type devReplicaSplitTemplate struct {
	MaxSessions       uint64            `json:"max_sessions"`
	RetryWindow       uint16            `json:"retry_window"`
	TxnLimits         durable.TxnLimits `json:"txn_limits"`
	Format            uint16            `json:"format"`
	ShardKeys         []string          `json:"shard_keys"`
	MaxBatchDocuments int               `json:"max_batch_documents"`
	MaxBatchBytes     int               `json:"max_batch_bytes"`
	TupleVersion      uint16            `json:"tuple_version"`
	MapperVersion     uint16            `json:"mapper_version"`
}

type devPreparedRoute struct {
	leaders             []distribution.EndpointID
	replicas            []gateway.ReplicatedReplicaDescriptor
	digest              [sha256.Size]byte
	applyDigest         [sha256.Size]byte
	logicalSchemaDigest replication.Digest
	schemaGeneration    uint64
	table               gateway.ReplicatedTableProfile
	// relations are the colocated global-index profiles, in slot order.
	relations []gateway.ReplicatedTableProfile
}

type devPrepareManifest struct {
	Root                  string `json:"root"`
	Distribution          string `json:"distribution"`
	Shard                 string `json:"shard"`
	ClusterID             string `json:"cluster_id"`
	ClusterIncarnation    string `json:"cluster_incarnation"`
	TopologyRecoveryEpoch uint64 `json:"topology_recovery_epoch"`
	AllocationGeneration  uint64 `json:"allocation_generation"`
	ShardIncarnation      string `json:"shard_incarnation"`
	GroupID               string `json:"group_id"`
	MemberID              uint64 `json:"member_id"`
	StoreID               string `json:"store_id"`
	Table                 string `json:"table"`
	CreateTable           string `json:"create_table"`
	// The preparer's exact grammar: local CREATE INDEX statements and one
	// CREATE TABLE per global relation, then that relation's dense slot.
	SchemaStatements    []string                                  `json:"schema_statements,omitempty"`
	GlobalIndexes       []sqldriver.ReplicatedGlobalIndexRelation `json:"global_indexes,omitempty"`
	Authority           devPrepareAuthority                       `json:"authority"`
	WAL                 devPrepareWAL                             `json:"wal"`
	Apply               devPrepareApply                           `json:"apply"`
	Listeners           devPrepareListeners                       `json:"listeners"`
	TLS                 devPrepareTLS                             `json:"tls"`
	AuthorizationPolicy string                                    `json:"authorization_policy"`
	SplitControl        devPrepareSplitControl                    `json:"split_control"`
	DevelopmentOnly     bool                                      `json:"development_only,omitempty"`
	ReadAuthority       *devReadAuthority                         `json:"read_authority,omitempty"`
	Members             []devPrepareMember                        `json:"members"`
}
type devPrepareAuthority struct {
	ActivePolicyGeneration uint64 `json:"active_policy_generation"`
	ProtectionEpoch        uint64 `json:"protection_epoch"`
	OwnershipEpoch         uint64 `json:"ownership_epoch"`
	SchemaGeneration       uint64 `json:"schema_generation"`
	RoutingVersion         uint64 `json:"routing_version"`
	RouteGeneration        uint64 `json:"route_generation"`
}
type devPrepareWAL struct {
	KeyID           string `json:"key_id"`
	KeyMaterialPath string `json:"key_material_path"`
	WrappedKey      string `json:"wrapped_key"`
	MaxFileBytes    int64  `json:"max_file_bytes"`
	MaxRecordBytes  int    `json:"max_record_bytes"`
	MaxRecords      uint64 `json:"max_records"`
	MaxEntries      uint64 `json:"max_entries"`
	MaxLiveBytes    int64  `json:"max_live_bytes"`
}
type devPrepareApply struct {
	MaxSessions                      uint64   `json:"max_sessions"`
	RetryWindow                      uint16   `json:"retry_window"`
	MaxTables                        int      `json:"max_collections"`
	MaxDocuments                     int      `json:"max_documents"`
	MaxBytes                         int64    `json:"max_bytes"`
	ShardKeys                        []string `json:"shard_keys"`
	RequestLedgerCapacityBytes       uint64   `json:"request_ledger_capacity_bytes"`
	RequestLedgerCleanupReserveBytes uint64   `json:"request_ledger_cleanup_reserve_bytes"`
	RequestLedgerRangeStart          string   `json:"request_ledger_range_start"`
	RequestLedgerRangeEnd            string   `json:"request_ledger_range_end"`
	RequestLedgerRangeIdentity       string   `json:"request_ledger_range_identity"`
}

func (a devPrepareApply) equal(other devPrepareApply) bool {
	return a.MaxSessions == other.MaxSessions &&
		a.RetryWindow == other.RetryWindow &&
		a.MaxTables == other.MaxTables &&
		a.MaxDocuments == other.MaxDocuments &&
		a.MaxBytes == other.MaxBytes &&
		slices.Equal(a.ShardKeys, other.ShardKeys) &&
		a.RequestLedgerCapacityBytes == other.RequestLedgerCapacityBytes &&
		a.RequestLedgerCleanupReserveBytes == other.RequestLedgerCleanupReserveBytes &&
		a.RequestLedgerRangeStart == other.RequestLedgerRangeStart &&
		a.RequestLedgerRangeEnd == other.RequestLedgerRangeEnd &&
		a.RequestLedgerRangeIdentity == other.RequestLedgerRangeIdentity
}

type devPrepareListeners struct {
	Peer     string `json:"peer"`
	Native   string `json:"native"`
	Snapshot string `json:"snapshot"`
	Control  string `json:"control"`
}
type devPrepareTLS struct {
	Certificate string `json:"certificate"`
	Key         string `json:"key"`
	Roots       string `json:"roots"`
	IdentityOID string `json:"identity_oid"`
}
type devPrepareSplitControl struct {
	MaxRecords           int                     `json:"max_records"`
	MaxFileBytes         int64                   `json:"max_file_bytes"`
	Grants               []devPrepareActionGrant `json:"grants"`
	MaxChildOperations   int                     `json:"max_child_operations"`
	StageCheckpointBytes uint64                  `json:"stage_checkpoint_bytes"`
}
type devPrepareActionGrant struct {
	NodeID  string `json:"node_id"`
	Actions uint16 `json:"actions"`
}
type devPrepareMember struct {
	MemberID      uint64 `json:"member_id"`
	NodeID        string `json:"node_id"`
	PeerAddress   string `json:"peer_address"`
	StoreID       string `json:"store_id,omitempty"`
	NativeAddress string `json:"native_address,omitempty"`
}
type devPolicy struct {
	Generation uint64         `json:"generation"`
	Principals []devPrincipal `json:"principals"`
}
type devPrincipal struct {
	Node         string   `json:"node"`
	Capabilities []string `json:"capabilities"`
}
