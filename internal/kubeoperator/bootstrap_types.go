package kubeoperator

import (
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftstore"
)

type bootstrapPrepare struct {
	Root                  string             `json:"root"`
	Distribution          string             `json:"distribution"`
	Shard                 string             `json:"shard"`
	ClusterID             string             `json:"cluster_id"`
	ClusterIncarnation    string             `json:"cluster_incarnation"`
	TopologyRecoveryEpoch uint64             `json:"topology_recovery_epoch"`
	AllocationGeneration  uint64             `json:"allocation_generation"`
	ShardIncarnation      string             `json:"shard_incarnation"`
	GroupID               string             `json:"group_id"`
	MemberID              uint64             `json:"member_id"`
	StoreID               string             `json:"store_id"`
	Table                 string             `json:"table"`
	CreateTable           string             `json:"create_table"`
	Authority             bootstrapAuthority `json:"authority"`
	WAL                   bootstrapWAL       `json:"wal"`
	Apply                 bootstrapApply     `json:"apply"`
	Listeners             bootstrapListeners `json:"listeners"`
	TLS                   bootstrapTLS       `json:"tls"`
	AuthorizationPolicy   string             `json:"authorization_policy"`
	SplitControl          bootstrapSplit     `json:"split_control"`
	Members               []bootstrapMember  `json:"members"`
}

// bootstrapNodePrepare is the canonical physical-node input consumed by
// prepare-node-rf3. Kubernetes schedules one pod per role/member, so each
// document owns one role group while still publishing the node log and source
// identity atomically with that group.
type bootstrapNodePrepare struct {
	Root                 string                             `json:"root"`
	NodeLog              bootstrapNodeLog                   `json:"node_log"`
	CatalogGenesis       *bootstrapCatalogGenesis           `json:"catalog_genesis,omitempty"`
	CanonicalSourceSeeds []nodecontrol.BootstrapGatewaySeed `json:"canonical_source_seeds,omitempty"`
	Groups               []bootstrapPrepare                 `json:"groups"`
}

type bootstrapNodeLog struct {
	Format          uint16                     `json:"format"`
	Path            string                     `json:"path"`
	KeyID           string                     `json:"key_id"`
	WrappedKey      string                     `json:"wrapped_key,omitempty"`
	KeyMaterialPath string                     `json:"key_material_path"`
	Options         raftstore.NodeStoreOptions `json:"options"`
}

type bootstrapCatalogGenesis struct {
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

type bootstrapCatalogGenesisPlan struct {
	Format                     uint16 `json:"format"`
	CatalogPath                string `json:"catalog_path"`
	InitialNodeDirectoryPath   string `json:"initial_node_directory"`
	CatalogDigest              string `json:"catalog_digest"`
	InitialNodeDirectoryDigest string `json:"initial_node_directory_digest"`
	ConfigDigest               string `json:"config_digest"`
	CombinedDigest             string `json:"combined_digest"`
}
type bootstrapAuthority struct {
	ActivePolicyGeneration uint64 `json:"active_policy_generation"`
	ProtectionEpoch        uint64 `json:"protection_epoch"`
	OwnershipEpoch         uint64 `json:"ownership_epoch"`
	SchemaGeneration       uint64 `json:"schema_generation"`
	RoutingVersion         uint64 `json:"routing_version"`
	RouteGeneration        uint64 `json:"route_generation"`
}
type bootstrapWAL struct {
	KeyID           string `json:"key_id"`
	KeyMaterialPath string `json:"key_material_path"`
	WrappedKey      string `json:"wrapped_key"`
	MaxFileBytes    int64  `json:"max_file_bytes"`
	MaxRecordBytes  int    `json:"max_record_bytes"`
	MaxRecords      uint64 `json:"max_records"`
	MaxEntries      uint64 `json:"max_entries"`
	MaxLiveBytes    int64  `json:"max_live_bytes"`
}
type bootstrapApply struct {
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
type bootstrapListeners struct {
	Peer     string `json:"peer"`
	Native   string `json:"native"`
	Snapshot string `json:"snapshot"`
	Control  string `json:"control"`
}
type bootstrapPeerKey struct {
	NodeID    string `json:"node_id"`
	KeyDigest string `json:"key_digest"`
}
type bootstrapTLS struct {
	Certificate string             `json:"certificate"`
	Key         string             `json:"key"`
	Roots       string             `json:"roots"`
	IdentityOID string             `json:"identity_oid"`
	PeerKeys    []bootstrapPeerKey `json:"peer_keys"`
}
type bootstrapMember struct {
	MemberID    uint64 `json:"member_id"`
	NodeID      string `json:"node_id"`
	PeerAddress string `json:"peer_address"`
}
type bootstrapSplit struct {
	MaxRecords           int              `json:"max_records"`
	MaxFileBytes         int64            `json:"max_file_bytes"`
	Grants               []bootstrapGrant `json:"grants"`
	MaxChildOperations   int              `json:"max_child_operations"`
	StageCheckpointBytes uint64           `json:"stage_checkpoint_bytes"`
}
type bootstrapGrant struct {
	NodeID  string `json:"node_id"`
	Actions uint16 `json:"actions"`
}
type bootstrapPolicy struct {
	Generation uint64               `json:"generation"`
	Principals []bootstrapPrincipal `json:"principals"`
}
type bootstrapPrincipal struct {
	Node         string   `json:"node"`
	Capabilities []string `json:"capabilities"`
}

type bootstrapControl struct {
	Generation       uint64                   `json:"generation"`
	LocalGateway     bootstrapEndpoint        `json:"local_gateway"`
	TLS              bootstrapControlTLS      `json:"tls"`
	Bounds           bootstrapBounds          `json:"bounds"`
	ShardEndpoints   []bootstrapShardEndpoint `json:"shard_endpoints"`
	GatewayEndpoints []bootstrapEndpoint      `json:"gateway_endpoints"`
	Candidates       []bootstrapCandidate     `json:"candidates"`
	SplitSources     []struct{}               `json:"split_sources"`
}
type bootstrapEndpoint struct {
	Node           string `json:"node"`
	Incarnation    uint64 `json:"incarnation"`
	ControlAddress string `json:"control_address"`
}
type bootstrapControlTLS struct {
	Certificate         string `json:"certificate"`
	Key                 string `json:"key"`
	Roots               string `json:"roots"`
	IdentityOID         string `json:"identity_oid"`
	AuthorizationPolicy string `json:"authorization_policy"`
}
type bootstrapBounds struct {
	MaxConnections      uint32 `json:"max_connections"`
	MaxHandshakes       uint32 `json:"max_handshakes"`
	MaxConcurrentDrains uint32 `json:"max_concurrent_drains"`
	ControllerInterval  uint64 `json:"controller_interval_millis"`
	ReadTimeout         uint64 `json:"read_timeout_millis"`
	WriteTimeout        uint64 `json:"write_timeout_millis"`
}
type bootstrapShardEndpoint struct {
	Node                 string `json:"node"`
	ControlAddress       string `json:"control_address"`
	SplitSnapshotAddress string `json:"split_snapshot_address"`
}
type bootstrapCandidate struct {
	Member          uint64 `json:"member"`
	Node            string `json:"node"`
	Store           string `json:"store"`
	NodeIncarnation uint64 `json:"node_incarnation"`
	Endpoint        string `json:"endpoint"`
	Load            uint64 `json:"load"`
}
