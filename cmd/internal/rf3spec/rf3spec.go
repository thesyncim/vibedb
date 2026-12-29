package rf3spec

type Listeners struct {
	Peer     string `json:"peer"`
	Native   string `json:"native"`
	Snapshot string `json:"snapshot"`
	Control  string `json:"control"`
}

type TLS struct {
	Certificate string `json:"certificate"`
	Key         string `json:"key"`
	Roots       string `json:"roots"`
	IdentityOID string `json:"identity_oid"`
}

type Authority struct {
	ActivePolicyGeneration uint64 `json:"active_policy_generation"`
	ProtectionEpoch        uint64 `json:"protection_epoch"`
	OwnershipEpoch         uint64 `json:"ownership_epoch"`
	SchemaGeneration       uint64 `json:"schema_generation"`
	RoutingVersion         uint64 `json:"routing_version"`
	RouteGeneration        uint64 `json:"route_generation"`
}

type WALBounds struct {
	MaxFileBytes   int64  `json:"max_file_bytes"`
	MaxRecordBytes int    `json:"max_record_bytes"`
	MaxRecords     uint64 `json:"max_records"`
	MaxEntries     uint64 `json:"max_entries"`
	MaxLiveBytes   int64  `json:"max_live_bytes"`
}

type Apply struct {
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

type ActionGrant struct {
	NodeID  string `json:"node_id"`
	Actions uint16 `json:"actions"`
}

type SplitControl struct {
	MaxRecords           int           `json:"max_records"`
	MaxFileBytes         int64         `json:"max_file_bytes"`
	Grants               []ActionGrant `json:"grants"`
	MaxChildOperations   int           `json:"max_child_operations"`
	StageCheckpointBytes uint64        `json:"stage_checkpoint_bytes"`
}

type Member struct {
	MemberID      uint64 `json:"member_id"`
	NodeID        string `json:"node_id"`
	PeerAddress   string `json:"peer_address"`
	StoreID       string `json:"store_id,omitempty"`
	NativeAddress string `json:"native_address,omitempty"`
}

type VoterCapability struct {
	MemberID      uint64 `json:"member_id"`
	PolicyVersion uint32 `json:"policy_version"`
	Enabled       bool   `json:"enabled"`
}

type ReadAuthority struct {
	Enabled              bool              `json:"enabled"`
	FeatureVersion       uint32            `json:"feature_version"`
	PolicyVersion        uint32            `json:"policy_version"`
	MaxGrantMillis       uint64            `json:"max_grant_millis"`
	ClockRatePPM         uint32            `json:"clock_rate_ppm"`
	RoundingMarginMillis uint64            `json:"rounding_margin_millis"`
	Voters               []uint64          `json:"voters"`
	Capabilities         []VoterCapability `json:"capabilities"`
}

type GatewayPeer struct {
	Address string `json:"address"`
	NodeID  string `json:"node_id"`
}

type RateLimit struct {
	BytesPerSecond uint64 `json:"bytes_per_second"`
	BurstBytes     uint64 `json:"burst_bytes"`
}

type MigrationBudget struct {
	MaxActive      int       `json:"max_active"`
	CPU            RateLimit `json:"cpu"`
	DiskRead       RateLimit `json:"disk_read"`
	DiskWrite      RateLimit `json:"disk_write"`
	NetworkSend    RateLimit `json:"network_send"`
	NetworkReceive RateLimit `json:"network_receive"`
}

type CatalogGenesisConfig struct {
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

type CatalogGenesisPlan struct {
	Format                     uint16 `json:"format"`
	CatalogPath                string `json:"catalog_path"`
	InitialNodeDirectoryPath   string `json:"initial_node_directory"`
	CatalogDigest              string `json:"catalog_digest"`
	InitialNodeDirectoryDigest string `json:"initial_node_directory_digest"`
	ConfigDigest               string `json:"config_digest"`
	CombinedDigest             string `json:"combined_digest"`
}
