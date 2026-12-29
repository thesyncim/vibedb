package main

import (
	"bytes"
	"encoding/hex"
	"math"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/cmd/internal/rf3spec"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibejson"
)

type rf3ServeNodeRuntimeOps struct {
	MetricsHTTPListenAddress          string
	FrontendDrainGracePeriod          time.Duration
	MaxMemoryBytes                    uint64
	MinFreeDiskBytes                  uint64
	DiskWatermarkPath                 string
	DiskSoftPressurePct               int
	DiskHardReservePct                int
	DiskMinFreeBytes                  uint64
	SlowQueryThreshold                time.Duration
	Observability                     gatewayruntime.ObservabilityConfig
	ControllerLeaseDir                string
	ControllerLeaseKey                string
	ControllerLeaseTTL                time.Duration
	DistributedTxnIdleTimeout         time.Duration
	PGIdleInTransactionSessionTimeout time.Duration
	PGStatementTimeout                time.Duration
}

// rf3ManifestGateway is the persisted, serializable part of one embedded
// frontend. Runtime interfaces, listeners and transports are deliberately
// excluded: serve-node constructs those only after the node owners have
// started. The gateway has its own TLS principal and durable identity paths;
// it never reuses the node log or storage TLS identity.
type rf3ManifestGateway struct {
	CatalogPath                 string                   `json:"catalog_path"`
	CatalogRouteSeedPath        string                   `json:"catalog_route_seed_path"`
	CatalogBootstrapIfMissing   bool                     `json:"catalog_bootstrap_if_missing"`
	CatalogRelation             uint64                   `json:"catalog_relation"`
	CatalogAttempts             uint64                   `json:"catalog_attempts"`
	CatalogAttemptTimeoutMillis uint64                   `json:"catalog_attempt_timeout_millis"`
	CatalogSessionLeaseMillis   uint64                   `json:"catalog_session_lease_millis"`
	CatalogSessionJournal       string                   `json:"catalog_session_journal"`
	CatalogClientID             string                   `json:"catalog_client_id"`
	CatalogRetryHome            string                   `json:"catalog_retry_home"`
	DurableAckKeyPath           string                   `json:"durable_ack_key"`
	ListenAddress               string                   `json:"listen"`
	PGListenAddress             string                   `json:"pg_listen"`
	PGDDLSocket                 string                   `json:"pg_ddl_socket"`
	TLS                         rf3ManifestTLS           `json:"tls"`
	TLSHandshakeTimeoutMillis   uint64                   `json:"tls_handshake_timeout_millis"`
	AuthorizationPolicy         string                   `json:"authorization_policy"`
	ShardPeers                  []rf3ManifestGatewayPeer `json:"shard_peers"`
	MaxConnections              uint64                   `json:"max_connections"`
	MaxHandshakes               uint64                   `json:"max_handshakes"`
	MaxShardConnections         uint64                   `json:"max_shard_connections"`
	MaxShardHandshakes          uint64                   `json:"max_shard_handshakes"`
	MaxNativeReadConcurrency    uint64                   `json:"max_native_read_concurrency"`
	MaxNativeReadBytes          uint64                   `json:"max_native_read_bytes"`
	MaxNativeScatterConcurrency uint64                   `json:"max_native_scatter_concurrency"`
	TableCatalogs               []string                 `json:"table_catalogs"`
	TableCatalogsPath           string                   `json:"table_catalogs_path"`
	RuntimeOps                  rf3ServeNodeRuntimeOps   `json:"-"`
	HotShardCapacityPath        string                   `json:"hot_shard_capacity"`
	HotShardIntervalMillis      uint64                   `json:"hot_shard_interval_millis"`
	ReplicaControlManifestPath  string                   `json:"replica_control_manifest"`
	ControlParticipantOnly      bool                     `json:"control_participant_only"`
	DDLOwnerAddress             string                   `json:"ddl_owner_address"`
	DDLOwnerNode                string                   `json:"ddl_owner_node"`
	BackupRepositoryPath        string                   `json:"backup_repository"`
	BackupMaxBackups            uint64                   `json:"backup_max_backups"`
	BackupMaxArtifacts          uint64                   `json:"backup_max_artifacts"`
	BackupMaxArtifactBytes      uint64                   `json:"backup_max_artifact_bytes"`
	BackupMaxDiskBytes          uint64                   `json:"backup_max_disk_bytes"`
	ControllerIntervalMillis    uint64                   `json:"controller_interval_millis"`
	SchemaRolloutPlan           string                   `json:"schema_rollout_plan"`
	SchemaRolloutOnce           bool                     `json:"schema_rollout_once"`
	InitialNodeDirectoryPath    string                   `json:"initial_node_directory"`
}

type rf3ManifestGatewayPeer = rf3spec.GatewayPeer

func parseRF3ManifestGateway(node vibejson.Node) (*rf3ManifestGateway, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return nil, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := new(rf3ManifestGateway)
	const maxMillis = uint64(math.MaxInt64 / 1_000_000)
	maxInt := uint64(^uint(0) >> 1)

	r.CatalogPath = o.absPath(`"catalog_path"`, false)
	r.CatalogRouteSeedPath = o.absPath(`"catalog_route_seed_path"`, false)
	r.CatalogBootstrapIfMissing = o.bool(`"catalog_bootstrap_if_missing"`)
	r.CatalogRelation = o.u64(`"catalog_relation"`, 1, math.MaxUint16)
	r.CatalogAttempts = o.u64(`"catalog_attempts"`, 1, math.MaxInt)
	r.CatalogAttemptTimeoutMillis = o.u64(`"catalog_attempt_timeout_millis"`, 1, maxMillis)
	r.CatalogSessionLeaseMillis = o.u64(`"catalog_session_lease_millis"`, 1, maxMillis)
	r.CatalogSessionJournal = o.absPath(`"catalog_session_journal"`, false)
	r.CatalogClientID = o.hexStr(`"catalog_client_id"`, 16, false)
	r.CatalogRetryHome = o.hexStr(`"catalog_retry_home"`, 8, false)
	r.DurableAckKeyPath = o.absPath(`"durable_ack_key"`, false)
	r.ListenAddress = o.str(`"listen"`, maxRF3ManifestStringBytes)
	r.PGListenAddress = o.optStr(`"pg_listen"`, maxRF3ManifestStringBytes)
	r.PGDDLSocket = o.absPath(`"pg_ddl_socket"`, true)
	if v := o.next(`"tls"`); o.err == nil {
		r.TLS, o.err = parseRF3ManifestTLS(v)
	}
	r.TLSHandshakeTimeoutMillis = o.u64(`"tls_handshake_timeout_millis"`, 0, maxMillis)
	r.AuthorizationPolicy = o.absPath(`"authorization_policy"`, false)
	if v := o.next(`"shard_peers"`); o.err == nil {
		r.ShardPeers, o.err = parseRF3ManifestGatewayPeers(v)
	}
	r.MaxConnections = o.u64(`"max_connections"`, 0, maxInt)
	r.MaxHandshakes = o.u64(`"max_handshakes"`, 0, maxInt)
	r.MaxShardConnections = o.u64(`"max_shard_connections"`, 0, maxInt)
	r.MaxShardHandshakes = o.u64(`"max_shard_handshakes"`, 0, maxInt)
	r.MaxNativeReadConcurrency = o.u64(`"max_native_read_concurrency"`, 0, maxInt)
	r.MaxNativeReadBytes = o.u64(`"max_native_read_bytes"`, 0, math.MaxUint64)
	r.MaxNativeScatterConcurrency = o.u64(`"max_native_scatter_concurrency"`, 0, maxInt)
	if v := o.next(`"table_catalogs"`); o.err == nil {
		r.TableCatalogs, o.err = parseRF3ManifestGatewayPaths(v, maxRF3ManifestGroups)
	}
	r.TableCatalogsPath = o.absPath(`"table_catalogs_path"`, true)
	r.HotShardCapacityPath = o.absPath(`"hot_shard_capacity"`, true)
	r.HotShardIntervalMillis = o.u64(`"hot_shard_interval_millis"`, 0, maxMillis)
	r.ReplicaControlManifestPath = o.absPath(`"replica_control_manifest"`, true)
	r.ControlParticipantOnly = o.bool(`"control_participant_only"`)
	r.DDLOwnerAddress = o.optStr(`"ddl_owner_address"`, maxRF3ManifestStringBytes)
	r.DDLOwnerNode = o.optStr(`"ddl_owner_node"`, 32)
	r.BackupRepositoryPath = o.absPath(`"backup_repository"`, true)
	r.BackupMaxBackups = o.u64(`"backup_max_backups"`, 0, maxInt)
	r.BackupMaxArtifacts = o.u64(`"backup_max_artifacts"`, 0, maxInt)
	r.BackupMaxArtifactBytes = o.u64(`"backup_max_artifact_bytes"`, 0, maxInt)
	r.BackupMaxDiskBytes = o.u64(`"backup_max_disk_bytes"`, 0, maxInt)
	r.ControllerIntervalMillis = o.u64(`"controller_interval_millis"`, 0, min(maxInt, maxMillis))
	r.SchemaRolloutPlan = o.absPath(`"schema_rollout_plan"`, true)
	r.SchemaRolloutOnce = o.bool(`"schema_rollout_once"`)
	r.InitialNodeDirectoryPath = o.absPath(`"initial_node_directory"`, true)
	if err := o.end(); err != nil {
		return nil, err
	}
	if r.DDLOwnerAddress != "" || r.DDLOwnerNode != "" {
		if !r.ControlParticipantOnly || r.PGListenAddress == "" ||
			validateRF3Address(r.DDLOwnerAddress, false) != nil {
			return nil, errInvalidRF3Manifest
		}
		if _, valid := rf3GatewayNodeID(r.DDLOwnerNode); !valid {
			return nil, errInvalidRF3Manifest
		}
	} else if r.ControlParticipantOnly && r.PGListenAddress != "" {
		return nil, errInvalidRF3Manifest
	}
	if !distinctStrings(r.CatalogPath, r.CatalogRouteSeedPath, r.CatalogSessionJournal, r.DurableAckKeyPath) {
		return nil, errInvalidRF3Manifest
	}
	return r, nil
}

func distinctStrings(values ...string) bool {
	for i := range values {
		for j := range i {
			if values[i] == values[j] {
				return false
			}
		}
	}
	return true
}

func parseRF3ManifestGatewayPeers(node vibejson.Node) ([]rf3ManifestGatewayPeer, error) {
	count, ok := node.ArrayLen()
	if !ok || count > maxRF3ManifestGroups*rf3ManifestMembers {
		return nil, errInvalidRF3Manifest
	}
	iter, _ := node.ArrayIter()
	result := make([]rf3ManifestGatewayPeer, 0, count)
	var nodes, addresses bytemap.Set
	nodes.Reserve(count)
	addresses.Reserve(count)
	for range count {
		value, present := iter.Next()
		fields, objOK := value.ObjectIter()
		if !present || !objOK {
			return nil, errInvalidRF3Manifest
		}
		o := newRF3Obj(&fields)
		address := o.str(`"address"`, maxRF3ManifestStringBytes)
		nodeID := o.nodeID(`"node_id"`)
		if err := o.end(); err != nil || validateRF3Address(address, false) != nil {
			return nil, errInvalidRF3Manifest
		}
		nodeText := hex.EncodeToString(nodeID[:])
		if !nodes.AddString(nodeText) || !addresses.AddString(address) {
			return nil, errInvalidRF3Manifest
		}
		result = append(result, rf3ManifestGatewayPeer{Address: address, NodeID: nodeText})
	}
	if _, extra := iter.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	return result, nil
}

func parseRF3ManifestGatewayPaths(node vibejson.Node, maximum int) ([]string, error) {
	count, ok := node.ArrayLen()
	if !ok || count > maximum {
		return nil, errInvalidRF3Manifest
	}
	iter, _ := node.ArrayIter()
	result := make([]string, 0, count)
	for range count {
		value, present := iter.Next()
		if !present {
			return nil, errInvalidRF3Manifest
		}
		path, err := rf3ManifestAbsolutePath(value, false)
		if err != nil {
			return nil, err
		}
		result = append(result, path)
	}
	if _, extra := iter.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	return result, nil
}

func rf3ManifestAbsolutePath(node vibejson.Node, optional bool) (string, error) {
	raw, ok := node.StringBytes()
	if !ok {
		return "", errInvalidRF3Manifest
	}
	if len(raw) == 0 {
		if optional {
			return "", nil
		}
		return "", errInvalidRF3Manifest
	}
	value, err := rf3ManifestString(node, maxRF3ManifestStringBytes)
	if err != nil || !filepath.IsAbs(value) || filepath.Clean(value) != value || value == string(filepath.Separator) {
		return "", errInvalidRF3Manifest
	}
	return value, nil
}

func rf3ManifestHexString(node vibejson.Node, bytesCount int, allowZero bool) (string, error) {
	value, err := rf3ManifestString(node, bytesCount*2)
	if err != nil || len(value) != bytesCount*2 || strings.ToLower(value) != value {
		return "", errInvalidRF3Manifest
	}
	decoded, err := hex.DecodeString(value)
	if err != nil || (!allowZero && bytes.Equal(decoded, make([]byte, bytesCount))) {
		return "", errInvalidRF3Manifest
	}
	return value, nil
}
