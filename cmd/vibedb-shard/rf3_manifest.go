package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	protocol "github.com/thesyncim/vibedb/shardcontrol"
	"github.com/thesyncim/vibejson"
)

const (
	maxRF3ManifestBytes       = 16 << 20
	maxRF3ManifestStringBytes = 4 << 10
	rf3ManifestMembers        = 3
	maxRF3ManifestGroups      = 4096
)

var errInvalidRF3Manifest = errors.New("vibedb-shard: invalid RF3 manifest")

type rf3Manifest struct {
	promotedStart     bool
	promotionBase     string
	promotionGate     <-chan struct{}
	promotionAdvance  <-chan struct{}
	promotionManifest string
	promotionJobID    string
	NodeLog           *rf3NodeLogManifest
	// NodeIncarnation is explicit for grouped physical-node manifests. It is
	// mandatory for the empty-capacity form and never inferred from a group
	// roster.
	NodeIncarnation     uint64
	reloadPath          string
	reloadSignals       <-chan os.Signal
	credentialReload    bool // set by serving commands, never a file: SIGHUP renews TLS credentials
	Digest              [sha256.Size]byte
	WAL                 rf3ManifestWAL
	SQL                 rf3ManifestSQL
	Listeners           rf3ManifestListeners
	TLS                 rf3ManifestTLS
	AuthorizationPolicy string
	GatewaySeeds        []nodecontrol.BootstrapGatewaySeed
	// CanonicalSourceSeeds pins the physical shard-control listeners that can
	// publish the authority-backed frontend-drain cut before any gateway has
	// opened. They are deliberately separate from GatewaySeeds: a storage
	// certificate must never be treated as a gateway principal.
	CanonicalSourceSeeds []nodecontrol.BootstrapGatewaySeed
	ReplicaControl       rf3ManifestReplicaControl
	SplitControl         rf3ManifestSplitControl
	CatalogGenesis       *rf3CatalogGenesisConfig
	Gateway              *rf3ManifestGateway
	Route                rf3ManifestGroupRoute
	DevelopmentOnly      bool
	ReadAuthority        *rf3ManifestReadAuthority
	Members              [rf3ManifestMembers]rf3ManifestMember
	MemberCount          uint8
	EnrolledTarget       *rf3ManifestEnrolledTarget
	Groups               []rf3ManifestGroup
	PITR                 *rf3PITRConfig
	// ResourceGuard is the CLI-built process watermark bound to the native
	// service (and the embedded gateway in serve-node). Never persisted.
	ResourceGuard *resourceguard.Guard
	// MetricsHTTPListenAddress and Observability are CLI-built shard HTTP
	// observability and OTel tracing settings for standalone serve-rf3.
	// Never persisted.
	MetricsHTTPListenAddress string
	Observability            gatewayruntime.ObservabilityConfig
}

type rf3ManifestGroup struct {
	WAL            rf3ManifestWAL
	SQL            rf3ManifestSQL
	Route          rf3ManifestGroupRoute
	ChildRegistry  rf3ManifestSplitChildRegistry
	Members        [rf3ManifestMembers]rf3ManifestMember
	MemberCount    uint8
	EnrolledTarget *rf3ManifestEnrolledTarget
}

// rf3ManifestReadAuthority is the persisted, all-voter feature contract.
// The section is part of the strict startup manifest so a feature-aware
// binary cannot silently ignore an enabled authority policy. The restart
// marker is derived from the member root and is checked before Raft starts;
// deployment must keep older binaries from restoring pre-enrollment files.
type rf3ManifestReadAuthority struct {
	Enabled              bool                         `json:"enabled"`
	FeatureVersion       uint32                       `json:"feature_version"`
	PolicyVersion        uint32                       `json:"policy_version"`
	MaxGrantMillis       uint64                       `json:"max_grant_millis"`
	ClockRatePPM         uint32                       `json:"clock_rate_ppm"`
	RoundingMarginMillis uint64                       `json:"rounding_margin_millis"`
	Voters               []uint64                     `json:"voters"`
	Capabilities         []rf3ManifestVoterCapability `json:"capabilities"`
}

type rf3ManifestVoterCapability struct {
	MemberID      uint64 `json:"member_id"`
	PolicyVersion uint32 `json:"policy_version"`
	Enabled       bool   `json:"enabled"`
}

func (manifest rf3Manifest) groupBundles() []rf3ManifestGroup {
	// A node log makes the grouped grammar unambiguous, including the valid
	// empty-capacity form.  Legacy manifests have no NodeLog and retain their
	// single-group fallback for compatibility.
	if manifest.NodeLog != nil || len(manifest.Groups) != 0 {
		return manifest.Groups
	}
	return []rf3ManifestGroup{{WAL: manifest.WAL, SQL: manifest.SQL,
		Route: manifest.Route, ChildRegistry: manifest.SplitControl.ChildRegistry,
		Members: manifest.Members, MemberCount: uint8(len(manifest.memberRoster())),
		EnrolledTarget: manifest.EnrolledTarget}}
}

func (manifest rf3Manifest) withGroup(group rf3ManifestGroup) rf3Manifest {
	split := manifest.SplitControl
	split.ChildRegistry = group.ChildRegistry
	selected := rf3Manifest{NodeLog: manifest.NodeLog, NodeIncarnation: manifest.NodeIncarnation, Digest: manifest.Digest, WAL: group.WAL, SQL: group.SQL, Listeners: manifest.Listeners,
		TLS: manifest.TLS, AuthorizationPolicy: manifest.AuthorizationPolicy,
		GatewaySeeds:         append([]nodecontrol.BootstrapGatewaySeed(nil), manifest.GatewaySeeds...),
		CanonicalSourceSeeds: append([]nodecontrol.BootstrapGatewaySeed(nil), manifest.CanonicalSourceSeeds...),
		ReplicaControl:       manifest.ReplicaControl,
		SplitControl:         split, Route: group.Route,
		CatalogGenesis:  manifest.CatalogGenesis,
		Gateway:         manifest.Gateway,
		DevelopmentOnly: manifest.DevelopmentOnly, ReadAuthority: manifest.ReadAuthority, Members: group.Members,
		MemberCount: group.MemberCount, EnrolledTarget: group.EnrolledTarget}
	if manifest.NodeLog != nil {
		selected.Groups = []rf3ManifestGroup{group}
	}
	return selected
}

type rf3ManifestSplitControl struct {
	JournalPath   string
	MaxRecords    int
	MaxFileBytes  int64
	Grants        []protocol.ActionGrant
	MaxOperations int
	ChildRegistry rf3ManifestSplitChildRegistry
}

func (control rf3ManifestSplitControl) operationLimit() int {
	if control.MaxOperations != 0 {
		return control.MaxOperations
	}
	return control.ChildRegistry.MaxOperations
}

type rf3ManifestGroupRoute struct {
	Group                raftmember.GroupKey
	Distribution         string
	Shard                string
	AllocationGeneration uint64
	MemberID             uint64
	StoreID              [16]byte
	MemberRoot           string
	SplitRuntimeRoot     string
	MembershipGrantPath  string
}

func (manifest rf3Manifest) memberRoster() []rf3ManifestMember {
	count := manifest.MemberCount
	if count == 0 {
		// In-memory RF3 fixtures and callers predating the explicit count always
		// own the full fixed roster. Parsed manifests never rely on this fallback.
		count = rf3ManifestMembers
	}
	return manifest.Members[:count]
}

// rf3ManifestReplicaControl fixes every local disk and memory bound used by
// replica movement. Source fields are retained even before a target is
// enrolled so provisioning does not rewrite the control grammar mid-move.
type rf3ManifestReplicaControl struct {
	ActionJournalPath      string
	MaxActionRecords       int
	SourceDataRoot         string
	SourceJournalPath      string
	MaxSourceRecords       int
	SourceRepositoryPath   string
	MaxSourceArtifacts     int
	MaxSourceArtifactBytes uint64
	MaxSourceDiskBytes     uint64
	SourceChunkBytes       uint32
	MaxSourceConcurrent    int
	Migration              rf3ManifestMigrationBudget
}

// rf3ManifestMigrationBudget is the canonical wire representation of the
// node-wide transfer budget. It intentionally lives below replica_control so
// a grouped RF3 manifest has exactly one copy for the physical node rather
// than one allocation per group.
type rf3ManifestMigrationBudget struct {
	MaxActive      int                  `json:"max_active"`
	CPU            rf3ManifestRateLimit `json:"cpu"`
	DiskRead       rf3ManifestRateLimit `json:"disk_read"`
	DiskWrite      rf3ManifestRateLimit `json:"disk_write"`
	NetworkSend    rf3ManifestRateLimit `json:"network_send"`
	NetworkReceive rf3ManifestRateLimit `json:"network_receive"`
}

type rf3ManifestRateLimit struct {
	BytesPerSecond uint64 `json:"bytes_per_second"`
	BurstBytes     uint64 `json:"burst_bytes"`
}

func defaultRF3ManifestMigrationBudget() rf3ManifestMigrationBudget {
	return rf3ManifestMigrationBudgetFromConfig(migrationbudget.DefaultConfig())
}

func rf3ManifestMigrationBudgetFromConfig(config migrationbudget.Config) rf3ManifestMigrationBudget {
	return rf3ManifestMigrationBudget{
		MaxActive:      config.MaxActive,
		CPU:            rf3ManifestRateLimit{BytesPerSecond: config.CPU.BytesPerSecond, BurstBytes: config.CPU.BurstBytes},
		DiskRead:       rf3ManifestRateLimit{BytesPerSecond: config.DiskRead.BytesPerSecond, BurstBytes: config.DiskRead.BurstBytes},
		DiskWrite:      rf3ManifestRateLimit{BytesPerSecond: config.DiskWrite.BytesPerSecond, BurstBytes: config.DiskWrite.BurstBytes},
		NetworkSend:    rf3ManifestRateLimit{BytesPerSecond: config.NetworkSend.BytesPerSecond, BurstBytes: config.NetworkSend.BurstBytes},
		NetworkReceive: rf3ManifestRateLimit{BytesPerSecond: config.NetworkReceive.BytesPerSecond, BurstBytes: config.NetworkReceive.BurstBytes},
	}
}

func (budget rf3ManifestMigrationBudget) config() migrationbudget.Config {
	return migrationbudget.Config{
		MaxActive:      budget.MaxActive,
		CPU:            migrationbudget.RateLimit{BytesPerSecond: budget.CPU.BytesPerSecond, BurstBytes: budget.CPU.BurstBytes},
		DiskRead:       migrationbudget.RateLimit{BytesPerSecond: budget.DiskRead.BytesPerSecond, BurstBytes: budget.DiskRead.BurstBytes},
		DiskWrite:      migrationbudget.RateLimit{BytesPerSecond: budget.DiskWrite.BytesPerSecond, BurstBytes: budget.DiskWrite.BurstBytes},
		NetworkSend:    migrationbudget.RateLimit{BytesPerSecond: budget.NetworkSend.BytesPerSecond, BurstBytes: budget.NetworkSend.BurstBytes},
		NetworkReceive: migrationbudget.RateLimit{BytesPerSecond: budget.NetworkReceive.BytesPerSecond, BurstBytes: budget.NetworkReceive.BurstBytes},
	}
}

type rf3ManifestWAL struct {
	Path            string
	KeyID           string
	KeyMaterialPath string
	Options         raftstore.Options
}

type rf3ManifestSQL struct {
	Path              string
	IdentityPath      string
	ApplyIdentityPath string
}

type rf3ManifestListeners struct {
	Peer     string `json:"peer"`
	Native   string `json:"native"`
	Snapshot string `json:"snapshot"`
	Control  string `json:"control"`
}

type rf3ManifestTLS struct {
	Certificate string               `json:"certificate"`
	Key         string               `json:"key"`
	Roots       string               `json:"roots"`
	IdentityOID string               `json:"identity_oid"`
	PeerKeys    []rf3ManifestPeerKey `json:"peer_keys,omitempty"`
}

type rf3ManifestMember struct {
	MemberID      uint64
	NodeID        rafttransport.NodeID
	PeerAddress   string
	StoreID       [16]byte
	NativeAddress string
}

// rf3ManifestEnrolledTarget is the one replacement identity provisioning has
// enrolled beside the stable serving RF3. Keeping it separate from Members is
// intentional: merely retaining this descriptor must not make the target a
// voter, a transport member, or a data-serving endpoint.
type rf3ManifestEnrolledTarget struct {
	MemberID        uint64
	NodeID          rafttransport.NodeID
	StoreID         [16]byte
	NodeIncarnation uint64
	PeerAddress     string
	NativeAddress   string
	SnapshotAddress string
	ControlAddress  string
}

// loadRF3Manifest reads one exact, bounded startup manifest. The grammar is
// deliberately order-sensitive: accepting aliases, reordered members, or
// escaped field names would give provisioning systems more than one spelling
// for the same serving authority.
func loadRF3Manifest(path string) (rf3Manifest, error) {
	data, err := readRF3ManifestFile(path)
	if err != nil {
		return rf3Manifest{}, err
	}
	return parseRF3Manifest(data)
}

func readRF3ManifestFile(path string) ([]byte, error) {
	if path == "" {
		return nil, errInvalidRF3Manifest
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.Join(errInvalidRF3Manifest, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() <= 0 || info.Size() > maxRF3ManifestBytes {
		return nil, errors.Join(errInvalidRF3Manifest, err)
	}
	data := make([]byte, int(info.Size()))
	if _, err := io.ReadFull(file, data); err != nil {
		return nil, errors.Join(errInvalidRF3Manifest, err)
	}
	var trailing [1]byte
	if count, readErr := file.Read(trailing[:]); count != 0 || !errors.Is(readErr, io.EOF) {
		return nil, errInvalidRF3Manifest
	}
	return data, nil
}

func parseRF3Manifest(data []byte) (rf3Manifest, error) {
	if len(data) == 0 || len(data) > maxRF3ManifestBytes {
		return rf3Manifest{}, errInvalidRF3Manifest
	}
	document, err := vibejson.ParseOptions(data, vibejson.Options{ZeroCopy: true, MaxDepth: 7})
	if err != nil {
		return rf3Manifest{}, errors.Join(errInvalidRF3Manifest, err)
	}
	fields, ok := document.Node().ObjectIter()
	if !ok {
		return rf3Manifest{}, errInvalidRF3Manifest
	}
	var manifest rf3Manifest
	if err := manifest.parseFields(&fields); err != nil {
		return rf3Manifest{}, err
	}
	manifest.Digest = sha256.Sum256(data)
	return manifest, nil
}

// An optional field can only appear in its canonical position. Advance the
// caller's iterator only on an exact match, including the raw key spelling.
func takeRF3Field(fields *vibejson.ObjectIter, canonical string) (vibejson.Node, bool) {
	lookahead := *fields
	node, err := nextRF3Field(&lookahead, canonical)
	if err == nil {
		*fields = lookahead
	}
	return node, err == nil
}

func (manifest *rf3Manifest) parseFields(fields *vibejson.ObjectIter) error {
	var err error
	if node, ok := takeRF3Field(fields, `"node_log"`); ok {
		if manifest.NodeLog, err = parseRF3NodeLogManifest(node); err != nil {
			return err
		}
		if node, ok := takeRF3Field(fields, `"node_incarnation"`); ok {
			if manifest.NodeIncarnation, err = rf3ManifestPositiveUint64(node); err != nil {
				return errInvalidRF3Manifest
			}
		}
	}

	// A single-group manifest puts storage before the shared service
	// settings. Grouped manifests put it inside each group at the end.
	wal, single := takeRF3Field(fields, `"wal"`)
	if single {
		var group rf3ManifestGroup
		if err := group.parseStorage(fields, wal); err != nil {
			return err
		}
		manifest.WAL, manifest.SQL, manifest.Route = group.WAL, group.SQL, group.Route
	}
	node, err := nextRF3Field(fields, `"listeners"`)
	if err != nil {
		return err
	}
	if manifest.Listeners, err = parseRF3ManifestListeners(node); err != nil {
		return err
	}
	node, err = nextRF3Field(fields, `"tls"`)
	if err != nil {
		return err
	}
	if manifest.TLS, err = parseRF3ManifestTLS(node); err != nil {
		return err
	}
	node, err = nextRF3Field(fields, `"authorization_policy"`)
	if err != nil {
		return err
	}
	if manifest.AuthorizationPolicy, err = rf3ManifestString(node, maxRF3ManifestStringBytes); err != nil {
		return err
	}
	if !single {
		if node, ok := takeRF3Field(fields, `"bootstrap_gateway_seeds"`); ok {
			if manifest.GatewaySeeds, err = parseRF3BootstrapGatewaySeeds(node); err != nil {
				return err
			}
		}
		if node, ok := takeRF3Field(fields, `"canonical_source_seeds"`); ok {
			if manifest.CanonicalSourceSeeds, err = parseRF3BootstrapGatewaySeeds(node); err != nil {
				return err
			}
		}
	}
	node, err = nextRF3Field(fields, `"replica_control"`)
	if err != nil {
		return err
	}
	if manifest.ReplicaControl, err = parseRF3ManifestReplicaControl(node); err != nil {
		return err
	}
	node, err = nextRF3Field(fields, `"split_control"`)
	if err != nil {
		return err
	}
	if manifest.SplitControl, err = parseRF3ManifestSplitControl(node, !single); err != nil {
		return err
	}
	if single && manifest.SplitControl.ChildRegistry.Root != filepath.Join(manifest.Route.MemberRoot, "split-children") {
		return errInvalidRF3Manifest
	}
	if node, ok := takeRF3Field(fields, `"catalog_genesis"`); ok {
		if manifest.CatalogGenesis, err = parseRF3ManifestCatalogGenesis(node); err != nil {
			return err
		}
	}
	if node, ok := takeRF3Field(fields, `"read_authority"`); ok {
		if manifest.ReadAuthority, err = parseRF3ManifestReadAuthority(node); err != nil {
			return err
		}
	}
	if single {
		return manifest.parseSingleRoster(fields)
	}
	return manifest.parseGroups(fields)
}

func (manifest *rf3Manifest) parseGroups(fields *vibejson.ObjectIter) error {
	var err error
	if node, ok := takeRF3Field(fields, `"gateway"`); ok {
		if manifest.Gateway, err = parseRF3ManifestGateway(node); err != nil {
			return err
		}
	}
	node, err := nextRF3Field(fields, `"groups"`)
	if err != nil {
		return err
	}
	if manifest.Groups, err = parseRF3ManifestGroups(node, manifest.NodeLog); err != nil {
		return err
	}
	if len(manifest.Groups) == 0 && (manifest.NodeIncarnation == 0 || len(manifest.GatewaySeeds) == 0) {
		return errInvalidRF3Manifest
	}
	// Grouped production publications that name a node log must also name
	// the physical incarnation. Grouped fixtures without a node log remain
	// the explicit nonmanaged form used by per-group WAL serving.
	if manifest.NodeLog != nil && manifest.NodeIncarnation == 0 {
		return errInvalidRF3Manifest
	}
	if manifest.NodeIncarnation == 0 &&
		(len(manifest.GatewaySeeds) != 0 || len(manifest.CanonicalSourceSeeds) != 0) {
		return errInvalidRF3Manifest
	}
	if err := validateRF3ReadAuthority(manifest.ReadAuthority, manifest.Groups, false); err != nil {
		return err
	}
	controlPaths := [...]string{
		manifest.ReplicaControl.ActionJournalPath, manifest.ReplicaControl.SourceJournalPath,
		manifest.ReplicaControl.SourceRepositoryPath, manifest.SplitControl.JournalPath,
	}
	for _, group := range manifest.Groups {
		if group.ChildRegistry.MaxOperations > manifest.SplitControl.MaxOperations {
			return errInvalidRF3Manifest
		}
		for _, path := range [...]string{group.WAL.Path, group.WAL.KeyMaterialPath, group.SQL.Path, group.SQL.IdentityPath, group.SQL.ApplyIdentityPath,
			group.ChildRegistry.Root, group.ChildRegistry.StaticBootstrapPath} {
			for _, control := range controlPaths {
				if path == control {
					return errInvalidRF3Manifest
				}
			}
		}
	}
	if _, _, extra := fields.Next(); extra {
		return errInvalidRF3Manifest
	}
	return nil
}

func (manifest *rf3Manifest) parseSingleRoster(fields *vibejson.ObjectIter) error {
	if node, ok := takeRF3Field(fields, `"development_only"`); ok {
		if development, ok := node.Bool(); !ok || !development {
			return errInvalidRF3Manifest
		}
		manifest.DevelopmentOnly = true
	}
	node, err := nextRF3Field(fields, `"members"`)
	if err != nil {
		return err
	}
	if manifest.Members, manifest.MemberCount, err = parseRF3ManifestMembers(node, manifest.DevelopmentOnly); err != nil {
		return err
	}
	roster := []rf3ManifestGroup{{Members: manifest.Members, MemberCount: manifest.MemberCount}}
	if err := validateRF3ReadAuthority(manifest.ReadAuthority, roster, manifest.DevelopmentOnly); err != nil {
		return err
	}
	if node, ok := takeRF3Field(fields, `"enrolled_target"`); ok {
		if manifest.DevelopmentOnly {
			return errInvalidRF3Manifest
		}
		target, err := parseRF3ManifestEnrolledTarget(node, manifest.memberRoster())
		if err != nil {
			return err
		}
		manifest.EnrolledTarget = &target
	}
	if _, _, extra := fields.Next(); extra {
		return errInvalidRF3Manifest
	}
	if err := validateRF3ManifestGroupRoute(rf3ManifestGroup{
		WAL: manifest.WAL, SQL: manifest.SQL, Route: manifest.Route,
		Members: manifest.Members, MemberCount: manifest.MemberCount,
		EnrolledTarget: manifest.EnrolledTarget,
	}); err != nil {
		return err
	}
	if !manifest.DevelopmentOnly || manifest.SplitControl.ChildRegistry.MemberCount != rf3ManifestMembers {
		return validateRF3SplitChildRegistryRoster(manifest.SplitControl.ChildRegistry, roster)
	}
	return nil
}

func nextRF3Field(fields *vibejson.ObjectIter, canonical string) (vibejson.Node, error) {
	key, value, ok := fields.Next()
	if !ok || !bytes.Equal(key.Raw().Bytes(), []byte(canonical)) {
		return vibejson.Node{}, errInvalidRF3Manifest
	}
	return value, nil
}

func rf3ManifestString(node vibejson.Node, maximum int) (string, error) {
	value, err := rf3ManifestOptionalString(node, maximum)
	if err != nil || value == "" {
		return "", errInvalidRF3Manifest
	}
	return value, nil
}

func rf3ManifestOptionalString(node vibejson.Node, maximum int) (string, error) {
	value, ok := node.StringBytes()
	if !ok || len(value) > maximum || bytes.IndexByte(value, 0) >= 0 {
		return "", errInvalidRF3Manifest
	}
	return string(value), nil
}

func rf3ManifestPositiveUint64(node vibejson.Node) (uint64, error) {
	value, ok := node.Uint64()
	if !ok || value == 0 {
		return 0, errInvalidRF3Manifest
	}
	return value, nil
}

func rf3ManifestPositiveInt64(node vibejson.Node) (int64, error) {
	value, err := rf3ManifestPositiveUint64(node)
	if err != nil || value > math.MaxInt64 {
		return 0, errInvalidRF3Manifest
	}
	return int64(value), nil
}

func rf3ManifestPositiveInt(node vibejson.Node) (int, error) {
	value, err := rf3ManifestPositiveUint64(node)
	if err != nil || value > uint64(math.MaxInt) {
		return 0, errInvalidRF3Manifest
	}
	return int(value), nil
}

func rf3ManifestNodeID(node vibejson.Node) (rafttransport.NodeID, error) {
	var result rafttransport.NodeID
	raw := node.Raw().Bytes()
	if len(raw) != 2+hex.EncodedLen(len(result)) || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return result, errInvalidRF3Manifest
	}
	encoded := raw[1 : len(raw)-1]
	for _, character := range encoded {
		if character >= '0' && character <= '9' || character >= 'a' && character <= 'f' {
			continue
		}
		return rafttransport.NodeID{}, errInvalidRF3Manifest
	}
	if _, err := hex.Decode(result[:], encoded); err != nil || result == (rafttransport.NodeID{}) {
		return rafttransport.NodeID{}, errInvalidRF3Manifest
	}
	return result, nil
}

type rf3ManifestPeerKey struct {
	NodeID    string `json:"node_id"`
	KeyDigest string `json:"key_digest"`
}

func (profile rf3ManifestTLS) equal(other rf3ManifestTLS) bool {
	return profile.Certificate == other.Certificate && profile.Key == other.Key && profile.Roots == other.Roots && profile.IdentityOID == other.IdentityOID && slices.Equal(profile.PeerKeys, other.PeerKeys)
}
