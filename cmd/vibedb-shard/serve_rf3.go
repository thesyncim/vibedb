package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/serviceerrors"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/internal/splitartifact"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"google.golang.org/protobuf/proto"
)

const (
	rf3IdentityFileBytes                 = 256 << 10
	rf3TickInterval                      = 50 * time.Millisecond
	rf3DefaultWALGenerationIntervalTicks = uint64((10 * time.Minute) / rf3TickInterval)
	rf3NetworkTimeout                    = 10 * time.Second
	// rf3SnapshotBootstrapTimeout bounds learner snapshot dial/receive. Control
	// RPCs stay on rf3NetworkTimeout so a down peer cannot stall health rounds.
	rf3SnapshotBootstrapTimeout = 2 * time.Minute
	rf3RequestTimeout           = 15 * time.Second
	rf3StartupWriterLockWait    = 2 * time.Second
	rf3DefaultExecutionLanes    = 8
	rf3SchemaInstallRecords     = 256
	// Every admitted schema operation can own one immutable replica-local
	// bundle until its authenticated drain completes. Keep artifact and journal
	// cardinality equal; a smaller artifact directory would reject valid DDL
	// while the bounded durable operation journal still had capacity.
	rf3SchemaInstallArtifacts   = rf3SchemaInstallRecords
	rf3SchemaInstallDiskBytes   = 1 << 30
	rf3MinInboundStreams        = 256
	rf3MinTransportGlobalFrames = 4096
	rf3ControlMaxConnections    = 256
	rf3ControlMaxHandshakes     = 32
	rf3NativeMaxConnections     = 512
	rf3NativeMaxHandshakes      = 64
)

func rf3MaxInboundStreams(remotePeerCount int) int {
	return min(max(rf3MinInboundStreams, remotePeerCount*2), raftservice.AbsoluteMaxInboundPeerStreams)
}

// A variable keeps the production default immutable in behavior while letting
// the external command qualification compress ten-minute maintenance windows
// without adding a serving flag or environment-controlled production path.
var rf3WALGenerationIntervalTicks = rf3DefaultWALGenerationIntervalTicks

var errRF3Serving = errors.New("vibedb-shard: invalid RF3 serving configuration")

func rf3ControlNodes(policy *serviceauthz.Policy) []rafttransport.NodeID {
	if policy == nil {
		return nil
	}
	nodes := append(policy.NodesWith(serviceauthz.CapabilityMembership),
		policy.NodesWith(serviceauthz.CapabilitySchema)...)
	nodes = append(nodes, policy.NodesWith(serviceauthz.CapabilityTopology)...)
	nodes = append(nodes, policy.NodesWith(serviceauthz.CapabilityBackup)...)
	nodes = append(nodes, policy.NodesWith(serviceauthz.CapabilityRestoreActivate)...)
	slices.SortFunc(nodes, func(a, b rafttransport.NodeID) int { return bytes.Compare(a[:], b[:]) })
	return slices.Compact(nodes)
}

func rf3ReplicaObservationAuthorizer(registry *rafttransport.StaticRegistry, policy *serviceauthz.Policy) replicacontrol.AuthorizeFunc {
	return func(identity rafttransport.PeerIdentity, request replicacontrol.Request) bool {
		if registry == nil || policy == nil || identity.TrustDomain != registry.TrustDomain() ||
			policy.Check(identity.Node, serviceauthz.CapabilityMembership) != serviceauthz.DecisionAllow {
			return false
		}
		// The owner publishes adopted groups into this bounded registry. A
		// startup-only map permanently excludes live split children from health
		// observations; transport enrollment alone still grants no mutation.
		member, err := registry.LocalMember(request.Group)
		return err == nil && member != 0
	}
}

func runServeRF3(args []string) int {
	fs := flag.NewFlagSet("serve-rf3", flag.ContinueOnError)
	manifestPath := fs.String("manifest", "", "canonical prepared RF3 member manifest")
	reload := fs.Bool("reload-prepared-groups", false, "allow SIGHUP to append durably prepared groups from the same manifest")
	executionLanes := fs.Int("execution-lanes", rf3DefaultExecutionLanes, "power-of-two Raft execution lanes")
	metricsHTTPListen := fs.String("metrics-http-listen", "", "optional loopback HTTP observability listen address serving /healthz, /readyz, and Prometheus /metrics")
	resourceFlags := registerRF3ResourceFlags(fs)
	otelFlags := gatewayruntime.RegisterOTELFlags(fs, defaultShardOTLPServiceName)
	pitrFlags := registerPITRFlags(fs)
	if err := fs.Parse(args); err != nil || *manifestPath == "" || fs.NArg() != 0 ||
		!validRF3ExecutionLanes(*executionLanes) {
		usage()
		return 2
	}
	if err := resourceFlags.validate(); err != nil {
		fmt.Fprintf(os.Stderr, "error disk guard configuration: %v\n", err)
		return 2
	}
	otelCfg, err := otelFlags.Config()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error observability configuration: %v\n", err)
		return 2
	}
	pitrCfg, err := pitrFlags.config()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error PITR configuration: %v\n", err)
		return 2
	}
	if err := dbimage.CheckManifest(*manifestPath); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	manifest, err := loadRF3Manifest(*manifestPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error RF3 manifest: %v\n", err)
		return 2
	}
	manifest.PITR = pitrCfg
	manifest.MetricsHTTPListenAddress = *metricsHTTPListen
	manifest.Observability = otelCfg
	guard, _, _, err := resourceFlags.configureForManifest(*manifestPath, &manifest)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error resource guard configuration: %v\n", err)
		return 2
	}
	manifest.ResourceGuard = guard
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	stopReload := configureRF3ManifestReload(&manifest, *manifestPath, *reload)
	defer stopReload()
	manifest.credentialReload = true
	err = servePreparedRF3WithExecutionLanes(ctx, manifest, *executionLanes, net.Listen)
	if err = componentShutdownError(err, context.Cause(ctx)); err != nil {
		fmt.Fprintf(os.Stderr, "error serve RF3: %v\n", err)
		return 1
	}
	return 0
}

// configureRF3ManifestReload is shared by the standalone RF3 and physical
// node commands. The reload channel remains attached to the loaded manifest,
// so the serving loop can append prepared groups without changing process
// configuration. Call the returned cleanup function when the command exits.
func configureRF3ManifestReload(manifest *rf3Manifest, path string, enabled bool) func() {
	if manifest == nil || !enabled {
		return func() {}
	}
	changes := make(chan os.Signal, 1)
	signal.Notify(changes, syscall.SIGHUP)
	manifest.reloadPath, manifest.reloadSignals = path, changes
	return func() {
		signal.Stop(changes)
	}
}

// newRF3CredentialReloader binds the node profile and, for serve-node, the
// embedded gateway profile to their manifest files. Both are renewed in place
// together or not at all, and the pair must still satisfy the startup
// cross-trust checks of loadRF3EmbeddedGatewayCredentials.
func newRF3CredentialReloader(
	manifest rf3Manifest, nodeProfile, frontendProfile *rafttransport.PeerTLS,
) (*servicetls.CredentialReloader, error) {
	profiles := []servicetls.ReloadableProfile{{Name: "node", Profile: nodeProfile, Files: servicetls.ProfileFiles{
		Certificate: manifest.TLS.Certificate, Key: manifest.TLS.Key,
		Roots: manifest.TLS.Roots, IdentityOID: manifest.TLS.IdentityOID,
	}}}
	var validate func([]*rafttransport.PeerTLS) error
	if frontendProfile != nil {
		if manifest.Gateway == nil {
			return nil, errRF3Serving
		}
		encoded := manifest.Gateway.TLS
		profiles = append(profiles, servicetls.ReloadableProfile{Name: "gateway", Profile: frontendProfile, Files: servicetls.ProfileFiles{
			Certificate: encoded.Certificate, Key: encoded.Key, Roots: encoded.Roots, IdentityOID: encoded.IdentityOID,
		}})
		validate = func(candidates []*rafttransport.PeerTLS) error {
			node, gateway := candidates[0], candidates[1]
			if err := node.ValidatePeerProfile(gateway); err != nil {
				return fmt.Errorf("storage does not trust embedded gateway: %w", err)
			}
			if err := gateway.ValidatePeerProfile(node); err != nil {
				return fmt.Errorf("embedded gateway does not trust storage: %w", err)
			}
			return nil
		}
	}
	return servicetls.NewCredentialReloader(profiles, validate, time.Now)
}

func logRF3CredentialReload(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
}

func rf3ServiceDirectoryRefreshConfigured(manifest rf3Manifest, embeddedGateway bool) bool {
	if len(manifest.CanonicalSourceSeeds) == 0 && len(manifest.GatewaySeeds) == 0 {
		return false
	}
	return embeddedGateway || manifest.NodeLog != nil
}

// servePreparedRF3 opens only previously prepared durable artifacts. It never
// creates a WAL, SQL root, apply namespace, identity, or bootstrap authority.
func servePreparedRF3(parent context.Context, manifest rf3Manifest) error {
	return servePreparedRF3WithExecutionLanes(parent, manifest, rf3DefaultExecutionLanes, net.Listen)
}

type rf3ListenFunc func(network, address string) (net.Listener, error)

type preparedRF3Group struct {
	manifest           rf3Manifest
	base               sqldriver.ReplicatedShardStoreIdentity
	applyIdentity      sqldriver.ReplicatedApplyIdentity
	key                raftstore.Key
	wal                *raftstore.Store
	nodeLog            *raftstore.GroupView
	nodeOwner          *rf3NodeOwner
	database           *sqldriver.Database
	apply              *sqldriver.ReplicatedApply
	publication        raftmodel.Publication
	restoreOperation   [32]byte
	splitRuntimeDigest [32]byte
	// adoptedChild is set only for a group reconstructed from the validated
	// durable adopted-group inventory. Such a child was prepared with the
	// parent split template, whose member StoreIDs are not the child's exact
	// receipt-bound identities. It therefore retains its pre-restart
	// ReadIndex-only status.
	adoptedChild bool
	// readAuthorityDynamicMember is set only after preparation reconstructs a
	// dynamic member from an authenticated durable enrollment receipt. A
	// changed stable voter cut must not restore the static read-authority
	// policy: the receipt proves the new transport roster, while the marker is
	// still bound to the old policy. The Runtime remains prepared so retired
	// control replay can drain.
	readAuthorityDynamicMember uint64
}

type preparedRF3Set struct {
	groups           []preparedRF3Group
	members          []rafttransport.Member
	remoteNodes      []rafttransport.NodeID
	peerEndpoints    map[rafttransport.NodeID]string
	enrolledPeers    []rafttransport.PhysicalPeer
	nativeConfigured bool
}

// Only groups present in the immutable serving manifest use the shared node
// log. Entries appended from the adopted inventory retain their own child WAL;
// their provenance must remain explicit through runtime adoption.
func rf3SelectedNodeOwner(nodeOwner *rf3NodeOwner, index, initialCount int) *rf3NodeOwner {
	if nodeOwner == nil || index < 0 || index >= initialCount {
		return nil
	}
	return nodeOwner
}

func (group *preparedRF3Group) close(cause error) error {
	if group == nil {
		return cause
	}
	clear(group.key.Material[:])
	return errors.Join(cause, group.apply.Close(), group.database.Close(), group.wal.Close())
}

// A newly prepared promotion starts only its system groups. The supervisor
// holds the user tables until its final checkpoint, so they cannot vote,
// campaign or serve reads against the private catch-up cut. User groups
// are the append-only suffix produced by ensureDevPhysicalTables.
func rf3PromotionPrefix(manifest rf3Manifest) (rf3Manifest, error) {
	job, err := dbimage.ReadJob(filepath.Dir(filepath.Dir(manifest.promotionManifest)))
	if err != nil || job.ID != manifest.promotionJobID || job.Online == "" {
		return manifest, errors.Join(errRF3Serving, err)
	}
	if job.Phase == "active" {
		return manifest, nil
	}
	groups := manifest.Groups
	n := len(groups) - len(job.Schemas)
	if job.Phase != "prepared" || n <= 0 || len(job.Images) != len(job.Schemas) {
		return manifest, errRF3Serving
	}
	for i, b := range groups {
		base, _, err := loadRF3RetainedIdentities(manifest.withGroup(b))
		if err != nil {
			return manifest, err
		}
		_, user := job.Images[base.UserTable]
		if user != (i >= n) {
			return manifest, fmt.Errorf("%w: unexpected promotion group %d %q", errRF3Serving, i, base.UserTable)
		}
		if user {
			delete(job.Images, base.UserTable)
		}
	}
	manifest.Groups = groups[:n:n]
	manifest.promotionBase = job.Online
	manifest.reloadPath = manifest.promotionManifest
	return manifest, nil
}

func checkRF3Activation(manifest rf3Manifest) error {
	active, err := dbimage.ReadJob(filepath.Dir(filepath.Dir(manifest.promotionManifest)))
	if err != nil || active.ID != manifest.promotionJobID || active.Online == "" || (manifest.promotionBase != "" && active.Online != manifest.promotionBase) || active.Pending != "" || active.Phase != "active" {
		return errors.Join(errors.New("online promotion is not active"), err)
	}
	return dbimage.CheckManifest(manifest.promotionManifest)
}

func closePreparedRF3Groups(groups []preparedRF3Group, cause error) error {
	for index := range groups {
		cause = groups[index].close(cause)
	}
	return cause
}

func prepareRF3GroupSetOnNode(manifest rf3Manifest, profile *rafttransport.PeerTLS, opening sqldriver.ReplicatedOpenOptions, nodeOwner *rf3NodeOwner, inventory ...*rf3AdoptedGroupInventory) (preparedRF3Set, error) {
	return prepareRF3GroupSetOnNodeWithRetirements(manifest, profile, opening, nodeOwner, nil, inventory...)
}

func prepareRF3GroupSetOnNodeWithRetirements(manifest rf3Manifest, profile *rafttransport.PeerTLS, opening sqldriver.ReplicatedOpenOptions, nodeOwner *rf3NodeOwner, retirements []replicaaction.Record, inventory ...*rf3AdoptedGroupInventory) (preparedRF3Set, error) {
	return prepareRF3GroupSetOnNodeWithRetirementsAndPeers(manifest, profile, opening, nodeOwner, retirements, nil, inventory...)
}

func prepareRF3GroupSetOnNodeWithRetirementsAndPeers(manifest rf3Manifest, profile *rafttransport.PeerTLS, opening sqldriver.ReplicatedOpenOptions, nodeOwner *rf3NodeOwner, retirements []replicaaction.Record, enrollmentPeers []rf3EnrollmentPeerReceipt, inventory ...*rf3AdoptedGroupInventory) (preparedRF3Set, error) {
	var result preparedRF3Set
	if (manifest.NodeLog != nil) != (nodeOwner != nil) {
		return result, errInvalidRF3Manifest
	}
	bundles := manifest.groupBundles()
	initialCount := len(bundles)
	var recovered []rf3AdoptedGroupRecovery
	if len(inventory) > 1 {
		return result, errRF3Serving
	}
	if len(inventory) == 1 {
		var err error
		recovered, err = inventory[0].recoveryGroups(profile.LocalIdentity().Node)
		if err != nil {
			return result, err
		}
		bundles = slices.Clone(bundles)
		for _, group := range recovered {
			bundles = append(bundles, group.bundle)
			result.enrolledPeers, err = appendRF3EnrolledPeers(result.enrolledPeers, group.peers, profile.LocalIdentity().TrustDomain)
			if err != nil {
				return result, err
			}
		}
	}
	result.groups = make([]preparedRF3Group, 0, len(bundles))
	result.members = make([]rafttransport.Member, 0, len(bundles)*(rf3ManifestMembers+1))
	seen := make(map[raftmember.GroupKey]struct{}, len(bundles))
	addresses := make(map[rafttransport.NodeID]string, rf3ManifestMembers)
	for index, bundle := range bundles {
		single := manifest.withGroup(bundle)
		adoptedChild := index >= initialCount
		var base sqldriver.ReplicatedShardStoreIdentity
		var applyIdentity sqldriver.ReplicatedApplyIdentity
		var err error
		var runtimeDigest [32]byte
		if index < initialCount {
			runtimeDigest, err = loadRF3OriginManifestDigest(single)
			if err != nil {
				return result, closePreparedRF3Groups(result.groups, err)
			}
			base, applyIdentity, err = loadRF3RetainedIdentities(single)
		} else {
			entry := recovered[index-initialCount]
			base, applyIdentity, runtimeDigest = entry.base, entry.apply, entry.runtimeDigest
		}
		if err != nil {
			return result, closePreparedRF3Groups(result.groups, err)
		}
		if rf3ReplicaSourceRetired(retirements, groupFromBinding(base.Binding),
			base.Binding.MemberID, base.Binding.StoreID, base.Binding.AllocationGeneration) {
			continue
		}
		single, err = rf3HostedGroupManifest(manifest, bundle, base, applyIdentity)
		if err != nil {
			return result, closePreparedRF3Groups(result.groups,
				errors.Join(fmt.Errorf("retained group %d: %w", index, err), rf3PreparingMarkerReadError(bundle.SQL.Path)))
		}
		group := groupFromBinding(base.Binding)
		if !rf3RouteMatchesBinding(bundle.Route, base.Binding) {
			return result, closePreparedRF3Groups(result.groups,
				fmt.Errorf("%w: group %d route differs from retained identity", errRF3Serving, index))
		}
		if _, duplicate := seen[group]; duplicate {
			return result, closePreparedRF3Groups(result.groups, fmt.Errorf("%w: duplicate retained group", errRF3Serving))
		}
		seen[group] = struct{}{}
		want := rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
		if profile.LocalIdentity().TrustDomain != want {
			return result, closePreparedRF3Groups(result.groups, fmt.Errorf("%w: group %d trust domain differs from retained identity", errRF3Serving, index))
		}
		var key raftstore.Key
		var wal *raftstore.Store
		var nodeLog *raftstore.GroupView
		var selectedOwner *rf3NodeOwner
		var log rf3RecoveryLog
		// Manifest groups are retained in the shared node log and verified via
		// ensurePreparedGroup. Adopted split children created on a node-log host
		// are registered directly in the shared NodeStore WAL (no node-bootstrap.pb
		// and no standalone 256 MiB child.wal); legacy file-backed children fall
		// back to opening their standalone child.wal.
		selectedOwner = rf3SelectedNodeOwner(nodeOwner, index, initialCount)
		if selectedOwner != nil {
			nodeLog, err = selectedOwner.ensurePreparedGroup(single, base, applyIdentity, opening)
			log = nodeLog
		} else if nodeOwner != nil && nodeOwner.store != nil {
			if _, found := nodeOwner.store.GroupByID(base.Binding.GroupID); found {
				selectedOwner = nodeOwner
				nodeLog, err = nodeOwner.group(base.Binding)
				log = nodeLog
			} else {
				key, err = loadRF3WALKey(bundle.WAL.KeyID, bundle.WAL.KeyMaterialPath)
				if err == nil {
					wal, err = raftstore.Open(bundle.WAL.Path, walIdentityFromBinding(base.Binding), base.Binding.TopologyRecoveryEpoch, key, bundle.WAL.Options)
				}
				log = wal
			}
		} else {
			if nodeOwner != nil && nodeOwner.store == nil {
				return result, closePreparedRF3Groups(result.groups,
					fmt.Errorf("%w: adopted child has no shared node store to check", errRF3Serving))
			}
			key, err = loadRF3WALKey(bundle.WAL.KeyID, bundle.WAL.KeyMaterialPath)
			if err == nil {
				wal, err = raftstore.Open(bundle.WAL.Path, walIdentityFromBinding(base.Binding), base.Binding.TopologyRecoveryEpoch, key, bundle.WAL.Options)
			}
			log = wal
		}
		if err != nil {
			clear(key.Material[:])
			return result, closePreparedRF3Groups(result.groups, fmt.Errorf("open RF3 log group %d: %w", index, err))
		}
		base, applyIdentity, database, apply, err := openRF3RetainedApply(bundle.SQL.Path, log, base, applyIdentity, opening)
		if err != nil {
			clear(key.Material[:])
			return result, closePreparedRF3Groups(result.groups,
				errors.Join(fmt.Errorf("open RF3 SQL/apply group %d: %w", index, err), wal.Close()))
		}
		// Recovery may have selected a successor schema generation; derive the
		// served manifest again against the activated SQL/apply identities.
		single, err = refreshRF3HostedGroupManifest(single, base, applyIdentity)
		if err != nil {
			return result, closePreparedRF3Groups(append(result.groups, preparedRF3Group{
				manifest: single, base: base, applyIdentity: applyIdentity, key: key,
				wal: wal, nodeLog: nodeLog, nodeOwner: selectedOwner, database: database, apply: apply,
				adoptedChild: adoptedChild}), fmt.Errorf("activated group %d: %w", index, err))
		}
		item := preparedRF3Group{manifest: single, base: base, applyIdentity: applyIdentity, key: key, wal: wal, nodeLog: nodeLog, nodeOwner: selectedOwner, database: database, apply: apply, publication: apply.Published(), splitRuntimeDigest: runtimeDigest, adoptedChild: adoptedChild}
		item.restoreOperation, err = validateRestoredRF3Bootstrap(log, bundle.SQL.Path, base.Binding.MemberID)
		if err != nil {
			return result, closePreparedRF3Groups(append(result.groups, item), err)
		}
		recovered, err := rf3RecoveredEnrollmentRoster(single, group, base.Binding.MemberID, item.publication, enrollmentPeers)
		if err != nil {
			return result, closePreparedRF3Groups(append(result.groups, item), err)
		}
		item.readAuthorityDynamicMember = recovered.dynamicMember
		for node, address := range recovered.endpoints {
			if prior, found := addresses[node]; found && prior != address {
				return result, closePreparedRF3Groups(append(result.groups, item), fmt.Errorf("%w: node address differs across groups", errRF3Serving))
			}
			addresses[node] = address
		}
		for _, dynamicPeer := range recovered.peers {
			duplicate := false
			for _, enrolled := range result.enrolledPeers {
				if enrolled.NodeID != dynamicPeer.NodeID {
					continue
				}
				if !sameRF3PhysicalPeerIdentity(enrolled, dynamicPeer) {
					return result, closePreparedRF3Groups(append(result.groups, item), fmt.Errorf("%w: enrolled peer identity differs across groups", errRF3Serving))
				}
				duplicate = true
				break
			}
			if !duplicate {
				result.enrolledPeers = append(result.enrolledPeers, dynamicPeer)
			}
		}
		result.groups = append(result.groups, item)
		result.members = append(result.members, recovered.members...)
		result.nativeConfigured = result.nativeConfigured || recovered.native
	}
	for node := range addresses {
		if node != profile.LocalIdentity().Node {
			result.remoteNodes = append(result.remoteNodes, node)
		}
	}
	slices.SortFunc(result.remoteNodes, func(a, b rafttransport.NodeID) int { return bytes.Compare(a[:], b[:]) })
	result.peerEndpoints = addresses
	return result, nil
}

// Resolve each reconnect against the committed directory, including peers
// enrolled after this process started. The startup manifest only seeds it.
func rf3RegistryPeerDialer(registry *rafttransport.StaticRegistry) rafttransport.RawPeerDialFunc {
	dialer := net.Dialer{Timeout: rf3NetworkTimeout}
	return func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
		peer, err := registry.PhysicalPeer(node)
		if err != nil || peer.State != rafttransport.PeerEnrolled || peer.Endpoint == "" {
			return nil, rafttransport.ErrPeerUnauthorized
		}
		return dialer.DialContext(ctx, "tcp", peer.Endpoint)
	}
}

// rf3HostedGroupManifest is the single-group manifest a hosted group serves
// under: the node manifest narrowed to bundle, with the split-child template
// refreshed from the group's SQL catalog. Restart recovery and runtime child
// adoption both derive it here, so a child's later splits, schema installs
// and donor exports do not depend on how the process acquired it.
func rf3HostedGroupManifest(manifest rf3Manifest, bundle rf3ManifestGroup,
	base sqldriver.ReplicatedShardStoreIdentity, apply sqldriver.ReplicatedApplyIdentity,
) (rf3Manifest, error) {
	return refreshRF3HostedGroupManifest(manifest.withGroup(bundle), base, apply)
}

// refreshRF3HostedGroupManifest re-derives single's split-child template from
// its SQL catalog and requires it to agree with the retained identities.
// Refreshing an already refreshed manifest against an unchanged catalog
// returns it unchanged.
func refreshRF3HostedGroupManifest(single rf3Manifest,
	base sqldriver.ReplicatedShardStoreIdentity, apply sqldriver.ReplicatedApplyIdentity,
) (rf3Manifest, error) {
	description, err := sqldriver.DescribeReplicatedSchemaCatalog(single.SQL.Path)
	if err != nil {
		return single, fmt.Errorf("describe retained schema: %w", err)
	}
	registry, err := refreshRF3SplitChildSchema(single.SplitControl.ChildRegistry, description)
	if err != nil {
		return single, fmt.Errorf("refresh split child schema: %w", err)
	}
	if !rf3SplitChildTemplateMatchesRetained(registry, base, apply) || !rf3SplitChildSchemaMatchesRetained(registry, base) {
		return single, fmt.Errorf("%w: split child template differs from retained SQL/apply", errRF3Serving)
	}
	single.SplitControl.ChildRegistry = registry
	return single, nil
}

func rf3SplitChildTemplateMatchesRetained(
	registry rf3ManifestSplitChildRegistry,
	base sqldriver.ReplicatedShardStoreIdentity,
	apply sqldriver.ReplicatedApplyIdentity,
) bool {
	return registry.Table == base.UserTable &&
		registry.Apply.MaxSessions == apply.MaxSessions &&
		registry.Apply.RetryWindow == apply.RetryWindow &&
		registry.Apply.TxnLimits == apply.TxnLimits &&
		registry.Apply.RequestLedgerCapacityBytes == apply.RequestLedgerCapacityBytes &&
		registry.Apply.RequestLedgerCleanupReserveBytes == apply.RequestLedgerCleanupReserveBytes &&
		registry.Apply.RequestLedgerRangeStart == apply.RequestLedgerRangeStart &&
		registry.Apply.RequestLedgerRangeEnd == apply.RequestLedgerRangeEnd &&
		registry.Apply.RequestLedgerRangeIdentity == apply.RequestLedgerRangeIdentity &&
		registry.Apply.Format == apply.Placement.Format &&
		slices.Equal(registry.Apply.ShardKeys, apply.Placement.ShardKeys) &&
		registry.Apply.TupleVersion == apply.Placement.TupleVersion &&
		registry.Apply.MapperVersion == apply.Placement.MapperVersion
}

func rf3RouteMatchesBinding(
	route rf3ManifestGroupRoute,
	binding sqldriver.ReplicatedShardStoreBinding,
) bool {
	return route.Group == groupFromBinding(binding) &&
		route.Distribution == binding.Distribution && route.Shard == binding.Shard &&
		route.AllocationGeneration == binding.AllocationGeneration &&
		route.MemberID == binding.MemberID && route.StoreID == binding.StoreID
}

func servePreparedRF3WithListen(
	parent context.Context,
	manifest rf3Manifest,
	listen rf3ListenFunc,
) error {
	return servePreparedRF3WithExecutionLanes(parent, manifest, rf3DefaultExecutionLanes, listen)
}

// servePreparedRF3WithListenAndDiagnostics is used by filesystem-backed
// process qualification to exercise the same synchronous SIGUSR1 snapshot
// path as serve-node while retaining the standalone frontend shape.
func servePreparedRF3WithListenAndDiagnostics(
	parent context.Context,
	manifest rf3Manifest,
	listen rf3ListenFunc,
	diagnostics <-chan os.Signal,
) error {
	return servePreparedRF3WithExecutionLanesAndGateway(parent, manifest, rf3DefaultExecutionLanes, listen, nil, diagnostics)
}

func servePreparedRF3WithExecutionLanes(
	parent context.Context,
	manifest rf3Manifest,
	executionLaneCount int,
	listen rf3ListenFunc,
) (resultErr error) {
	return servePreparedRF3WithExecutionLanesAndGateway(parent, manifest, executionLaneCount, listen, nil, nil)
}

func servePreparedRF3WithEmbeddedGateway(
	parent context.Context,
	manifest rf3Manifest,
	executionLaneCount int,
	listen rf3ListenFunc,
) (resultErr error) {
	return servePreparedRF3WithEmbeddedGatewayAndDiagnostics(parent, manifest, executionLaneCount, listen, nil)
}

// servePreparedRF3WithEmbeddedGatewayAndDiagnostics is the production
// serve-node entry point. The diagnostic channel is deliberately injected by
// the command so signal handling remains outside the owner lifecycle and a
// snapshot is collected synchronously while every owner is still live.
func servePreparedRF3WithEmbeddedGatewayAndDiagnostics(
	parent context.Context,
	manifest rf3Manifest,
	executionLaneCount int,
	listen rf3ListenFunc,
	diagnostics <-chan os.Signal,
) (resultErr error) {
	return servePreparedRF3WithExecutionLanesAndGateway(parent, manifest, executionLaneCount, listen, manifest.Gateway, diagnostics)
}

func servePreparedRF3WithExecutionLanesAndGateway(
	parent context.Context,
	manifest rf3Manifest,
	executionLaneCount int,
	listen rf3ListenFunc,
	embeddedGateway *rf3ManifestGateway,
	diagnostics <-chan os.Signal,
) (resultErr error) {
	if parent == nil {
		return errRF3Serving
	}
	if listen == nil {
		return errRF3Serving
	}
	if !validRF3ExecutionLanes(executionLaneCount) {
		return fmt.Errorf("%w: execution lanes must be a power of two between 1 and %d", errRF3Serving, multiraft.AbsoluteMaxExecutionLanes)
	}
	if cause := context.Cause(parent); cause != nil {
		return componentShutdownError(cause)
	}
	// io_uring registered-file references can outlive SIGKILL+waitpid. Share
	// one bounded contention deadline across every startup group and recovery
	// branch; never reset it for another file or retry recovery. Uncontended
	// opens remain possible after this deadline: it is not a recovery timeout.
	opening := sqldriver.ReplicatedOpenOptions{
		WriterLockContext: parent, WriterLockDeadline: time.Now().Add(rf3StartupWriterLockWait),
	}
	if manifest.ResourceGuard != nil && manifest.ResourceGuard.DiskGuard() != nil {
		diskMonitor := startRF3DiskGuardMonitor(manifest.ResourceGuard, defaultDiskGuardPollInterval)
		defer diskMonitor.Close()
	}
	var shardReady atomic.Bool
	if err := validateRF3Addresses(manifest); err != nil {
		return err
	}
	profile, err := servicetls.LoadProfile(
		manifest.TLS.Certificate, manifest.TLS.Key, manifest.TLS.Roots,
		manifest.TLS.IdentityOID, time.Now,
	)
	if err != nil {
		return fmt.Errorf("%w: TLS profile: %v", errRF3Serving, err)
	}
	profile = profile.WithLocalServiceConnections()
	policy, err := serviceauthz.LoadFile(manifest.AuthorizationPolicy)
	if err != nil {
		return fmt.Errorf("%w: authorization policy: %v", errRF3Serving, err)
	}
	var frontendProfile *rafttransport.PeerTLS
	var frontendPolicy *serviceauthz.Policy
	if embeddedGateway != nil {
		frontendProfile, frontendPolicy, err = loadRF3EmbeddedGatewayCredentials(manifest, profile, policy)
		if err != nil {
			return err
		}
	}
	credentialReloader, err := newRF3CredentialReloader(manifest, profile, frontendProfile)
	if err != nil {
		return fmt.Errorf("%w: TLS credential reloader: %v", errRF3Serving, err)
	}
	if manifest.credentialReload {
		// Independent of -reload-prepared-groups: signal.Notify fans SIGHUP out
		// to both channels, and neither reload reads the other's state.
		stopCredentialReload := credentialReloader.ServeSignals(parent, logRF3CredentialReload, syscall.SIGHUP)
		defer stopCredentialReload()
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		return fmt.Errorf("%w: authorization gate: %v", errRF3Serving, err)
	}
	// The native TLS allowlist is opened after the retained group set is
	// classified. A zero-group physical node has no static roster and follows
	// the node-scoped startup path below; it must not be rejected while the
	// ordinary grouped path still requires its delegate allowlist.
	var nativeTLS *shardservice.ReplicatedServerTLS
	var transportRegistry *rafttransport.StaticRegistry
	currentRegistry := func() *rafttransport.StaticRegistry { return transportRegistry }
	controlTLS, err := newRF3ServiceTLS(manifest, profile, rafttransport.TrafficShardControl,
		rf3ControlNodes(policy), currentRegistry)
	if err != nil {
		return fmt.Errorf("%w: control TLS server: %v", errRF3Serving, err)
	}

	migrationBudget, err := openRF3MigrationBudget(manifest)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, migrationBudget.Close()) }()
	actionJournal, err := replicaaction.OpenFileJournal(
		manifest.ReplicaControl.ActionJournalPath,
		manifest.ReplicaControl.MaxActionRecords,
	)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, actionJournal.Close()) }()
	retirements, err := actionJournal.SourceRetirements(parent)
	if err != nil {
		return err
	}
	initial := manifest
	var promotionReady, promotionActivate chan struct{}
	var promotionGate <-chan struct{}
	if manifest.promotedStart {
		initial, err = rf3PromotionPrefix(manifest)
		if err != nil {
			return err
		}
		if len(initial.Groups) == len(manifest.Groups) {
			// Previously active jobs may already have served writes. Never
			// open their replicas until the durable gate has been verified.
			fmt.Fprintln(os.Stderr, "vibedb-shard promotion preflight complete")
			select {
			case <-parent.Done():
				return context.Cause(parent)
			case <-manifest.promotionGate:
			}
			if err = checkRF3Activation(manifest); err != nil {
				return err
			}
		} else {
			promotionReady = make(chan struct{})
			promotionActivate = make(chan struct{})
		}
	}
	adoptedInventory, err := openRF3AdoptedGroupInventory(initial)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, adoptedInventory.Close()) }()
	allRetired, err := rf3RetiredControlEligible(manifest, retirements, adoptedInventory, profile.LocalIdentity().Node)
	if err != nil {
		return err
	}
	if manifest.promotedStart && (allRetired || manifest.NodeLog == nil || embeddedGateway == nil) {
		return errRF3Serving
	}
	if allRetired && manifest.NodeLog == nil {
		return serveRF3RetiredControl(parent, manifest, listen, profile, policy, controlTLS, actionJournal)
	}
	nodeOwner, err := openRF3NodeOwner(manifest, profile, migrationBudget)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, nodeOwner.Close()) }()
	var promotionMetrics []raftmember.RuntimeIdentity
	if initial.promotionBase != "" {
		// Finish the durable node-log registration before the publisher
		// fences. No user Runtime or serving authority is installed here.
		for _, bundle := range manifest.Groups[len(initial.Groups):] {
			selected := manifest.withGroup(bundle)
			base, id, err := loadRF3RetainedIdentities(selected)
			if err != nil {
				return err
			}
			view, err := nodeOwner.ensurePreparedGroup(selected, base, id, opening)
			if err != nil {
				return err
			}
			incarnation, err := view.NodeIncarnation()
			if err != nil {
				return err
			}
			// Progress counters are provisioned once. Reserve them for
			// the registered but not yet voting groups as well.
			b := base.Binding
			promotionMetrics = append(promotionMetrics, raftmember.RuntimeIdentity{
				Group: groupFromBinding(b), MemberID: b.MemberID, StoreID: b.StoreID,
				Distribution: b.Distribution, Shard: b.Shard, AllocationGeneration: b.AllocationGeneration,
				NodeIncarnation: incarnation, RelationManifestDigest: base.RelationManifestDigest,
			})
		}
	}
	// The checkpoint hold must be installed before any group Runtime ticks.
	preparePITRRuntime(manifest.PITR, profile, nodeOwner)
	if embeddedGateway == nil && (manifest.MetricsHTTPListenAddress != "" || manifest.Observability.OTLPEndpoint != "") {
		shardObs, obsErr := startRF3ShardObservability(parent, rf3ShardObservabilityConfig{
			ListenAddress: manifest.MetricsHTTPListenAddress,
			ResourceGuard: manifest.ResourceGuard,
			NodeMetrics:   manifest.PITR.prometheusWriter(),
			TLS:           []gatewayruntime.ObservedTLSProfile{{Name: "node", Profile: profile}},
			Alive:         func() bool { return parent.Err() == nil },
			Ready: func() (bool, string) {
				if parent.Err() != nil {
					return false, "closing"
				}
				if !shardReady.Load() {
					return false, "starting"
				}
				return true, ""
			},
			OTEL: manifest.Observability,
		})
		if obsErr != nil {
			return obsErr
		}
		defer func() { resultErr = errors.Join(resultErr, shardObs.Close()) }()
	}
	enrollmentPeerStore, err := openRF3EnrollmentPeerStore(manifest.ReplicaControl.SourceDataRoot)
	if err != nil {
		return err
	}
	var enrollmentPeers []rf3EnrollmentPeerReceipt
	if enrollmentPeerStore != nil {
		enrollmentPeers = enrollmentPeerStore.snapshot()
	}
	preparedSet, err := prepareRF3GroupSetOnNodeWithRetirementsAndPeers(initial, profile, opening, nodeOwner, retirements, enrollmentPeers, adoptedInventory)
	if err != nil {
		return err
	}
	closePrepared := func(cause error) error { return closePreparedRF3Groups(preparedSet.groups, cause) }
	if len(preparedSet.groups) == 0 && nodeOwner == nil {
		return errRF3Serving
	}
	nativeTLS, err = shardservice.NewReplicatedServerTLS(
		profile, rf3NativePeerNodes(policy),
	)
	if err != nil {
		return closePrepared(fmt.Errorf("%w: native TLS authority: %v", errRF3Serving, err))
	}
	var base sqldriver.ReplicatedShardStoreIdentity
	if len(preparedSet.groups) != 0 {
		base = preparedSet.groups[0].base
	}
	members, remoteNodes := preparedSet.members, preparedSet.remoteNodes
	// Group retirement does not retire the physical receiver or frontend.
	// Keep the shared services alive while the durable node drain completes.
	nativeConfigured := preparedSet.nativeConfigured || len(preparedSet.groups) == 0
	if len(members) == 0 {
		local := profile.LocalIdentity()
		transportRegistry, err = rafttransport.NewEmptyRegistry(local.Node, local.TrustDomain, rf3TransportRegistryLimits())
	} else {
		transportRegistry, err = newRF3ProvisionedRegistryWithPeers(manifest, profile, members, preparedSet.peerEndpoints,
			rf3TransportRegistryLimits(), preparedSet.enrolledPeers)
	}
	if err != nil {
		return closePrepared(fmt.Errorf("%w: transport roster: %v", errRF3Serving, err))
	}
	grantInstaller, err := openPreparedRF3GrantRouter(preparedSet, transportRegistry)
	if err != nil {
		return closePrepared(fmt.Errorf("%w: restore membership grant: %v", errRF3Serving, err))
	}
	deadline := func() time.Time { return time.Now().Add(rf3NetworkTimeout) }
	membershipControl, err := shardservice.NewMembershipGrantControlService(
		grantInstaller, policy, deadline, deadline,
	)
	if err != nil {
		return closePrepared(fmt.Errorf("%w: membership grant control: %v", errRF3Serving, err))
	}
	enrollmentControl, err := newRF3EnrollmentControlService(transportRegistry, policy, deadline,
		func(intent rafttransport.EnrollmentIntent) error {
			if enrollmentPeerStore == nil {
				return errRF3Serving
			}
			if err := validateRF3EnrollmentGrant(transportRegistry, intent); err != nil {
				return errors.Join(errRF3Serving, err)
			}
			return enrollmentPeerStore.record(intent, intent.Grant)
		})
	if err != nil {
		return closePrepared(fmt.Errorf("%w: enrollment control: %v", errRF3Serving, err))
	}
	for index := range preparedSet.groups {
		item := &preparedSet.groups[index]
		localMember, localErr := transportRegistry.LocalMember(groupFromBinding(item.base.Binding))
		if localErr != nil || localMember != item.base.Binding.MemberID {
			return closePrepared(fmt.Errorf("%w: certificate node does not own retained member for group %d", errRF3Serving, index))
		}
	}

	// The descriptor budget is checked with the same exact bounds the listeners
	// below are served with, and before any of them binds or the incarnation
	// advances, so an unfittable RLIMIT_NOFILE is a restartable startup error
	// instead of EMFILE under load.
	if err := resourceguard.CheckFDBudget(
		rf3ListenerSocketDemand(manifest, len(remoteNodes), nativeConfigured, embeddedGateway)...,
	); err != nil {
		return closePrepared(fmt.Errorf("%w: %w", errRF3Serving, err))
	}
	// Reserve every enabled socket before AdoptRuntime durably advances the node
	// incarnation. A bind failure leaves the prepared member restartable without
	// an unexplained incarnation jump.
	peerListener, err := listen("tcp", manifest.Listeners.Peer)
	if err != nil {
		return closePrepared(fmt.Errorf("listen RF3 peer %q: %w", manifest.Listeners.Peer, err))
	}
	defer peerListener.Close()
	controlListener, err := listen("tcp", manifest.Listeners.Control)
	if err != nil {
		return errors.Join(
			closePrepared(fmt.Errorf("listen RF3 control %q: %w", manifest.Listeners.Control, err)),
			peerListener.Close(),
		)
	}
	defer controlListener.Close()
	snapshotListener, err := listen("tcp", manifest.Listeners.Snapshot)
	if err != nil {
		return errors.Join(
			closePrepared(fmt.Errorf("listen RF3 snapshot %q: %w", manifest.Listeners.Snapshot, err)),
			peerListener.Close(), controlListener.Close(),
		)
	}
	defer snapshotListener.Close()
	var nativeListener net.Listener
	if nativeConfigured {
		nativeListener, err = listen("tcp", manifest.Listeners.Native)
		if err != nil {
			return errors.Join(
				closePrepared(fmt.Errorf("listen RF3 native %q: %w", manifest.Listeners.Native, err)),
				peerListener.Close(),
			)
		}
		defer nativeListener.Close()
	}
	if cause := context.Cause(parent); cause != nil {
		return closePrepared(componentShutdownError(cause))
	}

	runtimes := make([]*raftmember.Runtime, 0, len(preparedSet.groups))
	identities := make([]raftmember.RuntimeIdentity, 0, len(preparedSet.groups))
	commands := make([]raftservice.CommandFence, 0, len(preparedSet.groups))
	readSources := make([]raftservice.ReadSource, 0, len(preparedSet.groups))
	recoverySources := make([]raftservice.TransactionRecoverySource, 0, len(preparedSet.groups))
	closeAdopted := func(cause error) error {
		for _, runtime := range runtimes {
			cause = errors.Join(cause, runtime.Close())
		}
		return cause
	}
	for index := range preparedSet.groups {
		item := &preparedSet.groups[index]
		runtime, adoptErr := item.adoptRuntime()
		if adoptErr != nil {
			remaining := preparedSet.groups[index:]
			if runtime != nil {
				adoptErr = errors.Join(adoptErr, runtime.Close())
				remaining = preparedSet.groups[index+1:]
			}
			return errors.Join(closeAdopted(adoptErr), closePreparedRF3Groups(remaining, nil))
		}
		runtimes = append(runtimes, runtime)
		runtimePublication, publicationErr := runtime.Publication()
		if publicationErr != nil || runtimePublication.ReplicaSetVersion != item.publication.ReplicaSetVersion || !proto.Equal(runtimePublication.ConfState, item.publication.ConfState) {
			return errors.Join(closeAdopted(errors.Join(fmt.Errorf("%w: group %d publication changed during adoption", errRF3Serving, index), publicationErr)), closePreparedRF3Groups(preparedSet.groups[index+1:], nil))
		}
		identity := runtime.Identity()
		identities = append(identities, identity)
		command, commandErr := currentRF3CommandFence(item.apply, identity, runtimePublication)
		if commandErr != nil {
			return errors.Join(closeAdopted(fmt.Errorf("%w: group %d current command fence: %v", errRF3Serving, index, commandErr)), closePreparedRF3Groups(preparedSet.groups[index+1:], nil))
		}
		commands = append(commands, command)
		readSources = append(readSources, item.apply)
		recoverySources = append(recoverySources, item.apply)
	}
	var diagnosticSerial atomic.Uint64
	startupAuthorityExpected := make([]raftmember.GroupKey, 0, len(identities))
	for _, identity := range identities {
		startupAuthorityExpected = append(startupAuthorityExpected, identity.Group)
	}
	readAuthorityCache, startupAuthorityEvidence, authorityErr := configureRF3ReadAuthorities(
		manifest, preparedSet.groups, runtimes, frontendProfile, frontendPolicy,
		profile.LocalIdentity().Node,
	)
	if authorityErr != nil {
		return closeAdopted(authorityErr)
	}
	if readAuthorityCache != nil {
		defer func() { resultErr = errors.Join(resultErr, readAuthorityCache.Close()) }()
	}
	// Capture the configured state immediately after each marker and Configure
	// call, before lanes or serving eligibility can advance. Later SIGUSR1
	// snapshots obtain a fresh detached cut from the same owner lanes.
	emitRF3AuthorityStartupEvidence(manifest, &diagnosticSerial, startupAuthorityEvidence, startupAuthorityExpected)
	restoreGates := make(map[raftmember.GroupKey]*shardservice.RestoreServingGate)
	restoreOperations := make(map[raftmember.GroupKey][32]byte)
	restoreGateList := make([]*shardservice.RestoreServingGate, 0, len(preparedSet.groups))
	for index := range preparedSet.groups {
		item := &preparedSet.groups[index]
		operation := item.restoreOperation
		if operation == ([32]byte{}) {
			continue
		}
		itemGroup := groupFromBinding(item.base.Binding)
		restoreGate, gateErr := shardservice.NewRestoreServingGate(
			identities[index], profile.LocalIdentity().Node, operation,
		)
		if gateErr != nil {
			return closeAdopted(gateErr)
		}
		restoreGates[itemGroup] = restoreGate
		restoreOperations[itemGroup] = operation
		restoreGateList = append(restoreGateList, restoreGate)
	}
	var runtimePublication raftmodel.Publication
	if len(runtimes) != 0 {
		runtimePublication, _ = runtimes[0].Publication()
	}

	servingLimits := rf3RegistryLimitsForGroups(max(1, len(runtimes)))
	// Only fixed group-table capacity grows ahead of enrollment. Proposal,
	// waiter and completion byte arenas retain the shared startup budget.
	servingLimits.MaxGroups = maxRF3ManifestGroups
	servingRegistry, err := raftserve.NewRegistry(servingLimits)
	if err != nil {
		return closeAdopted(err)
	}
	lanes, err := servingRegistry.NewExecutionLanes(executionLaneCount, rf3HostLimitsForGroups(maxRF3ManifestGroups))
	if err != nil {
		return errors.Join(closeAdopted(err), servingRegistry.Close())
	}
	entryClock := newRF3EntryClock()
	if err := lanes.BindEntryClock(entryClock); err != nil {
		return errors.Join(closeAdopted(err), lanes.Close(), servingRegistry.Close())
	}
	for index, runtime := range runtimes {
		if err := lanes.Add(runtime); err != nil {
			// Failed Add leaves this runtime and the remaining suffix owned
			// here; Close on the lanes retires only the adopted prefix.
			for _, unowned := range runtimes[index:] {
				err = errors.Join(err, unowned.Close())
			}
			return errors.Join(err, lanes.Close(), servingRegistry.Close())
		}
	}

	pulse := make(chan struct{}, 1)
	progressMetrics := new(raftservice.ProgressMetrics)
	progressMetrics.ProposalFailure = func(group raftmember.GroupKey, reason raftservice.ProposalFailureReason) {
		fmt.Fprintf(os.Stderr, "RF3 proposal admission refused group=%x reason=%s\n", group.GroupID, reason)
	}
	progressMetrics.LeaderTransferSettled = func(report raftservice.LeaderTransferReport) {
		fmt.Fprintf(os.Stderr, "RF3 leader transfer group=%x from=%d to=%d term=%d result=%s pending_ticks=%d admission=%s settlement=%s\n",
			report.Group.GroupID, report.From, report.To, report.Term, report.Result, report.PendingTicks,
			report.Admission, report.Settlement)
	}
	if len(identities) != 0 {
		if err := progressMetrics.ConfigureGroups(append(identities, promotionMetrics...)); err != nil {
			return errors.Join(err, lanes.Close(), servingRegistry.Close())
		}
	}
	peer, err := raftservice.NewAuthenticatedExecutionPeerRuntime(raftservice.AuthenticatedExecutionPeerOptions{
		Registry: transportRegistry, TLS: profile, Dial: rf3RegistryPeerDialer(transportRegistry), Listener: peerListener,
		HandshakeDeadline: deadline, MaxInboundStreams: rf3MaxInboundStreams(len(remoteNodes)),
		TickInterval: rf3TickInterval,
		Execution: raftservice.ExecutionOptions{
			Registry: servingRegistry, Lanes: lanes,
			Members:                    identities,
			CommandFences:              commands,
			ReadSources:                readSources,
			TransactionRecoverySources: recoverySources,
			Pulse:                      pulse,
			Limits:                     rf3OwnerLimits(),
			ProgressMetrics:            progressMetrics,
		},
		Transport: rf3TransportOptions(remoteNodes, deadline),
		Receiver: rafttransport.OrdinaryReceiverOptions{
			ReadDeadline:       deadline,
			RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
		},
	})
	if err != nil {
		return errors.Join(err, lanes.Close(), servingRegistry.Close())
	}
	bindRF3TransportFailureDiagnostics(nodeOwner, peer, transportRegistry)
	// An assembly error after ownership transfer must close every runtime even
	// when the listeners never start. Normal serving takes over this join below.
	peerStarted := false
	defer func() {
		if !peerStarted {
			retireCtx, retire := context.WithCancelCause(context.Background())
			retire(context.Canceled)
			resultErr = finishRF3Serving(errors.Join(resultErr, componentShutdownError(peer.Run(retireCtx))), lanes, servingRegistry)
		}
	}()
	// enrollmentControl was built before this peer - and its transport - could
	// exist (its route has to be ready when controlMux is assembled, well
	// ahead of this construction). Attach the transport now, before the
	// control listener starts accepting connections below, so every
	// enrollment and ordinary traffic share the same registry publication;
	// see EnrollmentControlService.AttachTransport.
	if err := enrollmentControl.AttachTransport(peer.Transport()); err != nil {
		return err
	}
	observationControl, err := replicacontrol.NewService(replicacontrol.ServiceOptions{
		Observer:               peer.Owners(),
		AuthorizeAuthenticated: rf3AuthenticatedReplicaObservationAuthorizer(transportRegistry, policy),
		ReadDeadline:           deadline, WriteDeadline: deadline, MaxConcurrent: 32,
	})
	if err != nil {
		return err
	}
	schemaActivator, err := newRF3SchemaActivator(peer.Owners(), preparedSet.groups, identities)
	if err != nil {
		return err
	}
	backupControl, err := clusterbackupservice.New(clusterbackupservice.Options{
		Owner:            peer.Owners(),
		ReadSnapshotAsOf: rf3BackupAsOfSnapshotReader(peer.Owners(), schemaActivator),
		ReadClock:        rf3BackupClockReader(schemaActivator),
		Authorize: func(identity rafttransport.PeerIdentity, request clusterbackup.LiveRequest) bool {
			local, err := transportRegistry.LocalMember(request.Group)
			return err == nil && local == request.SourceMember &&
				policy.Check(identity.Node, serviceauthz.CapabilityBackup) == serviceauthz.DecisionAllow
		},
		ReadDeadline: deadline, WriteDeadline: deadline,
		ChunkBytes:    int(manifest.ReplicaControl.SourceChunkBytes),
		MaxConcurrent: manifest.ReplicaControl.MaxSourceConcurrent,
	})
	if err != nil {
		return err
	}
	donors, err := newRF3DynamicDonorServices(schemaActivator, transportRegistry, policy, manifest, migrationBudget, deadline)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, donors.Close()) }()
	for _, identity := range identities {
		if err := donors.Register(identity.Group); err != nil {
			return err
		}
	}
	var nativeAuthorities *rf3NativeAuthorities
	if nativeConfigured {
		nativeAuthorities, err = newRF3NativeAuthorities(transportRegistry, gate, preparedSet.groups, identities, restoreGates, restoreOperations)
		if err != nil {
			return err
		}
		nativeAuthorities.adopted = adoptedInventory
	}
	var servingGroups atomic.Int64
	servingGroups.Store(int64(len(identities)))
	nodeRuntime := &rf3NodeRuntime{native: nativeAuthorities, peer: peer, registry: transportRegistry, lanes: lanes,
		serving: servingRegistry, grants: grantInstaller, schemas: schemaActivator, donors: donors,
		actionJournal: actionJournal, servingGroups: &servingGroups}
	actionControl, err := newRF3ReplicaActionControl(actionJournal, peer.Owners(), transportRegistry, policy, deadline,
		profile, rf3ReplicaRetirementCleanup(schemaActivator, nodeRuntime, &servingGroups, nativeAuthorities))
	if err != nil {
		return err
	}
	schemaServices, err := newRF3SchemaControlServices(
		schemaActivator, transportRegistry, policy, manifest.ReplicaControl.SourceDataRoot,
	)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, schemaServices.Close()) }()
	schemaControl, schemaBuildControl := schemaServices.install, schemaServices.build
	var capacityRevision atomic.Uint64
	capacityDirectory, err := newRF3CapacitySourceDirectory(schemaActivator, nil, nil,
		func(ctx context.Context, request replicacontrol.CapacityRequest, samples []replicacontrol.CapacitySourceSample) (replicacontrol.NodeCapacity, error) {
			return RF3CapacityNodeFromOwner(ctx, nodeOwner, manifest.NodeIncarnation, migrationBudget, &capacityRevision, request, samples)
		})
	if err != nil {
		return err
	}
	capacityProvider, err := replicacontrol.NewCapacityProvider(capacityDirectory)
	if err != nil {
		return err
	}
	capacityControl, err := newRF3CapacityControl(transportRegistry, policy, capacityProvider, deadline)
	if err != nil {
		return err
	}
	snapshotTLS, err := newRF3ServiceTLS(manifest, profile, rafttransport.TrafficSnapshot,
		policy.NodesWith(serviceauthz.CapabilityMembership), currentRegistry)
	if err != nil {
		return errors.Join(errRF3Serving, err)
	}
	var childPrepareControl shardcontrol.Handler
	var childPreparer *rf3GroupChildPreparer
	var dynamicChildren *rf3DynamicChildResources
	if nodeOwner != nil {
		dynamicChildren, err = newRF3DynamicChildResources(manifest, nodeOwner, schemaActivator, peer.Owners(), transportRegistry, adoptedInventory.templates)
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, dynamicChildren.Close()) }()
	}
	if nativeListener != nil {
		var childErr error
		childPreparer, childErr = newRF3GroupChildPreparer(
			manifest, profile.LocalIdentity().Node,
			peerListener.Addr(), nativeListener.Addr(), controlListener.Addr(), snapshotListener.Addr(),
			dynamicChildren,
		)
		if childErr == nil {
			defer func() { resultErr = errors.Join(resultErr, childPreparer.Close()) }()
			childPreparer.inventory = adoptedInventory
			childErr = adoptedInventory.checkCapacity(childPreparer.slots)
		}
		if childErr == nil {
			concurrency := min(manifest.SplitControl.operationLimit(), 8)
			childPrepareControl, childErr = splitcontroller.NewChildPrepareService(
				splitcontroller.ChildPrepareServiceOptions{
					Preparer: childPreparer,
					Authorize: func(identity rafttransport.PeerIdentity, request splitcontroller.ChildPreparation) bool {
						return request.ReplicaTarget().Node == profile.LocalIdentity().Node &&
							policy.Check(identity.Node, serviceauthz.CapabilityMembership) == serviceauthz.DecisionAllow
					},
					ReadDeadline: deadline, WriteDeadline: deadline,
					MaxConcurrent:    concurrency,
					MaxInflightBytes: uint64(splitcontroller.MaxChildPrepareWireBytes) * uint64(concurrency),
				},
			)
		}
		if childErr != nil {
			return childErr
		}
	}
	var topologyActions func(raftmember.RuntimeIdentity, *splitcontroller.RuntimeStoreLease, *sqldriver.ReplicatedApply) (rf3SplitTopologyActions, error)
	if frontendProfile == nil && len(manifest.GatewaySeeds) != 0 {
		topologyActions = func(identity raftmember.RuntimeIdentity, lease *splitcontroller.RuntimeStoreLease, apply *sqldriver.ReplicatedApply) (rf3SplitTopologyActions, error) {
			return newRF3ProxiedSplitTopologyActions(profile, serviceauthz.Authority{Node: profile.LocalIdentity().Node, Generation: policy.Generation()}, manifest.GatewaySeeds, identity, lease, apply)
		}
	}
	// A split child adopted at runtime receives the schema generation and
	// donor services a restart would give it before it becomes executable.
	var splitRegistrar splitcontroller.ExecutionGroupRegistrar = nodeRuntime
	if adoptedInventory != nil {
		splitRegistrar, err = newRF3SplitChildRegistrar(nodeRuntime, adoptedInventory, schemaActivator, donors, profile.LocalIdentity().Node)
		if err != nil {
			return err
		}
	}
	splitRuntime, splitRuntimeErr := newRF3SplitServingRuntime(rf3SplitServingOptions{
		manifest: manifest, prepared: preparedSet.groups, identities: identities, commands: commands,
		owners: peer.Owners(), registrar: splitRegistrar, profile: profile, policy: policy, deadline: deadline,
		registry:        transportRegistry,
		topologyProfile: frontendProfile,
		topologyActions: topologyActions,
		childPreparer:   childPreparer,
		inventory:       adoptedInventory,
		schemas:         schemaActivator,
		nodeOwner:       nodeOwner,
		children:        dynamicChildren,
	})
	if splitRuntimeErr != nil {
		return splitRuntimeErr
	}
	defer func() { resultErr = errors.Join(resultErr, splitRuntime.Close()) }()
	metricsControl, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider: &rf3MetricsProvider{owners: peer.Owners(), schemas: schemaActivator,
			backup: backupControl, action: actionControl, donors: donors, split: splitRuntime.action,
			budget: migrationBudget},
		Authorize: func(identity rafttransport.PeerIdentity) bool {
			return policy.Check(identity.Node, serviceauthz.CapabilityTopology) == serviceauthz.DecisionAllow
		},
		ReadDeadline: deadline, WriteDeadline: deadline,
	})
	if err != nil {
		return err
	}
	var restoreServingControl shardcontrol.Handler
	if len(restoreGateList) != 0 {
		restoreServingControl, err = shardservice.NewRestoreServingControlRegistryService(
			restoreGateList, policy, deadline, deadline,
		)
		if err != nil {
			return err
		}
	}
	preparationSource, err := newRF3PreparationSource(schemaActivator, transportRegistry, policy, manifest.ReplicaControl.SourceDataRoot, deadline)
	if err != nil {
		return err
	}
	snapshotMux, err := newRF3SnapshotMux(donors.Data, splitRuntime.artifact)
	if err != nil {
		return err
	}
	var server *shardservice.ReplicatedServer
	if nativeConfigured {
		authorities := nativeAuthorities
		if err == nil {
			server, err = shardservice.NewReplicatedServer(
				peer.Owners(), shardservice.DefaultReplicatedInFlightFrameBytes,
				rf3RequestTimeout,
			)
		}
		if err == nil {
			err = server.BindAuthorization(gate, nil)
		}
		if err == nil {
			err = server.BindServingAuthority(authorities.serving)
		}
		if err == nil {
			err = server.BindConcurrentServingAuthority(authorities.serving)
		}
		if err == nil {
			err = server.BindTransitionalServingAuthority(authorities.transitional)
		}
		if err == nil {
			err = server.BindConcurrentTransitionalServingAuthority(authorities.transitional)
		}
		if err == nil && manifest.ResourceGuard != nil {
			// Only the native client service is gated; Raft peer, snapshot and
			// control listeners keep replication and repair live under pressure.
			err = server.BindResourceAdmission(manifest.ResourceGuard)
		}
		if err != nil {
			return err
		}
	}
	// serve-node reaches this same construction, so both binaries share it.
	bindRF3ReadClock(server)
	var preparedAckControl shardcontrol.Handler
	var preparedAckReader *rf3FrontendDrainPreparedAckCutReader
	var canonicalRows gateway.FrontendDrainRuntimeCutRowReader
	var canonicalSourceControl shardcontrol.Handler
	if server != nil {
		var preparedAckTransport *servicetls.Client
		var readerErr error
		preparedAckReader, preparedAckTransport, readerErr = newRF3FrontendDrainPreparedAckCutReaderWithSources(
			profile, manifest.GatewaySeeds, manifest.CanonicalSourceSeeds, manifest.NodeIncarnation, deadline, deadline,
			filepath.Join(manifest.ReplicaControl.SourceDataRoot, "frontend-drain-source-roster"),
		)
		if readerErr != nil {
			return readerErr
		}
		if preparedAckTransport != nil {
			defer func() { resultErr = errors.Join(resultErr, preparedAckTransport.Close()) }()
		}
		if preparedAckReader != nil {
			defer func() { resultErr = errors.Join(resultErr, preparedAckReader.Close()) }()
		}
		// A receiver with a managed source or embedded gateway must carry the
		// explicit physical incarnation required by ReadLatest. Grouped
		// fixtures without source seeds remain the nonmanaged form and have
		// no refresh binding.
		if rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
			if err := server.BindServiceDirectoryRefresh(
				preparedAckReader, profile.LocalIdentity().Node, manifest.NodeIncarnation,
				profile.LocalServiceKeyDigest(),
			); err != nil {
				return err
			}
		}
		var preparedAckInstaller shardservice.FrontendDrainServiceCutInstaller = server
		if !rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
			preparedAckInstaller = rf3NonmanagedPreparedAckInstaller{}
		}
		preparedAckService, serviceErr := shardservice.NewFrontendDrainPreparedAckService(
			shardservice.FrontendDrainPreparedAckServiceOptions{
				Reader: preparedAckReader, Installer: preparedAckInstaller,
				TrustDomain:  profile.LocalIdentity().TrustDomain,
				Authorize:    rf3FrontendDrainPreparedAckAuthorizer(profile, policy),
				ReadDeadline: deadline, WriteDeadline: deadline,
			},
		)
		if serviceErr != nil {
			return serviceErr
		}
		preparedAckControl = preparedAckService
		// The physical source endpoint is fenced by the immutable node lifecycle
		// incarnation in the manifest. Group RuntimeIdentity incarnations advance
		// independently on every reopen and must never be advertised as the
		// physical source identity.
		sourceIncarnation := manifest.NodeIncarnation
		if sourceIncarnation != 0 {
			canonicalSource, sourceErr := gatewayruntime.NewFrontendDrainPreparedAckCutReadService(
				gatewayruntime.FrontendDrainPreparedAckCutReadServiceOptions{
					Authorize: rf3CanonicalSourcePeerAuthorizer(profile),
					ReadCut: func(ctx context.Context) (gateway.FrontendDrainRuntimeCut, error) {
						if canonicalRows == nil {
							return gateway.FrontendDrainRuntimeCut{}, fmt.Errorf("%w: canonical frontend drain rows are not bound on source node=%x", errRF3Serving, profile.LocalIdentity().Node)
						}
						return gateway.ReadFrontendDrainRuntimeCutFromRows(ctx, canonicalRows)
					},
					Profile: profile, PolicyGeneration: policy.Generation(),
					TrafficClass: rafttransport.TrafficShardControl,
					SourceNode:   profile.LocalIdentity().Node, SourceIncarnation: sourceIncarnation,
					SourceServiceKeyDigest: profile.LocalServiceKeyDigest(),
					ReadDeadline:           deadline, WriteDeadline: deadline,
				},
			)
			if sourceErr != nil {
				return sourceErr
			}
			canonicalSourceControl = canonicalSource
		}
	}
	var nodeEnrollment *rf3NodeEnrollment
	if nodeOwner != nil && len(manifest.GatewaySeeds) != 0 {
		nodeEnrollment, err = newRF3NodeEnrollment(manifest, profile, policy, gate, migrationBudget, nodeRuntime, nodeOwner, deadline)
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, nodeEnrollment.Close()) }()
	}
	services := rf3ControlServices{
		membership: membershipControl, observation: observationControl, metrics: metricsControl,
		backup: backupControl, source: donors.Control, action: actionControl,
		split: splitRuntime.action, schema: schemaControl, planObservation: splitRuntime.observation.service,
		admission: splitRuntime.admission, tail: splitRuntime.tail, terminal: splitRuntime.terminal, childPrepare: childPrepareControl,
		sourceOwner:    splitRuntime.sourceOwner,
		restoreServing: restoreServingControl, schemaBuild: schemaBuildControl, capacity: capacityControl,
		preparation: preparationSource, enrollment: enrollmentControl, preparedAck: preparedAckControl, canonicalSource: canonicalSourceControl,
	}
	if nodeEnrollment != nil {
		services.nodeInfo, services.nodeControl, services.bootstrap = nodeEnrollment.info, nodeEnrollment.control, nodeRuntime.receivers
	}
	controlMux, err := services.mux()
	if err != nil {
		return err
	}

	var preparedGateway *rf3EmbeddedGateway
	if embeddedGateway != nil {
		preparedGateway, err = prepareRF3EmbeddedGateway(manifest, frontendProfile, frontendPolicy, nativeTLS, server)
		if err != nil {
			return err
		}
		preparedGateway.config.NodeTLSProfile = profile
		// Followers install a ReadLatest proof from an authenticated source
		// before they open the semantic catalog. Catalog leaders use the local
		// row reader instead; a seed-less fixture must not wait on an empty
		// source reader that can never succeed.
		if rf3ServiceDirectoryRefreshConfigured(manifest, true) {
			preparedGateway.config.CanonicalFrontendDrainRuntimeSource = preparedAckReader
		}
		defer func() { resultErr = errors.Join(resultErr, preparedGateway.remote.Close()) }()
	}
	if server != nil && rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
		if err := server.SetRequireServiceDirectory(true); err != nil {
			return err
		}
	}

	peerCtx, stopPeer := context.WithCancelCause(context.Background())
	controlCtx, stopControl := context.WithCancelCause(context.Background())
	snapshotCtx, stopSnapshot := context.WithCancelCause(context.Background())
	nativeCtx, stopNative := context.WithCancelCause(context.Background())
	defer stopPeer(context.Canceled)
	defer stopControl(context.Canceled)
	defer stopSnapshot(context.Canceled)
	defer stopNative(context.Canceled)
	peerDone := make(chan error, 1)
	peerFinished := false
	peerStarted = true
	go func() { peerDone <- peer.Run(peerCtx) }()
	// Once started, this defer is the sole owner join on every return path,
	// including failures while binding local canonical sources below.
	defer func() {
		stopPeer(context.Canceled)
		if !peerFinished {
			resultErr = errors.Join(resultErr, componentShutdownError(<-peerDone))
		}
		resultErr = finishRF3Serving(resultErr, lanes, servingRegistry)
	}()
	select {
	case <-peer.Started():
	case <-parent.Done():
		return nil
	}
	if !peer.Running() || !peer.Owners().Running() {
		peerErr := <-peerDone
		peerFinished = true
		return errors.Join(errors.New("RF3 peer failed before readiness"), peerErr)
	}
	if nodeEnrollment != nil {
		recoveryCtx, cancelRecovery := context.WithTimeout(parent, rf3EnrollmentRecoveryTimeout)
		err = nodeRuntime.learner.RecoverInstalled(recoveryCtx)
		cancelRecovery()
		if err != nil {
			return err
		}
	}
	pulseDone := make(chan struct{})
	go runRF3Pulse(peerCtx, pulse, pulseDone)
	if manifest.promotedStart {
		// Use the ordinary campaign path only on the preferred voter. One
		// bounded loop per node respects read-authority quarantine and never
		// changes Raft timeouts or the quorum needed for election.
		done := make(chan struct{})
		go func() {
			defer close(done)
			// Allow peer transports to connect, then try at most once per
			// group. Owners serialize observations and enforce election gates.
			timer := time.NewTimer(120 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-peerCtx.Done():
				return
			case <-timer.C:
			}
			ctx, cancel := context.WithTimeout(peerCtx, time.Second)
			defer cancel()
			for _, id := range identities {
				if id.MemberID != 1 {
					continue
				}
				obs, e := peer.Owners().Probe(ctx, id.Group)
				if e == nil && obs.Identity == id && obs.Status.LeaderID == 0 && obs.Status.Applied == 1 {
					_ = peer.Owners().Campaign(ctx, id.Group)
				}
			}
		}()
		defer func() { stopPeer(context.Canceled); <-done }()
	}
	defer func() { stopPeer(context.Canceled); <-pulseDone }()
	var catalogGenesisDone <-chan error
	if manifest.CatalogGenesis != nil {
		if catalogGroup, groupOK := rf3CatalogGenesisGroup(*manifest.CatalogGenesis); groupOK {
			for index := range identities {
				if identities[index].Group != catalogGroup {
					continue
				}
				catalogGenesisDone = startRF3CatalogGenesis(
					parent, manifest.CatalogGenesis, peer.Owners(), actionJournal, profile.LocalIdentity().Node,
					identities[index], commands[index],
				)
				break
			}
		}
	}
	if nodeOwner != nil {
		canonicalRows = newRF3DynamicCatalogRows(peer.Owners(), nodeOwner.store)
	}
	if preparedGateway != nil {
		if err := bindRF3EmbeddedGatewayCanonicalRows(preparedGateway, peer, identities); err != nil {
			return err
		}
		preparedGateway.config.LocalCommit = rf3DirectCommitLookup(gate, schemaActivator, transportRegistry, restoreOperations)
		if canonicalRows == nil {
			canonicalRows = preparedGateway.config.CanonicalFrontendDrainRuntimeRows
		}
		if canonicalRows == nil {
			// The local embedded optimization is intentionally leader-aware and
			// runs before the first election. Keep the physical source route
			// live with the retained catalog owner meanwhile; its serialized
			// probe will begin succeeding as soon as this process is elected,
			// while followers use another authenticated source seed.
			canonicalRows, err = bindRF3RetainedCatalogRows(peer, &preparedSet, commands)
			if err != nil {
				return err
			}
			// Gateway Open reads Config.CanonicalFrontendDrainRuntimeRows, not
			// this local binding. Copy the retained catalog owner onto the
			// embedded config so a first-start leader does not dial an unopened
			// gateway for its own cut.
			preparedGateway.config.CanonicalFrontendDrainRuntimeRows = canonicalRows
		}
	} else if server != nil && canonicalRows == nil {
		canonicalRows, err = bindRF3RetainedCatalogRows(peer, &preparedSet, commands)
		if err != nil {
			return err
		}
	}

	controlAdmission := newRF3AcceptReadyListener(controlListener)
	controlDone := make(chan error, 1)
	go func() {
		controlDone <- controlTLS.Serve(controlCtx, controlAdmission, servicetls.Limits{
			MaxConnections: rf3ControlMaxConnections, MaxHandshakes: rf3ControlMaxHandshakes, HandshakeDeadline: deadline,
		}, func(ctx context.Context, connection rafttransport.PeerConnection) {
			if err := serveRF3ControlStream(ctx, controlMux, connection, rf3ControlIdleTimeout); err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "RF3 control request failed: %v\n", err)
			}
		})
	}()
	snapshotDone := make(chan error, 1)
	snapshotAdmission := newRF3AcceptReadyListener(snapshotListener)
	snapshotAddress := snapshotListener.Addr().String()
	snapshotConcurrency := rf3SnapshotConcurrency(manifest)
	go func() {
		snapshotDone <- snapshotTLS.Serve(snapshotCtx, snapshotAdmission, servicetls.Limits{
			MaxConnections: snapshotConcurrency, MaxHandshakes: snapshotConcurrency,
			HandshakeDeadline: deadline,
		}, func(ctx context.Context, connection rafttransport.PeerConnection) {
			serveCtx, cancel := context.WithTimeout(ctx, rf3SnapshotBootstrapTimeout)
			defer cancel()
			if err := snapshotMux.Serve(serveCtx, connection); err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "RF3 snapshot request failed: %v\n", err)
			}
		})
	}()
	var nativeDone chan error
	var nativeAdmission *rf3AcceptReadyListener
	nativeAddress := "fenced"
	if nativeConfigured {
		nativeDone = make(chan error, 1)
		nativeAdmission = newRF3AcceptReadyListener(nativeListener)
		nativeAddress = nativeListener.Addr().String()
		go func() {
			nativeDone <- server.ServeAuthenticated(
				nativeCtx, nativeAdmission, nativeTLS, deadline,
				rf3NativeMaxConnections, rf3NativeMaxHandshakes,
			)
		}()
	}
	var enrollmentRecoveryDone chan error
	var stopEnrollmentRecovery context.CancelFunc
	if nodeEnrollment != nil {
		recoveryCtx, cancel := context.WithCancel(parent)
		stopEnrollmentRecovery = cancel
		enrollmentRecoveryDone = make(chan error, 1)
		go func() {
			if err := waitRF3ServiceAdmission(recoveryCtx, controlAdmission, snapshotAdmission, nativeAdmission); err != nil {
				enrollmentRecoveryDone <- err
				return
			}
			enrollmentRecoveryDone <- nodeRuntime.learner.Reconcile(recoveryCtx)
		}()
		defer func() {
			cancel()
			if enrollmentRecoveryDone != nil {
				<-enrollmentRecoveryDone
			}
		}()
	}
	var (
		serviceCutReady <-chan struct{}
	)
	if server != nil && rf3ServiceDirectoryRefreshConfigured(manifest, embeddedGateway != nil) {
		refreshCtx, cancelRefresh := context.WithCancel(parent)
		ready := make(chan struct{})
		serviceCutReady = ready
		refreshReader := rf3LatestServiceCutReader(preparedAckReader)
		if canonicalRows != nil {
			refreshReader = rf3PreferLocalServiceCutReader{
				local: rf3LocalCatalogServiceCutReader{
					rows: canonicalRows, profile: profile, policyGeneration: policy.Generation(),
				},
				remote: preparedAckReader,
			}
		}
		initialPoll := time.Second
		if manifest.promotedStart {
			initialPoll = 40 * time.Millisecond
		}
		go func() {
			_ = runRF3FrontendDrainServiceCutRefresh(
				refreshCtx, refreshReader, profile, manifest.NodeIncarnation, server,
				initialPoll, ready,
			)
		}()
		defer cancelRefresh()
	}
	if readAuthorityCache != nil {
		readAuthorityCache.Start(nativeCtx)
	}
	var (
		embeddedGatewayState    *rf3EmbeddedGateway
		embeddedGatewayOpened   chan *rf3EmbeddedGateway
		embeddedGatewayDone     chan error
		stopEmbeddedGateway     context.CancelCauseFunc
		embeddedGatewayFinished bool
	)
	if embeddedGateway != nil {
		gatewayCtx, stopGateway := context.WithCancelCause(context.Background())
		stopEmbeddedGateway = stopGateway
		embeddedGatewayOpened = make(chan *rf3EmbeddedGateway, 1)
		embeddedGatewayDone = make(chan error, 1)
		preparedGateway.config.Activation = promotionActivate
		preparedGateway.config.Prepared = promotionReady
		initialCut := serviceCutReady
		go func() {
			state := preparedGateway
			var result error
			defer func() { embeddedGatewayDone <- errors.Join(result, state.remote.Close()) }()
			if err := waitRF3ServiceAdmission(gatewayCtx, controlAdmission, snapshotAdmission, nativeAdmission); err != nil {
				result = err
				return
			}
			if initialCut != nil {
				if err := waitRF3FrontendDrainServiceCutReady(gatewayCtx, initialCut); err != nil {
					result = fmt.Errorf("%w: wait for canonical frontend drain cut: %v", errRF3Serving, err)
					return
				}
			}
			runtime, openErr := gatewayruntime.Open(gatewayCtx, state.config)
			if openErr != nil {
				result = fmt.Errorf("%w: open embedded gateway: %v", errRF3Serving, openErr)
				return
			}
			state.runtime = runtime
			serveDone := make(chan error, 1)
			go func() { serveDone <- state.runtime.Serve(gatewayCtx) }()
			var serveErr error
			select {
			case <-state.runtime.Ready():
				// Publish the state only after optional controllers, PostgreSQL,
				// and every configured frontend listener have started. Open's
				// catalog recovery is already complete at this point.
				embeddedGatewayOpened <- state
				serveErr = <-serveDone
			case serveErr = <-serveDone:
				// A startup failure before Ready must still enter the common
				// node shutdown path, without advertising frontend readiness.
			case <-gatewayCtx.Done():
				serveErr = <-serveDone
			}
			result = errors.Join(serveErr, state.runtime.Close())
		}()
	}
	var primary error
	controlFinished, snapshotFinished, nativeFinished := false, false, false
	frontendStartupCanceled := false
	// Catalog genesis, election, and the first canonical cut regularly take
	// longer than one RPC deadline. Native stays fail-closed until the cut is
	// installed. Do not wait for that cut before advertising process readiness:
	// an external gateway is started only after shards are ready, and blocking
	// here deadlocks first-start refresh against an unopened publisher.
	for primary == nil && !frontendStartupCanceled {
		waitingGateway := embeddedGatewayOpened != nil && embeddedGatewayState == nil
		if !waitingGateway {
			break
		}
		select {
		case <-promotionReady:
			promotionReady = nil
			promotionGate = manifest.promotionGate
			fmt.Fprintln(os.Stderr, "vibedb-shard promotion preflight complete")
		case <-promotionGate:
			promotionGate = nil
			if err := checkRF3Activation(initial); err != nil {
				primary = err
			} else if err := reloadPreparedRF3Groups(parent, &initial, profile, peer, adoptedInventory, schemaActivator, readAuthorityCache, nodeOwner); err != nil {
				primary = fmt.Errorf("open promoted user groups: %w", err)
			} else {
				servingGroups.Add(int64(len(initial.Groups) - len(preparedSet.groups)))
				close(promotionActivate)
			}
		case embeddedGatewayState = <-embeddedGatewayOpened:
			embeddedGatewayOpened = nil
		case <-serviceCutReady:
			serviceCutReady = nil
		case <-diagnostics:
			emitRF3DiagnosticSnapshotWithResources(manifest, profile, nodeOwner, server, nil, &diagnosticSerial, adoptedInventory, preparedSet.groups, schemaActivator, progressMetrics, runtimes, peer.Owners(), rf3AuthorityDiagnostics{
				RoundMetrics: peer.Owners().ReadAuthorityRoundMetrics,
				Evidence:     peer.Owners().ReadAuthorityEvidence,
			})
		case err := <-embeddedGatewayDone:
			embeddedGatewayFinished = true
			primary = fmt.Errorf("RF3 embedded gateway stopped during startup: %w", err)
		case err := <-enrollmentRecoveryDone:
			enrollmentRecoveryDone = nil
			if err != nil && parent.Err() == nil {
				primary = fmt.Errorf("RF3 enrollment recovery: %w", err)
			}
		case err := <-catalogGenesisDone:
			catalogGenesisDone = nil
			if err != nil {
				primary = fmt.Errorf("RF3 catalog genesis: %w", err)
			}
		case <-parent.Done():
			// Parent cancellation is the normal lifecycle request.
			frontendStartupCanceled = true
			if stopEmbeddedGateway != nil {
				stopEmbeddedGateway(context.Cause(parent))
			}
		case err := <-peerDone:
			primary, peerFinished = fmt.Errorf("RF3 peer stopped during frontend startup: %w", err), true
		case err := <-controlDone:
			primary, controlFinished = fmt.Errorf("RF3 control listener stopped during frontend startup: %w", err), true
		case err := <-snapshotDone:
			primary, snapshotFinished = fmt.Errorf("RF3 snapshot listener stopped during frontend startup: %w", err), true
		case err := <-nativeDone:
			primary, nativeFinished = fmt.Errorf("RF3 native listener stopped during frontend startup: %w", err), true
		}
	}
	var pitrArchiver *pitrShardArchiver
	if manifest.PITR != nil && manifest.PITR.Enabled() && primary == nil && !frontendStartupCanceled {
		var pitrErr error
		pitrArchiver, pitrErr = startRF3PITRArchiver(parent, manifest.PITR, preparedSet.groups, nodeOwner)
		if pitrErr != nil {
			primary = fmt.Errorf("RF3 PITR archiver startup: %w", pitrErr)
		}
	}
	topology := "RF3"
	if manifest.DevelopmentOnly {
		topology = "RF1-development-only-no-HA"
	}
	if primary == nil && !frontendStartupCanceled {
		shardReady.Store(true)
		gatewayAddress := "disabled"
		if embeddedGatewayState != nil && embeddedGatewayState.runtime.Listener() != nil {
			gatewayAddress = embeddedGatewayState.runtime.Listener().Addr().String()
		}
		fmt.Fprintf(os.Stderr,
			"vibedb-shard %s ready distribution=%q shard=%q member=%d replica-set=%d peer=%s native=%s snapshot=%s control=%s gateway=%s\n",
			topology,
			base.Binding.Distribution, base.Binding.Shard, base.Binding.MemberID,
			runtimePublication.ReplicaSetVersion, peerListener.Addr(), nativeAddress,
			snapshotAddress, controlListener.Addr(), gatewayAddress,
		)
		for {
			select {
			case <-diagnostics:
				emitRF3DiagnosticSnapshotWithResources(manifest, profile, nodeOwner, server, embeddedGatewayState, &diagnosticSerial, adoptedInventory, preparedSet.groups, schemaActivator, progressMetrics, runtimes, peer.Owners(), rf3AuthorityDiagnostics{
					RoundMetrics: peer.Owners().ReadAuthorityRoundMetrics,
					Evidence:     peer.Owners().ReadAuthorityEvidence,
				})
				continue
			case <-manifest.reloadSignals:
				if err := reloadPreparedRF3Groups(parent, &manifest, profile, peer, adoptedInventory, schemaActivator, readAuthorityCache, nodeOwner); err != nil {
					fmt.Fprintf(os.Stderr, "RF3 prepared group reload refused: %v\n", err)
				}
				continue
			case <-parent.Done():
				// A requested shutdown is not an error. Component failures observed below
				// remain visible unless they are the expected cancellation result.
			case err := <-peerDone:
				primary, peerFinished = fmt.Errorf("RF3 peer stopped: %w", err), true
			case err := <-controlDone:
				primary, controlFinished = fmt.Errorf("RF3 control listener stopped: %w", err), true
			case err := <-snapshotDone:
				primary, snapshotFinished = fmt.Errorf("RF3 snapshot listener stopped: %w", err), true
			case err := <-nativeDone:
				primary, nativeFinished = fmt.Errorf("RF3 native listener stopped: %w", err), true
			case err := <-embeddedGatewayDone:
				embeddedGatewayFinished = true
				primary = fmt.Errorf("RF3 embedded gateway stopped: %w", err)
			case err := <-enrollmentRecoveryDone:
				enrollmentRecoveryDone = nil
				if err == nil || parent.Err() != nil {
					continue
				}
				primary = fmt.Errorf("RF3 enrollment recovery: %w", err)
			case err := <-catalogGenesisDone:
				catalogGenesisDone = nil
				if err != nil {
					primary = fmt.Errorf("RF3 catalog genesis: %w", err)
				} else {
					// Finishing the one-time initializer is not a request to stop
					// the physical node. In particular, standalone catalog voters
					// must keep serving the cut that their followers need to open.
					continue
				}
			}
			break
		}
	}

	if stopEnrollmentRecovery != nil {
		stopEnrollmentRecovery()
		if enrollmentRecoveryDone != nil {
			primary = errors.Join(primary, componentShutdownError(<-enrollmentRecoveryDone))
			enrollmentRecoveryDone = nil
		}
	}
	// Fence and join client ingress before retiring Owner/Host/runtime.
	if stopEmbeddedGateway != nil {
		stopEmbeddedGateway(context.Canceled)
		if embeddedGatewayState != nil {
			primary = errors.Join(primary, embeddedGatewayState.runtime.Drain(context.Background()))
		}
		if embeddedGatewayDone != nil && !embeddedGatewayFinished {
			primary = errors.Join(primary, componentShutdownError(<-embeddedGatewayDone))
		}
	}
	if nativeConfigured {
		stopNative(context.Canceled)
		if !nativeFinished {
			primary = errors.Join(primary, componentShutdownError(<-nativeDone))
		}
	}
	stopSnapshot(context.Canceled)
	if !snapshotFinished {
		primary = errors.Join(primary, componentShutdownError(<-snapshotDone))
	}
	stopControl(context.Canceled)
	if !controlFinished {
		primary = errors.Join(primary, componentShutdownError(<-controlDone))
	}
	if pitrArchiver != nil {
		flushCtx, cancelFlush := context.WithTimeout(context.Background(), rf3PITRShutdownFlushTimeout)
		primary = errors.Join(primary, pitrArchiver.Close(flushCtx))
		cancelFlush()
	}
	primary = errors.Join(primary, splitRuntime.Close())
	splitRuntime = nil
	return primary
}

// newRF3ControlMux is the stable composition boundary for all authenticated
// shard-control operations. Snapshot source export and mutating replica
// actions remain optional until their durable local journals are opened; when
// supplied they share the same TLS listener and connection concurrency bound.
func newRF3ControlMux(
	membership, observation, metrics, backup, source, action, split, schema, planObservation, admission, tail,
	terminal, childPrepare, restoreServing, schemaBuild shardcontrol.Handler,
	capacity ...shardcontrol.Handler,
) (*shardcontrol.Mux, error) {
	services := rf3ControlServices{
		membership: membership, observation: observation, metrics: metrics, backup: backup,
		source: source, action: action, split: split, schema: schema, planObservation: planObservation,
		admission: admission, tail: tail, terminal: terminal, childPrepare: childPrepare,
		restoreServing: restoreServing, schemaBuild: schemaBuild,
	}
	if len(capacity) > 0 {
		services.capacity = capacity[0]
	}
	if len(capacity) > 1 {
		services.preparation = capacity[1]
	}
	if len(capacity) > 2 {
		services.enrollment = capacity[2]
	}
	if len(capacity) > 3 {
		services.preparedAck = capacity[3]
	}
	if len(capacity) > 4 {
		services.canonicalSource = capacity[4]
	}
	return services.mux()
}

// newRF3EnrollmentControlService authorizes and applies exactly one
// certified physical-peer enrollment per authenticated shard-control stream.
// It uses the same TLS-identity and CapabilityMembership trust boundary as
// shardservice.NewMembershipGrantControlService: the caller (the gateway) is
// authenticated and authorized once by Authorize, and its enrollment content
// is then trusted the same way an authorized caller's membership grant
// content already is. Every further consistency check (roster digest,
// replica-set version, directory-revision fencing, duplicate/local-member
// rejection) is enforced locally by the registry itself.
func newRF3EnrollmentControlService(
	registry *rafttransport.StaticRegistry, policy *serviceauthz.Policy, deadline rafttransport.DeadlineFunc,
	onEnrolled func(rafttransport.EnrollmentIntent) error,
) (*rafttransport.EnrollmentControlService, error) {
	authorize := func(
		_ context.Context, connection rafttransport.PeerConnection, intent rafttransport.EnrollmentIntent,
	) error {
		identity := connection.PeerIdentity()
		if identity.TrustDomain != intent.Domain ||
			policy.Check(identity.Node, serviceauthz.CapabilityMembership) != serviceauthz.DecisionAllow {
			return rafttransport.ErrEnrollmentControlUnauthorized
		}
		return nil
	}
	verifier := rafttransport.EnrollmentVerifierFunc(func(rafttransport.EnrollmentIntent) error { return nil })
	return rafttransport.NewEnrollmentControlService(rafttransport.EnrollmentControlServiceOptions{
		Registry: registry, Verifier: verifier, Authorize: authorize,
		OnEnrolled:   onEnrolled,
		ReadDeadline: deadline, WriteDeadline: deadline,
	})
}

func hasRestoredRF3PreparingMarker(sqlPath string) (bool, error) {
	_, found, err := restoredRF3PreparingOperation(sqlPath)
	return found, err
}

func rf3PreparingMarkerReadError(sqlPath string) error {
	_, err := readRF3BoundedFile(filepath.Join(filepath.Dir(sqlPath), "restore_preparing"), 37)
	return err
}

func validateRestoredRF3Bootstrap(wal rf3RecoveryLog, sqlPath string, member uint64) ([32]byte, error) {
	base, err := wal.Snapshot()
	if err != nil {
		return [32]byte{}, err
	}
	operation, ordinal, _, restored, err := kubeoperator.RestoreBootstrapOperation(base)
	if err != nil {
		return [32]byte{}, err
	}
	marker, err := readRF3BoundedFile(filepath.Join(filepath.Dir(sqlPath), "restore_preparing"), 37)
	if !restored {
		if errors.Is(err, os.ErrNotExist) {
			return [32]byte{}, nil
		}
		return [32]byte{}, errors.Join(errRF3Serving, err)
	}
	if err != nil || len(marker) != 37 || member == 0 || member > 3 ||
		[32]byte(marker[:32]) != operation || binary.BigEndian.Uint32(marker[32:36]) != ordinal ||
		uint64(marker[36])+1 != member {
		return [32]byte{}, errors.Join(errRF3Serving, err)
	}
	return operation, nil
}

func restoredRF3PreparingOperation(sqlPath string) ([32]byte, bool, error) {
	if sqlPath == "" {
		return [32]byte{}, false, errRF3Serving
	}
	path := filepath.Join(filepath.Dir(sqlPath), "restore_preparing")
	raw, err := readRF3BoundedFile(path, 37)
	if errors.Is(err, os.ErrNotExist) {
		return [32]byte{}, false, nil
	}
	if err != nil || len(raw) != 37 {
		return [32]byte{}, false, errors.Join(errRF3Serving, err)
	}
	var digest [32]byte
	copy(digest[:], raw[:32])
	if digest == ([32]byte{}) || raw[36] >= 3 {
		return [32]byte{}, false, errRF3Serving
	}
	return digest, true, nil
}

func newRF3SnapshotMux(source, artifact shardcontrol.Handler) (*shardcontrol.Mux, error) {
	routes := make([]shardcontrol.Route, 0, 2)
	if source != nil {
		routes = append(routes, shardcontrol.Route{
			Discriminator: snapshottransfer.RequestDiscriminator(), Handler: source,
		})
	}
	if artifact != nil {
		routes = append(routes, shardcontrol.Route{
			Discriminator: splitartifact.RequestDiscriminator(), Handler: artifact,
		})
	}
	return shardcontrol.NewForTraffic(rafttransport.TrafficSnapshot, routes...)
}

func loadRF3RetainedIdentities(manifest rf3Manifest) (
	sqldriver.ReplicatedShardStoreIdentity,
	sqldriver.ReplicatedApplyIdentity,
	error,
) {
	var base sqldriver.ReplicatedShardStoreIdentity
	if err := loadRF3IdentityFile(manifest.SQL.IdentityPath, &base); err != nil {
		return base, sqldriver.ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: SQL identity: %v", errRF3Serving, err,
		)
	}
	var apply sqldriver.ReplicatedApplyIdentity
	if err := loadRF3IdentityFile(manifest.SQL.ApplyIdentityPath, &apply); err != nil {
		return base, apply, fmt.Errorf("%w: apply identity: %v", errRF3Serving, err)
	}
	lineageBase, lineageApply, retained, err := sqldriver.RetainedReplicatedSchemaLineageIdentity(manifest.SQL.Path, base, apply)
	if err != nil {
		return base, apply, fmt.Errorf("%w: retained schema lineage: %v", errRF3Serving, err)
	}
	if retained {
		base, apply = lineageBase, lineageApply
	}
	publishedBase, publishedApply, published, err :=
		sqldriver.PublishedReplicatedSchemaActivationIdentity(manifest.SQL.Path)
	if err != nil {
		return base, apply, fmt.Errorf("%w: published schema identity: %v", errRF3Serving, err)
	}
	if published {
		if !rf3SchemaSuccessorMatchesRetained(base, apply, publishedBase, publishedApply) {
			return base, apply, fmt.Errorf("%w: published schema identity diverges from retained source", errRF3Serving)
		}
		base, apply = publishedBase, publishedApply
	}
	return base, apply, nil
}

// loadRF3OriginManifestDigest returns the immutable member-local authority
// used to bind split runtime state. Schema generations replace relation
// bundles, but they do not replace the prepared member root; using the current
// relation digest here would strand authenticated split state after every DDL.
func loadRF3OriginManifestDigest(manifest rf3Manifest) ([32]byte, error) {
	var base sqldriver.ReplicatedShardStoreIdentity
	if err := loadRF3IdentityFile(manifest.SQL.IdentityPath, &base); err != nil {
		return [32]byte{}, fmt.Errorf("%w: split runtime origin identity: %v", errRF3Serving, err)
	}
	if base.RelationManifestDigest == ([32]byte{}) {
		return [32]byte{}, fmt.Errorf("%w: split runtime origin manifest is empty", errRF3Serving)
	}
	return base.RelationManifestDigest, nil
}

func rf3SchemaSuccessorMatchesRetained(
	retained sqldriver.ReplicatedShardStoreIdentity,
	retainedApply sqldriver.ReplicatedApplyIdentity,
	published sqldriver.ReplicatedShardStoreIdentity,
	publishedApply sqldriver.ReplicatedApplyIdentity,
) bool {
	return rf3SchemaSuccessorMismatch(retained, retainedApply, published, publishedApply) == nil
}

func rf3SchemaSuccessorMismatch(
	retained sqldriver.ReplicatedShardStoreIdentity,
	retainedApply sqldriver.ReplicatedApplyIdentity,
	published sqldriver.ReplicatedShardStoreIdentity,
	publishedApply sqldriver.ReplicatedApplyIdentity,
) error {
	if retained.Equal(published) && retainedApply.Equal(publishedApply) {
		return nil
	}
	if retained.Binding.Authority.SchemaGeneration == ^uint64(0) ||
		published.Binding.Authority.SchemaGeneration !=
			retained.Binding.Authority.SchemaGeneration+1 {
		return fmt.Errorf("schema successor generation mismatch: retained=%d published=%d",
			retained.Binding.Authority.SchemaGeneration, published.Binding.Authority.SchemaGeneration)
	}
	wantBinding := retained.Binding
	wantBinding.Authority.SchemaGeneration++
	wantApply := retainedApply
	wantApply.ValidationDigest = publishedApply.ValidationDigest
	if published.Binding != wantBinding {
		return fmt.Errorf("schema successor binding mismatch: retained member=%d store=%x published member=%d store=%x",
			retained.Binding.MemberID, retained.Binding.StoreID, published.Binding.MemberID, published.Binding.StoreID)
	}
	tableValid := published.UserTable != "" &&
		(retained.UserTable != gateway.ReplicatedCatalogTable || published.UserTable == retained.UserTable) &&
		(retained.UserTable == gateway.ReplicatedCatalogTable || published.UserTable != gateway.ReplicatedCatalogTable)
	if published.LogID != retained.LogID || !tableValid {
		return fmt.Errorf("schema successor store mismatch: log=%t table=%t",
			published.LogID == retained.LogID, tableValid)
	}
	if !publishedApply.Equal(wantApply) {
		return fmt.Errorf("schema successor apply mismatch: storage=%t capture=%t profile=%t limits=%t placement=%t digest=%t",
			publishedApply.Storage == wantApply.Storage,
			publishedApply.CaptureStorage == wantApply.CaptureStorage,
			publishedApply.ValidationProfile == wantApply.ValidationProfile,
			publishedApply.SystemLimits == wantApply.SystemLimits && publishedApply.CaptureLimits == wantApply.CaptureLimits,
			publishedApply.Placement.Equal(wantApply.Placement),
			publishedApply.ValidationDigest == wantApply.ValidationDigest)
	}
	return nil
}

type rf3IdentityDecoder interface{ UnmarshalJSON([]byte) error }

func loadRF3IdentityFile(path string, target rf3IdentityDecoder) error {
	data, err := readRF3BoundedFile(path, rf3IdentityFileBytes)
	if err != nil {
		return err
	}
	return target.UnmarshalJSON(data)
}

func loadRF3WALKey(id, path string) (raftstore.Key, error) {
	if id == "" || len(id) > raftstore.MaxKeyIDBytes {
		return raftstore.Key{}, fmt.Errorf("%w: invalid WAL key ID", errRF3Serving)
	}
	material, err := readRF3BoundedFile(path, 32)
	if err != nil || len(material) != 32 {
		clear(material)
		return raftstore.Key{}, fmt.Errorf(
			"%w: WAL key material must be exactly 32 bytes", errRF3Serving,
		)
	}
	key := raftstore.Key{ID: id}
	copy(key.Material[:], material)
	clear(material)
	return key, nil
}

func readRF3BoundedFile(path string, maximum int) ([]byte, error) {
	if path == "" || maximum <= 0 {
		return nil, errRF3Serving
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > int64(maximum) {
		return nil, errors.Join(errRF3Serving, err)
	}
	data := make([]byte, int(info.Size()))
	if _, err := io.ReadFull(file, data); err != nil {
		return nil, err
	}
	var trailing [1]byte
	if count, readErr := file.Read(trailing[:]); count != 0 || !errors.Is(readErr, io.EOF) {
		return nil, errRF3Serving
	}
	return data, nil
}

func validateRF3Addresses(manifest rf3Manifest) error {
	if manifest.Listeners.Peer == manifest.Listeners.Native ||
		manifest.Listeners.Peer == manifest.Listeners.Snapshot ||
		manifest.Listeners.Peer == manifest.Listeners.Control ||
		manifest.Listeners.Native == manifest.Listeners.Snapshot ||
		manifest.Listeners.Native == manifest.Listeners.Control ||
		manifest.Listeners.Snapshot == manifest.Listeners.Control {
		return fmt.Errorf("%w: peer, native, snapshot, and control listeners must differ", errRF3Serving)
	}
	if err := validateRF3Address(manifest.Listeners.Peer, true); err != nil {
		return err
	}
	if err := validateRF3Address(manifest.Listeners.Native, true); err != nil {
		return err
	}
	if err := validateRF3Address(manifest.Listeners.Snapshot, true); err != nil {
		return err
	}
	if err := validateRF3Address(manifest.Listeners.Control, true); err != nil {
		return err
	}
	for _, bundle := range manifest.groupBundles() {
		for _, member := range bundle.Members[:bundle.MemberCount] {
			if err := validateRF3Address(member.PeerAddress, false); err != nil {
				return err
			}
			if member.NativeAddress != "" {
				if err := validateRF3Address(member.NativeAddress, false); err != nil {
					return err
				}
			}
		}
		if target := bundle.EnrolledTarget; target != nil {
			for _, address := range [...]string{target.PeerAddress, target.NativeAddress, target.SnapshotAddress, target.ControlAddress} {
				if err := validateRF3Address(address, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validateRF3Address(address string, listener bool) error {
	host, port, err := net.SplitHostPort(address)
	value, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || value == 0 || !listener && host == "" {
		return fmt.Errorf("%w: invalid network address %q", errRF3Serving, address)
	}
	return nil
}

func groupFromBinding(binding sqldriver.ReplicatedShardStoreBinding) raftmember.GroupKey {
	return raftmember.GroupKey{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
	}
}

func walIdentityFromBinding(binding sqldriver.ReplicatedShardStoreBinding) raftstore.Identity {
	return raftstore.Identity{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		Distribution: binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		MemberID: binding.MemberID, StoreID: binding.StoreID,
	}
}

func rf3NativeServingAuthority(
	registry *rafttransport.StaticRegistry,
	manifest rf3Manifest,
	group raftmember.GroupKey,
	base sqldriver.ReplicatedShardStoreIdentity,
) func(raftservice.ServingState) bool {
	return func(state raftservice.ServingState) bool {
		if registry == nil || state.Identity.Group != group ||
			state.Identity.MemberID != base.Binding.MemberID ||
			state.Identity.StoreID != base.Binding.StoreID || !state.Command.Valid() {
			return false
		}
		version, voters, found := registry.ReplicaSetVoterCount(group)
		if !found || version != state.Command.ReplicaSetVersion {
			return false
		}
		role, err := registry.Role(group, base.Binding.MemberID)
		if err != nil || role != rafttransport.MemberVoter {
			return false
		}
		if target := manifest.EnrolledTarget; target != nil &&
			base.Binding.MemberID == target.MemberID {
			initial := base.Binding.Authority
			if state.Command.OwnershipEpoch <= initial.OwnershipEpoch ||
				state.Command.RoutingVersion <= initial.RoutingVersion ||
				state.Command.RouteGeneration <= initial.RouteGeneration {
				return false
			}
			if voters == rf3ManifestMembers {
				return true
			}
			// After its original handoff, this replica is an ordinary voter
			// during later replacements. The new grant's certified initial
			// RF3 proves admission before that replacement's RF4 transition.
			grant, installed, err := registry.CurrentTransitionGrant(group)
			if voters == rf3ManifestMembers+1 && err == nil && installed && grant.Valid() &&
				grant.TargetMember != target.MemberID && version > grant.InitialReplicaSetVersion {
				for _, member := range grant.InitialVoters {
					if member == target.MemberID {
						return true
					}
				}
			}
			return false
		}
		return true
	}
}

// A promoted target can lead RF4 before it is allowed to serve public data.
// The exact installed move grant must nevertheless remain discoverable, and a
// catalog target must be able to journal its own move to reach the final RF3.
// The native listener authenticates and authorizes these capabilities first;
// owner admission still enforces the current complete serving fence.
func rf3NativeMoveAuthority(
	registry *rafttransport.StaticRegistry,
	manifest rf3Manifest,
	group raftmember.GroupKey,
	base sqldriver.ReplicatedShardStoreIdentity,
) func(raftservice.ServingState, *shardservice.ReplicatedRequest) bool {
	return func(state raftservice.ServingState, request *shardservice.ReplicatedRequest) bool {
		target := manifest.EnrolledTarget
		if registry == nil || target == nil || request == nil ||
			state.Identity.Group != group || state.Identity.MemberID != target.MemberID ||
			state.Identity.MemberID != base.Binding.MemberID ||
			state.Identity.StoreID != target.StoreID || state.Identity.StoreID != base.Binding.StoreID ||
			state.Identity.Distribution != base.Binding.Distribution || state.Identity.Shard != base.Binding.Shard ||
			state.Identity.AllocationGeneration != base.Binding.AllocationGeneration || !state.Command.Valid() ||
			request.Fence.Group != group ||
			request.Fence.AllocationGeneration != state.Identity.AllocationGeneration {
			return false
		}
		version, voters, found := registry.ReplicaSetVoterCount(group)
		if !found || version != state.Command.ReplicaSetVersion {
			return false
		}
		role, err := registry.Role(group, target.MemberID)
		if err != nil || role != rafttransport.MemberVoter {
			return false
		}
		if voters != rf3ManifestMembers+1 {
			return false
		}
		grant, found, err := registry.CurrentTransitionGrant(group)
		if err != nil || !found || !grant.Valid() || grant.Group != group ||
			grant.TargetMember != target.MemberID || grant.TargetNode != [16]byte(target.NodeID) {
			return false
		}
		if request.Capability == serviceauthz.CapabilityTopology {
			return rf3CatalogMoveRequest(base, request)
		}
		if request.Capability != serviceauthz.CapabilityMembership {
			return false
		}
		if request.Operation == shardservice.ReplicatedProbe {
			return request.Membership == (shardservice.ReplicatedMembershipRequest{})
		}
		membership := request.Membership
		return request.Operation == shardservice.ReplicatedMembership &&
			membership.ExpectedReplicaSetVersion == state.Command.ReplicaSetVersion &&
			membership.TransitionID == grant.TransitionID &&
			membership.MetadataEpoch == grant.MetadataEpoch &&
			membership.CatalogGeneration == grant.CatalogGeneration &&
			membership.SourceMember == grant.SourceMember &&
			membership.TargetMember == grant.TargetMember
	}
}

func rf3CatalogMoveRequest(base sqldriver.ReplicatedShardStoreIdentity, request *shardservice.ReplicatedRequest) bool {
	if base.Binding.Distribution != string(gateway.ReplicatedCatalogDistribution) ||
		base.Binding.Shard != string(gateway.ReplicatedCatalogShard) || base.UserTable != gateway.ReplicatedCatalogTable {
		return false
	}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return true
	case shardservice.ReplicatedReadLeader:
		return request.Relation == 1
	case shardservice.ReplicatedPropose:
		command, err := replication.OpenCommand(request.Command)
		if err != nil || command.AuthorityClass != replication.CommandAuthorityTopology ||
			!bytes.Equal(command.Distribution, []byte(gateway.ReplicatedCatalogDistribution)) ||
			!bytes.Equal(command.Shard, []byte(gateway.ReplicatedCatalogShard)) {
			return false
		}
		switch command.Kind() {
		case replication.CommandSessionOpen, replication.CommandSessionRenew, replication.CommandSessionRevoke,
			replication.CommandSessionRetire, replication.CommandSessionRelease:
			return true
		case replication.CommandMutationBatch:
			batches := command.RelationBatches()
			return batches.Next() && batches.Batch().Relation == 1 && !batches.Next()
		}
	}
	return false
}

func buildRF3Roster(
	manifest rf3Manifest,
	group raftmember.GroupKey,
	localMember uint64,
	publication raftmodel.Publication,
) ([]rafttransport.Member, []rafttransport.NodeID, rafttransport.RawPeerDialFunc, bool, error) {
	return buildRF3RosterWithEnrolledTarget(manifest, group, localMember, publication, nil)
}

func buildRF3RosterWithEnrolledTarget(
	manifest rf3Manifest,
	group raftmember.GroupKey,
	localMember uint64,
	publication raftmodel.Publication,
	dynamicTarget *rf3ManifestEnrolledTarget,
) ([]rafttransport.Member, []rafttransport.NodeID, rafttransport.RawPeerDialFunc, bool, error) {
	conf := publication.ConfState
	if publication.ReplicaSetVersion == 0 ||
		raftmodel.ValidateConfState(conf, publication.ReplicaSetVersion) != nil ||
		len(conf.GetVotersOutgoing()) != 0 || len(conf.GetLearnersNext()) != 0 || conf.GetAutoLeave() {
		return nil, nil, nil, false, fmt.Errorf("%w: unsupported durable membership cut", errRF3Serving)
	}
	voters, learners := conf.GetVoters(), conf.GetLearners()
	target := manifest.EnrolledTarget
	if dynamicTarget != nil {
		if target != nil && *target != *dynamicTarget {
			return nil, nil, nil, false, fmt.Errorf("%w: enrolled target differs from durable endpoint receipt", errRF3Serving)
		}
		target = dynamicTarget
	}
	configured := make([]rf3ManifestMember, 0, rf3ManifestMembers+1)
	configured = append(configured, manifest.memberRoster()...)
	if target != nil {
		configured = append(configured, rf3ManifestMember{
			MemberID: target.MemberID, NodeID: target.NodeID, PeerAddress: target.PeerAddress,
		})
	}
	if !supportedRF3MembershipCutWithTarget(manifest, target, voters, learners) {
		return nil, nil, nil, false, fmt.Errorf("%w: durable membership differs from enrolled roster", errRF3Serving)
	}
	members := make([]rafttransport.Member, len(configured))
	remote := make([]rafttransport.NodeID, 0, len(configured)-1)
	localFound := false
	localNativeAuthorized := false
	nodes := make([]rafttransport.NodeID, len(configured))
	addresses := make([]string, len(configured))
	for index, configured := range configured {
		role := rafttransport.MemberEnrolled
		if slices.Contains(voters, configured.MemberID) {
			role = rafttransport.MemberVoter
		} else if slices.Contains(learners, configured.MemberID) {
			role = rafttransport.MemberLearner
		}
		members[index] = rafttransport.Member{
			Group: group, ReplicaSetVersion: publication.ReplicaSetVersion,
			MemberID: configured.MemberID, Node: configured.NodeID,
			Role: role,
		}
		nodes[index], addresses[index] = configured.NodeID, configured.PeerAddress
		if configured.MemberID == localMember {
			localFound = true
			localNativeAuthorized = role == rafttransport.MemberVoter ||
				target != nil && configured.MemberID == target.MemberID
		} else {
			remote = append(remote, configured.NodeID)
		}
	}
	if !localFound {
		return nil, nil, nil, false, fmt.Errorf("%w: retained member is absent from enrolled roster", errRF3Serving)
	}
	dialer := net.Dialer{Timeout: rf3NetworkTimeout}
	dial := func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
		for index := range nodes {
			if nodes[index] == node {
				return dialer.DialContext(ctx, "tcp", addresses[index])
			}
		}
		return nil, rafttransport.ErrNodeNotFound
	}
	return members, remote, dial, localNativeAuthorized, nil
}

func supportedRF3MembershipCutWithTarget(
	manifest rf3Manifest,
	target *rf3ManifestEnrolledTarget,
	voters, learners []uint64,
) bool {
	base := make([]uint64, len(manifest.memberRoster()))
	for index, member := range manifest.memberRoster() {
		base[index] = member.MemberID
	}
	if manifest.DevelopmentOnly {
		return target == nil && len(learners) == 0 && slices.Equal(voters, base)
	}
	if len(base) != rf3ManifestMembers {
		return false
	}
	if target != nil {
		if len(learners) == 1 && learners[0] == target.MemberID && slices.Equal(voters, base) {
			return true
		}
		if len(learners) != 0 {
			return false
		}
		all := append(slices.Clone(base), target.MemberID)
		slices.Sort(all)
		if slices.Equal(voters, base) || slices.Equal(voters, all) {
			return true
		}
		if len(voters) != rf3ManifestMembers || !slices.Contains(voters, target.MemberID) {
			return false
		}
		for _, voter := range voters {
			if voter != target.MemberID && !slices.Contains(base, voter) {
				return false
			}
		}
		return true
	}
	return len(learners) == 0 && slices.Equal(voters, base)
}

func commandFenceFromPublication(
	authority sqldriver.ReplicatedAuthorityProfile,
	identity raftmember.RuntimeIdentity,
	replicaSetVersion uint64,
) raftservice.CommandFence {
	return raftservice.CommandFence{
		ReplicaSetVersion:      replicaSetVersion,
		ActivePolicyGeneration: authority.ActivePolicyGeneration,
		ProtectionEpoch:        authority.ProtectionEpoch, OwnershipEpoch: authority.OwnershipEpoch,
		SchemaGeneration:       authority.SchemaGeneration,
		RelationManifestDigest: identity.RelationManifestDigest,
		RoutingVersion:         authority.RoutingVersion, RouteGeneration: authority.RouteGeneration,
	}
}

// currentRF3CommandFence derives the serving command from the machine's
// authenticated durable fence. The SQL catalog binding remains the
// immutable physical identity, while ownership and routing generations may
// advance in the applied state after a membership or range transition.
func currentRF3CommandFence(
	apply *sqldriver.ReplicatedApply,
	identity raftmember.RuntimeIdentity,
	publication raftmodel.Publication,
) (raftservice.CommandFence, error) {
	if apply == nil {
		return raftservice.CommandFence{}, errRF3Serving
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return raftservice.CommandFence{}, err
	}
	livePublication, fence, err := apply.PublishedWithSnapshotAuthorizationFence()
	if err != nil {
		return raftservice.CommandFence{}, err
	}
	if livePublication.ReplicaSetVersion != publication.ReplicaSetVersion ||
		!proto.Equal(livePublication.ConfState, publication.ConfState) {
		return raftservice.CommandFence{}, fmt.Errorf("%w: live publication changed during command fence capture", errRF3Serving)
	}
	return commandFenceFromSnapshotFence(profile, fence, identity, livePublication)
}

func commandFenceFromSnapshotFence(
	profile sqldriver.ReplicatedApplyCapacityProfile,
	fence replicatedstate.SnapshotFence,
	identity raftmember.RuntimeIdentity,
	publication raftmodel.Publication,
) (raftservice.CommandFence, error) {
	if fence.ReplicaSetVersion != publication.ReplicaSetVersion ||
		fence.RelationManifestDigest != profile.RelationManifestDigest ||
		fence.RelationManifestDigest != identity.RelationManifestDigest ||
		!rf3CurrentFenceMatchesProfile(fence.Binding, profile.Binding, identity) {
		return raftservice.CommandFence{}, fmt.Errorf("%w: live applied fence differs from immutable profile", errRF3Serving)
	}
	authority := profile.Binding.Authority
	authority.ActivePolicyGeneration = fence.Binding.ActivePolicyGeneration
	authority.ProtectionEpoch = fence.Binding.ProtectionEpoch
	authority.OwnershipEpoch = fence.Binding.OwnershipEpoch
	authority.SchemaGeneration = fence.Binding.SchemaGeneration
	authority.RoutingVersion = fence.Binding.RoutingVersion
	authority.RouteGeneration = fence.Binding.RouteGeneration
	return commandFenceFromPublication(authority, identity, fence.ReplicaSetVersion), nil
}

func rf3CurrentFenceMatchesProfile(
	current replicatedstate.Binding,
	expected sqldriver.ReplicatedShardStoreBinding,
	identity raftmember.RuntimeIdentity,
) bool {
	return current.ClusterID == replication.ID128(expected.ClusterID) &&
		current.ClusterIncarnation == replication.ID128(expected.ClusterIncarnation) &&
		current.TopologyRecoveryEpoch == expected.TopologyRecoveryEpoch &&
		current.Distribution == expected.Distribution && current.Shard == expected.Shard &&
		current.AllocationGeneration == expected.AllocationGeneration &&
		current.ShardIncarnation == replication.ID128(expected.ShardIncarnation) &&
		current.GroupID == replication.ID128(expected.GroupID) &&
		identity.MemberID == expected.MemberID && identity.StoreID == expected.StoreID
}

func rf3RegistryLimitsForGroups(groups int) raftserve.Limits {
	maxIdentitiesByBytes := int(raftserve.AbsoluteMaxRetainedCompletionBytes / int64(replicatedstate.MaxCompletionEnvelopeBytes))
	identities := min(32*groups, raftserve.AbsoluteMaxOutstandingIdentities, maxIdentitiesByBytes)
	attempts := min(max(64*groups, identities), raftserve.AbsoluteMaxOutstandingAttempts)
	waiters := min(max(64*groups, identities), raftserve.AbsoluteMaxWaiters)
	retainedBytes := min(
		int64(identities)*int64(replicatedstate.MaxCompletionEnvelopeBytes),
		raftserve.AbsoluteMaxRetainedCompletionBytes,
	)
	return raftserve.Limits{
		MaxGroups:                  groups,
		MaxOutstandingIdentities:   identities,
		MaxOutstandingAttempts:     attempts,
		MaxWaiters:                 waiters,
		MaxAttemptsPerIdentity:     4,
		MaxRetainedCompletionBytes: retainedBytes,
	}
}

func rf3HostLimits() multiraft.Limits {
	return rf3HostLimitsForGroups(1)
}

func rf3HostLimitsForGroups(groups int) multiraft.Limits {
	return multiraft.Limits{
		MaxGroups: groups, MaxQueueItems: 256, MaxQueueBytes: 128 << 20,
		MaxGroupItems: 256, MaxGroupBytes: 128 << 20,
		MaxOutboxItems: 256, MaxOutboxBytes: 128 << 20, MaxPendingTicks: 16,
	}
}

func rf3OwnerLimits() raftservice.Limits {
	return raftservice.Limits{
		MaxIngressItems: 128, MaxIngressBytes: 64 << 20,
		MaxPendingProposalItems: 64, MaxPendingProposalBytes: 64 << 20,
		MaxPendingReadItems: 64, MaxPendingReadBytes: 64 << 20,
		MaxPendingOutboundBytes: 64 << 20,
	}
}

func rf3TransportOptions(
	peers []rafttransport.NodeID,
	deadline rafttransport.DeadlineFunc,
) rafttransport.OrdinaryTransportOptions {
	return rafttransport.OrdinaryTransportOptions{
		Queue: rafttransport.QueueLimits{
			// One maximum command rounds to a 32 MiB owned frame. Each
			// follower can retain one without making a valid proposal fatal.
			PerPeerFrames: 32, PerPeerBytes: 32 << 20,
			// Frame slots cover each distinct remote, including enrolled
			// learners, multigroup rosters, and dynamic cluster scale-out
			// (at least rf3MinTransportGlobalFrames / PerPeerFrames = 128 peers
			// before startup roster growth). The shared byte admission ceiling
			// stays fixed; more peers do not multiply payload memory. Queues
			// are allocated on authorized sends after durable role recovery.
			// Historical bootstrap/enrollment identities reserve no slots;
			// queues with no current group participants are reclaimed.
			GlobalFrames: min(rafttransport.AbsoluteMaxQueuedFrames, max(rf3MinTransportGlobalFrames, 32*len(peers))),
			GlobalBytes:  64 << 20,
		},
		Coalesce: rafttransport.CoalesceLimits{
			MaxFrames: 8,
			MaxBytes: rafttransport.StreamRecordHeaderBytes +
				rafttransport.MaxFrameBytes,
			RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
		},
		Wait: rafttransport.WaitWithTimer, Backoff: rf3ReconnectBackoff,
		MaxReconnectDelay: time.Second, WriteDeadline: deadline,
		RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
	}
}

func rf3ReconnectBackoff(failures uint32) time.Duration {
	shift := min(failures, 10)
	return time.Duration(uint64(1)<<shift) * time.Millisecond
}

func runRF3Pulse(ctx context.Context, pulse chan<- struct{}, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(rf3TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			select {
			case pulse <- struct{}{}:
			default:
			}
		}
	}
}

func componentShutdownError(err error, shutdownCause ...error) error {
	return serviceerrors.Without(err, append(shutdownCause, context.Canceled, net.ErrClosed)...)
}

func validRF3ExecutionLanes(count int) bool {
	return count > 0 && count <= multiraft.AbsoluteMaxExecutionLanes && count&(count-1) == 0
}

func finishRF3Serving(primary error, lanes *multiraft.ExecutionLanes, registry *raftserve.Registry) error {
	return errors.Join(primary, lanes.Close(), registry.Close())
}
