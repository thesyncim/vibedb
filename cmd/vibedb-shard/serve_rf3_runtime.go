package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// rf3Startup owns process resources until the last group has stopped.
// The initial inventory remains fixed while reloads update manifest.
type rf3Startup struct {
	manifest                          rf3Manifest
	initial                           rf3Manifest
	embeddedGateway                   *rf3ManifestGateway
	executionLaneCount                int
	listen                            rf3ListenFunc
	diagnostics                       <-chan os.Signal
	promotionReady, promotionActivate chan struct{}

	profile, frontendProfile *rafttransport.PeerTLS
	policy, frontendPolicy   *serviceauthz.Policy
	gate                     *serviceauthz.Gate
	controlTLS               *servicetls.Server
	registry                 *rafttransport.StaticRegistry

	budget    *migrationbudget.Budget
	journal   *replicaaction.FileJournal
	inventory *rf3AdoptedGroupInventory
	owner     *rf3NodeOwner
	ready     atomic.Bool
	serial    atomic.Uint64
}

func servePreparedRF3WithExecutionLanesAndGateway(
	parent context.Context,
	manifest rf3Manifest,
	executionLaneCount int,
	listen rf3ListenFunc,
	embeddedGateway *rf3ManifestGateway,
	diagnostics <-chan os.Signal,
) error {
	if parent == nil || listen == nil {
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

	s := rf3Startup{manifest: manifest, embeddedGateway: embeddedGateway, executionLaneCount: executionLaneCount,
		listen: listen, diagnostics: diagnostics}
	if err := s.loadCredentials(); err != nil {
		return err
	}
	credentialReloader, err := newRF3CredentialReloader(manifest, s.profile, s.frontendProfile)
	if err != nil {
		return fmt.Errorf("%w: TLS credential reloader: %v", errRF3Serving, err)
	}
	if manifest.credentialReload {
		// Independent of -reload-prepared-groups: signal.Notify fans SIGHUP out
		// to both channels, and neither reload reads the other's state.
		stopCredentialReload := credentialReloader.ServeSignals(parent, logRF3CredentialReload, syscall.SIGHUP)
		defer stopCredentialReload()
	}
	return s.serve(parent, opening)
}

func (s *rf3Startup) loadCredentials() error {
	manifest := s.manifest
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
	s.profile, s.policy = profile, policy
	if s.embeddedGateway != nil {
		s.frontendProfile, s.frontendPolicy, err = loadRF3EmbeddedGatewayCredentials(manifest, profile, policy)
	}
	return err
}

func (s *rf3Startup) currentRegistry() *rafttransport.StaticRegistry { return s.registry }

func (s *rf3Startup) serve(parent context.Context, opening sqldriver.ReplicatedOpenOptions) (resultErr error) {
	manifest := s.manifest
	var err error
	s.gate, err = serviceauthz.NewGate(s.policy)
	if err != nil {
		return fmt.Errorf("%w: authorization gate: %v", errRF3Serving, err)
	}
	s.controlTLS, err = newRF3ServiceTLS(manifest, s.profile, rafttransport.TrafficShardControl,
		rf3ControlNodes(s.policy), s.currentRegistry)
	if err != nil {
		return fmt.Errorf("%w: control TLS server: %v", errRF3Serving, err)
	}

	s.budget, err = openRF3MigrationBudget(manifest)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, s.budget.Close()) }()
	s.journal, err = replicaaction.OpenFileJournal(
		manifest.ReplicaControl.ActionJournalPath,
		manifest.ReplicaControl.MaxActionRecords,
	)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, s.journal.Close()) }()
	retirements, err := s.journal.SourceRetirements(parent)
	if err != nil {
		return err
	}
	if err := s.preparePromotion(parent); err != nil {
		return err
	}
	s.inventory, err = openRF3AdoptedGroupInventory(s.initial)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, s.inventory.Close()) }()
	allRetired, err := rf3RetiredControlEligible(manifest, retirements, s.inventory, s.profile.LocalIdentity().Node)
	if err != nil {
		return err
	}
	if manifest.promotedStart && (allRetired || manifest.NodeLog == nil || s.embeddedGateway == nil) {
		return errRF3Serving
	}
	if allRetired && manifest.NodeLog == nil {
		return serveRF3RetiredControl(parent, manifest, s.listen, s.profile, s.policy, s.controlTLS, s.journal)
	}
	s.owner, err = openRF3NodeOwner(manifest, s.profile, s.budget)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, s.owner.Close()) }()
	// The checkpoint hold must be installed before any group Runtime ticks.
	manifest.PITR.prepareRuntime(s.profile, s.owner)
	if s.embeddedGateway == nil && (manifest.MetricsHTTPListenAddress != "" || manifest.Observability.OTLPEndpoint != "") {
		shardObs, obsErr := s.startObservability(parent)
		if obsErr != nil {
			return obsErr
		}
		defer func() { resultErr = errors.Join(resultErr, shardObs.Close()) }()
	}
	return s.prepareGroups(parent, opening, retirements)
}

func (s *rf3Startup) preparePromotion(parent context.Context) error {
	s.initial = s.manifest
	if !s.manifest.promotedStart {
		return nil
	}
	initial, err := rf3PromotionInventory(s.manifest)
	if err != nil {
		return err
	}
	s.initial = initial
	if initial.promotionBase != "" {
		s.promotionReady = make(chan struct{})
		s.promotionActivate = make(chan struct{})
		return nil
	}
	// Previously active jobs may already have served writes. Never
	// open their replicas until the durable gate has been verified.
	fmt.Fprintln(os.Stderr, "vibedb-shard promotion preflight complete")
	select {
	case <-parent.Done():
		return context.Cause(parent)
	case <-s.manifest.promotionGate:
	}
	return checkRF3Activation(s.manifest)
}

func (s *rf3Startup) startObservability(parent context.Context) (*rf3ShardObservabilityRuntime, error) {
	manifest := s.manifest
	return startRF3ShardObservability(parent, rf3ShardObservabilityConfig{
		ListenAddress: manifest.MetricsHTTPListenAddress,
		ResourceGuard: manifest.ResourceGuard,
		NodeMetrics:   manifest.PITR.prometheusWriter(),
		TLS:           []gatewayruntime.ObservedTLSProfile{{Name: "node", Profile: s.profile}},
		Alive:         func() bool { return parent.Err() == nil },
		Ready: func() (bool, string) {
			if parent.Err() != nil {
				return false, "closing"
			}
			if !s.ready.Load() {
				return false, "starting"
			}
			return true, ""
		},
		OTEL: manifest.Observability,
	})
}

type rf3PreparedNode struct {
	*rf3Startup
	prepared   preparedRF3Set
	grants     *rf3DynamicGrantRouter
	enrollment *rafttransport.EnrollmentControlService
	membership *shardservice.MembershipGrantControlService
	nativeTLS  *shardservice.ReplicatedServerTLS
	listeners  rf3ListenerSet
}

func (s *rf3Startup) prepareGroups(parent context.Context, opening sqldriver.ReplicatedOpenOptions, retirements []replicaaction.Record) (resultErr error) {
	enrollmentPeerStore, err := openRF3EnrollmentPeerStore(s.manifest.ReplicaControl.SourceDataRoot)
	if err != nil {
		return err
	}
	var enrollmentPeers []rf3EnrollmentPeerReceipt
	if enrollmentPeerStore != nil {
		enrollmentPeers = enrollmentPeerStore.snapshot()
	}
	prepared, err := prepareRF3GroupSetOnNodeWithRetirementsAndPeers(
		s.initial, s.profile, opening, s.owner, retirements, enrollmentPeers, s.inventory,
	)
	if err != nil {
		return err
	}
	p := rf3PreparedNode{rf3Startup: s, prepared: prepared}
	// Until adoption consumes the group set, every startup failure releases
	// the prepared apply claims, stores and WALs here.
	if err := p.openTransport(enrollmentPeerStore); err != nil {
		return closePreparedRF3Groups(prepared.groups, err)
	}
	defer func() { resultErr = errors.Join(resultErr, p.listeners.close()) }()
	if err := p.reserveListeners(); err != nil {
		return closePreparedRF3Groups(prepared.groups, err)
	}
	if cause := context.Cause(parent); cause != nil {
		return closePreparedRF3Groups(prepared.groups, componentShutdownError(cause))
	}
	return p.adopt(parent)
}

func rf3NetworkDeadline() time.Time { return time.Now().Add(rf3NetworkTimeout) }

func (p *rf3PreparedNode) openTransport(enrollmentPeerStore *rf3EnrollmentPeerStore) error {
	preparedSet, profile, policy := p.prepared, p.profile, p.policy
	if len(preparedSet.groups) == 0 && p.owner == nil {
		return errRF3Serving
	}
	// The native TLS allowlist is opened after the retained group set is
	// classified. A zero-group physical node has no static roster and follows
	// the node-scoped startup path below; it must not be rejected while the
	// ordinary grouped path still requires its delegate allowlist.
	var err error
	p.nativeTLS, err = shardservice.NewReplicatedServerTLS(profile, rf3NativePeerNodes(policy))
	if err != nil {
		return fmt.Errorf("%w: native TLS authority: %v", errRF3Serving, err)
	}
	members := preparedSet.members
	if len(members) == 0 {
		local := profile.LocalIdentity()
		p.registry, err = rafttransport.NewEmptyRegistry(local.Node, local.TrustDomain, rf3TransportRegistryLimits())
	} else {
		p.registry, err = newRF3ProvisionedRegistryWithPeers(p.manifest, profile, members, preparedSet.peerEndpoints,
			rf3TransportRegistryLimits(), preparedSet.enrolledPeers)
	}
	if err != nil {
		return fmt.Errorf("%w: transport roster: %v", errRF3Serving, err)
	}
	p.grants, err = openPreparedRF3GrantRouter(preparedSet, p.registry)
	if err != nil {
		return fmt.Errorf("%w: restore membership grant: %v", errRF3Serving, err)
	}

	p.membership, err = shardservice.NewMembershipGrantControlService(
		p.grants, policy, rf3NetworkDeadline, rf3NetworkDeadline,
	)
	if err != nil {
		return fmt.Errorf("%w: membership grant control: %v", errRF3Serving, err)
	}
	p.enrollment, err = newRF3EnrollmentControlService(p.registry, policy, rf3NetworkDeadline,
		func(intent rafttransport.EnrollmentIntent) error {
			if enrollmentPeerStore == nil {
				return errRF3Serving
			}
			if err := validateRF3EnrollmentGrant(p.registry, intent); err != nil {
				return errors.Join(errRF3Serving, err)
			}
			return enrollmentPeerStore.record(intent, intent.Grant)
		})
	if err != nil {
		return fmt.Errorf("%w: enrollment control: %v", errRF3Serving, err)
	}
	for index := range preparedSet.groups {
		item := &preparedSet.groups[index]
		localMember, localErr := p.registry.LocalMember(groupFromBinding(item.base.Binding))
		if localErr != nil || localMember != item.base.Binding.MemberID {
			return fmt.Errorf("%w: certificate node does not own retained member for group %d", errRF3Serving, index)
		}
	}
	return nil
}

type rf3ListenerSet struct {
	peer, control, snapshot, native net.Listener
}

func (l *rf3ListenerSet) close() error {
	var err error
	for _, listener := range [...]net.Listener{l.native, l.snapshot, l.control, l.peer} {
		if listener != nil {
			err = errors.Join(err, componentShutdownError(listener.Close()))
		}
	}
	return err
}

func (p *rf3PreparedNode) reserveListeners() error {
	// Group retirement does not retire the physical receiver or frontend.
	// Keep the shared services alive while the durable node drain completes.
	nativeConfigured := p.prepared.nativeConfigured || len(p.prepared.groups) == 0
	// The descriptor budget is checked with the same exact bounds the listeners
	// below are served with, and before any of them binds or the incarnation
	// advances, so an unfittable RLIMIT_NOFILE is a restartable startup error
	// instead of EMFILE under load.
	if err := resourceguard.CheckFDBudget(
		rf3ListenerSocketDemand(p.manifest, len(p.prepared.remoteNodes), nativeConfigured, p.embeddedGateway)...,
	); err != nil {
		return fmt.Errorf("%w: %w", errRF3Serving, err)
	}
	// Reserve every enabled socket before AdoptRuntime advances the node
	// incarnation. A bind failure leaves the prepared member restartable.
	addresses := p.manifest.Listeners
	for _, socket := range [...]struct {
		name, address string
		target        *net.Listener
		enabled       bool
	}{
		{"peer", addresses.Peer, &p.listeners.peer, true},
		{"control", addresses.Control, &p.listeners.control, true},
		{"snapshot", addresses.Snapshot, &p.listeners.snapshot, true},
		{"native", addresses.Native, &p.listeners.native, nativeConfigured},
	} {
		if !socket.enabled {
			continue
		}
		listener, err := p.listen("tcp", socket.address)
		if err != nil {
			return fmt.Errorf("listen RF3 %s %q: %w", socket.name, socket.address, err)
		}
		*socket.target = listener
	}
	return nil
}

func (p *rf3PreparedNode) adopt(parent context.Context) (resultErr error) {
	groups, err := adoptRF3Runtimes(p.prepared.groups)
	if err != nil {
		return err
	}
	runtimes, identities := groups.runtimes, groups.identities
	startupAuthorityExpected := make([]raftmember.GroupKey, 0, len(identities))
	for _, identity := range identities {
		startupAuthorityExpected = append(startupAuthorityExpected, identity.Group)
	}
	readAuthorityCache, startupAuthorityEvidence, authorityErr := configureRF3ReadAuthorities(
		p.manifest, p.prepared.groups, runtimes, p.frontendProfile, p.frontendPolicy,
		p.profile.LocalIdentity().Node,
	)
	if authorityErr != nil {
		return closeRF3Runtimes(runtimes, authorityErr)
	}
	if readAuthorityCache != nil {
		defer func() { resultErr = errors.Join(resultErr, readAuthorityCache.Close()) }()
	}
	// Capture the configured state immediately after each marker and Configure
	// call, before lanes or serving eligibility can advance. Later SIGUSR1
	// snapshots obtain a fresh detached cut from the same owner lanes.
	emitRF3AuthorityStartupEvidence(p.manifest, &p.serial, startupAuthorityEvidence, startupAuthorityExpected)
	restores, err := newRF3RestoreGates(p.prepared.groups, identities, p.profile.LocalIdentity().Node)
	if err != nil {
		return closeRF3Runtimes(runtimes, err)
	}
	var replicaSetVersion uint64
	if len(runtimes) != 0 {
		pub, err := runtimes[0].Publication()
		if err != nil {
			return closeRF3Runtimes(runtimes, err)
		}
		replicaSetVersion = pub.ReplicaSetVersion
	}

	execution, err := groups.newExecution(p.executionLaneCount, p.registry, p.profile, p.listeners.peer, p.prepared.remoteNodes, rf3NetworkDeadline)
	if err != nil {
		return err
	}
	p.owner.bindTransportFailureDiagnostics(execution.peer, p.registry)
	services := rf3Services{rf3PreparedNode: p, execution: execution, groups: groups, restores: restores,
		authority: readAuthorityCache, replicaSetVersion: replicaSetVersion}
	// The peer must run even if assembly fails after the lanes take ownership.
	// Once started, run joins the peer before any service resources are freed.
	started := false
	defer func() {
		resultErr = errors.Join(resultErr, services.close())
		if !started {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			resultErr = finishRF3Serving(errors.Join(resultErr, componentShutdownError(execution.peer.Run(ctx))), execution.lanes, execution.registry)
		}
	}()
	if err := services.assemble(); err != nil {
		return err
	}
	started = true
	return services.run(parent)
}
