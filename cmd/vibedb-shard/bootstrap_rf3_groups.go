package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type preparedColdRF3Group struct {
	group      raftmember.GroupKey
	service    *snapshottransfer.BootstrapControlService
	authority  coldRF3GrantAuthority
	repository *snapshottransfer.Repository
	cursor     *replicatedstate.SnapshotCursorStore
	journal    *snapshottransfer.BootstrapFileJournal
	database   *sqldriver.Database
	key        raftstore.Key
	installer  *coldRF3Installer
}

func (group *preparedColdRF3Group) close() error {
	if group == nil {
		return nil
	}
	var err error
	if group.database != nil && (group.installer == nil || group.installer.installed == (raftmember.RuntimeIdentity{})) {
		err = errors.Join(err, group.database.Close())
	}
	if group.repository != nil {
		err = errors.Join(err, group.repository.Close())
	}
	if group.cursor != nil {
		err = errors.Join(err, group.cursor.Close())
	}
	if group.journal != nil {
		err = errors.Join(err, group.journal.Close())
	}
	clear(group.key.Material[:])
	clear(group.key.Wrapped)
	return err
}

type coldRF3GrantAuthorityRouter map[raftmember.GroupKey]coldRF3GrantAuthority

func (router coldRF3GrantAuthorityRouter) InstallTransitionGrant(grant membershipgrant.Grant) error {
	authority, ok := router[grant.Group]
	if !ok {
		return errRF3MembershipGrant
	}
	return authority.InstallTransitionGrant(grant)
}

func bootstrapPreparedRF3Groups(
	parent context.Context, bootstrap bootstrapRF3Manifest, members []rf3Manifest,
) error {
	if parent == nil || len(members) < 2 || len(members) != len(bootstrap.Groups) {
		return errInvalidBootstrapRF3Manifest
	}
	combined, err := combineColdRF3MemberManifests(members)
	if err != nil {
		return err
	}
	pending := make([]int, 0, len(members))
	for index, member := range members {
		if _, statErr := os.Stat(member.WAL.Path); errors.Is(statErr, os.ErrNotExist) {
			pending = append(pending, index)
		} else if statErr != nil {
			return statErr
		}
	}
	if len(pending) == 0 {
		return servePreparedRF3(parent, combined)
	}
	authorities := make(coldRF3GrantAuthorityRouter, len(members))
	for _, member := range members {
		base, _, loadErr := loadRF3RetainedIdentities(member)
		if loadErr != nil {
			return loadErr
		}
		target := member.EnrolledTarget
		if target == nil {
			return errInvalidBootstrapRF3Manifest
		}
		group := groupFromBinding(base.Binding)
		authorities[group] = coldRF3GrantAuthority{group: group, members: member.Members, target: *target}
	}
	grantRouter, err := openDurableRF3GrantRouter(combined.groupBundles(), authorities)
	if err != nil {
		return err
	}
	return runColdRF3Bootstrap(parent, bootstrap, combined, members, pending, true, grantRouter,
		func(profile *rafttransport.PeerTLS, _ *serviceauthz.Policy, deadline rafttransport.DeadlineFunc,
			prepared []*preparedColdRF3Group, complete chan<- struct{}) ([]shardcontrol.Route, func(), error) {
			services := make([]snapshottransfer.GroupBootstrapControlService, len(prepared))
			for i, group := range prepared {
				services[i] = snapshottransfer.GroupBootstrapControlService{Group: group.group, Service: group.service}
			}
			completed := make(map[raftmember.GroupKey]struct{}, len(prepared))
			var completeMu sync.Mutex
			bootstrapControl, err := snapshottransfer.NewGroupBootstrapControlRegistry(
				snapshottransfer.GroupBootstrapControlRegistryOptions{
					TrustDomain: profile.LocalIdentity().TrustDomain, Services: services,
					ReadDeadline: deadline, MaxConnections: min(8, len(services)),
					Complete: func(group raftmember.GroupKey) {
						completeMu.Lock()
						completed[group] = struct{}{}
						all := len(completed) == len(services)
						completeMu.Unlock()
						if all {
							select {
							case complete <- struct{}{}:
							default:
							}
						}
					},
				},
			)
			if err != nil {
				return nil, nil, err
			}
			return []shardcontrol.Route{
				{Discriminator: snapshottransfer.BootstrapRequestDiscriminator(), Handler: bootstrapControl},
			}, nil, nil
		})
}

func runColdRF3Bootstrap(
	parent context.Context,
	bootstrap bootstrapRF3Manifest,
	combined rf3Manifest,
	members []rf3Manifest,
	pending []int,
	strictGroup bool,
	grants shardservice.TransitionGrantInstaller,
	extraRoutes func(*rafttransport.PeerTLS, *serviceauthz.Policy, rafttransport.DeadlineFunc,
		[]*preparedColdRF3Group, chan<- struct{}) ([]shardcontrol.Route, func(), error),
) (resultErr error) {
	migrationBudget, err := openRF3MigrationBudget(combined)
	if err != nil {
		return err
	}
	defer migrationBudget.Close()
	profile, err := servicetls.LoadProfile(combined.TLS.Certificate, combined.TLS.Key,
		combined.TLS.Roots, combined.TLS.IdentityOID, time.Now)
	if err != nil {
		return err
	}
	policy, err := serviceauthz.LoadFile(combined.AuthorizationPolicy)
	if err != nil {
		return err
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		return err
	}
	authorizer, err := servicetls.NewNodeAuthorizer(policy.NodesWith(serviceauthz.CapabilityTopology))
	if err != nil {
		return err
	}
	controlTLS, err := servicetls.NewServer(profile, rafttransport.TrafficShardControl, authorizer)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", bootstrap.ControlListener)
	if err != nil {
		return err
	}
	defer listener.Close()
	deadline := func() time.Time { return time.Now().Add(bootstrapRF3NetworkTimeout) }
	limits := rf3HostLimits()
	if strictGroup {
		limits = rf3HostLimitsForGroups(len(pending))
	}
	host, err := multiraft.NewHost(limits)
	if err != nil {
		return err
	}
	hostOwned := true
	defer func() {
		if hostOwned {
			resultErr = errors.Join(resultErr, host.Close())
		}
	}()
	prepared := make([]*preparedColdRF3Group, 0, len(pending))
	defer func() {
		for _, group := range prepared {
			resultErr = errors.Join(resultErr, group.close())
		}
	}()
	openOptions := clusterdriver.ReplicatedOpenOptions{
		WriterLockContext: parent, WriterLockDeadline: time.Now().Add(rf3StartupWriterLockWait),
	}
	for _, index := range pending {
		b := bootstrap
		if strictGroup {
			b = bootstrap.withGroup(bootstrap.Groups[index])
		}
		group, prepareErr := prepareColdRF3Group(b, members[index], profile, gate, deadline, host, openOptions, migrationBudget, strictGroup)
		if prepareErr != nil {
			return prepareErr
		}
		prepared = append(prepared, group)
	}
	membershipControl, err := shardservice.NewMembershipGrantControlService(grants, policy, deadline, deadline)
	if err != nil {
		return err
	}
	metricsProvider := &coldRF3MetricsProvider{}
	if strictGroup {
		metricsProvider.groups = prepared
	}
	metricsControl, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider: metricsProvider,
		Authorize: func(identity rafttransport.PeerIdentity) bool {
			return identity.TrustDomain == profile.LocalIdentity().TrustDomain &&
				policy.Check(identity.Node, serviceauthz.CapabilityTopology) == serviceauthz.DecisionAllow
		},
		ReadDeadline: deadline, WriteDeadline: deadline,
	})
	if err != nil {
		return err
	}
	physicalCapacity := uint64(0)
	for _, index := range pending {
		configured := max(int64(members[index].WAL.Options.MaxFileBytes), int64(raftstore.DefaultMaxFileBytes))
		if configured <= 0 {
			return replicacontrol.ErrCapacityUnavailable
		}
		var overflow bool
		physicalCapacity, overflow = replicacontrol.AddCapacity(physicalCapacity, uint64(configured))
		if overflow {
			return replicacontrol.ErrCapacityUnavailable
		}
	}
	var capacityRevision atomic.Uint64
	capacityDirectory, err := (*rf3SchemaActivator)(nil).newCapacitySourceDirectory(prepared, nil,
		func(ctx context.Context, _ replicacontrol.CapacityRequest, samples []replicacontrol.CapacitySourceSample) (replicacontrol.NodeCapacity, error) {
			if len(samples) == 0 {
				return replicacontrol.NodeCapacity{}, replicacontrol.ErrCapacityUnavailable
			}
			inc := samples[0].Identity.NodeIncarnation
			if !strictGroup && members[0].EnrolledTarget != nil {
				inc = members[0].EnrolledTarget.NodeIncarnation
			}
			return RF3CapacityNodeFromPhysical(ctx, profile.LocalIdentity().Node, inc,
				physicalCapacity, migrationBudget, &capacityRevision, samples)
		})
	if err != nil {
		return err
	}
	capacityProvider, err := replicacontrol.NewCapacityProvider(capacityDirectory)
	if err != nil {
		return err
	}
	capacityControl, err := replicacontrol.NewCapacityService(replicacontrol.CapacityServiceOptions{
		Observer: capacityProvider,
		Authorize: func(identity rafttransport.PeerIdentity, request replicacontrol.CapacityRequest) bool {
			if identity.TrustDomain != profile.LocalIdentity().TrustDomain ||
				policy.Check(identity.Node, serviceauthz.CapabilityTopology) != serviceauthz.DecisionAllow {
				return false
			}
			for _, group := range prepared {
				if group != nil && group.group == request.Group && group.authority.target.MemberID == request.TargetMember {
					return true
				}
			}
			return false
		},
		ReadDeadline: deadline, WriteDeadline: deadline, MaxConcurrent: max(4, min(8, len(prepared))),
	})
	if err != nil {
		return err
	}
	complete := make(chan struct{}, 1)
	moreRoutes, cleanup, err := extraRoutes(profile, policy, deadline, prepared, complete)
	if err != nil {
		return err
	}
	if cleanup != nil {
		defer cleanup()
	}
	routes := append([]shardcontrol.Route{
		{Discriminator: shardservice.MembershipGrantRequestDiscriminator(), Handler: membershipControl},
		{Discriminator: replicacontrol.CapacityRequestDiscriminator(), Handler: capacityControl},
		{Discriminator: servicemetrics.RequestDiscriminator(), Handler: metricsControl},
	}, moreRoutes...)
	controlMux, err := shardcontrol.New(routes...)
	if err != nil {
		return err
	}
	controlCtx, stopControl := context.WithCancelCause(parent)
	defer stopControl(context.Canceled)
	done := make(chan error, 1)
	go func() {
		done <- controlTLS.Serve(controlCtx, listener, servicetls.Limits{
			MaxConnections: 8, MaxHandshakes: 4, HandshakeDeadline: deadline,
		}, func(ctx context.Context, connection rafttransport.PeerConnection) {
			if err := controlMux.Serve(ctx, connection); err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "RF3 cold bootstrap control failed: %v\n", err)
			}
		})
	}()
	if strictGroup {
		fmt.Fprintf(os.Stderr, "vibedb-shard RF3 cold bootstrap ready groups=%d control=%s\n", len(members), listener.Addr())
	} else {
		fmt.Fprintf(os.Stderr, "vibedb-shard RF3 cold bootstrap ready member=%d control=%s\n",
			prepared[0].authority.target.MemberID, listener.Addr())
	}
	select {
	case <-parent.Done():
		stopControl(context.Cause(parent))
		return componentShutdownError(<-done)
	case err = <-done:
		return err
	case <-complete:
		stopControl(context.Canceled)
		<-done
	}
	if err = host.Close(); err != nil {
		return err
	}
	hostOwned = false
	for _, group := range prepared {
		if err = group.close(); err != nil {
			return err
		}
	}
	prepared = prepared[:0]
	return servePreparedRF3(parent, combined)
}

func prepareColdRF3Group(
	bootstrap bootstrapRF3Manifest, member rf3Manifest, profile *rafttransport.PeerTLS,
	gate *serviceauthz.Gate, deadline rafttransport.DeadlineFunc, host *multiraft.Host,
	openOptions clusterdriver.ReplicatedOpenOptions, migrationBudget *migrationbudget.Budget,
	strictGroup bool,
) (_ *preparedColdRF3Group, resultErr error) {
	if host == nil {
		return nil, errInvalidBootstrapRF3Manifest
	}
	if err := validateBootstrapRF3Topology(bootstrap, member); err != nil {
		return nil, err
	}
	base, applyIdentity, err := loadRF3RetainedIdentities(member)
	if err != nil {
		return nil, err
	}
	target := member.EnrolledTarget
	group := groupFromBinding(base.Binding)
	wantDomain := rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
	if target == nil || profile.LocalIdentity().Node != target.NodeID || profile.LocalIdentity().TrustDomain != wantDomain {
		return nil, errInvalidBootstrapRF3Manifest
	}
	prepared := &preparedColdRF3Group{group: group,
		authority: coldRF3GrantAuthority{group: group, members: member.Members, target: *target}}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, prepared.close())
		}
	}()
	prepared.database, err = clusterdriver.OpenReplicatedSnapshotTarget(member.SQL.Path, base, applyIdentity, openOptions)
	if err != nil {
		return nil, err
	}
	if _, err = prepared.database.RequireReplicatedShardStore(base); err != nil {
		return nil, err
	}
	staticRaw, err := readRF3BoundedFile(bootstrap.StaticBootstrapPath, replicatedstate.MaxStaticBootstrapEnvelopeBytes)
	if err != nil {
		return nil, err
	}
	staticBootstrap := new(pb.Snapshot)
	if err = proto.Unmarshal(staticRaw, staticBootstrap); err != nil {
		return nil, err
	}
	clear(staticRaw)
	prepared.repository, err = snapshottransfer.OpenRepository(bootstrap.RepositoryPath,
		snapshottransfer.Limits{MaxArtifacts: 1, MaxArtifactBytes: bootstrap.MaxArtifactBytes,
			MaxDiskBytes: bootstrap.MaxArtifactBytes + snapshottransfer.DescriptorBytes + 1<<20,
			Budget:       migrationBudget})
	if err != nil {
		return nil, err
	}
	prepared.cursor, err = replicatedstate.OpenSnapshotCursorStore(bootstrap.CursorPath)
	if err != nil {
		return nil, err
	}
	prepared.journal, err = snapshottransfer.OpenBootstrapFileJournal(bootstrap.JournalPath, 1)
	if err != nil {
		return nil, err
	}
	prepared.key, err = loadRF3WALKey(member.WAL.KeyID, member.WAL.KeyMaterialPath)
	if err != nil {
		return nil, err
	}
	prepared.key.Wrapped = bytes.Clone(bootstrap.WALWrappedKey)
	opener := rafttransport.TLSSnapshotStreamOpener{TLS: profile,
		Open: func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
			if node != bootstrap.SourceNode {
				return nil, snapshottransfer.ErrBootstrapUnauthorized
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp", bootstrap.SourceSnapshotAddress)
		}, HandshakeDeadline: deadline}
	receiver := &snapshottransfer.Receiver{Repository: prepared.repository, Opener: opener,
		Budget:       migrationBudget,
		ReadDeadline: deadline, WriteDeadline: deadline,
	}
	prepared.installer = &coldRF3Installer{repository: prepared.repository, cursor: prepared.cursor,
		database: prepared.database, base: base, apply: applyIdentity, staticBootstrap: staticBootstrap,
		walPath: member.WAL.Path, walKey: prepared.key, walOptions: member.WAL.Options,
		host: host, settlement: new(snapshottransfer.LearnerInstallSettlement), budget: migrationBudget}
	prepared.service, err = snapshottransfer.NewBootstrapControlService(snapshottransfer.BootstrapControlOptions{
		Journal: prepared.journal, Receiver: receiver, Installer: prepared.installer, Releaser: prepared.repository,
		Authorize: func(identity rafttransport.PeerIdentity, request snapshottransfer.BootstrapRequest) bool {
			d := request.Descriptor
			if identity.TrustDomain != profile.LocalIdentity().TrustDomain ||
				gate.Check(identity.Node, gate.Generation(), serviceauthz.CapabilityTopology) != serviceauthz.DecisionAllow ||
				d.TargetMember != base.Binding.MemberID || d.TargetStore != base.Binding.StoreID {
				return false
			}
			return !strictGroup || (d.Group == group && d.TargetIncarnation == target.NodeIncarnation)
		}, SourceNode: func(descriptor snapshottransfer.Descriptor) (rafttransport.NodeID, bool) {
			return bootstrap.SourceNode, (!strictGroup || descriptor.Group == group) &&
				descriptor.SourceMember == sourceMemberForBootstrap(bootstrap, member)
		}, ReadDeadline: deadline, WriteDeadline: deadline, MaxConcurrent: 1})
	if err != nil {
		return nil, err
	}
	return prepared, nil
}

func combineColdRF3MemberManifests(members []rf3Manifest) (rf3Manifest, error) {
	if len(members) < 2 || len(members) > maxRF3ManifestGroups {
		return rf3Manifest{}, errInvalidBootstrapRF3Manifest
	}
	combined := members[0]
	combined.Groups = make([]rf3ManifestGroup, 0, len(members))
	for _, member := range members {
		bundles := member.groupBundles()
		if len(bundles) != 1 || member.Listeners != combined.Listeners || !member.TLS.equal(combined.TLS) ||
			member.AuthorizationPolicy != combined.AuthorizationPolicy || member.DevelopmentOnly != combined.DevelopmentOnly ||
			member.ReplicaControl.Migration != combined.ReplicaControl.Migration ||
			!member.ReadAuthority.equal(combined.ReadAuthority) {
			return rf3Manifest{}, errInvalidBootstrapRF3Manifest
		}
		combined.Groups = append(combined.Groups, bundles[0])
	}
	return combined, nil
}
