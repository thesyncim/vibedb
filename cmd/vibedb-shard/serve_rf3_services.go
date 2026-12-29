package main

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/shardservice"
)

// rf3Services assembles the node before launching the peer. Partial
// construction has the same reverse dependency order as normal shutdown.
type rf3Services struct {
	*rf3PreparedNode
	execution         rf3Execution
	groups            rf3StartupGroups
	restores          rf3RestoreGates
	replicaSetVersion uint64
	authority         *rf3ReadAuthorityIncarnationCache

	node                    *rf3NodeRuntime
	control                 rf3ControlServices
	controlMux, snapshotMux *shardcontrol.Mux
	snapshotTLS             *servicetls.Server
	schemaServices          *rf3SchemaControlServices
	children                *rf3DynamicChildResources
	childPreparer           *rf3GroupChildPreparer
	split                   *rf3SplitServingRuntime

	server           *shardservice.ReplicatedServer
	ackTransport     *servicetls.Client
	ackReader        *rf3FrontendDrainPreparedAckCutReader
	canonicalRows    gateway.FrontendDrainRuntimeCutRowReader
	nodeEnrollment   *rf3NodeEnrollment
	gateway          *rf3EmbeddedGateway
	requireDirectory bool
}

func (s *rf3Services) close() error {
	var err error
	if s.gateway != nil {
		err = s.gateway.remote.Close()
	}
	err = errors.Join(err, s.nodeEnrollment.Close(), s.ackReader.Close())
	if s.ackTransport != nil {
		err = errors.Join(err, s.ackTransport.Close())
	}
	err = errors.Join(err, s.split.Close(), s.childPreparer.Close(), s.children.Close(), s.schemaServices.Close())
	if s.node != nil {
		err = errors.Join(err, s.node.donors.Close())
	}
	return err
}

func (s *rf3Services) assemble() error {
	peer, policy, deadline := s.execution.peer, s.policy, rf3NetworkDeadline
	// Join enrollment to the peer's registry publication before the control
	// listener can admit the first request.
	if err := s.enrollment.AttachTransport(peer.Transport()); err != nil {
		return err
	}
	observationControl, err := replicacontrol.NewService(replicacontrol.ServiceOptions{
		Observer:               peer.Owners(),
		AuthorizeAuthenticated: rf3AuthenticatedReplicaObservationAuthorizer(s.registry, policy),
		ReadDeadline:           deadline, WriteDeadline: deadline, MaxConcurrent: 32,
	})
	if err != nil {
		return err
	}
	s.control = rf3ControlServices{
		receiptLookup: receiptLookupService{inventory: s.inventory, gate: s.gate, domain: s.profile.LocalIdentity().TrustDomain},
		membership:    s.membership, enrollment: s.enrollment, observation: observationControl,
	}
	if err := s.openNode(); err != nil {
		return err
	}
	if err := s.openNative(); err != nil {
		return err
	}
	if s.owner != nil && len(s.manifest.GatewaySeeds) != 0 {
		s.nodeEnrollment, err = newRF3NodeEnrollment(s.manifest, s.profile, policy, s.gate, s.budget, s.node, s.owner, deadline)
		if err != nil {
			return err
		}
		s.control.nodeInfo, s.control.nodeControl, s.control.bootstrap = s.nodeEnrollment.info, s.nodeEnrollment.control, s.node.receivers
	}
	s.controlMux, err = s.control.mux()
	if err != nil {
		return err
	}
	return s.prepareGateway()
}

func (s *rf3Services) openNode() error {
	manifest, peer, identities := s.manifest, s.execution.peer, s.groups.identities
	policy, profile, deadline := s.policy, s.profile, rf3NetworkDeadline
	schemaActivator, err := newRF3SchemaActivator(peer.Owners(), s.prepared.groups, identities)
	if err != nil {
		return err
	}
	backupControl, err := clusterbackupservice.New(clusterbackupservice.Options{
		Owner:            peer.Owners(),
		ReadSnapshotAsOf: rf3BackupAsOfSnapshotReader(peer.Owners(), schemaActivator),
		ReadClock:        schemaActivator.backupClockReader(),
		Authorize: func(identity rafttransport.PeerIdentity, request clusterbackup.LiveRequest) bool {
			local, err := s.registry.LocalMember(request.Group)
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
	donors, err := schemaActivator.newDynamicDonorServices(s.registry, policy, manifest, s.budget, deadline)
	if err != nil {
		return err
	}
	s.node = &rf3NodeRuntime{peer: peer, registry: s.registry, lanes: s.execution.lanes,
		serving: s.execution.registry, grants: s.grants, schemas: schemaActivator, donors: donors,
		actionJournal: s.journal, servingGroups: new(atomic.Int64)}
	s.node.servingGroups.Store(int64(len(identities)))
	for _, identity := range identities {
		if err := donors.Register(identity.Group); err != nil {
			return err
		}
	}
	var nativeAuthorities *rf3NativeAuthorities
	if s.listeners.native != nil {
		nativeAuthorities, err = newRF3NativeAuthorities(s.registry, s.gate, s.prepared.groups, identities, s.restores.byGroup, s.restores.operations)
		if err != nil {
			return err
		}
		nativeAuthorities.adopted = s.inventory
	}
	s.node.native = nativeAuthorities
	actionControl, err := newRF3ReplicaActionControl(s.journal, peer.Owners(), s.registry, policy, deadline,
		profile, schemaActivator.replicaRetirementCleanup(s.node, s.node.servingGroups, nativeAuthorities))
	if err != nil {
		return err
	}
	s.schemaServices, err = schemaActivator.newControlServices(s.registry, policy, manifest.ReplicaControl.SourceDataRoot)
	if err != nil {
		return err
	}
	s.control.backup, s.control.source, s.control.action = backupControl, donors.Control, actionControl
	s.control.schema, s.control.schemaBuild = s.schemaServices.install, s.schemaServices.build
	if err := s.openCapacity(); err != nil {
		return err
	}
	if err := s.openChildren(); err != nil {
		return err
	}
	if err := s.openSplits(); err != nil {
		return err
	}
	return s.openNodeEndpoints(backupControl, actionControl)
}

func (s *rf3Services) openNodeEndpoints(backup *clusterbackupservice.Service, action *replicaaction.Service) error {
	policy, deadline := s.policy, rf3NetworkDeadline
	metricsControl, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider: &rf3MetricsProvider{owners: s.execution.peer.Owners(), schemas: s.node.schemas,
			backup: backup, action: action, donors: s.node.donors, split: s.split.action,
			budget: s.budget},
		Authorize: func(identity rafttransport.PeerIdentity) bool {
			return policy.Check(identity.Node, serviceauthz.CapabilityTopology) == serviceauthz.DecisionAllow
		},
		ReadDeadline: deadline, WriteDeadline: deadline,
	})
	if err != nil {
		return err
	}
	s.control.metrics = metricsControl
	if len(s.restores.gates) != 0 {
		s.control.restoreServing, err = shardservice.NewRestoreServingControlRegistryService(
			s.restores.gates, policy, deadline, deadline,
		)
		if err != nil {
			return err
		}
	}
	preparationSource, err := s.node.schemas.newPreparationSource(s.registry, policy, s.manifest.ReplicaControl.SourceDataRoot, deadline)
	if err != nil {
		return err
	}
	s.control.preparation = preparationSource
	s.snapshotMux, err = newRF3SnapshotMux(s.node.donors.Data, s.split.artifact)
	return err
}

func (s *rf3Services) openCapacity() error {
	manifest, policy, deadline := s.manifest, s.policy, rf3NetworkDeadline
	var capacityRevision atomic.Uint64
	capacityDirectory, err := s.node.schemas.newCapacitySourceDirectory(nil, nil,
		func(ctx context.Context, request replicacontrol.CapacityRequest, samples []replicacontrol.CapacitySourceSample) (replicacontrol.NodeCapacity, error) {
			return RF3CapacityNodeFromOwner(ctx, s.owner, manifest.NodeIncarnation, s.budget, &capacityRevision, request, samples)
		})
	if err != nil {
		return err
	}
	capacityProvider, err := replicacontrol.NewCapacityProvider(capacityDirectory)
	if err != nil {
		return err
	}
	s.control.capacity, err = newRF3CapacityControl(s.registry, policy, capacityProvider, deadline)
	return err
}

func (s *rf3Services) openChildren() error {
	manifest, profile, policy, deadline := s.manifest, s.profile, s.policy, rf3NetworkDeadline
	var err error
	s.snapshotTLS, err = newRF3ServiceTLS(manifest, profile, rafttransport.TrafficSnapshot,
		policy.NodesWith(serviceauthz.CapabilityMembership), s.currentRegistry)
	if err != nil {
		return errors.Join(errRF3Serving, err)
	}
	if s.owner != nil {
		s.children, err = newRF3DynamicChildResources(manifest, s.owner, s.node.schemas, s.execution.peer.Owners(), s.registry, s.inventory.templates)
		if err != nil {
			return err
		}
	}
	if s.listeners.native != nil {
		s.childPreparer, err = newRF3GroupChildPreparer(
			manifest, profile.LocalIdentity().Node,
			s.listeners.peer.Addr(), s.listeners.native.Addr(), s.listeners.control.Addr(), s.listeners.snapshot.Addr(),
			s.children,
		)
		if err != nil {
			return err
		}
		s.childPreparer.inventory = s.inventory
		if err := s.inventory.checkCapacity(s.childPreparer.slots); err != nil {
			return err
		}
		concurrency := min(manifest.SplitControl.operationLimit(), 8)
		s.control.childPrepare, err = splitcontroller.NewChildPrepareService(
			splitcontroller.ChildPrepareServiceOptions{
				Preparer: s.childPreparer,
				Authorize: func(identity rafttransport.PeerIdentity, request splitcontroller.ChildPreparation) bool {
					return request.ReplicaTarget().Node == profile.LocalIdentity().Node &&
						policy.Check(identity.Node, serviceauthz.CapabilityMembership) == serviceauthz.DecisionAllow
				},
				ReadDeadline: deadline, WriteDeadline: deadline,
				MaxConcurrent:    concurrency,
				MaxInflightBytes: uint64(splitcontroller.MaxChildPrepareWireBytes) * uint64(concurrency),
			},
		)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *rf3Services) openSplits() error {
	manifest, profile, policy := s.manifest, s.profile, s.policy
	var err error
	var topologyActions func(raftmember.RuntimeIdentity, *splitcontroller.RuntimeStoreLease, *clusterdriver.ReplicatedApply) (rf3SplitTopologyActions, error)
	if s.frontendProfile == nil && len(manifest.GatewaySeeds) != 0 {
		topologyActions = func(identity raftmember.RuntimeIdentity, lease *splitcontroller.RuntimeStoreLease, apply *clusterdriver.ReplicatedApply) (rf3SplitTopologyActions, error) {
			return newRF3ProxiedSplitTopologyActions(profile, serviceauthz.Authority{Node: profile.LocalIdentity().Node, Generation: policy.Generation()}, manifest.GatewaySeeds, identity, lease, apply)
		}
	}
	// A split child adopted at runtime receives the schema generation and
	// donor services a restart would give it before it becomes executable.
	var splitRegistrar splitcontroller.ExecutionGroupRegistrar = s.node
	if s.inventory != nil {
		splitRegistrar, err = newRF3SplitChildRegistrar(s.node, s.inventory, s.node.schemas, s.node.donors, profile.LocalIdentity().Node)
		if err != nil {
			return err
		}
	}
	split, err := newRF3SplitServingRuntime(rf3SplitServingOptions{
		manifest: manifest, prepared: s.prepared.groups, identities: s.groups.identities, commands: s.groups.commands,
		owners: s.execution.peer.Owners(), registrar: splitRegistrar, profile: profile, policy: policy, deadline: rf3NetworkDeadline,
		registry: s.registry, topologyProfile: s.frontendProfile, topologyActions: topologyActions,
		childPreparer: s.childPreparer, inventory: s.inventory, schemas: s.node.schemas, nodeOwner: s.owner, children: s.children,
	})
	if err != nil {
		return err
	}
	s.split = split
	s.control.split, s.control.planObservation = split.action, split.observation.service
	s.control.admission, s.control.tail, s.control.terminal = split.admission, split.tail, split.terminal
	s.control.sourceOwner = split.sourceOwner
	return nil
}

func (s *rf3Services) openNative() error {
	manifest, profile, policy, deadline := s.manifest, s.profile, s.policy, rf3NetworkDeadline
	var err error
	if s.listeners.native != nil {
		s.server, err = shardservice.NewReplicatedServer(
			s.execution.peer.Owners(), shardservice.DefaultReplicatedInFlightFrameBytes, rf3RequestTimeout,
		)
		if err != nil {
			return err
		}
		if err := s.node.native.bind(s.server, s.gate, manifest.ResourceGuard); err != nil {
			return err
		}
	}
	// serve-node reaches this same construction, so both binaries share it.
	bindRF3ReadClock(s.server)
	if s.server == nil {
		return nil
	}
	s.requireDirectory = rf3ServiceDirectoryRefreshConfigured(manifest, s.embeddedGateway != nil)
	var readerErr error
	s.ackReader, s.ackTransport, readerErr = newRF3FrontendDrainPreparedAckCutReaderWithSources(
		profile, manifest.GatewaySeeds, manifest.CanonicalSourceSeeds, manifest.NodeIncarnation, deadline, deadline,
		filepath.Join(manifest.ReplicaControl.SourceDataRoot, "frontend-drain-source-roster"),
	)
	if readerErr != nil {
		return readerErr
	}
	var managed *shardservice.ReplicatedServer
	if s.requireDirectory {
		managed = s.server
	}
	s.control.preparedAck, err = newRF3PreparedAckService(profile, policy, s.ackReader, managed, manifest.NodeIncarnation, deadline)
	if err != nil {
		return err
	}
	s.control.canonicalSource, err = newRF3CanonicalSourceControl(profile, policy, manifest.NodeIncarnation, deadline, &s.canonicalRows)
	return err
}

func (s *rf3Services) prepareGateway() error {
	var err error
	if s.embeddedGateway != nil {
		s.gateway, err = prepareRF3EmbeddedGateway(s.manifest, s.frontendProfile, s.frontendPolicy, s.nativeTLS, s.server)
		if err != nil {
			return err
		}
		s.gateway.config.NodeTLSProfile = s.profile
		// Followers install a ReadLatest proof from an authenticated source
		// before they open the semantic catalog. Catalog leaders use the local
		// row reader instead; a seed-less fixture must not wait on an empty
		// source reader that can never succeed.
		if s.requireDirectory {
			s.gateway.config.CanonicalFrontendDrainRuntimeSource = s.ackReader
		}
	}
	if s.requireDirectory {
		return s.server.SetRequireServiceDirectory(true)
	}
	return nil
}
