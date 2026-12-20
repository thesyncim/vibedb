package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

// bindReplicaControlManifestToLiveDirectory repairs a static startup roster
// after a catalog membership transition.  The static manifest remains the
// seed; a current endpoint is admitted only from the authenticated directory
// cut and is still checked against the catalog's group-local address.
func (runtime *Runtime) bindReplicaControlManifestToLiveDirectory(
	manifest gatewayReplicaControlManifest,
	catalog *gateway.Snapshot,
) (gatewayReplicaControlManifest, error) {
	if manifest.ValidateCatalog(catalog) == nil {
		return manifest, nil
	}
	if runtime == nil || runtime.ctx == nil {
		return gatewayReplicaControlManifest{}, errGatewayReplicaControlManifest
	}
	if runtime.controlDirectory != nil {
		return bindGatewayReplicaControlManifestToDirectory(manifest, catalog,
			runtime.controlDirectory.Nodes())
	}
	reader := runtime.config.ControlDirectory
	if reader == nil {
		reader = runtime.authority
	}
	cut, err := readGatewayControlDirectoryCut(runtime.ctx, reader)
	if err != nil {
		return gatewayReplicaControlManifest{}, errors.Join(errGatewayReplicaControlManifest, err)
	}
	return bindGatewayReplicaControlManifestToDirectory(manifest, catalog, cut.Nodes)
}

func (runtime *Runtime) newHotSplitFactory(manifest gatewayReplicaControlManifest) (*gatewayHotSplitFactory, error) {
	if runtime.provisioningCatalog == nil {
		initial, err := gateway.LoadSnapshot(runtime.config.CatalogPath)
		if err != nil {
			return nil, err
		}
		runtime.provisioningCatalog = initial
	}
	// Initial sources prove their original schema/storage provisioning. Moves
	// can replace every original replica without invalidating that proof.
	// Plans and serving routes are still fenced by the current catalog; online
	// table sources carry their own immutable provisioning fragment.
	return newGatewayHotSplitFactory(manifest, runtime.provisioningCatalog, runtime.provisionedSplitSources...)
}

func (runtime *Runtime) open() error {
	config := runtime.config
	var (
		profile *rafttransport.PeerTLS
		policy  *serviceauthz.Policy
		err     error
	)
	if config.DevPlaintext {
		if config.TLSProfile != nil || config.TLSCertificate != "" || config.TLSKey != "" ||
			config.TLSRoots != "" || config.TLSIdentityOID != "" || config.AuthorizationPolicy != "" ||
			config.Authorization != nil || len(config.ShardPeers) != 0 {
			return fmt.Errorf("%w: plaintext and TLS configuration are mutually exclusive", ErrInvalidConfig)
		}
		if config.InternalAuthority.Valid() {
			runtime.config.InternalAuthority = config.InternalAuthority
		} else {
			authority := serviceauthz.Authority{}
			authority.Node[0] = 1
			authority.Generation = 1
			runtime.config.InternalAuthority = authority
		}
	} else {
		profile = config.TLSProfile
		if profile == nil {
			profile, err = servicetls.LoadProfile(
				config.TLSCertificate, config.TLSKey, config.TLSRoots, config.TLSIdentityOID, time.Now,
			)
			if err != nil {
				return fmt.Errorf("load TLS profile: %w", err)
			}
			runtime.tlsReloader, err = newGatewayCredentialReloader(config, profile)
			if err != nil {
				return fmt.Errorf("TLS credential reloader: %w", err)
			}
		}
		policy = config.Authorization
		if policy == nil {
			if config.AuthorizationPolicy == "" {
				return fmt.Errorf("%w: authorization policy is required", ErrInvalidConfig)
			}
			policy, err = serviceauthz.LoadFile(config.AuthorizationPolicy)
			if err != nil {
				return fmt.Errorf("load authorization policy: %w", err)
			}
		}
		authority := config.InternalAuthority
		if !authority.Valid() {
			authority = serviceauthz.Authority{Node: profile.LocalIdentity().Node, Generation: policy.Generation()}
		}
		if authority.Node != profile.LocalIdentity().Node || authority.Generation != policy.Generation() {
			return fmt.Errorf("%w: internal authority does not match TLS identity and policy generation", ErrInvalidConfig)
		}
		required := serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite |
			serviceauthz.CapabilityDelegate | serviceauthz.CapabilityTopology |
			serviceauthz.CapabilityTransactionRecovery | serviceauthz.CapabilityRequestLedger |
			serviceauthz.CapabilityExecutionPin
		if config.SchemaRolloutPlan != "" || config.PGDDLSocket != "" || config.DDLOwnerAddress != "" {
			required |= serviceauthz.CapabilitySchema
		}
		if config.BackupRepositoryPath != "" {
			required |= serviceauthz.CapabilityBackup
		}
		if config.ReplicaControlManifestPath != "" && !config.ControlParticipantOnly {
			required |= serviceauthz.CapabilityMembership
		}
		if policy.Check(authority.Node, required) != serviceauthz.DecisionAllow {
			return fmt.Errorf("%w: local TLS identity lacks required gateway capabilities", ErrInvalidConfig)
		}
		runtime.config.InternalAuthority = authority
		runtime.config.Authorization = policy
		runtime.config.TLSProfile = profile
		clientTLS, tlsErr := gateway.NewAuthorizedClientTLS(profile, policy)
		if tlsErr != nil {
			return fmt.Errorf("create gateway client TLS: %w", tlsErr)
		}
		runtime.clientTLS = clientTLS
	}

	if err := runtime.initLiveObservability(); err != nil {
		return err
	}
	var shardDial gateway.DialFunc = config.ShardDial
	if shardDial == nil {
		shardDial = func(ctx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", address)
		}
	}
	if !config.DevStaticCatalog {
		runtime.journalLock, err = openGatewayJournalLock(config.CatalogSessionJournal)
		if err != nil {
			return fmt.Errorf("own gateway recovery journals: %w", err)
		}
	}
	var admissionGuard gateway.ResourceAdmissionGuard
	if config.ResourceGuard != nil {
		admissionGuard = config.ResourceGuard
	}
	var slowObserver gateway.SlowQueryObserver
	if config.SlowQueryThreshold > 0 && config.Logf != nil {
		logf := config.Logf
		slowObserver = func(ev gateway.SlowQueryEvent) {
			if ev.Err != nil {
				logf("gateway slow_query op=%s dur=%s route=%s shards=%d rows=%d err=%v sql=%q",
					ev.Operation, ev.Duration, ev.RouteKind, ev.Shards, ev.Rows, ev.Err, ev.SQL)
				return
			}
			logf("gateway slow_query op=%s dur=%s route=%s shards=%d rows=%d sql=%q",
				ev.Operation, ev.Duration, ev.RouteKind, ev.Shards, ev.Rows, ev.SQL)
		}
	}
	if config.DevStaticCatalog {
		runtime.exec, runtime.holder, err = newGatewayWithDial(
			config.CatalogPath, config.ShardDial, runtime.config.InternalAuthority,
			admissionGuard, config.SlowQueryThreshold, slowObserver,
		)
		if err != nil {
			return fmt.Errorf("load catalog: %w", err)
		}
	} else {
		if config.Transport == nil && !config.DevPlaintext {
			if profile == nil {
				return fmt.Errorf("%w: TLS profile is required for network transport", ErrInvalidConfig)
			}
			if len(config.ShardPeers) == 0 {
				return fmt.Errorf("%w: shard peers are required for network transport", ErrInvalidConfig)
			}
			runtime.shardTLS, err = servicetls.NewClient(servicetls.ClientOptions{
				TLS: profile, Class: rafttransport.TrafficShardSQL, Endpoints: config.ShardPeers,
				Dial: func(ctx context.Context, address string) (net.Conn, error) {
					return shardDial(ctx, address)
				}, HandshakeDeadline: servicetls.FixedDeadline(config.TLSHandshakeTimeout),
				MaxConnections: config.MaxShardConnections, MaxHandshakes: config.MaxShardHandshakes,
			})
			if err != nil {
				return fmt.Errorf("create authenticated shard transport: %w", err)
			}
		}
		var clientID replication.ID128 = config.CatalogClientID
		var retryHome replication.RetryHome = config.CatalogRetryHome
		var catalogDial gateway.DialFunc = shardDial
		if runtime.shardTLS != nil {
			catalogDial = runtime.shardTLS.Dial
		}
		runtime.exec, runtime.holder, runtime.authority, runtime.replicated, runtime.replicatedPool, err = newReplicatedCatalogGateway(
			runtime.ctx, config.CatalogPath, config.CatalogRouteSeedPath, catalogDial,
			profile, config.DevPlaintext, runtime.config.InternalAuthority,
			config.CatalogBootstrapIfMissing, config.CatalogRelation, config.CatalogAttempts,
			config.CatalogAttemptTimeout, config.TLSHandshakeTimeout, config.MaxShardConnections,
			config.MaxShardHandshakes, config.CatalogSessionJournal, clientID, retryHome,
			config.CatalogSessionLease, runtime, admissionGuard, config.SlowQueryThreshold, slowObserver,
			config.Clock, config.Transport,
		)
		if err != nil {
			return fmt.Errorf("open replicated catalog: %w", err)
		}
		runtime.routeSeedControl = runtime.authority.ReplicatedCatalogRouteSeedControl()
	}
	tableCatalogs := config.TableCatalogs
	if config.TableCatalogsPath != "" {
		listed, loadErr := loadGatewayTableCatalogPaths(config.TableCatalogsPath)
		if loadErr != nil {
			return fmt.Errorf("load table catalogs: %w", loadErr)
		}
		tableCatalogs = append(append([]string(nil), tableCatalogs...), listed...)
	}
	registrations := make([]gatewayTableCatalogRegistration, len(tableCatalogs))
	var startupManifest *gatewayReplicaControlManifest
	if len(tableCatalogs) != 0 && config.ReplicaControlManifestPath != "" {
		loaded, manifestErr := loadGatewayReplicaControlManifest(config.ReplicaControlManifestPath, profile.LocalIdentity().Node)
		if manifestErr != nil {
			return fmt.Errorf("load replica control manifest for table proofs: %w", manifestErr)
		}
		startupManifest = &loaded
	}
	for index, path := range tableCatalogs {
		if runtime.authority == nil {
			return fmt.Errorf("%w: table registration requires replicated catalog authority", ErrInvalidConfig)
		}
		registration, registerErr := openGatewayTableCatalog(path)
		if registerErr != nil {
			return fmt.Errorf("open table catalog %q: %w", path, registerErr)
		}
		registrations[index] = registration
		if registration.Source != nil {
			if startupManifest == nil {
				return fmt.Errorf("%w: bundled table catalog %q requires an enrolled replica-control roster", ErrInvalidConfig, path)
			}
			runtime.provisionedSplitSources = append(runtime.provisionedSplitSources, gatewayProvisionedSplitSource{
				Fragment: registration.Addition, Source: *registration.Source,
			})
		}
	}
	if startupManifest != nil && len(runtime.provisionedSplitSources) != 0 {
		boundManifest, bindErr := runtime.bindReplicaControlManifestToLiveDirectory(
			*startupManifest, runtime.holder.Current())
		if bindErr != nil {
			return fmt.Errorf("bind table provision bundle roster: %w", bindErr)
		}
		startupManifest = &boundManifest
		// Validate every paired fragment/source, including aggregate root and
		// capacity constraints, before any catalog CAS can publish one table.
		factory, preflightErr := runtime.newHotSplitFactory(*startupManifest)
		if preflightErr != nil {
			return fmt.Errorf("validate table provision bundles: %w", preflightErr)
		}
		runtime.hotSplitFactory = factory
	}
	// Validate the complete private catalog before advertising preflight.
	// Publication still needs linearizable reads of the final user groups.
	promotingTables := len(registrations) != 0 && config.Prepared != nil
	if promotingTables {
		additions := make([]*gateway.Snapshot, 0, len(registrations))
		for _, r := range registrations {
			if r.Addition != nil {
				additions = append(additions, r.Addition)
			}
		}
		if len(additions) > 0 {
			registerCtx, cancel := context.WithTimeout(runtime.ctx, time.Minute)
			err = registerGatewayTableWithDelay(registerCtx, func(ctx context.Context) error {
				return runtime.authority.RegisterPromotionTableBatch(ctx, 0, additions)
			}, 5*time.Millisecond, runtime.config.Logf)
			cancel()
			if err != nil {
				return fmt.Errorf("register promoted tables: %w", err)
			}
		}
		registrations = nil
	}
	for index, registration := range registrations {
		registerErr := error(nil)
		if registration.Addition != nil {
			registerCtx, cancel := context.WithTimeout(runtime.ctx, time.Minute)
			registerErr = registerGatewayDevTable(registerCtx, func(ctx context.Context) error {
				return runtime.authority.RegisterProvisionedTable(ctx, registration.Addition)
			}, runtime.config.Logf)
			cancel()
		}
		if registerErr != nil {
			return fmt.Errorf("register table catalog %q: %w", tableCatalogs[index], registerErr)
		}
	}
	if config.PromotionRoot != "" {
		job, readErr := dbimage.ReadJob(config.PromotionRoot)
		if readErr != nil || job.ID != config.PromotionJob || (job.Phase != "active" && (config.Prepared == nil || job.Phase != "prepared")) {
			return errors.Join(readErr, errors.New("invalid promotion catalog job"))
		}
		if len(job.Procedures) > 0 {
			if runtime.authority == nil {
				return fmt.Errorf("%w: procedure registration requires replicated catalog authority", ErrInvalidConfig)
			}
			registerCtx, cancel := context.WithTimeout(runtime.ctx, time.Minute)
			err = registerGatewayTableWithDelay(registerCtx, func(ctx context.Context) error {
				return runtime.authority.RegisterPromotionRoutines(ctx, job.Procedures)
			}, 5*time.Millisecond, runtime.config.Logf)
			cancel()
			if err != nil {
				return fmt.Errorf("register promoted procedures: %w", err)
			}
		}
	}
	if runtime.replicated != nil {
		runtime.data, err = gateway.NewReplicatedDataReaderWithOptions(gateway.ReplicatedDataReaderOptions{
			Catalog: runtime.holder, Executor: runtime.replicated, Refresh: runtime.authority.Refresh,
			MaxConcurrentReads: config.MaxNativeReadConcurrency, MaxInFlightReadBytes: config.MaxNativeReadBytes,
			MaxScatterConcurrency: config.MaxNativeScatterConcurrency,
		})
		if err != nil {
			return fmt.Errorf("initialize replicated data reader: %w", err)
		}
		ackKey := config.AckKey
		if ackKey == (gateway.DurableRequestAckDerivationKey{}) {
			ackKey, err = loadDurableAckKey(config.DurableAckKeyPath)
			if err != nil {
				return fmt.Errorf("load durable ACK key: %w", err)
			}
		}
		var lookup gateway.DirectCommitLookup
		var archive gateway.SplitAbortLookup
		if config.LocalCommit != nil || config.AbortLookup != nil {
			var open ReceiptOpener
			if config.ReplicaControlManifestPath != "" {
				// openReplicaControl installs the shared pool before serving.
				open = func(ctx context.Context, endpoint gateway.ReplicatedEndpoint, until time.Time) (rafttransport.PeerConnection, error) {
					return runtime.controlOpener.openControlEndpointUntil(ctx, endpoint, until)
				}
			}
			if config.LocalCommit != nil {
				lookup = config.LocalCommit(open)
			}
			if config.AbortLookup != nil {
				archive = config.AbortLookup(open, runtime.config.InternalAuthority)
			}
		}
		runtime.durable, err = newReplicatedDurableRuntime(replicatedDurableRuntimeOptions{
			LocalCommit: lookup, AbortLookup: archive,
			Planner: runtime.exec, Catalog: runtime.holder, CatalogControl: runtime.authority,
			Replicated: runtime.replicated, Authority: runtime.config.InternalAuthority,
			AckKey: ackKey, JournalBase: config.CatalogSessionJournal, Logf: config.Logf,
		})
		if err != nil {
			return fmt.Errorf("initialize durable request service: %w", err)
		}
	}
	if config.HotShardCapacityPath != "" {
		capacity, capacityErr := loadGatewayHotShardCapacity(config.HotShardCapacityPath)
		if capacityErr != nil {
			return fmt.Errorf("load hot-shard capacity: %w", capacityErr)
		}
		runtime.hotShardRuntime, err = newGatewayHotShardRuntime(
			runtime.ctx, runtime.holder, runtime.authority, capacity,
		)
		if err != nil || !runtime.exec.InstallPressureObserver(runtime.hotShardRuntime) ||
			runtime.data != nil && !runtime.data.InstallPressureObserver(runtime.hotShardRuntime) {
			return fmt.Errorf("initialize hot-shard pressure: %w", errors.Join(err, hotshard.ErrInvalidPressureCut))
		}
	}
	if len(config.LedgerSplits) != 0 {
		if config.ControlParticipantOnly || runtime.durable == nil {
			return fmt.Errorf("%w: ledger splits require an active replicated controller", ErrInvalidConfig)
		}
		var lease gateway.RequestLedgerSplitLease
		if config.ControllerLease != nil {
			lease = config.ControllerLease
		}
		runtime.ledgerScheduler, err = gateway.NewRequestLedgerSplitScheduler(runtime.authority, lease, config.LedgerSplits)
		if err != nil {
			return fmt.Errorf("enroll request ledger splits: %w", err)
		}
	}
	if err = runtime.openReplicaControl(); err != nil {
		return err
	}
	if err = runtime.openDDL(); err != nil {
		return err
	}
	var reserved *promotionPort
	if config.Prepared != nil {
		if config.Listener == nil {
			reserved, err = reservePromotionPort(config.ListenAddress)
			if err != nil {
				return err
			}
			defer reserved.close()
		}
		if err := runtime.awaitPromotion(); err != nil {
			return err
		}
	}
	if config.Listener != nil {
		runtime.listener = config.Listener
	} else if reserved != nil {
		runtime.listener, err = reserved.listen()
		if err != nil {
			return err
		}
	} else {
		runtime.listener, err = net.Listen("tcp", config.ListenAddress)
		if err != nil {
			return fmt.Errorf("listen gateway %q: %w", config.ListenAddress, err)
		}
	}
	err = runtime.restoreFrontendDrainFromDirectory(runtime.ctx)
	// The supervisor can be the retiring catalog leader. Keep admission
	// closed during the election and require a fresh authoritative read.
	if config.Prepared != nil && errors.Is(err, gateway.ErrReplicatedLeader) {
		ctx, cancel := context.WithTimeout(runtime.ctx, 15*time.Second)
		defer cancel()
		retry := time.NewTicker(50 * time.Millisecond)
		defer retry.Stop()
		for errors.Is(err, gateway.ErrReplicatedLeader) {
			select {
			case <-ctx.Done():
				return fmt.Errorf("restore frontend admission lifecycle: %w", errors.Join(err, ctx.Err()))
			case <-retry.C:
				err = runtime.restoreFrontendDrainFromDirectory(ctx)
			}
		}
	}
	if err != nil {
		return fmt.Errorf("restore frontend admission lifecycle: %w", err)
	}
	return nil
}

// newGatewayCredentialReloader retains the files open loaded profile from so
// SIGHUP can renew that exact live object in place.
func newGatewayCredentialReloader(config Config, profile *rafttransport.PeerTLS) (*servicetls.CredentialReloader, error) {
	return servicetls.NewCredentialReloader([]servicetls.ReloadableProfile{{
		Name: "gateway", Profile: profile, Files: servicetls.ProfileFiles{
			Certificate: config.TLSCertificate, Key: config.TLSKey,
			Roots: config.TLSRoots, IdentityOID: config.TLSIdentityOID,
		},
	}}, nil, time.Now)
}

// TLSReloader returns the in-place credential reloader for a profile this
// runtime loaded from files, or nil when the caller supplied TLSProfile (its
// owner reloads it) or the runtime is plaintext.
func (runtime *Runtime) TLSReloader() *servicetls.CredentialReloader {
	if runtime == nil {
		return nil
	}
	return runtime.tlsReloader
}

func (runtime *Runtime) awaitPromotion() error {
	// The supervisor may disappear while Open waits. Cancellation must
	// unwind the journal owner and control listener without serving.
	if err := runtime.ctx.Err(); err != nil {
		return err
	}
	if runtime.config.PGListenAddress != "" {
		port, err := reservePromotionPort(runtime.config.PGListenAddress)
		if err != nil {
			return err
		}
		runtime.pgPort = port
		if err := runtime.preparePostgreSQL(); err != nil {
			return err
		}
	}
	if runtime.config.PromotionAdvance != nil {
		return runtime.runPrivateTail()
	}
	close(runtime.config.Prepared)
	select {
	case <-runtime.ctx.Done():
		return runtime.ctx.Err()
	case <-runtime.config.Activation:
	}
	if err := runtime.ctx.Err(); err != nil {
		return err
	}
	return nil
}
