package gatewayruntime

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/resourceguard"
)

// runServe parses the standalone command's compatibility flags and forwards
// the complete configuration to the reusable Runtime lifecycle. It contains
// no gateway assembly of its own.
func runServe(args []string) (exitCode int) {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	cfg := Config{
		Logf: func(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...) },
	}
	var (
		initialDirectory, catalogClientID, catalogRetryHome string
		tableCatalogs, shardPeers                           repeatedFlag
		catalogRelation                                     uint
		maxMemoryBytes                                      uint64
		minFreeDiskBytes                                    uint64
		diskWatermarkPath                                   string
		controllerLeaseDir, controllerLeaseKey              string
		controllerLeaseTTL                                  time.Duration
		distTxnIdleTimeout                                  time.Duration
	)
	fs.StringVar(&initialDirectory, "initial-node-directory", "", "canonical trusted initial physical-node directory for first bootstrap")
	fs.StringVar(&cfg.CatalogPath, "catalog", "", "path to the persisted catalog generation")
	fs.Var(&tableCatalogs, "register-table-catalog", "authenticated provisioned single-table catalog to register before serving (repeatable)")
	fs.StringVar(&cfg.CatalogRouteSeedPath, "catalog-route-seed", "", "path to the last authenticated crash-safe catalog route seed")
	fs.BoolVar(&cfg.DevStaticCatalog, "dev-static-catalog", false, "explicitly use the local catalog file as development authority")
	fs.BoolVar(&cfg.CatalogBootstrapIfMissing, "catalog-bootstrap-if-missing", false, "atomically publish and attest the immutable generation-one catalog proof when authority is empty")
	fs.UintVar(&catalogRelation, "catalog-relation", 0, "authenticated relation ID storing catalog and operation records")
	fs.IntVar(&cfg.CatalogAttempts, "catalog-attempts", 8, "bounded leader-routing attempts for replicated catalog operations")
	fs.DurationVar(&cfg.CatalogAttemptTimeout, "catalog-attempt-timeout", 5*time.Second, "per-endpoint replicated catalog attempt deadline")
	fs.StringVar(&cfg.CatalogSessionJournal, "catalog-session-journal", "", "durable native controller session journal base path")
	fs.StringVar(&cfg.DurableAckKeyPath, "durable-ack-key", "", "cluster-shared 64-character lowercase hexadecimal durable ACK key file")
	fs.StringVar(&catalogClientID, "catalog-client-id", "", "stable 32-hex-character controller client identity")
	fs.StringVar(&catalogRetryHome, "catalog-retry-home", "", "stable 16-hex-character controller retry-home identity")
	fs.DurationVar(&cfg.CatalogSessionLease, "catalog-session-lease", 24*time.Hour, "monotonic controller session renewal interval")
	fs.DurationVar(&cfg.ControllerInterval, "controller-interval", time.Second, "bounded replicated split reconciliation interval")
	fs.StringVar(&cfg.HotShardCapacityPath, "hot-shard-capacity", "", "strict canonical vibejson provisioned pressure capacities")
	fs.DurationVar(&cfg.HotShardInterval, "hot-shard-interval", time.Second, "pressure-window publication cadence; not correctness authority")
	fs.StringVar(&cfg.ReplicaControlManifestPath, "replica-control-manifest", "", "strict canonical vibejson replica-control topology and bounds")
	fs.StringVar(&cfg.BackupRepositoryPath, "backup-repository", "", "absolute server-local durable backup repository directory")
	fs.IntVar(&cfg.BackupMaxBackups, "backup-max-backups", 16, "hard retained certified backup bound")
	fs.IntVar(&cfg.BackupMaxArtifacts, "backup-max-artifacts", 4096, "hard retained backup artifact bound")
	fs.Uint64Var(&cfg.BackupMaxArtifactBytes, "backup-max-artifact-bytes", 64<<30, "hard bytes per backup artifact")
	fs.Uint64Var(&cfg.BackupMaxDiskBytes, "backup-max-disk-bytes", 256<<30, "hard aggregate backup repository bytes")
	fs.StringVar(&cfg.SchemaRolloutPlan, "schema-rollout-plan", "", "strict canonical vibejson per-replica schema rollout plan")
	fs.BoolVar(&cfg.SchemaRolloutOnce, "schema-rollout-once", false, "execute the authenticated schema rollout and exit")
	fs.StringVar(&cfg.ListenAddress, "listen", "127.0.0.1:0", "host:port to serve on")
	fs.StringVar(&cfg.PGListenAddress, "pg-dev-listen", "", "optional loopback-only, trust-authenticated PostgreSQL endpoint with durable auto-commit writes")
	fs.StringVar(&cfg.PGDDLSocket, "pg-dev-ddl-socket", "", "private Unix socket of the local development provisioning supervisor")
	fs.BoolVar(&cfg.DevPlaintext, "dev-plaintext-loopback", false, "explicitly permit unauthenticated loopback development serving")
	fs.StringVar(&cfg.TLSCertificate, "tls-certificate", "", "PEM gateway certificate chain")
	fs.StringVar(&cfg.TLSKey, "tls-key", "", "PEM gateway private key")
	fs.StringVar(&cfg.TLSRoots, "tls-roots", "", "PEM client trust roots")
	fs.StringVar(&cfg.TLSIdentityOID, "tls-identity-oid", "", "operator VibeDB identity OID")
	fs.DurationVar(&cfg.TLSHandshakeTimeout, "tls-handshake-timeout", 5*time.Second, "hard TLS handshake deadline")
	fs.IntVar(&cfg.MaxConnections, "max-client-connections", 1024, "hard authenticated client connection bound")
	fs.IntVar(&cfg.MaxHandshakes, "max-client-handshakes", 64, "hard concurrent TLS handshake bound")
	fs.StringVar(&cfg.AuthorizationPolicy, "authorization-policy", "", "bounded vibejson principal/capability policy")
	fs.Var(&shardPeers, "shard-peer", "authenticated shard address=32-character-hex-NodeID; repeat for each endpoint")
	fs.IntVar(&cfg.MaxShardConnections, "max-shard-connections-per-pool", 4096, "hard connection bound for each authenticated SQL and RF3 shard pool; transient control pools cap this at 8")
	fs.IntVar(&cfg.MaxShardHandshakes, "max-shard-handshakes-per-pool", 64, "hard concurrent TLS handshake bound for each authenticated SQL and RF3 shard pool; transient control pools cap this at 8")
	fs.IntVar(&cfg.MaxNativeReadConcurrency, "max-native-read-concurrency", gateway.DefaultReplicatedReadConcurrency, "hard concurrent public RF3 point-read bound")
	fs.Uint64Var(&cfg.MaxNativeReadBytes, "max-native-read-bytes", gateway.DefaultReplicatedReadInFlight, "hard aggregate schema-bounded public RF3 response-byte reservation")
	fs.IntVar(&cfg.MaxNativeScatterConcurrency, "max-native-scatter-concurrency", gateway.DefaultReplicatedScatterConcurrency, "hard concurrent RF3 shard-group reads; requests may contain more groups and drain through this bound")
	fs.StringVar(&cfg.MetricsHTTPListenAddress, "metrics-http-listen", "", "optional loopback HTTP observability listen address serving /healthz, /readyz, and Prometheus /metrics")
	fs.DurationVar(&cfg.FrontendDrainGracePeriod, "frontend-drain-grace-period", 0, "optional bounded drain grace period after which lingering sessions are force-closed during frontend drain (0 waits indefinitely)")
	fs.Uint64Var(&maxMemoryBytes, "max-memory-bytes", 0, resourceguard.MaxMemoryFlagUsage)
	fs.Uint64Var(&minFreeDiskBytes, "min-free-disk-bytes", 0, "optional hard minimum free filesystem bytes admission watermark (0 disables)")
	fs.StringVar(&diskWatermarkPath, "disk-watermark-path", "", "filesystem path sampled for -min-free-disk-bytes (defaults to catalog directory)")
	fs.DurationVar(&cfg.SlowQueryThreshold, "slow-query-threshold", 0, "optional duration threshold above which slow reads/writes are logged (0 disables)")
	fs.StringVar(&controllerLeaseDir, "controller-lease-dir", "", "optional shared directory for durable CAS-fenced controller lease failover across frontends")
	fs.StringVar(&controllerLeaseKey, "controller-lease-key", "vibedb/controller/primary", "lease key name inside -controller-lease-dir")
	fs.DurationVar(&controllerLeaseTTL, "controller-lease-ttl", 10*time.Second, "controller lease TTL when -controller-lease-dir is set")
	fs.DurationVar(&distTxnIdleTimeout, "distributed-txn-idle-timeout", DefaultDistributedTxnIdleTimeout, "interactive distributed transaction inactivity timeout after which the transaction is aborted by its next touch (0 disables)")
	fs.DurationVar(&cfg.PGIdleInTransactionSessionTimeout, "pg-idle-in-transaction-timeout", 0, "default PostgreSQL idle_in_transaction_session_timeout for new sessions (0 disables)")
	fs.DurationVar(&cfg.PGStatementTimeout, "pg-statement-timeout", 0, "default PostgreSQL statement_timeout for new sessions (0 disables)")
	obsFlags := RegisterObservabilityFlags(fs, defaultGatewayOTLPServiceName)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	obsCfg, err := obsFlags.Config()
	if err != nil {
		fmt.Fprintf(os.Stderr, "gateway: observability flags: %v\n", err)
		return 2
	}
	cfg.Observability = obsCfg
	cfg.CatalogRelation = replication.RelationID(catalogRelation)
	cfg.TableCatalogs = append([]string(nil), tableCatalogs...)
	cfg.DistributedTxnIdleTimeout = cliDistributedTxnTimeout(distTxnIdleTimeout)
	if distTxnIdleTimeout < 0 || cfg.PGIdleInTransactionSessionTimeout < 0 || cfg.PGStatementTimeout < 0 {
		fmt.Fprintln(os.Stderr, "gateway: transaction and statement timeouts must be >= 0")
		return 2
	}
	if cfg.CatalogPath == "" {
		usage()
		return 2
	}
	if cfg.PGDDLSocket != "" && (cfg.PGListenAddress == "" || !filepath.IsAbs(cfg.PGDDLSocket) || cfg.DevStaticCatalog) {
		fmt.Fprintln(os.Stderr, "gateway: local DDL requires RF3 PostgreSQL and an absolute private Unix socket")
		return 2
	}
	if cfg.PGListenAddress != "" {
		if err := requireLoopbackListen(cfg.PGListenAddress); err != nil || cfg.DevStaticCatalog {
			fmt.Fprintln(os.Stderr, "gateway: pg-dev-listen requires a loopback address and RF3 catalog")
			return 2
		}
	}
	if cfg.SchemaRolloutOnce && cfg.SchemaRolloutPlan == "" ||
		cfg.SchemaRolloutPlan != "" && (cfg.DevStaticCatalog || cfg.DevPlaintext || cfg.ReplicaControlManifestPath == "") {
		fmt.Fprintln(os.Stderr, "gateway: schema rollout requires replicated catalog and authenticated replica-control manifest")
		return 2
	}
	if cfg.BackupRepositoryPath != "" && (!filepath.IsAbs(cfg.BackupRepositoryPath) ||
		filepath.Clean(cfg.BackupRepositoryPath) != cfg.BackupRepositoryPath || cfg.DevStaticCatalog ||
		cfg.DevPlaintext || cfg.ReplicaControlManifestPath == "") {
		fmt.Fprintln(os.Stderr, "gateway: backup repository requires an absolute clean path, replicated catalog, TLS, and replica-control manifest")
		return 2
	}
	if err := validateGatewayHotShardServeMode(
		cfg.HotShardCapacityPath, cfg.ReplicaControlManifestPath, cfg.DevStaticCatalog, cfg.DevPlaintext,
	); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if cfg.DevStaticCatalog {
		if !cfg.DevPlaintext || cfg.CatalogBootstrapIfMissing || catalogRelation != 0 ||
			cfg.CatalogRouteSeedPath != "" || cfg.HotShardCapacityPath != "" || cfg.DurableAckKeyPath != "" {
			fmt.Fprintln(os.Stderr, "gateway: static catalog is an explicit plaintext development mode")
			return 2
		}
	} else if cfg.CatalogRouteSeedPath == "" || cfg.CatalogRouteSeedPath == cfg.CatalogPath ||
		catalogRelation == 0 || catalogRelation > uint(replication.MaxRelationID) || cfg.CatalogAttempts <= 0 ||
		cfg.CatalogAttemptTimeout <= 0 || cfg.CatalogSessionJournal == "" || cfg.DurableAckKeyPath == "" ||
		cfg.ControllerInterval <= 0 || cfg.CatalogSessionLease <= 0 || cfg.HotShardInterval <= 0 ||
		len(catalogClientID) != 32 || len(catalogRetryHome) != 16 {
		fmt.Fprintln(os.Stderr, "gateway: replicated catalog relation, identities, journal, and positive bounds are required")
		return 2
	}
	returnServe, handled := runServeThroughRuntime(cfg, standaloneOpsFlags{
		initialDirectory:   initialDirectory,
		clientIDText:       catalogClientID,
		retryHomeText:      catalogRetryHome,
		shardPeerTexts:     shardPeers,
		maxMemoryBytes:     maxMemoryBytes,
		maxMemoryBytesSet:  flagWasSet(fs, "max-memory-bytes"),
		minFreeDiskBytes:   minFreeDiskBytes,
		diskWatermarkPath:  diskWatermarkPath,
		controllerLeaseDir: controllerLeaseDir,
		controllerLeaseKey: controllerLeaseKey,
		controllerLeaseTTL: controllerLeaseTTL,
	})
	if !handled {
		return 2
	}
	return returnServe
}

func cliDistributedTxnTimeout(v time.Duration) time.Duration {
	if v == 0 {
		return DisableDistributedTxnTimeout
	}
	return v
}

// flagWasSet distinguishes an explicit flag value, including 0, from its
// default so host-derived defaults never override operator configuration.
func flagWasSet(fs *flag.FlagSet, name string) bool {
	set := false
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}
