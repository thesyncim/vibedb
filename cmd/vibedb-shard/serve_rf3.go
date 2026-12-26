package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"net"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"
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
	nodes = append(nodes, policy.NodesWith(serviceauthz.CapabilityTransactionRecovery)...)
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
