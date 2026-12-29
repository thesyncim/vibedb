package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

type standaloneOpsFlags struct {
	initialDirectory   string
	clientIDText       string
	retryHomeText      string
	shardPeerTexts     []string
	maxMemoryBytes     uint64
	maxMemoryBytesSet  bool
	minFreeDiskBytes   uint64
	diskWatermarkPath  string
	controllerLeaseDir string
	controllerLeaseKey string
	controllerLeaseTTL time.Duration
}

// runServeThroughRuntime is the sole standalone serving entry point. It keeps
// CLI-only parsing and process signal wiring in the command package while all
// assembly, serving, and shutdown behavior lives on Runtime.
func runServeThroughRuntime(config Config, ops standaloneOpsFlags) (code int, handled bool) {
	if config.CatalogPath == "" {
		return 0, false
	}
	if !config.DevStaticCatalog && (decodeFixedHex(ops.clientIDText, config.CatalogClientID[:]) != nil ||
		decodeFixedHex(ops.retryHomeText, config.CatalogRetryHome[:]) != nil) {
		fmt.Fprintln(os.Stderr, "gateway: catalog client identity or retry home is not canonical hexadecimal")
		return 2, true
	}
	peers := make([]servicetls.Endpoint, len(ops.shardPeerTexts))
	for index, encoded := range ops.shardPeerTexts {
		separator := strings.LastIndexByte(encoded, '=')
		if separator <= 0 || separator == len(encoded)-1 {
			fmt.Fprintf(os.Stderr, "gateway: shard peer %d is not address=node-id\n", index)
			return 2, true
		}
		node, err := servicetls.ParseNodeID(encoded[separator+1:])
		if err != nil {
			fmt.Fprintf(os.Stderr, "gateway: shard peer %d: %v\n", index, err)
			return 2, true
		}
		peers[index] = servicetls.Endpoint{Address: encoded[:separator], Node: node}
	}
	config.ShardPeers = peers
	initialNodes, err := loadInitialNodeDirectory(ops.initialDirectory)
	if err != nil {
		fmt.Fprintf(os.Stderr, "gateway: initial node directory: %v\n", err)
		return 2, true
	}
	config.InitialNodeDirectory = initialNodes
	memory := resourceguard.ConfigureProcessMemory(ops.maxMemoryBytes, ops.maxMemoryBytesSet)
	if line := memory.Describe(); line != "" {
		fmt.Fprintf(os.Stderr, "gateway: %s\n", line)
	}
	if !memory.Node.Finite() {
		fmt.Fprintf(os.Stderr, "gateway: %s\n", memory.Node.Describe())
	}
	diskPath := ops.diskWatermarkPath
	if diskPath == "" && ops.minFreeDiskBytes > 0 {
		diskPath = filepath.Dir(config.CatalogPath)
	}
	config.ResourceGuard = resourceguard.StartNode(memory, resourceguard.Options{
		DiskPath:         diskPath,
		MinFreeDiskBytes: ops.minFreeDiskBytes,
	})
	if ops.controllerLeaseDir != "" {
		store, lerr := controllerlease.NewFileStore(ops.controllerLeaseDir)
		if lerr != nil {
			fmt.Fprintf(os.Stderr, "gateway: controller lease store: %v\n", lerr)
			return 2, true
		}
		holder := ops.clientIDText
		if holder == "" {
			holder = config.ListenAddress
		}
		elector, lerr := controllerlease.NewElector(store, controllerlease.Config{
			Key:      ops.controllerLeaseKey,
			Holder:   holder,
			LeaseTTL: ops.controllerLeaseTTL,
		})
		if lerr != nil {
			fmt.Fprintf(os.Stderr, "gateway: controller lease elector: %v\n", lerr)
			return 2, true
		}
		config.ControllerLease = elector
	}
	if err := resourceguard.CheckFDBudget(config.ListenerSocketDemand()...); err != nil {
		fmt.Fprintf(os.Stderr, "gateway: %v\n", err)
		return 2, true
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	runtime, err := Open(ctx, config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "gateway: open runtime: %v\n", err)
		if errors.Is(err, ErrInvalidConfig) {
			return 2, true
		}
		return 1, true
	}
	// SIGHUP renews the gateway credential in place from the same files; a
	// refused reload is logged and the running credential stays in force.
	stopTLSReload := runtime.TLSReloader().ServeSignals(ctx, config.Logf, syscall.SIGHUP)
	serveErr := runtime.Serve(ctx)
	stopTLSReload()
	closeErr := runtime.Close()
	if serveErr != nil || closeErr != nil {
		fmt.Fprintf(os.Stderr, "gateway: serve: %v\n", errors.Join(serveErr, closeErr))
		return 1, true
	}
	return 0, true
}
