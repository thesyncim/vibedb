package gatewayruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type noopRoundTripper struct{}

func (noopRoundTripper) DoReplicated(context.Context, gateway.ReplicatedEndpoint, *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	return nil, context.Canceled
}

func newTestLifecycleRuntime(t *testing.T, journalPath string, clientID replication.ID128) *Runtime {
	t.Helper()
	catalogPath := runtimeLifecycleCatalog(t)
	snap, err := gateway.LoadSnapshot(catalogPath)
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	holder := gateway.NewCatalogHolder(snap)
	replicatedExec, err := gateway.NewReplicatedExecutor(noopRoundTripper{}, 1, time.Second)
	if err != nil {
		t.Fatalf("NewReplicatedExecutor: %v", err)
	}
	exec := gateway.NewExecutor(&gateway.ReplicatedSQLTransport{Executor: replicatedExec}, holder, gateway.Options{
		Clock: hlc.NewClock(nil, 10*time.Millisecond),
	})
	ctx, cancel := context.WithCancel(context.Background())
	auth := serviceauthz.Authority{Generation: 1}
	auth.Node[0] = 7
	return &Runtime{
		config: Config{
			CatalogSessionJournal:    journalPath,
			CatalogClientID:          clientID,
			InternalAuthority:        auth,
			DistributedTxnGCInterval: 10 * time.Millisecond,
		},
		exec:       exec,
		holder:     holder,
		replicated: replicatedExec,
		ctx:        ctx,
		cancel:     cancel,
	}
}

func TestGatewayRuntimeDistributedTxnReplicatedDecisionsAndGCLifecycle(t *testing.T) {
	dir := t.TempDir()
	journalBase := filepath.Join(dir, "gateway.session")
	clientID := replication.ID128{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	rt := newTestLifecycleRuntime(t, journalBase, clientID)
	coord, err := rt.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator: %v", err)
	}
	if rt.distDecisions == nil {
		t.Fatal("expected the replicated decision store")
	}
	if rt.distMVCCGCDone == nil {
		t.Fatal("expected periodic MVCC GC goroutine to be started")
	}
	// Decisions live in replicated records: no gateway-local journal.
	if _, err := os.Stat(journalBase + ".txn-decisions"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gateway-local decision journal stat err=%v, want not exist", err)
	}

	tx, err := coord.Begin(context.Background())
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	// Let the periodic MVCC GC ticker fire several times while tx is active and after rollback.
	time.Sleep(35 * time.Millisecond)
	if coord.ActiveTxnCount() != 1 {
		t.Fatalf("ActiveTxnCount = %d, want 1", coord.ActiveTxnCount())
	}
	if err := tx.Rollback(context.Background()); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	time.Sleep(35 * time.Millisecond)

	rt.cancel()
	rt.waitOptionalServices()
	if err := rt.closeResources(); err != nil {
		t.Fatalf("closeResources: %v", err)
	}
}

func TestGatewayRuntimeDistributedTxnEphemeralLifecycle(t *testing.T) {
	rt := newTestLifecycleRuntime(t, "", replication.ID128{})
	coord, err := rt.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator ephemeral: %v", err)
	}
	if coord == nil || rt.distDecisions == nil {
		t.Fatal("expected non-nil coordinator and decision store")
	}
	if rt.distMVCCGCDone == nil {
		t.Fatal("expected MVCC GC loop to run even in ephemeral mode")
	}

	time.Sleep(25 * time.Millisecond)
	rt.cancel()
	rt.waitOptionalServices()
	if err := rt.closeResources(); err != nil {
		t.Fatalf("closeResources ephemeral: %v", err)
	}
}

// A startup recovery pass that cannot reach any group does not fail the
// open: every shard RPC fails here. Blocked intents redrive it inline.
func TestGatewayRuntimeDistributedTxnOpenNeverWaitsOnRecovery(t *testing.T) {
	rt := newTestLifecycleRuntime(t, filepath.Join(t.TempDir(), "gateway.session"), replication.ID128{9})
	started := time.Now()
	if _, err := rt.openDistributedTxnCoordinator(); err != nil {
		t.Fatalf("openDistributedTxnCoordinator: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("open took %v", elapsed)
	}
	time.Sleep(20 * time.Millisecond)
	rt.cancel()
	rt.waitOptionalServices()
	if err := rt.closeResources(); err != nil {
		t.Fatalf("closeResources: %v", err)
	}
}

func TestGatewayRuntimeDistributedTxnReaperDefaultsLifecycleAndZeroLeak(t *testing.T) {
	// 1. Zero config selects safe production defaults (5m idle, no lifetime bound).
	rtDefault := newTestLifecycleRuntime(t, "", replication.ID128{})
	coordDefault, err := rtDefault.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator default: %v", err)
	}
	if coordDefault.IdleTimeout() != DefaultDistributedTxnIdleTimeout {
		t.Fatalf("default IdleTimeout = %v, want %v", coordDefault.IdleTimeout(), DefaultDistributedTxnIdleTimeout)
	}
	rtDefault.cancel()
	rtDefault.waitOptionalServices()
	if err := rtDefault.closeResources(); err != nil {
		t.Fatalf("closeResources default: %v", err)
	}

	// 2. DisableDistributedTxnTimeout disables coordinator-level expiration.
	rtDisabled := newTestLifecycleRuntime(t, "", replication.ID128{})
	rtDisabled.config.DistributedTxnIdleTimeout = DisableDistributedTxnTimeout
	coordDisabled, err := rtDisabled.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator disabled: %v", err)
	}
	if coordDisabled.IdleTimeout() != 0 {
		t.Fatalf("disabled IdleTimeout = %v, want 0", coordDisabled.IdleTimeout())
	}
	rtDisabled.cancel()
	rtDisabled.waitOptionalServices()
	if err := rtDisabled.closeResources(); err != nil {
		t.Fatalf("closeResources disabled: %v", err)
	}

	// 3. Configured short IdleTimeout automatically reaps abandoned interactive
	// transactions, advances SafeGCTimestamp, and shuts down with zero goroutine leaks.
	runtime.GC()
	baselineGoroutines := runtime.NumGoroutine()

	rt := newTestLifecycleRuntime(t, "", replication.ID128{})
	rt.config.DistributedTxnIdleTimeout = 40 * time.Millisecond
	rt.config.DistributedTxnReapInterval = 10 * time.Millisecond

	coord, err := rt.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator reaper: %v", err)
	}

	tx, err := coord.Begin(context.Background())
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if coord.ActiveTxnCount() != 1 {
		t.Fatalf("ActiveTxnCount = %d, want 1", coord.ActiveTxnCount())
	}
	readTS := tx.ReadCut().ReadTS

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if coord.ReapedCount() == 1 && coord.ActiveTxnCount() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if coord.ReapedCount() != 1 || coord.ActiveTxnCount() != 0 {
		t.Fatalf("reaper did not expire abandoned txn: reaped=%d active=%d", coord.ReapedCount(), coord.ActiveTxnCount())
	}
	if !tx.Expired() {
		t.Fatal("expected tx.Expired() == true after background reap")
	}
	if _, err := tx.Commit(context.Background()); !errors.Is(err, distributedtxn.ErrTransactionExpired) {
		t.Fatalf("Commit after reap err = %v, want ErrTransactionExpired", err)
	}

	// SafeGCTimestamp is no longer pinned by the expired transaction's ReadTS.
	time.Sleep(20 * time.Millisecond)
	if safe := coord.SafeGCTimestamp(0); !safe.IsEmpty() && safe.Less(readTS) {
		t.Fatalf("SafeGCTimestamp %v stayed below reaped ReadTS %v", safe, readTS)
	}

	// Clean shutdown joins both the reaper and MVCC GC goroutines with zero leaks.
	rt.cancel()
	rt.waitOptionalServices()
	if err := rt.closeResources(); err != nil {
		t.Fatalf("closeResources reaper: %v", err)
	}

	leakDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(leakDeadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baselineGoroutines+2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > baselineGoroutines+2 {
		t.Fatalf("goroutine count after shutdown = %d, baseline = %d (possible reaper leak)", after, baselineGoroutines)
	}
}

func TestValidatePGEndpointOptionsRejectsNegativeTimeouts(t *testing.T) {
	if err := validatePGEndpointOptions(PGEndpointOptions{
		Address:                         "127.0.0.1:0",
		IdleInTransactionSessionTimeout: -time.Second,
	}); err == nil {
		t.Fatal("expected error for negative IdleInTransactionSessionTimeout")
	}
	if err := validatePGEndpointOptions(PGEndpointOptions{
		Address:          "127.0.0.1:0",
		StatementTimeout: -time.Second,
	}); err == nil {
		t.Fatal("expected error for negative StatementTimeout")
	}
}
