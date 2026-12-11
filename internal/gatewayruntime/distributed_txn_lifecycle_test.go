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

func TestGatewayRuntimeDistributedTxnDurableJournalAndGCLifecycle(t *testing.T) {
	dir := t.TempDir()
	journalBase := filepath.Join(dir, "gateway.session")
	decisionPath := journalBase + ".txn-decisions"
	clientID := replication.ID128{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	// Pre-populate a durable decision journal with a pending transaction with
	// empty participant list (exercises full startup Recover -> ABORTED -> resolved).
	preJournal, err := distributedtxn.OpenJournal(decisionPath)
	if err != nil {
		t.Fatalf("pre-OpenJournal: %v", err)
	}
	if err := preJournal.PutDecision(context.Background(), distributedtxn.DecisionRecord{
		TxnID:    42,
		Status:   distributedtxn.TxnDecisionPending,
		CommitTS: hlc.Timestamp{WallTime: 1000, Logical: 1},
	}); err != nil {
		t.Fatalf("pre-PutDecision: %v", err)
	}
	if err := preJournal.Close(); err != nil {
		t.Fatalf("pre-Close: %v", err)
	}

	rt := newTestLifecycleRuntime(t, journalBase, clientID)
	coord, err := rt.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator: %v", err)
	}
	if rt.distDecisionJournal == nil {
		t.Fatal("expected durable distDecisionJournal to be opened when CatalogSessionJournal is set")
	}
	if rt.distMVCCGCDone == nil {
		t.Fatal("expected periodic MVCC GC goroutine to be started")
	}
	if _, err := os.Stat(decisionPath); err != nil {
		t.Fatalf("expected decision journal file at %s: %v", decisionPath, err)
	}

	// Startup Recover must have transitioned txn 42 from PENDING -> ABORTED and marked it resolved.
	rec, found, err := rt.distDecisionJournal.GetDecision(context.Background(), 42)
	if err != nil || !found || rec.Status != distributedtxn.TxnDecisionAborted {
		t.Fatalf("recovered txn 42 = (%+v, %v, %v), want ABORTED", rec, found, err)
	}
	unresolved, err := rt.distDecisionJournal.ListUnresolvedDecisions(context.Background())
	if err != nil || len(unresolved) != 0 {
		t.Fatalf("unresolved after startup Recover = (%d, %v), want 0", len(unresolved), err)
	}

	// Post-startup Begin must seed TxnID > 42.
	tx, err := coord.Begin(context.Background())
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if tx.ID() <= 42 {
		t.Fatalf("post-recovery TxnID = %d, want > 42", tx.ID())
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

	// Deterministic instance salt must match CatalogClientID across restarts.
	if got := rt.distributedTxnInstanceSalt(); got != [16]byte(clientID) {
		t.Fatalf("distributedTxnInstanceSalt = %x, want %x", got, clientID)
	}

	// Clean shutdown: cancel context, join GC goroutine, close decision journal.
	rt.cancel()
	rt.waitOptionalServices()
	if err := rt.closeResources(); err != nil {
		t.Fatalf("closeResources: %v", err)
	}

	// Verify the journal is closed after closeResources.
	if _, _, err := rt.distDecisionJournal.GetDecision(context.Background(), 42); err == nil {
		t.Fatal("expected GetDecision on closed distDecisionJournal to return error")
	}
}

func TestGatewayRuntimeDistributedTxnEphemeralMemoryFallback(t *testing.T) {
	rt := newTestLifecycleRuntime(t, "", replication.ID128{})
	coord, err := rt.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator ephemeral: %v", err)
	}
	if coord == nil {
		t.Fatal("expected non-nil coordinator")
	}
	if rt.distDecisionJournal != nil {
		t.Fatal("expected nil distDecisionJournal for ephemeral runtime without CatalogSessionJournal")
	}
	if rt.distMVCCGCDone == nil {
		t.Fatal("expected MVCC GC loop to run even in ephemeral mode")
	}
	if got := rt.distributedTxnInstanceSalt(); got != ([16]byte{}) {
		t.Fatalf("ephemeral distributedTxnInstanceSalt = %x, want zero", got)
	}

	time.Sleep(25 * time.Millisecond)
	rt.cancel()
	rt.waitOptionalServices()
	if err := rt.closeResources(); err != nil {
		t.Fatalf("closeResources ephemeral: %v", err)
	}
}

func TestGatewayRuntimeDistributedTxnOpenClosesJournalOnRecoverError(t *testing.T) {
	dir := t.TempDir()
	journalBase := filepath.Join(dir, "gateway.session")
	rt := newTestLifecycleRuntime(t, journalBase, replication.ID128{9})
	// Cancel context before open so Recover(runtime.ctx) fails immediately.
	rt.cancel()
	if _, err := rt.openDistributedTxnCoordinator(); err == nil {
		t.Fatal("expected openDistributedTxnCoordinator to fail on canceled context")
	}
	if rt.distDecisionJournal != nil {
		t.Fatal("expected distDecisionJournal to remain nil and closed after Recover failure")
	}
	if rt.distMVCCGCDone != nil {
		t.Fatal("expected distMVCCGCDone to remain nil after Recover failure")
	}
	// Reopening the same journal path must succeed cleanly.
	j, err := distributedtxn.OpenJournal(journalBase + ".txn-decisions")
	if err != nil {
		t.Fatalf("reopen decision journal after failed open: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("close reopened decision journal: %v", err)
	}
}

func TestGatewayRuntimeDistributedTxnReaperDefaultsLifecycleAndZeroLeak(t *testing.T) {
	// 1. Zero config selects safe production defaults (5m idle / 30m max lifetime).
	rtDefault := newTestLifecycleRuntime(t, "", replication.ID128{})
	coordDefault, err := rtDefault.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator default: %v", err)
	}
	if coordDefault.IdleTimeout() != DefaultDistributedTxnIdleTimeout {
		t.Fatalf("default IdleTimeout = %v, want %v", coordDefault.IdleTimeout(), DefaultDistributedTxnIdleTimeout)
	}
	if coordDefault.MaxLifetime() != DefaultDistributedTxnMaxLifetime {
		t.Fatalf("default MaxLifetime = %v, want %v", coordDefault.MaxLifetime(), DefaultDistributedTxnMaxLifetime)
	}
	rtDefault.cancel()
	rtDefault.waitOptionalServices()
	if err := rtDefault.closeResources(); err != nil {
		t.Fatalf("closeResources default: %v", err)
	}

	// 2. DisableDistributedTxnTimeout disables coordinator-level expiration.
	rtDisabled := newTestLifecycleRuntime(t, "", replication.ID128{})
	rtDisabled.config.DistributedTxnIdleTimeout = DisableDistributedTxnTimeout
	rtDisabled.config.DistributedTxnMaxLifetime = DisableDistributedTxnTimeout
	coordDisabled, err := rtDisabled.openDistributedTxnCoordinator()
	if err != nil {
		t.Fatalf("openDistributedTxnCoordinator disabled: %v", err)
	}
	if coordDisabled.IdleTimeout() != 0 || coordDisabled.MaxLifetime() != 0 {
		t.Fatalf("disabled timeouts = (%v, %v), want (0, 0)", coordDisabled.IdleTimeout(), coordDisabled.MaxLifetime())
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
	rt.config.DistributedTxnMaxLifetime = 5 * time.Second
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
