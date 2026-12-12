package gateway

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func liveRF3GroupActiveTxnCount(t *testing.T, g *liveRF3ShardGroup) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for member := range g.owners {
		obs, err := g.owners[member].ObserveReplica(ctx, g.group, uint64(member+1))
		if err != nil {
			continue
		}
		if obs.Status.LeaderID == uint64(member+1) {
			return obs.State.ActiveTransactionCount
		}
	}
	// Fallback to any observable replica if leader election is momentarily in flight.
	for member := range g.owners {
		obs, err := g.owners[member].ObserveReplica(ctx, g.group, uint64(member+1))
		if err == nil {
			return obs.State.ActiveTransactionCount
		}
	}
	t.Fatalf("shard %s: unable to observe any replica", g.shard)
	return 0
}

func TestLiveRF3IdleReaperClearsStagedIntentsAndUnblocksSplitDrainBarrier(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)

	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:   h.holder,
		Executor:  h.replicated,
		Authority: h.userAuth,
	})
	if err != nil {
		t.Fatalf("NewReplicatedShardParticipantStore: %v", err)
	}
	clk := hlc.NewClock(nil, 20*time.Millisecond)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        clk,
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: store,
		Isolation:    distributedtxn.IsolationSerializable,
		IdleTimeout:  150 * time.Millisecond,
		ReapInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	reaperCtx, reaperCancel := context.WithCancel(context.Background())
	defer func() {
		reaperCancel()
		_ = coord.Close()
	}()

	srv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: h.executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	defer func() { _ = srv.Close() }()

	sessA := openSQLDiagnosticWireSession(t, srv)
	sessB := openSQLDiagnosticWireSession(t, srv)

	// Open a multi-shard interactive transaction touching both RF3 shards.
	wireRequireOK(t, sessA.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sessA.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 11)`, h.leftKey)), 'T')
	wireRequireOK(t, sessA.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 22)`, h.rightKey)), 'T')
	if coord.ActiveTxnCount() != 1 {
		t.Fatalf("ActiveTxnCount = %d, want 1", coord.ActiveTxnCount())
	}

	// Stage real durable RF3 intents for sessA's active transaction on both shards so
	// both RF3 shard leaders report ActiveTransactionCount == 1 (the exact condition
	// that triggers splitcontroller/rebalance BarrierSourceTransactionsActive).
	txnID := coord.BegunTxnCount()
	authCtx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	readTS := clk.Now()
	commitTS := readTS.Next()
	if err := store.StageIntents(authCtx, h.leftGroup, txnID, readTS, commitTS, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   EncodeDistributedKey("messages", h.leftKey),
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":11}`, h.leftKey)),
	}}); err != nil {
		t.Fatalf("StageIntents(left): %v", err)
	}
	if err := store.StageIntents(authCtx, h.rightGroup, txnID, readTS, commitTS, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   EncodeDistributedKey("messages", h.rightKey),
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":22}`, h.rightKey)),
	}}); err != nil {
		t.Fatalf("StageIntents(right): %v", err)
	}

	if got := liveRF3GroupActiveTxnCount(t, h.left); got != 1 {
		t.Fatalf("left RF3 ActiveTransactionCount before reap = %d, want 1", got)
	}
	if got := liveRF3GroupActiveTxnCount(t, h.right); got != 1 {
		t.Fatalf("right RF3 ActiveTransactionCount before reap = %d, want 1", got)
	}

	// Start the background reaper only after pre-reap staged intents are verified
	// on both live RF3 shards so slow -race Raft commits never trigger reaping
	// before the pre-reap assertions run.
	coord.StartReaper(reaperCtx)

	// Wait for the background reaper to abort the idle transaction and release
	// both RF3 shard intents, unblocking BarrierSourceTransactionsActive.
	waitForCondition(t, 5*time.Second, "RF3 idle reaper to clear staged intents and unblock split barrier", func() bool {
		return coord.ReapedCount() == 1 &&
			coord.ActiveTxnCount() == 0 &&
			store.PendingIntentCount(h.leftGroup) == 0 &&
			store.PendingIntentCount(h.rightGroup) == 0 &&
			liveRF3GroupActiveTxnCount(t, h.left) == 0 &&
			liveRF3GroupActiveTxnCount(t, h.right) == 0
	})

	// SafeGCTimestamp must advance past the reaped transaction's readTS.
	time.Sleep(30 * time.Millisecond)
	if safe := coord.SafeGCTimestamp(0); safe.IsEmpty() || safe.Less(readTS) {
		t.Fatalf("SafeGCTimestamp after RF3 reap = %v, want >= %v", safe, readTS)
	}

	// Concurrent RF3 writer immediately commits across both shards on the same keys.
	wireRequireOK(t, sessB.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sessB.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 111)`, h.leftKey)), 'T')
	wireRequireOK(t, sessB.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 222)`, h.rightKey)), 'T')
	wireRequireOK(t, sessB.query(t, `COMMIT`), 'I')

	// Expired session receives SQLSTATE 25P03 and recovers cleanly on ROLLBACK.
	msgs := sessA.query(t, `SELECT id, n FROM messages ORDER BY id`)
	fields := sqlDiagnosticErrorFields(t, msgs)
	if fields['C'] != "25P03" {
		t.Fatalf("expired RF3 session SQLSTATE = %q (msg=%q), want 25P03", fields['C'], fields['M'])
	}
	wireRequireOK(t, sessA.query(t, `ROLLBACK`), 'I')

	// Close stops the reaper goroutine cleanly.
	reaperCancel()
	if err := coord.Close(); err != nil {
		t.Fatalf("coord.Close: %v", err)
	}
	runtime.GC()
}
