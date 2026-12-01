package gatewayruntime

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

// A move pass that left a move waiting on open transactions is counted as a
// barrier, not a fault, names the move in the log, and demands a recovery
// pass; a pass with no such barrier demands nothing.
func TestMovePassTransactionBarrierDemandsRecovery(t *testing.T) {
	metrics := new(gatewayControllerMetrics)
	demand := gateway.NewDurableRequestRecoveryDemand()
	ctx := withTopologyRecoveryDemand(withGatewayControllerMetrics(t.Context(), metrics), &demand)
	var logged []string
	logf := func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }

	observeMovePass(ctx, rebalanceexec.ControllerPass{Moves: 1, Advanced: 1}, nil, time.Nanosecond, logf)
	if len(demand.TopologyDemands()) != 0 || len(logged) != 0 {
		t.Fatalf("quiet pass demanded=%d logged=%q", len(demand.TopologyDemands()), logged)
	}

	var waiting rebalanceexec.ControllerPass
	waiting.Moves = 1
	waiting.Barriers[rebalance.BarrierSourceTransactionsActive] = 1
	waiting.Waiting = []rebalanceexec.MoveBarrier{{
		Operation: [32]byte{7}, Action: rebalance.ActionAdvanceOwnership,
		Reason: rebalance.BarrierSourceTransactionsActive, Cause: errors.New("source holds 1 active transaction(s)"),
	}}
	observeMovePass(ctx, waiting, nil, time.Nanosecond, logf)
	got := metrics.Snapshot()
	if got.MoveBarriers[rebalance.BarrierSourceTransactionsActive] != 1 || got.MoveFaults != 0 {
		t.Fatalf("move metrics=%+v", got)
	}
	if len(demand.TopologyDemands()) != 1 {
		t.Fatal("transaction barrier did not demand a recovery pass")
	}
	if len(logged) != 1 || !strings.Contains(logged[0], "waits at advance-ownership: source_transactions_active") {
		t.Fatalf("logged=%q", logged)
	}

	var buf bytes.Buffer
	writePrometheusControllerMetrics(&buf, got)
	if !strings.Contains(buf.String(), `vibedb_move_barriers_total{reason="source_transactions_active"} 1`) {
		t.Fatalf("prometheus output lacks the move barrier:\n%s", buf.String())
	}
}

// The split seal's transaction barrier demands a recovery pass too.
func TestSplitTransactionBarrierDemandsRecovery(t *testing.T) {
	demand := gateway.NewDurableRequestRecoveryDemand()
	ctx := withTopologyRecoveryDemand(t.Context(), &demand)
	var pass splitcontroller.ControllerPass
	pass.Barriers[splitcontroller.BarrierSessionsHeld] = 1
	demandTopologyRecovery(ctx, uint64(pass.Barriers[splitcontroller.BarrierSourceTransactionsActive]))
	if len(demand.TopologyDemands()) != 0 {
		t.Fatal("a barrier other than source_transactions_active demanded recovery")
	}
	pass.Barriers[splitcontroller.BarrierSourceTransactionsActive] = 1
	demandTopologyRecovery(ctx, uint64(pass.Barriers[splitcontroller.BarrierSourceTransactionsActive]))
	if len(demand.TopologyDemands()) != 1 {
		t.Fatal("split transaction barrier did not demand a recovery pass")
	}
}
