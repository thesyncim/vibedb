package gatewayruntime

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

type gatewayControllerMetrics struct {
	movePasses, moveDiscovered, moveAdvanced, moveCompleted, moveFaults       atomic.Uint64
	moveDurationNS, moveDurationMaxNS                                         atomic.Uint64
	splitPasses, splitDiscovered, splitTriggered, splitCompleted, splitFaults atomic.Uint64
	splitDurationNS, splitDurationMaxNS                                       atomic.Uint64
	// splitBarriers counts, by reason, the split operations a pass left
	// waiting instead of acting.
	splitBarriers [splitcontroller.BarrierReasonCount]atomic.Uint64
	// moveBarriers counts, by reason, the replica moves a pass left waiting
	// instead of acting.
	moveBarriers [rebalance.BarrierReasonCount]atomic.Uint64
	// hotUnsplittableSources is a gauge of hot-shard sources whose latest
	// window was an unsplittable hot bucket; hotUnsplittableWindows counts
	// such windows. Neither carries per-key labels.
	hotUnsplittableSources, hotUnsplittableWindows atomic.Uint64
}

type gatewayControllerMetricsSnapshot struct {
	MovePasses, MoveDiscovered, MoveAdvanced, MoveCompleted, MoveFaults       uint64
	MoveDurationNS, MoveDurationMaxNS                                         uint64
	SplitPasses, SplitDiscovered, SplitTriggered, SplitCompleted, SplitFaults uint64
	SplitDurationNS, SplitDurationMaxNS                                       uint64
	SplitBarriers                                                             [splitcontroller.BarrierReasonCount]uint64
	MoveBarriers                                                              [rebalance.BarrierReasonCount]uint64
	HotUnsplittableSources, HotUnsplittableWindows                            uint64
}

type gatewayControllerMetricsKey struct{}

func withGatewayControllerMetrics(ctx context.Context, metrics *gatewayControllerMetrics) context.Context {
	if ctx == nil || metrics == nil {
		return ctx
	}
	return context.WithValue(ctx, gatewayControllerMetricsKey{}, metrics)
}
func gatewayControllerMetricsFromContext(ctx context.Context) *gatewayControllerMetrics {
	metrics, _ := ctx.Value(gatewayControllerMetricsKey{}).(*gatewayControllerMetrics)
	return metrics
}

func (metrics *gatewayControllerMetrics) observeMove(pass rebalanceexec.ControllerPass, err error, elapsed time.Duration) {
	if metrics == nil {
		return
	}
	metrics.movePasses.Add(1)
	metrics.moveDiscovered.Add(uint64(pass.Moves))
	metrics.moveAdvanced.Add(uint64(pass.Advanced))
	metrics.moveCompleted.Add(uint64(pass.Completed))
	for reason, count := range pass.Barriers {
		metrics.moveBarriers[reason].Add(uint64(count))
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		metrics.moveFaults.Add(1)
	}
	metrics.moveDurationNS.Add(uint64(max(elapsed, 0)))
	atomicMax(&metrics.moveDurationMaxNS, uint64(max(elapsed, 0)))
}
func (metrics *gatewayControllerMetrics) observeSplit(pass splitcontroller.ControllerPass, err error, elapsed time.Duration) {
	if metrics == nil {
		return
	}
	metrics.splitPasses.Add(1)
	metrics.splitDiscovered.Add(uint64(pass.Discovered))
	metrics.splitTriggered.Add(uint64(pass.Triggered))
	metrics.splitCompleted.Add(uint64(pass.Completed))
	for reason, count := range pass.Barriers {
		metrics.splitBarriers[reason].Add(uint64(count))
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		metrics.splitFaults.Add(1)
	}
	metrics.splitDurationNS.Add(uint64(max(elapsed, 0)))
	atomicMax(&metrics.splitDurationMaxNS, uint64(max(elapsed, 0)))
}

type topologyRecoveryDemandKey struct{}

// withTopologyRecoveryDemand lets the topology controllers running under ctx
// demand a durable request recovery pass.
func withTopologyRecoveryDemand(ctx context.Context, demand *gateway.DurableRequestRecoveryDemand) context.Context {
	if ctx == nil || demand == nil {
		return ctx
	}
	return context.WithValue(ctx, topologyRecoveryDemandKey{}, demand)
}

// demandTopologyRecovery demands a recovery pass over every ledger range when
// a topology controller pass left an operation waiting on open transactions.
// The barrier is recorded on the group, not on the request that holds it, so
// the pass covers every range; a barrier that persists demands again on the
// next controller pass, which is the second read the driver acts on.
func demandTopologyRecovery(ctx context.Context, transactionBarriers uint64) {
	if transactionBarriers == 0 || ctx == nil {
		return
	}
	if demand, _ := ctx.Value(topologyRecoveryDemandKey{}).(*gateway.DurableRequestRecoveryDemand); demand != nil {
		demand.DemandTopology()
	}
}

// observeMovePass records a move pass, logs the moves it left waiting and
// demands recovery for a transaction barrier.
func observeMovePass(ctx context.Context, pass rebalanceexec.ControllerPass, err error, elapsed time.Duration, logf func(string, ...any)) {
	gatewayControllerMetricsFromContext(ctx).observeMove(pass, err, elapsed)
	demandTopologyRecovery(ctx, uint64(pass.Barriers[rebalance.BarrierSourceTransactionsActive]))
	if logf == nil {
		return
	}
	for _, barrier := range pass.Waiting {
		logf("gateway: replica move controller: operation %x waits at %s: %s: %v",
			barrier.Operation, barrier.Action, barrier.Reason, barrier.Cause)
	}
}

func atomicMax(value *atomic.Uint64, candidate uint64) {
	for current := value.Load(); candidate > current && !value.CompareAndSwap(current, candidate); current = value.Load() {
	}
}
func (metrics *gatewayControllerMetrics) Snapshot() gatewayControllerMetricsSnapshot {
	if metrics == nil {
		return gatewayControllerMetricsSnapshot{}
	}
	snapshot := gatewayControllerMetricsSnapshot{MovePasses: metrics.movePasses.Load(), MoveDiscovered: metrics.moveDiscovered.Load(), MoveAdvanced: metrics.moveAdvanced.Load(), MoveCompleted: metrics.moveCompleted.Load(), MoveFaults: metrics.moveFaults.Load(), MoveDurationNS: metrics.moveDurationNS.Load(), MoveDurationMaxNS: metrics.moveDurationMaxNS.Load(), SplitPasses: metrics.splitPasses.Load(), SplitDiscovered: metrics.splitDiscovered.Load(), SplitTriggered: metrics.splitTriggered.Load(), SplitCompleted: metrics.splitCompleted.Load(), SplitFaults: metrics.splitFaults.Load(), SplitDurationNS: metrics.splitDurationNS.Load(), SplitDurationMaxNS: metrics.splitDurationMaxNS.Load(),
		HotUnsplittableSources: metrics.hotUnsplittableSources.Load(), HotUnsplittableWindows: metrics.hotUnsplittableWindows.Load()}
	for reason := range snapshot.SplitBarriers {
		snapshot.SplitBarriers[reason] = metrics.splitBarriers[reason].Load()
	}
	for reason := range snapshot.MoveBarriers {
		snapshot.MoveBarriers[reason] = metrics.moveBarriers[reason].Load()
	}
	return snapshot
}

// observeHotShardUnsplittable publishes one controller's unsplittable state.
// windows is that controller's cumulative count; the caller passes the part
// not yet reported so the counter stays monotone across controller rebuilds.
func (metrics *gatewayControllerMetrics) observeHotShardUnsplittable(sources uint16, windows uint64) {
	if metrics == nil {
		return
	}
	metrics.hotUnsplittableSources.Store(uint64(sources))
	metrics.hotUnsplittableWindows.Add(windows)
}
