package gatewayruntime

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/replication"
)

// runDurableRequestRecovery drives abandoned durable requests to their
// terminal outcome. Background passes run on the controller interval and only
// while this gateway holds the controller lease, which avoids duplicate work;
// safety never depends on it, since every step a pass takes is a ledger CAS.
// A capacity refusal at Create demands an immediate pass on its ledger range
// whether or not this gateway holds the lease: the refusing gateway is the one
// that knows the range is full. Demanded passes run on their own goroutine, so
// a background pass waiting on attempt deadlines never delays them. The
// driver never runs two passes over one ledger range at once: a demand that
// finds its range busy is run by the owning pass when it releases the range.
// A topology controller waiting on an open transaction
// (source_transactions_active) demands a pass over every range the same way;
// topology demands run on a third goroutine so a capacity burst cannot queue
// them. A control-participant frontend runs demanded passes only (background
// is false).
func runDurableRequestRecovery(
	ctx context.Context,
	recovery *gateway.DurableRequestRecovery,
	demands <-chan replication.Digest,
	topology <-chan struct{},
	interval time.Duration,
	background bool,
	elector *controllerlease.Elector,
	logf func(string, ...any),
) {
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Add(1)
	go func() {
		defer wg.Done()
		runDurableRequestRecoveryDemands(ctx, recovery, demands, logf)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		runDurableRequestRecoveryTopologyDemands(ctx, recovery, topology, logf)
	}()
	if !background {
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if elector != nil {
				if _, ok := elector.Lease(); !ok {
					continue
				}
			}
			if err := recovery.Pass(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logf("gateway: durable request recovery: %v", err)
			}
		}
	}
}

func runDurableRequestRecoveryDemands(
	ctx context.Context,
	recovery *gateway.DurableRequestRecovery,
	demands <-chan replication.Digest,
	logf func(string, ...any),
) {
	for {
		select {
		case <-ctx.Done():
			return
		case identity := <-demands:
			// A burst of refusals for one range is one demanded pass.
			pending := []replication.Digest{identity}
		drain:
			for len(pending) < cap(demands) {
				select {
				case next := <-demands:
					if !slices.Contains(pending, next) {
						pending = append(pending, next)
					}
				default:
					break drain
				}
			}
			for _, demanded := range pending {
				if err := recovery.Demand(ctx, demanded); err != nil && !errors.Is(err, context.Canceled) {
					logf("gateway: durable request recovery (capacity demand): %v", err)
				}
			}
		}
	}
}

func runDurableRequestRecoveryTopologyDemands(
	ctx context.Context,
	recovery *gateway.DurableRequestRecovery,
	demands <-chan struct{},
	logf func(string, ...any),
) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-demands:
			if err := recovery.DemandTopology(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logf("gateway: durable request recovery (topology barrier): %v", err)
			}
		}
	}
}

func writePrometheusTxnRecoveryMetrics(buf *bytes.Buffer, snapshot gateway.DurableRequestRecoverySnapshot) {
	promUint(buf, "vibedb_txn_recovery_passes_total", "counter", "Durable request recovery passes.", snapshot.Passes)
	promUint(buf, "vibedb_txn_recovery_requests_scanned_total", "counter", "Open requests read from the open-request index.", snapshot.Scanned)
	promHeader(buf, "vibedb_txn_recovery_attempts_total", "counter", "Recovery attempts on stalled requests, by trigger.")
	for trigger := gateway.DurableRequestRecoveryBackground; trigger < gateway.DurableRequestRecoveryTriggerCount; trigger++ {
		promUintLine(buf, "vibedb_txn_recovery_attempts_total", "trigger", trigger.String(), snapshot.Attempts[trigger])
	}
	promHeader(buf, "vibedb_txn_recovery_resolved_total", "counter", "Attempts that reached a terminal outcome, by outcome.")
	for outcome := gateway.DurableRequestRecoveryCommitted; outcome < gateway.DurableRequestRecoveryOutcomeCount; outcome++ {
		promUintLine(buf, "vibedb_txn_recovery_resolved_total", "outcome", outcome.String(), snapshot.Resolved[outcome])
	}
	promUint(buf, "vibedb_txn_recovery_advanced_total", "counter", "Attempts that moved a request without reaching its terminal.", snapshot.Advanced)
	promUint(buf, "vibedb_txn_recovery_live_total", "counter", "Requests left alone because another party moved them.", snapshot.Live)
	promHeader(buf, "vibedb_txn_recovery_waiting_total", "counter", "Attempts that stopped for a reason expected to clear, by reason.")
	for wait := gateway.DurableRequestRecoveryWaitNone + 1; wait < gateway.DurableRequestRecoveryWaitCount; wait++ {
		promUintLine(buf, "vibedb_txn_recovery_waiting_total", "reason", wait.String(), snapshot.Waiting[wait])
	}
	promHeader(buf, "vibedb_txn_recovery_stuck", "gauge", "Requests recovery cannot advance and no longer retries, by stall reason.")
	for reason := gateway.DurableRequestStallNone + 1; reason < gateway.DurableRequestStallReasonCount; reason++ {
		promUintLine(buf, "vibedb_txn_recovery_stuck", "reason", reason.String(), snapshot.Stuck[reason])
	}
	promUint(buf, "vibedb_txn_recovery_skipped_local_total", "counter", "Candidates not attempted because a call in this gateway was driving them.", snapshot.SkippedLocal)
	promUint(buf, "vibedb_txn_recovery_open_requests", "gauge", "Open durable requests counted by the last completed sweep of every ledger range.", uint64(snapshot.OpenRequests))
}

// Keep split I/O off both the user request and abandoned transaction
// recovery paths. Probe immediately on open, including after a crash.
func runLedgerSplitScheduler(ctx context.Context, s *gateway.RequestLedgerSplitScheduler, interval time.Duration, logf func(string, ...any)) {
	runInterval(ctx, interval, true, func() {
		if _, err := s.Pass(ctx); err != nil && ctx.Err() == nil {
			logf("gateway: request ledger split: %v", err)
		}
	})
}
