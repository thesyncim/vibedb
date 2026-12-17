package gatewayruntime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	buf.WriteString("# HELP vibedb_txn_recovery_passes_total Durable request recovery passes.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_passes_total counter\n")
	fmt.Fprintf(buf, "vibedb_txn_recovery_passes_total %d\n", snapshot.Passes)

	buf.WriteString("# HELP vibedb_txn_recovery_requests_scanned_total Open requests read from the open-request index.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_requests_scanned_total counter\n")
	fmt.Fprintf(buf, "vibedb_txn_recovery_requests_scanned_total %d\n", snapshot.Scanned)

	buf.WriteString("# HELP vibedb_txn_recovery_attempts_total Recovery attempts on stalled requests, by trigger.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_attempts_total counter\n")
	for trigger := gateway.DurableRequestRecoveryBackground; trigger < gateway.DurableRequestRecoveryTriggerCount; trigger++ {
		fmt.Fprintf(buf, "vibedb_txn_recovery_attempts_total{trigger=%q} %d\n", trigger.String(), snapshot.Attempts[trigger])
	}

	buf.WriteString("# HELP vibedb_txn_recovery_resolved_total Attempts that reached a terminal outcome, by outcome.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_resolved_total counter\n")
	for outcome := gateway.DurableRequestRecoveryCommitted; outcome < gateway.DurableRequestRecoveryOutcomeCount; outcome++ {
		fmt.Fprintf(buf, "vibedb_txn_recovery_resolved_total{outcome=%q} %d\n", outcome.String(), snapshot.Resolved[outcome])
	}

	buf.WriteString("# HELP vibedb_txn_recovery_advanced_total Attempts that moved a request without reaching its terminal.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_advanced_total counter\n")
	fmt.Fprintf(buf, "vibedb_txn_recovery_advanced_total %d\n", snapshot.Advanced)

	buf.WriteString("# HELP vibedb_txn_recovery_live_total Requests left alone because another party moved them.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_live_total counter\n")
	fmt.Fprintf(buf, "vibedb_txn_recovery_live_total %d\n", snapshot.Live)

	buf.WriteString("# HELP vibedb_txn_recovery_waiting_total Attempts that stopped for a reason expected to clear, by reason.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_waiting_total counter\n")
	for wait := gateway.DurableRequestRecoveryWaitNone + 1; wait < gateway.DurableRequestRecoveryWaitCount; wait++ {
		fmt.Fprintf(buf, "vibedb_txn_recovery_waiting_total{reason=%q} %d\n", wait.String(), snapshot.Waiting[wait])
	}

	buf.WriteString("# HELP vibedb_txn_recovery_stuck Requests recovery cannot advance and no longer retries, by stall reason.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_stuck gauge\n")
	for reason := gateway.DurableRequestStallNone + 1; reason < gateway.DurableRequestStallReasonCount; reason++ {
		fmt.Fprintf(buf, "vibedb_txn_recovery_stuck{reason=%q} %d\n", reason.String(), snapshot.Stuck[reason])
	}

	buf.WriteString("# HELP vibedb_txn_recovery_skipped_local_total Candidates not attempted because a call in this gateway was driving them.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_skipped_local_total counter\n")
	fmt.Fprintf(buf, "vibedb_txn_recovery_skipped_local_total %d\n", snapshot.SkippedLocal)

	buf.WriteString("# HELP vibedb_txn_recovery_open_requests Open durable requests counted by the last completed sweep of every ledger range.\n")
	buf.WriteString("# TYPE vibedb_txn_recovery_open_requests gauge\n")
	fmt.Fprintf(buf, "vibedb_txn_recovery_open_requests %d\n", snapshot.OpenRequests)
}

// Keep split I/O off both the user request and abandoned transaction
// recovery paths. Probe immediately on open, including after a crash.
func runLedgerSplitScheduler(ctx context.Context, s *gateway.RequestLedgerSplitScheduler, interval time.Duration, logf func(string, ...any)) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		if _, err := s.Pass(ctx); err != nil && ctx.Err() == nil {
			logf("gateway: request ledger split: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
