package gatewayruntime

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
)

func TestRequestLedgerSplitDriverStartupAndStop(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	reported := make(chan struct{}, 1)
	go func() {
		defer close(done)
		// A missing scheduler fails fast and reports the startup attempt.
		runLedgerSplitScheduler(ctx, nil, time.Hour, func(string, ...any) { reported <- struct{}{} })
	}()
	select {
	case <-reported:
	case <-time.After(5 * time.Second):
		t.Fatal("no immediate startup pass")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
}

// TestTxnRecoveryMetricsUseFixedLabelSets exports every series of the
// recovery driver with its closed label set, zero or not.
func TestTxnRecoveryMetricsUseFixedLabelSets(t *testing.T) {
	var snapshot gateway.DurableRequestRecoverySnapshot
	snapshot.Passes, snapshot.Scanned, snapshot.OpenRequests = 3, 7, 2
	snapshot.Attempts[gateway.DurableRequestRecoveryCapacityDemand] = 4
	snapshot.Resolved[gateway.DurableRequestRecoveryExpired] = 1
	snapshot.Waiting[gateway.DurableRequestRecoveryWaitPinSession] = 5
	snapshot.Stuck[gateway.DurableRequestStallRouteMismatch] = 1
	snapshot.SkippedLocal = 6
	var buf bytes.Buffer
	writePrometheusTxnRecoveryMetrics(&buf, snapshot)
	out := buf.String()
	for _, line := range []string{
		"vibedb_txn_recovery_passes_total 3\n",
		"vibedb_txn_recovery_requests_scanned_total 7\n",
		`vibedb_txn_recovery_attempts_total{trigger="background"} 0` + "\n",
		`vibedb_txn_recovery_attempts_total{trigger="capacity_demand"} 4` + "\n",
		`vibedb_txn_recovery_resolved_total{outcome="committed"} 0` + "\n",
		`vibedb_txn_recovery_resolved_total{outcome="aborted"} 0` + "\n",
		`vibedb_txn_recovery_resolved_total{outcome="expired"} 1` + "\n",
		"vibedb_txn_recovery_advanced_total 0\n",
		"vibedb_txn_recovery_live_total 0\n",
		`vibedb_txn_recovery_waiting_total{reason="pin_session_unavailable"} 5` + "\n",
		`vibedb_txn_recovery_waiting_total{reason="unresolved"} 0` + "\n",
		`vibedb_txn_recovery_stuck{reason="route_mismatch"} 1` + "\n",
		`vibedb_txn_recovery_stuck{reason="identity_conflict"} 0` + "\n",
		"vibedb_txn_recovery_skipped_local_total 6\n",
		"vibedb_txn_recovery_open_requests 2\n",
	} {
		if !strings.Contains(out, line) {
			t.Fatalf("metrics missing %q:\n%s", line, out)
		}
	}
	if strings.Contains(out, `reason="none"`) || strings.Contains(out, "invalid") {
		t.Fatalf("metrics export a sentinel label:\n%s", out)
	}
}
