package crashchaos

import (
	"context"
	"strconv"
	"testing"
	"time"
)

func TestSIGKILLCrashChaos(t *testing.T) {
	cycles := 30
	if raw := envOrEmpty("VIBEDB_CRASH_CYCLES"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			t.Fatalf("invalid VIBEDB_CRASH_CYCLES=%q", raw)
		}
		cycles = v
	}
	wideBatchRows := 48
	if raw := envOrEmpty("VIBEDB_CRASH_WIDE_BATCH_ROWS"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			t.Fatalf("invalid VIBEDB_CRASH_WIDE_BATCH_ROWS=%q", raw)
		}
		wideBatchRows = v
	}
	disableWideSeal := envOrEmpty("VIBEDB_CRASH_DISABLE_WIDE_SEAL") == "1"

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	workDir := t.TempDir()
	rep, err := Run(ctx, workDir, Config{
		Cycles:          cycles,
		NumAccounts:     16,
		InitialBalance:  10000,
		DocWorkers:      2,
		ColWorkers:      2,
		CrossWorkers:    1,
		WideWorkers:     1,
		WideBatchRows:   wideBatchRows,
		DisableWideSeal: disableWideSeal,
		MinRunWindow:    180 * time.Millisecond,
		MaxRunWindow:    450 * time.Millisecond,
		QueryTimeout:    15 * time.Second,
		StartupTimeout:  30 * time.Second,
		Seed:            0xC4A54C4A05,
		Logf:            t.Logf,
	})
	if err != nil {
		t.Fatalf("SIGKILL crash-chaos failed: %v\npartial report: %+v", err, rep)
	}

	t.Logf("SIGKILL CRASH-CHAOS SUMMARY:")
	t.Logf("  cycles_completed=%d cycles_killed=%d clean_restarts=%d", rep.CyclesCompleted, rep.CyclesKilled, rep.CleanRestarts)
	t.Logf("  total_acked_txns=%d (doc_xfer=%d col_xfer=%d cross_xfer=%d eph_ins=%d eph_del=%d wide_ins=%d wide_upd=%d wide_del=%d)",
		rep.TotalAckedTxns, rep.AckedTransfersDoc, rep.AckedTransfersCol, rep.AckedTransfersCross,
		rep.AckedEphemeralIns, rep.AckedEphemeralDel, rep.AckedWideBatchIns, rep.AckedWideRowUpd, rep.AckedWideRowDel)
	t.Logf("  seals=%d analyzes=%d ambiguous_in_flight=%d aborted_retries=%d",
		rep.SealCount, rep.AnalyzeCount, rep.AmbiguousCommits, rep.AbortedRetries)
	t.Logf("  lost_commits=%d torn_writes=%d parity_mismatches=%d server_log_alerts=%d",
		rep.LostCommits, rep.TornWrites, rep.ParityMismatches, len(rep.ServerLogAlerts))
	t.Logf("  final_balances doc=%d col=%d total=%d expected=%d",
		rep.DocBalanceSumFinal, rep.ColBalanceSumFinal, rep.DocBalanceSumFinal+rep.ColBalanceSumFinal, rep.ExpectedTotalBalance)
	t.Logf("  final_rows doc_ledger=%d col_ledger=%d col_wide=%d",
		rep.DocLedgerRowsFinal, rep.ColLedgerRowsFinal, rep.WideRowsFinal)

	if rep.LostCommits != 0 || rep.TornWrites != 0 || rep.ParityMismatches != 0 || len(rep.ServerLogAlerts) != 0 {
		t.Fatalf("integrity invariant violated: %+v", rep)
	}
	if rep.TotalAckedTxns == 0 {
		t.Fatal("zero acknowledged transactions executed")
	}
}
