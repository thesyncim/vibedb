package requestledger

import (
	"testing"
)

func TestPlanningLeasePageAppendRenewal(t *testing.T) {
	plan := testPlan(t, 2*MaxPlanPageBytes+256)
	key := testKey(false)
	keyDigest, _ := KeyDigest(key)
	root, _ := PlanRoot(keyDigest, plan)
	base, _, cursor := testHead(t, false)
	contract := ExecutionContract{
		CatalogGeneration:            base.CatalogGeneration,
		PinID:                        base.PinID,
		PinDigest:                    base.PinDigest,
		RouteSchemaCertificateDigest: base.RouteSchemaCertificateDigest,
		MaxPendingWaveBytes:          base.MaxPendingWaveBytes,
		MaxContinuationBytes:         base.MaxContinuationBytes,
		MaxTerminalBytes:             base.MaxTerminalBytes,
		PlanBuildID:                  testDigest("renewal-build"),
		PlanBuildGeneration:          1,
		PlanningLeaseSpan:            10,
		PlanningLeaseGeneration:      1,
		PlanningLeaseDurationNanos:   30_000_000_000, // 30s
		TerminalTransitionTag:        base.TerminalTransitionTag,
		FinalWaveCount:               1,
		TerminalStateDigest:          NextStateDigest(base.TerminalTransitionTag, cursor),
		TerminalSummaryDigest:        base.TerminalSummaryDigest,
		AbortTerminalTransitionTag:   base.AbortTerminalTransitionTag,
		AbortFinalWaveCount:          1,
		AbortTerminalStateDigest:     base.AbortTerminalStateDigest,
	}
	template, err := NewPagedHeadWithExecutionContract(
		key, testDigest("renewal-request"), testDigest("renewal-terminal"), uint64(len(plan)), root, contract,
	)
	if err != nil {
		t.Fatal(err)
	}
	const createClock uint64 = 1_000_000_000_000
	head, err := MaterializeCreateAt(template, 5, createClock)
	if err != nil {
		t.Fatal(err)
	}
	if head.PlanningLeaseExpiryIndex != 15 || head.PlanningLeaseExpiryNanos != createClock+contract.PlanningLeaseDurationNanos {
		t.Fatalf("materialized expiry = (%d, %d)", head.PlanningLeaseExpiryIndex, head.PlanningLeaseExpiryNanos)
	}
	// Exact retry recognition stays allocation-free with materialized wall clock.
	templateRaw, err := AppendHead(nil, template)
	if err != nil {
		t.Fatal(err)
	}
	persistedRaw, err := AppendHead(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	if !SameCreateBytes(persistedRaw, templateRaw) {
		t.Fatal("SameCreateBytes rejected materialized wall-clock head")
	}

	// Append page 0 at applied index 12 (shortly before initial expiry 15) and clock +20s.
	page0, err := NewPlanPageData(head, 0, Digest{}, plan[:MaxPlanPageBytes])
	if err != nil {
		t.Fatal(err)
	}
	batch0Raw, err := AppendPlanPageBatch(nil, []PlanPageRecord{page0})
	if err != nil {
		t.Fatal(err)
	}
	batch0, err := OpenPlanPageBatch(batch0Raw)
	if err != nil {
		t.Fatal(err)
	}
	const page0Clock = createClock + 20_000_000_000
	head, err = AdvanceHeadPageBatchWithLease(head, batch0, 2, false, 12, page0Clock)
	if err != nil {
		t.Fatal(err)
	}
	if head.PlanningLeaseExpiryIndex != 22 {
		t.Fatalf("renewed PlanningLeaseExpiryIndex = %d, want 22", head.PlanningLeaseExpiryIndex)
	}
	if head.PlanningLeaseExpiryNanos != page0Clock+contract.PlanningLeaseDurationNanos {
		t.Fatalf("renewed PlanningLeaseExpiryNanos = %d, want %d", head.PlanningLeaseExpiryNanos, page0Clock+contract.PlanningLeaseDurationNanos)
	}
	// Old applied-index deadline (15) and old wall-clock deadline (createClock+30s) must now be refused.
	if _, err := NewPlanningExpiryRequest(head, 15); err == nil {
		t.Fatal("expired against old applied-index deadline after page-append renewal")
	}
	if _, err := NewPlanningExpiryRequestAt(head, 15, createClock+contract.PlanningLeaseDurationNanos+1); err == nil {
		t.Fatal("expired against old wall-clock deadline after page-append renewal")
	}
	// Expiry at the renewed applied index or renewed wall clock succeeds.
	if _, err := NewPlanningExpiryRequest(head, 22); err != nil {
		t.Fatalf("expiry at renewed applied index failed: %v", err)
	}
	if _, err := NewPlanningExpiryRequestAt(head, 13, page0Clock+contract.PlanningLeaseDurationNanos); err != nil {
		t.Fatalf("expiry at renewed wall clock failed: %v", err)
	}
}

func TestPlanningLeaseWallClockExpiryOnIdleGroup(t *testing.T) {
	plan := testPlan(t, MaxInlinePlanBytes+64)
	key := testKey(false)
	keyDigest, _ := KeyDigest(key)
	root, _ := PlanRoot(keyDigest, plan)
	base, _, cursor := testHead(t, false)
	contract := ExecutionContract{
		CatalogGeneration:            base.CatalogGeneration,
		PinID:                        base.PinID,
		PinDigest:                    base.PinDigest,
		RouteSchemaCertificateDigest: base.RouteSchemaCertificateDigest,
		MaxPendingWaveBytes:          base.MaxPendingWaveBytes,
		MaxContinuationBytes:         base.MaxContinuationBytes,
		MaxTerminalBytes:             base.MaxTerminalBytes,
		PlanBuildID:                  testDigest("idle-build"),
		PlanBuildGeneration:          1,
		PlanningLeaseSpan:            MaxPlanningLeaseSpan,
		PlanningLeaseGeneration:      1,
		PlanningLeaseDurationNanos:   10_000_000_000, // 10s
		TerminalTransitionTag:        base.TerminalTransitionTag,
		FinalWaveCount:               1,
		TerminalStateDigest:          NextStateDigest(base.TerminalTransitionTag, cursor),
		TerminalSummaryDigest:        base.TerminalSummaryDigest,
		AbortTerminalTransitionTag:   base.AbortTerminalTransitionTag,
		AbortFinalWaveCount:          1,
		AbortTerminalStateDigest:     base.AbortTerminalStateDigest,
	}
	template, err := NewPagedHeadWithExecutionContract(
		key, testDigest("idle-request"), testDigest("idle-terminal"), uint64(len(plan)), root, contract,
	)
	if err != nil {
		t.Fatal(err)
	}
	const createClock uint64 = 5_000_000_000_000
	head, err := MaterializeCreateAt(template, 2, createClock)
	if err != nil {
		t.Fatal(err)
	}
	// Before wall clock reaches expiry on an idle group (applied = 3 << 2 + MaxPlanningLeaseSpan): rejected.
	if _, err := NewPlanningExpiryRequestAt(head, 3, createClock+contract.PlanningLeaseDurationNanos-1); err == nil {
		t.Fatal("accepted wall-clock expiry before deadline")
	}
	// At wall clock deadline on idle group: accepted even though applied index is only 3!
	expiry, err := NewPlanningExpiryRequestAt(head, 3, createClock+contract.PlanningLeaseDurationNanos)
	if err != nil {
		t.Fatalf("wall-clock expiry on idle group rejected: %v", err)
	}
	raw, err := AppendPlanningExpiryRequest(nil, expiry)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPlanningExpiryRequest(raw)
	if err != nil || opened != expiry {
		t.Fatalf("expiry request roundtrip = %+v, err=%v", opened, err)
	}
	expired, err := MarkPlanningExpired(head, expiry, 2)
	if err != nil || expired.Phase != PhaseExpired {
		t.Fatalf("MarkPlanningExpired = %+v, err=%v", expired.Phase, err)
	}

	// RestartPlanningAt refreshes the wall-clock deadline so the restarted build isn't immediately expired.
	restart, err := NewPlanningRestartRequest(expired, 3, 3+head.PlanningLeaseSpan, testDigest("idle-build-2"))
	if err != nil {
		t.Fatal(err)
	}
	const restartClock = createClock + 20_000_000_000
	restarted, err := RestartPlanningAt(expired, restart, 3, restartClock)
	if err != nil {
		t.Fatal(err)
	}
	if restarted.PlanningLeaseExpiryNanos != restartClock+contract.PlanningLeaseDurationNanos {
		t.Fatalf("restarted expiry nanos = %d, want %d", restarted.PlanningLeaseExpiryNanos, restartClock+contract.PlanningLeaseDurationNanos)
	}
	if _, err := NewPlanningExpiryRequestAt(restarted, 4, restartClock+contract.PlanningLeaseDurationNanos-1); err == nil {
		t.Fatal("restarted build expired prematurely on wall clock")
	}
}
