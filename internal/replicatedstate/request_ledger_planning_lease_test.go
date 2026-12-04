package replicatedstate

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestRequestLedgerPlanningLeaseWallClockExpiryAndPageAppendRenewal(t *testing.T) {
	f := newRequestLedgerMachineFixture(t, 128<<20)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	applied := uint64(1)
	sequence := uint64(0)
	applyAt := func(wallNanos int64, cmd requestledger.Command) RequestLedgerCompletionResult {
		t.Helper()
		cmd.ExpectedRangeIdentity = f.machine.options.RequestLedgerRange.Identity
		inner, err := requestledger.AppendCommand(nil, cmd)
		if err != nil {
			t.Fatal(err)
		}
		sequence++
		raw := requestLedgerOuterCommand(t, f, sequence, inner)
		applied++
		meta := stampedMeta(applied, absoluteStamp(wallNanos, 0))
		if _, err := f.machine.ApplyNormal(meta, raw); err != nil {
			t.Fatalf("ApplyNormal(%d): %v", applied, err)
		}
		return requestLedgerCompletionForCommand(t, f.machine, raw)
	}
	readHead := func(key requestledger.RequestKey) requestledger.HeadRecord {
		t.Helper()
		req := RequestLedgerReadRequest{
			Key:                   key,
			ExpectedRangeIdentity: f.machine.options.RequestLedgerRange.Identity,
			Kind:                  RequestLedgerReadHead,
			MinimumApplied:        applied,
			MaxBytes:              uint32(RequestLedgerReadMaxBytes(RequestLedgerReadHead)),
		}
		res, err := f.machine.RequestLedgerReadInto(req, make([]byte, 0, req.MaxBytes))
		if err != nil || !res.Found {
			t.Fatalf("read head: found=%v err=%v", res.Found, err)
		}
		head, err := requestledger.OpenHead(res.Value)
		if err != nil {
			t.Fatal(err)
		}
		return head
	}

	plan, err := requestledger.AppendPlan(nil, bytes.Repeat([]byte{0x42}, 2*requestledger.MaxPlanPageBytes))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Idle group wall-clock expiry: large applied-index lease (MaxPlanningLeaseSpan),
	// short 10s commit-clock lease. Group stays idle; expiry succeeds via commit clock.
	idleKey := requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, TenantDigest: requestledger.Digest{0x51},
		Principal: requestledger.PrincipalID{0x52}, Request: requestledger.RequestID{0x53},
	}
	idleKeyDigest, _ := requestledger.KeyDigest(idleKey)
	idleRoot, _ := requestledger.PlanRoot(idleKeyDigest, plan)
	idleHead, err := requestledger.NewPagedHead(idleKey, requestledger.Digest{0x54}, requestledger.Digest{0x55}, uint64(len(plan)), idleRoot)
	if err != nil {
		t.Fatal(err)
	}
	idleHead.PlanningLeaseSpan = requestledger.MaxPlanningLeaseSpan
	idleHead.PlanningLeaseDurationNanos = 10_000_000_000 // 10s
	idleHome, _ := requestledger.Home(idleKey)
	idleRaw, err := requestledger.AppendHead(nil, idleHead)
	if err != nil {
		t.Fatal(err)
	}
	const t0 int64 = 1_000_000_000_000
	if comp := applyAt(t0, requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: 1,
		KeyDigest: idleHead.KeyDigest, RequestDigest: idleHead.RequestDigest,
		PlanRoot: idleHead.PlanRoot, SubjectDigest: idleHead.TerminalContractDigest,
		Home: idleHome, Payload: idleRaw,
	}); comp.ResultCode != ResultApplied {
		t.Fatalf("create idle planning: %+v", comp)
	}
	persistedIdle := readHead(idleKey)
	if persistedIdle.PlanningLeaseExpiryNanos != uint64(t0)+idleHead.PlanningLeaseDurationNanos {
		t.Fatalf("idle expiry nanos = %d, want %d", persistedIdle.PlanningLeaseExpiryNanos, uint64(t0)+idleHead.PlanningLeaseDurationNanos)
	}

	// Premature expiry (clock at t0+5s, observed=t0+10s > commit clock): conflict!
	fakeExpiry, err := requestledger.NewPlanningExpiryRequestAt(persistedIdle, applied+1, uint64(t0)+10_000_000_000)
	if err != nil {
		t.Fatal(err)
	}
	fakeExpiryRaw, _ := requestledger.AppendPlanningExpiryRequest(nil, fakeExpiry)
	if comp := applyAt(t0+5_000_000_000, requestledger.Command{
		Operation: requestledger.OperationExpirePlanning, ExpectedRevision: 1, Revision: 2,
		KeyDigest: persistedIdle.KeyDigest, RequestDigest: persistedIdle.RequestDigest,
		PlanRoot: persistedIdle.PlanRoot, SubjectDigest: persistedIdle.PlanBuildID,
		Home: idleHome, Payload: fakeExpiryRaw,
	}); comp.ResultCode != ResultRequestLedgerConflict {
		t.Fatalf("premature wall-clock expiry should conflict, got %+v", comp)
	}

	// Wall clock advances to t0+15s while applied index is still tiny (<< MaxPlanningLeaseSpan): expires!
	validExpiry, err := requestledger.NewPlanningExpiryRequestAt(persistedIdle, applied+1, uint64(t0)+15_000_000_000)
	if err != nil {
		t.Fatal(err)
	}
	validExpiryRaw, _ := requestledger.AppendPlanningExpiryRequest(nil, validExpiry)
	if comp := applyAt(t0+15_000_000_000, requestledger.Command{
		Operation: requestledger.OperationExpirePlanning, ExpectedRevision: 1, Revision: 2,
		KeyDigest: persistedIdle.KeyDigest, RequestDigest: persistedIdle.RequestDigest,
		PlanRoot: persistedIdle.PlanRoot, SubjectDigest: persistedIdle.PlanBuildID,
		Home: idleHome, Payload: validExpiryRaw,
	}); comp.ResultCode != ResultApplied || comp.Phase != requestledger.PhaseExpired {
		t.Fatalf("idle-group wall-clock expiry failed: %+v", comp)
	}

	// 2. Page-append lease renewal on a busy group: PlanningLeaseSpan=4, duration=10s.
	liveKey := requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, TenantDigest: requestledger.Digest{0x61},
		Principal: requestledger.PrincipalID{0x62}, Request: requestledger.RequestID{0x63},
	}
	liveKeyDigest, _ := requestledger.KeyDigest(liveKey)
	liveRoot, _ := requestledger.PlanRoot(liveKeyDigest, plan)
	liveHead, err := requestledger.NewPagedHead(liveKey, requestledger.Digest{0x64}, requestledger.Digest{0x65}, uint64(len(plan)), liveRoot)
	if err != nil {
		t.Fatal(err)
	}
	liveHead.PlanningLeaseSpan = 4
	liveHead.PlanningLeaseDurationNanos = 10_000_000_000
	liveHome, _ := requestledger.Home(liveKey)
	liveRaw, _ := requestledger.AppendHead(nil, liveHead)
	const t1 int64 = t0 + 20_000_000_000
	if comp := applyAt(t1, requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: 1,
		KeyDigest: liveHead.KeyDigest, RequestDigest: liveHead.RequestDigest,
		PlanRoot: liveHead.PlanRoot, SubjectDigest: liveHead.TerminalContractDigest,
		Home: liveHome, Payload: liveRaw,
	}); comp.ResultCode != ResultApplied {
		t.Fatalf("create live planning: %+v", comp)
	}
	persistedLive := readHead(liveKey)
	initialExpiryIndex := persistedLive.PlanningLeaseExpiryIndex
	initialExpiryNanos := persistedLive.PlanningLeaseExpiryNanos

	// Append page 0 at t1+6s: lease must renew forward (both index and wall clock) and update secondary index!
	page0, err := requestledger.NewPlanPageData(persistedLive, 0, requestledger.Digest{}, plan[:requestledger.MaxPlanPageBytes])
	if err != nil {
		t.Fatal(err)
	}
	batch0Raw, err := requestledger.AppendPlanPageBatch(nil, []requestledger.PlanPageRecord{page0})
	if err != nil {
		t.Fatal(err)
	}
	const t2 int64 = t1 + 6_000_000_000
	if comp := applyAt(t2, requestledger.Command{
		Operation: requestledger.OperationAppendPages, ExpectedRevision: 1, Revision: 2,
		KeyDigest: persistedLive.KeyDigest, RequestDigest: persistedLive.RequestDigest,
		PlanRoot: persistedLive.PlanRoot, SubjectDigest: persistedLive.PlanBuildID,
		Home: liveHome, Payload: batch0Raw,
	}); comp.ResultCode != ResultApplied {
		t.Fatalf("append page 0: %+v", comp)
	}
	renewed := readHead(liveKey)
	if renewed.PlanningLeaseExpiryIndex <= initialExpiryIndex {
		t.Fatalf("expected index lease renewal > %d, got %d", initialExpiryIndex, renewed.PlanningLeaseExpiryIndex)
	}
	if renewed.PlanningLeaseExpiryNanos <= initialExpiryNanos {
		t.Fatalf("expected wall-clock lease renewal > %d, got %d", initialExpiryNanos, renewed.PlanningLeaseExpiryNanos)
	}

	// Reopen from disk to prove the updated PlanningExpiryIndex secondary row matches the renewed head!
	if _, err := Open(
		f.binding, f.bootstrap, f.system,
		UserCollection{Name: "docs", Target: f.user}, f.log, f.machine.options,
	); err != nil {
		t.Fatalf("reopen after lease renewal failed: %v", err)
	}
}
