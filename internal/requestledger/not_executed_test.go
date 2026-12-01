package requestledger

import "testing"

func notExecutedExpiredHead(t *testing.T) HeadRecord {
	t.Helper()
	key := RequestKey{Scope: ScopeAuthenticated, TenantDigest: Digest{1}, Principal: PrincipalID{2}, Request: RequestID{3}}
	head, err := NewPagedHead(key, Digest{4}, Digest{5}, MaxInlinePlanBytes+1, Digest{6})
	if err != nil {
		t.Fatal(err)
	}
	head, err = MaterializeCreate(head, 10)
	if err != nil {
		t.Fatal(err)
	}
	expiry, err := NewPlanningExpiryRequest(head, head.PlanningLeaseExpiryIndex)
	if err != nil {
		t.Fatal(err)
	}
	expired, err := MarkPlanningExpired(head, expiry, head.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	return expired
}

func TestNotExecutedTombstoneIsCollectedAndDistinct(t *testing.T) {
	expired := notExecutedExpiredHead(t)
	ack, err := NewNotExecutedTombstone(expired, expired.Revision+2, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !ack.NotExecuted() || !ValidNotExecutedTombstone(ack) || ack.TerminalRevision != expired.Revision ||
		ack.GCPhase != AckGCComplete || ack.ReclaimedBytes != 1024 {
		t.Fatalf("tombstone=%+v", ack)
	}
	raw, err := AppendAck(nil, ack)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenAck(raw)
	if err != nil || reopened != ack || !ValidNotExecutedTombstone(reopened) {
		t.Fatalf("reopened=%+v err=%v", reopened, err)
	}
	// A terminal's result digest is domain-separated from the witness, so an
	// executed request's tombstone never reads as not executed.
	executed := ack
	executed.ResultDigest = ResultDigest(nil)
	if executed.NotExecuted() || NotExecutedDigest(ack.KeyDigest) == ResultDigest(ack.KeyDigest[:]) {
		t.Fatal("result digest collides with the not-executed witness")
	}
	// Only a cleaned Expired head, retired at revision+2, can be retired.
	uncleaned := expired
	uncleaned.AppendedPageCount = 1
	for name, head := range map[string]HeadRecord{
		"planning":  func() HeadRecord { head := expired; head.Phase = PhasePlanning; return head }(),
		"sealed":    func() HeadRecord { head := expired; head.Phase = PhaseSealed; return head }(),
		"uncleaned": uncleaned,
	} {
		if _, err := NewNotExecutedTombstone(head, head.Revision+2, 1024); err == nil {
			t.Fatalf("%s head retired", name)
		}
	}
	if _, err := NewNotExecutedTombstone(expired, expired.Revision+1, 1024); err == nil {
		t.Fatal("retire at revision+1 accepted")
	}
	if _, err := NewNotExecutedTombstone(expired, expired.Revision+2, 0); err == nil {
		t.Fatal("retire reclaiming nothing accepted")
	}
	if !PhaseExpired.CanTransitionTo(PhaseAcked) || PhaseSealed.CanTransitionTo(PhaseAcked) ||
		PhasePlanning.CanTransitionTo(PhaseAcked) {
		t.Fatal("phase grammar edge")
	}
}

func TestRetireExpiredCommandCarriesNoPayload(t *testing.T) {
	expired := notExecutedExpiredHead(t)
	home, err := Home(expired.Key)
	if err != nil {
		t.Fatal(err)
	}
	command := Command{
		Operation: OperationRetireExpiredPlanning, ExpectedRevision: expired.Revision,
		Revision: expired.Revision + 2, KeyDigest: expired.KeyDigest, RequestDigest: expired.RequestDigest,
		PlanRoot: expired.PlanRoot, SubjectDigest: expired.PlanBuildID, ExpectedRangeIdentity: Digest{9}, Home: home,
	}
	raw, err := AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	if view, err := OpenCommandInto(raw, nil); err != nil || view.Operation != OperationRetireExpiredPlanning {
		t.Fatalf("view=%+v err=%v", view, err)
	}
	command.Payload = []byte{1}
	raw, err = AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCommandInto(raw, nil); err == nil {
		t.Fatal("retire with a payload accepted")
	}
}
