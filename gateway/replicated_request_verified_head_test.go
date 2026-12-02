package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// A head the gateway derived stands in for a read only when the applied
// CAS's state digest commits to exactly its bytes: any other revision, phase,
// field or result refuses it, and the caller reads the head instead.
func TestDurableRequestVerifiedHeadRequiresTheReplyDigest(t *testing.T) {
	_, head, _ := lifecycleRunnerFixture(t)
	raw, err := requestledger.AppendHead(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	result := DurableRequestLifecycleCASResult{
		Applied: 42,
		Ledger: replicatedstate.RequestLedgerCompletionResult{
			ResultCode: replicatedstate.ResultApplied, Revision: head.Revision, Phase: head.Phase,
			StateDigest: replicatedstate.RequestLedgerStateDigest(raw),
		},
	}
	row, ok := durableRequestVerifiedHead(result, head)
	if !ok || !row.Found || row.Applied != 42 || row.Kind != replicatedstate.RequestLedgerReadHead ||
		string(row.Raw) != string(raw) {
		t.Fatalf("verified head = %+v, %t", row, ok)
	}
	for name, mutate := range map[string]func(*DurableRequestLifecycleCASResult, *requestledger.HeadRecord){
		"field":    func(_ *DurableRequestLifecycleCASResult, h *requestledger.HeadRecord) { h.NextStepOrdinal++ },
		"revision": func(r *DurableRequestLifecycleCASResult, _ *requestledger.HeadRecord) { r.Ledger.Revision++ },
		"digest":   func(r *DurableRequestLifecycleCASResult, _ *requestledger.HeadRecord) { r.Ledger.StateDigest[0] ^= 1 },
		"refused": func(r *DurableRequestLifecycleCASResult, _ *requestledger.HeadRecord) {
			r.Ledger.ResultCode = replicatedstate.ResultRequestLedgerConflict
		},
		"unapplied": func(r *DurableRequestLifecycleCASResult, _ *requestledger.HeadRecord) { r.Applied = 0 },
	} {
		changedResult, changedHead := result, head
		mutate(&changedResult, &changedHead)
		if _, ok := durableRequestVerifiedHead(changedResult, changedHead); ok {
			t.Fatalf("%s: unproven head accepted", name)
		}
	}
}
