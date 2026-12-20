package raftservice

import "testing"

// A parked cut returns its read admission slot once; Close then releases
// only the rest, so the owner's pending count never goes negative.
func TestLinearizableDataReadCutParkReturnsAdmission(t *testing.T) {
	owner := &Owner{}
	owner.pendingReadItems.Add(1) // the slot admission reserved for this cut
	cut := LinearizableDataReadCut{owner: owner}
	cut.Park()
	cut.Park()
	if got := owner.pendingReadItems.Load(); got != 0 {
		t.Fatalf("pending reads after park = %d, want 0", got)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if got := owner.pendingReadItems.Load(); got != 0 {
		t.Fatalf("pending reads after close = %d, want 0", got)
	}
}
