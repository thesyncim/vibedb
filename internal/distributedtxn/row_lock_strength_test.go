package distributedtxn

import "testing"

// TestRowLockStrengthConflictsWith pins PostgreSQL's "Conflicting Row-Level
// Locks" table.
func TestRowLockStrengthConflictsWith(t *testing.T) {
	strengths := []RowLockStrength{RowLockStrengthKeyShare, RowLockStrengthShare, RowLockStrengthNoKeyUpdate, RowLockStrengthUpdate}
	want := [4][4]bool{
		{false, false, false, true},
		{false, false, true, true},
		{false, true, true, true},
		{true, true, true, true},
	}
	for hi, held := range strengths {
		for ri, requested := range strengths {
			if got := held.ConflictsWith(requested); got != want[hi][ri] {
				t.Errorf("%d.ConflictsWith(%d) = %v, want %v", held, requested, got, want[hi][ri])
			}
		}
	}
}
