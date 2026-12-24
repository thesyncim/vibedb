//go:build !race && !norepl

package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestReplicatedSQLValidatorDetailedRefusalZeroAllocs(t *testing.T) {
	v, key, goodDoc, badCheck := testRefusalValidator(t)
	var refusal replicatedstate.MutationRefusal
	runAccept := func() {
		refusal.Reset()
		if got := v.ValidatePutDetailed(key, goodDoc, nil, &refusal); got != replicatedstate.MutationValidationAccept {
			t.Fatalf("got %d", got)
		}
	}
	runAccept()
	if allocs := testing.AllocsPerRun(50, runAccept); allocs != 0 {
		t.Fatalf("ValidatePutDetailed(accept) allocs = %v, want 0", allocs)
	}
	runCheck := func() {
		refusal.Reset()
		if got := v.ValidatePutDetailed(key, badCheck, nil, &refusal); got != replicatedstate.MutationValidationType {
			t.Fatalf("got %d", got)
		}
	}
	runCheck()
	if allocs := testing.AllocsPerRun(50, runCheck); allocs != 0 {
		t.Fatalf("ValidatePutDetailed(check refusal) allocs = %v, want 0", allocs)
	}
}
