//go:build !race && !norepl

package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestReplicaTimedCheckAllocationFree(t *testing.T) {
	v, key, row := employeeValidator(t)
	v.meta = determinismMeta(schemaFieldMeta{Path: "/name"}, "'2002-01-01T00:00:00Z'::timestamptz > now()")
	times := timesAt("2001-06-01T00:00:00Z")
	validate := func() {
		if got := v.ValidatePutAt(key, row, times); got != replicatedstate.MutationValidationAccept {
			t.Fatal(got)
		}
	}
	validate()
	if n := testing.AllocsPerRun(200, validate); n != 0 {
		t.Fatalf("a timed CHECK allocates %v times per row", n)
	}
}
