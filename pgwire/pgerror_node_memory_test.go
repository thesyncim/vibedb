package pgwire

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/query"
)

func TestNodeMemoryErrorsMapToOutOfMemory(t *testing.T) {
	for _, err := range []error{
		nodemem.ErrQueryShed,
		fmt.Errorf("statement: %w", nodemem.ErrQueryShed),
		&nodemem.QueryShareError{Requested: 1, Used: 2, Limit: 3},
		errors.Join(&nodemem.QueryShareError{Requested: 1}, query.ErrCanceled),
	} {
		if got := asPGError(err).code; got != nodemem.SQLStateOutOfMemory {
			t.Fatalf("%v mapped to %s, want %s", err, got, nodemem.SQLStateOutOfMemory)
		}
	}
	if got := asPGError(query.ErrCanceled).code; got != sqlstateQueryCanceled {
		t.Fatalf("plain cancellation mapped to %s", got)
	}
}
