package pgwire

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/resourceguard"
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

// resourceRefusal stands in for the gateway's typed replicated refusal, which
// unwraps to the watermark sentinel the shard tripped.
type resourceRefusal struct{ cause error }

func (r *resourceRefusal) Error() string { return "replicated shard refused: " + r.cause.Error() }
func (r *resourceRefusal) Unwrap() error { return r.cause }

func TestResourceWatermarksMapToRetryableResourceStates(t *testing.T) {
	for _, test := range []struct {
		err  error
		want string
	}{
		{resourceguard.ErrMemoryWatermarkExceeded, sqlstateOutOfMemory},
		{&resourceRefusal{resourceguard.ErrMemoryWatermarkExceeded}, sqlstateOutOfMemory},
		{fmt.Errorf("admit: %w", resourceguard.ErrMemoryWatermarkExceeded), sqlstateOutOfMemory},
		{resourceguard.ErrDiskWatermarkExceeded, sqlstateDiskFull},
		{&resourceRefusal{resourceguard.ErrDiskWatermarkExceeded}, sqlstateDiskFull},
	} {
		got := asPGError(test.err)
		if got.code != test.want {
			t.Fatalf("%v mapped to %s, want %s", test.err, got.code, test.want)
		}
		if !errors.Is(got, test.err) {
			t.Fatalf("%v: mapped error lost its cause", test.err)
		}
	}
	if sqlstateOutOfMemory != nodemem.SQLStateOutOfMemory {
		t.Fatalf("pgwire out_of_memory %s != nodemem %s", sqlstateOutOfMemory, nodemem.SQLStateOutOfMemory)
	}
}
