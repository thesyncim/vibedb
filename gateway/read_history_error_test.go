package gateway

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
)

// TestReadHistoryUnavailableIsNotARetryableReadCut pins that an AS OF read
// below retained history reaches callers as its own non-retryable failure,
// PostgreSQL's snapshot_too_old, never as the retryable not-closed class.
func TestReadHistoryUnavailableIsNotARetryableReadCut(t *testing.T) {
	lost := shardError(shardservice.NewErrorResponse(shardservice.ErrorReadHistoryUnavailable,
		"replicatedstate: as-of history unavailable: 5000,1 is below the window floor 6000,0"))
	if !errors.Is(lost, ErrReadHistoryUnavailable) || errors.Is(lost, ErrReadCutNotClosed) || lost.SQLState() != "72000" {
		t.Fatalf("lost history = %v (sqlstate %q), want ErrReadHistoryUnavailable / 72000 only", lost, lost.SQLState())
	}
	open := shardError(shardservice.NewErrorResponse(shardservice.ErrorReadCutNotClosed, "not closed"))
	if !errors.Is(open, ErrReadCutNotClosed) || errors.Is(open, ErrReadHistoryUnavailable) || open.SQLState() == "72000" {
		t.Fatalf("not closed = %v (sqlstate %q)", open, open.SQLState())
	}
}
