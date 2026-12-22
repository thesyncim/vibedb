package gatewayruntime

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
)

// A node that does not answer is reported as that, not as a metadata
// conflict, and it cannot fail a statement whose change is committed.
func TestControlPeerErrorsKeepTheirMeaning(t *testing.T) {
	remote := frontendParticipantRemoteError(t.Context(), os.ErrDeadlineExceeded)
	if errors.Is(remote, gateway.ErrScalingRevision) || !errors.Is(remote, gateway.ErrControlPeerUnreachable) ||
		!errors.Is(remote, os.ErrDeadlineExceeded) {
		t.Errorf("remote error = %v", remote)
	}
	if !controlRoundRetryable(remote) || !frontendDrainPreparedAckSameCutRetryable(t.Context(), remote) {
		t.Error("a timed out peer is not retried")
	}
	if controlRoundRetryable(errors.Join(remote, gateway.ErrScalingIdentity)) {
		t.Error("an identity mismatch is retried")
	}
	if state := gatewayDDLForwardResult(remote).State; state != "57P03" {
		t.Errorf("SQLSTATE = %s", state)
	}
	calls, logged := 0, 0
	refresh := committedRefresh(func(context.Context) error { calls++; return remote },
		func(string, ...any) { logged++ })
	if err := refresh(t.Context()); err != nil || calls != 1 || logged != 1 {
		t.Errorf("a committed statement failed: %v, %d calls, %d log lines", err, calls, logged)
	}
	if committedRefresh(nil, nil) != nil {
		t.Error("a missing refresh became callable")
	}
}

// A deadline that ends the wait for an unknown publication must not read as a
// plain cancellation, which would say that nothing was committed.
func TestTableRegistrationKeepsUnknownOutcome(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	err := registerGatewayTableWithDelay(ctx, func(context.Context) error {
		cancel()
		return gateway.ErrReplicatedCatalogPending
	}, 0)
	if response := gatewayDDLForwardResult(err); response.State != "40003" || response.Status != "unknown" {
		t.Errorf("outcome = %+v", response)
	}
}

// A frozen node ends one attempt, not the statement.
func TestTableRegistrationOutlivesUnansweredAttempt(t *testing.T) {
	calls := 0
	if err := registerGatewayTableWithDelay(t.Context(), func(context.Context) error {
		if calls++; calls == 1 {
			return errors.Join(gateway.ErrReplicatedLeader, context.DeadlineExceeded)
		}
		return nil
	}, 0); err != nil || calls != 2 {
		t.Errorf("after %d attempts: %v", calls, err)
	}
	for _, final := range []error{gateway.ErrReplicatedCatalogPending, gateway.ErrReplicatedUnauthorized, gateway.ErrReplicatedRoute} {
		if unansweredAttempt(t.Context(), errors.Join(final, context.DeadlineExceeded)) {
			t.Errorf("%v would be tried again", final)
		}
	}
	expired, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	if unansweredAttempt(expired, context.DeadlineExceeded) {
		t.Error("the statement's own timeout would be tried again")
	}
}
