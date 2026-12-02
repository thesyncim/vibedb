package raftmember

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftauthority"
)

// TestRuntimeReadAuthorityRoundAfterExpiryStartsWithoutPromiseWait pins the
// quiesced-leader lease rule at the Runtime: a quiesced leader keeps its round
// and serves from it while it is valid; once it expires, the next read's
// round starts at once and serves as soon as it reaches quorum. The leader's
// own promise from the expired round does not delay it.
func TestRuntimeReadAuthorityRoundAfterExpiryStartsWithoutPromiseWait(t *testing.T) {
	fixture := newReadAuthorityLeaderFixture(t, 171)
	runtime := fixture.fixture.runtime
	first := startReadAuthorityRoundWithQuorum(t, fixture)

	fixture.clock.now = first.ExpiresAt - 1
	if err := runtime.ValidateReadAuthorityToken(first); err != nil {
		t.Fatalf("token inside its lease: %v", err)
	}

	fixture.clock.now = first.ExpiresAt
	if _, err := runtime.ReadAuthorityToken(); !errors.Is(err, raftauthority.ErrRoundExpired) &&
		!errors.Is(err, raftauthority.ErrNotQuorum) {
		t.Fatalf("ReadAuthorityToken after expiry = %v, want expired", err)
	}
	second := startReadAuthorityRoundWithQuorum(t, fixture)
	if second.ExpiresAt <= first.ExpiresAt {
		t.Fatalf("new token expires at %d, want after %d", second.ExpiresAt, first.ExpiresAt)
	}
	if err := runtime.ValidateReadAuthorityToken(second); err != nil {
		t.Fatalf("new token: %v", err)
	}
}
