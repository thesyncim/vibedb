package raftmember

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftauthority"
)

// TestRuntimeDropReadAuthorityHolderRefusesLeaseReadsUntilNewRound pins the
// quiesced-leader lease rule: entering quiescence drops the holder round, so
// a token from before quiescence no longer validates and no lease read is
// served until a fresh round reaches quorum. The leader's own promise is an
// election fence and survives the drop, so the fresh round can start only
// once that promise expires.
func TestRuntimeDropReadAuthorityHolderRefusesLeaseReadsUntilNewRound(t *testing.T) {
	fixture := newReadAuthorityLeaderFixture(t, 171)
	runtime := fixture.fixture.runtime
	before := startReadAuthorityRoundWithQuorum(t, fixture)
	if err := runtime.ValidateReadAuthorityToken(before); err != nil {
		t.Fatalf("token before quiescence: %v", err)
	}

	runtime.DropReadAuthorityHolder()

	if _, err := runtime.ReadAuthorityToken(); !errors.Is(err, raftauthority.ErrNotQuorum) {
		t.Fatalf("ReadAuthorityToken while quiesced = %v, want ErrNotQuorum", err)
	}
	if err := runtime.ValidateReadAuthorityToken(before); err == nil {
		t.Fatal("pre-quiescence token still validates after the holder round was dropped")
	}
	if err := runtime.ValidateReadAuthorityTokenReadOnly(before); err == nil {
		t.Fatal("pre-quiescence token still validates on the read-only path")
	}
	promiseUntil, held, err := runtime.authority.promise.PromiseUntil()
	if err != nil || !held {
		t.Fatalf("self promise after drop held=%t err=%v, want still held", held, err)
	}
	// The leader's own promise from the dropped round still fences a new
	// round, so re-establishment waits for it to expire; until then reads
	// take the ReadIndex path.
	if err := runtime.StartReadAuthorityRound(); err == nil {
		t.Fatal("a new round started while the dropped round's own promise was held")
	}
	if _, ok := runtime.DrainAuthorityOutbound(); ok {
		t.Fatal("a refused round queued an authority request")
	}
	fixture.clock.now = promiseUntil

	after := startReadAuthorityRoundWithQuorum(t, fixture)
	if err := runtime.ValidateReadAuthorityToken(after); err != nil {
		t.Fatalf("token after a fresh round: %v", err)
	}
}
