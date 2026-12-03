package multiraft

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftauthority"
)

// leaseLeaderRuntime is a caught-up leader whose read authority is either a
// valid round or an expired one.
type leaseLeaderRuntime struct {
	*ensurePendingRuntime
	expired bool
}

func (runtime *leaseLeaderRuntime) ReadAuthorityToken() (raftauthority.AuthorityToken, error) {
	if runtime.expired {
		return raftauthority.AuthorityToken{}, raftauthority.ErrRoundExpired
	}
	return raftauthority.AuthorityToken{Term: 2, Holder: 1}, nil
}

// TestHostQuiescedLeaderServesLeaseUntilExpiryThenRenewsOnWake pins the
// quiesced-leader lease rule at the Host: quiescing leaves the round alone. A
// lease read inside the round succeeds without waking the group or sending a
// message. After expiry the read's renewal wakes the group, and lease reads
// resume as soon as the new round reaches quorum.
func TestHostQuiescedLeaderServesLeaseUntilExpiryThenRenewsOnWake(t *testing.T) {
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = 5
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	member := &leaseLeaderRuntime{ensurePendingRuntime: &ensurePendingRuntime{
		ensureOnlyRuntime: &ensureOnlyRuntime{fakeRuntime: newCaughtUpFakeLeader(1, 7)},
	}}
	if err := host.addRuntime(member); err != nil {
		t.Fatal(err)
	}
	key := member.identity.Group
	drainHostRunOne(t, host)
	for range 6 {
		if _, _, err := host.RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
	}
	if q, _ := host.IsIdleQuiescent(key); !q {
		t.Fatal("leader did not quiesce")
	}

	// Inside the round: served, nothing woken, nothing sent.
	for range 3 {
		if _, err := host.ReadAuthorityToken(key); err != nil {
			t.Fatalf("lease read inside the round: %v", err)
		}
		if err := host.EnsureReadAuthorityRound(key); err != nil {
			t.Fatal(err)
		}
	}
	if q, _ := host.IsIdleQuiescent(key); !q || host.runnableLen() != 0 {
		t.Fatalf("lease reads woke the quiesced leader: quiescent=%v runnable=%d", q, host.runnableLen())
	}
	if _, ok := host.PopOutbound(); ok {
		t.Fatal("lease reads inside the round sent a message")
	}

	// Expired: the read is refused, and its renewal wakes the group.
	member.expired = true
	member.emitPending = true
	if _, err := host.ReadAuthorityToken(key); !errors.Is(err, raftauthority.ErrRoundExpired) {
		t.Fatalf("lease read after expiry = %v, want ErrRoundExpired", err)
	}
	if err := host.EnsureReadAuthorityRound(key); err != nil {
		t.Fatal(err)
	}
	if q, _ := host.IsIdleQuiescent(key); q || host.runnableLen() != 1 {
		t.Fatalf("renewal after expiry left the leader asleep: quiescent=%v runnable=%d", q, host.runnableLen())
	}
	// The new round reaches quorum: lease reads resume at once.
	member.expired = false
	member.pending = false
	if _, err := host.ReadAuthorityToken(key); err != nil {
		t.Fatalf("lease read after the new round: %v", err)
	}
}
