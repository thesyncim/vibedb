package raftservice

import (
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// quiescentRefusalHost models a replica holding its group quiesced: the first
// WakeIfQuiescent ends the quiescence entry, later ones find it awake.
type quiescentRefusalHost struct {
	*authorityTestHost
	mu       sync.Mutex
	quiesced bool
	wakes    int
}

func (host *quiescentRefusalHost) WakeIfQuiescent(raftmember.GroupKey) (bool, error) {
	host.mu.Lock()
	defer host.mu.Unlock()
	if !host.quiesced {
		return false, nil
	}
	host.quiesced = false
	host.wakes++
	return true, nil
}

func (host *quiescentRefusalHost) state() (bool, int) {
	host.mu.Lock()
	defer host.mu.Unlock()
	return host.quiesced, host.wakes
}

// TestOwnerFollowerRefusalWakesQuiescedGroupOncePerEntry covers a live leader
// node whose lane for one group is stuck: its pings keep the followers'
// groups asleep, so a follower that refuses a client read for that group must
// wake it (the woken follower then probes and, unanswered, campaigns). The
// wake happens once per quiescence entry, and a leader refusing a stale fence
// does not wake.
func TestOwnerFollowerRefusalWakesQuiescedGroupOncePerEntry(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	defer fixture.close()
	host := &quiescentRefusalHost{authorityTestHost: fixture.host, quiesced: true}
	fixture.owner.host = host
	fixture.host.mu.Lock()
	fixture.host.status.LeaderID = 3
	fixture.host.mu.Unlock()
	refuse := func() {
		t.Helper()
		var notLeader *NotLeaderError
		if _, err := fixture.owner.ReadLinearizableBarrier(t.Context(), LinearizableBarrierRequest{
			Fence: fixture.fence, Capability: serviceauthz.CapabilityDataRead,
		}); !errors.As(err, &notLeader) {
			t.Fatalf("follower barrier err=%v, want NotLeaderError", err)
		}
	}

	refuse()
	if quiesced, wakes := host.state(); quiesced || wakes != 1 {
		t.Fatalf("after the first refusal quiesced=%v wakes=%d, want awake after one wake", quiesced, wakes)
	}
	refuse()
	refuse()
	if _, wakes := host.state(); wakes != 1 {
		t.Fatalf("refusals on an awake group woke it %d times, want 1", wakes)
	}

	// A new quiescence entry allows exactly one more wake.
	host.mu.Lock()
	host.quiesced = true
	host.mu.Unlock()
	refuse()
	refuse()
	if quiesced, wakes := host.state(); quiesced || wakes != 2 {
		t.Fatalf("second entry quiesced=%v wakes=%d, want 2 wakes", quiesced, wakes)
	}

	// A leader refusing a stale fence is not a follower holding the group
	// asleep for someone else; it does not wake.
	host.mu.Lock()
	host.quiesced = true
	host.mu.Unlock()
	fixture.host.mu.Lock()
	fixture.host.status.LeaderID = fixture.host.status.MemberID
	fixture.host.status.Term++
	fixture.host.mu.Unlock()
	refuse()
	if quiesced, wakes := host.state(); !quiesced || wakes != 2 {
		t.Fatalf("leader stale-fence refusal quiesced=%v wakes=%d, want no wake", quiesced, wakes)
	}
}
