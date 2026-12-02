package multiraft

import "testing"

type holderDropRuntime struct {
	*fakeRuntime
	drops int
}

func (runtime *holderDropRuntime) DropReadAuthorityHolder() { runtime.drops++ }

// TestHostLeaderQuiescenceDropsReadAuthorityHolder pins the lease wiring: a
// leader drops its read-authority holder round exactly once on entering
// quiescence, and not while it stays awake.
func TestHostLeaderQuiescenceDropsReadAuthorityHolder(t *testing.T) {
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = 5
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	member := &holderDropRuntime{fakeRuntime: newCaughtUpFakeLeader(1, 7)}
	if err := host.addRuntime(member); err != nil {
		t.Fatal(err)
	}
	key := member.identity.Group
	drainHostRunOne(t, host)
	for tick := 1; tick <= 5; tick++ {
		if _, _, err := host.RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
		q, err := host.IsIdleQuiescent(key)
		if err != nil {
			t.Fatal(err)
		}
		want := 0
		if q {
			want = 1
		}
		if member.drops != want {
			t.Fatalf("tick %d quiescent=%v: holder dropped %d times, want %d", tick, q, member.drops, want)
		}
	}
	if q, _ := host.IsIdleQuiescent(key); !q || member.drops != 1 {
		t.Fatalf("after threshold quiescent=%v drops=%d, want quiesced with one drop", q, member.drops)
	}
	for range 10 {
		if _, _, err := host.RequestTickActive(); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
	}
	if member.drops != 1 {
		t.Fatalf("quiesced leader dropped its holder %d times, want 1", member.drops)
	}
}
