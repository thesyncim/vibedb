//go:build linux

package multiraft

import (
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestThreeRealHostsQuiescedLeaseReadPrecedesSuccessorCommit runs read
// authority with the qualified boot-time clock and real promise and lease
// timing. A quiesced leader holding a live lease is partitioned; its followers
// are woken as a node lapse would wake them and elect a new leader once their
// promises allow it. The old leader keeps attempting lease reads throughout.
// Its last successful lease read must end strictly before the iteration in
// which the new leader's first commit could have happened.
func TestThreeRealHostsQuiescedLeaseReadPrecedesSuccessorCommit(t *testing.T) {
	const tick = 10 * time.Millisecond
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	source, err := raftauthority.NewQualifiedElapsedClock()
	if err != nil {
		t.Skipf("qualified clock unavailable: %v", err)
	}
	voters := slices.Clone(h.voters)
	slices.Sort(voters)
	policy := raftauthority.ReadAuthorityPolicy{
		Enabled: true, PolicyVersion: 1, MaxGrant: 30 * tick,
		ClockRatePPM: 100_000, RoundingMargin: time.Millisecond,
		Voters: voters, Capabilities: make([]raftauthority.VoterCapability, len(voters)),
	}
	for index, voter := range voters {
		policy.Capabilities[index] = raftauthority.VoterCapability{
			MemberID: voter, PolicyVersion: policy.PolicyVersion, Enabled: true,
		}
	}
	runtimes := make([]*raftmember.Runtime, len(h.hosts))
	incarnations := make(map[uint64]uint64, len(h.hosts))
	for index, host := range h.hosts {
		group, err := host.lookup(h.group)
		if err != nil {
			t.Fatal(err)
		}
		runtime, ok := group.runtime.(*raftmember.Runtime)
		if !ok {
			t.Fatalf("host %d runtime %T", index, group.runtime)
		}
		runtimes[index] = runtime
		incarnations[runtime.Identity().MemberID] = runtime.Identity().NodeIncarnation
	}
	clocks := make([]*raftauthority.CheckedClock, len(h.hosts))
	for index, runtime := range runtimes {
		clocks[index] = raftauthority.NewCheckedClock(source)
		if err := runtime.ConfigureReadAuthority(raftmember.ReadAuthorityOptions{
			Policy: policy, Clock: clocks[index],
			LeaderIncarnation: func(member uint64) (uint64, bool, error) {
				incarnation, ok := incarnations[member]
				return incarnation, ok, nil
			},
		}); err != nil {
			t.Fatalf("host %d ConfigureReadAuthority: %v", index, err)
		}
	}
	quarantine, err := policy.QuarantineDuration()
	if err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	realTick := func() {
		<-ticker.C
		h.tickAll()
	}
	for start := time.Now(); time.Since(start) <= quarantine+tick; {
		realTick()
	}

	// Take a lease, then let the group quiesce while it is live.
	var token raftauthority.AuthorityToken
	for attempt := 0; ; attempt++ {
		if err := h.hosts[0].EnsureReadAuthorityRound(h.group); err != nil {
			t.Fatal(err)
		}
		h.drainAll()
		if token, err = h.hosts[0].ReadAuthorityToken(h.group); err == nil {
			break
		}
		if attempt > 100 {
			t.Fatalf("leader never obtained a lease: %v", err)
		}
		realTick()
	}
	h.settleQuiescent()
	if _, err := h.hosts[0].ReadAuthorityToken(h.group); err != nil {
		t.Fatalf("quiesced leader lost its live lease before the partition: %v (token %+v)", err, token)
	}
	status, err := h.hosts[0].Status(h.group)
	if err != nil {
		t.Fatal(err)
	}

	// Partition the leader; the followers are woken as a lapse wakes them.
	h.drop = func(from, to int, _ raftmember.OutboundMessage) bool { return from == 0 || to == 0 }
	ledByLeader := func(_ raftmember.GroupKey, leader uint64, _ *pb.ConfState) bool {
		return leader == status.LeaderID
	}
	for _, follower := range []int{1, 2} {
		if woken := h.hosts[follower].WakeQuiescentGroups(ledByLeader); woken != 1 {
			t.Fatalf("follower %d woke %d groups", follower, woken)
		}
	}
	h.drainAll()

	var lastRead, firstCommit time.Time
	reads := 0
	deadline := 20 * raftmodel.ElectionTick
	for iteration := 0; iteration < deadline*10 && firstCommit.IsZero(); iteration++ {
		iterationStart := time.Now()
		if _, err := h.hosts[0].ReadAuthorityToken(h.group); err == nil {
			lastRead = time.Now()
			reads++
		}
		realTick()
		for _, follower := range []int{1, 2} {
			st, err := h.hosts[follower].Status(h.group)
			if err == nil && st.RaftState == raft.StateLeader && st.Term > status.Term && st.Commit > status.Commit {
				firstCommit = iterationStart
			}
		}
	}
	if firstCommit.IsZero() {
		t.Fatal("followers never elected a leader that committed in its term")
	}
	if reads == 0 || lastRead.IsZero() {
		t.Fatal("the old leader served no lease read after the partition")
	}
	if !lastRead.Before(firstCommit) {
		t.Fatalf("old leader's last lease read %v is not strictly before the new leader's first commit %v",
			lastRead, firstCommit)
	}
	t.Logf("lease reads after partition=%d, margin=%v", reads, firstCommit.Sub(lastRead))
}
