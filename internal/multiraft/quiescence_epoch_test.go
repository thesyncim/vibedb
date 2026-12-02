package multiraft

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// TestThreeRealHostsStaleEchoCannotCompleteNewOffer replays a follower's
// echo from an earlier agreement round. The group quiesces once; follower 2
// is then woken with a ReadIndex that stays pending, so it can no longer
// agree. The leader, woken by the follower's probe, later offers the same
// (term, commit, leader, incarnation) tuple again. The replayed round-1 echo
// must not stand in for follower 2's acknowledgement of that new offer: the
// leader must stay awake while follower 2 cannot agree.
func TestThreeRealHostsStaleEchoCannotCompleteNewOffer(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	var (
		staleEcho   *pb.Message
		staleMarker raftmember.QuiescenceMarker
	)
	h.drop = func(from, to int, outbound raftmember.OutboundMessage) bool {
		if from == 2 && to == 0 && outbound.Quiescence != nil && staleEcho == nil {
			staleEcho = proto.Clone(outbound.Message).(*pb.Message)
			staleMarker = *outbound.Quiescence
		}
		return false
	}
	h.settleQuiescent()
	if staleEcho == nil {
		t.Fatal("follower 2 never echoed a marker")
	}
	term := h.agreedMarker(0).Term

	// Follower 2 is forced awake with a read index that stays pending, which
	// blocks it from agreeing again.
	h.drop = nil
	follower, err := h.hosts[2].lookup(h.group)
	if err != nil {
		t.Fatal(err)
	}
	h.hosts[2].recordActivity(follower)
	follower.idleReadIndexPending = 1
	follower.idleReadIndexTerm = term
	follower.idleReadIndexLeader = h.voters[0]
	h.drainAll()
	if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
		t.Fatal("leader stayed quiesced after follower 2's probe")
	}

	leader, err := h.hosts[0].lookup(h.group)
	if err != nil {
		t.Fatal(err)
	}
	replays := 0
	for tick := range 4 * DefaultIdleQuiescenceTicks {
		h.tickAll()
		// The stale echo is delivered once the leader offers again, after
		// follower 2's plain responses to this round's heartbeats.
		if leader.agreement.offer.Present() {
			echo := proto.Clone(staleEcho).(*pb.Message)
			marker := staleMarker
			if err := h.hosts[0].AdoptMarkedMessage(h.group, echo, &marker); err != nil {
				t.Fatal(err)
			}
			replays++
			h.drainAll()
		}
		if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
			t.Fatalf("tick %d: leader quiesced on a replayed echo while follower 2 holds a pending read", tick)
		}
	}
	if replays == 0 {
		t.Fatal("the leader never offered again, so the replay was never exercised")
	}
	if q, _ := h.hosts[2].IsIdleQuiescent(h.group); q {
		t.Fatal("follower 2 quiesced with a pending read")
	}
	if st, _ := h.hosts[0].Status(h.group); st.Term != term || st.LeaderID != h.voters[0] {
		t.Fatalf("leader after the replay = %+v, want term %d", st, term)
	}
}

// TestHostOfferEpochNeverRepeatsForReaddedGroup removes a quiesced group and
// adds it back in the same process. The re-added instance's first offer must
// not reuse an epoch an echo for the removed instance could still carry.
func TestHostOfferEpochNeverRepeatsForReaddedGroup(t *testing.T) {
	limits := testHostLimits()
	limits.IdleQuiescenceTicks = 5
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	quiesce := func() raftmember.QuiescenceMarker {
		t.Helper()
		member := newCaughtUpFakeLeader(1, 7)
		if err := host.addRuntime(member); err != nil {
			t.Fatal(err)
		}
		drainHostRunOne(t, host)
		for range 5 {
			if _, _, err := host.RequestTickActive(); err != nil {
				t.Fatal(err)
			}
			drainHostRunOne(t, host)
		}
		group, err := host.lookup(member.identity.Group)
		if err != nil {
			t.Fatal(err)
		}
		if !group.idleQuiescent {
			t.Fatal("single-voter group did not quiesce")
		}
		agreed := group.agreement.agreed
		if err := host.Remove(member.identity.Group); err != nil {
			t.Fatal(err)
		}
		return agreed
	}
	first, second := quiesce(), quiesce()
	if !first.Valid() || !second.Valid() || first.Epoch == second.Epoch {
		t.Fatalf("re-added group reused offer epoch: first %+v second %+v", first, second)
	}
}
