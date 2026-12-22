package multiraft

import (
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Three real replicas compare digests while the group works and once more
// when it goes idle, without a message of their own.
func TestThreeRealHostsCompareDigests(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	leader := h.hosts[0]
	h.settleQuiescent()
	status, err := leader.Status(h.group)
	if err != nil {
		t.Fatal(err)
	}
	if got := leader.DigestStatus(h.group); got.Compared != status.Applied || got.Divergence != nil {
		t.Fatalf("idle group at %d: %+v", status.Applied, got)
	}

	work := func(entries int) {
		for range entries {
			if _, err := leader.ProposeClockTick(h.group); err != nil {
				t.Fatal(err)
			}
			h.drainAll()
		}
	}
	compared := leader.DigestStatus(h.group).Compared
	work(200)
	if got := leader.DigestStatus(h.group); got.Compared < compared+100 || got.Divergence != nil {
		t.Fatalf("busy group compared %d then %+v", compared, got)
	}

	// One replica now answers with another digest.
	reports := 0
	h.drop = func(from, _ int, outbound raftmember.OutboundMessage) bool {
		message := outbound.Message
		if from == 2 && message.GetType() == pb.MsgAppResp && len(message.GetContext()) == raftmodel.DigestReportBytes {
			message.Context = slices.Clone(message.Context)
			message.Context[raftmodel.DigestRequestBytes]++
			reports++
		}
		return false
	}
	var observed *raftmodel.ReplicaDivergence
	leader.ObserveDivergence(h.group, func(found *raftmodel.ReplicaDivergence) { observed = found })
	work(200)
	found := leader.DigestStatus(h.group).Divergence
	if found == nil || found != observed || !slices.Equal(found.Divergent, h.voters[2:3]) ||
		found.Checks < 2 || len(found.Digests) != 3 {
		t.Fatalf("after %d altered reports: %+v", reports, found)
	}
	for _, follower := range h.hosts[1:] {
		if got := follower.DigestStatus(h.group); got != (raftmodel.ReplicaDigestStatus{}) {
			t.Fatalf("a follower reports %+v", got)
		}
	}
}
