package multiraft

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

// rowCommand stores one row, whose value differs for every command.
func rowCommand(t *testing.T, identity sqldriver.ReplicatedShardStoreIdentity, client byte, epoch, sequence uint64) []byte {
	t.Helper()
	command := sessionOpenCommand(identity, client)
	command.Kind, command.NextDeadlineUnixNano = 0, 0
	command.ClientEpoch, command.ClientSequence = epoch, sequence
	command.Fingerprint = sha256.Sum256(binary.BigEndian.AppendUint64(nil, sequence))
	command.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: orderedKey(t, `"row"`), Value: fmt.Appendf(nil, `{"id":"row","n":%d}`, sequence<<8|uint64(client)),
	}}}}
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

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

	// Rows arrive in bursts from several sessions, so replicas apply batches.
	const sessions = 7
	epochs := [sessions]uint64{}
	for client := range epochs {
		if err := leader.EnqueueProposal(h.group, commitClockSessionOpen(h.cmdIdentity, byte(client))); err != nil {
			t.Fatal(err)
		}
		h.drainAll()
		if status, err = leader.Status(h.group); err != nil {
			t.Fatal(err)
		}
		epochs[client] = status.Applied
	}
	sequence, chain := uint64(1), [32]byte{}
	work := func(bursts int) {
		for range bursts {
			sequence++
			for client, epoch := range epochs {
				if err := leader.EnqueueProposal(h.group, rowCommand(t, h.cmdIdentity, byte(client), epoch, sequence)); err != nil {
					t.Fatal(err)
				}
			}
			h.drainAll()
			publication, err := leader.Publication(h.group)
			if err != nil || publication.DataChainDigest == chain {
				t.Fatalf("a burst left the data chain at %x, %v", chain, err)
			}
			chain = publication.DataChainDigest
		}
	}
	compared := leader.DigestStatus(h.group).Compared
	work(16)
	if got := leader.DigestStatus(h.group); got.Compared < compared+64 || got.Divergence != nil {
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
	work(20)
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
