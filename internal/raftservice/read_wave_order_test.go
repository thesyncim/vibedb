package raftservice

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// readWaveOrderHost blocks its first turn so the test can queue a whole ingress
// prefix, then stays idle so the owner reads that prefix from its select.
type readWaveOrderHost struct {
	ownerHost
	firstRunEntered chan struct{}
	releaseFirstRun chan struct{}
	runs            int
	status          raftmember.RuntimeStatus
	proposals       [][]byte
	campaigns       []raftmember.GroupKey
}

func (host *readWaveOrderHost) RunOne() (multiraft.Progress, bool, error) {
	host.runs++
	if host.runs == 1 {
		close(host.firstRunEntered)
		<-host.releaseFirstRun
	}
	return multiraft.Progress{}, false, nil
}

func (host *readWaveOrderHost) EnqueueTrackedProposal(
	_ raftmember.GroupKey, data []byte, _ multiraft.ProposalToken,
) error {
	host.proposals = append(host.proposals, bytes.Clone(data))
	return nil
}

func (host *readWaveOrderHost) RequestCampaign(group raftmember.GroupKey) error {
	host.campaigns = append(host.campaigns, group)
	return nil
}

func (host *readWaveOrderHost) ReadIndex(raftmember.GroupKey, []byte) error { return nil }

func (host *readWaveOrderHost) Status(raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	return host.status, nil
}

func (host *readWaveOrderHost) PopOutbound() (raftmember.OutboundMessage, bool) {
	return raftmember.OutboundMessage{}, false
}

func (host *readWaveOrderHost) Close() error { return nil }

// A linearizable read ahead of two queued non-read requests opens a read wave
// whose flush is triggered by the first of them. The flush must leave the
// second in ingress: admitting it there submits it ahead of the held request,
// or, for two controls, overwrites it in the single ordering-barrier slot so
// it is never answered.
func TestOwnerReadWaveFlushKeepsIngressOrderBehindHeldRequest(t *testing.T) {
	group := peerServerTestGroup()
	identity := raftmember.RuntimeIdentity{Group: group, AllocationGeneration: 1,
		MemberID: 1, StoreID: [16]byte{1}, NodeIncarnation: 1,
		RelationManifestDigest: [32]byte{1}}
	command := CommandFence{ReplicaSetVersion: 1, ActivePolicyGeneration: 1,
		ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: 1,
		RelationManifestDigest: [32]byte{1}, RoutingVersion: 1, RouteGeneration: 1}
	fence := ServingFence{Group: group, AllocationGeneration: 1, Command: command,
		MemberID: 1, StoreID: [16]byte{1}, NodeIncarnation: 1, Term: 2}

	run := func(
		t *testing.T, queue func(owner *Owner) []*ownerReplySlot, settle func(ownerReply),
	) *readWaveOrderHost {
		t.Helper()
		registry, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups: 1, MaxOutstandingIdentities: 2,
			MaxOutstandingAttempts: 2, MaxWaiters: 2,
			MaxAttemptsPerIdentity:     1,
			MaxRetainedCompletionBytes: 2 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer registry.Close()
		host := &readWaveOrderHost{
			firstRunEntered: make(chan struct{}), releaseFirstRun: make(chan struct{}),
			status: raftmember.RuntimeStatus{MemberID: 1, LeaderID: 1, Term: 2, Commit: 7, Applied: 7},
		}
		owner := &Owner{
			registry: registry, host: host, groups: []raftmember.GroupKey{group},
			members: map[raftmember.GroupKey]ownerMember{group: {
				identity: identity, command: command, generation: &ownerGeneration{},
				read: &ownerTestReadSource{},
			}},
			limits: Limits{MaxIngressItems: 4, MaxIngressBytes: 1 << 20,
				MaxPendingReadItems: 4, MaxPendingReadBytes: 1 << 20},
			ingress: make(chan ownerRequest, 4), ready: make(chan struct{}), done: make(chan struct{}),
			pendingReads: make(map[[16]byte]*readDelivery),
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		runDone := make(chan error, 1)
		go func() { runDone <- owner.Run(ctx) }()
		<-owner.ready
		<-host.firstRunEntered

		if err := owner.publish(ownerRequest{
			kind: requestReadLinear, group: group, reply: newOwnerReplySlot(),
			read: readRequest{fence: fence, minimumApplied: 1,
				delivery: &readDelivery{reply: newOwnerReplySlot()}},
		}); err != nil {
			t.Fatal(err)
		}
		replies := queue(owner)
		close(host.releaseFirstRun)
		for index, reply := range replies {
			select {
			case <-reply.done:
				if reply.reply.err != nil {
					t.Fatalf("request %d: %v", index, reply.reply.err)
				}
				settle(reply.reply)
			case <-ctx.Done():
				t.Fatalf("request %d was never answered", index)
			}
		}
		cancel()
		if err := <-runDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("owner shutdown=%v", err)
		}
		return host
	}

	t.Run("proposals", func(t *testing.T) {
		data := [2][]byte{proposalPrefixCommand(t, group, 1), proposalPrefixCommand(t, group, 2)}
		host := run(t, func(owner *Owner) []*ownerReplySlot {
			replies := []*ownerReplySlot{newOwnerReplySlot(), newOwnerReplySlot()}
			for index, reply := range replies {
				if err := owner.publish(ownerRequest{
					kind: requestProposal, group: group, fence: fence, data: data[index],
					reply: reply, bytes: int64(len(data[index])), delivery: &proposalDelivery{},
				}); err != nil {
					t.Fatal(err)
				}
			}
			return replies
		}, func(reply ownerReply) { reply.waiter.Cancel() })
		if len(host.proposals) != 2 ||
			!bytes.Equal(host.proposals[0], data[0]) || !bytes.Equal(host.proposals[1], data[1]) {
			t.Fatalf("Host received %d proposals out of ingress order", len(host.proposals))
		}
	})

	t.Run("controls", func(t *testing.T) {
		groups := [2]raftmember.GroupKey{{GroupID: [16]byte{1}}, {GroupID: [16]byte{2}}}
		host := run(t, func(owner *Owner) []*ownerReplySlot {
			replies := []*ownerReplySlot{newOwnerReplySlot(), newOwnerReplySlot()}
			for index, reply := range replies {
				if err := owner.publish(ownerRequest{
					kind: requestCampaign, group: groups[index], reply: reply,
				}); err != nil {
					t.Fatal(err)
				}
			}
			return replies
		}, func(ownerReply) {})
		if len(host.campaigns) != 2 || host.campaigns[0] != groups[0] || host.campaigns[1] != groups[1] {
			t.Fatalf("Host received campaigns %v, want ingress order %v", host.campaigns, groups)
		}
	})
}
