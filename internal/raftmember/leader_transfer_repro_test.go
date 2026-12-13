package raftmember

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// transferTickInterval is the logical tick the authority clock advances per
// round, the production RF3 tick.
const transferTickInterval = 50 * time.Millisecond

// transferCluster drives a three-member liveCluster with optional read
// authority on one shared clock. It delivers what the Host delivers and drops
// what the Host drops: an election edge refused by a live promise.
type transferCluster struct {
	*liveCluster
	clock  *readAuthorityRuntimeClock
	policy raftauthority.ReadAuthorityPolicy
	// isolated members receive nothing; silenced members' messages are lost.
	isolated map[uint64]bool
	silenced map[uint64]bool
	// holdTimeoutNow keeps every MsgTimeoutNow out of delivery in held.
	holdTimeoutNow bool
	held           []*pb.Message
	// noLeadershipTo receives no append or heartbeat: it never learns who
	// leads.
	noLeadershipTo uint64
	// gated counts election edges a live promise refused.
	gated     int
	epoch     uint64
	proposals uint64
	last      []byte
	// replicaSet is the published replica-set version commands carry; zero
	// keeps the bootstrap version.
	replicaSet uint64
}

func newTransferCluster(t *testing.T, seed byte, authority bool) (*transferCluster, *liveMember) {
	t.Helper()
	maxGrant := time.Duration(0)
	if authority {
		maxGrant = time.Second
	}
	return newTransferClusterWithGrant(t, seed, maxGrant)
}

// newTransferClusterWithGrant configures read authority on every member with
// maxGrant as the promise duration; zero leaves it off.
func newTransferClusterWithGrant(t *testing.T, seed byte, maxGrant time.Duration) (*transferCluster, *liveMember) {
	t.Helper()
	cluster := &transferCluster{
		liveCluster: newLiveCluster(t, seed), clock: &readAuthorityRuntimeClock{},
		isolated: make(map[uint64]bool), silenced: make(map[uint64]bool),
	}
	leader := cluster.elect()
	if maxGrant == 0 {
		return cluster, leader
	}
	voters := make([]uint64, 0, len(cluster.members))
	for _, member := range cluster.members {
		voters = append(voters, member.id)
	}
	cluster.policy = readAuthorityRuntimePolicy(voters, maxGrant)
	checked := raftauthority.NewCheckedClock(cluster.clock)
	for _, member := range cluster.members {
		cluster.drain(member)
		if err := member.runtime.ConfigureReadAuthority(ReadAuthorityOptions{
			Policy: cluster.policy, Clock: checked,
			LeaderIncarnation: func(memberID uint64) (uint64, bool, error) {
				if cluster.byID[memberID] == nil {
					return 0, false, nil
				}
				return cluster.byID[memberID].runtime.Identity().NodeIncarnation, true, nil
			},
		}); err != nil {
			t.Fatalf("member %d ConfigureReadAuthority: %v", member.id, err)
		}
	}
	quarantine, err := cluster.policy.QuarantineDuration()
	if err != nil {
		t.Fatal(err)
	}
	cluster.clock.now = quarantine
	for range raftmodel.ElectionTick {
		cluster.step()
	}
	return cluster, leader
}

func (c *transferCluster) send(out OutboundMessage) error {
	if c.isolated[out.To] || c.silenced[out.Message.GetFrom()] {
		return nil
	}
	message := proto.Clone(out.Message).(*pb.Message)
	if out.To == c.noLeadershipTo && (message.GetType() == pb.MsgApp ||
		message.GetType() == pb.MsgHeartbeat || message.GetType() == pb.MsgSnap) {
		return nil
	}
	if c.holdTimeoutNow && message.GetType() == pb.MsgTimeoutNow {
		c.held = append(c.held, message)
		return nil
	}
	c.byID[out.To].inbox = append(c.byID[out.To].inbox, message)
	return nil
}

func (c *transferCluster) drainMember(m *liveMember) {
	c.t.Helper()
	for range 10000 {
		result, err := m.runtime.DriveReady(&m.workspace, c.send, settleTestApplied)
		if err != nil {
			c.t.Fatalf("member %d DriveReady: %v", m.id, err)
		}
		if result.Progressed() {
			continue
		}
		p := m.runtime.pipelined
		if p.appendOutstanding == 0 || p.persistHold.Load() {
			return
		}
		<-m.wake
	}
	c.t.Fatalf("member %d did not drain", m.id)
}

func (c *transferCluster) stepInbox(m *liveMember) {
	c.t.Helper()
	for len(m.inbox) != 0 {
		message := m.inbox[0]
		m.inbox = m.inbox[1:]
		err := m.runtime.StepMessage(message)
		if errors.Is(err, ErrAuthorityElectionBlocked) {
			c.gated++
			err = nil
		}
		if err != nil {
			c.t.Fatalf("member %d step %s: %v", m.id, message.GetType(), err)
		}
		c.drainMember(m)
	}
}

// routeAuthority delivers every queued read-authority message and response.
func (c *transferCluster) routeAuthority() {
	c.t.Helper()
	for moved := true; moved; {
		moved = false
		for _, m := range c.members {
			for {
				out, ok := m.runtime.DrainAuthorityOutbound()
				if !ok {
					break
				}
				moved = true
				if c.isolated[out.To] {
					continue
				}
				target := c.byID[out.To]
				c.drainMember(target)
				reply, produced, err := target.runtime.StepAuthorityMessageFrom(out.From, out.Authority)
				if err != nil && !errors.Is(err, raftauthority.ErrPolicyDisabled) {
					c.t.Fatalf("member %d authority %d: %v", target.id, out.Authority.Kind, err)
				}
				if produced && !c.isolated[reply.To] {
					holder := c.byID[reply.To]
					c.drainMember(holder)
					if _, _, err := holder.runtime.StepAuthorityMessageFrom(reply.From, reply.Authority); err != nil &&
						!errors.Is(err, raftauthority.ErrPolicyDisabled) {
						c.t.Fatalf("member %d grant: %v", holder.id, err)
					}
				}
			}
		}
	}
}

// step delivers queued messages, ticks every member once and advances the
// shared clock by one tick interval.
func (c *transferCluster) step() {
	c.t.Helper()
	for _, m := range c.members {
		c.drainMember(m)
		c.stepInbox(m)
		c.routeAuthority()
		err := m.runtime.Tick()
		if errors.Is(err, ErrAuthorityElectionBlocked) {
			err = nil
		}
		if err != nil {
			c.t.Fatalf("member %d tick: %v", m.id, err)
		}
		c.drainMember(m)
	}
	c.clock.now += transferTickInterval
}

func (c *transferCluster) status(m *liveMember) RuntimeStatus {
	c.t.Helper()
	status, err := m.runtime.Status()
	if err != nil {
		c.t.Fatal(err)
	}
	return status
}

// settle steps until m has applied everything it has committed, so the
// session's next sequence is admissible again.
func (c *transferCluster) settle(m *liveMember) {
	c.t.Helper()
	for range 4 * raftmodel.ElectionTick {
		c.step()
		if _, err := m.fixture.apply.LookupCompletion(c.last); err == nil {
			return
		}
	}
	c.t.Fatalf("member %d did not settle", m.id)
}

// proposeOne offers m one well-formed command. Without an open session its
// apply is a deterministic refusal; only its admission matters here.
func (c *transferCluster) proposeOne(m *liveMember) error {
	c.t.Helper()
	if c.epoch == 0 {
		open := testApplySessionOpen(m.fixture.base)
		if err := m.runtime.Propose(open); err != nil {
			return err
		}
		for range 4 * raftmodel.ElectionTick {
			c.step()
			lookup, err := m.fixture.apply.LookupCompletion(open)
			if err != nil {
				continue
			}
			completion, err := replication.OpenCompletion(lookup.Bytes)
			if err != nil || completion.ClientEpoch == 0 {
				c.t.Fatalf("session open completion = %+v, %v", completion, err)
			}
			c.epoch, c.proposals = completion.ClientEpoch, 1
			break
		}
		if c.epoch == 0 {
			c.t.Fatal("session open did not apply")
		}
	}
	key, document := generationDriverMutation(c.t, 2)
	value := testApplyCommandValue(m.fixture.base, c.epoch, c.proposals+1, key, document)
	if c.replicaSet != 0 {
		value.ReplicaSetVersion = c.replicaSet
	}
	command, err := replication.AppendCommand(nil, value)
	if err != nil {
		c.t.Fatal(err)
	}
	err = m.runtime.Propose(command)
	if err == nil {
		c.proposals++
		c.last = command
	}
	return err
}

// A transfer whose target cannot take over (here: it receives nothing) must
// not hold the leader's proposals for an election timeout. RawNode drops
// proposals while a transfer is pending and abandons the transfer only at its
// election timeout; the leader must resume proposing well before that.
func TestLeaderTransferToUnresponsiveTargetResumesProposals(t *testing.T) {
	cluster, leader := newTransferCluster(t, 40, false)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	if err := cluster.proposeOne(leader); err != nil {
		t.Fatalf("propose before transfer: %v", err)
	}
	cluster.settle(leader)
	before := cluster.status(leader)
	guard, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	cluster.drainMember(leader)
	if err := leader.runtime.CheckLeaderTransferReady(guard); err != nil {
		t.Fatalf("CheckLeaderTransferReady: %v", err)
	}
	cluster.isolated[target.id] = true
	if err := leader.runtime.TransferLeader(guard); err != nil {
		t.Fatalf("TransferLeader: %v", err)
	}
	cluster.drainMember(leader)
	const bound = raftmodel.ElectionTick / 2
	refusedTicks := 0
	for tick := 0; tick < 2*raftmodel.ElectionTick; tick++ {
		err := cluster.proposeOne(leader)
		cluster.drainMember(leader)
		if err == nil {
			break
		}
		if !errors.Is(err, raft.ErrProposalDropped) {
			t.Fatalf("tick %d propose: %v", tick, err)
		}
		refusedTicks++
		cluster.step()
	}
	after := cluster.status(leader)
	if refusedTicks > bound || after.Term != before.Term || after.RaftState != raft.StateLeader {
		t.Fatalf("leader refused proposals for %d ticks (bound %d) before=%+v after=%+v",
			refusedTicks, bound, before, after)
	}
}

// The incident: the leader's own read-authority promise lapses first, the
// target's (granted a moment later) a moment after. A transfer admitted at
// the leader's lapse sends MsgTimeoutNow into the target's live promise, which
// drops it; leadership never moves and the leader's proposals are dropped
// until RawNode's election timeout. Admission must wait until the target and
// a quorum are proven electable, and the transfer must then take effect.
func TestLeaderTransferWaitsForTargetPromiseToLapse(t *testing.T) {
	cluster, leader := newTransferCluster(t, 41, true)
	target := cluster.members[1]
	if target == leader {
		target = cluster.members[2]
	}
	if err := cluster.proposeOne(leader); err != nil {
		t.Fatalf("propose before transfer: %v", err)
	}
	cluster.settle(leader)
	cluster.grantRound(leader)
	before := cluster.status(leader)
	guard, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	admitted := cluster.admitWhenReady(leader, guard)
	cluster.requireTransferEffect(leader, target, before, admitted)
}

// The incident's configuration: a committed roster change disabled read
// authority while the promises granted under the old roster were still live.
// The disabled authority grants nothing new but still refuses election edges
// until those promises lapse, so the transfer must wait for the target's
// promise exactly as with authority enabled.
func TestLeaderTransferWaitsForPromisesAfterRosterChange(t *testing.T) {
	cluster, leader := newTransferCluster(t, 47, true)
	var target, removed *liveMember
	for _, member := range cluster.members {
		switch {
		case member == leader:
		case target == nil:
			target = member
		default:
			removed = member
		}
	}
	if err := cluster.proposeOne(leader); err != nil {
		t.Fatalf("propose before transfer: %v", err)
	}
	cluster.settle(leader)
	cluster.grantRound(leader)
	digest := MembershipTransitionDigest(leader.runtime.Identity().Group, [16]byte{47}, 2, 3, removed.id, target.id)
	cluster.drainMember(leader)
	// The removed member takes no part from here on; the leader commits the
	// removal with the target's acknowledgement.
	cluster.silenced[removed.id] = true
	cluster.isolated[removed.id] = true
	if err := leader.runtime.ProposeConfChange(&pb.ConfChange{
		Type: pb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(removed.id),
		Context: digest[:],
	}); err != nil {
		t.Fatalf("ProposeConfChange: %v", err)
	}
	for range raftmodel.ElectionTick {
		if !leader.runtime.ReadAuthorityEnabled() && !target.runtime.ReadAuthorityEnabled() {
			break
		}
		// Keep the shared clock: the roster change lands well inside the
		// promises' lifetime, as a move's promotion does.
		now := cluster.clock.now
		cluster.step()
		cluster.clock.now = now + time.Millisecond
	}
	if leader.runtime.ReadAuthorityEnabled() || target.runtime.ReadAuthorityEnabled() {
		t.Fatal("roster change did not disable read authority")
	}
	publication, err := leader.runtime.Publication()
	if err != nil {
		t.Fatal(err)
	}
	cluster.replicaSet = publication.ReplicaSetVersion
	for index, member := range cluster.members {
		if member == removed {
			cluster.members = append(cluster.members[:index], cluster.members[index+1:]...)
			break
		}
	}
	before := cluster.status(leader)
	guard, err := leader.runtime.PrepareLeaderTransfer(target.id)
	if err != nil {
		t.Fatal(err)
	}
	admitted := cluster.admitWhenReady(leader, guard)
	cluster.requireTransferEffect(leader, target, before, admitted)
}

// grantRound runs one read-authority round led by leader. The voters grant a
// few milliseconds after the holder's StartAt, as a remote voter always does,
// so their promises outlive the holder's own.
func (c *transferCluster) grantRound(leader *liveMember) {
	c.t.Helper()
	if err := leader.runtime.StartReadAuthorityRound(); err != nil {
		c.t.Fatalf("StartReadAuthorityRound: %v", err)
	}
	c.clock.now += 3 * time.Millisecond
	c.routeAuthority()
	if _, err := leader.runtime.ReadAuthorityToken(); err != nil {
		c.t.Fatalf("leader authority token: %v", err)
	}
}

// admitWhenReady retries readiness the way the owner does, on every lane turn
// and far more often than it ticks: each millisecond, ticking every tick
// interval. It admits the transfer at the first ready poll and returns that
// poll.
func (c *transferCluster) admitWhenReady(leader *liveMember, guard LeaderTransferGuard) int {
	c.t.Helper()
	for poll := 0; poll < 20_000; poll++ {
		c.drainMember(leader)
		// Readiness refusals (the leader's own promise, a Ready window, an
		// unproven target) are retried, as the owner does.
		if err := leader.runtime.CheckLeaderTransferReady(guard); err == nil {
			if err := leader.runtime.TransferLeader(guard); err != nil {
				c.t.Fatalf("TransferLeader: %v", err)
			}
			c.drainMember(leader)
			return poll
		} else if errors.Is(err, ErrLeaderTransferGuard) {
			c.t.Fatalf("poll %d CheckLeaderTransferReady: %v", poll, err)
		}
		if poll%int(transferTickInterval/time.Millisecond) == 0 {
			now := c.clock.now
			c.step()
			c.clock.now = now
		}
		c.clock.now += time.Millisecond
	}
	c.t.Fatal("transfer was never admitted")
	return -1
}

// requireTransferEffect proposes at the old leader until the transfer took
// effect and requires that it did, within an election timeout, refusing
// proposals for at most half of one.
func (c *transferCluster) requireTransferEffect(leader, target *liveMember, before RuntimeStatus, admitted int) {
	c.t.Helper()
	refusedTicks := 0
	moved, proposed := false, false
	for tick := 0; tick < 2*raftmodel.ElectionTick; tick++ {
		c.drainMember(leader)
		if status := c.status(leader); status.Term > before.Term {
			moved = true
			break
		}
		if !proposed {
			switch err := c.proposeOne(leader); {
			case err == nil:
				proposed = true
			case errors.Is(err, raft.ErrProposalDropped):
				refusedTicks++
			default:
				c.t.Fatalf("propose: %v", err)
			}
		}
		c.step()
	}
	targetStatus := c.status(target)
	if !moved || targetStatus.RaftState != raft.StateLeader || targetStatus.Term <= before.Term {
		c.t.Fatalf("transfer admitted at poll %d did not take effect: refused=%d gated=%d target=%+v",
			admitted, refusedTicks, c.gated, targetStatus)
	}
	if refusedTicks > raftmodel.ElectionTick/2 {
		c.t.Fatalf("leader refused proposals for %d ticks during the transfer", refusedTicks)
	}
}
