package multiraft

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// commitClockObserver samples every live replica's applied cut, commit clock
// and closed timestamp after each scheduler step. It fails on any replica
// whose clock does not strictly advance with its applied index or whose
// closed timestamp regresses or passes its clock, and on any two replicas (or
// a replica before and after restart) that disagree on the clock or the
// closed timestamp at one index.
type commitClockObserver struct {
	t        *testing.T
	cluster  *realTransferCluster
	atIndex  map[uint64]hlc.Timestamp
	closedAt map[uint64]hlc.Timestamp
	applied  []uint64
	clock    []hlc.Timestamp
	closed   []hlc.Timestamp
}

func newCommitClockObserver(t *testing.T, cluster *realTransferCluster) *commitClockObserver {
	return &commitClockObserver{
		t: t, cluster: cluster, atIndex: make(map[uint64]hlc.Timestamp),
		closedAt: make(map[uint64]hlc.Timestamp),
		applied:  make([]uint64, len(cluster.hosts)), clock: make([]hlc.Timestamp, len(cluster.hosts)),
		closed: make([]hlc.Timestamp, len(cluster.hosts)),
	}
}

func (observer *commitClockObserver) sample() {
	observer.t.Helper()
	for index, host := range observer.cluster.hosts {
		if observer.cluster.inactive[index] {
			continue
		}
		status, err := host.Status(observer.cluster.group)
		if err != nil {
			observer.t.Fatalf("host %d status: %v", index, err)
		}
		if want, seen := observer.atIndex[status.Applied]; seen && want != status.CommitClock {
			observer.t.Fatalf("host %d commit clock at index %d = %s, another replica published %s",
				index, status.Applied, status.CommitClock, want)
		}
		observer.atIndex[status.Applied] = status.CommitClock
		if want, seen := observer.closedAt[status.Applied]; seen && want != status.ClosedTimestamp {
			observer.t.Fatalf("host %d closed timestamp at index %d = %s, another replica published %s",
				index, status.Applied, status.ClosedTimestamp, want)
		}
		observer.closedAt[status.Applied] = status.ClosedTimestamp
		if status.CommitClock.Less(status.ClosedTimestamp) || status.ClosedTimestamp.Less(observer.closed[index]) {
			observer.t.Fatalf("host %d closed timestamp %s at index %d: clock %s, previously %s",
				index, status.ClosedTimestamp, status.Applied, status.CommitClock, observer.closed[index])
		}
		observer.closed[index] = status.ClosedTimestamp
		switch {
		case status.Applied > observer.applied[index]:
			if status.Applied > 1 && !observer.clock[index].Less(status.CommitClock) {
				observer.t.Fatalf("host %d commit clock %s at index %d did not advance past %s at %d",
					index, status.CommitClock, status.Applied, observer.clock[index], observer.applied[index])
			}
		case status.Applied < observer.applied[index]:
			observer.t.Fatalf("host %d applied index regressed %d -> %d",
				index, observer.applied[index], status.Applied)
		}
		observer.applied[index], observer.clock[index] = status.Applied, status.CommitClock
	}
}

func (observer *commitClockObserver) until(done func() bool) func() bool {
	return func() bool {
		observer.sample()
		return done()
	}
}

// steppedEntryClock is an injected node clock whose physical reading advances
// by one microsecond per read from start.
func steppedEntryClock(start int64) *hlc.Clock {
	var now atomic.Int64
	now.Store(start)
	return hlc.NewClock(func() int64 { return now.Add(1_000) }, hlc.DefaultMaxOffset)
}

func sessionOpenCommand(identity sqldriver.ReplicatedShardStoreIdentity, client byte) replication.Command {
	binding := identity.Binding
	return replication.Command{
		Kind:                   replication.CommandSessionOpen,
		ClusterID:              replication.ID128(binding.ClusterID),
		ClusterIncarnation:     replication.ID128(binding.ClusterIncarnation),
		TopologyRecoveryEpoch:  binding.TopologyRecoveryEpoch,
		Distribution:           binding.Distribution,
		Shard:                  binding.Shard,
		AllocationGeneration:   binding.AllocationGeneration,
		ShardIncarnation:       replication.ID128(binding.ShardIncarnation),
		GroupID:                replication.ID128(binding.GroupID),
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: binding.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        binding.Authority.ProtectionEpoch,
		OwnershipEpoch:         binding.Authority.OwnershipEpoch,
		SchemaGeneration:       binding.Authority.SchemaGeneration,
		RoutingVersion:         binding.Authority.RoutingVersion,
		RouteGeneration:        binding.Authority.RouteGeneration,
		Tenant:                 []byte("tenant"),
		ClientID:               replication.ID128{0xc1, client},
		ClientSequence:         1,
		Fingerprint:            sha256.Sum256([]byte{'c', 'l', 'o', 'c', 'k', client}),
		NextDeadlineUnixNano:   2_000_000_000_000_000_000,
	}
}

func commitClockSessionOpen(identity sqldriver.ReplicatedShardStoreIdentity, client byte) []byte {
	encoded, err := replication.AppendCommand(nil, sessionOpenCommand(identity, client))
	if err != nil {
		panic(err)
	}
	return encoded
}

// TestThreeRealHostsCommitClockAcrossLeaderChangeSkewTruncationAndRestart
// drives real RF3 runtimes through a leader that loses its quorum with
// proposals in flight: some replicated (they commit later, in the next term),
// some only in its own log (they are truncated). The replacement leaders run a
// wall clock an hour behind. The old leader then restarts from disk and
// rejoins. Every replica's commit clock must strictly advance per applied
// entry and agree at every index throughout.
func TestThreeRealHostsCommitClockAcrossLeaderChangeSkewTruncationAndRestart(t *testing.T) {
	const replicas = 3
	const now = int64(1_800_000_000_000_000_000)
	const hourBehind = now - 3_600_000_000_000
	identities := realTransferIdentities()
	voters := []uint64{identities[0].MemberID, identities[1].MemberID, identities[2].MemberID}
	hosts := make([]*Host, replicas)
	reopens := make([]func() *raftmember.Runtime, replicas)
	members := make([]rafttransport.Member, replicas)
	nodes := [replicas]rafttransport.NodeID{{1}, {2}, {3}}
	clocks := []*hlc.Clock{steppedEntryClock(now), steppedEntryClock(hourBehind), steppedEntryClock(hourBehind)}
	var commandIdentity sqldriver.ReplicatedShardStoreIdentity
	for index := range replicas {
		runtime, base, reopen := newRealTransferRuntime(t, identities[index], voters)
		reopens[index] = reopen
		host, err := NewHost(testHostLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err := host.BindEntryClock(clocks[index]); err != nil {
			t.Fatal(err)
		}
		if err := host.Add(runtime); err != nil {
			t.Fatal(err)
		}
		hosts[index] = host
		t.Cleanup(func() { _ = hosts[index].Close() })
		if index == 0 {
			commandIdentity = base
		}
		members[index] = rafttransport.Member{
			Group: runtime.Identity().Group, ReplicaSetVersion: 1,
			MemberID: identities[index].MemberID, Node: nodes[index], Role: rafttransport.MemberVoter,
		}
	}
	registries := make([]*rafttransport.StaticRegistry, 0, replicas)
	for index := range replicas {
		registry, err := rafttransport.NewStaticRegistry(nodes[index], members, rafttransport.Limits{
			MaxGroups: 1, MaxMembers: replicas,
		})
		if err != nil {
			t.Fatal(err)
		}
		registries = append(registries, registry)
	}
	group := members[0].Group
	cluster := &realTransferCluster{
		t: t, hosts: hosts, registries: registries, group: group,
		memberIndex: map[uint64]int{voters[0]: 0, voters[1]: 1, voters[2]: 2},
		inactive:    map[int]bool{},
	}
	observer := newCommitClockObserver(t, cluster)

	if err := hosts[0].RequestCampaign(group); err != nil {
		t.Fatal(err)
	}
	cluster.driveUntil(observer.until(func() bool { return cluster.allAppliedWithLeader(group, voters[0], 2) }))
	client := byte(0)
	propose := func(host *Host) {
		t.Helper()
		client++
		if err := host.EnqueueProposal(group, commitClockSessionOpen(commandIdentity, client)); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		propose(hosts[0])
	}
	cluster.driveUntil(observer.until(func() bool { return cluster.allAppliedWithLeader(group, voters[0], 4) }))
	before, err := hosts[1].Status(group)
	if err != nil {
		t.Fatal(err)
	}
	firstTermClock := before.CommitClock

	// In flight: three proposals reach every follower's log, but every
	// acknowledgement is lost, so no replica learns they commit. Two more
	// stay in the old leader's log only.
	for range 3 {
		propose(hosts[0])
	}
	driveLeaderWithoutAcks(t, cluster, 0, true)
	for range 2 {
		propose(hosts[0])
	}
	driveLeaderWithoutAcks(t, cluster, 0, false)
	cluster.inactive[0] = true
	observer.sample()

	// A replacement leader with a wall clock an hour behind commits the
	// replicated old-term proposals through its own term, then adds more.
	if err := hosts[1].RequestCampaign(group); err != nil {
		t.Fatal(err)
	}
	replacement := uint64(0)
	cluster.driveUntilWithStaggeredVoterClocks(observer.until(func() bool {
		first, firstErr := hosts[1].Status(group)
		second, secondErr := hosts[2].Status(group)
		if firstErr != nil || secondErr != nil || first.LeaderID == 0 || first.LeaderID == voters[0] ||
			first.LeaderID != second.LeaderID || first.Applied < before.Applied+4 || second.Applied != first.Applied {
			return false
		}
		replacement = first.LeaderID
		return true
	}), voters[1], voters[2], 2*raftmodel.ElectionTick)
	leader := cluster.memberIndex[replacement]
	afterElection, err := hosts[leader].Status(group)
	if err != nil {
		t.Fatal(err)
	}
	// The three replicated proposals and the new term's empty entry applied;
	// the old leader's unreplicated pair did not.
	if afterElection.Applied != before.Applied+4 || !firstTermClock.Less(afterElection.CommitClock) {
		t.Fatalf("after election applied %d clock %s, before %d clock %s",
			afterElection.Applied, afterElection.CommitClock, before.Applied, firstTermClock)
	}
	for range 3 {
		propose(hosts[leader])
	}
	cluster.driveUntilWithLeaderTicks(observer.until(func() bool {
		first, firstErr := hosts[1].Status(group)
		second, secondErr := hosts[2].Status(group)
		return firstErr == nil && secondErr == nil &&
			first.Applied == afterElection.Applied+3 && second.Applied == first.Applied
	}))
	behindStamped, err := hosts[leader].Status(group)
	if err != nil {
		t.Fatal(err)
	}
	// The behind clock absorbed the commit clock: its stamps did not fall
	// back an hour, so the clock stays above every first-term timestamp.
	if behindStamped.CommitClock.WallTime < firstTermClock.WallTime {
		t.Fatalf("skewed leader regressed the commit clock to %s below %s",
			behindStamped.CommitClock, firstTermClock)
	}

	// The old leader restarts from its durable state and rejoins; its two
	// unreplicated entries are truncated by the current leader's log.
	if err := hosts[0].Close(); err != nil {
		t.Fatal(err)
	}
	restartedHost, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := restartedHost.BindEntryClock(clocks[0]); err != nil {
		t.Fatal(err)
	}
	if err := restartedHost.Add(reopens[0]()); err != nil {
		t.Fatal(err)
	}
	hosts[0], cluster.hosts[0] = restartedHost, restartedHost
	restarted, err := restartedHost.Status(group)
	if err != nil || restarted.Applied != observer.applied[0] || restarted.CommitClock != observer.clock[0] ||
		restarted.ClosedTimestamp != observer.closed[0] {
		t.Fatalf("restarted status = %+v, %v; before restart applied %d clock %s",
			restarted, err, observer.applied[0], observer.clock[0])
	}
	cluster.inactive[0] = false
	observer.sample()
	cluster.driveUntilWithLeaderTicks(observer.until(func() bool {
		return cluster.allAppliedWithLeader(group, replacement, behindStamped.Applied)
	}))
	for range 2 {
		propose(hosts[leader])
	}
	cluster.driveUntilWithLeaderTicks(observer.until(func() bool {
		return cluster.allAppliedWithLeader(group, replacement, behindStamped.Applied+2)
	}))
	var final []hlc.Timestamp
	for index, host := range hosts {
		status, err := host.Status(group)
		if err != nil || status.Applied != behindStamped.Applied+2 {
			t.Fatalf("host %d final status = %+v, %v", index, status, err)
		}
		final = append(final, status.CommitClock)
	}
	if final[0] != final[1] || final[1] != final[2] || !behindStamped.CommitClock.Less(final[0]) {
		t.Fatalf("final commit clocks = %v after %s", final, behindStamped.CommitClock)
	}

	// The group is idle now. A clock tick moves every replica's closed
	// timestamp to the tick's stamp with no command.
	tick, err := hosts[leader].ProposeClockTick(group)
	if err != nil || !final[0].Less(tick) {
		t.Fatalf("clock tick = %s, %v after clock %s", tick, err, final[0])
	}
	cluster.driveUntilWithLeaderTicks(observer.until(func() bool {
		return cluster.allAppliedWithLeader(group, replacement, behindStamped.Applied+3)
	}))
	for index, host := range hosts {
		status, err := host.Status(group)
		if err != nil || status.CommitClock != tick || status.ClosedTimestamp != tick {
			t.Fatalf("host %d after the tick = %+v, %v, want clock and closure %s", index, status, err, tick)
		}
	}
}

func orderedKey(t *testing.T, jsonKey string) []byte {
	key, ok := orderedkey.AppendJSONString(nil, []byte(jsonKey), orderedkey.Ascending)
	if !ok {
		t.Fatalf("encode key %s", jsonKey)
	}
	return key
}

// sizedCommand returns a valid mutation command of exactly size bytes for an
// open session.
func sizedCommand(t *testing.T, identity sqldriver.ReplicatedShardStoreIdentity, epoch uint64, size int) []byte {
	t.Helper()
	binding := identity.Binding
	const documents = 32
	build := func(pad, extra int) ([]byte, error) {
		mutations := make([]replication.Mutation, documents)
		for index := range mutations {
			filler := pad
			if index == 0 {
				filler += extra
			}
			value := []byte(fmt.Sprintf(`{"id":"m%02d","pad":"`, index))
			value = append(value, bytes.Repeat([]byte{'x'}, filler)...)
			value = append(value, '"', '}')
			mutations[index] = replication.Mutation{Kind: replication.MutationPut,
				Key: orderedKey(t, fmt.Sprintf(`"m%02d"`, index)), Value: value}
		}
		return replication.AppendCommand(nil, replication.Command{
			ClusterID: replication.ID128(binding.ClusterID), ClusterIncarnation: replication.ID128(binding.ClusterIncarnation),
			TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch, Distribution: binding.Distribution,
			Shard: binding.Shard, AllocationGeneration: binding.AllocationGeneration,
			ShardIncarnation: replication.ID128(binding.ShardIncarnation), GroupID: replication.ID128(binding.GroupID),
			ReplicaSetVersion: 1, ActivePolicyGeneration: binding.Authority.ActivePolicyGeneration,
			ProtectionEpoch: binding.Authority.ProtectionEpoch, OwnershipEpoch: binding.Authority.OwnershipEpoch,
			SchemaGeneration: binding.Authority.SchemaGeneration, RoutingVersion: binding.Authority.RoutingVersion,
			RouteGeneration: binding.Authority.RouteGeneration, Tenant: []byte("tenant"),
			ClientID: replication.ID128{0xc1, 0xff}, ClientEpoch: epoch, ClientSequence: 2,
			Fingerprint: sha256.Sum256([]byte("maximum-command")),
			Batches:     []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}},
		})
	}
	small, err := build(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Leave slack for the wider length varints of large values, then fill the
	// exact remainder into the first document.
	pad := (size-len(small))/documents - 64
	near, err := build(pad, 0)
	if err != nil {
		t.Fatal(err)
	}
	command, err := build(pad, size-len(near))
	if err != nil || len(command) != size {
		t.Fatalf("maximum command = %d bytes, %v", len(command), err)
	}
	return command
}

// TestThreeRealHostsReplicateMaximumCommand drives one data command of exactly
// the 16 MiB command envelope, framed behind its entry stamp, through
// admission, the authenticated transport, every replica's WAL, and apply.
func TestThreeRealHostsReplicateMaximumCommand(t *testing.T) {
	const replicas = 3
	identities := realTransferIdentities()
	voters := []uint64{identities[0].MemberID, identities[1].MemberID, identities[2].MemberID}
	hosts := make([]*Host, replicas)
	members := make([]rafttransport.Member, replicas)
	nodes := [replicas]rafttransport.NodeID{{1}, {2}, {3}}
	var commandIdentity sqldriver.ReplicatedShardStoreIdentity
	for index := range replicas {
		runtime, base, _ := newRealTransferRuntime(t, identities[index], voters)
		host, err := NewHost(testHostLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err := host.Add(runtime); err != nil {
			t.Fatal(err)
		}
		hosts[index] = host
		t.Cleanup(func() { _ = hosts[index].Close() })
		if index == 0 {
			commandIdentity = base
		}
		members[index] = rafttransport.Member{
			Group: runtime.Identity().Group, ReplicaSetVersion: 1,
			MemberID: identities[index].MemberID, Node: nodes[index], Role: rafttransport.MemberVoter,
		}
	}
	registries := make([]*rafttransport.StaticRegistry, 0, replicas)
	for index := range replicas {
		registry, err := rafttransport.NewStaticRegistry(nodes[index], members, rafttransport.Limits{
			MaxGroups: 1, MaxMembers: replicas,
		})
		if err != nil {
			t.Fatal(err)
		}
		registries = append(registries, registry)
	}
	group := members[0].Group
	cluster := &realTransferCluster{
		t: t, hosts: hosts, registries: registries, group: group,
		memberIndex: map[uint64]int{voters[0]: 0, voters[1]: 1, voters[2]: 2},
		inactive:    map[int]bool{},
	}
	if err := hosts[0].RequestCampaign(group); err != nil {
		t.Fatal(err)
	}
	cluster.driveUntil(func() bool { return cluster.allAppliedWithLeader(group, voters[0], 2) })
	if err := hosts[0].EnqueueProposal(group, commitClockSessionOpen(commandIdentity, 0xff)); err != nil {
		t.Fatal(err)
	}
	cluster.driveUntilConvergedIdle(func() bool { return cluster.allAppliedWithLeader(group, voters[0], 3) })
	before, err := hosts[1].Status(group)
	if err != nil {
		t.Fatal(err)
	}
	command := sizedCommand(t, commandIdentity, 3, replication.MaxCommandBytes)
	if err := hosts[0].ProposeControl(group, command); err != nil {
		t.Fatalf("propose %d-byte command: %v", len(command), err)
	}
	cluster.driveUntilWithLeaderTicks(func() bool { return cluster.allAppliedWithLeader(group, voters[0], 4) })
	var clocks []hlc.Timestamp
	for index, host := range hosts {
		status, err := host.Status(group)
		if err != nil || status.Applied != 4 {
			t.Fatalf("host %d status = %+v, %v", index, status, err)
		}
		clocks = append(clocks, status.CommitClock)
	}
	if clocks[0] != clocks[1] || clocks[1] != clocks[2] || !before.CommitClock.Less(clocks[0]) {
		t.Fatalf("commit clocks after maximum entry = %v, before %s", clocks, before.CommitClock)
	}
}

func TestExecutionLanesBindOneEntryClockToEveryLane(t *testing.T) {
	lanes, err := NewExecutionLanes(4, testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lanes.Close() })
	if err := lanes.BindEntryClock(nil); err != ErrInvalidEntryClock {
		t.Fatalf("nil clock error = %v", err)
	}
	clock := hlc.NewClock(nil, hlc.DefaultMaxOffset)
	if err := lanes.BindEntryClock(clock); err != nil {
		t.Fatal(err)
	}
	for index := range lanes.lanes {
		if lanes.lanes[index].host.entryClock != clock {
			t.Fatalf("lane %d entry clock not bound", index)
		}
	}
}

// driveLeaderWithoutAcks runs every live host until idle, routing only the
// leader's messages (and only when replicate is set) and dropping everything
// the followers send, so the leader's appends cannot commit.
func driveLeaderWithoutAcks(t *testing.T, cluster *realTransferCluster, leader int, replicate bool) {
	t.Helper()
	for step := 0; step < 1000; step++ {
		progressed := false
		for index, host := range cluster.hosts {
			if cluster.inactive[index] {
				continue
			}
			_, consumed, err := host.RunOne()
			if err != nil {
				t.Fatalf("host %d RunOne: %v", index, err)
			}
			progressed = progressed || consumed
			for {
				outbound, ok := host.PopOutbound()
				if !ok {
					break
				}
				progressed = true
				if index == leader && replicate {
					cluster.route(index, outbound)
				}
			}
		}
		if !progressed {
			return
		}
	}
	t.Fatal("leader drive without acknowledgements did not go idle")
}
