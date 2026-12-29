package multiraft

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"go.etcd.io/raft/v3"
)

// holdTransferCluster starts three real hosts of one group with host 0
// leading. newHost builds host index's Host.
func holdTransferCluster(
	t *testing.T, newHost func(index int) (*Host, error),
) (*realTransferCluster, []uint64, clusterdriver.ReplicatedShardStoreIdentity) {
	t.Helper()
	const replicas = 3
	identities := realTransferIdentities()
	voters := []uint64{identities[0].MemberID, identities[1].MemberID, identities[2].MemberID}
	hosts := make([]*Host, replicas)
	registries := make([]*rafttransport.StaticRegistry, 0, replicas)
	members := make([]rafttransport.Member, replicas)
	nodes := [replicas]rafttransport.NodeID{{1}, {2}, {3}}
	var commandIdentity clusterdriver.ReplicatedShardStoreIdentity
	for index := range replicas {
		runtime, base, _ := newRealTransferRuntime(t, identities[index], voters)
		host, err := newHost(index)
		if err != nil {
			t.Fatal(err)
		}
		if err := host.Add(runtime); err != nil {
			t.Fatal(err)
		}
		hosts[index] = host
		t.Cleanup(func() { _ = host.Close() })
		if index == 0 {
			commandIdentity = base
		}
		members[index] = rafttransport.Member{
			Group: runtime.Identity().Group, ReplicaSetVersion: 1,
			MemberID: identities[index].MemberID, Node: nodes[index], Role: rafttransport.MemberVoter,
		}
	}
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
	cluster.driveUntilConvergedIdle(func() bool { return cluster.allAppliedWithLeader(group, voters[0], 2) })
	return cluster, voters, commandIdentity
}

// A proposal that reaches the Host while an admitted transfer is pending is
// held, not refused: RawNode would drop it. When the transferee never takes
// over, the Runtime aborts the transfer after LeaderTransferAbortTicks leader
// ticks and the held proposal commits in the same term.
func TestHostHoldsProposalsAcrossIneffectiveLeaderTransfer(t *testing.T) {
	cluster, voters, commandIdentity := holdTransferCluster(t, func(int) (*Host, error) {
		return NewHost(testHostLimits())
	})
	hosts, group := cluster.hosts, cluster.group
	before, err := hosts[0].Status(group)
	if err != nil {
		t.Fatal(err)
	}

	guard, err := hosts[0].PrepareLeaderTransfer(group, voters[1])
	if err != nil {
		t.Fatal(err)
	}
	if err := hosts[0].CheckLeaderTransferReady(group, guard); err != nil {
		t.Fatal(err)
	}
	// The transferee stops running: it never answers MsgTimeoutNow.
	cluster.inactive[1] = true
	if err := hosts[0].TransferLeader(group, guard); err != nil {
		t.Fatal(err)
	}
	if err := hosts[0].EnqueueProposal(group, realTransferSessionOpen(commandIdentity)); err != nil {
		t.Fatal(err)
	}
	// RunOne would fail the test on a dropped proposal. Count the leader ticks
	// the held proposal waits for.
	ticks := 0
	step := 0
	for {
		done, _ := cluster.driveUntilIdle(func() bool {
			status, err := hosts[0].Status(group)
			if err != nil {
				t.Fatal(err)
			}
			return status.Applied > before.Applied && status.Applied == status.Commit
		}, &step)
		if done {
			break
		}
		if ticks > raftmodel.ElectionTick {
			t.Fatalf("held proposal not committed after %d leader ticks: %s", ticks, cluster.diagnostic())
		}
		if err := hosts[0].RequestTick(group); err != nil {
			t.Fatal(err)
		}
		ticks++
	}
	if ticks > raftmember.LeaderTransferAbortTicks {
		t.Fatalf("held proposal waited %d leader ticks, bound %d", ticks, raftmember.LeaderTransferAbortTicks)
	}
	after, err := hosts[0].Status(group)
	if err != nil || after.Term != before.Term || after.LeaderID != voters[0] ||
		after.RaftState != raft.StateLeader || after.LeadTransferee != raft.None {
		t.Fatalf("leader after aborted transfer = %+v, %v (before %+v)", after, err, before)
	}
}

type transferAdmission struct {
	host      int
	admission ProposalAdmission
}

// A transfer to a ready target while commands keep arriving at the old leader,
// sent where a gateway would send them: to the member it last saw lead, then
// to the leader a refusal names. No command is refused by Raft, every refusal
// is a pre-admission not-leader answer that names the new leader, and every
// command is applied exactly once on every member, with no timer involved.
func TestHostTransferToReadyTargetKeepsEveryProposal(t *testing.T) {
	const commands = 12
	var admissions []transferAdmission
	var applied [3]map[string]int
	cluster, voters, commandIdentity := holdTransferCluster(t, func(index int) (*Host, error) {
		applied[index] = make(map[string]int)
		return newTestServingHost(testHostLimits(),
			func(batch raftmember.AppliedBatch) error {
				for entry := range batch.Len() {
					if normal, ok := batch.Entry(entry); ok && len(normal.Data) != 0 {
						applied[index][string(normal.Data)]++
					}
				}
				return nil
			},
			func(admission ProposalAdmission) {
				admissions = append(admissions, transferAdmission{host: index, admission: admission})
			},
			ignoreProposalGroupTermination, retainProposalGroupPending,
		)
	})
	hosts, group := cluster.hosts, cluster.group
	before, err := hosts[0].Status(group)
	if err != nil {
		t.Fatal(err)
	}
	payloads := make([][]byte, commands)
	for index := range payloads {
		payloads[index] = realTransferSessionOpenFor(commandIdentity, byte(16+index))
	}
	byToken := make(map[ProposalToken]int)
	tokens := uint64(0)
	submit := func(host, command int) {
		tokens++
		token := ProposalToken{tokens, 1, tokens, 1}
		byToken[token] = command
		if err := hosts[host].EnqueueTrackedProposal(group, payloads[command], token); err != nil {
			t.Fatal(err)
		}
	}
	// Two commands are admitted and applied before the transfer starts.
	submit(0, 0)
	submit(0, 1)
	cluster.driveUntilConvergedIdle(func() bool { return applied[0][string(payloads[1])] == 1 })

	guard, err := hosts[0].PrepareLeaderTransfer(group, voters[1])
	if err != nil {
		t.Fatal(err)
	}
	if err := hosts[0].CheckLeaderTransferReady(group, guard); err != nil {
		t.Fatal(err)
	}
	if err := hosts[0].TransferLeader(group, guard); err != nil {
		t.Fatal(err)
	}
	appliedEverywhere := func() bool {
		for index := range applied {
			for _, payload := range payloads {
				if applied[index][string(payload)] == 0 {
					return false
				}
			}
		}
		return true
	}
	routed, next, seen, refusals, ticks := 0, 2, 0, 0, 0
	for step := 0; step < 100000 && !appliedEverywhere(); step++ {
		if next < commands {
			submit(routed, next)
			next++
		}
		progressed := cluster.driveRound(step)
		for ; seen < len(admissions); seen++ {
			record := admissions[seen]
			if record.admission.Admitted {
				continue
			}
			command := byToken[record.admission.Token]
			if !errors.Is(record.admission.Cause, raftmodel.ErrNotLeader) {
				t.Fatalf("command %d refused by host %d: %v", command, record.host, record.admission.Cause)
			}
			status, err := hosts[record.host].Status(group)
			if err != nil {
				t.Fatal(err)
			}
			if status.LeaderID == 0 || status.LeaderID == status.MemberID {
				t.Fatalf("command %d refused by host %d without a new leader named: %+v",
					command, record.host, status)
			}
			refusals++
			routed = cluster.memberIndex[status.LeaderID]
			submit(routed, command)
		}
		if !progressed && next == commands {
			// Only followers learning the final commit index wait for a
			// heartbeat.
			leader, err := hosts[routed].Status(group)
			if err != nil {
				t.Fatal(err)
			}
			for _, payload := range payloads {
				if applied[routed][string(payload)] == 0 {
					t.Fatalf("idle with command unapplied on the new leader: %+v %s", leader, cluster.diagnostic())
				}
			}
			if err := hosts[routed].RequestTick(group); err != nil {
				t.Fatal(err)
			}
			ticks++
		}
	}
	if !appliedEverywhere() {
		t.Fatalf("commands not applied everywhere: %s", cluster.diagnostic())
	}
	for index := range applied {
		for command, payload := range payloads {
			if count := applied[index][string(payload)]; count != 1 {
				t.Fatalf("host %d applied command %d %d times", index, command, count)
			}
		}
	}
	after, err := hosts[1].Status(group)
	if err != nil || after.LeaderID != voters[1] || after.Term <= before.Term || refusals == 0 {
		t.Fatalf("after transfer: %+v, %v refusals=%d (before %+v)", after, err, refusals, before)
	}
	t.Logf("transfer: %d commands, %d not-leader refusals resent to the named leader, %d follower ticks",
		commands, refusals, ticks)
}

// realTransferSessionOpenFor is a session-open command for its own client, so
// each one is a distinct log entry.
func realTransferSessionOpenFor(identity clusterdriver.ReplicatedShardStoreIdentity, client byte) []byte {
	binding := identity.Binding
	command := replication.Command{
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
		ClientID:               replication.ID128{client},
		ClientSequence:         1,
		Fingerprint:            sha256.Sum256([]byte{client, 0x5e}),
		NextDeadlineUnixNano:   2_000_000_000_000_000_000,
	}
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		panic(err)
	}
	return encoded
}
