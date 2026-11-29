package raftsim

import (
	"errors"
	"testing"

	"go.etcd.io/raft/v3"
)

// TestClosedTimestampPartitionedLeaderNeverEmits walks the stale-leader case
// that a duration-only closed timestamp gets wrong: the old leader is cut off
// from quorum, a new leader commits and acknowledges a write, and the old
// leader's barrier, issued after that acknowledgement, must never emit. Its
// earlier emission stays valid throughout.
func TestClosedTimestampPartitionedLeaderNeverEmits(t *testing.T) {
	scenario, err := NewScenario([]uint64{1, 2, 3}, []Proposal{
		{Reference: 1, Data: []byte("before-partition")},
		{Reference: 2, Data: []byte("new-leader")},
	}, []ReadRequest{
		{Reference: 11, Context: closedTimestampChaosContext(11)},
		{Reference: 12, Context: closedTimestampChaosContext(12)},
		{Reference: 13, Context: closedTimestampChaosContext(13)},
	})
	if err != nil {
		t.Fatal(err)
	}
	script := newTraceScript(t, scenario, 0x0c75)
	check := func() {
		t.Helper()
		if err := script.cluster.CheckInvariants(); err != nil {
			t.Fatal(err)
		}
		if err := CheckClosedTimestamps(script.cluster); err != nil {
			t.Fatal(err)
		}
	}
	script.execute(Event{Kind: EventCampaign, Node: 1})
	script.quiesce()
	script.execute(Event{Kind: EventPropose, Node: 1, Ref: 1})
	script.quiesce()
	script.execute(Event{Kind: EventRespondProposal, Node: 1, Ref: 1})
	script.execute(Event{Kind: EventRequestClosedTimestamp, Node: 1, Ref: 11})
	script.quiesce()
	check()
	emissions := script.cluster.ClosedTimestampEmissions()
	if len(emissions) != 1 || emissions[0].Node != 1 || emissions[0].Acknowledged != 1 {
		t.Fatalf("healthy leader emissions = %+v, want one covering proposal 1", emissions)
	}
	first := emissions[0]

	// Cut the leader off. It still believes it leads and may issue a barrier.
	script.execute(Event{Kind: EventPartitionLink, Node: 1, Peer: 2})
	script.execute(Event{Kind: EventPartitionLink, Node: 1, Peer: 3})
	// Followers never tick here, so member 3 would keep honouring member 1's
	// check-quorum lease; a process restart forgets it, as a real lease expiry
	// would, without the old leader learning anything.
	script.execute(Event{Kind: EventCrash, Node: 3})
	script.execute(Event{Kind: EventRestart, Node: 3, Value: 2})
	script.quiesce()
	script.execute(Event{Kind: EventCampaign, Node: 2})
	script.quiesce()
	state2, _ := script.cluster.MemberState(2)
	if state2.Status.RaftState != raft.StateLeader {
		t.Fatalf("member 2 did not take over: %+v", state2.Status)
	}
	script.execute(Event{Kind: EventPropose, Node: 2, Ref: 2})
	script.quiesce()
	script.execute(Event{Kind: EventRespondProposal, Node: 2, Ref: 2})
	state1, _ := script.cluster.MemberState(1)
	if state1.Status.RaftState != raft.StateLeader {
		t.Fatalf("isolated old leader already stepped down: %+v", state1.Status)
	}
	// t0 of this barrier follows the new leader's acknowledgement; emitting it
	// would let a stale read at t0 miss proposal 2.
	script.execute(Event{Kind: EventRequestClosedTimestamp, Node: 1, Ref: 12})
	script.quiesce()
	check()
	if got := script.cluster.ClosedTimestampEmissions(); len(got) != 1 {
		t.Fatalf("partitioned leader emitted: %+v", got)
	}

	// Heal: the old leader learns the higher term and its barrier is canceled.
	script.execute(Event{Kind: EventHealLink, Node: 1, Peer: 2})
	script.execute(Event{Kind: EventHealLink, Node: 1, Peer: 3})
	script.quiesce()
	check()
	for _, emission := range script.cluster.ClosedTimestampEmissions() {
		if emission.Reference == 12 {
			t.Fatalf("stale barrier emitted after heal: %+v", emission)
		}
	}
	if got := script.cluster.ClosedTimestampEmissions(); got[0] != first {
		t.Fatalf("earlier emission changed: %+v vs %+v", got[0], first)
	}

	// The new leader's own emission covers both acknowledgements.
	script.execute(Event{Kind: EventRequestClosedTimestamp, Node: 2, Ref: 13})
	script.quiesce()
	check()
	got := script.cluster.ClosedTimestampEmissions()
	if len(got) != 2 || got[1].Node != 2 || got[1].Acknowledged != 2 {
		t.Fatalf("new leader emissions = %+v", got)
	}

	replayed, err := NewCluster(scenario)
	if err != nil {
		t.Fatal(err)
	}
	if steps, err := Replay(script.trace, replayed); err != nil || steps != script.trace.Len() {
		t.Fatalf("Replay() = %d/%d, %v", steps, script.trace.Len(), err)
	}
	if err := CheckClosedTimestamps(replayed); err != nil || len(replayed.ClosedTimestampEmissions()) != 2 {
		t.Fatalf("replayed emissions = %+v, %v", replayed.ClosedTimestampEmissions(), err)
	}
}

func TestClosedTimestampRequestRequiresLeader(t *testing.T) {
	scenario, err := NewScenario([]uint64{1, 2, 3}, nil, []ReadRequest{
		{Reference: 1, Context: closedTimestampChaosContext(1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	cluster, err := NewCluster(scenario)
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.Execute(Event{Kind: EventRequestClosedTimestamp, Node: 1, Ref: 1}); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("follower closed-timestamp request err=%v, want ErrInvalidEvent", err)
	}
}

func TestCheckClosedTimestampsDetectsUncoveredAcknowledgement(t *testing.T) {
	cluster := &Cluster{
		responses:       []proposalResponse{{node: 1, reference: 7, index: 9}},
		closedEmissions: []ClosedTimestampEmission{{Node: 1, Reference: 1, Term: 2, Index: 8, Acknowledged: 1}},
	}
	if err := CheckClosedTimestamps(cluster); !errors.Is(err, ErrClosedTimestamp) {
		t.Fatalf("uncovered acknowledgement err=%v, want ErrClosedTimestamp", err)
	}
	cluster.closedEmissions[0].Index = 9
	if err := CheckClosedTimestamps(cluster); err != nil {
		t.Fatal(err)
	}
}

func TestRaftSimChaosClosedTimestamps(t *testing.T) {
	emitted, issued := 0, 0
	for _, tc := range []struct {
		voters int
		seeds  []uint64
	}{
		{voters: 3, seeds: []uint64{0x1, 0x123456789abcdef0, 0xdeadbeefcafebabe, 0x7f4a7c159e3779b9, 0x94d049bb133111eb}},
		{voters: 5, seeds: []uint64{0x7, 0xfeedface12345678, 0x55aa55aa55aa55aa}},
	} {
		for _, seed := range tc.seeds {
			cfg := ChaosConfig{Seed: seed, Voters: tc.voters, Steps: 96, VerifyLiveness: true, ClosedTimestamps: true}
			var last *Cluster
			if _, err := ExecuteChaosScript(GenerateChaosScript(cfg), func(c *Cluster) error {
				last = c
				return nil
			}); err != nil {
				_, repro := ShrinkChaosScenario(cfg, func(candidate ChaosScript) bool {
					_, runErr := ExecuteChaosScript(candidate, nil)
					return runErr != nil
				})
				t.Fatalf("seed=0x%016x voters=%d: %v\nminimized reproducer: %s", seed, tc.voters, err, repro)
			}
			emitted += len(last.ClosedTimestampEmissions())
			issued += len(last.closedIssues)
		}
	}
	if emitted == 0 {
		t.Fatal("no chaos schedule produced a closed-timestamp emission; the invariant was never exercised")
	}
	// Some barriers must have been cut off (partition, crash, stale leader),
	// or the schedules never tested that a failed barrier stays silent.
	if issued <= emitted {
		t.Fatalf("issued=%d emitted=%d: no chaos barrier ever failed", issued, emitted)
	}
}
