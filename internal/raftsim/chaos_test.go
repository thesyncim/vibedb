package raftsim

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

func sameChaosFailureClass(want, got error) bool {
	if want == nil || got == nil {
		return want == got
	}
	for _, sentinel := range []error{
		ErrLiveness,
		ErrLogMatching,
		ErrInvariant,
		ErrMachineInvariant,
		ErrStoreInvariant,
		ErrInvalidEvent,
		ErrClusterStopped,
		ErrNetworkFull,
		ErrTraceFull,
		ErrMachineFull,
		ErrQueueFull,
		ErrInvalidScenario,
		ErrInvalidTrace,
		raftmodel.ErrUnsupported,
		raftmodel.ErrWrongPhase,
		raftmodel.ErrAdmissionBound,
		raftmodel.ErrReadyPending,
	} {
		if errors.Is(want, sentinel) {
			return errors.Is(got, sentinel)
		}
	}
	return got.Error() == want.Error()
}

func shrinkChaosFailure(cfg ChaosConfig, origErr error) (error, string) {
	shrunk, repro := ShrinkChaosScenario(cfg, func(candidate ChaosScript) bool {
		_, runErr := ExecuteChaosScript(candidate, nil)
		return sameChaosFailureClass(origErr, runErr)
	})
	_, shrunkErr := ExecuteChaosScript(shrunk, nil)
	return shrunkErr, repro
}

func TestRaftSimChaos(t *testing.T) {
	cases := []struct {
		name   string
		voters int
		steps  int
		seeds  []uint64
	}{
		{
			name:   "3-node",
			voters: 3,
			steps:  72,
			seeds: []uint64{
				0x0000000000000001,
				0x123456789abcdef0,
				0xdeadbeefcafebabe,
				0x7f4a7c159e3779b9,
				0x0badc0de00000005,
				0x94d049bb133111eb,
			},
		},
		{
			name:   "5-node",
			voters: 5,
			steps:  64,
			seeds: []uint64{
				0x0000000000000007,
				0xfeedface12345678,
				0xabcdef0123456789,
				0x55aa55aa55aa55aa,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, seed := range tc.seeds {
				cfg := ChaosConfig{
					Seed:           seed,
					Voters:         tc.voters,
					Steps:          tc.steps,
					VerifyLiveness: true,
				}
				res, err := RunChaosScenario(cfg)
				if err != nil {
					shrunkErr, repro := shrinkChaosFailure(cfg, err)
					t.Fatalf("chaos failure: %v\nshrunk error: %v\nminimized reproducer: %s", err, shrunkErr, repro)
				}
				if res.LeaderID == 0 || res.ProposalsCommitted == 0 {
					t.Fatalf("seed=0x%016x unexpected liveness result: %+v", seed, res)
				}
			}
		})
	}
}

func TestChaosDeterminism(t *testing.T) {
	cfg := ChaosConfig{
		Seed:           0xcafebabe00001337,
		Voters:         3,
		Steps:          60,
		VerifyLiveness: true,
	}
	first, err := RunChaosScenario(cfg)
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	second, err := RunChaosScenario(cfg)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	rawFirst, err := first.Trace.AppendBinary(nil)
	if err != nil {
		t.Fatalf("encode first trace: %v", err)
	}
	rawSecond, err := second.Trace.AppendBinary(nil)
	if err != nil {
		t.Fatalf("encode second trace: %v", err)
	}
	if !bytes.Equal(rawFirst, rawSecond) {
		t.Fatalf("non-deterministic trace: len=%d vs %d", len(rawFirst), len(rawSecond))
	}
	if first.FinalApplied != second.FinalApplied || first.LeaderID != second.LeaderID ||
		first.LeaderTerm != second.LeaderTerm {
		t.Fatalf("divergent results: first=%+v second=%+v", first, second)
	}
	// Verify the recorded Trace is 100% replayable through raftsim.Replay.
	script := GenerateChaosScript(cfg)
	var maxRef uint64
	seenRefs := make(map[uint64]struct{}, len(script.Actions)+1)
	proposals := make([]Proposal, 0, len(script.Actions)+1)
	for _, action := range script.Actions {
		if action.Kind == ChaosActionPropose && action.Ref != 0 {
			if _, dup := seenRefs[action.Ref]; !dup {
				seenRefs[action.Ref] = struct{}{}
				proposals = append(proposals, Proposal{Reference: action.Ref, Data: chaosPayload(script.Seed, action.Ref)})
				if action.Ref > maxRef {
					maxRef = action.Ref
				}
			}
		}
	}
	proposals = append(proposals, Proposal{Reference: maxRef + 1, Data: chaosPayload(script.Seed, maxRef+1)})
	scenario, err := NewScenario(script.Voters, proposals, nil)
	if err != nil {
		t.Fatalf("new scenario: %v", err)
	}
	replayCluster, err := NewCluster(scenario)
	if err != nil {
		t.Fatalf("new replay cluster: %v", err)
	}
	replayed, err := Replay(first.Trace, replayCluster)
	if err != nil {
		t.Fatalf("replay failed at event %d: %v", replayed, err)
	}
	if replayed != first.Trace.Len() {
		t.Fatalf("replayed %d events, want %d", replayed, first.Trace.Len())
	}
	if err := replayCluster.CheckInvariants(); err != nil {
		t.Fatalf("replay invariants: %v", err)
	}
	if err := CheckLogMatching(replayCluster); err != nil {
		t.Fatalf("replay log matching: %v", err)
	}
}

func TestCheckLogMatchingDetectsDivergenceBeyondFirstIndex(t *testing.T) {
	scenario, err := NewScenario([]uint64{1, 2, 3}, []Proposal{{Reference: 1, Data: []byte("a")}}, nil)
	if err != nil {
		t.Fatalf("new scenario: %v", err)
	}
	cluster, err := NewCluster(scenario)
	if err != nil {
		t.Fatalf("new cluster: %v", err)
	}
	// Index 1 matches identically on both members; index 2 diverges in Data
	// while sharing Term=2. With maxSize=0 this divergence was silently missed.
	idx1, idx2, idx3 := uint64(1), uint64(2), uint64(3)
	term1, term2 := uint64(1), uint64(2)
	normal := pb.EntryNormal
	if err := cluster.members[0].store.storage.Append([]*pb.Entry{
		{Index: &idx1, Term: &term1, Type: &normal, Data: []byte("same-1")},
		{Index: &idx2, Term: &term2, Type: &normal, Data: []byte("payload-A")},
		{Index: &idx3, Term: &term2, Type: &normal, Data: []byte("same-3")},
	}); err != nil {
		t.Fatalf("append member 0: %v", err)
	}
	if err := cluster.members[1].store.storage.Append([]*pb.Entry{
		{Index: &idx1, Term: &term1, Type: &normal, Data: []byte("same-1")},
		{Index: &idx2, Term: &term2, Type: &normal, Data: []byte("payload-B")},
		{Index: &idx3, Term: &term2, Type: &normal, Data: []byte("same-3")},
	}); err != nil {
		t.Fatalf("append member 1: %v", err)
	}
	if err := CheckLogMatching(cluster); !errors.Is(err, ErrLogMatching) {
		t.Fatalf("CheckLogMatching() = %v, want ErrLogMatching", err)
	}
}

func TestShrinkChaosScript(t *testing.T) {
	t.Run("synthetic-order-dependent-3-action-bug", func(t *testing.T) {
		cfg := ChaosConfig{Seed: 0x42424242, Voters: 3, Steps: 80}
		script := GenerateChaosScript(cfg)
		// Inject 3 specific marker actions spread across the 80-action script.
		script.Actions[10] = ChaosAction{Kind: ChaosActionPartitionLink, Node: 1, Peer: 2}
		script.Actions[40] = ChaosAction{Kind: ChaosActionCrash, Node: 3}
		script.Actions[70] = ChaosAction{Kind: ChaosActionPropose, Node: 1, Ref: 9999}

		fails := func(candidate ChaosScript) bool {
			stage := 0
			for _, a := range candidate.Actions {
				if stage == 0 && a.Kind == ChaosActionPartitionLink && a.Node == 1 && a.Peer == 2 {
					stage = 1
				} else if stage == 1 && a.Kind == ChaosActionCrash && a.Node == 3 {
					stage = 2
				} else if stage == 2 && a.Kind == ChaosActionPropose && a.Ref == 9999 {
					return true
				}
			}
			return false
		}

		shrunk := ShrinkChaosScript(script, fails)
		if len(shrunk.Actions) != 3 {
			t.Fatalf("shrunk len=%d, want 3: %s", len(shrunk.Actions), shrunk.Reproducer())
		}
		if !fails(shrunk) {
			t.Fatalf("shrunk script does not reproduce failure: %s", shrunk.Reproducer())
		}
		// Verify 1-minimality: removing any single action must make fails false.
		for i := range shrunk.Actions {
			without := make([]ChaosAction, 0, len(shrunk.Actions)-1)
			without = append(without, shrunk.Actions[:i]...)
			without = append(without, shrunk.Actions[i+1:]...)
			probe := shrunk
			probe.Actions = without
			if fails(probe) {
				t.Fatalf("shrunk script is not 1-minimal; removing index %d still fails", i)
			}
		}
		repro := shrunk.Reproducer()
		if !strings.HasPrefix(repro, "seed=0x0000000042424242 ") || !strings.Contains(repro, "actions=3") {
			t.Fatalf("unexpected reproducer format: %s", repro)
		}
	})

	t.Run("cluster-backed-predicate-shrinking", func(t *testing.T) {
		errSynthetic := errors.New("synthetic: cluster reached applied >= 2")
		cfg := ChaosConfig{Seed: 0x000000000000002a, Voters: 3, Steps: 48, VerifyLiveness: false}
		fails := func(candidate ChaosScript) bool {
			_, err := ExecuteChaosScript(candidate, func(c *Cluster) error {
				for _, m := range c.members {
					if m.machine.Applied() >= 2 {
						return errSynthetic
					}
				}
				return nil
			})
			return errors.Is(err, errSynthetic)
		}
		orig := GenerateChaosScript(cfg)
		if !fails(orig) {
			t.Fatalf("original script did not trigger synthetic predicate")
		}
		shrunk, repro := ShrinkChaosScenario(cfg, fails)
		if len(shrunk.Actions) >= len(orig.Actions) {
			t.Fatalf("shrinker did not reduce script: orig=%d shrunk=%d", len(orig.Actions), len(shrunk.Actions))
		}
		if !fails(shrunk) {
			t.Fatalf("shrunk script failed to reproduce: %s", repro)
		}
		if !strings.HasPrefix(repro, "seed=0x000000000000002a ") {
			t.Fatalf("missing hex seed prefix in reproducer: %s", repro)
		}
	})

	t.Run("edge-cases", func(t *testing.T) {
		if got := ShrinkEventScript(nil, func([]ChaosAction) bool { return true }); len(got) != 0 {
			t.Fatalf("nil input: got %d", len(got))
		}
		single := []ChaosAction{{Kind: ChaosActionCampaign, Node: 1}}
		if got := ShrinkEventScript(single, func(a []ChaosAction) bool { return len(a) == 1 }); len(got) != 1 {
			t.Fatalf("single minimal input: got %d", len(got))
		}
		if got := ShrinkEventScript(single, func([]ChaosAction) bool { return false }); len(got) != 1 {
			t.Fatalf("non-failing input should be returned unchanged: got %d", len(got))
		}
		if got := ShrinkEventScript(single, func([]ChaosAction) bool { return true }); len(got) != 0 {
			t.Fatalf("empty-failing predicate should shrink to 0: got %d", len(got))
		}
	})
}

func TestRaftSimChaosDeadbedbLivenessRegression(t *testing.T) {
	// Regression for FuzzRaftSimChaos nightly reproducer (uint64(0xdeadbedb), 'X', 0xc1):
	// a partitioned follower bumped term via PreVoteResp and replied with
	// MsgAppResp{Index:0}, pushing leader Next below FirstIndex so synchronous
	// raftmodel.Node previously wedged on ErrSnapshotTemporarilyUnavailable.
	cfg := ChaosConfig{
		Seed:           0x00000000deadbedb,
		Voters:         3,
		Steps:          79,
		VerifyLiveness: true,
	}
	res, err := RunChaosScenario(cfg)
	if err != nil {
		shrunkErr, repro := shrinkChaosFailure(cfg, err)
		t.Fatalf("deadbedb liveness regression failed: %v\nshrunk error: %v\nminimized reproducer: %s", err, shrunkErr, repro)
	}
	if res.LeaderID == 0 || res.ProposalsCommitted == 0 {
		t.Fatalf("unexpected liveness result: %+v", res)
	}
}

func FuzzRaftSimChaos(f *testing.F) {
	f.Add(uint64(1), uint8(3), uint8(40))
	f.Add(uint64(0xdeadbeef), uint8(3), uint8(50))
	f.Add(uint64(0xdeadbedb), uint8('X'), uint8(0xc1))
	f.Add(uint64(0x123456789abcdef0), uint8(5), uint8(45))
	f.Add(uint64(0x7f4a7c159e3779b9), uint8(3), uint8(60))

	f.Fuzz(func(t *testing.T, seed uint64, rawVoters uint8, rawSteps uint8) {
		voters := 3
		if rawVoters%2 == 1 {
			voters = 5
		}
		steps := 16 + int(rawSteps%65) // [16, 80]
		cfg := ChaosConfig{
			Seed:           seed,
			Voters:         voters,
			Steps:          steps,
			VerifyLiveness: true,
		}
		if _, err := RunChaosScenario(cfg); err != nil {
			shrunkErr, repro := shrinkChaosFailure(cfg, err)
			t.Fatalf("chaos invariant failed: %v\nshrunk error: %v\nminimized reproducer: %s", err, shrunkErr, repro)
		}
	})
}
