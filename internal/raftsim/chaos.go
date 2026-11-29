package raftsim

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	// ErrLogMatching reports a violation of the Raft Log Matching invariant
	// between two members' durable stores.
	ErrLogMatching = errors.New("raftsim: log matching invariant violated")
	// ErrLiveness reports failure to elect a leader or commit a post-heal probe
	// proposal after all partitions are healed and crashed nodes restarted.
	ErrLiveness = errors.New("raftsim: post-heal liveness invariant violated")
	// ErrClosedTimestamp reports a closed-timestamp emission whose barrier
	// index does not cover a write acknowledged before its t0.
	ErrClosedTimestamp = errors.New("raftsim: closed-timestamp emission invariant violated")
)

// ChaosActionKind identifies one high-level fault or workload action in a
// deterministic chaos script. Because high-level actions skip cleanly when not
// enabled on a given cluster state, any subset of actions remains an executable
// script suitable for delta-debugging minimization.
type ChaosActionKind uint8

const (
	ChaosActionCampaign ChaosActionKind = iota + 1
	ChaosActionLeaderTick
	ChaosActionPropose
	ChaosActionPartitionLink
	ChaosActionHealLink
	ChaosActionDropMessage
	ChaosActionDuplicateMessage
	ChaosActionDeliverMessage
	ChaosActionCrash
	ChaosActionRestart
	ChaosActionStepdown
	ChaosActionQuiesce
	// ChaosActionClosedTimestamp acknowledges every proposal a live replica
	// has published, then has the current leader issue one closed-timestamp
	// barrier.
	ChaosActionClosedTimestamp
)

func (k ChaosActionKind) String() string {
	switch k {
	case ChaosActionCampaign:
		return "campaign"
	case ChaosActionLeaderTick:
		return "leader-tick"
	case ChaosActionPropose:
		return "propose"
	case ChaosActionPartitionLink:
		return "partition"
	case ChaosActionHealLink:
		return "heal"
	case ChaosActionDropMessage:
		return "drop"
	case ChaosActionDuplicateMessage:
		return "dup"
	case ChaosActionDeliverMessage:
		return "deliver"
	case ChaosActionCrash:
		return "crash"
	case ChaosActionRestart:
		return "restart"
	case ChaosActionStepdown:
		return "stepdown"
	case ChaosActionQuiesce:
		return "quiesce"
	case ChaosActionClosedTimestamp:
		return "closed-timestamp"
	default:
		return fmt.Sprintf("chaos-action(%d)", uint8(k))
	}
}

// ChaosAction is a single deterministic fault or workload step.
type ChaosAction struct {
	Kind   ChaosActionKind
	Node   uint64
	Peer   uint64
	Ref    uint64
	Choice uint64
}

func (a ChaosAction) String() string {
	switch a.Kind {
	case ChaosActionPartitionLink, ChaosActionHealLink:
		return fmt.Sprintf("%s(%d<->%d)", a.Kind, a.Node, a.Peer)
	case ChaosActionPropose:
		return fmt.Sprintf("%s(node=%d,ref=%d)", a.Kind, a.Node, a.Ref)
	case ChaosActionClosedTimestamp:
		return fmt.Sprintf("%s(ref=%d)", a.Kind, a.Ref)
	case ChaosActionDropMessage, ChaosActionDuplicateMessage, ChaosActionDeliverMessage:
		return fmt.Sprintf("%s(idx=%d)", a.Kind, a.Choice)
	case ChaosActionQuiesce:
		return fmt.Sprintf("%s(n=%d)", a.Kind, a.Choice)
	default:
		return fmt.Sprintf("%s(node=%d)", a.Kind, a.Node)
	}
}

// ChaosConfig controls deterministic chaos script generation.
type ChaosConfig struct {
	Seed           uint64
	Voters         int
	Steps          int
	VerifyLiveness bool
	// ClosedTimestamps interleaves a ChaosActionClosedTimestamp after every
	// fourth step. It consumes no randomness, so every other action of a seed
	// is unchanged.
	ClosedTimestamps bool
}

// ChaosScript is an owned, replayable, shrinkable fault schedule.
type ChaosScript struct {
	Seed           uint64
	Voters         []uint64
	Actions        []ChaosAction
	VerifyLiveness bool
}

// Reproducer formats a compact 1-line reproducer carrying the exact hex seed
// and minimized fault script.
func (s ChaosScript) Reproducer() string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed=0x%016x voters=%d actions=%d liveness=%t script=[",
		s.Seed, len(s.Voters), len(s.Actions), s.VerifyLiveness)
	for i, action := range s.Actions {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(action.String())
	}
	b.WriteByte(']')
	return b.String()
}

// ChaosRunResult summarizes a completed deterministic chaos execution.
type ChaosRunResult struct {
	Trace              *Trace
	FinalApplied       uint64
	LeaderID           uint64
	LeaderTerm         uint64
	ProposalsCommitted int
	ActionsExecuted    int
}

// GenerateChaosScript deterministically synthesizes a chaos fault schedule
// from cfg.Seed using raftsim's SplitMix64 RNG.
func GenerateChaosScript(cfg ChaosConfig) ChaosScript {
	votersCount := cfg.Voters
	if votersCount < 3 {
		votersCount = 3
	}
	if votersCount > MaxMembers {
		votersCount = MaxMembers
	}
	steps := cfg.Steps
	if steps <= 0 {
		steps = 64
	}
	voters := make([]uint64, votersCount)
	for i := range voters {
		voters[i] = uint64(i + 1)
	}
	rng := NewRNG(cfg.Seed)
	actions := make([]ChaosAction, 0, steps+2)

	// Start with an initial election campaign and short quiesce so the cluster
	// quickly enters interesting multi-term / proposal states.
	firstCandidate, _ := rng.Choose(uint64(votersCount))
	actions = append(actions,
		ChaosAction{Kind: ChaosActionCampaign, Node: voters[firstCandidate]},
		ChaosAction{Kind: ChaosActionQuiesce, Choice: 16},
	)

	nextProposalRef := uint64(1)
	nextClosedRef := uint64(1)
	for step := 0; step < steps; step++ {
		if cfg.ClosedTimestamps && step%4 == 3 {
			actions = append(actions, ChaosAction{Kind: ChaosActionClosedTimestamp, Ref: nextClosedRef})
			nextClosedRef++
		}
		roll, _ := rng.Choose(100)
		nodeIdx, _ := rng.Choose(uint64(votersCount))
		node := voters[nodeIdx]
		switch {
		case roll < 22:
			// Deliver one PRNG-selected active message (reordering).
			actions = append(actions, ChaosAction{
				Kind:   ChaosActionDeliverMessage,
				Choice: rng.Uint64(),
			})
		case roll < 36:
			// Propose a client command on a leader (or chosen node).
			actions = append(actions, ChaosAction{
				Kind: ChaosActionPropose,
				Node: node,
				Ref:  nextProposalRef,
			})
			nextProposalRef++
		case roll < 46:
			// Partition a random unordered pair of voters.
			left, right := pickDistinctPair(&rng, voters)
			actions = append(actions, ChaosAction{
				Kind: ChaosActionPartitionLink,
				Node: left,
				Peer: right,
			})
		case roll < 56:
			// Heal a random unordered pair of voters.
			left, right := pickDistinctPair(&rng, voters)
			actions = append(actions, ChaosAction{
				Kind: ChaosActionHealLink,
				Node: left,
				Peer: right,
			})
		case roll < 64:
			// Drop a random in-flight message.
			actions = append(actions, ChaosAction{
				Kind:   ChaosActionDropMessage,
				Choice: rng.Uint64(),
			})
		case roll < 70:
			// Duplicate a random in-flight message.
			actions = append(actions, ChaosAction{
				Kind:   ChaosActionDuplicateMessage,
				Choice: rng.Uint64(),
			})
		case roll < 77:
			// Crash a random voter.
			actions = append(actions, ChaosAction{
				Kind: ChaosActionCrash,
				Node: node,
			})
		case roll < 84:
			// Restart a crashed voter.
			actions = append(actions, ChaosAction{
				Kind: ChaosActionRestart,
				Node: node,
			})
		case roll < 90:
			// Leader stepdown / election churn.
			actions = append(actions, ChaosAction{
				Kind:   ChaosActionStepdown,
				Node:   node,
				Choice: rng.Uint64(),
			})
		case roll < 95:
			// Campaign or leader tick.
			if roll%2 == 0 {
				actions = append(actions, ChaosAction{Kind: ChaosActionCampaign, Node: node})
			} else {
				actions = append(actions, ChaosAction{Kind: ChaosActionLeaderTick, Node: node})
			}
		default:
			// Bounded reordered quiesce burst.
			burst, _ := rng.Choose(12)
			actions = append(actions, ChaosAction{
				Kind:   ChaosActionQuiesce,
				Choice: burst + 4,
			})
		}
	}
	return ChaosScript{
		Seed:           cfg.Seed,
		Voters:         voters,
		Actions:        actions,
		VerifyLiveness: cfg.VerifyLiveness,
	}
}

func pickDistinctPair(rng *RNG, voters []uint64) (uint64, uint64) {
	a, _ := rng.Choose(uint64(len(voters)))
	offset, _ := rng.Choose(uint64(len(voters) - 1))
	b := (a + 1 + offset) % uint64(len(voters))
	left, right := voters[a], voters[b]
	if left > right {
		left, right = right, left
	}
	return left, right
}

// RunChaosScenario generates and executes a seeded chaos scenario, checking
// all Raft safety invariants continuously and optionally post-heal liveness.
func RunChaosScenario(cfg ChaosConfig) (*ChaosRunResult, error) {
	return ExecuteChaosScript(GenerateChaosScript(cfg), nil)
}

// ExecuteChaosScript replays script on a fresh deterministic Cluster,
// continuously asserting Election Safety, Log Matching, State Machine Safety,
// and an optional caller-provided invariant predicate check.
func ExecuteChaosScript(script ChaosScript, check func(*Cluster) error) (*ChaosRunResult, error) {
	if len(script.Voters) == 0 || len(script.Voters) > MaxMembers {
		return nil, fmt.Errorf("%w: chaos voter count %d", ErrInvalidScenario, len(script.Voters))
	}
	// Collect unique proposal references plus 1 reserved liveness probe.
	var maxRef uint64
	seenRefs := make(map[uint64]struct{}, len(script.Actions)+1)
	proposals := make([]Proposal, 0, len(script.Actions)+1)
	for _, action := range script.Actions {
		if action.Kind == ChaosActionPropose && action.Ref != 0 {
			if _, dup := seenRefs[action.Ref]; !dup {
				seenRefs[action.Ref] = struct{}{}
				proposals = append(proposals, Proposal{
					Reference: action.Ref,
					Data:      chaosPayload(script.Seed, action.Ref),
				})
				if action.Ref > maxRef {
					maxRef = action.Ref
				}
			}
		}
	}
	probeRef := maxRef + 1
	proposals = append(proposals, Proposal{
		Reference: probeRef,
		Data:      chaosPayload(script.Seed, probeRef),
	})

	var reads []ReadRequest
	seenReads := make(map[uint64]struct{})
	for _, action := range script.Actions {
		if action.Kind != ChaosActionClosedTimestamp || action.Ref == 0 || action.Ref > math.MaxUint64>>4 {
			continue
		}
		if _, dup := seenReads[action.Ref]; dup {
			continue
		}
		seenReads[action.Ref] = struct{}{}
		// One barrier per member that believes it leads, so a stale leader
		// of a lower term issues one too.
		for _, voter := range script.Voters {
			reference := closedTimestampChaosReference(action.Ref, voter)
			reads = append(reads, ReadRequest{Reference: reference, Context: closedTimestampChaosContext(reference)})
		}
	}
	scenario, err := NewScenario(script.Voters, proposals, reads)
	if err != nil {
		return nil, err
	}
	cluster, err := NewCluster(scenario)
	if err != nil {
		return nil, err
	}
	runner := &chaosRunner{
		cluster: cluster,
		trace:   NewTrace(script.Seed, scenario.Digest()),
		ready:   make(map[uint64]uint64, len(script.Voters)),
		rng:     NewRNG(script.Seed ^ 0x517cc1b727220a95),
	}

	executed := 0
	for _, action := range script.Actions {
		if err := runner.applyAction(action); err != nil {
			return nil, err
		}
		executed++
		if err := cluster.CheckInvariants(); err != nil {
			return nil, err
		}
		if err := CheckLogMatching(cluster); err != nil {
			return nil, err
		}
		if err := CheckClosedTimestamps(cluster); err != nil {
			return nil, err
		}
		if check != nil {
			if err := check(cluster); err != nil {
				return nil, err
			}
		}
	}

	if script.VerifyLiveness {
		if err := runner.verifyLiveness(probeRef); err != nil {
			return nil, err
		}
		if err := cluster.CheckInvariants(); err != nil {
			return nil, err
		}
		if err := CheckLogMatching(cluster); err != nil {
			return nil, err
		}
		if err := CheckClosedTimestamps(cluster); err != nil {
			return nil, err
		}
		if check != nil {
			if err := check(cluster); err != nil {
				return nil, err
			}
		}
	}

	var leaderID, leaderTerm, maxApplied uint64
	committed := 0
	for _, m := range cluster.members {
		if a := m.machine.Applied(); a > maxApplied {
			maxApplied = a
		}
		if m.node != nil {
			st := m.node.Status()
			if st.RaftState == raft.StateLeader && st.GetTerm() >= leaderTerm {
				leaderID = m.id
				leaderTerm = st.GetTerm()
			}
		}
	}
	for _, p := range proposals {
		for _, m := range cluster.members {
			if _, ok := m.machine.Completed(p.Reference); ok {
				committed++
				break
			}
		}
	}
	return &ChaosRunResult{
		Trace:              runner.trace,
		FinalApplied:       maxApplied,
		LeaderID:           leaderID,
		LeaderTerm:         leaderTerm,
		ProposalsCommitted: committed,
		ActionsExecuted:    executed,
	}, nil
}

// CheckLogMatching verifies the Raft Log Matching property directly across
// every pair of members' durable MemoryStore logs: if two logs contain an
// entry with the same index and term, then the entries are identical and all
// preceding entries in their overlapping range also match identically.
func CheckLogMatching(c *Cluster) error {
	if c == nil {
		return ErrInvariant
	}
	for left := 0; left < len(c.members); left++ {
		for right := left + 1; right < len(c.members); right++ {
			storeA := c.members[left].store
			storeB := c.members[right].store
			firstA, err := storeA.FirstIndex()
			if err != nil {
				return err
			}
			lastA, err := storeA.LastIndex()
			if err != nil {
				return err
			}
			firstB, err := storeB.FirstIndex()
			if err != nil {
				return err
			}
			lastB, err := storeB.LastIndex()
			if err != nil {
				return err
			}
			lo := max(firstA, firstB)
			hi := min(lastA, lastB)
			if hi < lo {
				continue
			}
			entriesA, err := storeA.Entries(lo, hi+1, math.MaxUint64)
			if err != nil {
				return err
			}
			entriesB, err := storeB.Entries(lo, hi+1, math.MaxUint64)
			if err != nil {
				return err
			}
			wantCount := int(hi - lo + 1)
			if len(entriesA) != wantCount || len(entriesB) != wantCount {
				return fmt.Errorf("%w: members %d/%d incomplete entry slice [%d,%d] got %d/%d",
					ErrLogMatching, c.members[left].id, c.members[right].id,
					lo, hi, len(entriesA), len(entriesB))
			}
			n := wantCount
			// Find highest index where terms match; every entry at or below
			// that index must match identically in Term, Type, and Data.
			highestMatch := -1
			for i := n - 1; i >= 0; i-- {
				if entriesA[i].GetTerm() == entriesB[i].GetTerm() {
					highestMatch = i
					break
				}
			}
			for i := 0; i <= highestMatch; i++ {
				ea, eb := entriesA[i], entriesB[i]
				if ea.GetIndex() != eb.GetIndex() ||
					ea.GetTerm() != eb.GetTerm() ||
					ea.GetType() != eb.GetType() ||
					!bytes.Equal(ea.GetData(), eb.GetData()) {
					return fmt.Errorf("%w: members %d/%d diverge at index %d (term %d vs %d) below matched index %d",
						ErrLogMatching, c.members[left].id, c.members[right].id,
						ea.GetIndex(), ea.GetTerm(), eb.GetTerm(), entriesA[highestMatch].GetIndex())
				}
			}
		}
	}
	return nil
}

// CheckClosedTimestamps verifies the proof-gated closed-timestamp invariant
// for every emission ever made, so a later fault can never retroactively
// invalidate an earlier one: each proposal acknowledged before an emission's
// t0 is at an index no greater than its barrier index I. Together with the
// emission gate (a successful barrier in the issuing term) this is exactly
// "a replica that applied I serves every write acknowledged before ClosedTS";
// a leader cut off from quorum never completes its barrier and so never
// appears here at all.
func CheckClosedTimestamps(c *Cluster) error {
	if c == nil {
		return ErrInvariant
	}
	for _, emission := range c.closedEmissions {
		if emission.Acknowledged > len(c.responses) || emission.Index == 0 {
			return fmt.Errorf("%w: emission %d malformed", ErrClosedTimestamp, emission.Reference)
		}
		for _, response := range c.responses[:emission.Acknowledged] {
			if response.index > emission.Index {
				return fmt.Errorf("%w: emission %d by member %d term %d at index %d misses proposal %d acknowledged at index %d",
					ErrClosedTimestamp, emission.Reference, emission.Node, emission.Term, emission.Index,
					response.reference, response.index)
			}
		}
	}
	return nil
}

func closedTimestampChaosContext(reference uint64) []byte {
	var context [16]byte
	copy(context[:8], "VDCTSIM\x00")
	binary.LittleEndian.PutUint64(context[8:], reference)
	return context[:]
}

// ShrinkChaosScript minimizes script using Zeller's delta-debugging (ddmin)
// algorithm, returning a 1-minimal ChaosScript that still satisfies fails.
func ShrinkChaosScript(script ChaosScript, fails func(ChaosScript) bool) ChaosScript {
	if fails == nil || len(script.Actions) == 0 || !fails(script) {
		return script
	}
	minimized := ShrinkEventScript(script.Actions, func(candidate []ChaosAction) bool {
		next := script
		next.Actions = candidate
		return fails(next)
	})
	script.Actions = minimized
	return script
}

// ShrinkEventScript applies Zeller's delta-debugging (ddmin) minimization to
// any slice of ChaosActions, returning a 1-minimal slice satisfying fails.
func ShrinkEventScript(actions []ChaosAction, fails func([]ChaosAction) bool) []ChaosAction {
	if fails == nil || len(actions) == 0 {
		return slices.Clone(actions)
	}
	current := slices.Clone(actions)
	if !fails(current) {
		return current
	}
	// Check if empty script already fails.
	if fails(nil) {
		return nil
	}
	n := 2
	for len(current) >= 2 {
		if n > len(current) {
			n = len(current)
		}
		chunkSize := (len(current) + n - 1) / n
		reduced := false

		// 1. Try reducing to a single chunk.
		for start := 0; start < len(current); start += chunkSize {
			end := min(start+chunkSize, len(current))
			if end-start == len(current) {
				continue
			}
			subset := slices.Clone(current[start:end])
			if fails(subset) {
				current = subset
				n = 2
				reduced = true
				break
			}
		}
		if reduced {
			continue
		}

		// 2. Try removing one chunk (complement). When n == 2, each complement
		// is identical to the opposite single chunk already tested in step 1.
		if n > 2 {
			for start := 0; start < len(current); start += chunkSize {
				end := min(start+chunkSize, len(current))
				complement := make([]ChaosAction, 0, len(current)-(end-start))
				complement = append(complement, current[:start]...)
				complement = append(complement, current[end:]...)
				if fails(complement) {
					current = complement
					n = max(n-1, 2)
					reduced = true
					break
				}
			}
		}
		if reduced {
			continue
		}

		// 3. Increase granularity until 1-minimal.
		if n >= len(current) {
			break
		}
		n = min(len(current), n*2)
	}
	return current
}

// ShrinkChaosScenario generates a chaos script from cfg, minimizes it via
// delta-debugging against fails, and returns both the minimized script and a
// 1-line `seed=0x...` reproducer string.
func ShrinkChaosScenario(cfg ChaosConfig, fails func(ChaosScript) bool) (ChaosScript, string) {
	script := GenerateChaosScript(cfg)
	shrunk := ShrinkChaosScript(script, fails)
	return shrunk, shrunk.Reproducer()
}

func chaosPayload(seed, ref uint64) []byte {
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], seed)
	binary.LittleEndian.PutUint64(buf[8:], ref)
	return buf[:]
}

type chaosRunner struct {
	cluster *Cluster
	trace   *Trace
	time    uint64
	ready   map[uint64]uint64
	rng     RNG
}

func (r *chaosRunner) exec(event Event) error {
	event.Time = r.time
	r.time++
	if err := r.trace.Append(event); err != nil {
		return err
	}
	canonical, _ := r.trace.Event(r.trace.Len() - 1)
	if err := r.cluster.Execute(canonical); err != nil {
		return err
	}
	if event.Kind == EventRestart {
		r.ready[event.Node] = 0
	}
	return nil
}

func (r *chaosRunner) driveMember(id uint64) (bool, error) {
	changed := false
	for steps := 0; steps < 256; steps++ {
		member, err := r.cluster.member(id)
		if err != nil || member.node == nil {
			return changed, nil
		}
		switch member.node.Phase() {
		case raftmodel.PhaseIdle:
			has, err := member.node.HasReady()
			if err != nil {
				return changed, err
			}
			if !has {
				return changed, nil
			}
			r.ready[id]++
			if err := r.exec(Event{Kind: EventCaptureReady, Node: id, Ref: r.ready[id]}); err != nil {
				return changed, err
			}
		case raftmodel.PhaseCaptured:
			if err := r.exec(Event{Kind: EventPersistReady, Node: id, Ref: member.node.ReadyID()}); err != nil {
				return changed, err
			}
		case raftmodel.PhasePersisted:
			progress, ok := member.node.CurrentReady()
			if !ok {
				return changed, ErrInvariant
			}
			if progress.MessagesSent < progress.MessageCount {
				if len(r.cluster.messages) >= MaxNetworkMessages-16 {
					// Avoid exhausting network message cap under heavy chaos.
					return changed, nil
				}
				if err := r.exec(Event{
					Kind: EventSendMessage, Node: id, Ref: r.cluster.nextMessageID + 1,
				}); err != nil {
					return changed, err
				}
			} else {
				if err := r.exec(Event{Kind: EventFinishMessages, Node: id, Ref: member.node.ReadyID()}); err != nil {
					return changed, err
				}
			}
		case raftmodel.PhaseMessagesDrained:
			if err := r.exec(Event{Kind: EventInstallSnapshot, Node: id, Ref: member.node.ReadyID()}); err != nil {
				return changed, err
			}
		case raftmodel.PhaseSnapshotInstalled:
			progress, ok := member.node.CurrentReady()
			if !ok {
				return changed, ErrInvariant
			}
			expected := uint64(0)
			if progress.CommittedApplied < progress.CommittedCount {
				expected = member.machine.Applied() + 1
			}
			if err := r.exec(Event{Kind: EventApplyEntry, Node: id, Ref: member.node.ReadyID(), Value: expected}); err != nil {
				return changed, err
			}
		case raftmodel.PhaseEntriesApplied:
			progress, ok := member.node.CurrentReady()
			if !ok {
				return changed, ErrInvariant
			}
			if progress.ReadStatesRecorded < progress.ReadStateCount {
				if err := r.exec(Event{Kind: EventRecordReadState, Node: id, Ref: member.node.ReadyID()}); err != nil {
					return changed, err
				}
			} else {
				if err := r.exec(Event{Kind: EventFinishReadStates, Node: id, Ref: member.node.ReadyID()}); err != nil {
					return changed, err
				}
			}
		case raftmodel.PhaseReadStatesRecorded:
			if err := r.exec(Event{Kind: EventAdvanceReady, Node: id, Ref: member.node.ReadyID()}); err != nil {
				return changed, err
			}
		case raftmodel.PhaseFailed:
			return changed, member.node.Failure()
		default:
			return changed, ErrInvariant
		}
		changed = true
	}
	return changed, nil
}

func (r *chaosRunner) driveAllUp() (bool, error) {
	progressed := false
	for i := range r.cluster.members {
		if r.cluster.members[i].node == nil {
			continue
		}
		changed, err := r.driveMember(r.cluster.members[i].id)
		if err != nil {
			return progressed, err
		}
		if changed {
			progressed = true
		}
	}
	return progressed, nil
}

func (r *chaosRunner) deliverableMessages() []MessageInfo {
	active := r.cluster.ActiveMessages()
	eligible := make([]MessageInfo, 0, len(active))
	for _, msg := range active {
		from, errA := r.cluster.memberOrdinal(msg.From)
		to, errB := r.cluster.memberOrdinal(msg.To)
		target, errC := r.cluster.member(msg.To)
		if errA == nil && errB == nil && errC == nil &&
			!r.cluster.partitioned[from][to] && target.node != nil {
			eligible = append(eligible, msg)
		}
	}
	return eligible
}

func (r *chaosRunner) currentLeader() (uint64, bool) {
	var bestID, bestTerm uint64
	for i := range r.cluster.members {
		m := &r.cluster.members[i]
		if m.node == nil {
			continue
		}
		st := m.node.Status()
		if st.RaftState == raft.StateLeader && st.GetTerm() >= bestTerm {
			bestID = m.id
			bestTerm = st.GetTerm()
		}
	}
	return bestID, bestID != 0
}

func (r *chaosRunner) applyAction(action ChaosAction) error {
	switch action.Kind {
	case ChaosActionCampaign:
		m, err := r.cluster.member(action.Node)
		if err != nil || m.node == nil || m.node.Phase() != raftmodel.PhaseIdle {
			return nil
		}
		if err := r.exec(Event{Kind: EventCampaign, Node: action.Node}); err != nil {
			return err
		}
		_, err = r.driveMember(action.Node)
		return err

	case ChaosActionLeaderTick:
		target := action.Node
		if leader, ok := r.currentLeader(); ok {
			target = leader
		}
		m, err := r.cluster.member(target)
		if err != nil || m.node == nil || m.node.Phase() != raftmodel.PhaseIdle {
			return nil
		}
		st := m.node.Status()
		if st.RaftState != raft.StateLeader || st.Lead != m.id {
			return nil
		}
		if err := r.exec(Event{Kind: EventLeaderTick, Node: target}); err != nil {
			return err
		}
		_, err = r.driveMember(target)
		return err

	case ChaosActionPropose:
		if hasIssued(r.cluster.proposed, action.Ref) {
			return nil
		}
		target := action.Node
		if leader, ok := r.currentLeader(); ok {
			target = leader
		}
		m, err := r.cluster.member(target)
		if err != nil || m.node == nil || m.node.Phase() != raftmodel.PhaseIdle {
			return nil
		}
		st := m.node.Status()
		if st.RaftState != raft.StateLeader {
			return nil
		}
		if err := r.exec(Event{Kind: EventPropose, Node: target, Ref: action.Ref}); err != nil {
			return err
		}
		_, err = r.driveMember(target)
		return err

	case ChaosActionPartitionLink:
		left, right := action.Node, action.Peer
		if left > right {
			left, right = right, left
		}
		lo, errL := r.cluster.memberOrdinal(left)
		ro, errR := r.cluster.memberOrdinal(right)
		if errL != nil || errR != nil || lo == ro || r.cluster.partitioned[lo][ro] {
			return nil
		}
		return r.exec(Event{Kind: EventPartitionLink, Node: left, Peer: right})

	case ChaosActionHealLink:
		left, right := action.Node, action.Peer
		if left > right {
			left, right = right, left
		}
		lo, errL := r.cluster.memberOrdinal(left)
		ro, errR := r.cluster.memberOrdinal(right)
		if errL != nil || errR != nil || lo == ro || !r.cluster.partitioned[lo][ro] {
			return nil
		}
		return r.exec(Event{Kind: EventHealLink, Node: left, Peer: right})

	case ChaosActionDropMessage:
		active := r.cluster.ActiveMessages()
		if len(active) == 0 {
			return nil
		}
		msg := active[action.Choice%uint64(len(active))]
		return r.exec(Event{Kind: EventDropMessage, Node: msg.To, Peer: msg.From, Ref: msg.ID})

	case ChaosActionDuplicateMessage:
		active := r.cluster.ActiveMessages()
		if len(active) == 0 || len(r.cluster.messages) >= MaxNetworkMessages-16 {
			return nil
		}
		msg := active[action.Choice%uint64(len(active))]
		return r.exec(Event{
			Kind:  EventDuplicateMessage,
			Node:  msg.To,
			Peer:  msg.From,
			Ref:   msg.ID,
			Value: r.cluster.nextMessageID + 1,
		})

	case ChaosActionDeliverMessage:
		if _, err := r.driveAllUp(); err != nil {
			return err
		}
		eligible := r.deliverableMessages()
		if len(eligible) == 0 {
			return nil
		}
		msg := eligible[action.Choice%uint64(len(eligible))]
		if err := r.exec(Event{Kind: EventDeliverMessage, Node: msg.To, Peer: msg.From, Ref: msg.ID}); err != nil {
			return err
		}
		_, err := r.driveMember(msg.To)
		return err

	case ChaosActionCrash:
		m, err := r.cluster.member(action.Node)
		if err != nil || m.node == nil {
			return nil
		}
		return r.exec(Event{Kind: EventCrash, Node: action.Node})

	case ChaosActionRestart:
		m, err := r.cluster.member(action.Node)
		if err != nil || m.node != nil {
			return nil
		}
		if err := r.exec(Event{Kind: EventRestart, Node: action.Node, Value: m.incarnation + 1}); err != nil {
			return err
		}
		_, err = r.driveMember(action.Node)
		return err

	case ChaosActionStepdown:
		// Trigger a leader change by campaigning another live voter and
		// delivering a few messages so the old leader steps down.
		leader, hasLeader := r.currentLeader()
		var challenger uint64
		for i := range r.cluster.members {
			idx := int((action.Choice + uint64(i)) % uint64(len(r.cluster.members)))
			m := &r.cluster.members[idx]
			if m.node != nil && m.node.Phase() == raftmodel.PhaseIdle && (!hasLeader || m.id != leader) {
				challenger = m.id
				break
			}
		}
		if challenger == 0 {
			return nil
		}
		if err := r.exec(Event{Kind: EventCampaign, Node: challenger}); err != nil {
			return err
		}
		return r.quiesceBounded(8)

	case ChaosActionQuiesce:
		limit := int(action.Choice)
		if limit <= 0 {
			limit = 8
		}
		return r.quiesceBounded(limit)

	case ChaosActionClosedTimestamp:
		// A client is acknowledged once any live replica has published its
		// proposal; acknowledge everything so far, strictly before t0.
		for _, issued := range r.cluster.proposed {
			if r.cluster.ProposalResponded(issued.reference) {
				continue
			}
			for i := range r.cluster.members {
				m := &r.cluster.members[i]
				if m.node == nil {
					continue
				}
				if _, done := m.machine.Completed(issued.reference); done {
					if err := r.exec(Event{Kind: EventRespondProposal, Node: m.id, Ref: issued.reference}); err != nil {
						return err
					}
					break
				}
			}
		}
		// Every member that believes it leads issues a barrier, including a
		// partitioned leader of a lower term: the invariant must hold for it
		// too, and it can only hold because such a barrier never succeeds.
		for i := range r.cluster.members {
			m := &r.cluster.members[i]
			if m.node == nil || m.node.Phase() != raftmodel.PhaseIdle ||
				m.node.PendingReads() >= raftmodel.MaxPendingReads {
				continue
			}
			status := m.node.Status()
			reference := closedTimestampChaosReference(action.Ref, m.id)
			if status.RaftState != raft.StateLeader || status.Lead != m.id || hasIssued(r.cluster.readIssue, reference) {
				continue
			}
			if _, declared := r.cluster.scenario.read(reference); !declared {
				continue
			}
			if err := r.exec(Event{Kind: EventRequestClosedTimestamp, Node: m.id, Ref: reference}); err != nil {
				return err
			}
			if _, err := r.driveMember(m.id); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// closedTimestampChaosReference names the barrier one member issues for one
// closed-timestamp action; members are bounded by MaxMembers < 16.
func closedTimestampChaosReference(action, member uint64) uint64 {
	return action<<4 | member
}

func (r *chaosRunner) quiesceBounded(maxDeliveries int) error {
	for delivered := 0; delivered < maxDeliveries; delivered++ {
		if _, err := r.driveAllUp(); err != nil {
			return err
		}
		eligible := r.deliverableMessages()
		if len(eligible) == 0 {
			return nil
		}
		idx, _ := r.rng.Choose(uint64(len(eligible)))
		msg := eligible[idx]
		if err := r.exec(Event{Kind: EventDeliverMessage, Node: msg.To, Peer: msg.From, Ref: msg.ID}); err != nil {
			return err
		}
	}
	_, err := r.driveAllUp()
	return err
}

func (r *chaosRunner) quiesceFull() error {
	for iter := 0; iter < 512; iter++ {
		progressed, err := r.driveAllUp()
		if err != nil {
			return err
		}
		eligible := r.deliverableMessages()
		for _, msg := range eligible {
			if err := r.exec(Event{Kind: EventDeliverMessage, Node: msg.To, Peer: msg.From, Ref: msg.ID}); err != nil {
				return err
			}
			progressed = true
		}
		if !progressed {
			return nil
		}
	}
	return nil
}

func (r *chaosRunner) verifyLiveness(probeRef uint64) error {
	// 1. Heal all partitioned links.
	for left := 0; left < len(r.cluster.members); left++ {
		for right := left + 1; right < len(r.cluster.members); right++ {
			if r.cluster.partitioned[left][right] {
				if err := r.exec(Event{
					Kind: EventHealLink,
					Node: r.cluster.members[left].id,
					Peer: r.cluster.members[right].id,
				}); err != nil {
					return err
				}
			}
		}
	}
	// 2. Restart all crashed members.
	for i := range r.cluster.members {
		m := &r.cluster.members[i]
		if m.node == nil {
			if err := r.exec(Event{Kind: EventRestart, Node: m.id, Value: m.incarnation + 1}); err != nil {
				return err
			}
		}
	}
	// 3. Quiesce and elect a leader if none is active.
	if err := r.quiesceFull(); err != nil {
		return err
	}
	ensureLeader := func() (uint64, error) {
		if l, ok := r.currentLeader(); ok {
			return l, nil
		}
		for round := 0; round < len(r.cluster.members)*3; round++ {
			candidate := r.cluster.members[round%len(r.cluster.members)]
			if candidate.node != nil && candidate.node.Phase() == raftmodel.PhaseIdle {
				if err := r.exec(Event{Kind: EventCampaign, Node: candidate.id}); err != nil {
					return 0, err
				}
			}
			if err := r.quiesceFull(); err != nil {
				return 0, err
			}
			if l, ok := r.currentLeader(); ok {
				return l, nil
			}
		}
		return 0, fmt.Errorf("%w: no leader elected after full heal", ErrLiveness)
	}
	leader, err := ensureLeader()
	if err != nil {
		return err
	}
	leaderTickIfReady := func(id uint64) error {
		m, mErr := r.cluster.member(id)
		if mErr != nil || m.node == nil || m.node.Phase() != raftmodel.PhaseIdle {
			return nil
		}
		st := m.node.Status()
		if st.RaftState != raft.StateLeader || st.Lead != m.id {
			return nil
		}
		return r.exec(Event{Kind: EventLeaderTick, Node: id})
	}
	// Tick the leader once and quiesce to settle any stale CheckQuorum state
	// or dropped-message catch-up before proposing the probe.
	if err := leaderTickIfReady(leader); err != nil {
		return err
	}
	if err := r.quiesceFull(); err != nil {
		return err
	}
	leader, err = ensureLeader()
	if err != nil {
		return err
	}
	// 4. Propose the post-heal liveness probe and verify every voter applies it.
	if err := r.exec(Event{Kind: EventPropose, Node: leader, Ref: probeRef}); err != nil {
		return fmt.Errorf("%w: propose probe on leader %d: %v", ErrLiveness, leader, err)
	}
	if err := r.quiesceFull(); err != nil {
		return err
	}
	// Drive bounded heartbeat ticks (re-electing if needed) so every follower
	// catches up even after prior message drops/duplicates.
	for tick := 0; tick < 16; tick++ {
		allApplied := true
		for _, m := range r.cluster.members {
			if _, done := m.machine.Completed(probeRef); !done {
				allApplied = false
				break
			}
		}
		if allApplied {
			break
		}
		l, lErr := ensureLeader()
		if lErr != nil {
			return lErr
		}
		if err := leaderTickIfReady(l); err != nil {
			return err
		}
		if err := r.quiesceFull(); err != nil {
			return err
		}
	}
	var wantDigest [32]byte
	for i, m := range r.cluster.members {
		idx, done := m.machine.Completed(probeRef)
		if !done {
			return fmt.Errorf("%w: member %d did not apply post-heal probe %d (applied=%d)",
				ErrLiveness, m.id, probeRef, m.machine.Applied())
		}
		entry, ok := m.machine.Entry(idx)
		if !ok {
			return fmt.Errorf("%w: member %d missing applied entry %d", ErrLiveness, m.id, idx)
		}
		if i == 0 {
			wantDigest = entry.Digest
		} else if entry.Digest != wantDigest {
			return fmt.Errorf("%w: member %d applied digest mismatch at probe index %d", ErrInvariant, m.id, idx)
		}
	}
	return nil
}

// Keep pb import used for explicit type clarity on Entry comparisons.
var _ *pb.Entry
