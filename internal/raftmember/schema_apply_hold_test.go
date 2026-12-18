package raftmember

import (
	"errors"
	"testing"

	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"go.etcd.io/raft/v3"
	"google.golang.org/protobuf/proto"
)

// fencedSource stands in for a schema-fenced source generation: it refuses
// every normal entry with refusal and never changes its publication.
type fencedSource struct {
	raftmodel.StateMachine
	refusal  error
	attempts int
}

func (s *fencedSource) ApplyNormal(raftmodel.ApplyMeta, []byte) (raftmodel.Publication, error) {
	s.attempts++
	return raftmodel.Publication{}, s.refusal
}

// fencedBatchSource is fencedSource on the production batch lane.
type fencedBatchSource struct {
	*fencedSource
}

func (s fencedBatchSource) ApplyNormalBatch(entries []raftmodel.NormalApply, witnesses [][32]byte) (int, raftmodel.Publication, error) {
	clear(witnesses[:min(len(entries), len(witnesses))])
	s.attempts++
	return 0, raftmodel.Publication{}, s.refusal
}

func (s fencedBatchSource) ApplyNormalBatchWithCompletions(
	entries []raftmodel.NormalApply, witnesses [][32]byte, completions *raftmodel.NormalApplyBatchCompletions,
) (int, raftmodel.Publication, error) {
	completions.Reset()
	return s.ApplyNormalBatch(entries, witnesses)
}

var errFencedDeferred = errors.Join(replicatedstate.ErrSchemaTransitionPending, raftmodel.ErrApplyDeferred)

func fenceMember(t *testing.T, c *liveCluster, m *liveMember, refusal error, batch bool) *fencedSource {
	t.Helper()
	c.drain(m)
	source := &fencedSource{StateMachine: m.runtime.apply, refusal: refusal}
	var machine raftmodel.StateMachine = source
	if batch {
		machine = fencedBatchSource{source}
	}
	if err := m.runtime.node.ReplaceStateMachine(machine); err != nil {
		t.Fatalf("member %d fence source: %v", m.id, err)
	}
	return source
}

// activateMember performs the production swap: quiesce the source generation
// and install a freshly opened handle at the identical publication.
func activateMember(t *testing.T, c *liveCluster, m *liveMember) {
	t.Helper()
	var err error
	for range 100 {
		c.drain(m)
		if err = m.runtime.QuiesceSQLGeneration(); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("member %d quiesce held source: %v", m.id, err)
	}
	database, apply, err := OpenBoundSQLWithApply(
		m.fixture.sqlPath, m.fixture.wal, testAuthorityProfile(), m.fixture.base, m.fixture.applyID,
	)
	skipIfStrictAllocationUnsupported(t, "reopen member SQL generation", err)
	if err != nil {
		t.Fatalf("member %d reopen SQL: %v", m.id, err)
	}
	if err := m.runtime.InstallSQLGeneration(database, apply, m.fixture.base, m.fixture.applyID); err != nil {
		t.Fatalf("member %d install target: %v", m.id, err)
	}
}

func memberPublication(t *testing.T, m *liveMember) raftmodel.Publication {
	t.Helper()
	publication, err := m.runtime.Publication()
	if err != nil {
		t.Fatalf("member %d publication: %v", m.id, err)
	}
	return publication
}

// An election during rolling activation commits the new leader's empty entry
// while two members still run their fenced source. They must hold that entry,
// keep Raft live (vote, persist, acknowledge, lead), and apply exactly the
// same suffix once their target is installed.
func TestPipelinedSchemaHoldSurvivesElectionDuringRollingActivation(t *testing.T) {
	c := newLiveCluster(t, 201)
	leader := c.elect()
	if leader != c.members[0] {
		t.Fatalf("leader = %d", leader.id)
	}
	activated, b, cMember := c.members[0], c.members[1], c.members[2]
	cut := memberPublication(t, activated)
	for _, m := range c.members[1:] {
		if got := memberPublication(t, m); got.Applied != cut.Applied {
			t.Fatalf("member %d applied %d before fence, leader %d", m.id, got.Applied, cut.Applied)
		}
	}
	sourceB := fenceMember(t, c, b, errFencedDeferred, true)
	sourceC := fenceMember(t, c, cMember, errFencedDeferred, false)

	// The activated leader is partitioned (as under host load), so a fenced
	// member wins the election: its own empty entry is held locally while
	// the quorum of fenced members commits it.
	var newLeader *liveMember
	for range 8 * raftmodel.ElectionTick {
		c.roundIsolating(activated)
		if l := c.leaderAmong(b, cMember); l != nil {
			newLeader = l
			break
		}
	}
	if newLeader == nil {
		t.Fatal("no election while sources were fenced")
	}
	for range 4 {
		c.roundIsolating(activated)
	}
	for _, m := range []*liveMember{b, cMember} {
		status, err := m.runtime.Status()
		if err != nil || status.Commit <= cut.Applied {
			t.Fatalf("member %d did not commit the new leader's entry: commit %d: %v", m.id, status.Commit, err)
		}
	}
	// A clock tick is the other command-free entry a leader commits.
	for range 4 {
		c.round()
	}
	if _, err := newLeader.runtime.ProposeClockTick(); err != nil {
		t.Fatalf("held leader clock tick: %v", err)
	}
	for range 2 * raftmodel.ElectionTick {
		c.round()
	}
	advanced := memberPublication(t, activated)
	if advanced.Applied < cut.Applied+2 {
		t.Fatalf("activated member applied %d, want at least %d", advanced.Applied, cut.Applied+2)
	}
	for _, m := range []*liveMember{b, cMember} {
		if err := m.runtime.Failure(); err != nil {
			t.Fatalf("member %d failed while held: %v", m.id, err)
		}
		if !m.runtime.pipelined.applyHeld {
			t.Fatalf("member %d is not holding apply", m.id)
		}
		if got := memberPublication(t, m); !samePublication(got, cut) {
			t.Fatalf("member %d published %+v while held, want %+v", m.id, got, cut)
		}
		status, err := m.runtime.Status()
		if err != nil || status.Commit < advanced.Applied {
			t.Fatalf("member %d commit %d, want >= %d: %v", m.id, status.Commit, advanced.Applied, err)
		}
	}
	if sourceB.attempts == 0 || sourceC.attempts == 0 {
		t.Fatal("fenced sources were never offered the held entry")
	}
	// The hold must not poll the source on every scheduler turn.
	attempts := sourceB.attempts
	for range 3 {
		c.round()
	}
	if sourceB.attempts != attempts {
		t.Fatalf("held source polled %d more times", sourceB.attempts-attempts)
	}

	activateMember(t, c, b)
	for range raftmodel.ElectionTick {
		c.round()
	}
	activateMember(t, c, cMember)
	for range 2 * raftmodel.ElectionTick {
		c.round()
	}
	final := memberPublication(t, activated)
	for _, m := range c.members {
		if m.runtime.pipelined.applyHeld {
			t.Fatalf("member %d still holding after activation", m.id)
		}
		if got := memberPublication(t, m); !samePublication(got, final) {
			t.Fatalf("member %d publication %+v, want %+v", m.id, got, final)
		}
	}
	if final.Applied < advanced.Applied {
		t.Fatalf("final applied %d regressed below %d", final.Applied, advanced.Applied)
	}
	if c.leader() == nil {
		t.Fatal("group lost liveness after rolling activation")
	}
}

// A non-deferrable refusal (any entry the fenced source must not see) stays
// terminal: the Runtime fails instead of holding.
func TestPipelinedSchemaFenceRefusalStaysTerminal(t *testing.T) {
	c := newLiveCluster(t, 202)
	c.elect()
	follower := c.members[1]
	fenceMember(t, c, follower, replicatedstate.ErrSchemaTransitionPending, true)
	if _, err := c.members[0].runtime.ProposeClockTick(); err != nil {
		t.Fatal(err)
	}
	var failure error
	for round := 0; round < 8*raftmodel.ElectionTick && failure == nil; round++ {
		for _, m := range c.members {
			if m != follower {
				c.drain(m)
			} else if failure = c.drainUntilError(m); failure != nil {
				break
			}
			for len(m.inbox) != 0 {
				message := m.inbox[0]
				m.inbox = m.inbox[1:]
				if err := m.runtime.StepMessage(message); err != nil {
					if m == follower {
						failure = err
						break
					}
					t.Fatal(err)
				}
				if m == follower {
					if failure = c.drainUntilError(m); failure != nil {
						break
					}
				} else {
					c.drain(m)
				}
			}
			if failure != nil {
				break
			}
			if err := m.runtime.Tick(); err != nil {
				if m == follower {
					failure = err
					break
				}
				t.Fatal(err)
			}
		}
	}
	if !errors.Is(failure, ErrRuntimeFailed) || !errors.Is(failure, replicatedstate.ErrSchemaTransitionPending) {
		t.Fatalf("fenced refusal = %v, want terminal runtime failure", failure)
	}
	if follower.runtime.pipelined.applyHeld {
		t.Fatal("non-deferrable refusal was held")
	}
}

// drainUntilError is drain for a member expected to fail: it returns the
// first DriveReady error instead of failing the test.
func (c *liveCluster) drainUntilError(m *liveMember) error {
	deadline := time.NewTimer(testAsyncDeadline)
	defer deadline.Stop()
	for {
		result, err := m.runtime.DriveReady(&m.workspace, c.send, settleTestApplied)
		if err != nil && !errors.Is(err, raftstore.ErrFull) {
			return err
		}
		if result.Progressed() {
			continue
		}
		p := m.runtime.pipelined
		if p.appendOutstanding == 0 || p.persistHold.Load() {
			return nil
		}
		select {
		case <-m.wake:
		case <-deadline.C:
			c.t.Fatalf("member %d append lane stalled: %s", m.id, p)
		}
	}
}

func samePublication(a, b raftmodel.Publication) bool {
	return a.Applied == b.Applied && a.DataChainDigest == b.DataChainDigest &&
		a.ReplicaSetVersion == b.ReplicaSetVersion && a.CommitClock == b.CommitClock &&
		a.ClosedTimestamp == b.ClosedTimestamp && proto.Equal(a.ConfState, b.ConfState)
}

// roundIsolating is round with isolated partitioned away: it is neither
// driven nor ticked, and every message to or from it is lost.
func (c *liveCluster) roundIsolating(isolated *liveMember) {
	c.t.Helper()
	for _, m := range c.members {
		if m == isolated {
			continue
		}
		c.drain(m)
		isolated.inbox = isolated.inbox[:0]
		for len(m.inbox) != 0 {
			message := m.inbox[0]
			m.inbox = m.inbox[1:]
			if message.GetFrom() == isolated.id {
				continue
			}
			if err := m.runtime.StepMessage(message); err != nil {
				c.t.Fatalf("member %d step %s: %v", m.id, message.GetType(), err)
			}
			c.drain(m)
		}
		if err := m.runtime.Tick(); err != nil {
			c.t.Fatalf("member %d tick: %v", m.id, err)
		}
		c.drain(m)
		isolated.inbox = isolated.inbox[:0]
	}
}

func (c *liveCluster) leaderAmong(members ...*liveMember) *liveMember {
	c.t.Helper()
	for _, m := range members {
		status, err := m.runtime.Status()
		if err != nil {
			c.t.Fatal(err)
		}
		if status.RaftState == raft.StateLeader {
			return m
		}
	}
	return nil
}
