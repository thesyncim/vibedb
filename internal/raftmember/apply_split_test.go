package raftmember

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// splitApplyLeader is a two-voter pipelined leader whose peer is simulated, so
// the test decides exactly when, and up to which index, entries commit.
type splitApplyLeader struct {
	t         *testing.T
	fixture   runtimeFixture
	owner     *Runtime
	local     uint64
	peer      uint64
	wake      chan struct{}
	workspace ReadyWorkspace
	sent      []*pb.Message
	// largestApply is the largest committed run one MsgStorageApply carried.
	largestApply int
	// taskBoundaries counts Node apply tasks begun.
	tasks int
}

func newSplitApplyLeader(t *testing.T, seed byte) *splitApplyLeader {
	t.Helper()
	identity := testWALIdentity(seed)
	local, peer := identity.MemberID, identity.MemberID+1
	options := raftstore.Options{
		MaxFileBytes: raftstore.DefaultMaxFileBytes, MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
		MaxRecords: raftstore.DefaultMaxRecords, MaxEntries: raftstore.DefaultMaxEntries,
		MaxLiveBytes: raftstore.DefaultMaxLiveBytes,
	}
	fixture := newRuntimeFixtureWithPipeline(t, seed, []uint64{local, peer}, options, true)
	l := &splitApplyLeader{t: t, fixture: fixture, owner: fixture.runtime, local: local, peer: peer,
		wake: make(chan struct{}, 1)}
	l.owner.SetPipelinedWake(func() {
		select {
		case l.wake <- struct{}{}:
		default:
		}
	})
	l.drain()
	if err := l.owner.Campaign(); err != nil {
		t.Fatal(err)
	}
	l.drain()
	for _, pair := range [][2]pb.MessageType{{pb.MsgPreVote, pb.MsgPreVoteResp}, {pb.MsgVote, pb.MsgVoteResp}} {
		var request *pb.Message
		for _, message := range l.sent {
			if message.GetType() == pair[0] && message.GetTo() == peer {
				request = message
			}
		}
		if request == nil {
			t.Fatalf("missing %s", pair[0])
		}
		term := request.GetTerm()
		if err := l.owner.StepMessage(&pb.Message{Type: pair[1].Enum(), From: &peer, To: &local, Term: &term}); err != nil {
			t.Fatal(err)
		}
		l.drain()
	}
	l.ackAll()
	l.drain()
	return l
}

// step performs one DriveReady and records the committed-run size of every
// apply message the Runtime holds.
func (l *splitApplyLeader) step() DriveResult {
	l.t.Helper()
	result, err := l.owner.DriveReady(&l.workspace, func(out OutboundMessage) error {
		l.sent = append(l.sent, proto.Clone(out.Message).(*pb.Message))
		return nil
	}, settleTestApplied)
	if err != nil && !errors.Is(err, raftstore.ErrFull) {
		l.t.Fatalf("DriveReady: %v (failure %v)", err, l.owner.Failure())
	}
	p := l.owner.pipelined
	if current := p.applyCurrent.message; current != nil {
		l.largestApply = max(l.largestApply, len(current.GetEntries()))
	}
	if front, ok := p.applyQueue.front(); ok {
		l.largestApply = max(l.largestApply, len(front.message.GetEntries()))
	}
	if result.Kind == DriveEntriesFinished {
		l.tasks++
	}
	return result
}

// drain drives until the pipeline is quiescent, waiting only for appends.
func (l *splitApplyLeader) drain() {
	l.t.Helper()
	deadline := time.Now().Add(testAsyncDeadline)
	for time.Now().Before(deadline) {
		if l.step().Progressed() {
			continue
		}
		if l.owner.walGenerationQuiescent() {
			return
		}
		select {
		case <-l.wake:
		case <-time.After(10 * time.Millisecond):
		}
	}
	l.t.Fatalf("pipeline did not settle: %s", l.owner.pipelined)
}

func (l *splitApplyLeader) lastIndex() uint64 {
	l.t.Helper()
	last, err := l.fixture.wal.LastIndex()
	if err != nil {
		l.t.Fatal(err)
	}
	return last
}

// ackAll makes the simulated peer acknowledge the leader's whole log, which
// commits every appended entry in one step.
func (l *splitApplyLeader) ackAll() {
	l.t.Helper()
	status, err := l.owner.Status()
	if err != nil {
		l.t.Fatal(err)
	}
	index := l.lastIndex()
	if err := l.owner.StepMessage(&pb.Message{Type: pb.MsgAppResp.Enum(), From: &l.peer, To: &l.local,
		Term: runtimeUint64Ptr(status.Term), Index: &index}); err != nil {
		ready, _ := l.owner.node.HasReady()
		l.t.Fatalf("%v phase=%v ready=%v quiescent=%v pipe=%s full=%v", err, l.owner.node.Phase(), ready,
			l.owner.walGenerationQuiescent(), l.owner.pipelined, l.fixture.wal.AdmitPipelinedReady())
	}
}

// appendUncommitted proposes count commands and lets the leader persist them
// while the peer acknowledges nothing, so none of them commits.
func (l *splitApplyLeader) appendUncommitted(command []byte, count int) {
	l.t.Helper()
	for proposed := 0; proposed < count; {
		err := l.owner.Propose(command)
		if err == nil {
			proposed++
			continue
		}
		if !errors.Is(err, raftmodel.ErrReadyPending) {
			l.t.Fatalf("propose %d: %v", proposed, err)
		}
		l.drain()
	}
	l.drain()
}

func (l *splitApplyLeader) openSessionCommand() []byte {
	l.t.Helper()
	open := testApplySessionOpen(l.fixture.base)
	if err := l.owner.Propose(open); err != nil {
		l.t.Fatal(err)
	}
	l.drain()
	l.ackAll()
	l.drain()
	lookup, err := l.fixture.apply.LookupCompletion(open)
	if err != nil {
		l.t.Fatal(err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		l.t.Fatal(err)
	}
	key, document := generationDriverMutation(l.t, 2)
	return testApplyCommand(l.fixture.base, completion.ClientEpoch, 2, key, document)
}

// TestPipelinedApplySplitsOversizedCommittedRun commits more than
// raftmodel.MaxMessageEntries entries in one Ready. Raft bounds a Ready's
// committed entries by bytes, not count, so this is legal; the Runtime must
// apply the run as ordered tasks of at most MaxMessageEntries and stay
// healthy. Before the split the Node rejected the message ("invalid local
// apply target") and the Runtime failed.
func TestPipelinedApplySplitsOversizedCommittedRun(t *testing.T) {
	for _, count := range []int{raftmodel.MaxMessageEntries + 1, 2 * raftmodel.MaxMessageEntries, 3*raftmodel.MaxMessageEntries + 1} {
		t.Run("", func(t *testing.T) {
			l := newSplitApplyLeader(t, 150)
			command := l.openSessionCommand()
			before := l.fixture.apply.Applied()
			l.appendUncommitted(command, count)
			if l.fixture.apply.Applied() != before {
				t.Fatal("entries applied before the peer acknowledged them")
			}
			last := l.lastIndex()
			if last-before != uint64(count) {
				t.Fatalf("appended %d entries, want %d", last-before, count)
			}
			l.largestApply, l.tasks = 0, 0
			l.ackAll()
			published := l.owner.node.PublishedApplied()
			deadline := time.Now().Add(testAsyncDeadline)
			for l.fixture.apply.Applied() < last && time.Now().Before(deadline) {
				l.step()
				// Published progress is monotone, and protocol input stays
				// closed until the whole message is applied.
				if now := l.owner.node.PublishedApplied(); now < published {
					t.Fatalf("published applied moved back %d -> %d", published, now)
				} else {
					published = now
				}
				if l.owner.pipelined.applyBetweenTasks() && l.owner.requireEmptyInputWindow() == nil {
					t.Fatal("protocol input admitted between tasks of one apply message")
				}
			}
			if failure := l.owner.Failure(); failure != nil {
				t.Fatalf("runtime failed: %v", failure)
			}
			if l.largestApply != count {
				t.Fatalf("largest apply message carried %d entries, want all %d in one", l.largestApply, count)
			}
			l.drain()
			wantTasks := (count + raftmodel.MaxMessageEntries - 1) / raftmodel.MaxMessageEntries
			if l.tasks != wantTasks {
				t.Fatalf("applied in %d tasks, want %d", l.tasks, wantTasks)
			}
			if got := l.fixture.apply.Applied(); got != last {
				t.Fatalf("applied %d, want %d", got, last)
			}
		})
	}
}

// TestPipelinedApplySplitCrashBetweenTasksReopensConsistent stops the owner
// after the first task of an oversized apply message and reopens the stores.
// The applied index is exactly the end of the completed task: never a partial
// task, never beyond the durable log.
func TestPipelinedApplySplitCrashBetweenTasksReopensConsistent(t *testing.T) {
	l := newSplitApplyLeader(t, 151)
	command := l.openSessionCommand()
	before := l.fixture.apply.Applied()
	count := 2*raftmodel.MaxMessageEntries + 7
	l.appendUncommitted(command, count)
	last := l.lastIndex()
	l.ackAll()
	deadline := time.Now().Add(testAsyncDeadline)
	for !l.owner.pipelined.applyBetweenTasks() || l.owner.node.Phase() != raftmodel.PhaseIdle {
		if time.Now().After(deadline) {
			t.Fatal("never reached a boundary between apply tasks")
		}
		l.step()
	}
	firstTaskEnd := before + uint64(raftmodel.MaxMessageEntries)
	if got := l.fixture.apply.Applied(); got != firstTaskEnd {
		t.Fatalf("applied %d at the first task boundary, want %d", got, firstTaskEnd)
	}
	if err := l.owner.Close(); err != nil {
		t.Fatalf("close between tasks: %v", err)
	}
	f := l.fixture
	wal, err := raftstore.Open(f.walPath, f.walID, testTopologyRecoveryEpoch, f.walKey, f.options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wal.Close() })
	database, apply, err := OpenBoundSQLWithApply(f.sqlPath, wal, testAuthorityProfile(), f.base, f.applyID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = apply.Close(); _ = database.Close() })
	reopenedLast, err := wal.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if got := apply.Applied(); got != firstTaskEnd || got > reopenedLast || reopenedLast != last {
		t.Fatalf("reopened applied=%d last=%d, want applied %d and last %d", got, reopenedLast, firstTaskEnd, last)
	}
}
