package raftmember

import (
	"bytes"
	"errors"
	"os"
	goruntime "runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// goroutineID identifies the calling goroutine so a seam can tell the owner
// lane from a maintenance worker deterministically.
func goroutineID() uint64 {
	var buffer [64]byte
	n := goruntime.Stack(buffer[:], false)
	field := bytes.Fields(buffer[:n])[1]
	id, _ := strconv.ParseUint(string(field), 10, 64)
	return id
}

// liveMember is one pipelined Runtime of an in-process three-member group.
type liveMember struct {
	id        uint64
	fixture   runtimeFixture
	runtime   *Runtime
	workspace ReadyWorkspace
	wake      chan struct{}
	inbox     []*pb.Message
	// inTick is set while the harness is inside this member's Tick, the only
	// lane call that runs WAL maintenance steps.
	inTick atomic.Bool
}

type liveCluster struct {
	t       *testing.T
	members []*liveMember
	byID    map[uint64]*liveMember
	lane    uint64
	terms   map[uint64]uint64
	// termChanges counts observed per-member term increases.
	termChanges int
}

func newLiveCluster(t *testing.T, seed byte) *liveCluster {
	t.Helper()
	return newLiveClusterOf(t, seed, 3)
}

func newLiveClusterOf(t *testing.T, seed byte, size int) *liveCluster {
	t.Helper()
	base := testWALIdentity(seed)
	voters := make([]uint64, size)
	for index := range voters {
		voters[index] = base.MemberID + uint64(index)
	}
	options := testWALOptions()
	options.MaxFileBytes = 256 << 20
	options.MaxLiveBytes = 2 * raftstore.MinimumReadyLiveBytes
	cluster := &liveCluster{
		t: t, byID: make(map[uint64]*liveMember), lane: goroutineID(),
		terms: make(map[uint64]uint64),
	}
	for index, id := range voters {
		identity := base
		identity.MemberID = id
		identity.StoreID[0] += byte(index)
		fixture := newRuntimeFixtureForIdentity(t, identity, voters, options, true)
		member := &liveMember{id: id, fixture: fixture, runtime: fixture.runtime, wake: make(chan struct{}, 1)}
		member.runtime.SetPipelinedWake(func() {
			select {
			case member.wake <- struct{}{}:
			default:
			}
		})
		cluster.members = append(cluster.members, member)
		cluster.byID[id] = member
	}
	return cluster
}

func (c *liveCluster) send(out OutboundMessage) error {
	target := c.byID[out.To]
	if target == nil {
		c.t.Fatalf("message to unknown member %d", out.To)
	}
	target.inbox = append(target.inbox, proto.Clone(out.Message).(*pb.Message))
	return nil
}

// drain drives one member until it can make no more progress on its own. It
// waits only for an append that the append lane will complete; a held append
// (settlement window) or a gated apply is left for a later round.
func (c *liveCluster) drain(m *liveMember) {
	c.t.Helper()
	deadline := time.NewTimer(testAsyncDeadline)
	defer deadline.Stop()
	for {
		result, err := m.runtime.DriveReady(&m.workspace, c.send, settleTestApplied)
		if err != nil && !errors.Is(err, raftstore.ErrFull) {
			c.t.Fatalf("member %d DriveReady: %v", m.id, err)
		}
		if result.Progressed() {
			continue
		}
		p := m.runtime.pipelined
		if p.appendOutstanding == 0 || p.persistHold.Load() {
			return
		}
		select {
		case <-m.wake:
		case <-deadline.C:
			c.t.Fatalf("member %d append lane stalled: %s", m.id, p)
		}
	}
}

// round delivers every queued message, ticks every member once, and records
// each member's term.
func (c *liveCluster) round() {
	c.t.Helper()
	for _, m := range c.members {
		c.drain(m)
		for len(m.inbox) != 0 {
			message := m.inbox[0]
			m.inbox = m.inbox[1:]
			if err := m.runtime.StepMessage(message); err != nil {
				c.t.Fatalf("member %d step %s: %v", m.id, message.GetType(), err)
			}
			c.drain(m)
		}
		m.inTick.Store(true)
		err := m.runtime.Tick()
		m.inTick.Store(false)
		if err != nil {
			c.t.Fatalf("member %d tick: %v", m.id, err)
		}
		c.drain(m)
	}
	for _, m := range c.members {
		status, err := m.runtime.Status()
		if err != nil {
			c.t.Fatalf("member %d status: %v", m.id, err)
		}
		if previous, ok := c.terms[m.id]; ok && status.Term != previous {
			c.termChanges++
		}
		c.terms[m.id] = status.Term
	}
}

func (c *liveCluster) leader() *liveMember {
	c.t.Helper()
	var leader *liveMember
	for _, m := range c.members {
		status, err := m.runtime.Status()
		if err != nil {
			c.t.Fatal(err)
		}
		if status.RaftState == raft.StateLeader {
			if leader != nil {
				c.t.Fatal("two leaders")
			}
			leader = m
		}
	}
	return leader
}

// elect makes the first member leader and settles the group.
func (c *liveCluster) elect() *liveMember {
	c.t.Helper()
	first := c.members[0]
	if err := first.runtime.Campaign(); err != nil {
		c.t.Fatal(err)
	}
	for range 4 * raftmodel.ElectionTick {
		c.round()
		if leader := c.leader(); leader != nil {
			for range raftmodel.ElectionTick {
				c.round()
			}
			c.termChanges = 0
			return leader
		}
	}
	c.t.Fatal("no leader elected")
	return nil
}

func (c *liveCluster) configureMaintenance(interval uint64, only ...*liveMember) {
	c.t.Helper()
	members := c.members
	if len(only) != 0 {
		members = only
	}
	for _, m := range members {
		if err := m.runtime.ConfigureWALGeneration(WALGenerationDriverOptions{
			IntervalTicks: interval, Key: m.fixture.walKey,
			OnError: func(err error) { c.t.Logf("member %d WAL maintenance: %v", m.id, err) },
		}); err != nil {
			c.t.Fatal(err)
		}
	}
}

// stopMaintenance waits for every maintenance worker so test seams can be
// restored without racing them.
func (c *liveCluster) stopMaintenance() {
	for _, m := range c.members {
		if m.runtime.walGeneration != nil {
			m.runtime.stopWALGeneration()
		}
	}
}

func generationNumber(t testing.TB, m *liveMember) uint64 {
	t.Helper()
	if m.runtime.walFrozen {
		return 0
	}
	info, err := m.fixture.wal.GenerationInfo()
	if errors.Is(err, raftstore.ErrGenerationCandidate) || errors.Is(err, raftstore.ErrGenerationSource) {
		return 0
	}
	if err != nil {
		return 0
	}
	return info.Generation
}

// blockingSeam is a maintenance-step barrier. A call on the owner lane inside
// Tick is a violation (maintenance I/O on the lane): it is recorded and passes
// through so the test fails instead of deadlocking. The first worker call
// blocks until release.
type blockingSeam struct {
	lane      uint64
	member    *liveMember
	entered   chan struct{}
	release   chan struct{}
	once      sync.Once
	releaseFn sync.Once
	onLane    atomic.Bool
	armed     atomic.Bool
}

func newBlockingSeam(lane uint64, member *liveMember) *blockingSeam {
	seam := &blockingSeam{lane: lane, member: member, entered: make(chan struct{}), release: make(chan struct{})}
	seam.armed.Store(true)
	return seam
}

func (s *blockingSeam) hit() {
	if goroutineID() == s.lane {
		if s.member.inTick.Load() && s.armed.Load() {
			s.onLane.Store(true)
		}
		return
	}
	if !s.armed.Load() {
		return
	}
	blocked := false
	s.once.Do(func() {
		blocked = true
		close(s.entered)
	})
	if blocked {
		<-s.release
	}
}

func (s *blockingSeam) open() { s.releaseFn.Do(func() { close(s.release) }) }

// awaitWorker runs lane rounds until a worker enters the seam. A lane
// violation fails immediately. The deadline only reports a worker that never
// arrives; real fsync latency decides how many rounds that takes.
func (c *liveCluster) awaitWorker(seam *blockingSeam) {
	c.t.Helper()
	deadline := time.Now().Add(testAsyncDeadline)
	for time.Now().Before(deadline) {
		c.round()
		if seam.onLane.Load() {
			c.t.Fatal("WAL maintenance I/O ran on the owner lane inside Tick")
		}
		select {
		case <-seam.entered:
			return
		default:
		}
	}
	c.t.Fatal("maintenance worker never reached the blocked step")
}

func (c *liveCluster) assertLaneLive(blocked *liveMember, leader *liveMember, timeouts int) {
	c.t.Helper()
	for range timeouts * raftmodel.ElectionTick {
		c.round()
	}
	if c.termChanges != 0 {
		c.t.Fatalf("maintenance caused %d term changes while blocked", c.termChanges)
	}
	if now := c.leader(); now != leader {
		c.t.Fatalf("leader changed while maintenance was blocked: %v -> %v", leader.id, now)
	}
}

func (c *liveCluster) awaitGeneration(m *liveMember, want uint64) {
	c.t.Helper()
	deadline := time.Now().Add(testAsyncDeadline)
	for time.Now().Before(deadline) {
		c.round()
		if !m.runtime.walFrozen && m.runtime.walGeneration.state == walGenIdle &&
			generationNumber(c.t, m) >= want {
			return
		}
	}
	c.t.Fatalf("member %d generation=%d state=%d, want %d", m.id, generationNumber(c.t, m),
		m.runtime.walGeneration.state, want)
}

// TestWALMaintenanceSealOffLaneKeepsLeadership blocks the capture's seal in
// its durability barrier (holding the SQL and checkpoint-group locks) and
// proves that the leader's lane keeps ticking and heartbeating for many
// election timeouts, that no election happens, and that the generation then
// completes. Before the fix the seal ran inside Tick on the lane.
func TestWALMaintenanceSealOffLaneKeepsLeadership(t *testing.T) {
	cluster := newLiveCluster(t, 120)
	leader := cluster.elect()
	cluster.configureMaintenance(3)
	before := generationNumber(t, leader)
	seam := newBlockingSeam(cluster.lane, leader)
	leader.fixture.apply.SetCheckpointCertificateSyncForTesting(func(file *os.File) error {
		seam.hit()
		return file.Sync()
	})
	t.Cleanup(func() {
		seam.open()
		leader.fixture.apply.SetCheckpointCertificateSyncForTesting(nil)
	})
	cluster.awaitWorker(seam)
	if !leader.runtime.ApplyGated() {
		t.Fatal("apply gate is open while the seal holds the SQL owner")
	}
	if err := leader.runtime.Propose([]byte{1}); !errors.Is(err, ErrWALMaintenanceInProgress) {
		t.Fatalf("proposal entered the gated SQL owner: %v", err)
	}
	cluster.assertLaneLive(leader, leader, 10)
	if !leader.runtime.ApplyGated() {
		t.Fatal("seal finished although its barrier is still held")
	}
	seam.armed.Store(false)
	seam.open()
	cluster.awaitGeneration(leader, before+1)
	if cluster.termChanges != 0 {
		t.Fatalf("maintenance caused %d term changes", cluster.termChanges)
	}
}

// TestWALMaintenanceSettleOffLaneKeepsLeadership blocks the settlement inside
// the WAL store's activation fence (store lock held, store non-serving). The
// lane must keep stepping and heartbeating from its frozen view of the log.
func TestWALMaintenanceSettleOffLaneKeepsLeadership(t *testing.T) {
	cluster := newLiveCluster(t, 121)
	leader := cluster.elect()
	before := generationNumber(t, leader)
	seam := newBlockingSeam(cluster.lane, leader)
	previous := walGenerationSettleHook
	walGenerationSettleHook = func() error {
		seam.hit()
		return nil
	}
	t.Cleanup(func() {
		seam.open()
		cluster.stopMaintenance()
		walGenerationSettleHook = previous
	})
	// The settlement seam is process-wide, so only the leader maintains.
	cluster.configureMaintenance(3, leader)
	cluster.awaitWorker(seam)
	if !leader.runtime.walFrozen || !leader.runtime.node.StorageFrozen() || !leader.runtime.ApplyGated() {
		t.Fatal("settlement window is not closed while the store is fenced")
	}
	if _, err := leader.runtime.SnapshotBaseCertificate(); !errors.Is(err, raftstore.ErrGenerationActivationPending) {
		t.Fatalf("store observed mid-activation: %v", err)
	}
	cluster.assertLaneLive(leader, leader, 10)
	seam.armed.Store(false)
	seam.open()
	cluster.awaitGeneration(leader, before+1)
	if cluster.termChanges != 0 {
		t.Fatalf("maintenance caused %d term changes", cluster.termChanges)
	}
}

// TestWALMaintenanceDiscardsCandidateWhenAuthorityMoves transfers leadership
// while the old leader's seal is blocked. The worker's result is then stale: the
// owner-lane barrier discards it, nothing is selected, and the next cadence
// commits exactly one new generation.
func TestWALMaintenanceDiscardsCandidateWhenAuthorityMoves(t *testing.T) {
	cluster := newLiveCluster(t, 122)
	leader := cluster.elect()
	cluster.configureMaintenance(3)
	before := generationNumber(t, leader)
	seam := newBlockingSeam(cluster.lane, leader)
	leader.fixture.apply.SetCheckpointCertificateSyncForTesting(func(file *os.File) error {
		seam.hit()
		return file.Sync()
	})
	t.Cleanup(func() {
		seam.open()
		leader.fixture.apply.SetCheckpointCertificateSyncForTesting(nil)
	})
	cluster.awaitWorker(seam)
	successor := cluster.members[1]
	if successor == leader {
		successor = cluster.members[2]
	}
	guard, err := leader.runtime.PrepareLeaderTransfer(successor.id)
	if err != nil {
		t.Fatal(err)
	}
	// The seal can block before the successor has acknowledged the latest
	// commit. Deliver pending responses until the transfer proof is current.
	for range raftmodel.ElectionTick {
		cluster.drain(leader)
		if !errors.Is(leader.runtime.CheckLeaderTransferReady(guard), ErrLeaderTransferTargetUnproven) {
			break
		}
		cluster.round()
	}
	if err := leader.runtime.TransferLeader(guard); err != nil {
		t.Fatalf("leader transfer while the seal is blocked: %v", err)
	}
	for range 4 * raftmodel.ElectionTick {
		cluster.round()
	}
	if now := cluster.leader(); now == nil || now == leader {
		t.Fatal("leader transfer did not move leadership off the blocked member")
	}
	injected := cluster.termChanges
	seam.armed.Store(false)
	seam.open()
	deadline := time.Now().Add(testAsyncDeadline)
	for leader.runtime.walGeneration.state == walGenBuilding && time.Now().Before(deadline) {
		cluster.round()
	}
	if leader.runtime.walGeneration.discarded != 1 {
		t.Fatalf("stale candidate discarded %d times", leader.runtime.walGeneration.discarded)
	}
	if got := generationNumber(t, leader); got != before {
		t.Fatalf("stale candidate was selected: generation %d -> %d", before, got)
	}
	cluster.awaitGeneration(leader, before+1)
	if got := generationNumber(t, leader); got != before+1 {
		t.Fatalf("generation advanced %d -> %d, want exactly one", before, got)
	}
	if cluster.termChanges != injected {
		t.Fatalf("maintenance caused %d term changes beyond the injected transfer", cluster.termChanges-injected)
	}
}

// reopenMember simulates a process crash at the current durable state: the
// Runtime is closed without the lane consuming anything further, then the WAL
// and SQL store are reopened through the production restart path.
func reopenMember(t *testing.T, m *liveMember) (*raftstore.Store, uint64) {
	t.Helper()
	if err := m.runtime.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	f := m.fixture
	wal, err := raftstore.Open(f.walPath, f.walID, testTopologyRecoveryEpoch, f.walKey, f.options)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	t.Cleanup(func() { _ = wal.Close() })
	database, apply, err := OpenBoundSQLWithApplyRecoveringGeneration(
		f.sqlPath, wal, testAuthorityProfile(), f.base, f.applyID,
	)
	if err != nil {
		t.Fatalf("recovering open: %v", err)
	}
	applied := apply.Applied()
	t.Cleanup(func() { _ = apply.Close(); _ = database.Close() })
	if _, _, err := wal.InitialState(); err != nil {
		t.Fatalf("recovered WAL is not serving: %v", err)
	}
	return wal, applied
}

func recoveredGeneration(t *testing.T, wal *raftstore.Store) uint64 {
	t.Helper()
	info, err := wal.GenerationInfo()
	if errors.Is(err, raftstore.ErrGenerationCandidate) || errors.Is(err, raftstore.ErrGenerationSource) {
		return 0
	}
	if err != nil {
		t.Fatalf("generation info: %v", err)
	}
	return info.Generation
}

// awaitSettlementDone runs rounds until the settlement worker has published
// its completion, without letting the lane consume it.
func awaitSettlementDone(t *testing.T, cluster *liveCluster, m *liveMember) {
	t.Helper()
	deadline := time.Now().Add(testAsyncDeadline)
	for m.runtime.walGeneration.state != walGenSettling && time.Now().Before(deadline) {
		cluster.round()
	}
	if m.runtime.walGeneration.state != walGenSettling {
		t.Fatalf("settlement never started: state=%d", m.runtime.walGeneration.state)
	}
	for len(m.runtime.walGeneration.settled) == 0 && time.Now().Before(deadline) {
		goruntime.Gosched()
	}
	if len(m.runtime.walGeneration.settled) == 0 {
		t.Fatal("settlement worker did not finish")
	}
}

// TestWALMaintenanceCrashAfterWorkerSettlement crashes after the worker made
// the new generation durable and active but before the lane observed it. The
// restart must recover exactly the new generation with the applied cut intact.
func TestWALMaintenanceCrashAfterWorkerSettlement(t *testing.T) {
	cluster := newLiveClusterOf(t, 126, 1)
	m := cluster.elect()
	cluster.configureMaintenance(2)
	before := generationNumber(t, m)
	applied := m.fixture.apply.Applied()
	awaitSettlementDone(t, cluster, m)
	if !m.runtime.walFrozen || !m.runtime.ApplyGated() {
		t.Fatal("settlement window not closed while the worker owned the store")
	}
	wal, recoveredApplied := reopenMember(t, m)
	if got := recoveredGeneration(t, wal); got != before+1 {
		t.Fatalf("recovered generation %d, want exactly %d", got, before+1)
	}
	if recoveredApplied < applied {
		t.Fatalf("recovered applied %d below %d", recoveredApplied, applied)
	}
}

// TestWALMaintenanceCrashWithDurableUnsettledSelection fails the settlement
// after the selection became durable. The lane keeps the settlement window
// closed (the store is fenced) while still ticking; a crash there must recover
// exactly the selected generation through the restart path.
func TestWALMaintenanceCrashWithDurableUnsettledSelection(t *testing.T) {
	cluster := newLiveClusterOf(t, 127, 1)
	m := cluster.elect()
	previous := walGenerationSettleHook
	injected := errors.New("injected settlement failure")
	walGenerationSettleHook = func() error { return injected }
	t.Cleanup(func() {
		cluster.stopMaintenance()
		walGenerationSettleHook = previous
	})
	cluster.configureMaintenance(2)
	before := generationNumber(t, m)
	applied := m.fixture.apply.Applied()
	deadline := time.Now().Add(testAsyncDeadline)
	for m.runtime.walGeneration.state != walGenActivationPending && time.Now().Before(deadline) {
		cluster.round()
	}
	if m.runtime.walGeneration.state != walGenActivationPending {
		t.Fatalf("failed settlement did not leave a durable pending selection: state=%d", m.runtime.walGeneration.state)
	}
	if !m.runtime.walFrozen || !m.runtime.node.StorageFrozen() || !m.runtime.ApplyGated() {
		t.Fatal("pending selection reopened the lane onto a fenced store")
	}
	for range 3 * raftmodel.ElectionTick {
		cluster.round()
	}
	if cluster.termChanges != 0 || cluster.leader() != m {
		t.Fatalf("pending settlement disturbed leadership: %d term changes", cluster.termChanges)
	}
	cluster.stopMaintenance()
	wal, recoveredApplied := reopenMember(t, m)
	if got := recoveredGeneration(t, wal); got != before+1 {
		t.Fatalf("recovered generation %d, want exactly %d", got, before+1)
	}
	if recoveredApplied < applied {
		t.Fatalf("recovered applied %d below %d", recoveredApplied, applied)
	}
}

// TestWALMaintenanceWorkerPanicIsStickyAndReopensGate panics inside the
// capture worker. The gate must reopen and the Runtime must fail terminally.
func TestWALMaintenanceWorkerPanicIsStickyAndReopensGate(t *testing.T) {
	cluster := newLiveClusterOf(t, 128, 1)
	m := cluster.elect()
	previous := walGenerationCapture
	walGenerationCapture = func(*clusterdriver.ReplicatedApply, clusterdriver.WALBaseCaptureOptions) (*clusterdriver.WALBasePreparation, error) {
		panic("injected capture panic")
	}
	t.Cleanup(func() {
		cluster.stopMaintenance()
		walGenerationCapture = previous
	})
	cluster.configureMaintenance(1)
	deadline := time.Now().Add(testAsyncDeadline)
	for m.runtime.Failure() == nil && time.Now().Before(deadline) {
		m.laneRoundUntilFailure(cluster)
	}
	if err := m.runtime.Failure(); !errors.Is(err, ErrWALMaintenancePanic) {
		t.Fatalf("worker panic was not a sticky failure: %v", err)
	}
	if m.runtime.ApplyGated() {
		t.Fatal("apply gate stayed closed after the worker exited")
	}
}

// laneRoundUntilFailure is one single-member lane round that tolerates the
// terminal failure the panic test expects.
func (m *liveMember) laneRoundUntilFailure(c *liveCluster) {
	for {
		result, err := m.runtime.DriveReady(&m.workspace, c.send, settleTestApplied)
		if err != nil || !result.Progressed() {
			break
		}
	}
	m.inbox = nil
	if m.runtime.Tick() != nil {
		return
	}
	if p := m.runtime.pipelined; p != nil && p.appendOutstanding != 0 {
		<-m.wake
	}
}
