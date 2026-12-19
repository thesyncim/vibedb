package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

type rf3BackupTestValidator struct{}

func (rf3BackupTestValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func (rf3BackupTestValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

// rf3BackupTestGroup is one hosted group: a real replicated state machine
// whose commit clock advances by stamped no-op entries, served by a fake
// owner that reports the machine's own published clocks.
type rf3BackupTestGroup struct {
	group   raftmember.GroupKey
	member  uint64
	machine *replicatedstate.Machine
	index   uint64
	// closedLag holds the owner-reported closed timestamp behind the
	// machine's when set, to exercise the closure wait.
	closedLag bool
	nudges    int
	// nudgeTo, when set, is the clock the leader's stale-read tick applies.
	nudgeTo hlc.Timestamp
	t       *testing.T
}

func newRF3BackupTestGroup(t *testing.T, clock hlc.Timestamp) *rf3BackupTestGroup {
	t.Helper()
	return newRF3BackupTestGroupWithID(t, clock, 30)
}

// newRF3BackupTestGroupWithID hosts a group whose shard and group identities
// derive from seed, so several can share one backup service.
func newRF3BackupTestGroupWithID(t *testing.T, clock hlc.Timestamp, seed byte) *rf3BackupTestGroup {
	t.Helper()
	dir := t.TempDir()
	id := func(seed byte) replication.ID128 {
		var out replication.ID128
		for i := range out {
			out[i] = seed + byte(i)
		}
		return out
	}
	binding := replicatedstate.Binding{
		ClusterID: id(1), ClusterIncarnation: id(2), TopologyRecoveryEpoch: 3,
		Distribution: "data", Shard: "left", AllocationGeneration: 11,
		ShardIncarnation: id(seed), GroupID: id(seed + 10),
		ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 13, SchemaGeneration: 1,
		RoutingVersion: 9, RouteGeneration: 9,
		OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	const member = 1
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("static-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{member}},
		},
	}
	open := func(name string) *os.File {
		file, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		return file
	}
	sysFile, userFile := open("system.vdb"), open("user.vdb")
	sysTable, err := durable.Create(sysFile, durable.Options{OpaqueValues: true, MaxBatchDocuments: 64})
	if err != nil {
		t.Fatal(err)
	}
	userTable, err := durable.Create(userFile, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	txnLog, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	limits := func(table *durable.Table) replicatedstate.TableLimits {
		return replicatedstate.TableLimits{
			MaxDocumentBytes: table.MaxDocumentBytes(), MaxKeyBytes: table.MaxKeyBytes(),
			MaxBatchBytes: table.MaxBatchBytes(), MaxDistinctMutations: table.MaxBatchDocuments(),
		}
	}
	machine, err := replicatedstate.Open(binding, bootstrap,
		replicatedstate.TableTarget{Table: sysTable, Limits: limits(sysTable), Validation: replicatedstate.ValidationOpaqueBinary},
		replicatedstate.UserTable{Name: "docs", Target: replicatedstate.TableTarget{
			Table: userTable, Limits: limits(userTable),
			Validation:       replicatedstate.ValidationDeterministicMutation,
			ValidationDigest: [32]byte{1, 3, 3, 7}, Validator: rf3BackupTestValidator{},
		}},
		txnLog,
		replicatedstate.Options{MaxSessions: 4, RetryWindow: 4, TxnLimits: durable.TxnLimits{
			MaxTables: 4, MaxDocuments: replicatedstate.MaxDistinctMutations + 16, MaxBytes: 64 << 20,
		}},
	)
	if err != nil {
		t.Fatalf("replicatedstate.Open: %v", err)
	}
	t.Cleanup(func() {
		_ = txnLog.Close()
		_ = sysTable.Close()
		_ = userTable.Close()
		_ = sysFile.Close()
		_ = userFile.Close()
	})
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	g := &rf3BackupTestGroup{
		group: raftmember.GroupKey{
			ClusterID: [16]byte(binding.ClusterID), ClusterIncarnation: [16]byte(binding.ClusterIncarnation),
			TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
			ShardIncarnation:      [16]byte(binding.ShardIncarnation), GroupID: [16]byte(binding.GroupID),
		},
		member: member, machine: machine, index: 1, t: t,
	}
	g.tick(t, clock)
	return g
}

// tick applies one stamped no-op entry, advancing the commit clock to clock.
func (g *rf3BackupTestGroup) tick(t *testing.T, clock hlc.Timestamp) {
	t.Helper()
	g.index++
	if _, err := g.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: g.index, Term: 2, Type: pb.EntryNormal,
		Stamp: raftmodel.EntryStamp{Wall: clock.WallTime, Logical: clock.Logical, Form: raftmodel.EntryStampAbsolute},
	}, nil); err != nil {
		t.Fatalf("ApplyNormal clock tick: %v", err)
	}
}

func (g *rf3BackupTestGroup) state() raftservice.ServingState {
	closed := g.machine.ClosedTimestamp()
	if g.closedLag {
		closed = hlc.Timestamp{}
	}
	return raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{Group: g.group, MemberID: g.member, AllocationGeneration: 11},
		Status: raftmember.RuntimeStatus{
			MemberID: g.member, LeaderID: g.member, Term: 2, Commit: g.index, Applied: g.index,
			CommitClock: g.machine.CommitClock(), ClosedTimestamp: closed,
		},
	}
}

func (g *rf3BackupTestGroup) Probe(_ context.Context, group raftmember.GroupKey) (raftservice.ServingState, error) {
	if group != g.group {
		return raftservice.ServingState{}, raftservice.ErrInvalidOwner
	}
	return g.state(), nil
}

func (g *rf3BackupTestGroup) NudgeClosedTimestamp(context.Context, raftservice.ServingState) {
	g.nudges++
	if !g.nudgeTo.IsEmpty() && g.machine.CommitClock().Less(g.nudgeTo) {
		g.tick(g.t, g.nudgeTo)
	}
}

func (g *rf3BackupTestGroup) ReadLinearizableSnapshot(
	context.Context, raftservice.LinearizableSnapshotRequest,
) (*raftservice.LinearizableSnapshotCut, error) {
	return nil, errors.New("unexpected latest-state backup read")
}

func (g *rf3BackupTestGroup) ReadSnapshot(
	context.Context, raftservice.ServingState,
) (*replicatedstate.ReadSnapshot, func() error, error) {
	snapshot, err := g.machine.Snapshot("docs")
	if err != nil {
		return nil, nil, err
	}
	return snapshot, snapshot.Close, nil
}

func (g *rf3BackupTestGroup) history(group raftmember.GroupKey) rf3BackupHistory {
	if group != g.group {
		return nil
	}
	return g.machine
}

func (g *rf3BackupTestGroup) request(at hlc.Timestamp) clusterbackupservice.AsOfSnapshotRequest {
	return clusterbackupservice.AsOfSnapshotRequest{
		Fence:             g.state().Fence(),
		Capability:        serviceauthz.CapabilityBackup,
		SnapshotTimestamp: at,
	}
}

func rf3BackupTS(wall int64) hlc.Timestamp { return hlc.Timestamp{WallTime: wall} }

func TestRF3BackupClockReaderArmsTheWindowAndReportsItsFloor(t *testing.T) {
	g := newRF3BackupTestGroup(t, rf3BackupTS(1_000))
	read := readRF3BackupClock(g.history)

	if _, armed := g.machine.AsOfFloor(); armed {
		t.Fatal("window armed before the first clock probe")
	}
	result, err := read(context.Background(), g.group, g.state())
	if err != nil {
		t.Fatal(err)
	}
	if !result.Valid() || !result.AsOfArmed || result.AsOfFloor != rf3BackupTS(1_000) ||
		result.CommitClock != rf3BackupTS(1_000) || result.ClosedTimestamp != g.machine.ClosedTimestamp() {
		t.Fatalf("first probe = %+v, want armed at the commit clock 1000", result)
	}
	if floor, armed := g.machine.AsOfFloor(); !armed || floor != rf3BackupTS(1_000) {
		t.Fatalf("machine window floor=%v armed=%t after probe", floor, armed)
	}

	// A later probe reports the window's retained floor, not the new clock.
	g.tick(t, rf3BackupTS(2_000))
	result, err = read(context.Background(), g.group, g.state())
	if err != nil {
		t.Fatal(err)
	}
	if !result.AsOfArmed || result.AsOfFloor != rf3BackupTS(1_000) || result.CommitClock != rf3BackupTS(2_000) {
		t.Fatalf("second probe = %+v, want floor 1000 under commit clock 2000", result)
	}

	// A group this node does not host reports its clocks with no window.
	other := raftmember.GroupKey{GroupID: [16]byte{0xee}}
	state := g.state()
	result, err = read(context.Background(), other, state)
	if err != nil {
		t.Fatal(err)
	}
	if result.AsOfArmed || !result.AsOfFloor.IsEmpty() || result.CommitClock != state.Status.CommitClock || !result.Valid() {
		t.Fatalf("unhosted probe = %+v, want clocks without a window", result)
	}
	// The production constructor tolerates an activator without the group.
	if result, err := rf3BackupClockReader(&rf3SchemaActivator{})(context.Background(), g.group, state); err != nil || result.AsOfArmed {
		t.Fatalf("empty activator probe = %+v, %v", result, err)
	}
}

func TestRF3BackupAsOfSnapshotReaderCutsAtTheRequestedTimestamp(t *testing.T) {
	g := newRF3BackupTestGroup(t, rf3BackupTS(1_000))
	read := readRF3BackupAsOfSnapshot(g, g.history)
	ctx := context.Background()

	// Exactly at the commit clock: the latest snapshot is the cut; no history.
	cut, err := read(ctx, g.request(rf3BackupTS(1_000)))
	if err != nil {
		t.Fatalf("read at commit clock: %v", err)
	}
	if cut.Snapshot == nil || cut.AsOf != nil || cut.CutTimestamp != rf3BackupTS(1_000) {
		t.Fatalf("cut at commit clock = %+v", cut)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}

	// Arm at 1000, advance to 3000, cut at 2000: rewound through the window.
	if _, err := g.machine.ArmAsOf(); err != nil {
		t.Fatal(err)
	}
	g.tick(t, rf3BackupTS(3_000))
	cut, err = read(ctx, g.request(rf3BackupTS(2_000)))
	if err != nil {
		t.Fatalf("read inside the window: %v", err)
	}
	if cut.Snapshot == nil || cut.AsOf == nil || cut.CutTimestamp != rf3BackupTS(3_000) {
		t.Fatalf("cut inside the window = %+v", cut)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}

	// Below the floor: refused with the floor, never latest state.
	_, err = read(ctx, g.request(rf3BackupTS(500)))
	var unavailable *replicatedstate.AsOfHistoryUnavailableError
	if !errors.As(err, &unavailable) || unavailable.Floor != rf3BackupTS(1_000) || unavailable.Requested != rf3BackupTS(500) {
		t.Fatalf("read below the floor = %v, want history unavailable at floor 1000", err)
	}

	// Above the closed timestamp: refused as not closed after nudging.
	_, err = read(ctx, g.request(rf3BackupTS(9_000)))
	if !errors.Is(err, replicatedstate.ErrAsOfNotClosed) || g.nudges == 0 {
		t.Fatalf("read above closed = %v nudges=%d, want not closed after a nudge", err, g.nudges)
	}

	// Malformed requests and unhosted groups fail closed.
	bad := g.request(rf3BackupTS(2_000))
	bad.Capability = serviceauthz.CapabilityDataRead
	if _, err := read(ctx, bad); !errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) {
		t.Fatalf("wrong capability = %v", err)
	}
	if _, err := read(ctx, g.request(hlc.Timestamp{})); !errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) {
		t.Fatalf("empty timestamp = %v", err)
	}
	unhosted := g.request(rf3BackupTS(2_000))
	unhosted.Fence.Group = raftmember.GroupKey{GroupID: [16]byte{0xee}}
	if _, err := read(ctx, unhosted); !errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) {
		t.Fatalf("unhosted group = %v", err)
	}
	if _, err := rf3BackupAsOfSnapshotReader(nil, nil)(ctx, g.request(rf3BackupTS(2_000))); !errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) {
		t.Fatalf("unwired reader = %v", err)
	}
}

func TestRF3BackupAsOfSnapshotReaderWaitsForAnIdleGroupToClose(t *testing.T) {
	g := newRF3BackupTestGroup(t, rf3BackupTS(1_000))
	g.closedLag = true
	read := readRF3BackupAsOfSnapshot(g, g.history)
	_, err := read(context.Background(), g.request(rf3BackupTS(1_000)))
	if !errors.Is(err, replicatedstate.ErrAsOfNotClosed) || g.nudges == 0 {
		t.Fatalf("lagging closed timestamp = %v nudges=%d, want not closed after nudges", err, g.nudges)
	}
}

// rf3BackupRefusingHistory refuses to arm (a closed or not yet activated
// apply) while still reporting an already armed window.
type rf3BackupRefusingHistory struct {
	floor hlc.Timestamp
	armed bool
}

func (h rf3BackupRefusingHistory) ArmAsOf() (hlc.Timestamp, error) {
	return hlc.Timestamp{}, replicatedstate.ErrReadBehind
}

func (h rf3BackupRefusingHistory) AsOfFloor() (hlc.Timestamp, bool) { return h.floor, h.armed }

func (h rf3BackupRefusingHistory) DataReadCutAsOfInto(
	[]replication.RelationID, hlc.Timestamp, uint64, *replicatedstate.AsOfReadCut,
) error {
	return replicatedstate.ErrReadBehind
}

func TestRF3BackupClockReaderReportsAnArmedWindowWhenArmingFails(t *testing.T) {
	state := raftservice.ServingState{Status: raftmember.RuntimeStatus{
		CommitClock: rf3BackupTS(5_000), ClosedTimestamp: rf3BackupTS(4_000),
	}}
	for _, history := range []rf3BackupRefusingHistory{
		{floor: rf3BackupTS(1_000), armed: true},
		{},
	} {
		read := readRF3BackupClock(func(raftmember.GroupKey) rf3BackupHistory { return history })
		result, err := read(context.Background(), raftmember.GroupKey{}, state)
		if err != nil || !result.Valid() || result.AsOfArmed != history.armed || result.AsOfFloor != history.floor ||
			result.CommitClock != rf3BackupTS(5_000) || result.ClosedTimestamp != rf3BackupTS(4_000) {
			t.Fatalf("probe with %+v = %+v, %v", history, result, err)
		}
	}
}
