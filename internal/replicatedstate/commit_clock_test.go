package replicatedstate

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

func absoluteStamp(wall int64, logical int32) raftmodel.EntryStamp {
	return raftmodel.EntryStamp{Form: raftmodel.EntryStampAbsolute, Wall: wall, Logical: logical}
}

func stampedMeta(index uint64, stamp raftmodel.EntryStamp) raftmodel.ApplyMeta {
	meta := normalMeta(index)
	meta.Stamp = stamp
	return meta
}

func requireCommitClock(t *testing.T, machine *Machine, want hlc.Timestamp) {
	t.Helper()
	if got := machine.CommitClock(); got != want || machine.state.CommitClock != want ||
		machine.Published().CommitClock != want {
		t.Fatalf("commit clock = %s (state %s), want %s", got, machine.state.CommitClock, want)
	}
}

// TestMachineCommitClockRuleForEveryEntryKind drives each entry kind that
// reaches apply and checks ts = max(stamp, clock.Next()) after each one.
func TestMachineCommitClockRuleForEveryEntryKind(t *testing.T) {
	fixture := newMachineFixture(t)
	machine := fixture.machine
	if _, err := machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, machine, hlc.Timestamp{})

	// Raft's empty leader entry carries no stamp: one logical tick.
	if _, err := machine.ApplyNormal(normalMeta(2), nil); err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, machine, hlc.Timestamp{Logical: 1})

	// A configuration entry carries no stamp either.
	if _, err := machine.ApplyConfiguration(raftmodel.ApplyMeta{Index: 3, Term: 2, Type: pb.EntryConfChange},
		&pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, machine, hlc.Timestamp{Logical: 2})

	// A session-open control command adopts a stamp above the clock.
	open := commandValue(fixture.binding, 1)
	open.ReplicaSetVersion = 3
	openCommand := sessionOpenFor(open)
	openEncoded := encodeCommand(t, openCommand)
	if _, err := machine.ApplyNormal(stampedMeta(4, absoluteStamp(5_000, 0)), openEncoded); err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, machine, hlc.Timestamp{WallTime: 5_000})

	// A data command with a stale stamp cannot regress the clock.
	open.ClientEpoch = 4
	put := open
	put.ClientSequence = 2
	put.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: []byte("k"), Value: []byte(`{"n":1}`),
	}}}}
	putEncoded := encodeCommand(t, put)
	if _, err := machine.ApplyNormal(stampedMeta(5, absoluteStamp(4_000, 9)), putEncoded); err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, machine, hlc.Timestamp{WallTime: 5_000, Logical: 1})

	// A delta stamp resolves against the clock the entry applies on.
	if _, err := machine.ApplyNormal(stampedMeta(6,
		raftmodel.EntryStamp{Form: raftmodel.EntryStampDelta, Wall: 250}), nil); err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, machine, hlc.Timestamp{WallTime: 5_250})

	// An applied ownership transition, then a refused duplicate of it.
	transition, err := AppendOwnershipTransition(nil, testOwnershipTransition(fixture.binding, 3))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(stampedMeta(7, absoluteStamp(6_000, 3)), transition); err != nil {
		t.Fatal(err)
	}
	if machine.state.LastKind != RecordOwnership {
		t.Fatalf("ownership kind = %d", machine.state.LastKind)
	}
	requireCommitClock(t, machine, hlc.Timestamp{WallTime: 6_000, Logical: 3})
	if _, err := machine.ApplyNormal(stampedMeta(8,
		raftmodel.EntryStamp{Form: raftmodel.EntryStampDelta, Logical: 1}), transition); err != nil {
		t.Fatal(err)
	}
	if machine.state.LastKind != RecordTransitionRefused {
		t.Fatalf("refused kind = %d", machine.state.LastKind)
	}
	requireCommitClock(t, machine, hlc.Timestamp{WallTime: 6_000, Logical: 4})

	// An exact replay of the published entry leaves the clock alone.
	if _, err := machine.ApplyNormal(stampedMeta(8,
		raftmodel.EntryStamp{Form: raftmodel.EntryStampDelta, Logical: 1}), transition); err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, machine, hlc.Timestamp{WallTime: 6_000, Logical: 4})

	// The clock is durable state: a reopen publishes the same value.
	reopened, err := Open(
		fixture.binding, fixture.bootstrap, fixture.system,
		UserCollection{Name: "docs", Target: fixture.user}, fixture.log, machine.options,
	)
	if err != nil {
		t.Fatal(err)
	}
	requireCommitClock(t, reopened, hlc.Timestamp{WallTime: 6_000, Logical: 4})
}

func TestMachineCommitClockRefusesUnresolvableStamp(t *testing.T) {
	fixture := newMachineFixture(t)
	machine := fixture.machine
	if _, err := machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(stampedMeta(2, absoluteStamp(math.MaxInt64-1, 0)), nil); err != nil {
		t.Fatal(err)
	}
	overflow := raftmodel.EntryStamp{Form: raftmodel.EntryStampDelta, Wall: 2}
	if _, err := machine.ApplyNormal(stampedMeta(3, overflow), nil); !errors.Is(err, ErrApplySequence) {
		t.Fatalf("overflowing delta stamp error = %v", err)
	}
	if _, err := machine.ApplyNormal(normalMeta(3), nil); !errors.Is(err, ErrApplyPoisoned) {
		t.Fatalf("apply after refused stamp error = %v, want poisoned", err)
	}
}

func TestMachineCommitClockBatchMatchesSingles(t *testing.T) {
	stamps := []raftmodel.EntryStamp{
		absoluteStamp(9_000, 2),
		{Form: raftmodel.EntryStampDelta, Logical: 1},
		absoluteStamp(100, 0),
		{Form: raftmodel.EntryStampDelta, Wall: 40, Logical: 5},
	}
	run := func(batch bool) hlc.Timestamp {
		fixture := newMachineFixture(t)
		if batch {
			// Only a checkpoint-group machine takes the batched apply path.
			fixture = newNormalBatchFixture(t, 0, 8).machineFixture
		}
		machine := fixture.machine
		if _, err := machine.InstallSnapshot(fixture.bootstrap); err != nil {
			t.Fatal(err)
		}
		commands := openDistinctBatchSessions(t, machine, fixture.binding, 2, len(stamps))
		entries := make([]raftmodel.NormalApply, len(stamps))
		for index, stamp := range stamps {
			commands[index].Batches[0].Mutations = []replication.Mutation{{
				Kind: replication.MutationPut, Key: []byte{'k', byte(index)}, Value: []byte(`{"n":1}`),
			}}
			entries[index] = raftmodel.NormalApply{
				Meta: stampedMeta(uint64(index)+6, stamp), Data: encodeCommand(t, commands[index]),
			}
		}
		if batch {
			applied, _, err := machine.ApplyNormalBatch(entries, normalBatchWitnesses(entries))
			if err != nil || applied != len(entries) {
				t.Fatalf("batch applied %d, %v", applied, err)
			}
		} else {
			for _, entry := range entries {
				if _, err := machine.ApplyNormal(entry.Meta, entry.Data); err != nil {
					t.Fatal(err)
				}
			}
		}
		return machine.CommitClock()
	}
	single, batched := run(false), run(true)
	want := hlc.Timestamp{WallTime: 9_040, Logical: 5}
	if single != want || batched != want {
		t.Fatalf("single %s batch %s, want %s", single, batched, want)
	}
}

func TestStateCommitClockIsAuthenticatedState(t *testing.T) {
	state := codecState()
	state.Applied, state.LastKind = 2, RecordNormal
	state.CommitClock = hlc.Timestamp{WallTime: 1_798_000_000_000_000_000, Logical: 7}
	encoded, err := AppendState(nil, state)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := OpenState(encoded)
	if err != nil || decoded.CommitClock != state.CommitClock || !equalState(decoded, state) {
		t.Fatalf("round trip = %s, %v", decoded.CommitClock, err)
	}
	advanced := state
	advanced.CommitClock = state.CommitClock.Next()
	other, err := AppendState(nil, advanced)
	if err != nil || bytes.Equal(other, encoded) || equalState(advanced, state) {
		t.Fatal("commit clock is not part of the sealed state")
	}
	tampered := bytes.Clone(encoded)
	tampered[400] ^= 1
	if _, err := OpenState(tampered); !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("tampered commit clock accepted: %v", err)
	}
	for name, mutate := range map[string]func(*State){
		"negative logical":         func(s *State) { s.CommitClock.Logical = -1 },
		"zero after an apply":      func(s *State) { s.CommitClock = hlc.Timestamp{} },
		"clock at static snapshot": func(s *State) { s.Applied, s.LastKind = 1, RecordStaticSnapshot },
	} {
		bad := state
		mutate(&bad)
		if _, err := AppendState(nil, bad); !errors.Is(err, ErrStateCorrupt) {
			t.Errorf("%s: AppendState error = %v", name, err)
		}
	}
	padded := bytes.Clone(encoded)
	padded[412] = 1
	sealRecord(padded, stateChecksumDomain)
	if _, err := OpenState(padded); !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("nonzero commit-clock padding accepted: %v", err)
	}
}

func TestCommitClockApplyAllocatesNothing(t *testing.T) {
	prev := hlc.Timestamp{WallTime: 1_798_000_000_000_000_000, Logical: 3}
	meta := stampedMeta(9, raftmodel.EntryStamp{Form: raftmodel.EntryStampDelta, Wall: 10_000})
	var next hlc.Timestamp
	if allocs := testing.AllocsPerRun(1000, func() {
		next = entryCommitClock(prev, meta)
	}); allocs != 0 || !prev.Less(next) {
		t.Fatalf("entryCommitClock allocated %.1f times, advanced to %s", allocs, next)
	}
}
