package replicatedstate

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

// A membership-stable data command stays admissible across a membership
// change that happened after its session opened, while every logical fence
// still refuses it; an exact-membership data command is stale after the same
// change. Replay keeps the exact command and completion.
func TestMembershipStableDataCommandSurvivesMembershipChangeButNotLogicalFences(t *testing.T) {
	classes := []struct {
		name   string
		class  replication.CommandAuthorityClass
		stable bool
	}{
		{"exact-data", replication.CommandAuthorityData, false},
		{"stable-data", replication.CommandAuthorityMembershipStableData, true},
	}
	fences := []struct {
		name            string
		change          func(*replication.Command)
		logicalMismatch bool
	}{
		{"older-membership", func(*replication.Command) {}, false},
		{"future-membership", func(c *replication.Command) { c.ReplicaSetVersion = 4 }, true},
		{"policy", func(c *replication.Command) { c.ActivePolicyGeneration++ }, true},
		{"protection", func(c *replication.Command) { c.ProtectionEpoch++ }, true},
		{"ownership", func(c *replication.Command) { c.OwnershipEpoch++ }, true},
		{"schema", func(c *replication.Command) { c.SchemaGeneration++ }, true},
		{"routing", func(c *replication.Command) { c.RoutingVersion++ }, true},
		{"route-generation", func(c *replication.Command) { c.RouteGeneration++ }, true},
	}
	for _, class := range classes {
		for _, fence := range fences {
			t.Run(class.name+"/"+fence.name, func(t *testing.T) {
				f := newMachineFixture(t)
				if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
					t.Fatal(err)
				}
				request := commandValue(f.binding, 1)
				request.AuthorityClass = class.class
				// Open precedes the configuration change. Replay must retain
				// the original epoch and authority class across the change.
				_, _, epoch := applySessionOpen(t, f.machine, 2, request)
				request.ClientEpoch = epoch
				fence.change(&request)
				encoded := encodeCommand(t, request)
				exact := bytes.Clone(encoded)
				if _, err := f.machine.ApplyConfiguration(raftmodel.ApplyMeta{Index: 3, Term: 2, Type: pb.EntryConfChange},
					&pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}); err != nil {
					t.Fatal(err)
				}
				want := uint32(ResultStaleFence)
				if class.stable && !fence.logicalMismatch {
					want = ResultApplied
				}
				admitErr := f.machine.AdmitCommand(encoded)
				if want == ResultApplied && admitErr != nil || want == ResultStaleFence && !errors.Is(admitErr, ErrStaleCommand) {
					t.Fatalf("admission=%v want result=%d", admitErr, want)
				}
				if _, err := f.machine.ApplyNormal(normalMeta(4), encoded); err != nil {
					t.Fatal(err)
				}
				first, err := f.machine.LookupCompletion(encoded)
				if err != nil {
					t.Fatal(err)
				}
				completion, err := replication.OpenCompletion(first.Bytes)
				if err != nil || completion.ResultCode != want {
					t.Fatalf("result=%d want=%d err=%v", completion.ResultCode, want, err)
				}
				reopened, err := Open(f.binding, f.bootstrap, f.system, UserCollection{Name: "docs", Target: f.user}, f.log, f.machine.options)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = reopened.ApplyNormal(normalMeta(5), encoded); err != nil {
					t.Fatal(err)
				}
				retry, err := reopened.LookupCompletion(encoded)
				if err != nil || !bytes.Equal(first.Bytes, retry.Bytes) || !bytes.Equal(exact, encoded) {
					t.Fatalf("exact command/completion changed: %v", err)
				}
			})
		}
	}
}
