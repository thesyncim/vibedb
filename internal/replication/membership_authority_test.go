package replication

import (
	"bytes"
	"testing"
)

func TestMembershipStableAuthorityHasDistinctBoundedWireIdentity(t *testing.T) {
	command := testCommand()
	exact := encodeCommand(t, command)
	command.AuthorityClass = CommandAuthorityMembershipStableData
	encoded := encodeCommand(t, command)
	if len(encoded) != len(exact) || bytes.Equal(encoded, exact) {
		t.Fatal("stable authority must be a distinct identity without larger commands")
	}
	view, err := OpenCommand(encoded)
	if err != nil || view.AuthorityClass != CommandAuthorityMembershipStableData {
		t.Fatalf("stable authority round trip: %v", err)
	}
	if allocations := testing.AllocsPerRun(100, func() {
		if _, err := OpenCommand(encoded); err != nil {
			panic(err)
		}
	}); allocations != 0 {
		t.Fatalf("command decode allocations=%g", allocations)
	}
}

func TestCommandMembershipMatchesRequiresExplicitStableAuthority(t *testing.T) {
	for _, class := range []CommandAuthorityClass{
		CommandAuthorityData, CommandAuthorityTopology, CommandAuthorityRequestLedger,
		CommandAuthorityExecutionPin, CommandAuthorityExecutionSession,
		CommandAuthorityMembershipStableData,
	} {
		if !CommandMembershipMatches(class, 3, 3) {
			t.Fatalf("class %d rejected exact membership", class)
		}
		if CommandMembershipMatches(class, 2, 3) != IsMembershipStableAuthority(class) {
			t.Fatalf("class %d: an older membership is admitted only under a stable authority", class)
		}
		if CommandMembershipMatches(class, 4, 3) || CommandMembershipMatches(class, 0, 3) || CommandMembershipMatches(class, 0, 0) {
			t.Fatalf("class %d accepted future/invalid membership", class)
		}
	}
}
