package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

// releaseDataSession opens client's data session at index, retires it and
// releases it, and returns the next index and the session's epoch.
func releaseDataSession(t *testing.T, fixture machineFixture, index uint64, client replication.ID128) (uint64, uint64) {
	t.Helper()
	prototype := commandValue(fixture.binding, 1)
	prototype.ClientID = client
	_, _, epoch := applySessionOpen(t, fixture.machine, index, prototype)
	retirement := sessionRetirement(prototype)
	retirement.ClientEpoch = epoch
	applySessionReleaseCommand(t, fixture.machine, index+1, retirement)
	applySessionReleaseCommand(t, fixture.machine, index+2, sessionRelease(retirement))
	return index + 3, epoch
}

// Distinct client identities opening and releasing data sessions leave no
// authority binding behind: each binding ends with its session's release, so
// many times the session bound of identities all open, and the counters
// return to zero after each one, across reopen.
func TestAuthorityBindingsEndWithTheirSession(t *testing.T) {
	const maxSessions = 4
	fixture := newSessionReleaseFixture(t, maxSessions, 4)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	index := uint64(2)
	for identity := 0; identity < 5*maxSessions; identity++ {
		index, _ = releaseDataSession(t, fixture, index, id128(byte(0x40+identity)))
		if state := fixture.machine.state; state.SessionCount != 0 || state.AuthorityBindingCount != 0 {
			t.Fatalf("after identity %d: %d sessions, %d authority bindings remain",
				identity, state.SessionCount, state.AuthorityBindingCount)
		}
	}
	reopened, err := Open(fixture.binding, fixture.bootstrap, fixture.system,
		UserCollection{Name: "docs", Target: fixture.user}, fixture.log, fixture.machine.options)
	if err != nil {
		t.Fatal(err)
	}
	if state := reopened.state; state.AuthorityBindingCount != 0 || fixture.system.Collection.Len() != 1 {
		t.Fatalf("reopen kept %d bindings, %d system rows", state.AuthorityBindingCount, fixture.system.Collection.Len())
	}
}

// A released identity's binding is gone, and the identity binds again when
// it reopens; its old session's commands stay refused, fenced by the group's
// session-epoch high-water and the new session's later epoch, not by the
// binding. While bound, the identity still cannot open under another class.
func TestReboundIdentityRefusesItsOldEpoch(t *testing.T) {
	fixture := newSessionReleaseFixture(t, 4, 4)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	client := id128(0x51)
	write := commandValue(fixture.binding, 1)
	write.ClientID = client
	_, _, oldEpoch := applySessionOpen(t, fixture.machine, 2, write)
	write.ClientEpoch = oldEpoch
	oldWrite := applySessionReleaseCommand(t, fixture.machine, 3, write)
	retirement := sessionRetirement(commandValue(fixture.binding, 2))
	retirement.ClientID, retirement.ClientEpoch = client, oldEpoch
	applySessionReleaseCommand(t, fixture.machine, 4, retirement)
	applySessionReleaseCommand(t, fixture.machine, 5, sessionRelease(retirement))
	if fixture.machine.state.AuthorityBindingCount != 0 {
		t.Fatal("release kept the identity's binding")
	}

	_, _, newEpoch := applySessionOpen(t, fixture.machine, 6, write)
	if newEpoch <= oldEpoch || fixture.machine.state.AuthorityBindingCount != 1 {
		t.Fatalf("rebound epoch %d over %d, %d bindings", newEpoch, oldEpoch, fixture.machine.state.AuthorityBindingCount)
	}
	staleNext := commandValue(fixture.binding, 3)
	staleNext.ClientID, staleNext.ClientEpoch = client, oldEpoch
	before := fixture.machine.state
	for _, stale := range [][]byte{oldWrite, encodeCommand(t, staleNext)} {
		if err := fixture.machine.AdmitCommand(stale); !errors.Is(err, ErrRetryRetired) {
			t.Fatalf("old-epoch admission = %v, want ErrRetryRetired", err)
		}
		if _, err := fixture.machine.LookupCompletion(stale); !errors.Is(err, ErrRetryRetired) {
			t.Fatalf("old-epoch lookup = %v, want ErrRetryRetired", err)
		}
	}
	// A stale command that reaches the log anyway applies nothing.
	applySessionReleaseCommand(t, fixture.machine, 7, staleNext)
	if after := fixture.machine.state; after.DataChainDigest != before.DataChainDigest ||
		after.SessionCount != 1 || after.SessionSlotCount != before.SessionSlotCount {
		t.Fatalf("old-epoch command applied: %+v", after)
	}
	// While bound as a data identity, it cannot open a topology session.
	topology := write
	topology.AuthorityClass = replication.CommandAuthorityTopology
	if err := fixture.machine.AdmitCommand(encodeCommand(t, sessionOpenFor(topology))); err == nil {
		t.Fatal("a bound data identity opened a topology session")
	}
}
