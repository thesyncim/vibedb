package distributedtxn

import "testing"

// TestTargetRefCoveredByAcceptsOnlyTheSameTargetMovedForward attacks the
// coordinator's self-target relaxation: its manifest entry is accepted under
// the group's own route only when the route is the same target with no
// generation lower, and with the same authority witness when no generation
// moved. The coordinator group's identity itself is bound by the command
// envelope before this check runs.
func TestTargetRefCoveredByAcceptsOnlyTheSameTargetMovedForward(t *testing.T) {
	recorded := TransactionTargetRef{
		Distribution: []byte("orders"), Shard: []byte("0000-ffff"),
		RoutingVersion: 10, AllocationGeneration: 5, OwnershipEpoch: 7,
		AuthorityWitness: AuthorityWitness{0x11}, MutationDigest: Digest{0x22}, State: TargetStaged,
	}
	if !targetRefCoveredBy(recorded, recorded) {
		t.Fatal("the recorded entry does not cover itself")
	}
	stepped := recorded
	stepped.RoutingVersion, stepped.OwnershipEpoch, stepped.AuthorityWitness = 11, 8, AuthorityWitness{0x33}
	if !targetRefCoveredBy(recorded, stepped) {
		t.Fatal("the same target after an ownership step is not covered")
	}
	for name, mutate := range map[string]func(*TransactionTargetRef){
		"newer routing in the entry": func(want *TransactionTargetRef) { want.RoutingVersion = 9 },
		"newer ownership in the entry": func(want *TransactionTargetRef) {
			want.RoutingVersion, want.OwnershipEpoch = 11, 6
		},
		"other shard":        func(want *TransactionTargetRef) { want.Shard = []byte("0000-7fff") },
		"other distribution": func(want *TransactionTargetRef) { want.Distribution = []byte("users") },
		"other allocation":   func(want *TransactionTargetRef) { want.AllocationGeneration = 6 },
		"other mutations":    func(want *TransactionTargetRef) { want.MutationDigest = Digest{0x44} },
		"other state":        func(want *TransactionTargetRef) { want.State = TargetPrepared },
		"other witness, no generation moved": func(want *TransactionTargetRef) {
			want.AuthorityWitness = AuthorityWitness{0x55}
		},
	} {
		want := recorded
		mutate(&want)
		if targetRefCoveredBy(recorded, want) {
			t.Fatalf("%s: the entry was accepted", name)
		}
	}
}
