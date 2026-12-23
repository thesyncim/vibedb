package membershipgrant

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func TestCertifiedRosterDigestBindsExactGroupVersionMembersAndNodes(t *testing.T) {
	grant := refreshTestGrant()
	voters := [3]RosterMember{
		{Member: 1, Node: [16]byte{1}},
		{Member: 2, Node: [16]byte{2}},
		{Member: 4, Node: [16]byte{4}},
	}
	baseline := CertifiedRosterDigest(grant.Group, grant.InitialReplicaSetVersion, voters)
	if baseline == ([32]byte{}) {
		t.Fatal("valid RF3 roster produced a zero commitment")
	}
	checks := []func(*raftmember.GroupKey, *uint64, *[3]RosterMember){
		func(group *raftmember.GroupKey, _ *uint64, _ *[3]RosterMember) { group.GroupID[0] ^= 1 },
		func(_ *raftmember.GroupKey, version *uint64, _ *[3]RosterMember) { *version++ },
		func(_ *raftmember.GroupKey, _ *uint64, voters *[3]RosterMember) { voters[1].Node[0] ^= 1 },
		func(_ *raftmember.GroupKey, _ *uint64, voters *[3]RosterMember) { voters[1].Member++ },
	}
	for index, mutate := range checks {
		group, version, candidate := grant.Group, grant.InitialReplicaSetVersion, voters
		mutate(&group, &version, &candidate)
		if digest := CertifiedRosterDigest(group, version, candidate); digest == baseline {
			t.Fatalf("mutation %d did not change/reject roster commitment", index)
		}
	}
	zeroGroup := raftmember.GroupKey{}
	if digest := CertifiedRosterDigest(zeroGroup, grant.InitialReplicaSetVersion, voters); digest != ([32]byte{}) {
		t.Fatalf("invalid zero group digest=%x", digest)
	}
	duplicateNode := voters
	duplicateNode[2].Node = duplicateNode[1].Node
	if digest := CertifiedRosterDigest(grant.Group, grant.InitialReplicaSetVersion, duplicateNode); digest != ([32]byte{}) {
		t.Fatalf("duplicate node digest=%x", digest)
	}
}

func TestGrantDigestBindsTargetEnrollment(t *testing.T) {
	grant := refreshTestGrant()
	baseline := grant.Digest()
	changed := grant
	changed.TargetNode[0] ^= 0xff
	if baseline == ([32]byte{}) || changed.Digest() == baseline {
		t.Fatal("target node did not change the transition authorization digest")
	}
	changed.TargetNode = [16]byte{}
	if changed.Valid() || changed.Digest() != ([32]byte{}) {
		t.Fatal("zero target node remained a valid transition grant")
	}
}

func TestMembershipGrantHotPathsZeroAlloc(t *testing.T) {
	grant := refreshTestGrant()
	voters := [3]RosterMember{
		{Member: 1, Node: [16]byte{1}},
		{Member: 2, Node: [16]byte{2}},
		{Member: 4, Node: [16]byte{4}},
	}
	buf := make([]byte, 0, CanonicalGrantBytes)
	var err error
	buf, err = AppendCanonical(buf, grant)
	if err != nil {
		t.Fatal(err)
	}
	// Grant.Digest delegates its base digest to raftmember.MembershipTransitionDigest
	// (outside this package boundary), which accounts for the single remaining alloc.
	if allocs := testing.AllocsPerRun(500, func() {
		if grant.Digest() == ([32]byte{}) {
			panic("zero digest")
		}
	}); allocs > 1 {
		t.Fatalf("Grant.Digest allocs = %v, want <= 1", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if CertifiedRosterDigest(grant.Group, grant.InitialReplicaSetVersion, voters) == ([32]byte{}) {
			panic("zero roster digest")
		}
	}); allocs != 0 {
		t.Fatalf("CertifiedRosterDigest allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		var aerr error
		buf, aerr = AppendCanonical(buf[:0], grant)
		if aerr != nil {
			panic(aerr)
		}
	}); allocs != 0 {
		t.Fatalf("AppendCanonical allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if _, oerr := OpenCanonical(buf); oerr != nil {
			panic(oerr)
		}
	}); allocs != 0 {
		t.Fatalf("OpenCanonical allocs = %v, want 0", allocs)
	}
}

func BenchmarkMembershipGrantDigestAndCodec(b *testing.B) {
	grant := refreshTestGrant()
	voters := [3]RosterMember{
		{Member: 1, Node: [16]byte{1}},
		{Member: 2, Node: [16]byte{2}},
		{Member: 4, Node: [16]byte{4}},
	}
	buf := make([]byte, 0, CanonicalGrantBytes)
	b.ReportAllocs()
	b.Run("grant_digest", func(b *testing.B) {
		for b.Loop() {
			if grant.Digest() == ([32]byte{}) {
				b.Fatal("zero digest")
			}
		}
	})
	b.Run("roster_digest", func(b *testing.B) {
		for b.Loop() {
			if CertifiedRosterDigest(grant.Group, grant.InitialReplicaSetVersion, voters) == ([32]byte{}) {
				b.Fatal("zero digest")
			}
		}
	})
	b.Run("append_canonical", func(b *testing.B) {
		for b.Loop() {
			var err error
			buf, err = AppendCanonical(buf[:0], grant)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
