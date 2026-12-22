package raftmember

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

func legacyMembershipTransitionDigest(
	group GroupKey,
	transitionID [16]byte,
	metadataEpoch, catalogGeneration, sourceMember, targetMember uint64,
) [sha256.Size]byte {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/raft-membership-transition\x00"))
	var fixed [120]byte
	copy(fixed[0:16], group.ClusterID[:])
	copy(fixed[16:32], group.ClusterIncarnation[:])
	binary.BigEndian.PutUint64(fixed[32:40], group.TopologyRecoveryEpoch)
	copy(fixed[40:56], group.ShardIncarnation[:])
	copy(fixed[56:72], group.GroupID[:])
	copy(fixed[72:88], transitionID[:])
	binary.BigEndian.PutUint64(fixed[88:96], metadataEpoch)
	binary.BigEndian.PutUint64(fixed[96:104], catalogGeneration)
	binary.BigEndian.PutUint64(fixed[104:112], sourceMember)
	binary.BigEndian.PutUint64(fixed[112:120], targetMember)
	_, _ = hash.Write(fixed[:])
	var digest [sha256.Size]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}

var membershipDigestSink [sha256.Size]byte

func TestMembershipTransitionDigestParityAndZeroAllocs(t *testing.T) {
	group := GroupKey{
		ClusterID:             [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation:    [16]byte{21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
		TopologyRecoveryEpoch: 42,
		ShardIncarnation:      [16]byte{41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56},
		GroupID:               [16]byte{61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76},
	}
	transitionID := [16]byte{81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96}

	want := legacyMembershipTransitionDigest(group, transitionID, 7, 19, 3, 5)
	got := MembershipTransitionDigest(group, transitionID, 7, 19, 3, 5)
	if got != want {
		t.Fatalf("digest mismatch: got %x want %x", got, want)
	}

	var zeroGroup GroupKey
	var zeroID [16]byte
	if g, w := MembershipTransitionDigest(zeroGroup, zeroID, 0, 0, 0, 0), legacyMembershipTransitionDigest(zeroGroup, zeroID, 0, 0, 0, 0); g != w {
		t.Fatalf("zero digest mismatch: got %x want %x", g, w)
	}

	allocs := testing.AllocsPerRun(1000, func() {
		membershipDigestSink = MembershipTransitionDigest(group, transitionID, 7, 19, 3, 5)
	})
	if allocs != 0 {
		t.Fatalf("MembershipTransitionDigest allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkMembershipTransitionDigest(b *testing.B) {
	group := GroupKey{
		ClusterID:             [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation:    [16]byte{21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
		TopologyRecoveryEpoch: 42,
		ShardIncarnation:      [16]byte{41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56},
		GroupID:               [16]byte{61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76},
	}
	transitionID := [16]byte{81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94, 95, 96}

	b.ReportAllocs()
	for b.Loop() {
		membershipDigestSink = MembershipTransitionDigest(group, transitionID, 7, 19, 3, 5)
	}
}
