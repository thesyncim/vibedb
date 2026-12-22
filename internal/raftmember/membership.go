package raftmember

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/raftmodel"
)

const MembershipTransitionDigestBytes = raftmodel.MembershipTransitionContextBytes

const membershipTransitionDomain = "vibedb/raft-membership-transition\x00"

// MembershipTransitionDigest binds a Raft ConfChange to one exact metadata
// grant without retaining variable-width control-plane data in the log.
func MembershipTransitionDigest(
	group GroupKey,
	transitionID [16]byte,
	metadataEpoch, catalogGeneration, sourceMember, targetMember uint64,
) [sha256.Size]byte {
	const off = len(membershipTransitionDomain)
	var buf [off + 120]byte
	copy(buf[:off], membershipTransitionDomain)
	copy(buf[off+0:off+16], group.ClusterID[:])
	copy(buf[off+16:off+32], group.ClusterIncarnation[:])
	binary.BigEndian.PutUint64(buf[off+32:off+40], group.TopologyRecoveryEpoch)
	copy(buf[off+40:off+56], group.ShardIncarnation[:])
	copy(buf[off+56:off+72], group.GroupID[:])
	copy(buf[off+72:off+88], transitionID[:])
	binary.BigEndian.PutUint64(buf[off+88:off+96], metadataEpoch)
	binary.BigEndian.PutUint64(buf[off+96:off+104], catalogGeneration)
	binary.BigEndian.PutUint64(buf[off+104:off+112], sourceMember)
	binary.BigEndian.PutUint64(buf[off+112:off+120], targetMember)
	return sha256.Sum256(buf[:])
}
