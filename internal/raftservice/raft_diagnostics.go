package raftservice

import (
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// RaftGroupDiagnostics is one detached diagnostic cut of a group's Raft
// state, taken by the group's serialized owner. It is for operators only: it
// may be stale by the time it is read and grants nothing.
type RaftGroupDiagnostics struct {
	Identity             raftmember.RuntimeIdentity
	StatusAvailable      bool
	Status               raftmember.RuntimeStatus
	PublicationAvailable bool
	Publication          raftmodel.Publication
	// Digests is what this replica learned as leader by comparing the group's
	// digests.
	Digests raftmodel.ReplicaDigestStatus
	// Progress holds one entry per distinct member of the published
	// configuration, in member order.
	Progress []RaftMemberDiagnostics
}

// RaftMemberDiagnostics is the leader's replication progress for one member;
// Found is false on a follower, which tracks no progress.
type RaftMemberDiagnostics struct {
	MemberID uint64
	Found    bool
	Progress raftmodel.MemberProgress
}

// ObserveRaftDiagnostics collects group's Raft status, publication and member
// progress in one turn of the serialized owner, so the read never races the
// Host stepping the Runtime. It is a diagnostic path; the cut it returns is
// detached and may be stale.
func (owner *Owner) ObserveRaftDiagnostics(ctx context.Context, group raftmember.GroupKey) (RaftGroupDiagnostics, error) {
	if ctx == nil {
		return RaftGroupDiagnostics{}, ErrInvalidOwner
	}
	reply, err := owner.enqueue(ctx, ownerRequest{kind: requestRaftDiagnostics, group: group})
	if err != nil || reply.diagnostics == nil {
		return RaftGroupDiagnostics{}, err
	}
	return *reply.diagnostics, nil
}

// ObserveRaftDiagnostics routes to the owner of group's lane.
func (owners *ExecutionOwners) ObserveRaftDiagnostics(
	ctx context.Context, group raftmember.GroupKey,
) (RaftGroupDiagnostics, error) {
	owner, err := owners.owner(group)
	if err != nil {
		return RaftGroupDiagnostics{}, err
	}
	return owner.ObserveRaftDiagnostics(ctx, group)
}

func (owner *Owner) observeRaftDiagnostics(group raftmember.GroupKey) (*RaftGroupDiagnostics, error) {
	member, found := owner.members[group]
	if !found {
		return nil, multiraft.ErrGroupNotFound
	}
	dst := &RaftGroupDiagnostics{}
	dst.Identity = member.identity
	if status, err := owner.host.Status(group); err == nil {
		dst.StatusAvailable, dst.Status = true, status
	}
	publication, err := owner.host.Publication(group)
	if err != nil {
		return dst, nil
	}
	dst.PublicationAvailable, dst.Publication = true, publication
	dst.Digests = owner.host.DigestStatus(group)
	conf := publication.ConfState
	if conf == nil {
		return dst, nil
	}
	members := make([]uint64, 0, len(conf.GetVoters())+len(conf.GetVotersOutgoing())+
		len(conf.GetLearners())+len(conf.GetLearnersNext()))
	members = append(members, conf.GetVoters()...)
	members = append(members, conf.GetVotersOutgoing()...)
	members = append(members, conf.GetLearners()...)
	members = append(members, conf.GetLearnersNext()...)
	slices.Sort(members)
	members = slices.Compact(members)
	dst.Progress = make([]RaftMemberDiagnostics, 0, len(members))
	for _, id := range members {
		if id == 0 {
			continue
		}
		entry := RaftMemberDiagnostics{MemberID: id}
		if progress, found, err := owner.host.Progress(group, id); err == nil && found {
			entry.Found, entry.Progress = true, progress
		}
		dst.Progress = append(dst.Progress, entry)
	}
	return dst, nil
}
