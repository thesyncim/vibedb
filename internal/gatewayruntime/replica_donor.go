package gatewayruntime

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"go.etcd.io/raft/v3/tracker"
)

// staleReplicaError refuses a move that would retire a replica the group still
// needs, or copy the group from a replica that is itself behind.
type staleReplicaError struct {
	group    raftmember.GroupKey
	retiring uint64
	voters   int
	upToDate int
	stale    []string
}

func (err *staleReplicaError) Error() string {
	return "group " + hexBytesString(err.group.GroupID[:]) +
		": moving member " + strconv.FormatUint(err.retiring, 10) +
		" would leave " + strconv.Itoa(err.upToDate) +
		" of " + strconv.Itoa(err.voters) +
		" replicas up to date; repair first: " + strings.Join(err.stale, "; ")
}

// replicaUpToDate judges one voter from its leader's progress table. A leader
// may have cut its log through its last checkpoint, so a voter below that
// index may need entries that no longer exist. Requiring the exact commit
// instead would refuse healthy voters whenever the group takes writes.
func replicaUpToDate(status raftmember.RuntimeStatus, member uint64, progress raftmodel.MemberProgress, found bool) bool {
	return member == status.LeaderID || found && !progress.Learner && progress.RecentActive &&
		progress.PendingSnapshot == 0 && progress.Match >= status.CheckpointApplied
}

// replicaStuck reports a reachable voter whose next log entry the leader has
// cut. A replicating voter just below a fresh checkpoint only lags.
func replicaStuck(status raftmember.RuntimeStatus, member uint64, progress raftmodel.MemberProgress, found bool) bool {
	return member != status.LeaderID && found && !progress.Learner && progress.RecentActive &&
		progress.State != tracker.StateReplicate.String() && progress.Match < status.CheckpointApplied
}

// observeReplicaProgress reads every replica's log position from the group's
// current leader, in replica order and within one term.
func observeReplicaProgress(
	ctx context.Context,
	observer gatewayReplicaObservationClient,
	request replicacontrol.Request,
	replicas []gateway.ReplicatedEndpoint,
) ([]replicacontrol.Observation, error) {
	var failures error
	for leader, candidate := range replicas {
		request.TargetMember = candidate.Member
		own, err := observer.Observe(ctx, candidate.Node, request)
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		if own.Status.MemberID != candidate.Member || own.Status.LeaderID != candidate.Member || own.Status.Term == 0 {
			continue
		}
		observations := make([]replicacontrol.Observation, len(replicas))
		observations[leader] = own
		for index, replica := range replicas {
			if index == leader {
				continue
			}
			request.TargetMember = replica.Member
			observation, err := observer.Observe(ctx, candidate.Node, request)
			if err != nil {
				return nil, err
			}
			if observation.Status.LeaderID != candidate.Member || observation.Status.Term != own.Status.Term {
				return nil, errors.New("leader changed while reading replica progress")
			}
			observations[index] = observation
		}
		return observations, nil
	}
	return nil, errors.Join(failures, errors.New("no authenticated current leader observation for replica progress"))
}

// upToDateDonors returns the voters that may supply the snapshot for a move
// that retires one member, in ascending member order. It refuses the move when
// the remaining up-to-date voters are not a majority of the current set: the
// group must not depend on a target that holds no data yet.
func upToDateDonors(
	ctx context.Context,
	observer gatewayReplicaObservationClient,
	request replicacontrol.Request,
	route gateway.ReplicatedMembershipRoute,
	retiring uint64,
) ([]uint64, error) {
	observations, err := observeReplicaProgress(ctx, observer, request, route.Serving.Replicas)
	if err != nil {
		return nil, err
	}
	refusal := &staleReplicaError{group: route.Serving.Group, retiring: retiring, voters: len(route.Serving.Replicas)}
	donors := make([]uint64, 0, len(route.Serving.Replicas))
	for index, replica := range route.Serving.Replicas {
		if replica.Member == retiring {
			continue
		}
		observation := observations[index]
		if replicaUpToDate(observation.Status, replica.Member, observation.Progress, observation.ProgressFound) {
			donors = append(donors, replica.Member)
			continue
		}
		refusal.stale = append(refusal.stale, "member "+strconv.FormatUint(replica.Member, 10)+
			" on node "+hexBytesString(replica.Node[:])+
			" (match "+strconv.FormatUint(observation.Progress.Match, 10)+
			", leader checkpoint "+strconv.FormatUint(observation.Status.CheckpointApplied, 10)+
			", active "+strconv.FormatBool(observation.ProgressFound && observation.Progress.RecentActive)+")")
	}
	if refusal.upToDate = len(donors); len(donors) <= len(route.Serving.Replicas)/2 {
		return nil, refusal
	}
	slices.Sort(donors)
	return donors, nil
}
