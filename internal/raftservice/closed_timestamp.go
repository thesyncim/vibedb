package raftservice

import (
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"go.etcd.io/raft/v3"
)

// A group's closed timestamp is replicated state: the state machine publishes
// it with every applied index (replicatedstate.ClosedTimestampAt), and a
// ReadStale read on any replica is admitted against the value published at
// that replica's applied index. The owner keeps no watermark of its own and
// sends nothing to followers.
//
// A group with no writes keeps its commit clock, so its closure stops moving.
// When a ReadStale read finds the closure behind its cut, the gateway falls
// back to the leader with a stale-read demand; the leader then appends one
// clock tick, an entry that carries only its stamp, and every replica closes
// at that stamp once it applies the tick. Correctness never depends on the
// tick: a read it does not help is still served by the leader.

// ClosedTimestampApplyAllowance is how far behind its leader's clock an
// active group's closure is expected to run on a replica: one replication
// round and one apply of the latest entry. It is pacing only and never a
// safety parameter. A ReadStale staleness bound must be at least this
// allowance plus the maximum clock offset to be servable without the leader.
const ClosedTimestampApplyAllowance = 200 * time.Millisecond

// closedTimestampTick is a leader's clock tick in flight: the term it was
// proposed in and its stamp. It retires once the commit clock reaches the
// stamp or the term ends.
type closedTimestampTick struct {
	term  uint64
	stamp hlc.Timestamp
}

// clockTickHost is optional so Host test doubles without a log need not
// implement it; without it a stale-read demand is a no-op. Every shipped
// host implements it.
type clockTickHost interface {
	ProposeClockTick(raftmember.GroupKey) (hlc.Timestamp, error)
}

var (
	_ clockTickHost = (*multiraft.Host)(nil)
	_ clockTickHost = (*multiraft.ExecutionLane)(nil)
)

func (member ownerMember) closedTimestampWork() bool { return member.closedTick.term != 0 }

// storeClosedTimestampMember publishes member and keeps closedTimestampWork
// equal to the number of members with a tick in flight. had is
// member.closedTimestampWork() before the mutation.
func (owner *Owner) storeClosedTimestampMember(group raftmember.GroupKey, had bool, member ownerMember) {
	if has := member.closedTimestampWork(); has != had {
		if has {
			owner.closedTimestampWork++
		} else {
			owner.closedTimestampWork--
		}
	}
	owner.storeOwnerMember(group, member)
}

// resetClosedTimestamp drops member's tick in flight. The caller stores or
// deletes member afterwards.
func (owner *Owner) resetClosedTimestamp(_ raftmember.GroupKey, member *ownerMember) {
	if member.closedTimestampWork() {
		owner.closedTimestampWork--
	}
	member.closedTick = closedTimestampTick{}
}

// noteStaleReadDemand appends one clock tick for a leader group whose closure
// could not serve a ReadStale read. Only a serving member that leads with no
// transfer in progress appends one. Demands coalesce: while a tick of the
// current term has not applied, no other is proposed. A refused proposal
// leaves nothing in flight, so the next demand retries.
func (owner *Owner) noteStaleReadDemand(group raftmember.GroupKey, status raftmember.RuntimeStatus) {
	member, found := owner.members.get(group)
	if !found || member.state != memberServing || member.generation == nil || !member.generation.active() ||
		status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.RaftState != raft.StateLeader || status.LeadTransferee != 0 || status.Term == 0 {
		return
	}
	if member.closedTick.term == status.Term && status.CommitClock.Less(member.closedTick.stamp) {
		return
	}
	host, ok := owner.host.(clockTickHost)
	if !ok {
		return
	}
	had := member.closedTimestampWork()
	stamp, err := host.ProposeClockTick(group)
	if err != nil {
		member.closedTick = closedTimestampTick{}
	} else {
		member.closedTick = closedTimestampTick{term: status.Term, stamp: stamp}
	}
	owner.storeClosedTimestampMember(group, had, member)
}

// closedTimestampAheadOfWall reports whether a replicated closed timestamp
// exceeds this replica's wall clock by more than the tolerated clock-skew
// bound (hlc.DefaultMaxOffset unless overridden in tests).
func (owner *Owner) closedTimestampAheadOfWall(closed hlc.Timestamp) bool {
	if closed.WallTime <= 0 {
		return false
	}
	maxOffset := owner.closedTimestampMaxOffsetOverride
	if maxOffset <= 0 {
		maxOffset = hlc.DefaultMaxOffset
	}
	var now int64
	if owner.wallNowFn != nil {
		now = owner.wallNowFn()
	} else {
		now = time.Now().UnixNano()
	}
	return closed.WallTime > now+int64(maxOffset)
}

// observeClosedTimestampTurn retires the group's tick once it applied or its
// term ended. It runs only while some member has a tick in flight.
func (owner *Owner) observeClosedTimestampTurn(group raftmember.GroupKey) {
	member, found := owner.members.get(group)
	if !found || !member.closedTimestampWork() {
		return
	}
	status, err := owner.host.Status(group)
	if err == nil && status.Term == member.closedTick.term && status.CommitClock.Less(member.closedTick.stamp) {
		return
	}
	member.closedTick = closedTimestampTick{}
	owner.storeClosedTimestampMember(group, true, member)
}
