package rafttransport

import (
	"errors"

	pb "go.etcd.io/raft/v3/raftpb"
)

// errRetiredOutboundDestination is an outbound-only refusal. Committed source
// removal can overtake ordinary messages already emitted by Raft. They must
// never be framed or sent, but discarding them must not stop the retained
// sender. Inbound removed-member traffic remains an authorization failure.
var errRetiredOutboundDestination = errors.New("rafttransport: outbound destination was removed")

// The removed local source must also drain packets emitted before its removal
// without stopping the control service that certifies its final retirement.
var errRetiredOutboundSource = errors.New("rafttransport: outbound source was removed")

// ErrRetiredSourceResponse marks an inbound heartbeat response from a member
// the committed configuration has removed. A receiver drops that frame and
// keeps the stream: the sender may not have applied its removal yet.
var ErrRetiredSourceResponse = errors.New("rafttransport: heartbeat response from a removed member")

func (view *authorityView) retiredOutbound(message *pb.Message, sourceRemoved bool) bool {
	if view == nil || message == nil || !exactCompletedGrantCut(view.roles, view.grant) ||
		view.grant.SourceMember == 0 {
		return false
	}
	removed, peer := message.GetTo(), message.GetFrom()
	allowLearner := message.GetType() == pb.MsgAppResp || message.GetType() == pb.MsgHeartbeatResp
	if sourceRemoved {
		removed, peer = message.GetFrom(), message.GetTo()
		allowLearner = message.GetType() == pb.MsgApp || message.GetType() == pb.MsgHeartbeat
	}
	if removed != view.grant.SourceMember || view.roles.has(removed) {
		return false
	}
	if _, err := view.validateAuthorizedConfiguration(message.GetEntries()); err != nil {
		return false
	}
	role := view.roles.roleOf(peer)
	switch message.GetType() {
	case pb.MsgApp, pb.MsgHeartbeat, pb.MsgAppResp, pb.MsgHeartbeatResp,
		pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgTimeoutNow:
		return role == MemberVoter || (allowLearner && role == MemberLearner)
	default:
		return false
	}
}

func (view *authorityView) retiredOutboundSource(message *pb.Message) bool {
	return view.retiredOutbound(message, true)
}

// retiredOutboundDestination runs only after preflight has established local
// source identity, stable destination enrollment and ordinary message bounds.
// The exact committed removal and current sender role are both mandatory;
// an enrolled learner, unknown destination or unauthorized configuration is
// not an expected stale message.
func (view *authorityView) retiredOutboundDestination(message *pb.Message) bool {
	return view.retiredOutbound(message, false)
}
