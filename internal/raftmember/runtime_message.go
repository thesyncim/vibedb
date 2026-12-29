package raftmember

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// DurablePromotionProof identifies one canonical unapplied promotion entry in
// the retained durable log. It grants no Raft role by itself; authenticated
// transport consumes it only as a narrow election-liveness witness.
type DurablePromotionProof struct {
	Version             uint64
	TargetMember        uint64
	AuthorizationDigest [MembershipTransitionDigestBytes]byte
}

type durablePromotionScan struct {
	applied uint64
	last    uint64
	commit  uint64
	target  uint64
	proof   DurablePromotionProof
	found   bool
	valid   bool
}

// DurablePromotion finds the newest exact canonical AddNode entry for target
// in the bounded durable-but-unapplied suffix. This reconstructs the election
// witness after restart without trusting transient transport observations.
func (runtime *Runtime) DurablePromotion(
	target uint64,
) (DurablePromotionProof, bool, error) {
	if err := runtime.checkUsable(); err != nil {
		return DurablePromotionProof{}, false, err
	}
	if target == 0 {
		return DurablePromotionProof{}, false, errors.New("raftmember: invalid promotion target")
	}
	if runtime.walFrozen {
		// The store is mid-activation on a maintenance worker.
		return DurablePromotionProof{}, false, raftstore.ErrGenerationActivationPending
	}
	applied := runtime.node.PublishedApplied()
	stable := runtime.stableStore()
	last, commit, err := stable.LogBounds()
	if err != nil {
		return DurablePromotionProof{}, false, err
	}
	commit = max(commit, runtime.node.PublishedApplied())
	if commit <= applied {
		runtime.promotionScan = durablePromotionScan{applied: applied,
			last: last, commit: commit, target: target, valid: true}
		return DurablePromotionProof{}, false, nil
	}
	if cached := runtime.promotionScan; cached.valid && cached.applied == applied &&
		cached.last == last && cached.commit == commit && cached.target == target {
		return cached.proof, cached.found, nil
	}
	first := applied + 1
	lastCommitted := min(last, commit)
	if span := lastCommitted - first + 1; span > raftmodel.MaxMessageEntries {
		first = lastCommitted - raftmodel.MaxMessageEntries + 1
	}
	for index := lastCommitted; index >= first; index-- {
		entries, readErr := stable.Entries(index, index+1, raftmodel.MaxInboundMessageBytes)
		if readErr != nil {
			return DurablePromotionProof{}, false, readErr
		}
		if len(entries) == 1 {
			promotionTarget, digest := durablePromotion(entries[0])
			if promotionTarget != target {
				if index == first {
					break
				}
				continue
			}
			proof := DurablePromotionProof{Version: index, TargetMember: target,
				AuthorizationDigest: digest}
			runtime.promotionScan = durablePromotionScan{applied: applied,
				last: last, commit: commit, target: target, proof: proof, found: true, valid: true}
			return proof, true, nil
		}
		if index == first {
			break
		}
	}
	runtime.promotionScan = durablePromotionScan{applied: applied,
		last: last, commit: commit, target: target, valid: true}
	return DurablePromotionProof{}, false, nil
}

func durablePromotion(entry *pb.Entry) (uint64, [MembershipTransitionDigestBytes]byte) {
	var digest [MembershipTransitionDigestBytes]byte
	if entry == nil {
		return 0, digest
	}
	var changeType pb.ConfChangeType
	var nodeID uint64
	var ok bool
	switch entry.GetType() {
	case pb.EntryConfChange:
		changeType, nodeID, digest, ok = openCanonicalConfChangeV1(entry.GetData())
	case pb.EntryConfChangeV2:
		changeType, nodeID, digest, ok = openCanonicalConfChangeV2(entry.GetData())
	default:
		return 0, digest
	}
	if !ok || changeType != pb.ConfChangeAddNode {
		return 0, [MembershipTransitionDigestBytes]byte{}
	}
	return nodeID, digest
}

func consumeCanonicalVarintField(src []byte) (uint64, int, bool) {
	if len(src) > 0 && src[0] < 0x80 {
		return uint64(src[0]), 1, true
	}
	value, n := protowire.ConsumeVarint(src)
	if n < 0 || (n > 1 && src[n-1] == 0) {
		return 0, 0, false
	}
	return value, n, true
}

func consumeCanonicalBytesField(src []byte) ([]byte, int, bool) {
	length, prefix, ok := consumeCanonicalVarintField(src)
	if !ok || length > uint64(len(src)-prefix) {
		return nil, 0, false
	}
	end := prefix + int(length)
	return src[prefix:end], end, true
}

func consumeCanonicalDigestField(src []byte) ([MembershipTransitionDigestBytes]byte, int, bool) {
	var digest [MembershipTransitionDigestBytes]byte
	b, n, ok := consumeCanonicalBytesField(src)
	if !ok || len(b) != MembershipTransitionDigestBytes {
		return digest, 0, false
	}
	copy(digest[:], b)
	return digest, n, true
}

func consumeCanonicalChangeType(src []byte) (pb.ConfChangeType, int, bool) {
	v, n, ok := consumeCanonicalVarintField(src)
	if !ok || uint64(int64(int32(v))) != v {
		return 0, 0, false
	}
	return pb.ConfChangeType(int32(v)), n, true
}

func openCanonicalConfChangeV1(data []byte) (pb.ConfChangeType, uint64, [MembershipTransitionDigestBytes]byte, bool) {
	var digest [MembershipTransitionDigestBytes]byte
	var changeType pb.ConfChangeType
	var nodeID uint64
	var lastField protowire.Number
	var hasContext bool
	for len(data) != 0 {
		num, wt, tagLen := protowire.ConsumeTag(data)
		if tagLen != 1 || num < 1 || num > 4 || num <= lastField {
			return 0, 0, digest, false
		}
		lastField = num
		data = data[tagLen:]
		var n int
		var ok bool
		switch num {
		case 1:
			if wt != protowire.VarintType {
				return 0, 0, digest, false
			}
			_, n, ok = consumeCanonicalVarintField(data)
		case 2:
			if wt != protowire.VarintType {
				return 0, 0, digest, false
			}
			changeType, n, ok = consumeCanonicalChangeType(data)
		case 3:
			if wt != protowire.VarintType {
				return 0, 0, digest, false
			}
			nodeID, n, ok = consumeCanonicalVarintField(data)
		case 4:
			if wt != protowire.BytesType {
				return 0, 0, digest, false
			}
			digest, n, ok = consumeCanonicalDigestField(data)
			hasContext = ok
		}
		if !ok {
			return 0, 0, digest, false
		}
		data = data[n:]
	}
	if !hasContext {
		return 0, 0, digest, false
	}
	return changeType, nodeID, digest, true
}

func openCanonicalConfChangeSingle(data []byte) (pb.ConfChangeType, uint64, bool) {
	var changeType pb.ConfChangeType
	var nodeID uint64
	var lastField protowire.Number
	for len(data) != 0 {
		num, wt, tagLen := protowire.ConsumeTag(data)
		if tagLen != 1 || num < 1 || num > 2 || num <= lastField || wt != protowire.VarintType {
			return 0, 0, false
		}
		lastField = num
		data = data[tagLen:]
		var n int
		var ok bool
		if num == 1 {
			changeType, n, ok = consumeCanonicalChangeType(data)
		} else {
			nodeID, n, ok = consumeCanonicalVarintField(data)
		}
		if !ok {
			return 0, 0, false
		}
		data = data[n:]
	}
	return changeType, nodeID, true
}

func openCanonicalConfChangeV2(data []byte) (pb.ConfChangeType, uint64, [MembershipTransitionDigestBytes]byte, bool) {
	var digest [MembershipTransitionDigestBytes]byte
	var changeType pb.ConfChangeType
	var nodeID uint64
	var lastField protowire.Number
	var hasChange, hasContext bool
	for len(data) != 0 {
		num, wt, tagLen := protowire.ConsumeTag(data)
		if tagLen != 1 || num < 1 || num > 3 || num <= lastField {
			return 0, 0, digest, false
		}
		lastField = num
		data = data[tagLen:]
		var n int
		var ok bool
		switch num {
		case 1:
			var v uint64
			if wt != protowire.VarintType {
				return 0, 0, digest, false
			}
			v, n, ok = consumeCanonicalVarintField(data)
			ok = ok && v == uint64(pb.ConfChangeTransition_ConfChangeTransitionAuto)
		case 2:
			var b []byte
			if wt != protowire.BytesType {
				return 0, 0, digest, false
			}
			b, n, ok = consumeCanonicalBytesField(data)
			if ok {
				changeType, nodeID, ok = openCanonicalConfChangeSingle(b)
				hasChange = ok
			}
		case 3:
			if wt != protowire.BytesType {
				return 0, 0, digest, false
			}
			digest, n, ok = consumeCanonicalDigestField(data)
			hasContext = ok
		}
		if !ok {
			return 0, 0, digest, false
		}
		data = data[n:]
	}
	if !hasChange || !hasContext {
		return 0, 0, digest, false
	}
	return changeType, nodeID, digest, true
}

// CloneOrdinaryMessage validates a bounded flat ordinary-message graph and
// returns an owned clone plus its encoded byte size. Structural rejection runs
// before sizing or cloning, so recursive Responses graphs and aliased oversized
// entry payloads cannot amplify work at this boundary.
func CloneOrdinaryMessage(message *pb.Message) (*pb.Message, int, error) {
	size, err := MeasureOrdinaryMessage(message)
	if err != nil {
		return nil, 0, err
	}
	return raftmodel.CloneMessage(message), size, nil
}

// MeasureOrdinaryMessage validates the same bounded flat graph accepted by
// CloneOrdinaryMessage without retaining or cloning it. A caller may use the
// result for admission before allocating an owned copy.
func MeasureOrdinaryMessage(message *pb.Message) (int, error) {
	return validateOrdinaryMessage(message)
}

func validateOrdinaryMessage(message *pb.Message) (int, error) {
	if message == nil {
		return 0, errors.New("raftmember: nil Raft message")
	}
	if message.GetType() == pb.MsgSnap || message.Snapshot != nil {
		return 0, &raftmodel.UnsupportedError{Feature: "snapshot message in the immutable-base WAL runtime"}
	}
	if len(message.GetResponses()) != 0 || message.Vote != nil {
		return 0, errors.New("raftmember: ordinary message carries recursive or local-storage fields")
	}
	if len(message.ProtoReflect().GetUnknown()) != 0 {
		return 0, errors.New("raftmember: ordinary message has unknown protobuf fields")
	}
	if message.GetFrom() == raft.None || raft.IsLocalMsgTarget(message.GetFrom()) ||
		message.GetTo() == raft.None || raft.IsLocalMsgTarget(message.GetTo()) ||
		message.GetFrom() == message.GetTo() {
		return 0, errors.New("raftmember: ordinary message has invalid peer identity")
	}
	switch message.GetType() {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp,
		pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgPreVote, pb.MsgPreVoteResp,
		pb.MsgTimeoutNow:
	default:
		return 0, &raftmodel.UnsupportedError{Feature: "ordinary message type " + message.GetType().String()}
	}
	if message.GetTerm() == 0 || message.GetTerm() == math.MaxUint64 ||
		message.GetIndex() == math.MaxUint64 || message.GetLogTerm() == math.MaxUint64 ||
		message.GetCommit() == math.MaxUint64 {
		return 0, errors.New("raftmember: ordinary message has invalid Raft term or terminal index")
	}
	if message.GetType() == pb.MsgTimeoutNow &&
		(message.Type == nil || message.From == nil || message.To == nil || message.Term == nil ||
			message.LogTerm != nil || message.Index != nil || len(message.Entries) != 0 ||
			message.Commit != nil || message.Snapshot != nil || message.Reject != nil ||
			message.RejectHint != nil || len(message.Context) != 0 || message.Vote != nil ||
			len(message.Responses) != 0) {
		return 0, errors.New("raftmember: malformed leader-transfer message")
	}
	if len(message.GetEntries()) > raftmodel.MaxMessageEntries {
		return 0, fmt.Errorf("%w: too many Raft entries", raftmodel.ErrAdmissionBound)
	}
	if len(message.GetEntries()) != 0 && message.GetType() != pb.MsgApp {
		return 0, errors.New("raftmember: non-append ordinary message carries entries")
	}
	contextBytes := len(message.GetContext())
	switch message.GetType() {
	case pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgVote, pb.MsgPreVote:
		if contextBytes > raftmodel.MaxReadContextBytes {
			return 0, fmt.Errorf("%w: Raft context exceeds bound", raftmodel.ErrAdmissionBound)
		}
	default:
		if contextBytes != 0 {
			return 0, errors.New("raftmember: ordinary message has unexpected context")
		}
	}
	payloadBytes := int64(0)
	previousIndex := message.GetIndex()
	previousTerm := message.GetLogTerm()
	for _, entry := range message.GetEntries() {
		if entry == nil || len(entry.ProtoReflect().GetUnknown()) != 0 {
			return 0, errors.New("raftmember: ordinary message has nil or unknown-field entry")
		}
		if entry.GetType() < pb.EntryNormal || entry.GetType() > pb.EntryConfChangeV2 ||
			entry.GetIndex() == 0 || entry.GetIndex() == math.MaxUint64 ||
			entry.GetTerm() == 0 || entry.GetTerm() == math.MaxUint64 ||
			previousIndex == math.MaxUint64 || entry.GetIndex() != previousIndex+1 ||
			entry.GetTerm() < previousTerm || entry.GetTerm() > message.GetTerm() ||
			len(entry.GetData()) > raftmodel.MaxProposalBytes {
			return 0, errors.New("raftmember: ordinary message has malformed entry")
		}
		dataBytes := int64(len(entry.GetData()))
		if dataBytes > raftmodel.MaxPendingInputBytes-payloadBytes {
			return 0, fmt.Errorf("%w: aggregate Raft payload exceeds bound", raftmodel.ErrAdmissionBound)
		}
		payloadBytes += dataBytes
		previousIndex = entry.GetIndex()
		previousTerm = entry.GetTerm()
	}
	// These canonical heartbeats have four required one-byte tags, a
	// one-byte enum and three varints. Preserve protobuf presence (including
	// a present but empty context) and fall back for uncommon shapes.
	if (message.GetType() == pb.MsgHeartbeat || message.GetType() == pb.MsgHeartbeatResp) &&
		message.LogTerm == nil && message.Index == nil && message.Reject == nil && message.RejectHint == nil {
		size := 5 + protowire.SizeVarint(message.GetTo()) + protowire.SizeVarint(message.GetFrom()) + protowire.SizeVarint(message.GetTerm())
		if message.Commit != nil {
			size += 1 + protowire.SizeVarint(message.GetCommit())
		}
		if message.Context != nil {
			size += 1 + protowire.SizeBytes(contextBytes)
		}
		return size, nil
	}
	size := proto.Size(message)
	if size < 0 || size > raftmodel.MaxInboundMessageBytes || size == math.MaxInt {
		return 0, fmt.Errorf("%w: encoded Raft message exceeds bound", raftmodel.ErrAdmissionBound)
	}
	return size, nil
}
