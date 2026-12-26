package rafttransport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

var (
	// ErrUnauthorized reports a frame whose authenticated node is not the
	// statically registered source, or whose destination is not local.
	ErrUnauthorized = errors.New("rafttransport: unauthorized Raft message")
	// ErrInvalidFrame reports malformed or noncanonical frame bytes.
	ErrInvalidFrame = errors.New("rafttransport: invalid frame")
	// ErrUnsupportedFrame reports a well-formed frame feature this static,
	// ordinary-message transport deliberately does not implement.
	ErrUnsupportedFrame = errors.New("rafttransport: unsupported frame")
	// ErrFrameTooLarge reports a frame or payload above the frozen memory bound.
	ErrFrameTooLarge = errors.New("rafttransport: frame exceeds bound")
)

const (
	// Ordinary Raft frames carry identity and routing, not a second membership
	// generation protocol. Raft reconciles term, log and configuration position.
	FrameHeaderBytes          = 100
	AuthorityFrameHeaderBytes = FrameHeaderBytes + 40
	// QuiescenceFrameHeaderBytes is an ordinary frame header extended by one
	// quiescence marker (term, commit, leader, boot incarnation, offer epoch). The
	// extension is present exactly when frameFlagQuiescence is set.
	QuiescenceFrameHeaderBytes = FrameHeaderBytes + raftmember.QuiescenceMarkerBytes
	// PingPayloadBytes is the node-pair ping payload: the sender's boot
	// incarnation. A ping frame carries no group and no members.
	PingPayloadBytes = 8
	// MaxFrameBytes lets an authenticated stream reader reject a declared length
	// before allocating a frame buffer.
	MaxFrameBytes = AuthorityFrameHeaderBytes + raftmodel.MaxInboundMessageBytes

	frameCodecFormat   uint16 = 2
	frameKindOrdinary  byte   = 1
	frameKindAuthority byte   = 2
	frameKindPing      byte   = 3

	// frameFlagQuiescence marks an ordinary heartbeat or heartbeat-response
	// frame whose header carries a quiescence marker.
	frameFlagQuiescence byte = 1
)

const frameMagicU32 uint32 = 'V'<<24 | 'D'<<16 | 'R'<<8 | 'F'

// Inbound owns Message and detaches it from the caller's frame buffer. Exactly
// one of Message, Authority and a nonzero Ping is set. Node is always the
// authenticated sending node. Quiescence is a value, present (nonzero) only
// beside an// empty-context heartbeat or heartbeat response. A ping has no Group and no
// From: it proves only that Node's process and transport are alive, and Ping
// is that process's boot incarnation.
type Inbound struct {
	Group        raftmember.GroupKey
	From         uint64
	Node         NodeID
	Message      *pb.Message
	Authority    *raftauthority.Message
	Quiescence   raftmember.QuiescenceMarker
	Ping         uint64
	payloadBytes int
	heartbeat    *heartbeatSlot
	control      *raftauthority.MessageSlot
}

// PayloadBytes returns the validated encoded payload size measured by
// DecodeInbound (MeasureOrdinaryMessage for ordinary Raft frames,
// raftauthority.CanonicalMessageBytes for read-authority frames, and
// PingPayloadBytes for pings). Zero indicates an unmeasured caller-constructed
// Inbound.
func (inbound Inbound) PayloadBytes() int {
	return inbound.payloadBytes
}

type frameHeader struct {
	kind        byte
	flags       byte
	group       raftmember.GroupKey
	roster      [32]byte
	version     uint64
	from        uint64
	to          uint64
	payloadSize uint32
}

type outboundFramePlan struct {
	kind        byte
	flags       byte
	destination NodeID
	roster      [32]byte
	version     uint64
	payloadSize int
	frameSize   int
}

// EncodeOutbound appends a canonical current-format frame to dst and returns
// the registered destination node. dst remains unchanged on error.
//
// The frame carries no node identity or authentication material. PeerTLS
// supplies the certificate-derived peer identity out of band.
func (registry *StaticRegistry) EncodeOutbound(
	dst []byte,
	outbound raftmember.OutboundMessage,
) ([]byte, NodeID, error) {
	plan, err := registry.preflightOutbound(outbound)
	if err != nil {
		return dst, NodeID{}, err
	}
	encoded, err := registry.appendOutbound(dst, outbound, plan)
	if err != nil {
		return encoded, NodeID{}, err
	}
	return encoded, plan.destination, nil
}

func (registry *StaticRegistry) preflightOutbound(
	outbound raftmember.OutboundMessage,
) (outboundFramePlan, error) {
	if registry == nil || outboundPayloadCount(outbound) != 1 {
		return outboundFramePlan{}, fmt.Errorf("%w: nil registry or mixed payload", ErrInvalidFrame)
	}
	if err := validateFrameGroup(outbound.Group); err != nil {
		return outboundFramePlan{}, err
	}
	if outbound.Group.ClusterID != registry.trustDomain.ClusterID ||
		outbound.Group.ClusterIncarnation != registry.trustDomain.ClusterIncarnation {
		return outboundFramePlan{}, fmt.Errorf("%w: group trust domain differs", ErrUnauthorized)
	}
	if outbound.From == 0 || outbound.To == 0 || outbound.From == outbound.To {
		return outboundFramePlan{}, fmt.Errorf("%w: outer and protobuf member IDs differ", ErrInvalidFrame)
	}
	if outbound.Message != nil &&
		(outbound.Message.GetFrom() != outbound.From || outbound.Message.GetTo() != outbound.To) {
		return outboundFramePlan{}, fmt.Errorf("%w: outer and protobuf member IDs differ", ErrInvalidFrame)
	}
	fromNode, destination, fromOK, toOK, view, roster, hasRoster := registry.lookupGroupFrameContext(
		outbound.Group, outbound.From, outbound.To,
	)
	local := registry.LocalNode()
	if !fromOK || fromNode != local {
		return outboundFramePlan{}, fmt.Errorf("%w: source member is not local", ErrUnauthorized)
	}
	if !toOK || destination == local {
		return outboundFramePlan{}, fmt.Errorf("%w: destination member is not remote", ErrUnauthorized)
	}
	if view == nil {
		return outboundFramePlan{}, fmt.Errorf("%w: missing committed authority", ErrUnauthorized)
	}
	if outbound.Quiescence.Present() && outbound.Message == nil {
		return outboundFramePlan{}, fmt.Errorf("%w: quiescence marker without a heartbeat", ErrInvalidFrame)
	}
	if outbound.Authority != nil {
		if !hasRoster {
			return outboundFramePlan{}, fmt.Errorf("%w: missing group roster", ErrUnauthorized)
		}
		return registry.preflightAuthorityOutbound(outbound, view, destination, roster)
	}
	size, err := validateAndMeasureOrdinaryMessage(outbound.Message)
	if err != nil {
		return outboundFramePlan{}, err
	}
	if err := validateAuthorizedMessage(view, outbound.Message, true); err != nil {
		if retiredOutboundDestination(view, outbound.Message) {
			return outboundFramePlan{}, fmt.Errorf("%w: %w", err, errRetiredOutboundDestination)
		}
		if retiredOutboundSource(view, outbound.Message) {
			return outboundFramePlan{}, fmt.Errorf("%w: %w", err, errRetiredOutboundSource)
		}
		return outboundFramePlan{}, err
	}
	if size > raftmodel.MaxInboundMessageBytes {
		return outboundFramePlan{}, fmt.Errorf("%w: payload bytes %d", ErrFrameTooLarge, size)
	}
	if outbound.Quiescence.Present() {
		if err := validateQuiescenceMarker(outbound.Quiescence, outbound.Message); err != nil {
			return outboundFramePlan{}, err
		}
		return outboundFramePlan{
			kind: frameKindOrdinary, flags: frameFlagQuiescence, destination: destination,
			payloadSize: size, frameSize: QuiescenceFrameHeaderBytes + size,
		}, nil
	}
	return outboundFramePlan{
		kind:        frameKindOrdinary,
		destination: destination,
		payloadSize: size,
		frameSize:   FrameHeaderBytes + size,
	}, nil
}

func (registry *StaticRegistry) preflightAuthorityOutbound(
	outbound raftmember.OutboundMessage,
	view *authorityView,
	destination NodeID,
	roster [32]byte,
) (outboundFramePlan, error) {
	message := outbound.Authority
	if message == nil || view == nil || roster == ([32]byte{}) {
		return outboundFramePlan{}, fmt.Errorf("%w: authority frame lacks current roster", ErrUnauthorized)
	}
	if err := validateAuthorityGroup(message.Request.Group); err != nil {
		return outboundFramePlan{}, err
	}
	if view.version == 0 || view.roleOf(outbound.From) != MemberVoter ||
		view.roleOf(outbound.To) != MemberVoter {
		return outboundFramePlan{}, fmt.Errorf("%w: authority endpoints are not current voters", ErrUnauthorized)
	}
	request := message.Request
	if request.Group != authorityGroup(outbound.Group) {
		return outboundFramePlan{}, fmt.Errorf("%w: authority group differs from frame group", ErrInvalidFrame)
	}
	switch message.Kind {
	case raftauthority.MessageRequest:
		if request.Holder != outbound.From {
			return outboundFramePlan{}, fmt.Errorf("%w: authority request route", ErrInvalidFrame)
		}
	case raftauthority.MessageGrant:
		if message.Grant.Voter != outbound.From || request.Holder != outbound.To {
			return outboundFramePlan{}, fmt.Errorf("%w: authority grant route", ErrInvalidFrame)
		}
	default:
		return outboundFramePlan{}, fmt.Errorf("%w: unknown authority kind", ErrUnsupportedFrame)
	}
	return outboundFramePlan{
		kind: frameKindAuthority, destination: destination, roster: roster,
		version: view.version, payloadSize: raftauthority.CanonicalMessageBytes,
		frameSize: AuthorityFrameHeaderBytes + raftauthority.CanonicalMessageBytes,
	}, nil
}

func outboundPayloadCount(outbound raftmember.OutboundMessage) int {
	count := 0
	if outbound.Message != nil {
		count++
	}
	if outbound.Authority != nil {
		count++
	}
	return count
}

func authorityGroup(group raftmember.GroupKey) raftauthority.GroupIdentity {
	return raftauthority.GroupIdentity{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
		ShardIncarnation:      group.ShardIncarnation, GroupID: group.GroupID,
	}
}

func validateAuthorityGroup(group raftauthority.GroupIdentity) error {
	if group.ClusterID == ([16]byte{}) || group.ClusterIncarnation == ([16]byte{}) ||
		group.TopologyRecoveryEpoch == 0 || group.ShardIncarnation == ([16]byte{}) ||
		group.GroupID == ([16]byte{}) {
		return fmt.Errorf("%w: incomplete authority group lineage", ErrInvalidFrame)
	}
	return nil
}

func (registry *StaticRegistry) appendOutbound(
	dst []byte,
	outbound raftmember.OutboundMessage,
	plan outboundFramePlan,
) ([]byte, error) {
	headerBytes := FrameHeaderBytes
	if plan.kind == frameKindAuthority {
		headerBytes = AuthorityFrameHeaderBytes
	}
	if plan.flags == frameFlagQuiescence {
		if plan.kind != frameKindOrdinary || !outbound.Quiescence.Present() {
			return dst, ErrUnsupportedFrame
		}
		headerBytes = QuiescenceFrameHeaderBytes
	} else if plan.flags != 0 || outbound.Quiescence.Present() {
		return dst, ErrUnsupportedFrame
	}
	if plan.frameSize < headerBytes || plan.payloadSize != plan.frameSize-headerBytes ||
		len(dst) > math.MaxInt-plan.frameSize {
		return dst, ErrFrameTooLarge
	}
	if plan.kind != frameKindOrdinary && plan.kind != frameKindAuthority {
		return dst, ErrUnsupportedFrame
	}
	if plan.kind == frameKindOrdinary && messageOverlapsAppendRegion(dst, plan.frameSize, outbound.Message) {
		return dst, fmt.Errorf("%w: message aliases frame append region", ErrInvalidFrame)
	}

	start := len(dst)
	// Grow the complete frame before any write. Besides keeping encode
	// allocation-free when the caller sized dst exactly, this prevents a
	// header-only reuse of dst's old backing array from overwriting message
	// slices before MarshalAppend relocates the payload.
	dst = slices.Grow(dst, plan.frameSize)
	// Every header byte is written below. Reslicing the already reserved
	// capacity avoids a variable-sized temporary allocation under race builds.
	dst = dst[:start+headerBytes]
	var err error
	if plan.kind == frameKindAuthority {
		dst, err = raftauthority.AppendCanonical(dst, *outbound.Authority)
		if err != nil {
			return dst[:start], fmt.Errorf("%w: marshal authority message: %w", ErrInvalidFrame, err)
		}
	} else {
		dst = appendCanonicalOrdinaryMessage(dst, outbound.Message)
	}
	if len(dst) != start+plan.frameSize {
		return dst[:start], fmt.Errorf("%w: payload size changed during encode", ErrInvalidFrame)
	}
	header := dst[start : start+headerBytes]
	_ = header[FrameHeaderBytes-1]
	binary.BigEndian.PutUint32(header[0:4], frameMagicU32)
	binary.BigEndian.PutUint16(header[4:6], frameCodecFormat)
	header[6] = plan.kind
	header[7] = plan.flags
	appendGroupKey(header[8:80], outbound.Group)
	binary.BigEndian.PutUint64(header[80:88], outbound.From)
	binary.BigEndian.PutUint64(header[88:96], outbound.To)
	binary.BigEndian.PutUint32(header[96:100], uint32(plan.payloadSize))
	if plan.kind == frameKindAuthority {
		copy(header[100:132], plan.roster[:])
		binary.BigEndian.PutUint64(header[132:140], plan.version)
	}
	if plan.flags == frameFlagQuiescence {
		putQuiescenceMarker(header[100:QuiescenceFrameHeaderBytes], outbound.Quiescence)
	}
	return dst, nil
}

// AppendPing appends one node-pair ping frame carrying the sender's boot
// incarnation. The frame has no group or members; the authenticated stream
// names the sender.
func AppendPing(dst []byte, bootIncarnation uint64) ([]byte, error) {
	if bootIncarnation == 0 {
		return dst, fmt.Errorf("%w: zero boot incarnation", ErrInvalidFrame)
	}
	start := len(dst)
	dst = slices.Grow(dst, FrameHeaderBytes+PingPayloadBytes)
	dst = dst[:start+FrameHeaderBytes+PingPayloadBytes]
	frame := dst[start:]
	clear(frame)
	binary.BigEndian.PutUint32(frame[0:4], frameMagicU32)
	binary.BigEndian.PutUint16(frame[4:6], frameCodecFormat)
	frame[6] = frameKindPing
	binary.BigEndian.PutUint32(frame[96:100], PingPayloadBytes)
	binary.BigEndian.PutUint64(frame[FrameHeaderBytes:], bootIncarnation)
	return dst, nil
}

func putQuiescenceMarker(dst []byte, marker raftmember.QuiescenceMarker) {
	_ = dst[raftmember.QuiescenceMarkerBytes-1]
	binary.BigEndian.PutUint64(dst[0:8], marker.Term)
	binary.BigEndian.PutUint64(dst[8:16], marker.Commit)
	binary.BigEndian.PutUint64(dst[16:24], marker.Leader)
	binary.BigEndian.PutUint64(dst[24:32], marker.Incarnation)
	binary.BigEndian.PutUint64(dst[32:40], marker.Epoch)
}

func openQuiescenceMarker(src []byte) raftmember.QuiescenceMarker {
	_ = src[raftmember.QuiescenceMarkerBytes-1]
	return raftmember.QuiescenceMarker{
		Term:        binary.BigEndian.Uint64(src[0:8]),
		Commit:      binary.BigEndian.Uint64(src[8:16]),
		Leader:      binary.BigEndian.Uint64(src[16:24]),
		Incarnation: binary.BigEndian.Uint64(src[24:32]),
		Epoch:       binary.BigEndian.Uint64(src[32:40]),
	}
}

// validateQuiescenceMarker binds a marker to the exact heartbeat it rides
// on: the leader's heartbeat names itself as Leader, a follower's response
// names its destination, and both carry the message's term.
func validateQuiescenceMarker(marker raftmember.QuiescenceMarker, message *pb.Message) error {
	if !marker.Valid() || !raftmember.CarriesQuiescence(message) || marker.Term != message.GetTerm() {
		return fmt.Errorf("%w: quiescence marker does not match its heartbeat", ErrInvalidFrame)
	}
	switch message.GetType() {
	case pb.MsgHeartbeat:
		if marker.Leader != message.GetFrom() {
			return fmt.Errorf("%w: quiescence offer from a non-leader", ErrInvalidFrame)
		}
	case pb.MsgHeartbeatResp:
		if marker.Leader != message.GetTo() {
			return fmt.Errorf("%w: quiescence echo to a non-leader", ErrInvalidFrame)
		}
	}
	return nil
}

// DecodeInbound admits and decodes one complete canonical frame. The
// authenticated node comes from PeerTLS. This method neither performs TLS nor
// derives identity from frame bytes.
func (registry *StaticRegistry) DecodeInbound(authenticated PeerIdentity, frame []byte) (Inbound, error) {
	return registry.decodeInbound(authenticated, frame, nil, nil)
}

// DecodeInboundInto admits and decodes one complete canonical frame into slab
// when non-nil, avoiding per-frame protobuf allocations for synchronous callers
// that do not retain Inbound.Message or Inbound.Authority across calls.
func (registry *StaticRegistry) DecodeInboundInto(
	authenticated PeerIdentity,
	frame []byte,
	slab *InboundDecodeSlab,
) (Inbound, error) {
	return registry.decodeInbound(authenticated, frame, slab, nil)
}

func (registry *StaticRegistry) decodeInbound(
	authenticated PeerIdentity,
	frame []byte,
	slab *InboundDecodeSlab, pool *heartbeatPool,
) (Inbound, error) {
	if registry == nil || !validPeerIdentity(authenticated) ||
		authenticated.TrustDomain != registry.trustDomain {
		return Inbound{}, fmt.Errorf("%w: missing registry or peer identity", ErrUnauthorized)
	}
	header, payload, err := parseFrame(frame)
	if err != nil {
		return Inbound{}, err
	}
	if header.kind == frameKindPing {
		return Inbound{
			Node:         authenticated.Node,
			Ping:         binary.BigEndian.Uint64(payload),
			payloadBytes: PingPayloadBytes,
		}, nil
	}
	if header.group.ClusterID != registry.trustDomain.ClusterID ||
		header.group.ClusterIncarnation != registry.trustDomain.ClusterIncarnation {
		return Inbound{}, fmt.Errorf("%w: frame trust domain differs", ErrUnauthorized)
	}
	source, destination, srcOK, dstOK, view, roster, hasRoster := registry.lookupGroupFrameContext(
		header.group, header.from, header.to,
	)
	if !srcOK || source != authenticated.Node {
		return Inbound{}, fmt.Errorf("%w: authenticated source is not registered member", ErrUnauthorized)
	}
	if !dstOK || destination != registry.LocalNode() {
		return Inbound{}, fmt.Errorf("%w: target member is not local", ErrUnauthorized)
	}
	if header.kind == frameKindAuthority {
		if !hasRoster || header.roster != roster {
			return Inbound{}, fmt.Errorf("%w: read-authority enrollment digest differs", ErrUnauthorized)
		}
		inbound, err := registry.decodeAuthorityInbound(header, payload, view, slab, pool != nil)
		inbound.Node = authenticated.Node
		return inbound, err
	}

	var heartbeat *heartbeatSlot
	message, err := decodeCanonicalOrdinaryMessage(payload, header.from, header.to, slab, pool, &heartbeat)
	if err != nil {
		return Inbound{}, err
	}
	var marker raftmember.QuiescenceMarker
	if header.flags == frameFlagQuiescence {
		marker = openQuiescenceMarker(frame[FrameHeaderBytes:QuiescenceFrameHeaderBytes])
		if err := validateQuiescenceMarker(marker, message); err != nil {
			if heartbeat != nil {
				heartbeat.put()
			}
			return Inbound{}, err
		}
	}
	if view == nil {
		if heartbeat != nil {
			heartbeat.put()
		}
		return Inbound{}, fmt.Errorf("%w: missing committed membership", ErrUnauthorized)
	}
	measured := len(payload)
	// An append whose preceding index is already below our applied membership
	// cut cannot append anything: Raft answers with its committed index. Strip
	// the entire suffix before handing it to Raft, including any untrusted
	// configuration bytes. This also permits a compacted follower to answer a
	// reconnect probe without retaining an unbounded history of old grants.
	// Current authenticated membership is still checked. No historical sender
	// role is restored, and none of the discarded entries can reach Raft.
	discardCommittedPrefix := view.replay != nil && message.GetType() == pb.MsgApp && message.GetIndex() < view.version
	entries := message.Entries
	if discardCommittedPrefix {
		message.Entries = nil
	}
	authorityErr := validateAuthorizedMessage(view, message, false)
	message.Entries = entries
	if authorityErr != nil {
		retiredResp := message.GetType() == pb.MsgHeartbeatResp && retiredOutboundSource(view, message)
		if heartbeat != nil {
			heartbeat.put()
		}
		if retiredResp {
			// A just-removed member that has not yet applied its removal
			// may still answer or probe with a heartbeat response. It is
			// dropped, not treated as a stream fault.
			return Inbound{}, fmt.Errorf("%w: %w", authorityErr, ErrRetiredSourceResponse)
		}
		return Inbound{}, authorityErr
	}
	if discardCommittedPrefix {
		message.Entries = nil
		if len(entries) != 0 {
			measured = sizeOrdinaryMessage(message)
		}
	}
	inbound := Inbound{
		Group: header.group, From: header.from, Node: authenticated.Node,
		Message: message, payloadBytes: measured, heartbeat: heartbeat,
	}
	if header.flags == frameFlagQuiescence {
		inbound.Quiescence = marker
	}
	return inbound, nil
}

func (registry *StaticRegistry) decodeAuthorityInbound(
	header frameHeader,
	payload []byte,
	view *authorityView,
	slab *InboundDecodeSlab, recycle bool,
) (Inbound, error) {
	if len(payload) != raftauthority.CanonicalMessageBytes {
		return Inbound{}, fmt.Errorf("%w: authority payload bytes %d", ErrUnsupportedFrame, len(payload))
	}
	if view == nil || header.version != view.version {
		return Inbound{}, fmt.Errorf("%w: authority generation is not current", ErrUnauthorized)
	}
	if view.roleOf(header.from) != MemberVoter || view.roleOf(header.to) != MemberVoter {
		return Inbound{}, fmt.Errorf("%w: authority endpoints are not current voters", ErrUnauthorized)
	}
	message, err := raftauthority.OpenCanonical(payload)
	if err != nil {
		return Inbound{}, fmt.Errorf("%w: authority payload: %w", ErrInvalidFrame, err)
	}
	if message.Request.Group != authorityGroup(header.group) {
		return Inbound{}, fmt.Errorf("%w: authority group differs from frame group", ErrInvalidFrame)
	}
	switch message.Kind {
	case raftauthority.MessageRequest:
		if message.Request.Holder != header.from {
			return Inbound{}, fmt.Errorf("%w: authority request route", ErrInvalidFrame)
		}
	case raftauthority.MessageGrant:
		if message.Grant.Voter != header.from || message.Request.Holder != header.to {
			return Inbound{}, fmt.Errorf("%w: authority grant route", ErrInvalidFrame)
		}
	default:
		return Inbound{}, fmt.Errorf("%w: unknown authority kind", ErrUnsupportedFrame)
	}
	if slab != nil {
		slab.authority = message
		return Inbound{
			Group: header.group, From: header.from, Authority: &slab.authority,
			payloadBytes: raftauthority.CanonicalMessageBytes,
		}, nil
	}
	if recycle {
		slot := raftauthority.TakeMessage(message)
		return Inbound{Group: header.group, From: header.from, Authority: &slot.Message, control: slot, payloadBytes: raftauthority.CanonicalMessageBytes}, nil
	}
	owned := new(raftauthority.Message)
	*owned = message
	return Inbound{
		Group: header.group, From: header.from, Authority: owned,
		payloadBytes: raftauthority.CanonicalMessageBytes,
	}, nil
}

func parseFrame(frame []byte) (frameHeader, []byte, error) {
	if len(frame) < FrameHeaderBytes {
		return frameHeader{}, nil, fmt.Errorf("%w: truncated header", ErrInvalidFrame)
	}
	if len(frame) > MaxFrameBytes {
		return frameHeader{}, nil, ErrFrameTooLarge
	}
	_ = frame[FrameHeaderBytes-1]
	if binary.BigEndian.Uint32(frame[0:4]) != frameMagicU32 ||
		binary.BigEndian.Uint16(frame[4:6]) != frameCodecFormat ||
		(frame[6] != frameKindOrdinary && frame[6] != frameKindAuthority && frame[6] != frameKindPing) ||
		(frame[7] != 0 && !(frame[6] == frameKindOrdinary && frame[7] == frameFlagQuiescence)) {
		return frameHeader{}, nil, fmt.Errorf("%w: magic, format, kind, or flags", ErrUnsupportedFrame)
	}
	if frame[6] == frameKindPing {
		return parsePingFrame(frame)
	}
	header := frameHeader{
		kind:        frame[6],
		flags:       frame[7],
		group:       openGroupKey(frame[8:80]),
		from:        binary.BigEndian.Uint64(frame[80:88]),
		to:          binary.BigEndian.Uint64(frame[88:96]),
		payloadSize: binary.BigEndian.Uint32(frame[96:100]),
	}
	headerBytes := FrameHeaderBytes
	if header.kind == frameKindAuthority {
		headerBytes = AuthorityFrameHeaderBytes
		if len(frame) < headerBytes {
			return frameHeader{}, nil, fmt.Errorf("%w: truncated authority header", ErrInvalidFrame)
		}
		copy(header.roster[:], frame[100:132])
		header.version = binary.BigEndian.Uint64(frame[132:140])
		if header.version == 0 || header.roster == ([32]byte{}) {
			return frameHeader{}, nil, fmt.Errorf("%w: missing authority fence", ErrInvalidFrame)
		}
	}
	if header.flags == frameFlagQuiescence {
		headerBytes = QuiescenceFrameHeaderBytes
		if len(frame) < headerBytes {
			return frameHeader{}, nil, fmt.Errorf("%w: truncated quiescence header", ErrInvalidFrame)
		}
		if !openQuiescenceMarker(frame[FrameHeaderBytes:QuiescenceFrameHeaderBytes]).Valid() {
			return frameHeader{}, nil, fmt.Errorf("%w: noncanonical quiescence marker", ErrInvalidFrame)
		}
	}
	if err := validateFrameGroup(header.group); err != nil {
		return frameHeader{}, nil, err
	}
	if header.from == 0 || header.to == 0 || header.from == header.to {
		return frameHeader{}, nil, fmt.Errorf("%w: invalid member IDs", ErrInvalidFrame)
	}
	if uint64(header.payloadSize) > uint64(raftmodel.MaxInboundMessageBytes) {
		return frameHeader{}, nil, ErrFrameTooLarge
	}
	if len(frame)-headerBytes != int(header.payloadSize) {
		return frameHeader{}, nil, fmt.Errorf("%w: payload length mismatch", ErrInvalidFrame)
	}
	return header, frame[headerBytes:], nil
}

// parsePingFrame admits one exact node-pair ping: a zero group, zero members
// and an eight-byte nonzero boot incarnation.
func parsePingFrame(frame []byte) (frameHeader, []byte, error) {
	if len(frame) != FrameHeaderBytes+PingPayloadBytes ||
		binary.BigEndian.Uint32(frame[96:100]) != PingPayloadBytes {
		return frameHeader{}, nil, fmt.Errorf("%w: ping frame length", ErrInvalidFrame)
	}
	_ = frame[95]
	nonzero := binary.NativeEndian.Uint64(frame[8:16]) |
		binary.NativeEndian.Uint64(frame[16:24]) |
		binary.NativeEndian.Uint64(frame[24:32]) |
		binary.NativeEndian.Uint64(frame[32:40]) |
		binary.NativeEndian.Uint64(frame[40:48]) |
		binary.NativeEndian.Uint64(frame[48:56]) |
		binary.NativeEndian.Uint64(frame[56:64]) |
		binary.NativeEndian.Uint64(frame[64:72]) |
		binary.NativeEndian.Uint64(frame[72:80]) |
		binary.NativeEndian.Uint64(frame[80:88]) |
		binary.NativeEndian.Uint64(frame[88:96])
	if nonzero != 0 {
		return frameHeader{}, nil, fmt.Errorf("%w: ping frame carries routing", ErrInvalidFrame)
	}
	payload := frame[FrameHeaderBytes:]
	if binary.BigEndian.Uint64(payload) == 0 {
		return frameHeader{}, nil, fmt.Errorf("%w: zero boot incarnation", ErrInvalidFrame)
	}
	return frameHeader{kind: frameKindPing, payloadSize: PingPayloadBytes}, payload, nil
}

func appendGroupKey(dst []byte, group raftmember.GroupKey) {
	_ = dst[71]
	copy(dst[0:16], group.ClusterID[:])
	copy(dst[16:32], group.ClusterIncarnation[:])
	binary.BigEndian.PutUint64(dst[32:40], group.TopologyRecoveryEpoch)
	copy(dst[40:56], group.ShardIncarnation[:])
	copy(dst[56:72], group.GroupID[:])
}

func openGroupKey(src []byte) raftmember.GroupKey {
	_ = src[71]
	var group raftmember.GroupKey
	copy(group.ClusterID[:], src[0:16])
	copy(group.ClusterIncarnation[:], src[16:32])
	group.TopologyRecoveryEpoch = binary.BigEndian.Uint64(src[32:40])
	copy(group.ShardIncarnation[:], src[40:56])
	copy(group.GroupID[:], src[56:72])
	return group
}

func validateFrameGroup(group raftmember.GroupKey) error {
	if group.ClusterID == ([16]byte{}) ||
		group.ClusterIncarnation == ([16]byte{}) ||
		group.TopologyRecoveryEpoch == 0 ||
		group.ShardIncarnation == ([16]byte{}) ||
		group.GroupID == ([16]byte{}) {
		return fmt.Errorf("%w: incomplete group lineage", ErrInvalidFrame)
	}
	return nil
}

func classifyOrdinaryError(err error) error {
	if errors.Is(err, raftmodel.ErrAdmissionBound) {
		return fmt.Errorf("%w: %w", ErrFrameTooLarge, err)
	}
	var unsupported *raftmodel.UnsupportedError
	if errors.As(err, &unsupported) {
		return fmt.Errorf("%w: %w", ErrUnsupportedFrame, err)
	}
	return fmt.Errorf("%w: %w", ErrInvalidFrame, err)
}

func messageOverlapsAppendRegion(dst []byte, count int, message *pb.Message) bool {
	if count <= 0 || count > cap(dst)-len(dst) {
		return false
	}
	region := dst[len(dst) : len(dst)+count : len(dst)+count]
	if byteSlicesOverlap(region, message.GetContext()) {
		return true
	}
	for _, entry := range message.GetEntries() {
		if byteSlicesOverlap(region, entry.GetData()) {
			return true
		}
	}
	return false
}

func byteSlicesOverlap(left, right []byte) bool {
	if len(left) == 0 || len(right) == 0 {
		return false
	}
	leftStart := uintptr(unsafe.Pointer(unsafe.SliceData(left)))
	rightStart := uintptr(unsafe.Pointer(unsafe.SliceData(right)))
	if leftStart <= rightStart {
		return rightStart-leftStart < uintptr(len(left))
	}
	return leftStart-rightStart < uintptr(len(right))
}

func validateAuthorizedMessage(
	view *authorityView,
	message *pb.Message,
	outbound bool,
) error {
	if view == nil {
		return fmt.Errorf("%w: missing dynamic authority", ErrUnauthorized)
	}
	fromRole := view.roleOf(message.GetFrom())
	toRole := view.roleOf(message.GetTo())
	if len(message.Entries) != 0 {
		if _, err := validateAuthorizedConfiguration(view, message.Entries); err != nil {
			return err
		}
	}
	msgType := message.GetType()
	switch msgType {
	case pb.MsgApp, pb.MsgHeartbeat, pb.MsgAppResp, pb.MsgHeartbeatResp:
		if fromRole == MemberEnrolled {
			fromRole = replicationRole(view, message.GetFrom())
		}
		if toRole == MemberEnrolled {
			toRole = replicationRole(view, message.GetTo())
		}
	}
	if fromRole == MemberEnrolled || toRole == MemberEnrolled {
		return fmt.Errorf("%w: member lacks committed role", ErrUnauthorized)
	}
	switch msgType {
	case pb.MsgApp, pb.MsgHeartbeat:
		// Raft members are authenticated, non-Byzantine participants. A
		// receiver may still know a newly elected leader as a learner because
		// it missed promotion. Admit replication to Raft so term/log checks
		// can reconcile that state; do not publish a voter or serving role.
		// The local producer still requires its own committed voter role.
		if outbound && view.roleOf(message.GetFrom()) != MemberVoter ||
			fromRole != MemberVoter && fromRole != MemberLearner {
			return fmt.Errorf("%w: learner cannot originate leader message", ErrUnauthorized)
		}
	case pb.MsgAppResp, pb.MsgHeartbeatResp:
		if toRole != MemberVoter && toRole != MemberLearner {
			return fmt.Errorf("%w: response target is not a member", ErrUnauthorized)
		}
	case pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp:
		if !votingMember(view, message.GetFrom()) || !votingMember(view, message.GetTo()) {
			return fmt.Errorf("%w: vote traffic requires voters", ErrUnauthorized)
		}
		if outbound && (msgType == pb.MsgVote || msgType == pb.MsgPreVote) && fromRole != MemberVoter {
			return fmt.Errorf("%w: local learner cannot campaign", ErrUnauthorized)
		}
	case pb.MsgTimeoutNow:
		if fromRole != MemberVoter || toRole != MemberVoter {
			return fmt.Errorf("%w: leader-transfer traffic requires voters", ErrUnauthorized)
		}
	default:
		return fmt.Errorf("%w: ordinary type %s", ErrUnsupportedFrame, msgType)
	}
	return nil
}

// Membership grants are the sole enrollment authority for replication. A
// disconnected follower can miss addition and promotion before that exact
// target becomes leader. Merely adding an endpoint or retaining an old grant
// does not authorize it: the grant must still name this exact initial cut.
func replicationRole(view *authorityView, member uint64) MemberRole {
	if role := view.roleOf(member); role != MemberEnrolled {
		return role
	}
	if member == view.grant.TargetMember && view.grant.Valid() &&
		view.version == view.grant.InitialReplicaSetVersion &&
		exactInitialGrantCut(view.roles, view.grant) {
		return MemberLearner
	}
	return MemberEnrolled
}

func votingMember(view *authorityView, member uint64) bool {
	role := view.roleOf(member)
	if role == MemberVoter {
		return true
	}
	return role == MemberLearner && view.promotion != nil &&
		view.promotion.TargetMember == member && view.grant.TargetMember == member &&
		view.promotion.AuthorizationDigest == view.grant.Digest() &&
		view.promotion.Version > view.version
}

// Configuration authorization is local to one append. It validates an exact
// installed grant's ordered transitions without retaining projected membership
// or authorizing any sender role. Historical entries require durable replay or
// the same grant's already applied result.
func validateAuthorizedConfiguration(view *authorityView, entries []*pb.Entry) (bool, error) {
	found := false
	stage := grantConfigurationStage(view)
	future := 0
	for _, entry := range entries {
		if entry.GetType() == pb.EntryNormal {
			continue
		}
		change, member, digest, err := openSingleConfChange(entry)
		if err != nil {
			return false, fmt.Errorf("%w: malformed configuration", ErrUnauthorized)
		}
		if entry.GetIndex() != 0 && entry.GetIndex() <= view.version {
			if view.replay != nil && view.replay.MatchesCommittedConfiguration(entry, view.version) ||
				authorizedCommittedConfReplay(view, change, member, digest) {
				found = true
				continue
			}
			return false, fmt.Errorf("%w: unproven historical configuration", ErrUnauthorized)
		}
		if !view.grant.Valid() || view.grant.Digest() != digest || future == 3 {
			return false, fmt.Errorf("%w: configuration differs from installed grant", ErrUnauthorized)
		}
		valid := stage == 0 && change == pb.ConfChangeAddLearnerNode && member == view.grant.TargetMember ||
			stage == 1 && change == pb.ConfChangeAddNode && member == view.grant.TargetMember ||
			stage == 2 && change == pb.ConfChangeRemoveNode && member == view.grant.SourceMember
		if !valid {
			return false, fmt.Errorf("%w: configuration is outside ordered grant", ErrUnauthorized)
		}
		stage++
		future++
		found = true
	}
	return found, nil
}

func grantConfigurationStage(view *authorityView) int {
	switch view.roleOf(view.grant.TargetMember) {
	case MemberEnrolled:
		return 0
	case MemberLearner:
		return 1
	case MemberVoter:
		if view.roleOf(view.grant.SourceMember) == MemberVoter {
			return 2
		}
		return 3
	default:
		return -1
	}
}

// A restarted/snapshot-installed member has its committed roles but not the
// previous in-memory authority view. Raft may still probe it with an append
// containing that already committed transition. The exact retained grant and
// resulting roles authorize only historical entries; they do not grant a new
// transition, a past sender role, or an older frame generation.
func authorizedCommittedConfReplay(
	view *authorityView,
	change pb.ConfChangeType,
	member uint64,
	digest [raftmember.MembershipTransitionDigestBytes]byte,
) bool {
	grant := view.grant
	if grant == (membershipgrant.Grant{}) || grant.Digest() != digest {
		return false
	}
	targetRole := view.roleOf(grant.TargetMember)
	switch change {
	case pb.ConfChangeAddLearnerNode:
		return member == grant.TargetMember && (targetRole == MemberLearner || targetRole == MemberVoter)
	case pb.ConfChangeAddNode:
		return member == grant.TargetMember && targetRole == MemberVoter
	case pb.ConfChangeRemoveNode:
		sourcePresent := view.roleOf(grant.SourceMember) != MemberEnrolled
		if !sourcePresent {
			_, sourcePresent = view.roles[grant.SourceMember]
		}
		return member == grant.SourceMember && targetRole == MemberVoter && !sourcePresent
	default:
		return false
	}
}

func openSingleConfChange(
	entry *pb.Entry,
) (pb.ConfChangeType, uint64, [raftmember.MembershipTransitionDigestBytes]byte, error) {
	var zero [raftmember.MembershipTransitionDigestBytes]byte
	if entry == nil {
		return 0, 0, zero, ErrInvalidFrame
	}
	data := entry.GetData()
	var (
		changeType pb.ConfChangeType
		member     uint64
		lastField  protowire.Number
		context    []byte
	)
	switch entry.GetType() {
	case pb.EntryConfChange:
		for len(data) != 0 {
			num, wt, tagLen, err := consumeCanonicalTag(data)
			if err != nil || tagLen != 1 || num < 1 || num > 4 || num <= lastField {
				return 0, 0, zero, ErrInvalidFrame
			}
			lastField = num
			data = data[tagLen:]
			switch num {
			case 1, 2, 3:
				if wt != protowire.VarintType {
					return 0, 0, zero, ErrInvalidFrame
				}
				v, n, err := consumeCanonicalVarint(data)
				if err != nil {
					return 0, 0, zero, ErrInvalidFrame
				}
				if num == 2 {
					if uint64(int64(int32(v))) != v {
						return 0, 0, zero, ErrInvalidFrame
					}
					changeType = pb.ConfChangeType(int32(v))
				} else if num == 3 {
					member = v
				}
				data = data[n:]
			case 4:
				if wt != protowire.BytesType {
					return 0, 0, zero, ErrInvalidFrame
				}
				b, n, err := consumeCanonicalBytes(data)
				if err != nil || len(b) != raftmember.MembershipTransitionDigestBytes {
					return 0, 0, zero, ErrInvalidFrame
				}
				context = b
				data = data[n:]
			}
		}
		if context == nil {
			return 0, 0, zero, ErrInvalidFrame
		}
		copy(zero[:], context)
		return changeType, member, zero, nil
	case pb.EntryConfChangeV2:
		var hasChange bool
		for len(data) != 0 {
			num, wt, tagLen, err := consumeCanonicalTag(data)
			if err != nil || tagLen != 1 || num < 1 || num > 3 || num <= lastField {
				return 0, 0, zero, ErrInvalidFrame
			}
			lastField = num
			data = data[tagLen:]
			switch num {
			case 1:
				if wt != protowire.VarintType {
					return 0, 0, zero, ErrInvalidFrame
				}
				v, n, err := consumeCanonicalVarint(data)
				if err != nil || v != uint64(pb.ConfChangeTransition_ConfChangeTransitionAuto) {
					return 0, 0, zero, ErrInvalidFrame
				}
				data = data[n:]
			case 2:
				if wt != protowire.BytesType {
					return 0, 0, zero, ErrInvalidFrame
				}
				b, n, err := consumeCanonicalBytes(data)
				if err != nil {
					return 0, 0, zero, ErrInvalidFrame
				}
				var singleLast protowire.Number
				for len(b) != 0 {
					snum, swt, stagLen, serr := consumeCanonicalTag(b)
					if serr != nil || stagLen != 1 || snum < 1 || snum > 2 || snum <= singleLast || swt != protowire.VarintType {
						return 0, 0, zero, ErrInvalidFrame
					}
					singleLast = snum
					b = b[stagLen:]
					sv, sn, serr := consumeCanonicalVarint(b)
					if serr != nil {
						return 0, 0, zero, ErrInvalidFrame
					}
					if snum == 1 {
						if uint64(int64(int32(sv))) != sv {
							return 0, 0, zero, ErrInvalidFrame
						}
						changeType = pb.ConfChangeType(int32(sv))
					} else {
						member = sv
					}
					b = b[sn:]
				}
				hasChange = true
				data = data[n:]
			case 3:
				if wt != protowire.BytesType {
					return 0, 0, zero, ErrInvalidFrame
				}
				b, n, err := consumeCanonicalBytes(data)
				if err != nil || len(b) != raftmember.MembershipTransitionDigestBytes {
					return 0, 0, zero, ErrInvalidFrame
				}
				context = b
				data = data[n:]
			}
		}
		if !hasChange || context == nil {
			return 0, 0, zero, ErrInvalidFrame
		}
		copy(zero[:], context)
		return changeType, member, zero, nil
	default:
		return 0, 0, zero, ErrInvalidFrame
	}
}
