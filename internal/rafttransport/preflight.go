package rafttransport

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// Protobuf single-byte tags for ordinary pb.Message fields (1..12).
	tagMsgType       = byte(1<<3 | protowire.VarintType)  // 0x08
	tagMsgTo         = byte(2<<3 | protowire.VarintType)  // 0x10
	tagMsgFrom       = byte(3<<3 | protowire.VarintType)  // 0x18
	tagMsgTerm       = byte(4<<3 | protowire.VarintType)  // 0x20
	tagMsgLogTerm    = byte(5<<3 | protowire.VarintType)  // 0x28
	tagMsgIndex      = byte(6<<3 | protowire.VarintType)  // 0x30
	tagMsgEntries    = byte(7<<3 | protowire.BytesType)   // 0x3a
	tagMsgCommit     = byte(8<<3 | protowire.VarintType)  // 0x40
	tagMsgReject     = byte(10<<3 | protowire.VarintType) // 0x50
	tagMsgRejectHint = byte(11<<3 | protowire.VarintType) // 0x58
	tagMsgContext    = byte(12<<3 | protowire.BytesType)  // 0x62

	// Protobuf single-byte tags for pb.Entry fields (1..4).
	tagEntryType  = byte(1<<3 | protowire.VarintType) // 0x08
	tagEntryTerm  = byte(2<<3 | protowire.VarintType) // 0x10
	tagEntryIndex = byte(3<<3 | protowire.VarintType) // 0x18
	tagEntryData  = byte(4<<3 | protowire.BytesType)  // 0x22

	inlineContextBytes = 64

	// Bounded retention caps for InboundDecodeSlab.Reset() so one oversized
	// append frame never pins megabytes of entry/data buffers indefinitely.
	maxRetainedSlabEntries      = 64
	maxRetainedSlabDataBytes    = 64 << 10
	maxRetainedSlabContextBytes = 1024
)

var emptyProtoBytes = []byte{}

func isLocalRaftTarget(id uint64) bool {
	return id == math.MaxUint64 || id == math.MaxUint64-1
}

type decodedMessageSlab struct {
	msg        pb.Message
	msgType    pb.MessageType
	to         uint64
	from       uint64
	term       uint64
	logTerm    uint64
	index      uint64
	commit     uint64
	rejectHint uint64
	reject     bool
}

type decodedMessageWithContextSlab struct {
	decodedMessageSlab
	contextBuf [inlineContextBytes]byte
}

type decodedEntrySlab struct {
	entry     pb.Entry
	entryType pb.EntryType
	term      uint64
	index     uint64
}

// InboundDecodeSlab owns reusable backing storage for StaticRegistry.DecodeInboundInto.
// Callers that process each Inbound synchronously without retaining Inbound.Message
// or Inbound.Authority across calls avoid per-frame protobuf allocations.
// Call Reset between frames (or rely on DecodeInboundInto, which scrubs prior
// state and enforces bounded capacity caps automatically).
type InboundDecodeSlab struct {
	box             decodedMessageWithContextSlab
	authority       raftauthority.Message
	entries         []decodedEntrySlab
	entryPtrs       []*pb.Entry
	entryData       []byte
	contextOverflow []byte
}

// Reset scrubs pointer references and releases oversized backing buffers above
// the bounded retention ceiling so one large append never pins megabytes.
func (slab *InboundDecodeSlab) Reset() {
	if slab == nil {
		return
	}
	slab.box.msg = pb.Message{}
	slab.authority = raftauthority.Message{}
	if cap(slab.entries) > maxRetainedSlabEntries {
		slab.entries = nil
		slab.entryPtrs = nil
	} else {
		clear(slab.entries)
		slab.entries = slab.entries[:0]
		clear(slab.entryPtrs)
		slab.entryPtrs = slab.entryPtrs[:0]
	}
	if cap(slab.entryData) > maxRetainedSlabDataBytes {
		slab.entryData = nil
	} else {
		slab.entryData = slab.entryData[:0]
	}
	if cap(slab.contextOverflow) > maxRetainedSlabContextBytes {
		slab.contextOverflow = nil
	} else {
		slab.contextOverflow = slab.contextOverflow[:0]
	}
}

func sizeOrdinaryEntry(entry *pb.Entry) int {
	size := 0
	if entry.Type != nil {
		size += 1 + protowire.SizeVarint(uint64(int64(int32(*entry.Type))))
	}
	if entry.Term != nil {
		size += 1 + protowire.SizeVarint(*entry.Term)
	}
	if entry.Index != nil {
		size += 1 + protowire.SizeVarint(*entry.Index)
	}
	if entry.Data != nil {
		n := len(entry.Data)
		size += 1 + protowire.SizeVarint(uint64(n)) + n
	}
	return size
}

func sizeOrdinaryMessage(m *pb.Message) int {
	size := 0
	if m.Type != nil {
		size += 1 + protowire.SizeVarint(uint64(int64(int32(*m.Type))))
	}
	if m.To != nil {
		size += 1 + protowire.SizeVarint(*m.To)
	}
	if m.From != nil {
		size += 1 + protowire.SizeVarint(*m.From)
	}
	if m.Term != nil {
		size += 1 + protowire.SizeVarint(*m.Term)
	}
	if m.LogTerm != nil {
		size += 1 + protowire.SizeVarint(*m.LogTerm)
	}
	if m.Index != nil {
		size += 1 + protowire.SizeVarint(*m.Index)
	}
	for _, entry := range m.Entries {
		es := sizeOrdinaryEntry(entry)
		size += 1 + protowire.SizeVarint(uint64(es)) + es
	}
	if m.Commit != nil {
		size += 1 + protowire.SizeVarint(*m.Commit)
	}
	if m.Reject != nil {
		size += 2
	}
	if m.RejectHint != nil {
		size += 1 + protowire.SizeVarint(*m.RejectHint)
	}
	if m.Context != nil {
		n := len(m.Context)
		size += 1 + protowire.SizeVarint(uint64(n)) + n
	}
	return size
}

// validateAndMeasureOrdinaryMessage enforces the exact same semantic and size
// invariants as raftmember.MeasureOrdinaryMessage without protobuf reflection
// sizing overhead.
func validateAndMeasureOrdinaryMessage(message *pb.Message) (int, error) {
	if message == nil {
		return 0, fmt.Errorf("%w: nil Raft message", ErrInvalidFrame)
	}
	msgType := message.GetType()
	if msgType == pb.MsgSnap || message.Snapshot != nil {
		return 0, fmt.Errorf("%w: snapshot message in ordinary transport", ErrUnsupportedFrame)
	}
	if len(message.Responses) != 0 || message.Vote != nil {
		return 0, fmt.Errorf("%w: ordinary message carries recursive or local-storage fields", ErrInvalidFrame)
	}
	if len(message.ProtoReflect().GetUnknown()) != 0 {
		return 0, fmt.Errorf("%w: ordinary message has unknown protobuf fields", ErrInvalidFrame)
	}
	from := message.GetFrom()
	to := message.GetTo()
	if from == 0 || isLocalRaftTarget(from) || to == 0 || isLocalRaftTarget(to) || from == to {
		return 0, fmt.Errorf("%w: ordinary message has invalid peer identity", ErrInvalidFrame)
	}
	switch msgType {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp,
		pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgPreVote, pb.MsgPreVoteResp,
		pb.MsgTimeoutNow:
	default:
		return 0, fmt.Errorf("%w: ordinary message type %s", ErrUnsupportedFrame, msgType)
	}
	term := message.GetTerm()
	index := message.GetIndex()
	logTerm := message.GetLogTerm()
	commit := message.GetCommit()
	if term == 0 || term == math.MaxUint64 ||
		index == math.MaxUint64 || logTerm == math.MaxUint64 || commit == math.MaxUint64 {
		return 0, fmt.Errorf("%w: ordinary message has invalid Raft term or terminal index", ErrInvalidFrame)
	}
	if msgType == pb.MsgTimeoutNow &&
		(message.Type == nil || message.From == nil || message.To == nil || message.Term == nil ||
			message.LogTerm != nil || message.Index != nil || len(message.Entries) != 0 ||
			message.Commit != nil || message.Snapshot != nil || message.Reject != nil ||
			message.RejectHint != nil || len(message.Context) != 0 || message.Vote != nil ||
			len(message.Responses) != 0) {
		return 0, fmt.Errorf("%w: malformed leader-transfer message", ErrInvalidFrame)
	}
	if len(message.Entries) > raftmodel.MaxMessageEntries {
		return 0, fmt.Errorf("%w: too many Raft entries", ErrFrameTooLarge)
	}
	if len(message.Entries) != 0 && msgType != pb.MsgApp {
		return 0, fmt.Errorf("%w: non-append ordinary message carries entries", ErrInvalidFrame)
	}
	contextBytes := len(message.Context)
	switch msgType {
	case pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgVote, pb.MsgPreVote:
		if contextBytes > raftmodel.MaxReadContextBytes {
			return 0, fmt.Errorf("%w: Raft context exceeds bound", ErrFrameTooLarge)
		}
	default:
		if contextBytes != 0 {
			return 0, fmt.Errorf("%w: ordinary message has unexpected context", ErrInvalidFrame)
		}
	}

	size := 0
	if message.Type != nil {
		size += 1 + protowire.SizeVarint(uint64(int64(int32(*message.Type))))
	}
	if message.To != nil {
		size += 1 + protowire.SizeVarint(*message.To)
	}
	if message.From != nil {
		size += 1 + protowire.SizeVarint(*message.From)
	}
	if message.Term != nil {
		size += 1 + protowire.SizeVarint(*message.Term)
	}
	if message.LogTerm != nil {
		size += 1 + protowire.SizeVarint(*message.LogTerm)
	}
	if message.Index != nil {
		size += 1 + protowire.SizeVarint(*message.Index)
	}
	payloadBytes := int64(0)
	previousIndex := index
	previousTerm := logTerm
	for _, entry := range message.Entries {
		if entry == nil || len(entry.ProtoReflect().GetUnknown()) != 0 {
			return 0, fmt.Errorf("%w: ordinary message has nil or unknown-field entry", ErrInvalidFrame)
		}
		entryType := entry.GetType()
		entryIndex := entry.GetIndex()
		entryTerm := entry.GetTerm()
		if entryType < pb.EntryNormal || entryType > pb.EntryConfChangeV2 ||
			entryIndex == 0 || entryIndex == math.MaxUint64 ||
			entryTerm == 0 || entryTerm == math.MaxUint64 ||
			previousIndex == math.MaxUint64 || entryIndex != previousIndex+1 ||
			entryTerm < previousTerm || entryTerm > term ||
			len(entry.Data) > raftmodel.MaxProposalBytes {
			return 0, fmt.Errorf("%w: ordinary message has malformed entry", ErrInvalidFrame)
		}
		dataBytes := int64(len(entry.Data))
		if dataBytes > raftmodel.MaxPendingInputBytes-payloadBytes {
			return 0, fmt.Errorf("%w: aggregate Raft payload exceeds bound", ErrFrameTooLarge)
		}
		payloadBytes += dataBytes
		previousIndex = entryIndex
		previousTerm = entryTerm
		es := sizeOrdinaryEntry(entry)
		size += 1 + protowire.SizeVarint(uint64(es)) + es
	}
	if message.Commit != nil {
		size += 1 + protowire.SizeVarint(*message.Commit)
	}
	if message.Reject != nil {
		size += 2
	}
	if message.RejectHint != nil {
		size += 1 + protowire.SizeVarint(*message.RejectHint)
	}
	if message.Context != nil {
		size += 1 + protowire.SizeVarint(uint64(contextBytes)) + contextBytes
	}
	if size < 0 || size > raftmodel.MaxInboundMessageBytes {
		return 0, fmt.Errorf("%w: encoded Raft message exceeds bound", ErrFrameTooLarge)
	}
	return size, nil
}

// appendCanonicalVarint avoids protowire.AppendVarint overhead for the common
// single-byte varints (small IDs, terms, enum values, and lengths).
func appendCanonicalVarint(dst []byte, v uint64) []byte {
	if v < 0x80 {
		return append(dst, byte(v))
	}
	return protowire.AppendVarint(dst, v)
}

func fastVarint(src []byte) (uint64, int) {
	if src[0] < 0x80 {
		return uint64(src[0]), 1
	}
	return protowire.ConsumeVarint(src)
}

// appendCanonicalOrdinaryMessage appends the exact canonical deterministic
// proto2 wire encoding of a validated ordinary pb.Message directly into dst.
func appendCanonicalOrdinaryMessage(dst []byte, m *pb.Message) []byte {
	if m.Type != nil {
		dst = append(dst, tagMsgType)
		dst = appendCanonicalVarint(dst, uint64(int64(int32(*m.Type))))
	}
	if m.To != nil {
		dst = append(dst, tagMsgTo)
		dst = appendCanonicalVarint(dst, *m.To)
	}
	if m.From != nil {
		dst = append(dst, tagMsgFrom)
		dst = appendCanonicalVarint(dst, *m.From)
	}
	if m.Term != nil {
		dst = append(dst, tagMsgTerm)
		dst = appendCanonicalVarint(dst, *m.Term)
	}
	if m.LogTerm != nil {
		dst = append(dst, tagMsgLogTerm)
		dst = appendCanonicalVarint(dst, *m.LogTerm)
	}
	if m.Index != nil {
		dst = append(dst, tagMsgIndex)
		dst = appendCanonicalVarint(dst, *m.Index)
	}
	for _, entry := range m.Entries {
		es := sizeOrdinaryEntry(entry)
		dst = append(dst, tagMsgEntries)
		dst = appendCanonicalVarint(dst, uint64(es))
		if entry.Type != nil {
			dst = append(dst, tagEntryType)
			dst = appendCanonicalVarint(dst, uint64(int64(int32(*entry.Type))))
		}
		if entry.Term != nil {
			dst = append(dst, tagEntryTerm)
			dst = appendCanonicalVarint(dst, *entry.Term)
		}
		if entry.Index != nil {
			dst = append(dst, tagEntryIndex)
			dst = appendCanonicalVarint(dst, *entry.Index)
		}
		if entry.Data != nil {
			dst = append(dst, tagEntryData)
			dst = appendCanonicalVarint(dst, uint64(len(entry.Data)))
			dst = append(dst, entry.Data...)
		}
	}
	if m.Commit != nil {
		dst = append(dst, tagMsgCommit)
		dst = appendCanonicalVarint(dst, *m.Commit)
	}
	if m.Reject != nil {
		var b byte
		if *m.Reject {
			b = 1
		}
		dst = append(dst, tagMsgReject, b)
	}
	if m.RejectHint != nil {
		dst = append(dst, tagMsgRejectHint)
		dst = appendCanonicalVarint(dst, *m.RejectHint)
	}
	if m.Context != nil {
		dst = append(dst, tagMsgContext)
		dst = appendCanonicalVarint(dst, uint64(len(m.Context)))
		dst = append(dst, m.Context...)
	}
	return dst
}

// decodeCanonicalOrdinaryMessage fuses canonical protobuf preflight, proto2
// unmarshaling, and ordinary-message semantic validation into a single fast
// pass. On any error it allocates nothing. When slab is non-nil it populates
// slab in place (0 allocs/op on warm paths); when slab is nil it allocates a
// single detached slab for all scalar fields and inline context bytes.
func decodeCanonicalOrdinaryMessage(
	payload []byte,
	expectedFrom, expectedTo uint64,
	slab *InboundDecodeSlab, pool *heartbeatPool, slot **heartbeatSlot,
) (*pb.Message, error) {
	if len(payload) > raftmodel.MaxInboundMessageBytes {
		return nil, fmt.Errorf("%w: encoded Raft message exceeds bound", ErrFrameTooLarge)
	}
	var (
		seen        uint16
		lastNumber  protowire.Number
		msgType     pb.MessageType
		toVal       uint64
		fromVal     uint64
		termVal     uint64
		logTermVal  uint64
		indexVal    uint64
		commitVal   uint64
		rejectVal   bool
		rejectHint  uint64
		hasContext  bool
		rawContext  []byte
		entryCount  int
		totalData   int64
		entriesHead []byte
	)
	rest := payload
	for len(rest) != 0 {
		number, wireType, tagBytes, err := consumeCanonicalTag(rest)
		if err != nil {
			return nil, err
		}
		if number == 9 || number == 13 || number == 14 {
			return nil, fmt.Errorf("%w: snapshot, local vote, or recursive response field", ErrUnsupportedFrame)
		}
		if number < 1 || number > 14 {
			return nil, fmt.Errorf("%w: unknown protobuf field %d", ErrInvalidFrame, number)
		}
		if number == 7 {
			if number < lastNumber {
				return nil, fmt.Errorf("%w: noncanonical protobuf field order", ErrInvalidFrame)
			}
			if entryCount == 0 {
				entriesHead = rest
			}
		} else {
			bit := uint16(1) << number
			if seen&bit != 0 {
				return nil, fmt.Errorf("%w: duplicate protobuf field %d", ErrInvalidFrame, number)
			}
			if number <= lastNumber {
				return nil, fmt.Errorf("%w: noncanonical protobuf field order", ErrInvalidFrame)
			}
			seen |= bit
		}
		lastNumber = number
		rest = rest[tagBytes:]

		switch number {
		case 1, 2, 3, 4, 5, 6, 8, 10, 11:
			if wireType != protowire.VarintType {
				return nil, wrongWireType(number, wireType)
			}
			value, consumed, err := consumeCanonicalVarint(rest)
			if err != nil {
				return nil, err
			}
			switch number {
			case 1:
				if uint64(int64(int32(value))) != value {
					return nil, fmt.Errorf("%w: noncanonical enum varint", ErrInvalidFrame)
				}
				msgType = pb.MessageType(int32(value))
			case 2:
				toVal = value
			case 3:
				fromVal = value
			case 4:
				termVal = value
			case 5:
				logTermVal = value
			case 6:
				indexVal = value
			case 8:
				commitVal = value
			case 10:
				if value > 1 {
					return nil, fmt.Errorf("%w: non-boolean reject field", ErrInvalidFrame)
				}
				rejectVal = value == 1
			case 11:
				rejectHint = value
			}
			rest = rest[consumed:]
		case 7:
			if wireType != protowire.BytesType {
				return nil, wrongWireType(number, wireType)
			}
			entryBytes, consumed, err := consumeCanonicalBytes(rest)
			if err != nil {
				return nil, err
			}
			entryCount++
			if entryCount > raftmodel.MaxMessageEntries {
				return nil, fmt.Errorf("%w: too many Raft entries", ErrFrameTooLarge)
			}
			dataBytes, err := preflightEntry(entryBytes)
			if err != nil {
				return nil, err
			}
			if dataBytes > raftmodel.MaxPendingInputBytes-totalData {
				return nil, fmt.Errorf("%w: aggregate entry data", ErrFrameTooLarge)
			}
			totalData += dataBytes
			rest = rest[consumed:]
		case 12:
			if wireType != protowire.BytesType {
				return nil, wrongWireType(number, wireType)
			}
			ctxBytes, consumed, err := consumeCanonicalBytes(rest)
			if err != nil {
				return nil, err
			}
			if len(ctxBytes) > raftmodel.MaxReadContextBytes {
				return nil, fmt.Errorf("%w: Raft context bytes", ErrFrameTooLarge)
			}
			hasContext = true
			rawContext = ctxBytes
			rest = rest[consumed:]
		default:
			return nil, fmt.Errorf("%w: unsupported protobuf field %d", ErrInvalidFrame, number)
		}
	}

	// Semantic validation before any heap allocation.
	if msgType == pb.MsgTimeoutNow {
		const timeoutNowFields = uint16(1<<1 | 1<<2 | 1<<3 | 1<<4)
		if seen != timeoutNowFields || termVal == 0 || entryCount != 0 {
			return nil, fmt.Errorf("%w: malformed leader-transfer payload", ErrInvalidFrame)
		}
	}
	if fromVal != expectedFrom || toVal != expectedTo {
		return nil, fmt.Errorf("%w: outer and protobuf member IDs differ", ErrInvalidFrame)
	}
	if fromVal == 0 || isLocalRaftTarget(fromVal) || toVal == 0 || isLocalRaftTarget(toVal) || fromVal == toVal {
		return nil, fmt.Errorf("%w: ordinary message has invalid peer identity", ErrInvalidFrame)
	}
	switch msgType {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp,
		pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgPreVote, pb.MsgPreVoteResp,
		pb.MsgTimeoutNow:
	default:
		return nil, fmt.Errorf("%w: ordinary message type %s", ErrUnsupportedFrame, msgType)
	}
	if termVal == 0 || termVal == math.MaxUint64 ||
		indexVal == math.MaxUint64 || logTermVal == math.MaxUint64 || commitVal == math.MaxUint64 {
		return nil, fmt.Errorf("%w: ordinary message has invalid Raft term or terminal index", ErrInvalidFrame)
	}
	if entryCount != 0 && msgType != pb.MsgApp {
		return nil, fmt.Errorf("%w: non-append ordinary message carries entries", ErrInvalidFrame)
	}
	if len(rawContext) != 0 {
		switch msgType {
		case pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgVote, pb.MsgPreVote:
		default:
			return nil, fmt.Errorf("%w: ordinary message has unexpected context", ErrInvalidFrame)
		}
	}

	var (
		box       *decodedMessageSlab
		inlineBuf []byte
	)
	if slab != nil {
		slab.Reset()
		box = &slab.box.decodedMessageSlab
		inlineBuf = slab.box.contextBuf[:]
	} else if pool != nil && (msgType == pb.MsgHeartbeatResp || msgType == pb.MsgHeartbeat) && len(rawContext) == 8 {
		// recvAck reads the position synchronously. emitHeartbeat copies
		// all eight bytes into the detached response before Step returns.
		*slot = pool.take(fromVal)
		box = &(*slot).box
		inlineBuf = (*slot).ack[:]
	} else if pool != nil && len(rawContext) == 0 && (msgType == pb.MsgHeartbeat || msgType == pb.MsgHeartbeatResp) {
		*slot = pool.take(fromVal)
		box = &(*slot).box
	} else if hasContext && len(rawContext) > 0 && len(rawContext) <= inlineContextBytes {
		withCtx := new(decodedMessageWithContextSlab)
		box = &withCtx.decodedMessageSlab
		inlineBuf = withCtx.contextBuf[:]
	} else {
		box = new(decodedMessageSlab)
	}
	msg := &box.msg
	if seen&(1<<1) != 0 {
		box.msgType = msgType
		msg.Type = &box.msgType
	}
	if seen&(1<<2) != 0 {
		box.to = toVal
		msg.To = &box.to
	}
	if seen&(1<<3) != 0 {
		box.from = fromVal
		msg.From = &box.from
		if *slot != nil {
			msg.From = (*slot).sender
		}
	}
	if seen&(1<<4) != 0 {
		box.term = termVal
		msg.Term = &box.term
	}
	if seen&(1<<5) != 0 {
		box.logTerm = logTermVal
		msg.LogTerm = &box.logTerm
	}
	if seen&(1<<6) != 0 {
		box.index = indexVal
		msg.Index = &box.index
	}
	if seen&(1<<8) != 0 {
		box.commit = commitVal
		msg.Commit = &box.commit
	}
	if seen&(1<<10) != 0 {
		box.reject = rejectVal
		msg.Reject = &box.reject
	}
	if seen&(1<<11) != 0 {
		box.rejectHint = rejectHint
		msg.RejectHint = &box.rejectHint
	}
	if hasContext {
		n := len(rawContext)
		if n == 0 {
			msg.Context = emptyProtoBytes[:0:0]
		} else if n <= len(inlineBuf) {
			copy(inlineBuf[:n], rawContext)
			msg.Context = inlineBuf[:n:n]
		} else if slab != nil {
			if cap(slab.contextOverflow) < n {
				slab.contextOverflow = make([]byte, n)
			} else {
				slab.contextOverflow = slab.contextOverflow[:n]
			}
			copy(slab.contextOverflow, rawContext)
			msg.Context = slab.contextOverflow[:n:n]
		} else {
			ctxCopy := make([]byte, n)
			copy(ctxCopy, rawContext)
			msg.Context = ctxCopy
		}
	}

	if entryCount > 0 {
		var (
			entrySlabs []decodedEntrySlab
			entryPtrs  []*pb.Entry
			dataArena  []byte
		)
		if slab != nil {
			if cap(slab.entries) < entryCount {
				slab.entries = make([]decodedEntrySlab, entryCount)
			} else {
				slab.entries = slab.entries[:entryCount]
			}
			if cap(slab.entryPtrs) < entryCount {
				slab.entryPtrs = make([]*pb.Entry, entryCount)
			} else {
				slab.entryPtrs = slab.entryPtrs[:entryCount]
			}
			if totalData > 0 {
				if cap(slab.entryData) < int(totalData) {
					slab.entryData = make([]byte, int(totalData))
				} else {
					slab.entryData = slab.entryData[:int(totalData)]
				}
				dataArena = slab.entryData
			}
			entrySlabs = slab.entries
			entryPtrs = slab.entryPtrs
		} else {
			entrySlabs = make([]decodedEntrySlab, entryCount)
			entryPtrs = make([]*pb.Entry, entryCount)
			if totalData > 0 {
				dataArena = make([]byte, int(totalData))
			}
		}

		dataOffset := 0
		previousIndex := indexVal
		previousTerm := logTermVal
		erest := entriesHead
		for i := range entryCount {
			// Tag was already verified as canonical field 7 (single byte 0x3a).
			erest = erest[1:]
			entryLen, n := fastVarint(erest)
			entryBytes := erest[n : n+int(entryLen)]
			erest = erest[n+int(entryLen):]

			eslab := &entrySlabs[i]
			*eslab = decodedEntrySlab{}
			e := &eslab.entry
			var eType pb.EntryType
			var eTerm, eIndex uint64
			for len(entryBytes) != 0 {
				tag := entryBytes[0]
				entryBytes = entryBytes[1:]
				switch tag {
				case tagEntryType:
					v, c := fastVarint(entryBytes)
					eType = pb.EntryType(int32(v))
					eslab.entryType = eType
					e.Type = &eslab.entryType
					entryBytes = entryBytes[c:]
				case tagEntryTerm:
					v, c := fastVarint(entryBytes)
					eTerm = v
					eslab.term = v
					e.Term = &eslab.term
					entryBytes = entryBytes[c:]
				case tagEntryIndex:
					v, c := fastVarint(entryBytes)
					eIndex = v
					eslab.index = v
					e.Index = &eslab.index
					entryBytes = entryBytes[c:]
				case tagEntryData:
					dlen, c := fastVarint(entryBytes)
					d := int(dlen)
					raw := entryBytes[c : c+d]
					entryBytes = entryBytes[c+d:]
					if d == 0 {
						e.Data = emptyProtoBytes[:0:0]
					} else {
						copy(dataArena[dataOffset:dataOffset+d], raw)
						e.Data = dataArena[dataOffset : dataOffset+d : dataOffset+d]
						dataOffset += d
					}
				}
			}
			if eType < pb.EntryNormal || eType > pb.EntryConfChangeV2 ||
				eIndex == 0 || eIndex == math.MaxUint64 ||
				eTerm == 0 || eTerm == math.MaxUint64 ||
				previousIndex == math.MaxUint64 || eIndex != previousIndex+1 ||
				eTerm < previousTerm || eTerm > termVal {
				return nil, fmt.Errorf("%w: ordinary message has malformed entry", ErrInvalidFrame)
			}
			previousIndex = eIndex
			previousTerm = eTerm
			entryPtrs[i] = e
		}
		msg.Entries = entryPtrs
	}
	return msg, nil
}

// preflightOrdinaryPayload rejects hostile and noncanonical protobuf graph
// shapes without allocating message, entry, snapshot, response, or
// unknown-field objects. Together with proto.Unmarshal (DiscardUnknown: false)
// and MeasureOrdinaryMessage, it proves exact canonical deterministic proto2
// wire encoding for pb.Message and pb.Entry without a second marshal pass.
func preflightOrdinaryPayload(payload []byte) error {
	var seen uint16
	var lastNumber protowire.Number
	var messageType uint64
	var term uint64
	entryCount := 0
	payloadBytes := int64(0)
	for len(payload) != 0 {
		number, wireType, tagBytes, err := consumeCanonicalTag(payload)
		if err != nil {
			return err
		}
		payload = payload[tagBytes:]
		if number == 9 || number == 13 || number == 14 {
			return fmt.Errorf("%w: snapshot, local vote, or recursive response field", ErrUnsupportedFrame)
		}
		if number < 1 || number > 14 {
			return fmt.Errorf("%w: unknown protobuf field %d", ErrInvalidFrame, number)
		}
		if number == 7 {
			if number < lastNumber {
				return fmt.Errorf("%w: noncanonical protobuf field order", ErrInvalidFrame)
			}
		} else {
			bit := uint16(1) << number
			if seen&bit != 0 {
				return fmt.Errorf("%w: duplicate protobuf field %d", ErrInvalidFrame, number)
			}
			if number <= lastNumber {
				return fmt.Errorf("%w: noncanonical protobuf field order", ErrInvalidFrame)
			}
			seen |= bit
		}
		lastNumber = number

		switch number {
		case 1, 2, 3, 4, 5, 6, 8, 10, 11:
			if wireType != protowire.VarintType {
				return wrongWireType(number, wireType)
			}
			value, consumed, err := consumeCanonicalVarint(payload)
			if err != nil {
				return err
			}
			if number == 1 {
				if uint64(int64(int32(value))) != value {
					return fmt.Errorf("%w: noncanonical enum varint", ErrInvalidFrame)
				}
				messageType = value
			}
			if number == 10 && value > 1 {
				return fmt.Errorf("%w: non-boolean reject field", ErrInvalidFrame)
			}
			if number == 4 {
				term = value
			}
			payload = payload[consumed:]
		case 7:
			if wireType != protowire.BytesType {
				return wrongWireType(number, wireType)
			}
			entryBytes, consumed, err := consumeCanonicalBytes(payload)
			if err != nil {
				return err
			}
			entryCount++
			if entryCount > raftmodel.MaxMessageEntries {
				return fmt.Errorf("%w: too many Raft entries", ErrFrameTooLarge)
			}
			dataBytes, err := preflightEntry(entryBytes)
			if err != nil {
				return err
			}
			if dataBytes > raftmodel.MaxPendingInputBytes-payloadBytes {
				return fmt.Errorf("%w: aggregate entry data", ErrFrameTooLarge)
			}
			payloadBytes += dataBytes
			payload = payload[consumed:]
		case 12:
			if wireType != protowire.BytesType {
				return wrongWireType(number, wireType)
			}
			context, consumed, err := consumeCanonicalBytes(payload)
			if err != nil {
				return err
			}
			if len(context) > raftmodel.MaxReadContextBytes {
				return fmt.Errorf("%w: Raft context bytes", ErrFrameTooLarge)
			}
			payload = payload[consumed:]
		default:
			return fmt.Errorf("%w: unsupported protobuf field %d", ErrInvalidFrame, number)
		}
	}
	if messageType == uint64(pb.MsgTimeoutNow) {
		const timeoutNowFields = uint16(1<<1 | 1<<2 | 1<<3 | 1<<4)
		if seen != timeoutNowFields || term == 0 || entryCount != 0 {
			return fmt.Errorf("%w: malformed leader-transfer payload", ErrInvalidFrame)
		}
	}
	return nil
}

func preflightEntry(payload []byte) (int64, error) {
	var seen uint8
	var lastNumber protowire.Number
	dataBytes := int64(0)
	for len(payload) != 0 {
		number, wireType, tagBytes, err := consumeCanonicalTag(payload)
		if err != nil {
			return 0, err
		}
		payload = payload[tagBytes:]
		if number < 1 || number > 4 {
			return 0, fmt.Errorf("%w: unknown entry field %d", ErrInvalidFrame, number)
		}
		bit := uint8(1) << number
		if seen&bit != 0 {
			return 0, fmt.Errorf("%w: duplicate entry field %d", ErrInvalidFrame, number)
		}
		if number <= lastNumber {
			return 0, fmt.Errorf("%w: noncanonical entry field order", ErrInvalidFrame)
		}
		seen |= bit
		lastNumber = number
		switch number {
		case 1, 2, 3:
			if wireType != protowire.VarintType {
				return 0, wrongWireType(number, wireType)
			}
			value, consumed, err := consumeCanonicalVarint(payload)
			if err != nil {
				return 0, err
			}
			if number == 1 && uint64(int64(int32(value))) != value {
				return 0, fmt.Errorf("%w: noncanonical entry enum varint", ErrInvalidFrame)
			}
			payload = payload[consumed:]
		case 4:
			if wireType != protowire.BytesType {
				return 0, wrongWireType(number, wireType)
			}
			data, consumed, err := consumeCanonicalBytes(payload)
			if err != nil {
				return 0, err
			}
			if len(data) > raftmodel.MaxProposalBytes {
				return 0, fmt.Errorf("%w: entry data bytes", ErrFrameTooLarge)
			}
			dataBytes = int64(len(data))
			payload = payload[consumed:]
		}
	}
	return dataBytes, nil
}

func consumeCanonicalTag(src []byte) (protowire.Number, protowire.Type, int, error) {
	if len(src) > 0 && src[0] < 0x80 && src[0]>>3 != 0 && src[0]&7 <= 5 {
		b := src[0]
		return protowire.Number(b >> 3), protowire.Type(b & 7), 1, nil
	}
	number, wireType, consumed := protowire.ConsumeTag(src)
	if consumed < 0 {
		return 0, 0, 0, fmt.Errorf("%w: protobuf tag: %w", ErrInvalidFrame, protowire.ParseError(consumed))
	}
	if consumed > 1 && src[consumed-1] == 0 {
		return 0, 0, 0, fmt.Errorf("%w: noncanonical protobuf tag", ErrInvalidFrame)
	}
	return number, wireType, consumed, nil
}

func consumeCanonicalVarint(src []byte) (uint64, int, error) {
	if len(src) > 0 && src[0] < 0x80 {
		return uint64(src[0]), 1, nil
	}
	value, consumed := protowire.ConsumeVarint(src)
	if consumed < 0 {
		return 0, 0, fmt.Errorf("%w: protobuf varint: %w", ErrInvalidFrame, protowire.ParseError(consumed))
	}
	if consumed > 1 && src[consumed-1] == 0 {
		return 0, 0, fmt.Errorf("%w: noncanonical protobuf varint", ErrInvalidFrame)
	}
	return value, consumed, nil
}

func consumeCanonicalBytes(src []byte) ([]byte, int, error) {
	if len(src) > 0 && src[0] < 0x80 {
		length := int(src[0])
		if length > len(src)-1 {
			return nil, 0, fmt.Errorf("%w: truncated protobuf bytes", ErrInvalidFrame)
		}
		end := 1 + length
		return src[1:end], end, nil
	}
	length, prefixBytes, err := consumeCanonicalVarint(src)
	if err != nil {
		return nil, 0, err
	}
	if length > uint64(len(src)-prefixBytes) {
		return nil, 0, fmt.Errorf("%w: truncated protobuf bytes", ErrInvalidFrame)
	}
	end := prefixBytes + int(length)
	return src[prefixBytes:end], end, nil
}

func wrongWireType(number protowire.Number, wireType protowire.Type) error {
	return fmt.Errorf("%w: field %d has wire type %d", ErrInvalidFrame, number, wireType)
}
