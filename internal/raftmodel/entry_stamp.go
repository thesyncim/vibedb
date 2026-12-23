package raftmodel

import (
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/hlc"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Entry stamp framing.
//
// Every non-empty normal entry the Node appends carries the proposing leader's
// HLC stamp in a variable-length prefix ahead of the sealed command bytes:
//
//	entry data = stamp || command
//
// The command bytes, their digest and every identity derived from them are
// unchanged; Raft's own empty entries and configuration entries carry no
// stamp. A clock tick is a stamp with no command: it applies as a no-op that
// advances the commit clock to its stamp, so an idle group's closed timestamp
// can move without any write. The stamp is encoded relative to the commit clock of the replicated
// state the entry applies on top of (the "base"), which every replica holds
// identically at index-1 after snapshot install, truncation, leader change
// and restart, so decoding is a pure function of (base, bytes).
//
// The first byte(s) are one canonical unsigned varint h:
//
//	h&1 == 1   absolute: h must be 1 (logical zero) or 3 (logical follows);
//	           then uvarint(uint64(wall)) and, when h == 3, uvarint(logical)
//	           with logical > 0. The base is not used.
//	h&1 == 0   delta: dw = h>>2 is the wall delta over base.WallTime and
//	           bit 1 says whether a logical varint follows.
//	             dw == 0, no logical:  stamp = {base.Wall, base.Logical+1}
//	             dw == 0, logical lv:  stamp = {base.Wall, base.Logical+lv}, lv >= 2
//	             dw  > 0, no logical:  stamp = {base.Wall+dw, 0}
//	             dw  > 0, logical l:   stamp = {base.Wall+dw, l}, l > 0
//
// Every form decodes to exactly one value and has exactly one encoding, so
// AppendEntryStamp(SplitEntryData(x)) == x for every accepted x.
const (
	// MaxEntryStampBytes bounds the stamp prefix: a 10-byte varint header or
	// wall and a 5-byte logical varint, plus the absolute form's header byte.
	MaxEntryStampBytes = 16
	// MaxProposalCommandBytes bounds one proposed command, the 16 MiB command
	// envelope ceiling, so that the framed entry (command plus stamp) stays
	// within MaxProposalBytes, the bound every log, transport and storage
	// layer enforces on entry data.
	MaxProposalCommandBytes = MaxProposalBytes - MaxEntryStampBytes
)

// EntryStampForm identifies how an entry's stamp is encoded.
type EntryStampForm uint8

const (
	// EntryStampNone marks an entry without a stamp: Raft's empty entries and
	// configuration entries.
	EntryStampNone EntryStampForm = iota
	// EntryStampAbsolute carries the full wall and logical components.
	EntryStampAbsolute
	// EntryStampDelta carries the stamp relative to the base commit clock.
	EntryStampDelta
)

// ErrEntryStamp reports a malformed or unresolvable entry stamp.
var ErrEntryStamp = errors.New("raftmodel: invalid entry stamp")

// EntryStamp is one decoded but unresolved stamp prefix. It is pointer-free
// and travels in ApplyMeta. Wall is the absolute wall for EntryStampAbsolute
// and the unsigned wall delta for EntryStampDelta. Logical is the absolute
// logical component, except for a delta with zero wall delta, where it is the
// logical increment over the base (at least one).
type EntryStamp struct {
	Wall    int64
	Logical int32
	Form    EntryStampForm
}

// Resolve returns the stamp relative to base, the commit clock of the state
// the entry applies on top of. A delta that would leave the HLC domain is
// rejected rather than saturated.
func (s EntryStamp) Resolve(base hlc.Timestamp) (hlc.Timestamp, error) {
	switch s.Form {
	case EntryStampAbsolute:
		if s.Logical < 0 {
			return hlc.Timestamp{}, ErrEntryStamp
		}
		return hlc.Timestamp{WallTime: s.Wall, Logical: s.Logical}, nil
	case EntryStampDelta:
		if s.Wall < 0 || s.Logical < 0 {
			return hlc.Timestamp{}, ErrEntryStamp
		}
		if s.Wall == 0 {
			if s.Logical == 0 || base.Logical < 0 || base.Logical > math.MaxInt32-s.Logical {
				return hlc.Timestamp{}, ErrEntryStamp
			}
			return hlc.Timestamp{WallTime: base.WallTime, Logical: base.Logical + s.Logical}, nil
		}
		if base.WallTime > math.MaxInt64-s.Wall {
			return hlc.Timestamp{}, ErrEntryStamp
		}
		return hlc.Timestamp{WallTime: base.WallTime + s.Wall, Logical: s.Logical}, nil
	default:
		return hlc.Timestamp{}, ErrEntryStamp
	}
}

// EncodeEntryStamp returns the shortest stamp encoding of stamp over base.
// The delta form is used when stamp is strictly greater than base and its
// wall delta fits; otherwise the absolute form is used, which is always
// valid for a non-negative logical. The leader chooses absolute whenever it
// cannot prove base equals the decoder's commit clock.
func EncodeEntryStamp(stamp hlc.Timestamp, base hlc.Timestamp, deltaValid bool) EntryStamp {
	if deltaValid && base.Less(stamp) && base.Logical >= 0 && stamp.Logical >= 0 {
		dw := uint64(stamp.WallTime) - uint64(base.WallTime)
		if stamp.WallTime >= base.WallTime && dw < 1<<62 {
			if dw == 0 {
				return EntryStamp{Form: EntryStampDelta, Logical: stamp.Logical - base.Logical}
			}
			return EntryStamp{Form: EntryStampDelta, Wall: int64(dw), Logical: stamp.Logical}
		}
	}
	return EntryStamp{Form: EntryStampAbsolute, Wall: stamp.WallTime, Logical: stamp.Logical}
}

// EntryStampSize returns the encoded size of s, or zero for EntryStampNone.
func EntryStampSize(s EntryStamp) int {
	switch s.Form {
	case EntryStampAbsolute:
		n := 1 + uvarintSize(uint64(s.Wall))
		if s.Logical != 0 {
			n += uvarintSize(uint64(s.Logical))
		}
		return n
	case EntryStampDelta:
		n := uvarintSize(uint64(s.Wall) << 2)
		if s.Wall == 0 {
			if s.Logical != 1 {
				n += uvarintSize(uint64(s.Logical))
			}
		} else if s.Logical != 0 {
			n += uvarintSize(uint64(s.Logical))
		}
		return n
	default:
		return 0
	}
}

// AppendEntryStamp appends the canonical encoding of s. EntryStampNone
// appends nothing. s must come from EncodeEntryStamp or SplitEntryData.
func AppendEntryStamp(dst []byte, s EntryStamp) []byte {
	switch s.Form {
	case EntryStampAbsolute:
		if s.Logical != 0 {
			dst = append(dst, 3)
			dst = appendUvarint(dst, uint64(s.Wall))
			return appendUvarint(dst, uint64(s.Logical))
		}
		dst = append(dst, 1)
		return appendUvarint(dst, uint64(s.Wall))
	case EntryStampDelta:
		h := uint64(s.Wall) << 2
		if s.Wall == 0 {
			if s.Logical == 1 {
				return appendUvarint(dst, h)
			}
			return appendUvarint(appendUvarint(dst, h|2), uint64(s.Logical))
		}
		if s.Logical == 0 {
			return appendUvarint(dst, h)
		}
		return appendUvarint(appendUvarint(dst, h|2), uint64(s.Logical))
	default:
		return dst
	}
}

// AppendEntryData appends one framed normal entry, the canonical encoding of
// s followed by command. A non-empty command must carry a stamp; an empty
// command is an unstamped no-op and appends nothing.
func AppendEntryData(dst []byte, s EntryStamp, command []byte) []byte {
	if len(command) == 0 {
		return dst
	}
	return append(AppendEntryStamp(dst, s), command...)
}

// SplitEntryData separates a normal entry's stamp prefix from its command.
// Empty data is an unstamped no-op. Non-empty data must begin with exactly one
// canonical stamp; the command after it is empty only for a clock tick. The
// returned command borrows data.
func SplitEntryData(data []byte) (EntryStamp, []byte, error) {
	if len(data) == 0 {
		return EntryStamp{}, data, nil
	}
	stamp, command, err := splitEntryStamp(data)
	if err != nil {
		return EntryStamp{}, nil, ErrEntryStamp
	}
	return stamp, command, nil
}

func splitEntryStamp(data []byte) (EntryStamp, []byte, error) {
	h, n := consumeUvarint(data)
	if n == 0 {
		return EntryStamp{}, nil, ErrEntryStamp
	}
	rest := data[n:]
	if h&1 == 1 {
		if h != 1 && h != 3 {
			return EntryStamp{}, nil, ErrEntryStamp
		}
		wall, wn := consumeUvarint(rest)
		if wn == 0 {
			return EntryStamp{}, nil, ErrEntryStamp
		}
		rest = rest[wn:]
		stamp := EntryStamp{Form: EntryStampAbsolute, Wall: int64(wall)}
		if h == 3 {
			logical, ln := consumeUvarint(rest)
			if ln == 0 || logical == 0 || logical > math.MaxInt32 {
				return EntryStamp{}, nil, ErrEntryStamp
			}
			rest = rest[ln:]
			stamp.Logical = int32(logical)
		}
		return stamp, rest, nil
	}
	stamp := EntryStamp{Form: EntryStampDelta, Wall: int64(h >> 2)}
	hasLogical := h&2 != 0
	if !hasLogical {
		if stamp.Wall == 0 {
			stamp.Logical = 1
		}
		return stamp, rest, nil
	}
	logical, ln := consumeUvarint(rest)
	if ln == 0 || logical > math.MaxInt32 || logical == 0 || (stamp.Wall == 0 && logical == 1) {
		return EntryStamp{}, nil, ErrEntryStamp
	}
	stamp.Logical = int32(logical)
	return stamp, rest[ln:], nil
}

// SplitEntryCommand returns the command of a committed entry, stripping the
// stamp of a normal entry. Configuration entries are returned unchanged.
func SplitEntryCommand(entryType pb.EntryType, data []byte) ([]byte, error) {
	if entryType != pb.EntryNormal {
		return data, nil
	}
	_, command, err := SplitEntryData(data)
	return command, err
}

func uvarintSize(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func appendUvarint(dst []byte, v uint64) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

// consumeUvarint decodes one minimal-length uvarint. Zero length means
// truncated, overlong, or non-minimal input.
func consumeUvarint(src []byte) (uint64, int) {
	var v uint64
	for i := 0; i < len(src) && i < 10; i++ {
		b := src[i]
		if i == 9 && b > 1 {
			return 0, 0
		}
		v |= uint64(b&0x7f) << (7 * i)
		if b < 0x80 {
			if b == 0 && i > 0 {
				return 0, 0
			}
			return v, i + 1
		}
	}
	return 0, 0
}

// NextCommitClock applies the commit-clock rule to one applied entry:
// ts = max(stamp, prev.Next()) for a stamped entry and prev.Next() for an
// unstamped one. It reports false when the clock is saturated and cannot
// strictly advance, which a state machine must treat as fatal.
func NextCommitClock(prev hlc.Timestamp, stamp hlc.Timestamp, stamped bool) (hlc.Timestamp, bool) {
	next := prev.Next()
	if !prev.Less(next) {
		return prev, false
	}
	if stamped && next.Less(stamp) {
		return stamp, true
	}
	return next, true
}

// entryStampProjection is the leader's exact copy of the commit clock at the
// end of its log. It is valid only while this Node leads the term whose
// appends it counts and every entry of that term, including Raft's own empty
// entry, has been applied at the moment it became valid: the log then ends at
// the published cut, so the published commit clock is the decoder's base for
// the next append. Each later append advances it by NextCommitClock exactly
// as apply will, and by Log Matching any of those entries that commits applies
// on top of that same value. While invalid, entries carry absolute stamps.
type entryStampProjection struct {
	term     uint64 // leader term whose own appends are counted
	appends  uint64 // successful appends by this Node in term
	valid    bool
	clock    hlc.Timestamp
	applies  uint64 // entries of lastTerm applied, in order
	lastTerm uint64 // term of the most recently applied entry
}

// applied counts one applied entry of term.
func (p *entryStampProjection) applied(term uint64) {
	if term != p.lastTerm {
		p.lastTerm = term
		p.applies = 0
	}
	p.applies++
}

// appended advances the projection over one entry this Node appended.
func (p *entryStampProjection) appended(stamp hlc.Timestamp, stamped bool) {
	p.appends++
	if !p.valid {
		return
	}
	next, ok := NextCommitClock(p.clock, stamp, stamped)
	if !ok {
		p.valid = false
		return
	}
	p.clock = next
}

// stampPrepare refreshes the projection for the current term and leadership.
func (n *Node) stampPrepare() {
	term, state := n.raw.TermAndState()
	if state != raft.StateLeader {
		n.stamps.term, n.stamps.appends, n.stamps.valid = 0, 0, false
		return
	}
	if term != n.stamps.term {
		n.stamps.term, n.stamps.appends, n.stamps.valid = term, 0, false
	}
	// Raft appends one empty entry when this Node became leader of term;
	// every other entry of term is one of this Node's counted appends.
	if !n.stamps.valid && n.stamps.lastTerm == term && n.stamps.applies == n.stamps.appends+1 {
		n.stamps.valid = true
		n.stamps.clock = n.published.CommitClock
	}
}

// stampNext assigns the next leader stamp. The clock first absorbs the
// commit clock (the projection when valid, else the published one), so the
// stamp exceeds it and every stamp this clock issued before.
func (n *Node) stampNext() (hlc.Timestamp, EntryStamp) {
	n.stampPrepare()
	floor := n.published.CommitClock
	if n.stamps.valid && floor.Less(n.stamps.clock) {
		floor = n.stamps.clock
	}
	stamp := n.clock.Absorb(floor)
	return stamp, EncodeEntryStamp(stamp, n.stamps.clock, n.stamps.valid)
}

// StampEstimate returns a lower bound on the stamp this Node's next append
// receives, without advancing its clock: the later of the clock's reading and
// the successor of the commit clock it would absorb. A leader's admission may
// use it to predict the commit clock its entry applies at; apply never reads
// it.
func (n *Node) StampEstimate() hlc.Timestamp {
	floor := n.published.CommitClock
	if n.stamps.valid && floor.Less(n.stamps.clock) {
		floor = n.stamps.clock
	}
	estimate := n.clock.PeekNow()
	if next := floor.Next(); estimate.Less(next) {
		estimate = next
	}
	return estimate
}

// AbsorbStampFloor raises the entry clock to floor, so the next stamp
// exceeds it. A leader calls it before proposing a transaction commit that
// publishes at floor: the commit entry's stamp is then at least floor, apply
// leaves the commit clock at the stamp, and the delta projection stays exact.
func (n *Node) AbsorbStampFloor(floor hlc.Timestamp) {
	if n != nil && !floor.IsEmpty() {
		n.clock.Absorb(floor)
	}
}

// BindEntryClock replaces the clock that stamps this Node's appends. Every
// stamp still absorbs the commit clock first, so changing clocks cannot make
// a stamp regress. A nil clock is ignored.
func (n *Node) BindEntryClock(clock *hlc.Clock) {
	if n != nil && clock != nil {
		n.clock = clock
	}
}

// CommitClock returns the published commit clock.
func (n *Node) CommitClock() hlc.Timestamp { return n.published.CommitClock }

// ClosedTimestamp returns the published closed timestamp.
func (n *Node) ClosedTimestamp() hlc.Timestamp { return n.published.ClosedTimestamp }

// ProposeClockTick appends one clock tick: an entry carrying only the
// leader's stamp. It returns the stamp, which exceeds every stamp this Node's
// clock issued before and the commit clock it absorbed. Applying the tick
// raises the commit clock to the stamp and nothing else, so a group with no
// writes can close a timestamp a stale read asked for.
func (n *Node) ProposeClockTick() (hlc.Timestamp, error) {
	if err := n.admitProtocolInput("ProposeClockTick", 1, MaxEntryStampBytes); err != nil {
		return hlc.Timestamp{}, err
	}
	stamp, encoded := n.stampNext()
	var framed []byte
	var err error
	if n.raw.RaftState() == raft.StateLeader {
		framed = AppendEntryStamp(n.proposeBuf[:0], encoded)
		// Leader appendEntry synchronously copies proposed bytes before returning.
		err = n.raw.Propose(framed)
	} else {
		var buf [MaxEntryStampBytes]byte
		framed = AppendEntryStamp(buf[:0], encoded)
		// Non-leader forwarding can retain the slice until Ready/Advance.
		err = n.raw.Propose(append([]byte(nil), framed...))
	}
	n.observeCommitAdvancement()
	if err != nil {
		return hlc.Timestamp{}, err
	}
	n.stamps.appended(stamp, true)
	n.recordProtocolInput(1, int64(len(framed)))
	return stamp, nil
}
