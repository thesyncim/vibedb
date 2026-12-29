package shardservice

import (
	"encoding/binary"
	"io"
	"math"
	"net"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// discardRefusedFrameBody reads and drops the n remaining bytes of a request
// body the frame budget refused, so the connection stays in sync for the
// typed ReplicatedRefusalFrameBudget answer. io.Discard reads through a
// pooled buffer: nothing of the body is retained. It returns errFrameBudget,
// or the read error that broke the connection.
func discardRefusedFrameBody(r io.Reader, n int64) error {
	if _, err := io.CopyN(io.Discard, r, n); err != nil {
		return err
	}
	return errFrameBudget
}

// frameSizeCounter accumulates checked frame body bytes against maxFrameBody
// without allocating a frame buffer.
type frameSizeCounter struct {
	total int
	err   error
}

func (c *frameSizeCounter) add(n int) {
	if c.err != nil {
		return
	}
	if n < 0 || n > maxFrameBody-c.total {
		c.err = errFrameTooLarge
		return
	}
	c.total += n
}

func (c *frameSizeCounter) addBytes(p []byte) {
	if c.err != nil {
		return
	}
	if len(p) > maxFrameBody {
		c.err = errFieldTooLarge
		return
	}
	c.add(4 + len(p))
}

func (c *frameSizeCounter) addString(s string) {
	if c.err != nil {
		return
	}
	if len(s) > maxFrameBody {
		c.err = errFieldTooLarge
		return
	}
	c.add(4 + len(s))
}

// encbuf accumulates a frame body. Its appenders never fail on a well-formed
// value; a field that overruns the length bound latches err so the whole encode
// reports it.
type encbuf struct {
	b   []byte
	err error
}

func resizeSlice[T any](s []T, n int) []T {
	if n == 0 {
		return nil
	}
	if cap(s) >= n {
		return s[:n]
	}
	return make([]T, n)
}

func (e *encbuf) bool(v bool) {
	if v {
		e.b = append(e.b, 1)
	} else {
		e.b = append(e.b, 0)
	}
}

func (e *encbuf) u8(v uint8)         { e.b = append(e.b, v) }
func (e *encbuf) u16(v uint16)       { e.b = binary.BigEndian.AppendUint16(e.b, v) }
func (e *encbuf) u32(v uint32)       { e.b = binary.BigEndian.AppendUint32(e.b, v) }
func (e *encbuf) u64(v uint64)       { e.b = binary.BigEndian.AppendUint64(e.b, v) }
func (e *encbuf) fixed16(v [16]byte) { e.b = append(e.b, v[:]...) }
func (e *encbuf) fixed32(v [32]byte) { e.b = append(e.b, v[:]...) }

func (e *encbuf) hlcTimestamp(ts hlc.Timestamp) { e.b = ts.AppendBinary(e.b) }

func (e *encbuf) latchFieldTooLarge() {
	if e.err == nil {
		e.err = errFieldTooLarge
	}
}

// bytes appends a uint32 length prefix and the raw bytes, bounding the length.
func (e *encbuf) bytes(p []byte) {
	if len(p) > maxFrameBody {
		e.latchFieldTooLarge()
		return
	}
	e.u32(uint32(len(p)))
	e.b = append(e.b, p...)
}

func (e *encbuf) str(s string) {
	if len(s) > maxFrameBody {
		e.latchFieldTooLarge()
		return
	}
	e.u32(uint32(len(s)))
	e.b = append(e.b, s...)
}

// position appends one explicitly presence-tagged logical position. An absent
// option must carry the zero payload in memory; a present partial value is
// rejected.
func (e *encbuf) position(has bool, p Position) error {
	if !has {
		if !p.IsZero() {
			return errNonCanonicalPosition
		}
		e.u8(0)
		return nil
	}
	if err := p.Validate(); err != nil {
		return err
	}
	e.u8(1)
	e.u8(uint8(len(p.Distribution)))
	e.b = append(e.b, p.Distribution...)
	e.u8(uint8(len(p.Shard)))
	e.b = append(e.b, p.Shard...)
	e.b = append(e.b, p.LogID[:]...)
	e.u64(p.Index)
	return nil
}

// deccur is a cursor over one frame body. Every accessor is total: it either
// consumes exactly what it needs or latches a sticky failure and returns a zero
// value, so a decoder may read the whole body and test once at the end.
type deccur struct {
	b   []byte
	why error
}

func (d *deccur) fail(why error) {
	if d.why == nil {
		d.why = why
	}
	d.b = nil
}

func (d *deccur) bad() bool { return d.why != nil }

func (d *deccur) u8() uint8 {
	if len(d.b) < 1 {
		d.fail(errTruncated)
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *deccur) u16() uint16 {
	if len(d.b) < 2 {
		d.fail(errTruncated)
		return 0
	}
	v := binary.BigEndian.Uint16(d.b[:2])
	d.b = d.b[2:]
	return v
}

func (d *deccur) u32() uint32 {
	if len(d.b) < 4 {
		d.fail(errTruncated)
		return 0
	}
	v := binary.BigEndian.Uint32(d.b)
	d.b = d.b[4:]
	return v
}

// uvarint32 consumes a varint of at most 32 bits.
func (d *deccur) uvarint32() uint32 {
	if len(d.b) != 0 && d.b[0] < 0x80 {
		v := d.b[0]
		d.b = d.b[1:]
		return uint32(v)
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 || v > math.MaxUint32 {
		d.fail(errTruncated)
		return 0
	}
	d.b = d.b[n:]
	return uint32(v)
}

func (d *deccur) u64() uint64 {
	if len(d.b) < 8 {
		d.fail(errTruncated)
		return 0
	}
	v := binary.BigEndian.Uint64(d.b)
	d.b = d.b[8:]
	return v
}

// fixed16 consumes one fixed-width log identity.
func (d *deccur) fixed16() [16]byte {
	var v [16]byte
	if len(d.b) < len(v) {
		d.fail(errTruncated)
		return v
	}
	copy(v[:], d.b[:len(v)])
	d.b = d.b[len(v):]
	return v
}

func (d *deccur) hlcTimestamp() hlc.Timestamp {
	if len(d.b) < hlc.BinarySize {
		d.fail(errTruncated)
		return hlc.Timestamp{}
	}
	ts, err := hlc.DecodeBinary(d.b[:hlc.BinarySize])
	if err != nil {
		d.fail(errBadReadCut)
		return hlc.Timestamp{}
	}
	d.b = d.b[hlc.BinarySize:]
	return ts
}

func (d *deccur) fixed32() [32]byte {
	var v [32]byte
	if len(d.b) < len(v) {
		d.fail(errTruncated)
		return v
	}
	copy(v[:], d.b[:len(v)])
	d.b = d.b[len(v):]
	return v
}

// slice consumes a uint32-length-prefixed byte run, refusing a length the
// remaining body cannot satisfy.
func (d *deccur) slice() []byte {
	n := d.u32()
	if d.bad() {
		return nil
	}
	if int64(n) > int64(len(d.b)) {
		d.fail(errTruncated)
		return nil
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return v
}

// sliceClipped is slice with its capacity clipped to its length so callers
// cannot append into adjacent wire fields.
func (d *deccur) sliceClipped() []byte {
	v := d.slice()
	return v[:len(v):len(v)]
}

// str returns the next length-prefixed run as a copied string. Frame bodies are
// dropped after decode, so a retained field must own its bytes.
func (d *deccur) str() string {
	return string(d.slice())
}

// bytesCopy returns the next length-prefixed run as an owned copy.
func (d *deccur) bytesCopy() []byte {
	v := d.slice()
	if d.bad() {
		return nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out
}

// position decodes one presence-tagged logical position and validates all of
// its identity components before returning it to admission.
func (d *deccur) position() (bool, Position, error) {
	present := d.u8()
	if d.bad() {
		return false, Position{}, d.why
	}
	switch present {
	case 0:
		return false, Position{}, nil
	case 1:
		distributionName, err := d.positionIdentity("distribution")
		if err != nil {
			return false, Position{}, err
		}
		shard, err := d.positionIdentity("shard")
		if err != nil {
			return false, Position{}, err
		}
		p := Position{
			Distribution: distribution.DistributionName(distributionName),
			Shard:        distribution.ShardID(shard),
			LogID:        d.fixed16(),
			Index:        d.u64(),
		}
		if d.bad() {
			return false, Position{}, d.why
		}
		if err := p.Validate(); err != nil {
			return false, Position{}, err
		}
		return true, p, nil
	default:
		return false, Position{}, errBadPresence
	}
}

// positionIdentity validates a length-prefixed identity directly against the
// frame backing bytes before copying it into a retained string. A peer can
// therefore never induce an allocation larger than MaxPositionIdentityBytes
// through a position field.
func (d *deccur) positionIdentity(field string) (string, error) {
	n := int(d.u8())
	if d.bad() {
		return "", d.why
	}
	if n == 0 {
		return "", &PositionValidationError{Reason: field + " is empty"}
	}
	if n > len(d.b) {
		d.fail(errTruncated)
		return "", d.why
	}
	raw := d.b[:n]
	d.b = d.b[n:]
	if !utf8.Valid(raw) {
		return "", &PositionValidationError{Reason: field + " is not valid UTF-8"}
	}
	return string(raw), nil
}

// count reads a uint32 element count and refuses one that cannot fit: each
// element occupies at least elem bytes, and no count may exceed max.
func (d *deccur) count(elem, max int) int {
	n := d.u32()
	if d.bad() {
		return 0
	}
	if int64(n) > int64(max) {
		d.fail(errImpossibleCount)
		return 0
	}
	if elem > 0 && int64(n)*int64(elem) > int64(len(d.b)) {
		d.fail(errImpossibleCount)
		return 0
	}
	return int(n)
}

// end reports whether the body was consumed exactly.
func (d *deccur) end() error {
	if d.why != nil {
		return d.why
	}
	if len(d.b) != 0 {
		return errTrailing
	}
	return nil
}

// maxFrameArenaBytes caps the encoder arena a FrameEncoder retains between
// messages. Larger frames keep freshly allocated arenas instead of pinning
// megabytes per connection.
const maxFrameArenaBytes = 64 << 10

// FrameEncoder owns one reusable wire-frame arena for a connection. Owned
// frames and small borrowed frames flow through one Write; large borrowed
// payloads retain the zero-copy scatter path. The arena is dead after each
// write and is simply resliced for the next message, avoiding repeated arena
// allocation for the owned and small-frame paths. A FrameEncoder must serve
// one writer at a time; connections already serialize their writes, so each
// conn holds one.
//
// Read buffers are deliberately NOT owned or reused: decoded parameters,
// keys, and cells alias the frame body zero-copy, so a reused read arena
// would corrupt live requests and responses. Encodes whose bytes outlive the
// Write (nested envelopes) likewise keep fresh arenas.
type FrameEncoder struct {
	arena []byte
}

// newFrameEncoder reserves the wire header in the same arena as the body. This
// keeps the single-Write contract without copying a completed multi-megabyte
// body into a second whole-frame allocation.
func newFrameEncoder(arena []byte, payloadHint int) encbuf {
	capacity := 5 + 256
	if payloadHint > 0 && payloadHint <= maxFrameBody-256 {
		capacity += payloadHint
	}
	if cap(arena) >= capacity {
		return encbuf{b: arena[:5]}
	}
	return encbuf{b: make([]byte, 5, capacity)}
}

// keepFrameArena returns the backing array worth retaining for the next
// encode, or nil when the frame outgrew the retention bound.
func keepFrameArena(frame []byte) []byte {
	if cap(frame) > maxFrameArenaBytes {
		return nil
	}
	return frame
}

// stampFrame writes the frame tag and length prefix for a complete frame slice.
func stampFrame(frame []byte, tag byte) {
	stampFrameLen(frame, tag, len(frame))
}

// stampFrameLen writes the frame tag and length prefix for a frame whose total
// encoded byte count (header + body) is totalLen.
func stampFrameLen(frame []byte, tag byte, totalLen int) {
	frame[0] = tag
	binary.BigEndian.PutUint32(frame[1:5], uint32(totalLen-1))
}

func writeFullChecked(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(p) {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

func writeBuffersChecked(w io.Writer, buffers net.Buffers, totalLen int) error {
	written, err := buffers.WriteTo(w)
	if err == nil && written != int64(totalLen) {
		return io.ErrShortWrite
	}
	return err
}

func writeEncodedFrame(w io.Writer, tag byte, frame []byte) error {
	if len(frame) < 5 || len(frame)-5 > maxFrameBody {
		return errFrameTooLarge
	}
	stampFrame(frame, tag)
	return writeFullChecked(w, frame)
}

// readFrame reads one framed body, validating the tag and bounding the length
// before any allocation sized by it.
func readFrame(r io.Reader, tag byte) ([]byte, error) {
	body, _, err := readFrameBudgeted(r, tag, nil)
	return body, err
}

// readFrameBudgeted reserves aggregate body bytes after validating the fixed
// header and before allocating. On every read error it releases the reservation;
// on success the caller owns charged until it has finished processing the frame.
func readFrameBudgeted(
	r io.Reader,
	tag byte,
	budget *replicatedFrameByteBudget,
) (body []byte, charged int64, err error) {
	return readFrameBudgetedLimit(r, tag, budget, maxFrameBody)
}

func readFrameBudgetedLimit(
	r io.Reader,
	tag byte,
	budget *replicatedFrameByteBudget,
	maxBody int,
) (body []byte, charged int64, err error) {
	if maxBody < 0 || maxBody > maxFrameBody {
		return nil, 0, errFrameTooLarge
	}
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, 0, err
	}
	if hdr[0] != tag {
		return nil, 0, errBadTag
	}
	length := int32(binary.BigEndian.Uint32(hdr[1:]))
	if length < 4 {
		return nil, 0, errBadLength
	}
	if int64(length)-4 > int64(maxBody) {
		return nil, 0, errFrameTooLarge
	}
	size := int(length) - 4
	if size == 0 {
		return nil, 0, nil
	}
	charged = int64(size)
	if budget != nil && !budget.reserve(charged) {
		return nil, 0, errFrameBudget
	}
	body = make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		if budget != nil {
			budget.release(charged)
		}
		return nil, 0, err
	}
	return body, charged, nil
}
