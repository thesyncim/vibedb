package shardservice

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// The shard-service codec: a big-endian length-prefixed framing mirroring
// pgwire/proto.go, with every decode bounded so a malformed or
// oversized frame is rejected rather than turned into an allocation a remote
// peer chose the size of.
//
// A frame is one tag byte followed by an int32 length that, per the pgwire
// convention, covers itself but not the tag, and then the body. The body opens
// with a one-byte wire version. Encoding is deterministic: the same value
// always produces the same bytes, which is what makes the golden vectors a
// stable compatibility artifact.

// Frame tags. A request and a response travel in opposite directions, so a
// single tag value is unambiguous within its direction.
const (
	tagRequest  = 'Q'
	tagResponse = 'R'

	// transactionMarker makes the optional trailing envelope unambiguous while
	// leaving every ordinary frame byte-for-byte unchanged.
	transactionMarker       = 0xd7
	accessScopeMarker       = 0xd8
	readFenceMarker         = 0xd9
	globalIndexLookupMarker = 0xda
	primaryKeyReadMarker    = 0xdb
	mutationCaptureMarker   = 0xdc
	documentScanMarker      = 0xdd
	partialAggregateMarker  = 0xde
	rowBatchMarker          = 0xdf
	exchangeMarker          = 0xe0
	repartitionMarker       = 0xe1
	authorityMarker         = 0xe2
	parameterTypesMarker    = 0xe3
	mutationImageMarker     = 0xe4
	// primaryKeyReadExtendedMarker adds the relation and catalog-frozen
	// document bound. Keep primaryKeyReadMarker on its original grammar so
	// zero-bound candidate requests remain byte-for-byte compatible.
	primaryKeyReadExtendedMarker = 0xe5
	ftsStatsMarker               = 0xe6
	ftsGlobalScoreMarker         = 0xe7
	readCutMarker                = 0xe8
	observedTimestampMarker      = 0xe9
	// readAppliedFloorMarker carries the u64 leader-barrier floor of a
	// ReadFollower request, after any read cut.
	readAppliedFloorMarker = 0xea
	// readAsOfMarker marks an exact historical AS OF SYSTEM TIME snapshot cut.
	readAsOfMarker        = 0xeb
	graphReadMarker       = 0xec
	graphProjectionMarker = 0xed
	graphEdgeMarker       = 0xee
	extensionsMarker      = 0xef
	sqlCursorMarker       = 0xf0
	// sqlClockMarker carries the statement's SQL clock (query.Clock) as two
	// u64 microsecond instants, transaction then statement.
	sqlClockMarker = 0xf1
	// committedReadMarker carries ShardRequest.CommittedRead's transaction and
	// relation.
	committedReadMarker = 0xf2
	// readIntentsMarker carries a nonzero ReadIntentPolicy, after ReadAsOf.
	readIntentsMarker = 0xf5
)

// Limits. Each bounds an allocation a peer would otherwise size. The frame body
// bound caps the whole message; the element counts bound the per-table
// slices before they are grown against bytes that may not be present.
const (
	// The envelope must contain the largest admitted canonical result, including
	// the terminal cut's head, continuation, prepared result and release proof.
	// Per-operation limits and the shared byte budget still apply before any
	// peer-sized allocation; a caller-supplied limit cannot enlarge this ceiling.
	maxFrameBody = max(distributedtxn.MaxMutationBytes+(64<<10),
		replicatedReadResponseFixedBodyBytes+replicatedRequestLedgerReadValueHeaderBytes+
			replicatedstate.MaxRequestLedgerTerminalReadBytes)

	// maxParams, maxColumns, and maxRows bound the three repeated tables.
	// The frame-body bound already limits total bytes; these keep a small frame
	// from naming an enormous element count.
	maxParams  = 1 << 16
	maxColumns = 1 << 16
	maxRows    = 1 << 24
)

// errBadLength reports a frame length field that cannot describe a frame:
// negative, or smaller than the four bytes the field itself occupies.
var errBadLength = errors.New("shardservice: frame length field is not a valid length")

// errFrameTooLarge reports a body larger than this codec accepts.
var errFrameTooLarge = errors.New("shardservice: frame body is larger than this service accepts")

// errFrameBudget reports aggregate native-frame pressure after the peer's
// length header was validated but before a body allocation was made.
var errFrameBudget = errors.New("shardservice: in-flight frame byte budget is full")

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

// errBadTag reports a frame whose tag is not the one expected for its direction.
var errBadTag = errors.New("shardservice: frame has an unexpected tag byte")

// errBadVersion reports a body opening with an unknown wire version.
var errBadVersion = errors.New("shardservice: frame declares an unsupported wire version")

// errTruncated reports a body that ended in the middle of a field.
var errTruncated = errors.New("shardservice: frame body ended inside a field")

// errImpossibleCount reports an element count larger than the remaining body
// could hold. It is separated from truncation because it is the signature of a
// deliberately malformed frame rather than a short read.
var errImpossibleCount = errors.New("shardservice: frame declares more elements than its body can hold")

// errTrailing reports bytes left after a body decoded, which means the sender
// and this decoder disagree about the frame's shape.
var errTrailing = errors.New("shardservice: frame has trailing bytes after its last field")

// errFieldTooLarge reports a value whose length does not fit the codec's bound.
var errFieldTooLarge = errors.New("shardservice: field length exceeds the frame bound")

// errBadEnum reports a discriminator byte outside its closed set.
var errBadEnum = errors.New("shardservice: frame carries an out-of-range enumerator")

// errBadParam reports a typed parameter whose byte payload does not match its
// discriminator (for example malformed JSON or an invalid exact number).
var errBadParam = errors.New("shardservice: frame carries an invalid parameter payload")

var errBadParameterTypes = errors.New("shardservice: frame carries invalid SQL parameter type metadata")

// errBadTransaction reports a non-canonical command, a corrupt durable stage
// record, or a reply whose role and typed state disagree.
var errBadTransaction = errors.New("shardservice: frame carries an invalid transaction envelope")

// errBadGlobalIndexLookup reports a non-canonical raw lookup envelope or an
// attempt to combine that read-only lane with SQL or a transaction command.
var errBadGlobalIndexLookup = errors.New("shardservice: frame carries an invalid global-index lookup")

// errBadPrimaryKeyRead reports a non-canonical primary-key candidate envelope
// or an attempt to combine it with a non-read-only SQL lane.
var errBadPrimaryKeyRead = errors.New("shardservice: frame carries invalid primary-key candidates")

// errBadMutationCapture reports a capture marker combined with a lane that
// could mutate or change the selected snapshot semantics.
var errBadMutationCapture = errors.New("shardservice: frame carries an invalid mutation capture")

var errBadDocumentScan = errors.New("shardservice: frame carries an invalid document scan")

var errBadPartialAggregate = errors.New("shardservice: frame carries an invalid partial aggregate fragment")

var errBadRowBatch = errors.New("shardservice: frame carries an invalid row batch")
var errBadSQLCursor = errors.New("shardservice: frame carries an invalid SQL cursor step")

var errBadSQLClock = errors.New("shardservice: frame carries an invalid SQL clock")

// validSQLClock admits the absent (zero) clock or one that names both
// instants. Their order is not checked: both are wall-clock readings, and
// a clock step between them must not make a statement unservable.
func validSQLClock(clock query.Clock) bool {
	return clock == (query.Clock{}) || (clock.Transaction > 0 && clock.Statement > 0)
}

var errBadCommittedRead = errors.New("shardservice: frame carries an invalid committed read")

// validCommittedRead admits a committed read only on a single strong SQL
// SELECT: no other lane applies its intent rule.
func validCommittedRead(req *ShardRequest) bool {
	if !req.CommittedRead {
		return req.CommittedReadTransaction.IsZero() && req.CommittedReadRelation == 0
	}
	return req.CommittedReadTransaction.IsZero() == (req.CommittedReadRelation == 0) &&
		req.SQL != "" && req.ExecutionMode == ExecutionReadOnly && req.ReadPolicy == ReadStrong && req.ReadCut.IsEmpty() &&
		!req.RowBatch.present() && !req.DocumentScan.present() && !req.GlobalIndexLookup.present() &&
		!req.PrimaryKeyRead.present() && !req.mutationCapturePresent() && !req.Repartition.present() &&
		!req.Exchange.present() && req.Transaction.Operation == TransactionNone && !req.GraphRead.Present() &&
		req.ReadFenceID.IsZero() && !req.HasMinPosition
}

// validSQLCursorRequest admits a cursor step only on an ordinary read-only
// SQL statement; every other lane has its own paging or none.
func validSQLCursorRequest(req *ShardRequest) bool {
	if !req.Cursor.present() {
		return true
	}
	return req.Cursor.canonical() && req.SQL != "" && req.ExecutionMode == ExecutionReadOnly &&
		!req.RowBatch.present() && !req.DocumentScan.present() && !req.GlobalIndexLookup.present() &&
		!req.PrimaryKeyRead.present() && !req.mutationCapturePresent() && !req.Repartition.present() &&
		!req.Exchange.present() && req.Transaction.Operation == TransactionNone && !req.GraphRead.Present() &&
		req.ReadFenceID.IsZero() && !req.HasMinPosition
}

var errBadExchange = errors.New("shardservice: frame carries an invalid exchange command")

var errBadRepartition = errors.New("shardservice: frame carries an invalid repartition producer")

var errBadFTSStats = errors.New("shardservice: frame carries an invalid FTS stats request or reply")

var errBadFTSGlobalScore = errors.New("shardservice: frame carries an invalid FTS global score request")

var errBadReadCut = errors.New("shardservice: frame carries an invalid HLC read cut")

// errBadReadAppliedFloor reports a ReadFollower request without its nonzero
// leader-barrier floor, or a floor on any other read policy.
var errBadReadAppliedFloor = errors.New("shardservice: frame carries an invalid read applied floor")

var errBadObservedTimestamp = errors.New("shardservice: frame carries an invalid HLC observed timestamp")

// errNegativeDuration reports a request deadline encoded as a negative
// duration.
var errNegativeDuration = errors.New("shardservice: request deadline is negative")

// errBadPresence reports an optional-field marker other than absent (0) or
// present (1).
var errBadPresence = errors.New("shardservice: frame carries an invalid optional-field marker")

// errUnexpectedReadPosition reports a position attached to a response shape
// that cannot represent a read.
var errUnexpectedReadPosition = errors.New("shardservice: read position is only valid on a row response")

// errNonCanonicalPosition reports an absent optional paired with a nonzero
// in-memory payload.
var errNonCanonicalPosition = errors.New("shardservice: absent logical position has a nonzero payload")

// encbuf accumulates a frame body. Its appenders never fail on a well-formed
// value; a field that overruns the length bound latches err so the whole encode
// reports it.
type encbuf struct {
	b   []byte
	err error
}

func (e *encbuf) u8(v uint8)   { e.b = append(e.b, v) }
func (e *encbuf) u32(v uint32) { e.b = binary.BigEndian.AppendUint32(e.b, v) }
func (e *encbuf) u64(v uint64) { e.b = binary.BigEndian.AppendUint64(e.b, v) }

func (e *encbuf) fixed16(v [16]byte) { e.b = append(e.b, v[:]...) }

func (e *encbuf) hlcTimestamp(ts hlc.Timestamp) { e.b = ts.AppendBinary(e.b) }

// bytes appends a uint32 length prefix and the raw bytes, bounding the length.
func (e *encbuf) bytes(p []byte) {
	if len(p) > maxFrameBody {
		if e.err == nil {
			e.err = errFieldTooLarge
		}
		return
	}
	e.u32(uint32(len(p)))
	e.b = append(e.b, p...)
}

func (e *encbuf) str(s string) {
	if len(s) > maxFrameBody {
		if e.err == nil {
			e.err = errFieldTooLarge
		}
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

func (d *deccur) fixed8() [8]byte {
	var v [8]byte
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

func writeEncodedFrame(w io.Writer, tag byte, frame []byte) error {
	if len(frame) < 5 || len(frame)-5 > maxFrameBody {
		return errFrameTooLarge
	}
	frame[0] = tag
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(frame)-1))
	n, err := w.Write(frame)
	if err == nil && n != len(frame) {
		err = io.ErrShortWrite
	}
	return err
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

func validateTransactionRequest(tx *TransactionRequest, cacheDecodedMeta bool) error {
	if tx == nil {
		return errBadTransaction
	}
	if tx.Operation == TransactionNone {
		if !tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) != 0 ||
			len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if !tx.Operation.valid() {
		return errBadEnum
	}
	if tx.Operation.stages() {
		if !tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) == 0 ||
			len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		var err error
		if tx.Operation == TransactionStageCoordinator {
			var targets [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
			_, err = distributedtxn.OpenCoordinatorInto(tx.Record, targets[:])
		} else {
			var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
			_, err = distributedtxn.OpenTargetInto(tx.Record, scopes[:])
		}
		if err != nil {
			return errors.Join(errBadTransaction, err)
		}
		return nil
	}
	if tx.Operation.stagesManifestCoordinator() {
		if !tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) == 0 ||
			len(tx.ManifestSegment) == 0 {
			return errBadTransaction
		}
		record, err := distributedtxn.OpenManifestCoordinator(tx.Record)
		if err != nil {
			return errors.Join(errBadTransaction, err)
		}
		meta, err := inspectTransactionManifestFirstSegment(tx.ManifestSegment, record.Manifest)
		if err != nil {
			return errors.Join(errBadTransaction, err)
		}
		if cacheDecodedMeta {
			tx.manifestMeta = &meta
		}
		return nil
	}
	if tx.Operation.stagesManifestSegment() {
		if tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) != 0 ||
			len(tx.ManifestSegment) == 0 {
			return errBadTransaction
		}
		meta, err := inspectTransactionManifestSegment(tx.ManifestSegment)
		if err != nil || meta.index == 0 {
			return errors.Join(errBadTransaction, err)
		}
		if cacheDecodedMeta {
			tx.manifestMeta = &meta
		}
		return nil
	}
	if tx.Operation.readsManifestSegment() {
		if tx.ID.IsZero() || tx.Revision != 0 || len(tx.Record) != 0 || len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if tx.Operation == TransactionScanCoordinator {
		if tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) != 0 || len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if tx.ID.IsZero() || tx.SegmentIndex != 0 || len(tx.Record) != 0 || len(tx.ManifestSegment) != 0 {
		return errBadTransaction
	}
	lookup := tx.Operation == TransactionLookupCoordinator ||
		tx.Operation == TransactionLookupTarget || tx.Operation == TransactionReadTarget
	if (lookup && tx.Revision != 0) || (!lookup && tx.Revision == 0) {
		return errBadTransaction
	}
	return nil
}

func validateTransactionReply(tx TransactionReply) error {
	if tx.Role == TransactionRoleNone {
		if !tx.ID.IsZero() || tx.Revision != 0 ||
			tx.RecoveryExpired ||
			tx.CoordinatorState != distributedtxn.CoordinatorInvalid ||
			tx.TargetState != distributedtxn.TargetInvalid ||
			tx.RecordKind != TransactionRecordNone || tx.SegmentIndex != 0 || len(tx.Record) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if tx.ID.IsZero() || tx.Revision == 0 {
		return errBadTransaction
	}
	switch tx.Role {
	case TransactionRoleCoordinator:
		if tx.CoordinatorState < distributedtxn.CoordinatorStaging ||
			tx.CoordinatorState > distributedtxn.CoordinatorRetired ||
			tx.TargetState != distributedtxn.TargetInvalid {
			return errBadTransaction
		}
		switch tx.RecordKind {
		case TransactionRecordNone:
			if tx.SegmentIndex != 0 || len(tx.Record) != 0 {
				return errBadTransaction
			}
		case TransactionRecordInlineCoordinator:
			if tx.SegmentIndex != 0 || len(tx.Record) == 0 {
				return errBadTransaction
			}
			var targets [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
			record, err := distributedtxn.OpenCoordinatorInto(tx.Record, targets[:])
			if err != nil || record.ID != tx.ID {
				return errors.Join(errBadTransaction, err)
			}
		case TransactionRecordManifestCoordinator:
			if tx.SegmentIndex != 0 || len(tx.Record) == 0 {
				return errBadTransaction
			}
			record, err := distributedtxn.OpenManifestCoordinator(tx.Record)
			if err != nil || record.ID != tx.ID {
				return errors.Join(errBadTransaction, err)
			}
		case TransactionRecordManifestSegment:
			if len(tx.Record) == 0 {
				return errBadTransaction
			}
			meta, err := inspectTransactionManifestSegment(tx.Record)
			if err != nil || meta.index != tx.SegmentIndex {
				return errors.Join(errBadTransaction, err)
			}
		default:
			return errBadTransaction
		}
	case TransactionRoleTarget:
		if tx.RecoveryExpired || tx.TargetState < distributedtxn.TargetStaged ||
			tx.TargetState > distributedtxn.TargetReleased ||
			tx.CoordinatorState != distributedtxn.CoordinatorInvalid {
			return errBadTransaction
		}
		if tx.SegmentIndex != 0 {
			return errBadTransaction
		}
		switch tx.RecordKind {
		case TransactionRecordNone:
			if len(tx.Record) != 0 {
				return errBadTransaction
			}
		case TransactionRecordTarget:
			if len(tx.Record) == 0 {
				return errBadTransaction
			}
			var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
			record, err := distributedtxn.OpenTargetInto(tx.Record, scopes[:])
			if err != nil || record.ID != tx.ID {
				return errors.Join(errBadTransaction, err)
			}
		default:
			return errBadTransaction
		}
	default:
		return errBadEnum
	}
	return nil
}

// openTransactionManifestSegment bounds all decoder scratch to one manifest
// page. The segmented lane is cold recovery/control traffic; it never sizes an
// allocation from an unauthenticated aggregate target count.
type transactionManifestScratch struct {
	targets [distributedtxn.MaxManifestPageTargets]distributedtxn.TransactionTargetRef
	// Prefix compression can reconstruct two full 255-byte identities per
	// target from one 64 KiB page. This exact one-page maximum is a scratch
	// bound, never an aggregate transaction allocation.
	identities [distributedtxn.MaxManifestPageTargets * distributedtxn.MaxShardIdentityBytes * 2]byte
}

var transactionManifestScratchPool = sync.Pool{New: func() any {
	return new(transactionManifestScratch)
}}

func borrowTransactionManifestScratch() *transactionManifestScratch {
	return transactionManifestScratchPool.Get().(*transactionManifestScratch)
}

func releaseTransactionManifestScratch(scratch *transactionManifestScratch) {
	if scratch != nil {
		transactionManifestScratchPool.Put(scratch)
	}
}

func inspectTransactionManifestSegment(raw []byte) (transactionManifestSegmentMeta, error) {
	scratch := borrowTransactionManifestScratch()
	defer releaseTransactionManifestScratch(scratch)
	page, err := distributedtxn.OpenManifestSegment(raw, scratch.targets[:], scratch.identities[:])
	if err != nil {
		return transactionManifestSegmentMeta{}, err
	}
	return transactionManifestMeta(page), nil
}

func inspectTransactionManifestFirstSegment(
	raw []byte,
	descriptor distributedtxn.ManifestDescriptor,
) (transactionManifestSegmentMeta, error) {
	reader, err := distributedtxn.NewManifestReader(descriptor)
	if err != nil {
		return transactionManifestSegmentMeta{}, err
	}
	scratch := borrowTransactionManifestScratch()
	defer releaseTransactionManifestScratch(scratch)
	page, err := reader.OpenNext(raw, scratch.targets[:], scratch.identities[:])
	if err != nil {
		return transactionManifestSegmentMeta{}, err
	}
	meta := transactionManifestMeta(page)
	if !manifestFirstPageWithinDescriptor(meta, len(raw), descriptor) {
		return transactionManifestSegmentMeta{}, distributedtxn.ErrCorrupt
	}
	if descriptor.SegmentCount == 1 {
		if err := reader.Seal(); err != nil {
			return transactionManifestSegmentMeta{}, err
		}
	}
	return meta, nil
}

func transactionManifestMeta(page distributedtxn.ManifestPage) transactionManifestSegmentMeta {
	first := page.Targets[0]
	meta := transactionManifestSegmentMeta{
		valid: true, index: page.Segment.Index,
		firstTarget:     page.Segment.FirstTarget,
		targetCount:     page.Segment.TargetCount,
		distributionLen: uint8(len(first.Distribution)), shardLen: uint8(len(first.Shard)),
		routingVersion: first.RoutingVersion, allocation: first.AllocationGeneration,
		ownershipEpoch: first.OwnershipEpoch,
	}
	copy(meta.distribution[:], first.Distribution)
	copy(meta.shard[:], first.Shard)
	return meta
}

func manifestFirstPageWithinDescriptor(
	meta transactionManifestSegmentMeta,
	rawBytes int,
	descriptor distributedtxn.ManifestDescriptor,
) bool {
	if !meta.valid || meta.index != 0 || meta.firstTarget != 0 || rawBytes <= 0 ||
		descriptor.SegmentCount == 0 || uint64(meta.targetCount) > descriptor.TargetCount ||
		uint64(rawBytes) > descriptor.EncodedBytes {
		return false
	}
	if descriptor.SegmentCount == 1 {
		return uint64(meta.targetCount) == descriptor.TargetCount &&
			uint64(rawBytes) == descriptor.EncodedBytes
	}
	return uint64(meta.targetCount) < descriptor.TargetCount &&
		uint64(rawBytes) < descriptor.EncodedBytes
}

var errBadGraphRead = errors.New("shardservice: invalid replicated graph read")

var errBadReadIntents = errors.New("shardservice: invalid read intent policy")

var errBadExtensions = errors.New("shardservice: invalid extension image")

func validGraphRead(req *ShardRequest) bool {
	return req.GraphRead.Valid() && req.ExecutionMode == ExecutionReadOnly &&
		(req.ReadPolicy == ReadStrong && req.ReadAppliedFloor == 0 ||
			req.ReadPolicy == ReadFollower && req.ReadAppliedFloor != 0) && req.ReadCut.IsEmpty() && !req.ReadAsOf &&
		req.SQL == "" && len(req.Params)+len(req.ParamTypes) == 0 && !req.PartialAggregate &&
		!req.RowBatch.present() && !req.HasMinPosition && req.BucketBits == 0 && len(req.AccessScopes) == 0 &&
		req.ReadFenceID.IsZero() && !req.GlobalIndexLookup.present() && !req.PrimaryKeyRead.present() &&
		!req.mutationCapturePresent() && !req.DocumentScan.present() && !req.Repartition.present() &&
		!req.Exchange.present() && req.Transaction.Operation == TransactionNone &&
		!req.FTSStats.present() && !req.FTSGlobalScore.present() && req.MaxRows == 1 && req.MaxResultBytes >= 128
}

func validateExchangeRequest(req *ShardRequest) error {
	if !req.Exchange.canonical() {
		return errBadExchange
	}
	if !req.Exchange.present() {
		return nil
	}
	if req.SQL != "" || len(req.Params) != 0 || len(req.ParamTypes) != 0 || req.PartialAggregate ||
		req.RowBatch.present() || req.HasMinPosition || req.MinPosition != (Position{}) ||
		req.MaxResultBytes != 0 || req.MaxRows != 0 || req.BucketBits != 0 ||
		len(req.AccessScopes) != 0 || !req.ReadFenceID.IsZero() ||
		req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() ||
		req.mutationCapturePresent() || req.DocumentScan.present() || req.Repartition.present() ||
		req.Transaction.Operation != TransactionNone {
		return errBadExchange
	}
	wantMode := ExecutionReadWrite
	if req.Exchange.Operation == ExchangePull {
		wantMode = ExecutionReadOnly
	}
	if req.ExecutionMode != wantMode {
		return errBadExchange
	}
	return nil
}

func validateRepartitionRequest(req *ShardRequest) error {
	if !req.Repartition.canonical() {
		return errBadRepartition
	}
	if !req.Repartition.present() {
		return nil
	}
	if req.SQL == "" || req.ExecutionMode != ExecutionReadOnly ||
		req.MaxRows == 0 || req.MaxResultBytes == 0 || req.RowBatch.present() ||
		req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() ||
		req.mutationCapturePresent() || req.DocumentScan.present() || req.Exchange.present() ||
		req.Transaction.Operation != TransactionNone {
		return errBadRepartition
	}
	return nil
}

// ValidateRequest validates the complete semantic request grammar without
// serializing it. The replicated semantic dispatcher uses this entry point
// for its local path so local execution observes the same bounds and field
// exclusions as the authenticated wire path. It deliberately does not mutate
// req or retain any of its borrowed buffers.
func ValidateRequest(req *ShardRequest) error {
	if req == nil {
		return errors.New("shardservice: ValidateRequest requires a non-nil request")
	}
	if req.Deadline < 0 {
		return errNegativeDuration
	}
	if req.Extensions != "" && req.SQL == "" {
		return errBadExtensions
	}
	if !validSQLClock(req.SQLClock) {
		return errBadSQLClock
	}
	if !validSQLCursorRequest(req) {
		return errBadSQLCursor
	}
	if !validCommittedRead(req) {
		return errBadCommittedRead
	}
	if !req.ReadPolicy.valid() {
		return errBadEnum
	}
	if !req.ExecutionMode.valid() {
		return errBadEnum
	}
	if !validReadAppliedFloor(req.ReadPolicy, req.ReadAppliedFloor) {
		return errBadReadAppliedFloor
	}
	authorityPresent := req.Authority.Node != (rafttransport.NodeID{}) ||
		req.Authority.Generation != 0
	if authorityPresent && !req.Authority.Valid() {
		return errBadPresence
	}
	if len(req.Params) > maxParams {
		return errFieldTooLarge
	}
	if len(req.ParamTypes) != 0 &&
		(req.SQL == "" || !validSQLParameterTypes(req.Params, req.ParamTypes)) {
		return errBadParameterTypes
	}
	for i := range req.Params {
		p := req.Params[i]
		if !p.Kind.valid() {
			return errBadEnum
		}
		if !p.Valid() {
			return errBadParam
		}
	}
	if err := validateTransactionRequest(&req.Transaction, false); err != nil {
		return err
	}
	if err := validateExchangeRequest(req); err != nil {
		return err
	}
	if err := validateRepartitionRequest(req); err != nil {
		return err
	}
	if req.GraphRead.Present() && !validGraphRead(req) {
		return errBadGraphRead
	}
	if !req.GlobalIndexLookup.canonical() {
		return errBadGlobalIndexLookup
	}
	globalIndexLookupBytes := uint64(4)
	for i := range req.GlobalIndexLookup.KeyTuples {
		globalIndexLookupBytes += uint64(4 + len(req.GlobalIndexLookup.KeyTuples[i]))
		if globalIndexLookupBytes > maxFrameBody {
			return errFieldTooLarge
		}
	}
	if len(req.PrimaryKeyRead.Keys) > maxParams {
		return errFieldTooLarge
	}
	if !req.PrimaryKeyRead.canonical() {
		return errBadPrimaryKeyRead
	}
	if !req.DocumentScan.canonical() {
		return errBadDocumentScan
	}
	if req.MutationCapture && req.MutationImageCapture {
		return errBadMutationCapture
	}
	mutationCapture := req.mutationCapturePresent()
	primaryReadBytes := uint64(1 + 4 + 4)
	if req.PrimaryKeyRead.Relation != 0 || req.PrimaryKeyRead.MaxDocumentBytes != 0 {
		primaryReadBytes += 1 + 4
	}
	for i := range req.PrimaryKeyRead.PrimaryPaths {
		primaryReadBytes += uint64(4 + len(req.PrimaryKeyRead.PrimaryPaths[i]))
		if primaryReadBytes > maxFrameBody {
			return errFieldTooLarge
		}
	}
	for i := range req.PrimaryKeyRead.Keys {
		primaryReadBytes += uint64(4 + len(req.PrimaryKeyRead.Keys[i]))
		if primaryReadBytes > maxFrameBody {
			return errFieldTooLarge
		}
	}
	if !distributedtxn.ValidateIntentScopes(req.AccessScopes, req.BucketBits) {
		return errBadTransaction
	}
	if req.Transaction.Operation != TransactionNone &&
		(len(req.ParamTypes) != 0 || !req.ReadFenceID.IsZero() || req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() || mutationCapture || req.DocumentScan.present()) {
		if req.GlobalIndexLookup.present() {
			return errBadGlobalIndexLookup
		}
		return errBadTransaction
	}
	if req.GlobalIndexLookup.present() &&
		(req.SQL != "" || len(req.Params) != 0 || req.PrimaryKeyRead.present() || mutationCapture || req.DocumentScan.present() || req.ExecutionMode != ExecutionReadOnly) {
		return errBadGlobalIndexLookup
	}
	if req.PrimaryKeyRead.present() && (req.SQL == "" || mutationCapture || req.DocumentScan.present() || req.ExecutionMode != ExecutionReadOnly) {
		return errBadPrimaryKeyRead
	}
	if mutationCapture && (req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || req.DocumentScan.present() ||
		!req.ReadFenceID.IsZero()) {
		return errBadMutationCapture
	}
	if req.DocumentScan.present() && (req.SQL != "" || len(req.Params) != 0 ||
		req.ExecutionMode != ExecutionReadOnly || !req.ReadFenceID.IsZero() ||
		req.MaxRows == 0 || req.MaxResultBytes == 0 || mutationCapture) {
		return errBadDocumentScan
	}
	if req.PartialAggregate && (req.SQL == "" || req.ExecutionMode != ExecutionReadOnly ||
		mutationCapture || req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
		req.Transaction.Operation != TransactionNone) {
		return errBadPartialAggregate
	}
	if !req.RowBatch.canonical() || (req.RowBatch.present() &&
		(req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.Transaction.Operation != TransactionNone || req.MaxRows == 0 ||
			req.MaxResultBytes == 0)) {
		return errBadRowBatch
	}
	if !req.FTSStats.canonical() || (req.FTSStats.present() &&
		(req.SQL != "" || len(req.Params) != 0 || len(req.ParamTypes) != 0 ||
			req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.PrimaryKeyRead.present() || req.PartialAggregate ||
			req.RowBatch.present() || req.Repartition.present() ||
			req.Exchange.present() || req.Transaction.Operation != TransactionNone ||
			req.FTSGlobalScore.present())) {
		return errBadFTSStats
	}
	if !req.FTSGlobalScore.canonical() || (req.FTSGlobalScore.present() &&
		(req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.PartialAggregate || req.RowBatch.present() ||
			req.Repartition.present() || req.Exchange.present() ||
			req.Transaction.Operation != TransactionNone || req.FTSStats.present())) {
		return errBadFTSGlobalScore
	}
	if req.HasMinPosition {
		if err := req.MinPosition.Validate(); err != nil {
			return err
		}
	} else if !req.MinPosition.IsZero() {
		return errNonCanonicalPosition
	}
	if _, err := requestFrameBytes(req); err != nil {
		return err
	}
	return nil
}

// RequestFrameBytes returns the exact encoded request size, including the
// five-byte frame header, without materializing a frame. It shares the same
// checked size grammar used by ValidateRequest and is intended for admission
// reservations at semantic and remote transport boundaries.
func RequestFrameBytes(req *ShardRequest) (int, error) {
	if err := ValidateRequest(req); err != nil {
		return 0, err
	}
	return requestFrameBytes(req)
}

func requestFrameBytes(req *ShardRequest) (int, error) {
	if req == nil {
		return 0, errBadParam
	}
	total := 1 // wire version
	add := func(n int) error {
		if n < 0 || n > maxFrameBody-total {
			return errFrameTooLarge
		}
		total += n
		return nil
	}
	addBytes := func(p []byte) error {
		if len(p) > maxFrameBody {
			return errFieldTooLarge
		}
		return add(4 + len(p))
	}
	addString := func(s string) error {
		if len(s) > maxFrameBody {
			return errFieldTooLarge
		}
		return add(4 + len(s))
	}
	if g := req.GraphRead; g.Present() {
		if g.Weight != 0 || g.Filter != 0 {
			if err := add(1 + 4 + 4 + len(g.Value)); err != nil {
				return 0, err
			}
		}
		if g.Blocks || g.Edge != 0 || len(g.Predicate) > 0 {
			if err := add(1 + 4 + 4 + len(g.Predicate)); err != nil {
				return 0, err
			}
		}
		if err := add(1 + 4 + 4 + 8 + 4 + len(g.IDs) + 4 + len(g.Start)); err != nil {
			return 0, err
		}
	}
	for _, value := range []string{string(req.SQL), string(req.Distribution), string(req.Shard)} {
		if err := addString(value); err != nil {
			return 0, err
		}
	}
	if err := add(8*3 + 1 + 1 + 8 + 8 + 8 + 4); err != nil {
		return 0, err
	}
	for _, parameter := range req.Params {
		if err := add(1); err != nil {
			return 0, err
		}
		switch parameter.Kind {
		case ParamBool:
			if err := add(1); err != nil {
				return 0, err
			}
		case ParamNumber, ParamString, ParamDocument:
			if err := addBytes(parameter.Bytes); err != nil {
				return 0, err
			}
		}
	}
	if req.HasMinPosition {
		if err := add(1 + 1 + len(req.MinPosition.Distribution) + 1 + len(req.MinPosition.Shard) + 16 + 8); err != nil {
			return 0, err
		}
	} else if err := add(1); err != nil {
		return 0, err
	}
	if len(req.AccessScopes) != 0 {
		if err := add(1 + 1 + 4 + 8*len(req.AccessScopes)); err != nil {
			return 0, err
		}
	}
	if !req.ReadFenceID.IsZero() {
		if err := add(1 + 16); err != nil {
			return 0, err
		}
	}
	if req.GlobalIndexLookup.present() {
		if err := add(1 + 8 + 8 + 4 + 1 + 1); err != nil {
			return 0, err
		}
		if err := addBytes(req.GlobalIndexLookup.Relation); err != nil {
			return 0, err
		}
		for _, tuple := range req.GlobalIndexLookup.KeyTuples {
			if err := addBytes(tuple); err != nil {
				return 0, err
			}
		}
	}
	if req.PrimaryKeyRead.present() {
		primaryKeyReadBytes := 1 + 4 + 4
		if req.PrimaryKeyRead.Relation != 0 || req.PrimaryKeyRead.MaxDocumentBytes != 0 {
			primaryKeyReadBytes += 1 + 4
		}
		if err := add(primaryKeyReadBytes); err != nil {
			return 0, err
		}
		for _, path := range req.PrimaryKeyRead.PrimaryPaths {
			if err := addBytes(path); err != nil {
				return 0, err
			}
		}
		for _, key := range req.PrimaryKeyRead.Keys {
			if err := addBytes(key); err != nil {
				return 0, err
			}
		}
	}
	if req.MutationCapture {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if req.DocumentScan.present() {
		if err := add(1); err != nil {
			return 0, err
		}
		if err := addBytes(req.DocumentScan.Relation); err != nil {
			return 0, err
		}
		if err := addBytes(req.DocumentScan.After); err != nil {
			return 0, err
		}
	}
	if req.PartialAggregate {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if req.RowBatch.present() {
		if err := add(1 + 4 + 4); err != nil {
			return 0, err
		}
	}
	if req.Repartition.present() {
		if err := add(1 + repartitionRequestBytes(req.Repartition)); err != nil {
			return 0, err
		}
	}
	if req.Exchange.present() {
		if err := add(1 + exchangeRequestBytes(req.Exchange)); err != nil {
			return 0, err
		}
	}
	if req.Transaction.Operation != TransactionNone {
		if err := add(1 + transactionRequestBytes(req.Transaction)); err != nil {
			return 0, err
		}
	}
	if req.Authority.Valid() {
		if err := add(1 + 16 + 8); err != nil {
			return 0, err
		}
	}
	if len(req.ParamTypes) != 0 {
		if err := add(1 + 4 + len(req.ParamTypes)); err != nil {
			return 0, err
		}
	}
	if req.FTSStats.present() {
		if err := add(1 + 4); err != nil {
			return 0, err
		}
		if err := addString(req.FTSStats.Table); err != nil {
			return 0, err
		}
		if err := addString(req.FTSStats.Path); err != nil {
			return 0, err
		}
		if err := addString(req.FTSStats.Query); err != nil {
			return 0, err
		}
	}
	if req.FTSGlobalScore.present() {
		if err := add(1 + 1 + 4 + 4 + 4 + len(req.FTSGlobalScore.ScoreCols)*4); err != nil {
			return 0, err
		}
		if err := addString(req.FTSGlobalScore.Query); err != nil {
			return 0, err
		}
		if err := addBytes(req.FTSGlobalScore.GlobalStats); err != nil {
			return 0, err
		}
	}
	if req.MutationImageCapture {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if !req.ReadCut.IsEmpty() {
		if err := add(1 + hlc.BinarySize); err != nil {
			return 0, err
		}
	}
	if req.ReadAppliedFloor != 0 {
		if err := add(1 + 8); err != nil {
			return 0, err
		}
	}
	if req.ReadAsOf {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if req.ReadIntents != ReadIntentsRefuse {
		if err := add(1 + 1); err != nil {
			return 0, err
		}
	}
	if req.Extensions != "" {
		if err := add(1); err != nil {
			return 0, err
		}
		if err := addString(req.Extensions); err != nil {
			return 0, err
		}
	}
	if req.Cursor.present() {
		if err := add(1 + 1 + 4 + 8 + 8 + 8); err != nil {
			return 0, err
		}
	}
	if req.SQLClock != (query.Clock{}) {
		if err := add(1 + 8 + 8); err != nil {
			return 0, err
		}
	}
	if req.CommittedRead {
		if err := add(1 + len(req.CommittedReadTransaction) + 4); err != nil {
			return 0, err
		}
	}
	return total + 5, nil // tag and four-byte length are included in the frame header
}

func repartitionRequestBytes(request RepartitionRequest) int {
	// fixed operation plus stage, attempt, producer, key/target counts and
	// block rows/bytes, followed by the memory ceiling.
	total := 16 + 4*7 + 8
	for _, column := range request.KeyColumns {
		_ = column
		total += 4
	}
	for _, target := range request.Targets {
		total += 4 + len(target.Address) + 4 + len(target.Distribution) +
			4 + len(target.Shard) + 8*3
	}
	return total
}

func exchangeRequestBytes(request ExchangeRequest) int {
	total := 1 + 16 + 4 + 4 + 4
	switch request.Operation {
	case ExchangeOpen:
		total += 4*3 + 8*4
	case ExchangePush:
		// producer, sequence, rows, final marker, and the length-prefixed
		// mailbox bytes.
		total += 4 + 4 + 4 + 1 + 4 + len(request.Batch.Data)
	case ExchangePull:
		total++
		if request.HasAck {
			total += 4 + 4
		}
	case ExchangeReduce:
		total += 16 + 4*3 + 4 + len(request.Kinds) + 4 + 4*len(request.GroupKeys) + 8 + 4 + 4
	}
	return total
}

func transactionRequestBytes(request TransactionRequest) int {
	total := 1
	switch {
	case request.Operation.stages():
		total += 4 + len(request.Record)
	case request.Operation.stagesManifestCoordinator():
		total += 4 + len(request.Record) + 4 + len(request.ManifestSegment)
	case request.Operation.stagesManifestSegment():
		total += 16 + 4 + len(request.ManifestSegment)
	case request.Operation.readsManifestSegment():
		total += 16 + 4
	default:
		total += 16 + 8
	}
	return total
}

func encodeRepartitionRequest(e *encbuf, request RepartitionRequest) {
	e.fixed16(request.Operation)
	e.u32(request.Stage)
	e.u32(request.Attempt)
	e.u32(uint32(request.Producer))
	e.u32(uint32(len(request.KeyColumns)))
	for _, column := range request.KeyColumns {
		e.u32(uint32(column))
	}
	e.u32(uint32(len(request.Targets)))
	for i := range request.Targets {
		target := request.Targets[i]
		e.bytes(target.Address)
		e.str(string(target.Distribution))
		e.str(string(target.Shard))
		e.u64(uint64(target.AllocationGeneration))
		e.u64(uint64(target.RoutingVersion))
		e.u64(uint64(target.OwnershipEpoch))
	}
	e.u32(request.BlockRows)
	e.u32(request.BlockBytes)
	e.u64(request.MaxMemory)
}

func decodeRepartitionRequest(d *deccur) (RepartitionRequest, error) {
	request := RepartitionRequest{
		Operation: exchange.ID(d.fixed16()), Stage: d.u32(), Attempt: d.u32(),
	}
	producer := d.u32()
	if producer > math.MaxUint16 {
		return RepartitionRequest{}, errBadRepartition
	}
	request.Producer = uint16(producer)
	keys := d.count(4, MaxRepartitionKeyColumns)
	if keys != 0 {
		request.KeyColumns = make([]uint16, keys)
		for i := range request.KeyColumns {
			column := d.u32()
			if column > math.MaxUint16 {
				return RepartitionRequest{}, errBadRepartition
			}
			request.KeyColumns[i] = uint16(column)
		}
	}
	targets := d.count(36, MaxRepartitionTargets)
	if targets != 0 {
		request.Targets = make([]RepartitionTarget, targets)
		for i := range request.Targets {
			request.Targets[i] = RepartitionTarget{
				Address: d.slice(), Distribution: distribution.DistributionName(d.str()),
				Shard:                distribution.ShardID(d.str()),
				AllocationGeneration: distribution.ShardAllocationGeneration(d.u64()),
				RoutingVersion:       distribution.RoutingVersion(d.u64()),
				OwnershipEpoch:       distribution.OwnershipEpoch(d.u64()),
			}
		}
	}
	request.BlockRows = d.u32()
	request.BlockBytes = d.u32()
	request.MaxMemory = d.u64()
	if d.bad() {
		return RepartitionRequest{}, d.why
	}
	if !request.canonical() {
		return RepartitionRequest{}, errBadRepartition
	}
	return request, nil
}

func encodeExchangeRequest(e *encbuf, request ExchangeRequest) {
	e.u8(uint8(request.Operation))
	e.fixed16(request.Key.Operation)
	e.u32(request.Key.Stage)
	e.u32(request.Key.Partition)
	e.u32(request.Key.Attempt)
	switch request.Operation {
	case ExchangeOpen:
		e.u32(uint32(request.Producers))
		e.u32(uint32(request.QueuedBatches))
		e.u32(uint32(request.ProducerBatches))
		e.u64(request.BufferedRows)
		e.u64(request.BufferedBytes)
		e.u64(request.TotalRows)
		e.u64(request.TotalBytes)
	case ExchangePush:
		encodeExchangeBatch(e, request.Batch)
	case ExchangePull:
		if request.HasAck {
			e.u8(1)
			e.u32(uint32(request.AckProducer))
			e.u32(request.AckSequence)
		} else {
			e.u8(0)
		}
	case ExchangeReduce:
		e.fixed16(request.Output.Operation)
		e.u32(request.Output.Stage)
		e.u32(request.Output.Partition)
		e.u32(request.Output.Attempt)
		e.u32(uint32(len(request.Kinds)))
		for _, kind := range request.Kinds {
			e.u8(uint8(kind))
		}
		e.u32(uint32(len(request.GroupKeys)))
		for _, column := range request.GroupKeys {
			e.u32(uint32(column))
		}
		e.u64(request.MaxStateBytes)
		e.u32(request.BlockRows)
		e.u32(request.BlockBytes)
	}
}

func decodeExchangeRequest(d *deccur) (ExchangeRequest, error) {
	request := ExchangeRequest{
		Operation: ExchangeOperation(d.u8()),
		Key: exchange.Key{
			Operation: exchange.ID(d.fixed16()),
			Stage:     d.u32(), Partition: d.u32(), Attempt: d.u32(),
		},
	}
	switch request.Operation {
	case ExchangeOpen:
		producers := d.u32()
		queued := d.u32()
		producerBatches := d.u32()
		if producers > math.MaxUint16 || queued > math.MaxUint16 || producerBatches > math.MaxUint16 {
			return ExchangeRequest{}, errBadExchange
		}
		request.Producers = uint16(producers)
		request.QueuedBatches = uint16(queued)
		request.ProducerBatches = uint16(producerBatches)
		request.BufferedRows = d.u64()
		request.BufferedBytes = d.u64()
		request.TotalRows = d.u64()
		request.TotalBytes = d.u64()
	case ExchangePush:
		batch, err := decodeExchangeBatch(d)
		if err != nil {
			return ExchangeRequest{}, err
		}
		request.Batch = batch
	case ExchangePull:
		present := d.u8()
		if present > 1 {
			return ExchangeRequest{}, errBadPresence
		}
		request.HasAck = present == 1
		if request.HasAck {
			producer := d.u32()
			if producer > math.MaxUint16 {
				return ExchangeRequest{}, errBadExchange
			}
			request.AckProducer = uint16(producer)
			request.AckSequence = d.u32()
		}
	case ExchangeCancel:
	case ExchangeReduce:
		request.Output = exchange.Key{
			Operation: exchange.ID(d.fixed16()), Stage: d.u32(),
			Partition: d.u32(), Attempt: d.u32(),
		}
		kinds := d.count(1, MaxExchangeReducerColumns)
		if kinds > 0 {
			request.Kinds = make([]distributedagg.Kind, kinds)
			for i := range request.Kinds {
				request.Kinds[i] = distributedagg.Kind(d.u8())
			}
		}
		keys := d.count(4, MaxRepartitionKeyColumns)
		if keys > 0 {
			request.GroupKeys = make([]uint16, keys)
			for i := range request.GroupKeys {
				column := d.u32()
				if column > math.MaxUint16 {
					return ExchangeRequest{}, errBadExchange
				}
				request.GroupKeys[i] = uint16(column)
			}
		}
		request.MaxStateBytes = d.u64()
		request.BlockRows = d.u32()
		request.BlockBytes = d.u32()
	default:
		return ExchangeRequest{}, errBadEnum
	}
	if d.bad() {
		return ExchangeRequest{}, d.why
	}
	if !request.canonical() {
		return ExchangeRequest{}, errBadExchange
	}
	return request, nil
}

func encodeExchangeBatch(e *encbuf, batch exchange.Batch) {
	e.u32(uint32(batch.Producer))
	e.u32(batch.Sequence)
	e.u32(batch.Rows)
	if batch.Final {
		e.u8(1)
	} else {
		e.u8(0)
	}
	e.bytes(batch.Data)
}

func decodeExchangeBatch(d *deccur) (exchange.Batch, error) {
	producer := d.u32()
	batch := exchange.Batch{Sequence: d.u32(), Rows: d.u32()}
	final := d.u8()
	if producer > math.MaxUint16 || final > 1 {
		return exchange.Batch{}, errBadExchange
	}
	batch.Producer = uint16(producer)
	batch.Final = final == 1
	batch.Data = d.slice()
	if d.bad() {
		return exchange.Batch{}, d.why
	}
	if !canonicalExchangeBatch(batch) {
		return exchange.Batch{}, errBadExchange
	}
	return batch, nil
}

func encodeExchangeReply(e *encbuf, reply ExchangeReply) {
	e.u8(uint8(reply.Operation))
	if reply.Operation != ExchangePull {
		return
	}
	if reply.EOF {
		e.u8(1)
		return
	}
	e.u8(0)
	encodeExchangeBatch(e, reply.Batch)
}

func decodeExchangeReply(d *deccur) (ExchangeReply, error) {
	reply := ExchangeReply{Operation: ExchangeOperation(d.u8())}
	if !reply.Operation.valid() {
		return ExchangeReply{}, errBadEnum
	}
	if reply.Operation == ExchangePull {
		eof := d.u8()
		if eof > 1 {
			return ExchangeReply{}, errBadPresence
		}
		reply.EOF = eof == 1
		if !reply.EOF {
			batch, err := decodeExchangeBatch(d)
			if err != nil {
				return ExchangeReply{}, err
			}
			reply.Batch = batch
		}
	}
	if d.bad() {
		return ExchangeReply{}, d.why
	}
	if !reply.canonical() {
		return ExchangeReply{}, errBadExchange
	}
	return reply, nil
}

func encodeTransactionRequest(e *encbuf, tx TransactionRequest) {
	e.u8(uint8(tx.Operation))
	if tx.Operation.stages() {
		e.bytes(tx.Record)
		return
	}
	if tx.Operation.stagesManifestCoordinator() {
		e.bytes(tx.Record)
		e.bytes(tx.ManifestSegment)
		return
	}
	if tx.Operation.stagesManifestSegment() {
		e.fixed16(tx.ID)
		e.bytes(tx.ManifestSegment)
		return
	}
	if tx.Operation.readsManifestSegment() {
		e.fixed16(tx.ID)
		e.u32(tx.SegmentIndex)
		return
	}
	e.fixed16(tx.ID)
	e.u64(tx.Revision)
}

func decodeTransactionRequest(d *deccur) (TransactionRequest, error) {
	tx := TransactionRequest{Operation: TransactionOperation(d.u8())}
	if d.bad() {
		return TransactionRequest{}, d.why
	}
	if tx.Operation == TransactionNone {
		return TransactionRequest{}, errBadTransaction
	}
	if tx.Operation.stages() {
		tx.Record = d.slice()
	} else if tx.Operation.stagesManifestCoordinator() {
		tx.Record = d.slice()
		tx.ManifestSegment = d.slice()
	} else if tx.Operation.stagesManifestSegment() {
		tx.ID = distributedtxn.ID(d.fixed16())
		tx.ManifestSegment = d.slice()
	} else if tx.Operation.readsManifestSegment() {
		tx.ID = distributedtxn.ID(d.fixed16())
		tx.SegmentIndex = d.u32()
	} else {
		tx.ID = distributedtxn.ID(d.fixed16())
		tx.Revision = d.u64()
	}
	if d.bad() {
		return TransactionRequest{}, d.why
	}
	if err := validateTransactionRequest(&tx, true); err != nil {
		return TransactionRequest{}, err
	}
	return tx, nil
}

func encodeTransactionReply(e *encbuf, tx TransactionReply) {
	e.u8(uint8(tx.Role))
	e.fixed16(tx.ID)
	e.u64(tx.Revision)
	if tx.RecoveryExpired {
		e.u8(1)
	} else {
		e.u8(0)
	}
	if tx.Role == TransactionRoleCoordinator {
		e.u8(uint8(tx.CoordinatorState))
	} else {
		e.u8(uint8(tx.TargetState))
	}
	e.u8(uint8(tx.RecordKind))
	e.u32(tx.SegmentIndex)
	e.bytes(tx.Record)
}

func decodeTransactionReply(d *deccur) (TransactionReply, error) {
	tx := TransactionReply{Role: TransactionRole(d.u8())}
	if tx.Role == TransactionRoleNone {
		return TransactionReply{}, errBadTransaction
	}
	tx.ID = distributedtxn.ID(d.fixed16())
	tx.Revision = d.u64()
	expired := d.u8()
	if expired > 1 {
		return TransactionReply{}, errBadPresence
	}
	tx.RecoveryExpired = expired == 1
	state := d.u8()
	if tx.Role == TransactionRoleCoordinator {
		tx.CoordinatorState = distributedtxn.CoordinatorState(state)
	} else if tx.Role == TransactionRoleTarget {
		tx.TargetState = distributedtxn.TargetState(state)
	}
	tx.RecordKind = TransactionRecordKind(d.u8())
	tx.SegmentIndex = d.u32()
	tx.Record = d.slice()
	if d.bad() {
		return TransactionReply{}, d.why
	}
	if err := validateTransactionReply(tx); err != nil {
		return TransactionReply{}, err
	}
	return tx, nil
}

// EncodeRequest writes req as one framed message. It is deterministic: equal
// requests encode to identical bytes.
// EncodeRequest emits one request frame with a fresh arena. Connections
// making repeated requests should hold a FrameEncoder and call its method
// instead, reusing one arena across the connection's lifetime.
func EncodeRequest(w io.Writer, req *ShardRequest) error {
	return (&FrameEncoder{}).EncodeRequest(w, req)
}

// EncodeRequestBytes encodes req as one framed message and returns the
// bytes, allocating the frame once at its measured size. It is the
// single-owner counterpart to EncodeRequest for paths that retain the
// encoded query (the replicated envelope carries it): one exact allocation
// replaces the buffer growth chain plus the discarded one-shot encoder
// arena. RequestFrameBytes is test-verified byte-exact, so the allocation
// never regrows; the bound check below stays as insurance.
func EncodeRequestBytes(req *ShardRequest) ([]byte, error) {
	return AppendRequestBytes(nil, req)
}

// AppendRequestBytes encodes req into dst[:0], growing dst only when its
// capacity is smaller than RequestFrameBytes(req). Callers that reuse dst
// across sequential requests avoid per-request slice allocation.
func AppendRequestBytes(dst []byte, req *ShardRequest) ([]byte, error) {
	size, err := RequestFrameBytes(req)
	if err != nil {
		return nil, err
	}
	var buf []byte
	if cap(dst) >= size {
		buf = dst[:5]
		clear(buf)
	} else {
		buf = make([]byte, 5, size)
	}
	e := encbuf{b: buf}
	if err := encodeRequestBody(&e, req); err != nil {
		return nil, err
	}
	if len(e.b) != size {
		// The size grammar drifted from the field grammar; the codec tests
		// pin them equal, so this is unreachable without a codec bug.
		return nil, errFrameTooLarge
	}
	stampFrame(e.b, tagRequest)
	return e.b, nil
}

// stampFrame writes the frame tag and length prefix. writeEncodedFrame
// applies the same stamp before writing; the bytes variant stamps the
// retained slice directly.
func stampFrame(frame []byte, tag byte) {
	frame[0] = tag
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(frame)-1))
}

// EncodeRequest encodes one request frame into the encoder's owned arena,
// writes it, and retains the arena for the next call.
func (f *FrameEncoder) EncodeRequest(w io.Writer, req *ShardRequest) error {
	if err := ValidateRequest(req); err != nil {
		return err
	}

	e := newFrameEncoder(f.arena, len(req.Exchange.Batch.Data))
	defer func() { f.arena = keepFrameArena(e.b) }()
	if err := encodeRequestBody(&e, req); err != nil {
		return err
	}
	return writeEncodedFrame(w, tagRequest, e.b)
}

// encodeRequestBody writes the request body (after the 5-byte header the
// caller reserved). Splitting body from framing lets the streaming encoder
// and the single-alloc bytes variant share one grammar: any drift between
// them breaks wire determinism, which the codec tests pin byte-exact.
func encodeRequestBody(e *encbuf, req *ShardRequest) error {
	e.u8(wireVersion)
	e.str(req.SQL)
	e.str(string(req.Distribution))
	e.str(string(req.Shard))
	e.u64(uint64(req.AllocationGeneration))
	e.u64(uint64(req.RoutingVersion))
	e.u64(uint64(req.OwnershipEpoch))
	e.u8(uint8(req.ReadPolicy))
	e.u8(uint8(req.ExecutionMode))
	e.u64(uint64(req.Deadline))
	e.u64(req.MaxResultBytes)
	e.u64(req.MaxRows)
	e.u32(uint32(len(req.Params)))
	for i := range req.Params {
		p := req.Params[i]
		e.u8(uint8(p.Kind))
		switch p.Kind {
		case ParamBool:
			if p.Bool {
				e.u8(1)
			} else {
				e.u8(0)
			}
		case ParamNumber, ParamString, ParamDocument:
			e.bytes(p.Bytes)
		case ParamNull:
			// no payload
		}
	}
	if err := e.position(req.HasMinPosition, req.MinPosition); err != nil {
		return err
	}
	if len(req.AccessScopes) != 0 {
		e.u8(accessScopeMarker)
		e.u8(req.BucketBits)
		e.u32(uint32(len(req.AccessScopes)))
		for i := range req.AccessScopes {
			e.u32(req.AccessScopes[i].Start)
			e.u32(req.AccessScopes[i].End)
		}
	}
	if !req.ReadFenceID.IsZero() {
		e.u8(readFenceMarker)
		e.fixed16(req.ReadFenceID)
	}
	if req.GlobalIndexLookup.present() {
		lookup := req.GlobalIndexLookup
		e.u8(globalIndexLookupMarker)
		e.bytes(lookup.Relation)
		e.u64(lookup.IndexID)
		e.u64(lookup.Incarnation)
		e.u32(uint32(len(lookup.KeyTuples)))
		for i := range lookup.KeyTuples {
			e.bytes(lookup.KeyTuples[i])
		}
		e.u8(lookup.LocatorCount)
		if lookup.Unique {
			e.u8(1)
		} else {
			e.u8(0)
		}
	}
	if req.PrimaryKeyRead.present() {
		if req.PrimaryKeyRead.Relation != 0 || req.PrimaryKeyRead.MaxDocumentBytes != 0 {
			e.u8(primaryKeyReadExtendedMarker)
			e.u8(uint8(req.PrimaryKeyRead.Relation))
			e.u32(req.PrimaryKeyRead.MaxDocumentBytes)
		} else {
			e.u8(primaryKeyReadMarker)
		}
		e.u32(uint32(len(req.PrimaryKeyRead.PrimaryPaths)))
		for i := range req.PrimaryKeyRead.PrimaryPaths {
			e.bytes(req.PrimaryKeyRead.PrimaryPaths[i])
		}
		e.u32(uint32(len(req.PrimaryKeyRead.Keys)))
		for i := range req.PrimaryKeyRead.Keys {
			e.bytes(req.PrimaryKeyRead.Keys[i])
		}
	}
	if req.MutationCapture {
		e.u8(mutationCaptureMarker)
	}
	if req.DocumentScan.present() {
		e.u8(documentScanMarker)
		e.bytes(req.DocumentScan.Relation)
		e.bytes(req.DocumentScan.After)
	}
	if req.PartialAggregate {
		e.u8(partialAggregateMarker)
	}
	if req.RowBatch.present() {
		e.u8(rowBatchMarker)
		e.u32(req.RowBatch.BatchRows)
		e.u32(req.RowBatch.BatchBytes)
	}
	if req.Repartition.present() {
		e.u8(repartitionMarker)
		encodeRepartitionRequest(e, req.Repartition)
	}
	if req.Exchange.present() {
		e.u8(exchangeMarker)
		encodeExchangeRequest(e, req.Exchange)
	}
	if req.Transaction.Operation != TransactionNone {
		e.u8(transactionMarker)
		encodeTransactionRequest(e, req.Transaction)
	}
	if req.Authority.Valid() {
		e.u8(authorityMarker)
		e.fixed16(req.Authority.Node)
		e.u64(req.Authority.Generation)
	}
	if len(req.ParamTypes) != 0 {
		e.u8(parameterTypesMarker)
		e.u32(uint32(len(req.ParamTypes)))
		for _, parameterType := range req.ParamTypes {
			e.u8(uint8(parameterType))
		}
	}
	if req.MutationImageCapture {
		e.u8(mutationImageMarker)
	}
	if req.FTSStats.present() {
		e.u8(ftsStatsMarker)
		e.str(req.FTSStats.Table)
		e.str(req.FTSStats.Path)
		e.str(req.FTSStats.Query)
		e.u32(req.FTSStats.ShardID)
	}
	if req.FTSGlobalScore.present() {
		e.u8(ftsGlobalScoreMarker)
		var flags uint8
		if req.FTSGlobalScore.StripTextCol {
			flags |= 1 << 0
		}
		if req.FTSGlobalScore.OrderByScore {
			flags |= 1 << 1
		}
		if req.FTSGlobalScore.ScoreAsc {
			flags |= 1 << 2
		}
		e.u8(flags)
		e.u32(uint32(req.FTSGlobalScore.TextCol))
		e.u32(req.FTSGlobalScore.TopK)
		e.u32(uint32(len(req.FTSGlobalScore.ScoreCols)))
		for _, c := range req.FTSGlobalScore.ScoreCols {
			e.u32(uint32(c))
		}
		e.str(req.FTSGlobalScore.Query)
		e.bytes(req.FTSGlobalScore.GlobalStats)
	}
	if !req.ReadCut.IsEmpty() {
		e.u8(readCutMarker)
		e.hlcTimestamp(req.ReadCut)
	}
	if req.ReadAppliedFloor != 0 {
		e.u8(readAppliedFloorMarker)
		e.u64(req.ReadAppliedFloor)
	}
	if req.ReadAsOf {
		e.u8(readAsOfMarker)
	}
	if req.ReadIntents != ReadIntentsRefuse {
		e.u8(readIntentsMarker)
		e.u8(uint8(req.ReadIntents))
	}
	if g := req.GraphRead; g.Present() {
		e.u8(graphReadMarker)
		e.u32(uint32(g.Relation))
		e.u32(uint32(g.Source)<<16 | uint32(g.Target))
		e.u64(g.SchemaHash)
		e.bytes(g.IDs)
		e.bytes(g.Start)
		if g.Weight != 0 || g.Filter != 0 {
			e.u8(graphProjectionMarker)
			e.u32(uint32(g.Weight)<<16 | uint32(g.Filter))
			e.bytes(g.Value)
		}
		if g.Blocks || g.Edge != 0 || len(g.Predicate) > 0 {
			e.u8(graphEdgeMarker)
			field := uint32(g.Edge)
			if g.Blocks {
				field |= 1 << 16
			}
			e.u32(field)
			e.bytes(g.Predicate)
		}
	}
	if req.Extensions != "" {
		e.u8(extensionsMarker)
		e.str(req.Extensions)
	}
	if req.Cursor.present() {
		e.u8(sqlCursorMarker)
		e.u8(uint8(req.Cursor.Op))
		e.u32(req.Cursor.PageBytes)
		e.u64(req.Cursor.ID)
		e.u64(uint64(req.Cursor.WorkMemBytes))
		e.u64(uint64(req.Cursor.TempFileLimitBytes))
	}
	if req.SQLClock != (query.Clock{}) {
		e.u8(sqlClockMarker)
		e.u64(uint64(req.SQLClock.Transaction))
		e.u64(uint64(req.SQLClock.Statement))
	}
	if req.CommittedRead {
		e.u8(committedReadMarker)
		e.fixed16(req.CommittedReadTransaction)
		e.u32(uint32(req.CommittedReadRelation))
	}
	return e.err
}

// DecodeRequest reads one framed request. A malformed or oversized frame yields
// a typed error, never a panic or an out-of-memory allocation.
func DecodeRequest(r io.Reader) (*ShardRequest, error) {
	req := &ShardRequest{}
	if err := decodeBorrowedRequest(r, req); err != nil {
		return nil, err
	}
	return req, nil
}

// decodeBorrowedRequest fills a zeroed shell from one framed request. The
// shell must be zero on entry: absent optional lanes leave their fields
// untouched, so a reused shell would otherwise serve stale values.
// DecodeRequest allocates a fresh shell per call; the connection loop
// borrows zeroed shells from the request pool instead.
func decodeBorrowedRequest(r io.Reader, req *ShardRequest) error {
	body, err := readFrame(r, tagRequest)
	if err != nil {
		return err
	}
	return decodeRequestBody(body, req)
}

func decodeRequestBody(body []byte, req *ShardRequest) error {
	d := deccur{b: body}
	if d.u8() != wireVersion {
		return errBadVersion
	}
	return decodeRequestFields(&d, req)
}

// decodeRequestFields fills a request shell from one decoded frame.
func decodeRequestFields(d *deccur, req *ShardRequest) error {
	var err error
	req.SQL = byteview.String(d.slice())
	req.Distribution = distribution.DistributionName(byteview.String(d.slice()))
	req.Shard = distribution.ShardID(byteview.String(d.slice()))
	req.AllocationGeneration = distribution.ShardAllocationGeneration(d.u64())
	req.RoutingVersion = distribution.RoutingVersion(d.u64())
	req.OwnershipEpoch = distribution.OwnershipEpoch(d.u64())
	policy := ReadPolicy(d.u8())
	req.ReadPolicy = policy
	mode := ExecutionMode(d.u8())
	req.ExecutionMode = mode
	deadline := d.u64()
	if deadline > math.MaxInt64 {
		return errNegativeDuration
	}
	req.Deadline = time.Duration(deadline)
	req.MaxResultBytes = d.u64()
	req.MaxRows = d.u64()

	// Each parameter occupies at least a one-byte kind.
	n := d.count(1, maxParams)
	if n > 0 {
		if cap(req.Params) >= n {
			req.Params = req.Params[:n]
		} else {
			req.Params = make([]Param, n)
		}
		for i := 0; i < n; i++ {
			kind := ParamKind(d.u8())
			if d.bad() {
				break
			}
			if !kind.valid() {
				return errBadEnum
			}
			p := Param{Kind: kind}
			switch kind {
			case ParamBool:
				marker := d.u8()
				if marker > 1 {
					return errBadEnum
				}
				p.Bool = marker == 1
			case ParamNumber, ParamString, ParamDocument:
				p.Bytes = d.slice()
			case ParamNull:
			}
			if !d.bad() && !p.Valid() {
				return errBadParam
			}
			req.Params[i] = p
		}
	} else {
		req.Params = nil
	}
	req.HasMinPosition, req.MinPosition, err = d.position()
	if err != nil {
		return err
	}
	if len(d.b) != 0 && d.b[0] == accessScopeMarker {
		d.u8()
		req.BucketBits = d.u8()
		count := d.count(8, distributedtxn.MaxIntentScopes)
		if count != 0 {
			if cap(req.AccessScopes) >= count {
				req.AccessScopes = req.AccessScopes[:count]
			} else {
				req.AccessScopes = make([]distributedtxn.IntentScope, count)
			}
			for i := range req.AccessScopes {
				req.AccessScopes[i] = distributedtxn.IntentScope{Start: d.u32(), End: d.u32()}
			}
		} else {
			req.AccessScopes = nil
		}
		if d.bad() || !distributedtxn.ValidateIntentScopes(req.AccessScopes, req.BucketBits) {
			return errBadTransaction
		}
	} else {
		req.AccessScopes = nil
	}
	if len(d.b) != 0 && d.b[0] == readFenceMarker {
		d.u8()
		req.ReadFenceID = distributedtxn.ID(d.fixed16())
		if d.bad() || req.ReadFenceID.IsZero() {
			return errBadTransaction
		}
	}
	if len(d.b) != 0 && d.b[0] == globalIndexLookupMarker {
		d.u8()
		req.GlobalIndexLookup.Relation = d.slice()
		req.GlobalIndexLookup.IndexID = d.u64()
		req.GlobalIndexLookup.Incarnation = d.u64()
		count := d.count(4, maxParams)
		if count != 0 {
			if cap(req.GlobalIndexLookup.KeyTuples) >= count {
				req.GlobalIndexLookup.KeyTuples = req.GlobalIndexLookup.KeyTuples[:count]
			} else {
				req.GlobalIndexLookup.KeyTuples = make([][]byte, count)
			}
			for i := range req.GlobalIndexLookup.KeyTuples {
				req.GlobalIndexLookup.KeyTuples[i] = d.slice()
			}
		} else {
			req.GlobalIndexLookup.KeyTuples = nil
		}
		req.GlobalIndexLookup.LocatorCount = d.u8()
		unique := d.u8()
		if unique > 1 {
			return errBadEnum
		}
		req.GlobalIndexLookup.Unique = unique == 1
		if d.bad() || !req.GlobalIndexLookup.canonical() {
			return errBadGlobalIndexLookup
		}
	} else {
		req.GlobalIndexLookup.KeyTuples = nil
	}
	if len(d.b) != 0 && (d.b[0] == primaryKeyReadMarker || d.b[0] == primaryKeyReadExtendedMarker) {
		extended := d.b[0] == primaryKeyReadExtendedMarker
		d.u8()
		if extended {
			req.PrimaryKeyRead.Relation = replication.RelationID(d.u8())
			req.PrimaryKeyRead.MaxDocumentBytes = d.u32()
		}
		pathCount := d.count(4, MaxPrimaryKeyPaths)
		if pathCount != 0 {
			if cap(req.PrimaryKeyRead.PrimaryPaths) >= pathCount {
				req.PrimaryKeyRead.PrimaryPaths = req.PrimaryKeyRead.PrimaryPaths[:pathCount]
			} else {
				req.PrimaryKeyRead.PrimaryPaths = make([][]byte, pathCount)
			}
			for i := range req.PrimaryKeyRead.PrimaryPaths {
				req.PrimaryKeyRead.PrimaryPaths[i] = d.slice()
				if len(req.PrimaryKeyRead.PrimaryPaths[i]) == 0 {
					return errBadPrimaryKeyRead
				}
			}
		} else {
			req.PrimaryKeyRead.PrimaryPaths = nil
		}
		count := d.count(4, maxParams)
		if count != 0 {
			if cap(req.PrimaryKeyRead.Keys) >= count {
				req.PrimaryKeyRead.Keys = req.PrimaryKeyRead.Keys[:count]
			} else {
				req.PrimaryKeyRead.Keys = make([][]byte, count)
			}
			for i := range req.PrimaryKeyRead.Keys {
				req.PrimaryKeyRead.Keys[i] = d.slice()
				if len(req.PrimaryKeyRead.Keys[i]) == 0 {
					return errBadPrimaryKeyRead
				}
			}
		} else {
			req.PrimaryKeyRead.Keys = nil
		}
		if d.bad() || !req.PrimaryKeyRead.canonical() {
			return errBadPrimaryKeyRead
		}
	} else {
		req.PrimaryKeyRead.PrimaryPaths = nil
		req.PrimaryKeyRead.Keys = nil
	}
	if len(d.b) != 0 && d.b[0] == mutationCaptureMarker {
		d.u8()
		req.MutationCapture = true
	}
	if len(d.b) != 0 && d.b[0] == documentScanMarker {
		d.u8()
		req.DocumentScan.Relation = d.slice()
		req.DocumentScan.After = d.slice()
		if d.bad() || !req.DocumentScan.canonical() {
			return errBadDocumentScan
		}
	}
	if len(d.b) != 0 && d.b[0] == partialAggregateMarker {
		d.u8()
		req.PartialAggregate = true
	}
	if len(d.b) != 0 && d.b[0] == rowBatchMarker {
		d.u8()
		req.RowBatch.BatchRows = d.u32()
		req.RowBatch.BatchBytes = d.u32()
		if d.bad() || !req.RowBatch.canonical() {
			return errBadRowBatch
		}
	}
	if len(d.b) != 0 && d.b[0] == repartitionMarker {
		d.u8()
		req.Repartition, err = decodeRepartitionRequest(d)
		if err != nil {
			return err
		}
	}
	if len(d.b) != 0 && d.b[0] == exchangeMarker {
		d.u8()
		req.Exchange, err = decodeExchangeRequest(d)
		if err != nil {
			return err
		}
	}
	if len(d.b) != 0 && d.b[0] == transactionMarker {
		d.u8()
		req.Transaction, err = decodeTransactionRequest(d)
		if err != nil {
			return err
		}
	}
	if len(d.b) != 0 && d.b[0] == authorityMarker {
		d.u8()
		req.Authority.Node = d.fixed16()
		req.Authority.Generation = d.u64()
		if d.bad() || !req.Authority.Valid() {
			return errBadPresence
		}
	}
	if len(d.b) != 0 && d.b[0] == parameterTypesMarker {
		d.u8()
		count := d.count(1, maxParams)
		if count == 0 || count != len(req.Params) {
			return errBadParameterTypes
		}
		if cap(req.ParamTypes) >= count {
			req.ParamTypes = req.ParamTypes[:count]
		} else {
			req.ParamTypes = make([]sqldriver.ParamType, count)
		}
		for index := range req.ParamTypes {
			req.ParamTypes[index] = sqldriver.ParamType(d.u8())
		}
		if d.bad() || req.SQL == "" ||
			!validSQLParameterTypes(req.Params, req.ParamTypes) {
			return errBadParameterTypes
		}
	} else {
		req.ParamTypes = nil
	}
	if len(d.b) != 0 && d.b[0] == mutationImageMarker {
		d.u8()
		req.MutationImageCapture = true
	}
	if len(d.b) != 0 && d.b[0] == ftsStatsMarker {
		d.u8()
		req.FTSStats.Table = d.str()
		req.FTSStats.Path = d.str()
		req.FTSStats.Query = d.str()
		req.FTSStats.ShardID = d.u32()
		if d.bad() || !req.FTSStats.present() || !req.FTSStats.canonical() {
			return errBadFTSStats
		}
	}
	if len(d.b) != 0 && d.b[0] == ftsGlobalScoreMarker {
		d.u8()
		flags := d.u8()
		if flags&^0x07 != 0 {
			return errBadFTSGlobalScore
		}
		req.FTSGlobalScore.StripTextCol = flags&(1<<0) != 0
		req.FTSGlobalScore.OrderByScore = flags&(1<<1) != 0
		req.FTSGlobalScore.ScoreAsc = flags&(1<<2) != 0
		req.FTSGlobalScore.TextCol = int32(d.u32())
		req.FTSGlobalScore.TopK = d.u32()
		count := d.count(4, maxColumns)
		if count > 0 {
			req.FTSGlobalScore.ScoreCols = make([]int32, count)
			for i := range req.FTSGlobalScore.ScoreCols {
				req.FTSGlobalScore.ScoreCols[i] = int32(d.u32())
			}
		}
		req.FTSGlobalScore.Query = d.str()
		req.FTSGlobalScore.GlobalStats = d.slice()
		if d.bad() || !req.FTSGlobalScore.present() || !req.FTSGlobalScore.canonical() {
			return errBadFTSGlobalScore
		}
	}
	if len(d.b) != 0 && d.b[0] == readCutMarker {
		d.u8()
		ts := d.hlcTimestamp()
		if d.bad() {
			return d.why
		}
		if ts.IsEmpty() {
			return errBadReadCut
		}
		req.ReadCut = ts
	}
	if len(d.b) != 0 && d.b[0] == readAppliedFloorMarker {
		d.u8()
		floor := d.u64()
		if d.bad() {
			return d.why
		}
		// The zero floor is the absent form; an encoded zero is non-canonical.
		if floor == 0 {
			return errBadReadAppliedFloor
		}
		req.ReadAppliedFloor = floor
	}
	if len(d.b) != 0 && d.b[0] == readAsOfMarker {
		d.u8()
		if req.ReadCut.IsEmpty() {
			return errBadReadCut
		}
		req.ReadAsOf = true
	}
	if len(d.b) != 0 && d.b[0] == readIntentsMarker {
		d.u8()
		policy := ReadIntentPolicy(d.u8())
		if d.bad() {
			return d.why
		}
		if policy == ReadIntentsRefuse || policy > ReadIntentsDefer {
			return errBadReadIntents
		}
		req.ReadIntents = policy
	}
	if len(d.b) != 0 && d.b[0] == graphReadMarker {
		d.u8()
		id := d.u32()
		g := &req.GraphRead
		g.Relation = uint16(id)
		fields := d.u32()
		g.Source, g.Target = uint16(fields>>16), uint16(fields)
		g.SchemaHash = d.u64()
		g.IDs = d.slice()
		g.Start = d.slice()
		if len(d.b) != 0 && d.b[0] == graphProjectionMarker {
			d.u8()
			cols := d.u32()
			if cols == 0 {
				return errBadGraphRead
			}
			g.Weight, g.Filter = uint16(cols>>16), uint16(cols)
			g.Value = d.slice()
		}
		if len(d.b) != 0 && d.b[0] == graphEdgeMarker {
			d.u8()
			edge := d.u32()
			g.Blocks = edge&(1<<16) != 0
			g.Edge = uint16(edge)
			g.Predicate = d.slice()
			if edge>>17 != 0 || edge == 0 && len(g.Predicate) == 0 {
				return errBadGraphRead
			}
		}
		if d.bad() || uint32(g.Relation) != id || !validGraphRead(req) {
			return errBadGraphRead
		}
	}
	if len(d.b) != 0 && d.b[0] == extensionsMarker {
		d.u8()
		req.Extensions = d.str()
		// The empty image is the absent form; only SQL is evaluated with it.
		if d.bad() || req.Extensions == "" || req.SQL == "" {
			return errBadExtensions
		}
	} else {
		req.Extensions = ""
	}
	if len(d.b) != 0 && d.b[0] == sqlCursorMarker {
		d.u8()
		req.Cursor.Op = SQLCursorOp(d.u8())
		req.Cursor.PageBytes = d.u32()
		req.Cursor.ID = d.u64()
		req.Cursor.WorkMemBytes = int64(d.u64())
		req.Cursor.TempFileLimitBytes = int64(d.u64())
		if d.bad() || !req.Cursor.present() || !validSQLCursorRequest(req) {
			return errBadSQLCursor
		}
	} else {
		req.Cursor = SQLCursorRequest{}
	}
	if len(d.b) != 0 && d.b[0] == sqlClockMarker {
		d.u8()
		req.SQLClock.Transaction = int64(d.u64())
		req.SQLClock.Statement = int64(d.u64())
		if d.bad() || req.SQLClock == (query.Clock{}) || !validSQLClock(req.SQLClock) {
			return errBadSQLClock
		}
	} else {
		req.SQLClock = query.Clock{}
	}
	req.CommittedRead, req.CommittedReadTransaction, req.CommittedReadRelation = false, distributedtxn.ID{}, 0
	if len(d.b) != 0 && d.b[0] == committedReadMarker {
		d.u8()
		req.CommittedRead = true
		req.CommittedReadTransaction = d.fixed16()
		relation := d.u32()
		req.CommittedReadRelation = replication.RelationID(relation)
		if d.bad() || uint32(req.CommittedReadRelation) != relation || !validCommittedRead(req) {
			return errBadCommittedRead
		}
	}
	if req.MutationCapture && req.MutationImageCapture {
		return errBadMutationCapture
	}
	mutationCapture := req.mutationCapturePresent()
	if req.Transaction.Operation != TransactionNone &&
		(len(req.ParamTypes) != 0 || !req.ReadFenceID.IsZero() || req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() || mutationCapture || req.DocumentScan.present()) {
		if req.GlobalIndexLookup.present() {
			return errBadGlobalIndexLookup
		}
		return errBadTransaction
	}
	if err := d.end(); err != nil {
		return err
	}
	if !policy.valid() {
		return errBadEnum
	}
	if !mode.valid() {
		return errBadEnum
	}
	if !validReadAppliedFloor(policy, req.ReadAppliedFloor) {
		return errBadReadAppliedFloor
	}
	if err := validateExchangeRequest(req); err != nil {
		return err
	}
	if err := validateRepartitionRequest(req); err != nil {
		return err
	}
	if req.GlobalIndexLookup.present() &&
		(req.SQL != "" || len(req.Params) != 0 || req.PrimaryKeyRead.present() || mutationCapture || req.DocumentScan.present() || req.ExecutionMode != ExecutionReadOnly) {
		return errBadGlobalIndexLookup
	}
	if req.PrimaryKeyRead.present() && (req.SQL == "" || mutationCapture || req.DocumentScan.present() || req.ExecutionMode != ExecutionReadOnly) {
		return errBadPrimaryKeyRead
	}
	if mutationCapture && (req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || req.DocumentScan.present() ||
		!req.ReadFenceID.IsZero()) {
		return errBadMutationCapture
	}
	if req.DocumentScan.present() && (req.SQL != "" || len(req.Params) != 0 ||
		req.ExecutionMode != ExecutionReadOnly || !req.ReadFenceID.IsZero() ||
		req.MaxRows == 0 || req.MaxResultBytes == 0 || mutationCapture) {
		return errBadDocumentScan
	}
	if req.PartialAggregate && (req.SQL == "" || req.ExecutionMode != ExecutionReadOnly ||
		mutationCapture || req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
		req.Transaction.Operation != TransactionNone) {
		return errBadPartialAggregate
	}
	if !req.RowBatch.canonical() || (req.RowBatch.present() &&
		(req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.Transaction.Operation != TransactionNone || req.MaxRows == 0 ||
			req.MaxResultBytes == 0)) {
		return errBadRowBatch
	}
	if !req.FTSStats.canonical() || (req.FTSStats.present() &&
		(req.SQL != "" || len(req.Params) != 0 || len(req.ParamTypes) != 0 ||
			req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.PrimaryKeyRead.present() || req.PartialAggregate ||
			req.RowBatch.present() || req.Repartition.present() ||
			req.Exchange.present() || req.Transaction.Operation != TransactionNone ||
			req.FTSGlobalScore.present())) {
		return errBadFTSStats
	}
	if !req.FTSGlobalScore.canonical() || (req.FTSGlobalScore.present() &&
		(req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.PartialAggregate || req.RowBatch.present() ||
			req.Repartition.present() || req.Exchange.present() ||
			req.Transaction.Operation != TransactionNone || req.FTSStats.present())) {
		return errBadFTSGlobalScore
	}
	return nil
}

// EncodeResponse writes resp as one framed message. It is deterministic: equal
// responses encode to identical bytes. A fresh arena backs the frame;
// connections writing repeated responses should hold a FrameEncoder and call
// its method instead.
func EncodeResponse(w io.Writer, resp *ShardResponse) error {
	return (&FrameEncoder{}).EncodeResponse(w, resp)
}

// EncodeResponse writes resp as one framed message into the encoder's owned
// arena, retaining it for the next call.
func (f *FrameEncoder) EncodeResponse(w io.Writer, resp *ShardResponse) error {
	if resp == nil {
		return errNilResponse
	}
	e := newFrameEncoder(f.arena, len(resp.Exchange.Batch.Data))
	defer func() { f.arena = keepFrameArena(e.b) }()
	if err := appendShardResponse(&e, resp); err != nil {
		return err
	}
	return writeEncodedFrame(w, tagResponse, e.b)
}

var errNilResponse = errors.New("shardservice: a nil response cannot be encoded")

// appendShardResponse appends the body of resp's frame.
func appendShardResponse(e *encbuf, resp *ShardResponse) error {
	if resp == nil {
		return errNilResponse
	}
	if !resp.Kind.valid() {
		return errBadEnum
	}
	if resp.HasReadPosition && !resp.Kind.carriesReadPosition(resp.RowBatch.Final) {
		return errUnexpectedReadPosition
	}
	if err := validateTransactionReply(resp.Transaction); err != nil {
		return err
	}
	if resp.Kind == ResponseRowBatch && resp.Transaction.Role != TransactionRoleNone {
		return errBadRowBatch
	}
	if !resp.DocumentScan.canonical() ||
		(resp.DocumentScan.Present && resp.Kind != ResponseRecords) {
		return errBadDocumentScan
	}
	if !resp.Exchange.canonical() {
		return errBadExchange
	}
	if resp.Exchange.present() && (resp.Kind != ResponseCompletion || resp.RowsAffected != 0 ||
		resp.HasReadPosition || resp.DocumentScan.Present ||
		resp.Transaction.Role != TransactionRoleNone || len(resp.Columns) != 0 || resp.Rows.Len() != 0) {
		return errBadExchange
	}
	if (resp.Rows.Len() != 0 && resp.Kind != ResponseRows && resp.Kind != ResponseRowBatch) ||
		(len(resp.Records) != 0 && resp.Kind != ResponseRecords) {
		return errRowArity
	}

	e.u8(wireVersion)
	e.u8(uint8(resp.Kind))
	switch resp.Kind {
	case ResponseRows:
		if err := appendResponseColumns(e, resp.Columns); err != nil {
			return err
		}
		if err := appendResultRows(e, &resp.Rows, len(resp.Columns)); err != nil {
			return err
		}
	case ResponseRecords:
		if err := appendResponseColumns(e, resp.Columns); err != nil {
			return err
		}
		if len(resp.Records) > maxRows {
			return errFieldTooLarge
		}
		e.u32(uint32(len(resp.Records)))
		for _, record := range resp.Records {
			if len(record) != len(resp.Columns) {
				return errRowArity
			}
			for _, field := range record {
				if field.Null {
					e.u8(1)
				} else {
					e.u8(0)
					e.bytes(field.Bytes)
				}
			}
		}
	case ResponseRowBatch:
		batch := resp.RowBatch
		if batch.ColumnCount == 0 || batch.ColumnCount > maxColumns ||
			resp.Rows.Len() > int(MaxRowBatchRows) ||
			uint64(resp.Rows.Len())*uint64(batch.ColumnCount) > uint64(MaxRowBatchCells) ||
			(!batch.Final && resp.Rows.Len() == 0) {
			return errBadRowBatch
		}
		if batch.Sequence == 0 {
			if len(resp.Columns) != int(batch.ColumnCount) {
				return errBadRowBatch
			}
		} else if len(resp.Columns) != 0 {
			return errBadRowBatch
		}
		e.u32(batch.Sequence)
		if batch.Final {
			e.u8(1)
		} else {
			e.u8(0)
		}
		e.u32(batch.ColumnCount)
		for i := range resp.Columns {
			e.str(resp.Columns[i].Name)
			e.u32(uint32(resp.Columns[i].TypeOID))
		}
		if err := appendResultRows(e, &resp.Rows, int(batch.ColumnCount)); err != nil {
			return err
		}
	case ResponseCompletion:
		e.u64(uint64(resp.RowsAffected))
	case ResponseError:
		if !resp.ErrorKind.valid() {
			return errBadEnum
		}
		e.u8(uint8(resp.ErrorKind))
		e.str(resp.ErrorMessage)
	}
	if err := e.position(resp.HasReadPosition, resp.ReadPosition); err != nil {
		return err
	}
	if resp.DocumentScan.Present {
		e.u8(documentScanMarker)
		if resp.DocumentScan.Complete {
			e.u8(1)
		} else {
			e.u8(0)
		}
		e.bytes(resp.DocumentScan.Next)
	}
	if resp.Exchange.present() {
		e.u8(exchangeMarker)
		encodeExchangeReply(e, resp.Exchange)
	}
	if resp.Transaction.Role != TransactionRoleNone {
		e.u8(transactionMarker)
		encodeTransactionReply(e, resp.Transaction)
	}
	if obs := resp.ObservedTimestamp(); !obs.IsEmpty() {
		e.u8(observedTimestampMarker)
		e.hlcTimestamp(obs)
	}
	if resp.CursorID != 0 {
		if resp.Kind != ResponseRows {
			return errBadSQLCursor
		}
		e.u8(sqlCursorMarker)
		e.u64(resp.CursorID)
	}
	return e.err
}

func appendResponseColumns(e *encbuf, columns []Column) error {
	if len(columns) > maxColumns {
		return errFieldTooLarge
	}
	e.b = binary.AppendUvarint(e.b, uint64(len(columns)))
	for i := range columns {
		e.b = appendColumn(e.b, columns[i].Name, columns[i].TypeOID)
	}
	return nil
}

// appendColumn appends a result column: its name length, name and type.
func appendColumn(b []byte, name string, oid int32) []byte {
	if len(name) < 0x80 && uint32(oid) < 0x80 {
		return append(append(append(b, byte(len(name))), name...), byte(oid))
	}
	return appendLongColumn(b, name, oid)
}

func appendLongColumn(b []byte, name string, oid int32) []byte {
	b = append(binary.AppendUvarint(b, uint64(len(name))), name...)
	return binary.AppendUvarint(b, uint64(uint32(oid)))
}

// errRowArity reports a row whose cell count does not match the column count.
var errRowArity = errors.New("shardservice: response row cell count does not match column count")

// DecodeResponse reads one framed response. A malformed or oversized frame
// yields a typed error, never a panic or an out-of-memory allocation.
func DecodeResponse(r io.Reader) (*ShardResponse, error) { return DecodeResponseUpTo(r, 0) }

// DecodeResponseUpTo is DecodeResponse for a request that asked for at most
// maxRows rows, any number when zero. NULLs take almost no bytes, so the size
// of a frame does not bound the rows it claims.
func DecodeResponseUpTo(r io.Reader, maxRows uint64) (*ShardResponse, error) {
	body, err := readFrame(r, tagResponse)
	if err != nil {
		return nil, err
	}
	return decodeResponseBodyInto(body, nil, replyLimits(maxRows, maxFrameBody))
}

// resultBounds is what one result may decode to: its rows, and the bytes of
// its values before encoding. Every cell counts at least one byte there, NULLs
// too, so the bytes also bound the cells.
type resultBounds struct{ rows, bytes int }

func replyLimits(rows uint64, bytes int) resultBounds {
	if rows == 0 || rows > maxRows {
		rows = maxRows
	}
	return resultBounds{int(rows), bytes}
}

// ResponseDecodeWorkspace owns the reusable decode state of result frames.
// Callers must not use a workspace concurrently or retain decoded slices across
// subsequent DecodeReplicatedSQLResponseInto calls on the same workspace.
type ResponseDecodeWorkspace struct {
	Response ShardResponse
	Columns  []Column
	Records  [][]Cell
	Cells    []Cell
	rows     colwire.Rows
	decoder  colwire.Decoder
}

// Reset clears pointer references in the workspace while retaining reasonable
// backing capacity for reuse.
func (ws *ResponseDecodeWorkspace) Reset() {
	if ws == nil {
		return
	}
	// A large result leaves no storage behind.
	if ws.rows.Len() > 1024 || ws.rows.Len()*ws.rows.Columns() > 8192 {
		ws.rows, ws.decoder = colwire.Rows{}, colwire.Decoder{}
	} else {
		ws.rows.Reset(0)
		ws.decoder.Release()
	}
	ws.Response = ShardResponse{}
	clear(ws.Columns)
	ws.Columns = ws.Columns[:0]
	clear(ws.Records)
	ws.Records = ws.Records[:0]
	clear(ws.Cells)
	ws.Cells = ws.Cells[:0]
	if cap(ws.Columns) > 256 {
		ws.Columns = nil
	}
	if cap(ws.Records) > 1024 {
		ws.Records = nil
	}
	if cap(ws.Cells) > 8192 {
		ws.Cells = nil
	}
}

func decodeResponseBody(body []byte) (*ShardResponse, error) {
	return decodeResponseBodyInto(body, nil, replyLimits(0, maxFrameBody))
}

func decodeResponseBodyInto(body []byte, ws *ResponseDecodeWorkspace, bounds resultBounds) (*ShardResponse, error) {
	var err error
	d := deccur{b: body}
	if d.u8() != wireVersion {
		return nil, errBadVersion
	}
	kind := ResponseKind(d.u8())
	if d.bad() {
		return nil, d.why
	}
	if !kind.valid() {
		return nil, errBadEnum
	}

	var resp *ShardResponse
	if ws != nil {
		ws.Response = ShardResponse{Kind: kind}
		resp = &ws.Response
	} else {
		resp = &ShardResponse{Kind: kind}
	}
	switch kind {
	case ResponseRows:
		resp.Columns = d.responseColumns(ws)
		if err := d.resultRows(resp, len(resp.Columns), bounds, ws); err != nil {
			return nil, err
		}
	case ResponseRecords:
		resp.Columns = d.responseColumns(ws)
		if err := d.records(resp, ws); err != nil {
			return nil, err
		}
	case ResponseRowBatch:
		resp.RowBatch.Sequence = d.u32()
		final := d.u8()
		if final > 1 {
			return nil, errBadEnum
		}
		resp.RowBatch.Final = final == 1
		nc32 := d.u32()
		if nc32 == 0 || nc32 > maxColumns {
			return nil, errBadRowBatch
		}
		nc := int(nc32)
		resp.RowBatch.ColumnCount = nc32
		if resp.RowBatch.Sequence == 0 {
			resp.Columns = make([]Column, nc)
			for i := range resp.Columns {
				resp.Columns[i].Name = byteview.String(d.slice())
				resp.Columns[i].TypeOID = int32(d.u32())
			}
		}
		if d.bad() {
			return nil, d.why
		}
		if err := d.resultRows(resp, nc, resultBounds{min(int(MaxRowBatchRows), int(MaxRowBatchCells)/nc), bounds.bytes}, ws); err != nil {
			return nil, err
		}
		if !resp.RowBatch.Final && resp.Rows.Len() == 0 {
			return nil, errBadRowBatch
		}
	case ResponseCompletion:
		resp.RowsAffected = int64(d.u64())
	case ResponseError:
		ek := ErrorKind(d.u8())
		if d.bad() {
			return nil, d.why
		}
		if !ek.valid() {
			return nil, errBadEnum
		}
		resp.ErrorKind = ek
		resp.ErrorMessage = d.str()
	}
	resp.HasReadPosition, resp.ReadPosition, err = d.position()
	if err != nil {
		return nil, err
	}
	if resp.HasReadPosition && !kind.carriesReadPosition(resp.RowBatch.Final) {
		return nil, errUnexpectedReadPosition
	}
	if len(d.b) != 0 && d.b[0] == documentScanMarker {
		d.u8()
		complete := d.u8()
		if complete > 1 {
			return nil, errBadEnum
		}
		resp.DocumentScan = DocumentScanReply{
			Present: true, Complete: complete == 1, Next: d.bytesCopy(),
		}
		if d.bad() || !resp.DocumentScan.canonical() || kind != ResponseRecords {
			return nil, errBadDocumentScan
		}
	}
	if len(d.b) != 0 && d.b[0] == exchangeMarker {
		d.u8()
		resp.Exchange, err = decodeExchangeReply(&d)
		if err != nil {
			return nil, err
		}
		if kind != ResponseCompletion || resp.RowsAffected != 0 || resp.HasReadPosition ||
			resp.DocumentScan.Present {
			return nil, errBadExchange
		}
	}
	if len(d.b) != 0 && d.b[0] == transactionMarker {
		d.u8()
		resp.Transaction, err = decodeTransactionReply(&d)
		if err != nil {
			return nil, err
		}
	}
	if len(d.b) != 0 && d.b[0] == observedTimestampMarker {
		d.u8()
		ts := d.hlcTimestamp()
		if d.bad() {
			return nil, d.why
		}
		if ts.IsEmpty() {
			return nil, errBadObservedTimestamp
		}
		resp.SetObservedTimestamp(ts)
	}
	if len(d.b) != 0 && d.b[0] == sqlCursorMarker {
		d.u8()
		resp.CursorID = d.u64()
		if d.bad() || resp.CursorID == 0 || kind != ResponseRows {
			return nil, errBadSQLCursor
		}
	}
	if resp.Exchange.present() && resp.Transaction.Role != TransactionRoleNone {
		return nil, errBadExchange
	}
	if err := d.end(); err != nil {
		return nil, err
	}
	return resp, nil
}
