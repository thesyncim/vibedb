package shardservice

import (
	"errors"
	"io"
	"math"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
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

var errBadGraphRead = errors.New("shardservice: invalid replicated graph read")

var errBadExtensions = errors.New("shardservice: invalid extension image")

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
	if err := d.end(); err != nil {
		return err
	}
	if !policy.valid() || !mode.valid() {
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
	return validateRequestCrossFields(req)
}

// EncodeResponse writes resp as one framed message. It is deterministic: equal
// responses encode to identical bytes. A fresh arena backs the frame;
// connections writing repeated responses should hold a FrameEncoder and call
// its method instead.
