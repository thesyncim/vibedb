package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"slices"
)

var (
	// ErrPipelineProtocol reports a malformed, oversized, or unsupported
	// frontend frame inside a pipelined extended-protocol batch.
	ErrPipelineProtocol = errors.New("pgwire: malformed pipelined extended-protocol frame")
	// ErrPipelineOutputLimit reports that encoded backend responses would
	// exceed PipelineBatchLimits.MaxOutputBytes.
	ErrPipelineOutputLimit = errors.New("pgwire: pipelined batch output exceeds limit")
	// ErrPipelineTooManyMessages reports that a batch exceeded MaxMessages.
	ErrPipelineTooManyMessages = errors.New("pgwire: pipelined batch exceeds message limit")

	// emptyPipelineParam distinguishes a zero-length non-NULL Bind parameter
	// (wire length 0) from SQL NULL (wire length -1 -> nil slice) with 0 allocs.
	emptyPipelineParam [0]byte

	// Pre-encoded fixed backend messages.
	pipelineBindComplete  = [5]byte{msgBindComplete, 0, 0, 0, 4}
	pipelineCloseComplete = [5]byte{msgCloseComplete, 0, 0, 0, 4}
)

const (
	defaultPipelineMaxMessages = 4096
	defaultPipelineMaxParams   = 65535
)

// PipelineBatchLimits bounds decoding and encoding work for one pipelined
// batch. Zero fields select protocol defaults.
type PipelineBatchLimits struct {
	MaxMessageBytes int
	MaxMessages     int
	MaxParams       int
	MaxNameBytes    int
	MaxOutputBytes  int
}

func (l PipelineBatchLimits) normalized() PipelineBatchLimits {
	if l.MaxMessageBytes <= 0 {
		l.MaxMessageBytes = maxMessageBody
	}
	if l.MaxMessages <= 0 {
		l.MaxMessages = defaultPipelineMaxMessages
	}
	if l.MaxParams <= 0 {
		l.MaxParams = defaultPipelineMaxParams
	}
	if l.MaxNameBytes <= 0 {
		l.MaxNameBytes = maxIdentifier
	}
	return l
}

// PipelineError describes a PostgreSQL ErrorResponse emitted inside a
// pipelined batch. Empty Severity defaults to "ERROR"; empty Code defaults to
// "XX000".
type PipelineError struct {
	Severity string
	Code     string
	Message  string
	Detail   string
}

// PipelineBind holds borrowed zero-copy views into the caller's input buffer
// for one decoded Bind message. Nil elements of Params denote SQL NULL (-1);
// zero-length non-nil elements denote empty values (0). Views remain valid only
// for the duration of the Bind call.
type PipelineBind struct {
	Portal        []byte
	Statement     []byte
	ParamFormats  []int16
	Params        [][]byte
	ResultFormats []int16
}

// PipelineBatchExecutor runs one decoded pipelined batch under a single
// Begin/End snapshot or lock acquisition. Implementations must not retain
// slices passed to Bind, Execute, Describe, or Close after the call returns.
type PipelineBatchExecutor interface {
	// Begin acquires one snapshot/lock for the entire batch and returns the
	// initial transaction status byte ('I', 'T', or 'E').
	Begin() (status byte, err error)
	// End releases the snapshot/lock acquired by Begin. Always called if Begin
	// returned err == nil.
	End()
	// Bind binds a statement and parameters to a portal.
	Bind(bind *PipelineBind) *PipelineError
	// Execute executes portal up to maxRows (0 = all rows), appending zero or
	// more DataRow messages directly into dst (e.g. via AppendPipelineTextDataRow
	// or BlitBinaryDataRowsInto), and returning the updated dst and command tag
	// (e.g. "SELECT 1", "INSERT 0 1").
	Execute(portal []byte, maxRows int32, dst []byte) (out []byte, tag string, perr *PipelineError)
	// Describe appends ParameterDescription/RowDescription/NoData for target
	// ('S' or 'P') and name directly into dst.
	Describe(target byte, name []byte, dst []byte) (out []byte, perr *PipelineError)
	// Close closes target ('S' or 'P') and name.
	Close(target byte, name []byte) *PipelineError
	// Sync marks a PostgreSQL Sync boundary (clearing any error-recovery skip
	// state) and returns the ReadyForQuery transaction status byte.
	Sync(hadError bool) (status byte)
}

// PipelineWriteBatchExecutor is an optional extension of PipelineBatchExecutor
// for committing N >= 2 consecutive Bind+Execute write operations before a Sync
// boundary via a single coalesced transaction and single DataSync (fsync or
// F_FULLFSYNC), preserving exact per-statement error and CommandComplete order.
type PipelineWriteBatchExecutor interface {
	// BeginWriteBatch opens one coalesced write transaction covering up to n
	// consecutive Bind+Execute pairs preceding the next Sync message.
	BeginWriteBatch(n int) error
	// CommitWriteBatch durably commits all writes executed in the current batch
	// with one DataSync. On non-nil error, AbortWriteBatch is called and an
	// ErrorResponse is emitted before ReadyForQuery.
	CommitWriteBatch() error
	// AbortWriteBatch rolls back uncommitted writes from the current batch.
	AbortWriteBatch()
}

// PipelineBatchResult summarizes one ExecutePipelinedBatchInto invocation.
type PipelineBatchResult struct {
	// Consumed is the exact prefix of in decoded and handled. Any remaining
	// bytes in[Consumed:] are an incomplete trailing frame awaiting more input.
	Consumed int
	// NeedMore is true when a trailing partial frame remains in in[Consumed:].
	NeedMore bool
	// OpsExecuted counts non-skipped Bind/Execute/Describe/Close/Flush ops run.
	OpsExecuted int
	// Errors counts ErrorResponse messages emitted in this batch.
	Errors int
	// Syncs counts Sync messages handled in this batch.
	Syncs int
	// WriteBatchesCommitted counts coalesced N>=2 Bind+Execute write batches
	// committed via PipelineWriteBatchExecutor.CommitWriteBatch.
	WriteBatchesCommitted int
	// WriteBatchesAborted counts coalesced write batches rolled back via
	// PipelineWriteBatchExecutor.AbortWriteBatch due to an error or early exit.
	WriteBatchesAborted int
	// TxStatus is the latest transaction status byte ('I', 'T', or 'E').
	TxStatus byte
	// InErrorRecovery is true when an ErrorResponse was emitted and no
	// subsequent Sync has arrived yet in this input chunk.
	InErrorRecovery bool
}

// pipelineSpan references a contiguous byte slice in the caller's input buffer
// with zero Go pointers so the op slab stays completely invisible to GC.
type pipelineSpan struct {
	off uint32
	len uint32
	// isNull is set only on parameter spans decoded from wire length -1.
	isNull uint32
	_      uint32
}

type pipelineOp struct {
	tag       byte
	target    byte
	_         uint16
	maxRows   int32
	nameOff   uint32
	nameLen   uint32
	portalOff uint32
	portalLen uint32
	pfStart   uint32
	pfLen     uint32
	rfStart   uint32
	rfLen     uint32
	pStart    uint32
	pLen      uint32
}

// PipelineBatchScratch owns reusable flat arenas for zero-allocation pipelined
// batch decoding and execution. Not safe for concurrent use.
type PipelineBatchScratch struct {
	ops           []pipelineOp
	paramFormats  []int16
	resultFormats []int16
	paramSpans    []pipelineSpan
	paramViews    [][]byte
	bindView      PipelineBind
	skipUntilSync bool
}

// Reset clears error-recovery state and retains arena capacities for reuse.
func (s *PipelineBatchScratch) Reset() {
	if s == nil {
		return
	}
	s.ops = s.ops[:0]
	s.paramFormats = s.paramFormats[:0]
	s.resultFormats = s.resultFormats[:0]
	s.paramSpans = s.paramSpans[:0]
	clear(s.paramViews)
	s.paramViews = s.paramViews[:0]
	s.bindView = PipelineBind{}
	s.skipUntilSync = false
}

// SetErrorRecovery sets whether leading messages should be skipped until the
// next Sync boundary (useful when resuming across TCP read chunks).
func (s *PipelineBatchScratch) SetErrorRecovery(inRecovery bool) {
	if s != nil {
		s.skipUntilSync = inRecovery
	}
}

// InErrorRecovery reports whether scratch is currently skipping messages until
// the next Sync frame.
func (s *PipelineBatchScratch) InErrorRecovery() bool {
	return s != nil && s.skipUntilSync
}

// ExecutePipelinedBatchInto decodes consecutive PostgreSQL extended-protocol
// frames (Bind, Execute, Describe, Close, Flush, Sync) from in in a single
// pass, executes them under a single exec.Begin()/exec.End() snapshot/lock, and
// encodes all backend responses into dst for emission in one TCP write syscall.
//
// Partial trailing frames stop cleanly with NeedMore=true and Consumed pointing
// to the start of the incomplete frame. On a Bind/Execute/Describe/Close
// PipelineError, an ErrorResponse is emitted and subsequent operations are
// skipped until the next Sync message per PostgreSQL extended-protocol rules.
//
// Warm calls allocate 0 B/op and 0 allocs/op when dst and scratch are sized.
func ExecutePipelinedBatchInto(
	dst []byte,
	in []byte,
	exec PipelineBatchExecutor,
	scratch *PipelineBatchScratch,
	limits PipelineBatchLimits,
) ([]byte, PipelineBatchResult, error) {
	var res PipelineBatchResult
	if exec == nil {
		return dst, res, ErrPipelineProtocol
	}
	if scratch == nil {
		scratch = new(PipelineBatchScratch)
	}
	lim := limits.normalized()

	scratch.ops = scratch.ops[:0]
	scratch.paramFormats = scratch.paramFormats[:0]
	scratch.resultFormats = scratch.resultFormats[:0]
	scratch.paramSpans = scratch.paramSpans[:0]

	consumed, needMore, err := parsePipelineBatch(in, scratch, lim)
	res.Consumed = consumed
	res.NeedMore = needMore
	if err != nil {
		res.InErrorRecovery = scratch.skipUntilSync
		return dst, res, err
	}
	if len(scratch.ops) == 0 {
		res.InErrorRecovery = scratch.skipUntilSync
		return dst, res, nil
	}
	if scratch.skipUntilSync {
		hasSync := false
		for i := range scratch.ops {
			if scratch.ops[i].tag == msgSync {
				hasSync = true
				break
			}
		}
		if !hasSync {
			res.InErrorRecovery = true
			return dst, res, nil
		}
	}

	status, err := exec.Begin()
	if err != nil {
		res.InErrorRecovery = scratch.skipUntilSync
		return dst, res, err
	}
	defer exec.End()
	if status == 0 {
		status = statusIdle
	}
	res.TxStatus = status

	out := dst
	startLen := len(out)
	hadError := scratch.skipUntilSync

	wb, hasWB := exec.(PipelineWriteBatchExecutor)
	wbActive := false
	defer func() {
		if wbActive {
			wb.AbortWriteBatch()
			res.WriteBatchesAborted++
		}
	}()

	for i := range scratch.ops {
		op := &scratch.ops[i]
		if op.tag == msgSync {
			hadErr := scratch.skipUntilSync
			if wbActive {
				if hadErr {
					wb.AbortWriteBatch()
					res.WriteBatchesAborted++
				} else if cerr := wb.CommitWriteBatch(); cerr != nil {
					wb.AbortWriteBatch()
					res.WriteBatchesAborted++
					out = appendPipelineError(out, &PipelineError{Code: "58030", Message: cerr.Error()})
					res.Errors++
					hadErr = true
				} else {
					res.WriteBatchesCommitted++
				}
				wbActive = false
			}
			scratch.skipUntilSync = false
			hadError = false
			nextStatus := exec.Sync(hadErr)
			if nextStatus == 0 {
				nextStatus = statusIdle
			}
			res.TxStatus = nextStatus
			res.Syncs++
			out = appendReadyForQuery(out, nextStatus)
			if lim.MaxOutputBytes > 0 && len(out)-startLen > lim.MaxOutputBytes {
				res.InErrorRecovery = scratch.skipUntilSync
				return out[:startLen], res, ErrPipelineOutputLimit
			}
			continue
		}
		if scratch.skipUntilSync {
			continue
		}
		if !wbActive && hasWB && op.tag == msgBind {
			if pairs := countPipelineWritePairs(in, scratch.ops, i); pairs >= 2 {
				if berr := wb.BeginWriteBatch(pairs); berr != nil {
					out = appendPipelineError(out, &PipelineError{Code: "58030", Message: berr.Error()})
					scratch.skipUntilSync = true
					hadError = true
					res.Errors++
					continue
				}
				wbActive = true
			}
		}
		switch op.tag {
		case msgBind:
			b := materializePipelineBind(in, op, scratch)
			if perr := exec.Bind(b); perr != nil {
				if wbActive {
					wb.AbortWriteBatch()
					wbActive = false
					res.WriteBatchesAborted++
				}
				out = appendPipelineError(out, perr)
				scratch.skipUntilSync = true
				hadError = true
				res.Errors++
			} else {
				out = append(out, pipelineBindComplete[:]...)
				res.OpsExecuted++
			}
		case msgExecute:
			portal := spanBytes(in, op.portalOff, op.portalLen)
			var tag string
			var perr *PipelineError
			out, tag, perr = exec.Execute(portal, op.maxRows, out)
			if perr != nil {
				if wbActive {
					wb.AbortWriteBatch()
					wbActive = false
					res.WriteBatchesAborted++
				}
				out = appendPipelineError(out, perr)
				scratch.skipUntilSync = true
				hadError = true
				res.Errors++
			} else {
				out = appendPipelineCommandComplete(out, tag)
				res.OpsExecuted++
			}
		case msgDescribe:
			name := spanBytes(in, op.nameOff, op.nameLen)
			var perr *PipelineError
			out, perr = exec.Describe(op.target, name, out)
			if perr != nil {
				out = appendPipelineError(out, perr)
				scratch.skipUntilSync = true
				hadError = true
				res.Errors++
			} else {
				res.OpsExecuted++
			}
		case msgClose:
			name := spanBytes(in, op.nameOff, op.nameLen)
			if perr := exec.Close(op.target, name); perr != nil {
				out = appendPipelineError(out, perr)
				scratch.skipUntilSync = true
				hadError = true
				res.Errors++
			} else {
				out = append(out, pipelineCloseComplete[:]...)
				res.OpsExecuted++
			}
		case msgFlush:
			// All output is already coalesced in dst for a single write().
			res.OpsExecuted++
		default:
			res.InErrorRecovery = scratch.skipUntilSync
			return out[:startLen], res, ErrPipelineProtocol
		}
		if lim.MaxOutputBytes > 0 && len(out)-startLen > lim.MaxOutputBytes {
			res.InErrorRecovery = scratch.skipUntilSync
			return out[:startLen], res, ErrPipelineOutputLimit
		}
	}
	res.InErrorRecovery = hadError || scratch.skipUntilSync
	return out, res, nil
}

// countPipelineWritePairs counts consecutive (Bind, Execute) pairs starting at
// start (ignoring Flush) that terminate at a Sync boundary and match on portal
// name. Returns 0 if fewer than two pairs precede Sync or any other frame is
// interleaved.
func countPipelineWritePairs(in []byte, ops []pipelineOp, start int) int {
	pairs := 0
	for i := start; i < len(ops); {
		tag := ops[i].tag
		if tag == msgFlush {
			i++
			continue
		}
		if tag == msgSync {
			if pairs >= 2 {
				return pairs
			}
			return 0
		}
		if tag != msgBind || i+1 >= len(ops) || ops[i+1].tag != msgExecute {
			return 0
		}
		b := &ops[i]
		e := &ops[i+1]
		if !bytes.Equal(spanBytes(in, b.portalOff, b.portalLen), spanBytes(in, e.portalOff, e.portalLen)) {
			return 0
		}
		pairs++
		i += 2
	}
	return 0
}

// WritePipelineBatch writes the entire encoded batch response in a single
// Writer.Write call (1 TCP write syscall when the socket accepts the buffer).
func WritePipelineBatch(w io.Writer, encoded []byte) error {
	if len(encoded) == 0 {
		return nil
	}
	n, err := w.Write(encoded)
	if err == nil && n != len(encoded) {
		return io.ErrShortWrite
	}
	return err
}

func parsePipelineBatch(in []byte, sc *PipelineBatchScratch, lim PipelineBatchLimits) (consumed int, needMore bool, err error) {
	pos := 0
	total := len(in)
	for pos < total {
		if total-pos < 5 {
			return pos, true, nil
		}
		tag := in[pos]
		msgLen := binary.BigEndian.Uint32(in[pos+1 : pos+5])
		if msgLen < 4 || uint64(msgLen) > uint64(lim.MaxMessageBytes) {
			return pos, false, ErrPipelineProtocol
		}
		frameLen := 1 + uint64(msgLen)
		if frameLen > uint64(total-pos) {
			return pos, true, nil
		}
		if len(sc.ops) >= lim.MaxMessages {
			return pos, false, ErrPipelineTooManyMessages
		}
		bodyStart := pos + 5
		bodyEnd := bodyStart + int(msgLen-4)
		var op pipelineOp
		op.tag = tag
		switch tag {
		case msgBind:
			if err := parsePipelineBind(in, bodyStart, bodyEnd, &op, sc, lim); err != nil {
				return pos, false, err
			}
		case msgExecute:
			if err := parsePipelineExecute(in, bodyStart, bodyEnd, &op, lim); err != nil {
				return pos, false, err
			}
		case msgDescribe, msgClose:
			if err := parsePipelineTargetName(in, bodyStart, bodyEnd, &op, lim); err != nil {
				return pos, false, err
			}
		case msgSync, msgFlush:
			if bodyStart != bodyEnd {
				return pos, false, ErrPipelineProtocol
			}
		default:
			return pos, false, ErrPipelineProtocol
		}
		sc.ops = append(sc.ops, op)
		pos = bodyEnd
	}
	return pos, false, nil
}

func readPipelineCString(in []byte, pos, end, maxBytes int) (off, length uint32, next int, err error) {
	if pos >= end {
		return 0, 0, 0, ErrPipelineProtocol
	}
	if in[pos] == 0 {
		return uint32(pos), 0, pos + 1, nil
	}
	nul := bytes.IndexByte(in[pos:end], 0)
	if nul < 0 {
		return 0, 0, 0, ErrPipelineProtocol
	}
	if maxBytes > 0 && nul > maxBytes {
		return 0, 0, 0, ErrPipelineProtocol
	}
	return uint32(pos), uint32(nul), pos + nul + 1, nil
}

func parsePipelineFormats(in []byte, pos, end, maxCount int, dst []int16) ([]int16, uint32, uint32, int, error) {
	if end-pos < 2 {
		return dst, 0, 0, 0, ErrPipelineProtocol
	}
	count := int(int16(binary.BigEndian.Uint16(in[pos : pos+2])))
	pos += 2
	if count < 0 || (maxCount > 0 && count > maxCount) || end-pos < count*2 {
		return dst, 0, 0, 0, ErrPipelineProtocol
	}
	start := uint32(len(dst))
	if count > 0 {
		if cap(dst)-len(dst) < count {
			dst = slices.Grow(dst, count)
		}
		for range count {
			code := int16(binary.BigEndian.Uint16(in[pos : pos+2]))
			pos += 2
			if code != formatText && code != formatBinary {
				return dst, 0, 0, 0, ErrPipelineProtocol
			}
			dst = append(dst, code)
		}
	}
	return dst, start, uint32(count), pos, nil
}

func parsePipelineBind(in []byte, pos, end int, op *pipelineOp, sc *PipelineBatchScratch, lim PipelineBatchLimits) error {
	var err error
	op.portalOff, op.portalLen, pos, err = readPipelineCString(in, pos, end, lim.MaxNameBytes)
	if err != nil {
		return err
	}
	op.nameOff, op.nameLen, pos, err = readPipelineCString(in, pos, end, lim.MaxNameBytes)
	if err != nil {
		return err
	}
	sc.paramFormats, op.pfStart, op.pfLen, pos, err = parsePipelineFormats(in, pos, end, lim.MaxParams, sc.paramFormats)
	if err != nil {
		return err
	}
	if end-pos < 2 {
		return ErrPipelineProtocol
	}
	nParams := int(int16(binary.BigEndian.Uint16(in[pos : pos+2])))
	pos += 2
	if nParams < 0 || nParams > lim.MaxParams {
		return ErrPipelineProtocol
	}
	op.pStart = uint32(len(sc.paramSpans))
	op.pLen = uint32(nParams)
	if nParams > 0 && cap(sc.paramSpans)-len(sc.paramSpans) < nParams {
		sc.paramSpans = slices.Grow(sc.paramSpans, nParams)
	}
	for range nParams {
		if end-pos < 4 {
			return ErrPipelineProtocol
		}
		sz := int32(binary.BigEndian.Uint32(in[pos : pos+4]))
		pos += 4
		if sz == -1 {
			sc.paramSpans = append(sc.paramSpans, pipelineSpan{isNull: 1})
			continue
		}
		if sz < 0 || int(sz) > end-pos {
			return ErrPipelineProtocol
		}
		sc.paramSpans = append(sc.paramSpans, pipelineSpan{
			off: uint32(pos),
			len: uint32(sz),
		})
		pos += int(sz)
	}
	sc.resultFormats, op.rfStart, op.rfLen, pos, err = parsePipelineFormats(in, pos, end, maxResultColumns, sc.resultFormats)
	if err != nil {
		return err
	}
	if pos != end {
		return ErrPipelineProtocol
	}
	return nil
}

func parsePipelineExecute(in []byte, pos, end int, op *pipelineOp, lim PipelineBatchLimits) error {
	var err error
	op.portalOff, op.portalLen, pos, err = readPipelineCString(in, pos, end, lim.MaxNameBytes)
	if err != nil {
		return err
	}
	if end-pos != 4 {
		return ErrPipelineProtocol
	}
	maxRows := int32(binary.BigEndian.Uint32(in[pos : pos+4]))
	if maxRows < 0 {
		return ErrPipelineProtocol
	}
	op.maxRows = maxRows
	return nil
}

func parsePipelineTargetName(in []byte, pos, end int, op *pipelineOp, lim PipelineBatchLimits) error {
	if pos >= end {
		return ErrPipelineProtocol
	}
	target := in[pos]
	if target != targetStatement && target != targetPortal {
		return ErrPipelineProtocol
	}
	op.target = target
	var err error
	op.nameOff, op.nameLen, pos, err = readPipelineCString(in, pos+1, end, lim.MaxNameBytes)
	if err != nil {
		return err
	}
	if pos != end {
		return ErrPipelineProtocol
	}
	return nil
}

func spanBytes(in []byte, off, length uint32) []byte {
	if length == 0 {
		return nil
	}
	return in[off : off+length]
}

func materializePipelineBind(in []byte, op *pipelineOp, sc *PipelineBatchScratch) *PipelineBind {
	b := &sc.bindView
	b.Portal = spanBytes(in, op.portalOff, op.portalLen)
	b.Statement = spanBytes(in, op.nameOff, op.nameLen)
	if op.pfLen == 0 {
		b.ParamFormats = nil
	} else {
		b.ParamFormats = sc.paramFormats[op.pfStart : op.pfStart+op.pfLen]
	}
	if op.rfLen == 0 {
		b.ResultFormats = nil
	} else {
		b.ResultFormats = sc.resultFormats[op.rfStart : op.rfStart+op.rfLen]
	}
	n := int(op.pLen)
	if n == 0 {
		b.Params = nil
		return b
	}
	if cap(sc.paramViews) < n {
		sc.paramViews = make([][]byte, n)
	} else {
		sc.paramViews = sc.paramViews[:n]
	}
	spans := sc.paramSpans[op.pStart : op.pStart+op.pLen]
	for i := range n {
		sp := spans[i]
		if sp.isNull != 0 {
			sc.paramViews[i] = nil
		} else if sp.len == 0 {
			sc.paramViews[i] = emptyPipelineParam[:]
		} else {
			sc.paramViews[i] = in[sp.off : sp.off+sp.len]
		}
	}
	b.Params = sc.paramViews
	return b
}

// AppendPipelineTextDataRow appends one PostgreSQL DataRow ('D') message
// directly into dst with zero allocations when dst has sufficient capacity.
// Nil elements encode SQL NULL (-1); empty non-nil slices encode length 0.
func AppendPipelineTextDataRow(dst []byte, values [][]byte) []byte {
	ncols := len(values)
	bodyLen := 4 + 2
	for i := range values {
		bodyLen += 4 + len(values[i])
	}
	start := len(dst)
	need := 1 + bodyLen
	if cap(dst)-start < need {
		dst = slices.Grow(dst, need)
	}
	dst = dst[:start+need]
	dst[start] = msgDataRow
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(bodyLen))
	binary.BigEndian.PutUint16(dst[start+5:start+7], uint16(ncols))
	pos := start + 7
	for _, v := range values {
		if v == nil {
			binary.BigEndian.PutUint32(dst[pos:pos+4], math.MaxUint32) // -1
			pos += 4
			continue
		}
		binary.BigEndian.PutUint32(dst[pos:pos+4], uint32(len(v)))
		pos += 4
		pos += copy(dst[pos:], v)
	}
	return dst
}

// AppendPipelineBinaryDataRows appends nRows PostgreSQL binary DataRow ('D')
// messages directly into dst using BlitBinaryDataRowsInto.
func AppendPipelineBinaryDataRows(dst []byte, cols []BlitColumn, nRows int) ([]byte, error) {
	return BlitBinaryDataRowsInto(dst, cols, nRows)
}

func appendPipelineCommandComplete(dst []byte, tag string) []byte {
	bodyLen := 4 + len(tag) + 1
	start := len(dst)
	need := 1 + bodyLen
	if cap(dst)-start < need {
		dst = slices.Grow(dst, need)
	}
	dst = dst[:start+need]
	dst[start] = msgCommandComplete
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(bodyLen))
	n := copy(dst[start+5:], tag)
	dst[start+5+n] = 0
	return dst
}

func appendReadyForQuery(dst []byte, status byte) []byte {
	return append(dst, msgReadyForQuery, 0, 0, 0, 5, status)
}

func appendPipelineError(dst []byte, perr *PipelineError) []byte {
	sev := perr.Severity
	if sev == "" {
		sev = "ERROR"
	}
	code := perr.Code
	if code == "" {
		code = "XX000"
	}
	msg := perr.Message
	bodyLen := 4 + (1 + len(sev) + 1) + (1 + len(code) + 1) + (1 + len(msg) + 1) + 1
	if perr.Detail != "" {
		bodyLen += 1 + len(perr.Detail) + 1
	}
	start := len(dst)
	dst = slices.Grow(dst, 1+bodyLen)[:start+1+bodyLen]
	dst[start] = msgErrorResponse
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(bodyLen))
	pos := start + 5
	dst[pos] = 'S'
	pos++
	pos += copy(dst[pos:], sev)
	dst[pos] = 0
	pos++
	dst[pos] = 'C'
	pos++
	pos += copy(dst[pos:], code)
	dst[pos] = 0
	pos++
	dst[pos] = 'M'
	pos++
	pos += copy(dst[pos:], msg)
	dst[pos] = 0
	pos++
	if perr.Detail != "" {
		dst[pos] = 'D'
		pos++
		pos += copy(dst[pos:], perr.Detail)
		dst[pos] = 0
		pos++
	}
	dst[pos] = 0
	return dst
}
