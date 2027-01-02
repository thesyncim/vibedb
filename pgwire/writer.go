package pgwire

import (
	"encoding/binary"
	"io"
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

const (
	// defaultWriteBufSize is the initial output buffer capacity per connection.
	defaultWriteBufSize = 4 << 10
	// writeFlushThreshold is the mid-query auto-flush watermark. Raising it to
	// 64 KiB lets typical multi-row responses (e.g. 50-row keyset pages and
	// 960-row time-bucket results) flush in a single Write syscall.
	writeFlushThreshold = 64 << 10
)

// The backend message writer.
//
// Messages are framed directly inside one unified output buffer (`out`) rather
// than built into a scratch slice and copied into a separate bufio.Writer.
// `begin` reserves the 5-byte header at `msgStart`, field helpers append
// straight into `out`, and `end` patches the int32 length prefix in place,
// flushing mid-query only once `len(out) >= flushAt` at a clean message
// boundary. Oversized buffers (> retainedBuffer) are released after flush so
// idle connections do not retain megabytes after a large result.
//
// The first write error is latched and every later call becomes a no-op. A
// backend message stream has no recovery: if a DataRow could not be written
// there is no way to tell the client that, since telling it would require
// writing. Latching means the session discovers the failure at its next flush
// and closes the connection, and no intermediate code has to thread an error
// through a dozen calls that can only ever fail for the same reason.

// A writer serializes backend messages onto one connection.
type writer struct {
	dst         io.Writer
	out         []byte
	msgStart    int
	flushAt     int
	err         error
	beforeWrite func()
	// fatalSent is set once a FATAL ErrorResponse is written: the client knows
	// why the session ends, and a second one would be a protocol error.
	fatalSent bool
	// sent counts every byte written, for the vibedb.max_bytes_per_second
	// rate. Counting unconditionally is cheaper than a branch.
	sent int64
}

func newWriter(dst io.Writer, bufSize int) *writer {
	if bufSize <= 0 {
		bufSize = defaultWriteBufSize
	}
	initCap := min(bufSize, defaultWriteBufSize)
	return &writer{
		dst:     dst,
		out:     make([]byte, 0, initCap),
		flushAt: bufSize,
	}
}

func (w *writer) allocOut() {
	w.out = make([]byte, 0, min(w.flushAt, defaultWriteBufSize))
}

func (w *writer) buffered() int {
	return len(w.out)
}

func (w *writer) available() int {
	if rem := w.flushAt - len(w.out); rem > 0 {
		return rem
	}
	return 0
}

func (w *writer) reset(dst io.Writer) {
	w.dst = dst
	w.out = w.out[:0]
	w.msgStart = 0
}

func (w *writer) writeAll(b []byte) error {
	if w.beforeWrite != nil {
		w.beforeWrite()
	}
	for len(b) > 0 {
		n, err := w.dst.Write(b)
		b = b[n:]
		if err != nil {
			return err
		}
	}
	return nil
}

// writeRaw writes already-framed bytes straight to dst, flushing any buffered
// output first so wire ordering is preserved without copying large frames into
// out.
func (w *writer) writeRaw(b []byte) error {
	if w.err != nil {
		return w.err
	}
	if len(w.out) > 0 {
		if err := w.flush(); err != nil {
			return err
		}
	}
	if len(b) == 0 {
		return nil
	}
	w.sent += int64(len(b))
	w.err = w.writeAll(b)
	return w.err
}

// begin starts a message with the given tag directly inside out, reserving the
// four bytes its length will be patched into.
func (w *writer) begin(tag byte) {
	if w.err != nil {
		return
	}
	if w.out == nil {
		w.allocOut()
	}
	w.msgStart = len(w.out)
	w.out = append(w.out, tag, 0, 0, 0, 0)
}

// end patches the message length in place and flushes mid-query only once the
// unified buffer reaches flushAt at a clean message boundary.
//
// The length covers itself but not the tag, which is the protocol's own
// convention and the single most commonly mis-transcribed detail in it.
func (w *writer) end() {
	if w.err != nil {
		return
	}
	n := len(w.out) - w.msgStart
	binary.BigEndian.PutUint32(w.out[w.msgStart+1:w.msgStart+5], uint32(n-1))
	w.sent += int64(n)
	if len(w.out) >= w.flushAt {
		_ = w.flush()
	}
}

func (w *writer) maybeFlush() {
	if w.err == nil && len(w.out) >= w.flushAt {
		_ = w.flush()
	}
}

func (w *writer) write(b []byte) {
	if w.err != nil || len(b) == 0 {
		return
	}
	if len(w.out) > 0 && len(w.out)+len(b) > w.flushAt {
		if err := w.flush(); err != nil {
			return
		}
	}
	w.sent += int64(len(b))
	if len(w.out) == 0 && len(b) > w.flushAt {
		w.err = w.writeAll(b)
		return
	}
	if w.out == nil {
		w.allocOut()
	}
	w.out = append(w.out, b...)
}

func (w *writer) byte(b byte) {
	if w.err != nil {
		return
	}
	w.out = append(w.out, b)
}

func (w *writer) int16(v int) {
	if w.err != nil {
		return
	}
	w.out = binary.BigEndian.AppendUint16(w.out, uint16(int16(v)))
}

func (w *writer) int32(v int32) {
	if w.err != nil {
		return
	}
	w.out = binary.BigEndian.AppendUint32(w.out, uint32(v))
}

// str appends a NUL-terminated string.
func (w *writer) str(s string) {
	if w.err != nil {
		return
	}
	n := len(w.out)
	w.out = slices.Grow(w.out, len(s)+1)[:n+len(s)+1]
	copy(w.out[n:], s)
	w.out[n+len(s)] = 0
}

func (w *writer) raw(b []byte) {
	if w.err != nil {
		return
	}
	w.out = append(w.out, b...)
}

func (w *writer) rawString(s string) {
	if w.err != nil {
		return
	}
	w.out = append(w.out, s...)
}

// flush pushes buffered messages onto the connection in a single Write loop and
// reports the first error seen since the last flush. Oversized buffers are
// released once flushed so an idle connection does not retain a multi-megabyte
// write buffer after a large DataRow or staged batch.
func (w *writer) flush() error {
	if w.err == nil && len(w.out) > 0 {
		w.err = w.writeAll(w.out)
	}
	if cap(w.out) > retainedBuffer {
		w.out = nil
	} else {
		w.out = w.out[:0]
	}
	w.msgStart = 0
	return w.err
}

// The individual backend messages. Each is a single function so the wire shape
// of every message this server can emit is readable in one place, and so a
// change to one cannot accidentally alter another.

func (w *writer) authenticationOK() {
	w.begin(msgAuthentication)
	w.int32(authOK)
	w.end()
}

func (w *writer) authenticationSASL(mechanisms ...string) {
	w.begin(msgAuthentication)
	w.int32(authSASL)
	for _, m := range mechanisms {
		w.str(m)
	}
	w.byte(0) // the mechanism list is itself NUL-terminated
	w.end()
}

func (w *writer) authenticationSASLContinue(data []byte) {
	w.begin(msgAuthentication)
	w.int32(authSASLContinue)
	w.raw(data)
	w.end()
}

func (w *writer) authenticationSASLFinal(data []byte) {
	w.begin(msgAuthentication)
	w.int32(authSASLFinal)
	w.raw(data)
	w.end()
}

func (w *writer) parameterStatus(name, value string) {
	w.begin(msgParameterStatus)
	w.str(name)
	w.str(value)
	w.end()
}

func (w *writer) backendKeyData(pid, key int32) {
	w.begin(msgBackendKeyData)
	w.int32(pid)
	w.int32(key)
	w.end()
}

var (
	frameParseComplete   = [...]byte{msgParseComplete, 0, 0, 0, 4}
	framePortalSuspended = [...]byte{msgPortalSuspended, 0, 0, 0, 4}
	frameNoData          = [...]byte{msgNoData, 0, 0, 0, 4}
	frameEmptyQuery      = [...]byte{msgEmptyQuery, 0, 0, 0, 4}
	frameCopyDone        = [...]byte{msgCopyDone, 0, 0, 0, 4}
	frameReadyIdle       = [...]byte{msgReadyForQuery, 0, 0, 0, 5, statusIdle}
	frameReadyInTx       = [...]byte{msgReadyForQuery, 0, 0, 0, 5, statusInTx}
	frameReadyFailed     = [...]byte{msgReadyForQuery, 0, 0, 0, 5, statusFailedT}
)

func (w *writer) writeFixed5(frame *[5]byte) {
	if w.err == nil && w.out != nil && len(w.out)+5 <= w.flushAt {
		w.sent += 5
		w.out = append(w.out, frame[0], frame[1], frame[2], frame[3], frame[4])
		return
	}
	w.write(frame[:])
}

func (w *writer) writeFixed6(frame *[6]byte) {
	if w.err == nil && w.out != nil && len(w.out)+6 <= w.flushAt {
		w.sent += 6
		w.out = append(w.out, frame[0], frame[1], frame[2], frame[3], frame[4], frame[5])
		return
	}
	w.write(frame[:])
}

func (w *writer) readyForQuery(status byte) {
	switch status {
	case statusIdle:
		w.writeFixed6(&frameReadyIdle)
	case statusInTx:
		w.writeFixed6(&frameReadyInTx)
	case statusFailedT:
		w.writeFixed6(&frameReadyFailed)
	default:
		w.begin(msgReadyForQuery)
		w.byte(status)
		w.end()
	}
}

func (w *writer) commandComplete(tag string) {
	w.begin(msgCommandComplete)
	w.str(tag)
	w.end()
}

func (w *writer) commandCompleteCount(prefix string, count int64) {
	w.begin(msgCommandComplete)
	if w.err == nil {
		w.out = slices.Grow(w.out, len(prefix)+21)
		w.out = append(w.out, prefix...)
		w.out = strconv.AppendInt(w.out, count, 10)
		w.out = append(w.out, 0)
	}
	w.end()
}

func (w *writer) commandCompleteSelect(rows int) {
	if w.err == nil && w.out != nil && len(w.out)+34 <= w.flushAt {
		if uint(rows) < 100 {
			if rows < 10 {
				w.out = append(w.out, msgCommandComplete, 0, 0, 0, 13, 'S', 'E', 'L', 'E', 'C', 'T', ' ', byte('0'+rows), 0)
				w.sent += 14
			} else {
				w.out = append(w.out, msgCommandComplete, 0, 0, 0, 14, 'S', 'E', 'L', 'E', 'C', 'T', ' ', byte('0'+rows/10), byte('0'+rows%10), 0)
				w.sent += 15
			}
			return
		}
		start := len(w.out)
		w.out = append(w.out, msgCommandComplete, 0, 0, 0, 0, 'S', 'E', 'L', 'E', 'C', 'T', ' ')
		w.out = strconv.AppendInt(w.out, int64(rows), 10)
		w.out = append(w.out, 0)
		n := len(w.out) - start
		binary.BigEndian.PutUint32(w.out[start+1:start+5], uint32(n-1))
		w.sent += int64(n)
		return
	}
	w.commandCompleteCount("SELECT ", int64(rows))
}

func (w *writer) commandCompleteCopy(rows int64) {
	w.commandCompleteCount("COPY ", rows)
}

func (w *writer) commandCompleteRuntime(kind sqlast.Kind, rows int64, src string) {
	w.begin(msgCommandComplete)
	if w.err == nil {
		w.out = appendRuntimeCommandTag(w.out, kind, rows, src)
		w.out = append(w.out, 0)
	}
	w.end()
}

// noticeResponse writes a NoticeResponse carrying severity, SQLSTATE and
// message, as PostgreSQL sends for a WARNING that does not fail the statement.
func (w *writer) noticeResponse(severity, code, message string) {
	w.begin(msgNoticeResponse)
	w.byte('S')
	w.str(severity)
	w.byte('V')
	w.str(severity)
	w.byte('C')
	w.str(code)
	w.byte('M')
	w.str(message)
	w.byte(0)
	w.end()
}

func (w *writer) notificationResponse(pid int32, channel, payload string) {
	w.begin(msgNotificationResponse)
	w.int32(pid)
	w.str(channel)
	w.str(payload)
	w.end()
}

func (w *writer) copyResponse(tag, overallFormat byte, colCount int) {
	w.begin(tag)
	w.byte(overallFormat)
	w.int16(colCount)
	for range colCount {
		w.int16(int(overallFormat))
	}
	w.end()
}

func (w *writer) copyDone()           { w.writeFixed5(&frameCopyDone) }
func (w *writer) emptyQueryResponse() { w.writeFixed5(&frameEmptyQuery) }
func (w *writer) noData()             { w.writeFixed5(&frameNoData) }
func (w *writer) parseComplete()      { w.writeFixed5(&frameParseComplete) }
func (w *writer) bindComplete()       { w.writeFixed5(&pipelineBindComplete) }
func (w *writer) closeComplete()      { w.writeFixed5(&pipelineCloseComplete) }
func (w *writer) portalSuspended()    { w.writeFixed5(&framePortalSuspended) }

// Pre-encoded fixed backend messages shared by writer and fused paths.
var (
	pipelineBindComplete  = [5]byte{msgBindComplete, 0, 0, 0, 4}
	pipelineCloseComplete = [5]byte{msgCloseComplete, 0, 0, 0, 4}
)

func appendReadyForQuery(dst []byte, status byte) []byte {
	return append(dst, msgReadyForQuery, 0, 0, 0, 5, status)
}
func (w *writer) parameterDesc(stmt *prepared) {
	if stmt.paramDescFrame == nil {
		buf := make([]byte, 0, 7+4*stmt.wireParams)
		buf = append(buf, msgParameterDesc, 0, 0, 0, 0)
		buf = binary.BigEndian.AppendUint16(buf, uint16(stmt.wireParams))
		for i := range stmt.wireParams {
			// Parse may provide fewer OIDs than the query ultimately proves to
			// contain. Preserve compatible declared positions. Whole-document
			// parameters default to json, analyzed bool/text parameters expose their
			// inferred domain, and every other scalar remains unspecified.
			buf = binary.BigEndian.AppendUint32(buf, uint32(stmt.parameterOID(i)))
		}
		binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
		stmt.paramDescFrame = buf
	}
	w.write(stmt.paramDescFrame)
}
