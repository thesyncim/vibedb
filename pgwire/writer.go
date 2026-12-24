package pgwire

import (
	"bufio"
	"encoding/binary"
	"io"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// The backend message writer.
//
// Messages are built into one retained scratch buffer and copied into a
// bufio.Writer when they are complete, rather than written field by field. The
// reason is the length prefix: a message's int32 length is the second thing on
// the wire and the last thing known, so a streaming writer would have to either
// buffer anyway or seek, and seeking is not available on a socket. Building
// into a buffer whose capacity survives between messages makes a DataRow free
// of allocation once a connection has warmed up, which matters because a
// DataRow is written once per row and everything else is written once per
// query.
//
// The first write error is latched and every later call becomes a no-op. A
// backend message stream has no recovery: if a DataRow could not be written
// there is no way to tell the client that, since telling it would require
// writing. Latching means the session discovers the failure at its next flush
// and closes the connection, and no intermediate code has to thread an error
// through a dozen calls that can only ever fail for the same reason.

// A writer serializes backend messages onto one connection.
type writer struct {
	bw          *bufio.Writer
	buf         []byte
	commandBuf  [64]byte
	err         error
	beforeWrite func()
	// fatalSent is set once a FATAL ErrorResponse is written: the client knows
	// why the session ends, and a second one would be a protocol error.
	fatalSent bool
	// sent counts every byte written, for the vibedb.max_bytes_per_second
	// rate. Counting unconditionally is cheaper than a branch.
	sent int64
}

func newWriter(w io.Writer, bufSize int) *writer {
	return &writer{bw: bufio.NewWriterSize(w, bufSize)}
}

// begin starts a message with the given tag, reserving the four bytes its
// length will be patched into.
func (w *writer) begin(tag byte) {
	w.buf = append(w.buf[:0], tag, 0, 0, 0, 0)
}

// end patches the length and hands the message to the buffered writer.
//
// The length covers itself but not the tag, which is the protocol's own
// convention and the single most commonly mis-transcribed detail in it.
func (w *writer) end() {
	binary.BigEndian.PutUint32(w.buf[1:5], uint32(len(w.buf)-1))
	w.write(w.buf)
}

func (w *writer) write(b []byte) {
	if w.err != nil {
		return
	}
	// A buffered write that fits cannot touch the socket, so avoid refreshing
	// its deadline (and the SetWriteDeadline syscall) on the per-row hot path.
	// bufio.Writer reaches its underlying writer exactly when this write does
	// not fit in the currently available space.
	if w.beforeWrite != nil && len(b) > w.bw.Available() {
		w.beforeWrite()
	}
	w.sent += int64(len(b))
	_, w.err = w.bw.Write(b)
}

func (w *writer) byte(b byte) { w.buf = append(w.buf, b) }

func (w *writer) int16(v int) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(int16(v)))
}

func (w *writer) int32(v int32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v))
}

// str appends a NUL-terminated string.
func (w *writer) str(s string) {
	w.buf = append(w.buf, s...)
	w.buf = append(w.buf, 0)
}

func (w *writer) raw(b []byte)       { w.buf = append(w.buf, b...) }
func (w *writer) rawString(s string) { w.buf = append(w.buf, s...) }

// flush pushes buffered messages onto the connection and reports the first
// error seen since the last flush. Oversized scratch buffers are released once
// flushed so an idle connection does not retain a multi-megabyte write buffer
// after a large DataRow or staged batch.
func (w *writer) flush() error {
	if w.err == nil {
		if w.beforeWrite != nil {
			w.beforeWrite()
		}
		w.err = w.bw.Flush()
	}
	if cap(w.buf) > retainedBuffer {
		w.buf = nil
	}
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
	frameBindComplete    = [...]byte{msgBindComplete, 0, 0, 0, 4}
	frameCloseComplete   = [...]byte{msgCloseComplete, 0, 0, 0, 4}
	framePortalSuspended = [...]byte{msgPortalSuspended, 0, 0, 0, 4}
	frameNoData          = [...]byte{msgNoData, 0, 0, 0, 4}
	frameEmptyQuery      = [...]byte{msgEmptyQuery, 0, 0, 0, 4}
	frameCopyDone        = [...]byte{msgCopyDone, 0, 0, 0, 4}
	frameReadyIdle       = [...]byte{msgReadyForQuery, 0, 0, 0, 5, statusIdle}
	frameReadyInTx       = [...]byte{msgReadyForQuery, 0, 0, 0, 5, statusInTx}
	frameReadyFailed     = [...]byte{msgReadyForQuery, 0, 0, 0, 5, statusFailedT}
)

func (w *writer) readyForQuery(status byte) {
	switch status {
	case statusIdle:
		w.write(frameReadyIdle[:])
	case statusInTx:
		w.write(frameReadyInTx[:])
	case statusFailedT:
		w.write(frameReadyFailed[:])
	default:
		w.commandBuf = [64]byte{msgReadyForQuery, 0, 0, 0, 5, status}
		w.write(w.commandBuf[:6])
	}
}

func (w *writer) commandComplete(tag string) {
	w.begin(msgCommandComplete)
	w.str(tag)
	w.end()
}

func (w *writer) commandCompleteCount(prefix string, count int64) {
	if len(prefix)+27 <= len(w.commandBuf) {
		buf := append(w.commandBuf[:0], msgCommandComplete, 0, 0, 0, 0)
		buf = append(buf, prefix...)
		buf = strconv.AppendInt(buf, count, 10)
		buf = append(buf, 0)
		binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
		w.write(buf)
		return
	}
	w.begin(msgCommandComplete)
	w.buf = append(w.buf, prefix...)
	w.buf = strconv.AppendInt(w.buf, count, 10)
	w.buf = append(w.buf, 0)
	w.end()
}

func (w *writer) commandCompleteSelect(rows int) {
	w.commandCompleteCount("SELECT ", int64(rows))
}

func (w *writer) commandCompleteCopy(rows int64) {
	w.commandCompleteCount("COPY ", rows)
}

func (w *writer) commandCompleteRuntime(kind sqlast.Kind, rows int64, src string) {
	w.begin(msgCommandComplete)
	w.buf = appendRuntimeCommandTag(w.buf, kind, rows, src)
	w.buf = append(w.buf, 0)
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

func (w *writer) copyInResponse(overallFormat byte, colCount int) {
	w.begin(msgCopyInResponse)
	w.byte(overallFormat)
	w.int16(colCount)
	for range colCount {
		w.int16(int(overallFormat))
	}
	w.end()
}

func (w *writer) copyOutResponse(overallFormat byte, colCount int) {
	w.begin(msgCopyOutResponse)
	w.byte(overallFormat)
	w.int16(colCount)
	for range colCount {
		w.int16(int(overallFormat))
	}
	w.end()
}

func (w *writer) copyData(data []byte) {
	w.begin(msgCopyData)
	w.raw(data)
	w.end()
}

func (w *writer) copyDone()           { w.write(frameCopyDone[:]) }
func (w *writer) emptyQueryResponse() { w.write(frameEmptyQuery[:]) }
func (w *writer) noData()             { w.write(frameNoData[:]) }
func (w *writer) parseComplete()      { w.write(frameParseComplete[:]) }
func (w *writer) bindComplete()       { w.write(frameBindComplete[:]) }
func (w *writer) closeComplete()      { w.write(frameCloseComplete[:]) }
func (w *writer) portalSuspended()    { w.write(framePortalSuspended[:]) }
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
