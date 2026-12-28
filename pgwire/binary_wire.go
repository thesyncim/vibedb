package pgwire

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	binOpPrepare         byte = 1
	binOpExecInt64       byte = 2
	binOpClose           byte = 3
	binOpExecTypedInsert byte = 4

	binTypedArgInt64 byte = 0
	binTypedArgText  byte = 1

	binFlagBinaryResult byte = 1 << 0

	binStatusOK           byte = 0
	binStatusError        byte = 1
	binStatusAuthRequired byte = 2
	binStatusTLSRequired  byte = 3
	binStatusBadProtocol  byte = 4

	binExecReq1Len  = 16
	binExecReq2Len  = 24
	binReplyHdrLen  = 9
	binMaxNameBytes = 256
)

var (
	binaryWireMagic   = [8]byte{'V', 'D', 'B', '1', 0x00, 0x01, 0x00, 0x00}
	binaryFormatSlice = [1]int16{formatBinary}
	textFormatSlice   = [1]int16{formatText}

	// ErrBinaryWireProtocol reports a malformed or unsupported VDB1 frame.
	ErrBinaryWireProtocol = errors.New("pgwire: invalid binary wire frame")

	pipeBinAffected1Replies [pipeDMLMaxBatch * binReplyHdrLen]byte
	pipeBinAffected0Replies [pipeDMLMaxBatch * binReplyHdrLen]byte
)

func init() {
	var one1 [binReplyHdrLen]byte
	one1[0] = binStatusOK
	binary.BigEndian.PutUint32(one1[1:5], 1)
	var one0 [binReplyHdrLen]byte
	one0[0] = binStatusOK
	for i := range pipeDMLMaxBatch {
		copy(pipeBinAffected1Replies[i*binReplyHdrLen:], one1[:])
		copy(pipeBinAffected0Replies[i*binReplyHdrLen:], one0[:])
	}
}

func (s *session) peekBinaryWireMagic() (bool, error) {
	if s.r == nil || s.r.br == nil {
		return false, nil
	}
	if s.server != nil {
		deadline(s.conn, s.conn.SetReadDeadline, s.server.opts.ReadTimeout)
	}
	p4, err := s.r.br.Peek(4)
	if err != nil {
		// Short/EOF connections fall straight through to normal startup handling.
		if len(p4) > 0 && p4[0] == 'V' {
			return false, err
		}
		return false, nil
	}
	if p4[0] != 'V' || p4[1] != 'D' || p4[2] != 'B' || p4[3] != '1' {
		return false, nil
	}
	p8, err := s.r.br.Peek(8)
	if err != nil {
		return false, err
	}
	if len(p8) != 8 || p8[4] != 0x00 || p8[5] != 0x01 || p8[6] != 0x00 || p8[7] != 0x00 {
		s.writeBinaryHandshakeErr(binStatusBadProtocol, "unsupported binary wire version or flags")
		return true, ErrBinaryWireProtocol
	}
	_, _ = s.r.br.Discard(8)
	return true, nil
}

func (s *session) writeBinaryHandshakeErr(status byte, msg string) {
	if len(msg) > 1024 {
		msg = msg[:1024]
	}
	var buf [3]byte
	buf[0] = status
	binary.BigEndian.PutUint16(buf[1:3], uint16(len(msg)))
	_, _ = s.conn.Write(buf[:])
	if len(msg) > 0 {
		_, _ = io.WriteString(s.conn, msg)
	}
}

func (s *session) binaryStartup() error {
	var lenBuf [2]byte
	if _, err := io.ReadFull(s.r.br, lenBuf[:]); err != nil {
		return err
	}
	userLen := int(binary.BigEndian.Uint16(lenBuf[:]))
	if userLen == 0 || userLen > binMaxNameBytes {
		s.writeBinaryHandshakeErr(binStatusBadProtocol, "invalid user length")
		return ErrBinaryWireProtocol
	}
	var userBuf [binMaxNameBytes]byte
	if _, err := io.ReadFull(s.r.br, userBuf[:userLen]); err != nil {
		return err
	}
	if _, err := io.ReadFull(s.r.br, lenBuf[:]); err != nil {
		return err
	}
	dbLen := int(binary.BigEndian.Uint16(lenBuf[:]))
	if dbLen > binMaxNameBytes {
		s.writeBinaryHandshakeErr(binStatusBadProtocol, "invalid database length")
		return ErrBinaryWireProtocol
	}
	var dbBuf [binMaxNameBytes]byte
	if dbLen > 0 {
		if _, err := io.ReadFull(s.r.br, dbBuf[:dbLen]); err != nil {
			return err
		}
	}
	if s.server.opts.RequireTLS {
		s.writeBinaryHandshakeErr(binStatusTLSRequired, "TLS is required for this server")
		return fatal(sqlstateInvalidAuthorization, "TLS is required for this server")
	}
	if _, isTrust := s.server.opts.Auth.(trustAuth); !isTrust {
		s.writeBinaryHandshakeErr(binStatusAuthRequired, "binary wire requires trust authentication")
		return fatal(sqlstateInvalidAuthorization, "binary wire requires trust authentication")
	}
	user := string(userBuf[:userLen])
	database := string(dbBuf[:dbLen])
	if database == "" {
		database = user
	}
	if s.server.opts.Database != "" && database != s.server.opts.Database {
		s.writeBinaryHandshakeErr(binStatusError, "database does not exist")
		return fatal("3D000", fmt.Sprintf("database %q does not exist", database))
	}
	if err := s.reserveConnMem(); err != nil {
		s.writeBinaryHandshakeErr(binStatusError, err.Error())
		return err
	}
	s.user = user
	s.database = database
	s.typedResults = true
	if !s.server.register(s) {
		s.writeBinaryHandshakeErr(binStatusError, "too many connections")
		return fatal(sqlstateTooManyConnections, "too many connections")
	}
	sqlSess, err := s.server.backend.NewSession(s.operationContext(), SessionIdentity{
		User:     user,
		Database: database,
	})
	if err != nil {
		s.writeBinaryHandshakeErr(binStatusError, err.Error())
		return err
	}
	s.sql = sqlSess
	s.bindCancellationCheck()
	s.binaryMode = true
	s.refreshIdleActivityState()

	if _, err := s.conn.Write([]byte{binStatusOK}); err != nil {
		return err
	}
	return nil
}

// binaryLoop runs a binary-mode session when the reactor pool is unavailable
// (for example on Windows).
func (s *session) binaryLoop() error {
	for s.runOneBinaryTurn() {
	}
	return nil
}

func (s *session) writeBinaryError(status byte, msg string) error {
	if len(msg) > 4096 {
		msg = msg[:4096]
	}
	var hdr [5]byte
	hdr[0] = status
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(msg)))
	if _, err := s.conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(msg) > 0 {
		_, err := io.WriteString(s.conn, msg)
		return err
	}
	return nil
}

func (s *session) runOneBinaryTurn() bool {
	if s.server != nil {
		s.refreshReadDeadline(s.idleSessionTimeout)
	}
	op, err := s.r.br.ReadByte()
	if err != nil {
		return false
	}
	switch op {
	case binOpClose:
		s.terminated = true
		return false

	case binOpPrepare:
		var lenBuf [4]byte
		if _, err := io.ReadFull(s.r.br, lenBuf[:]); err != nil {
			return false
		}
		sqlLen := int(binary.BigEndian.Uint32(lenBuf[:]))
		if sqlLen <= 0 || sqlLen > maxMessageBody {
			_ = s.writeBinaryError(binStatusBadProtocol, "invalid prepare SQL length")
			return false
		}
		sqlBuf := make([]byte, sqlLen)
		if _, err := io.ReadFull(s.r.br, sqlBuf); err != nil {
			return false
		}
		sqlText := string(sqlBuf)
		stmt, perr := s.prepareBinaryStatement(sqlText)
		if perr != nil {
			_ = s.writeBinaryError(binStatusError, perr.Error())
			return true
		}
		stmtID := uint32(len(s.binaryStmts))
		s.binaryStmts = append(s.binaryStmts, stmt)

		nCols := len(stmt.directColOIDs)
		if nCols == 0 {
			nCols = len(stmt.cols)
		}
		resp := make([]byte, 7+4*nCols)
		resp[0] = binStatusOK
		binary.BigEndian.PutUint32(resp[1:5], stmtID)
		binary.BigEndian.PutUint16(resp[5:7], uint16(nCols))
		for i := range nCols {
			var oid uint32
			if i < len(stmt.directColOIDs) {
				oid = uint32(stmt.directColOIDs[i])
			} else {
				oid = uint32(stmt.cols[i].typ.oid)
			}
			binary.BigEndian.PutUint32(resp[7+4*i:11+4*i], oid)
		}
		if _, err := s.conn.Write(resp); err != nil {
			return false
		}
		return true

	case binOpExecInt64:
		hdr := &s.fusedFlusher.binHdr
		if _, err := io.ReadFull(s.r.br, hdr[:15]); err != nil {
			return false
		}
		flags := hdr[0]
		nParams := int(binary.BigEndian.Uint16(hdr[1:3]))
		stmtID := binary.BigEndian.Uint32(hdr[3:7])
		var params [2]int64
		if nParams > 2 {
			_ = s.writeBinaryError(binStatusBadProtocol, "too many int64 parameters")
			return false
		}
		params[0] = int64(binary.BigEndian.Uint64(hdr[7:15]))
		if nParams == 2 {
			if _, err := io.ReadFull(s.r.br, hdr[15:23]); err != nil {
				return false
			}
			params[1] = int64(binary.BigEndian.Uint64(hdr[15:23]))
		}
		if int(stmtID) >= len(s.binaryStmts) || s.binaryStmts[stmtID] == nil {
			_ = s.writeBinaryError(binStatusError, "unknown statement id")
			return true
		}
		stmt := s.binaryStmts[stmtID]
		if stmt.writesInOrder(nParams) && stmt.runtime.Kind() != sqlast.KindInsert {
			if handled, alive := s.tryExecBinaryDMLBatch(stmt, flags, nParams, stmtID, params); handled {
				return alive
			}
		}
		return s.execBinaryWorker(stmt, flags, params, nParams)

	case binOpExecTypedInsert:
		return s.handleBinaryTypedInsert()

	default:
		_ = s.writeBinaryError(binStatusBadProtocol, "unknown binary wire opcode")
		return false
	}
}

func (s *session) prepareBinaryStatement(sqlText string) (*prepared, error) {
	if s.sql == nil {
		return nil, errors.New("session closed")
	}
	return s.prepare("", sqlText, nil)
}

func prebakedPipeBinDMLReplies(affected []int64) []byte {
	k := len(affected)
	if k == 0 || k > pipeDMLMaxBatch {
		return nil
	}
	first := affected[0]
	if first != 0 && first != 1 {
		return nil
	}
	for i := 1; i < k; i++ {
		if affected[i] != first {
			return nil
		}
	}
	if first == 1 {
		return pipeBinAffected1Replies[:k*binReplyHdrLen]
	}
	return pipeBinAffected0Replies[:k*binReplyHdrLen]
}

// writeBinaryWrites answers the n writes that runWrites ran.
func (s *session) writeBinaryWrites(n int) bool {
	f := &s.fusedFlusher
	failed := false
	for _, err := range f.dmlErrs[:n] {
		failed = failed || err != nil
	}
	if !failed {
		if pre := prebakedPipeBinDMLReplies(f.dmlAffected[:n]); pre != nil {
			_, err := s.conn.Write(pre)
			return err == nil
		}
		if n > 0 && n <= pipeDMLMaxBatch {
			var batch [pipeDMLMaxBatch * binReplyHdrLen]byte
			for i := range n {
				off := i * binReplyHdrLen
				batch[off] = binStatusOK
				binary.BigEndian.PutUint32(batch[off+1:off+5], uint32(f.dmlAffected[i]))
			}
			_, err := s.conn.Write(batch[:n*binReplyHdrLen])
			return err == nil
		}
	}
	for i := range n {
		var err error
		if failure := f.dmlErrs[i]; failure != nil {
			f.dmlErrs[i] = nil
			err = s.writeBinaryError(binStatusError, failure.Error())
		} else {
			reply := [binReplyHdrLen]byte{binStatusOK}
			binary.BigEndian.PutUint32(reply[1:5], uint32(f.dmlAffected[i]))
			_, err = s.conn.Write(reply[:])
		}
		if err != nil {
			return false
		}
	}
	return true
}

func (s *session) tryExecBinaryDMLBatch(
	stmt *prepared,
	flags byte,
	nParams int,
	stmtID uint32,
	firstParams [2]int64,
) (handled bool, keepOpen bool) {
	reqLen := binExecReq1Len
	if nParams == 2 {
		reqLen = binExecReq2Len
	}
	avail := s.r.br.Buffered()
	if avail < reqLen {
		return false, true
	}
	peek, err := s.r.br.Peek(avail)
	if err != nil || len(peek) < reqLen {
		return false, true
	}
	paramsBuf := &s.fusedFlusher.dmlParams
	paramsBuf[0] = firstParams
	k := 1
	off := 0
	for k < pipeDMLMaxBatch && off+reqLen <= len(peek) {
		f := peek[off : off+reqLen]
		if f[0] != binOpExecInt64 || f[1] != flags ||
			int(binary.BigEndian.Uint16(f[2:4])) != nParams ||
			binary.BigEndian.Uint32(f[4:8]) != stmtID {
			break
		}
		var opParams [2]int64
		opParams[0] = int64(binary.BigEndian.Uint64(f[8:16]))
		if nParams == 2 {
			opParams[1] = int64(binary.BigEndian.Uint64(f[16:24]))
		}
		paramsBuf[k] = opParams
		k++
		off += reqLen
	}
	if k < 2 {
		return false, true
	}
	if !s.runWrites(stmt, k) {
		return false, true
	}
	_, _ = s.r.br.Discard(off)
	return true, s.writeBinaryWrites(k)
}

func (s *session) execBinaryWorker(stmt *prepared, flags byte, params [2]int64, nParams int) bool {
	if stmt.runtime == nil {
		_ = s.writeBinaryError(binStatusError, "statement closed")
		return true
	}
	if !stmt.runtime.ReturnsRows() {
		if stmt.writesInOrder(nParams) && stmt.runtime.Kind() != sqlast.KindInsert {
			s.fusedFlusher.dmlParams[0] = params
			if s.runWrites(stmt, 1) {
				return s.writeBinaryWrites(1)
			}
		}
		var argsBuf [16]any
		args := argsBuf[:nParams]
		if stmt.paramOrder != nil {
			if len(stmt.paramOrder) > len(argsBuf) {
				_ = s.writeBinaryError(binStatusBadProtocol, "too many bound parameter references")
				return true
			}
			args = argsBuf[:len(stmt.paramOrder)]
			for i, ord := range stmt.paramOrder {
				if ord < 1 || ord > nParams {
					_ = s.writeBinaryError(binStatusBadProtocol, "parameter ordinal out of range")
					return true
				}
				args[i] = params[ord-1]
			}
		} else {
			for i := range nParams {
				args[i] = params[i]
			}
		}
		res, err := stmt.runtime.Exec(s.operationContext(), args)
		if err != nil {
			_ = s.writeBinaryError(binStatusError, err.Error())
			return true
		}
		var out [binReplyHdrLen]byte
		out[0] = binStatusOK
		binary.BigEndian.PutUint32(out[1:5], uint32(res.RowsAffected))
		binary.BigEndian.PutUint32(out[5:9], 0)
		_, werr := s.conn.Write(out[:])
		return werr == nil
	}

	// Select: try direct path first (warms VRS1 cache on first call).
	fmts := binaryFormatSlice[:]
	if flags&binFlagBinaryResult == 0 {
		fmts = textFormatSlice[:]
	}
	if stmt.directWriter != nil && len(stmt.directColOIDs) != 0 &&
		(stmt.directSeqParamCount < 0 || int(stmt.directSeqParamCount) == nParams) {
		base := s.w.out[:0]
		if cap(base) < binReplyHdrLen {
			base = make([]byte, binReplyHdrLen, 256)
		} else {
			base = base[:binReplyHdrLen]
		}
		written, rows, handled, err := stmt.directWriter.WriteDirectPGv3Int64(
			s.operationContext(),
			base,
			stmt.directColOIDs,
			fmts,
			params,
			nParams,
			inlineRejectFlush,
		)
		s.w.out = written
		if handled && err == nil {
			written[0] = binStatusOK
			binary.BigEndian.PutUint32(written[1:5], uint32(rows))
			binary.BigEndian.PutUint32(written[5:9], uint32(len(written)-binReplyHdrLen))
			_, werr := s.conn.Write(written)
			s.w.out = written[:0]
			return werr == nil
		}
	}

	// General cursor fallback (also primes VRS1 cache on first execution).
	var args [2]any
	for i := range nParams {
		args[i] = params[i]
	}
	var br BackendRows
	if err := stmt.runtime.QueryInto(s.operationContext(), args[:nParams], &br); err != nil {
		_ = s.writeBinaryError(binStatusError, err.Error())
		return true
	}
	defer br.Close()
	s.rows.reset(stmt.cols, fmts)
	out := append(s.w.out[:0], 0, 0, 0, 0, 0, 0, 0, 0, 0)
	var rowCount uint32
	for {
		n, err := br.nextRun(64, &s.rows)
		if err != nil {
			s.w.out = out[:0]
			_ = s.writeBinaryError(binStatusError, err.Error())
			return true
		}
		if n == 0 {
			break
		}
		rowCount += uint32(n)
		out, _, err = s.rows.appendRows(out, 0, n, retainedBuffer)
		if err != nil {
			s.w.out = out[:0]
			_ = s.writeBinaryError(binStatusError, err.Error())
			return true
		}
	}
	out[0] = binStatusOK
	binary.BigEndian.PutUint32(out[1:5], rowCount)
	binary.BigEndian.PutUint32(out[5:9], uint32(len(out)-binReplyHdrLen))
	_, werr := s.conn.Write(out)
	s.w.out = out[:0]
	return werr == nil
}

// drainBinaryInlineFrames executes consecutive complete VDB1 binOpExecInt64
// read-only SELECT frames directly on the reactor goroutine into dst, hoisting
// session idle checks, operation context, and repeated stmtID metadata across
// pipelined batches.
func (s *session) drainBinaryInlineFrames(in, dst []byte) ([]byte, int) {
	if len(in) < binExecReq1Len || in[0] != binOpExecInt64 {
		return dst, 0
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionIdle || s.notifyPending.Load() {
		return dst, 0
	}
	ctx := s.operationContext()
	stmts := s.binaryStmts
	nStmts := uint32(len(stmts))
	lastStmtID := ^uint32(0)
	var (
		lastDW   BackendDirectPGv3Int64Writer
		lastOIDs []int32
		lastSeq  int8
	)
	pos := 0
	for len(in)-pos >= binExecReq1Len {
		frame := in[pos:]
		if frame[0] != binOpExecInt64 {
			break
		}
		flags := frame[1]
		nParams := int(binary.BigEndian.Uint16(frame[2:4]))
		stmtID := binary.BigEndian.Uint32(frame[4:8])
		if nParams > 2 || stmtID >= nStmts {
			break
		}
		step := binExecReq1Len
		var params [2]int64
		params[0] = int64(binary.BigEndian.Uint64(frame[8:16]))
		if nParams == 2 {
			if len(frame) < binExecReq2Len {
				break
			}
			step = binExecReq2Len
			params[1] = int64(binary.BigEndian.Uint64(frame[16:24]))
		}
		if stmtID != lastStmtID {
			stmt := stmts[stmtID]
			if stmt == nil || stmt.directWriter == nil || len(stmt.directColOIDs) == 0 {
				break
			}
			lastStmtID = stmtID
			lastDW = stmt.directWriter
			lastOIDs = stmt.directColOIDs
			lastSeq = stmt.directSeqParamCount
		}
		if lastSeq >= 0 && int(lastSeq) != nParams {
			break
		}
		fmts := binaryFormatSlice[:]
		if flags&binFlagBinaryResult == 0 {
			fmts = textFormatSlice[:]
		}
		baseLen := len(dst)
		if cap(dst)-baseLen < binReplyHdrLen+64 {
			break
		}
		written, rows, handled, werr := lastDW.WriteDirectPGv3Int64(
			ctx,
			dst[:baseLen+binReplyHdrLen],
			lastOIDs,
			fmts,
			params,
			nParams,
			inlineRejectFlush,
		)
		if !handled || werr != nil {
			dst = dst[:baseLen]
			break
		}
		written[baseLen] = binStatusOK
		binary.BigEndian.PutUint32(written[baseLen+1:baseLen+5], uint32(rows))
		binary.BigEndian.PutUint32(written[baseLen+5:baseLen+9], uint32(len(written)-baseLen-binReplyHdrLen))
		dst = written
		pos += step
	}
	return dst, pos
}

// tryBinaryExecInline executes one complete VDB1 binOpExecInt64 read-only
// SELECT directly on the reactor goroutine into dst with zero allocations and
// zero bufio overhead.
func (s *session) tryBinaryExecInline(in, dst []byte) (out []byte, consumed int, ok bool) {
	if len(in) < binExecReq1Len || in[0] != binOpExecInt64 {
		return dst, 0, false
	}
	if s.sql == nil || s.sql.State() != sqldriver.SessionIdle || s.notifyPending.Load() {
		return dst, 0, false
	}
	flags := in[1]
	nParams := int(binary.BigEndian.Uint16(in[2:4]))
	stmtID := binary.BigEndian.Uint32(in[4:8])
	if nParams > 2 || int(stmtID) >= len(s.binaryStmts) {
		return dst, 0, false
	}
	consumed = binExecReq1Len
	var params [2]int64
	params[0] = int64(binary.BigEndian.Uint64(in[8:16]))
	if nParams == 2 {
		if len(in) < binExecReq2Len {
			return dst, 0, false
		}
		consumed = binExecReq2Len
		params[1] = int64(binary.BigEndian.Uint64(in[16:24]))
	}
	stmt := s.binaryStmts[stmtID]
	if stmt == nil || stmt.directWriter == nil || len(stmt.directColOIDs) == 0 {
		return dst, 0, false
	}
	if stmt.directSeqParamCount >= 0 && int(stmt.directSeqParamCount) != nParams {
		return dst, 0, false
	}
	fmts := binaryFormatSlice[:]
	if flags&binFlagBinaryResult == 0 {
		fmts = textFormatSlice[:]
	}
	baseLen := len(dst)
	if cap(dst)-baseLen < binReplyHdrLen+64 {
		return dst, 0, false
	}
	written, rows, handled, werr := stmt.directWriter.WriteDirectPGv3Int64(
		s.operationContext(),
		dst[:baseLen+binReplyHdrLen],
		stmt.directColOIDs,
		fmts,
		params,
		nParams,
		inlineRejectFlush,
	)
	if !handled || werr != nil {
		return dst[:baseLen], 0, false
	}
	written[baseLen] = binStatusOK
	binary.BigEndian.PutUint32(written[baseLen+1:baseLen+5], uint32(rows))
	binary.BigEndian.PutUint32(written[baseLen+5:baseLen+9], uint32(len(written)-baseLen-binReplyHdrLen))
	return written, consumed, true
}

// tryBinaryDMLInline executes one or more back-to-back VDB1 DML frames
// (binOpExecInt64 for UPDATE/DELETE or binOpExecTypedInsert) directly from raw
// socket bytes on a detached sticky worker goroutine with zero rxRing,
// bufio.Reader, or heap allocations.
func (s *session) tryBinaryDMLInline(data []byte, rc *reactorConn) (consumed int, handled bool, alive bool) {
	if s == nil || len(data) < 8 || s.sql == nil || s.sql.State() != sqldriver.SessionIdle || s.notifyPending.Load() {
		return 0, false, true
	}
	switch data[0] {
	case binOpExecInt64:
		if len(data) < binExecReq1Len {
			return 0, false, true
		}
		flags := data[1]
		nParams := int(binary.BigEndian.Uint16(data[2:4]))
		stmtID := binary.BigEndian.Uint32(data[4:8])
		if nParams > 2 || int(stmtID) >= len(s.binaryStmts) || s.binaryStmts[stmtID] == nil {
			return 0, false, true
		}
		reqLen := binExecReq1Len
		var firstParams [2]int64
		firstParams[0] = int64(binary.BigEndian.Uint64(data[8:16]))
		if nParams == 2 {
			if len(data) < binExecReq2Len {
				return 0, false, true
			}
			reqLen = binExecReq2Len
			firstParams[1] = int64(binary.BigEndian.Uint64(data[16:24]))
		}
		stmt := s.binaryStmts[stmtID]
		if stmt.runtime == nil || stmt.runtime.ReturnsRows() {
			return 0, false, true
		}
		if !stmt.writesInOrder(nParams) || stmt.runtime.Kind() == sqlast.KindInsert {
			return 0, false, true
		}
		paramsBuf := &s.fusedFlusher.dmlParams
		paramsBuf[0] = firstParams
		k := 1
		off := reqLen
		for k < pipeDMLMaxBatch && off+reqLen <= len(data) {
			f := data[off : off+reqLen]
			if f[0] != binOpExecInt64 || f[1] != flags ||
				int(binary.BigEndian.Uint16(f[2:4])) != nParams ||
				binary.BigEndian.Uint32(f[4:8]) != stmtID {
				break
			}
			var opParams [2]int64
			opParams[0] = int64(binary.BigEndian.Uint64(f[8:16]))
			if nParams == 2 {
				opParams[1] = int64(binary.BigEndian.Uint64(f[16:24]))
			}
			paramsBuf[k] = opParams
			k++
			off += reqLen
		}
		if !s.runWrites(stmt, k) {
			return 0, false, true
		}
		return off, true, s.writeBinaryWrites(k)

	case binOpExecTypedInsert:
		insRows := &s.fusedFlusher.insRows
		stmtID, nParams, off, valid := decodeBinaryTypedInsertFrame(data, &insRows[0])
		if !valid || int(stmtID) >= len(s.binaryStmts) || s.binaryStmts[stmtID] == nil {
			return 0, false, true
		}
		stmt := s.binaryStmts[stmtID]
		if stmt.runtime == nil || stmt.runtime.ReturnsRows() || stmt.runtime.Kind() != sqlast.KindInsert {
			return 0, false, true
		}
		if !stmt.writesInOrder(nParams) {
			return 0, false, true
		}
		k := 1
		for k < pipeDMLMaxBatch && off < len(data) {
			sid, np, c, v := decodeBinaryTypedInsertFrame(data[off:], &insRows[k])
			if !v || sid != stmtID || np != nParams {
				break
			}
			k++
			off += c
		}
		if !s.runWrites(stmt, k) {
			return 0, false, true
		}
		return off, true, s.writeBinaryWrites(k)

	default:
		return 0, false, true
	}
}

// BinaryClient speaks the VDB1 compact binary wire protocol over TCP or AF_UNIX
// against any pgwire.Server listener. Warm ExecInt64 and ExecInt64Pipeline calls
// allocate 0 B/op.
type BinaryClient struct {
	conn   net.Conn
	br     *bufio.Reader
	reqBuf [16]byte
	hdrBuf [binReplyHdrLen]byte
	pipeTx []byte
}

// DialBinary connects to a pgwire.Server over network ("tcp" or "unix") and
// negotiates VDB1 binary mode.
func DialBinary(network, addr, user, database string) (*BinaryClient, error) {
	conn, err := net.Dial(network, addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var hs []byte
	hs = append(hs, binaryWireMagic[:]...)
	hs = binary.BigEndian.AppendUint16(hs, uint16(len(user)))
	hs = append(hs, user...)
	hs = binary.BigEndian.AppendUint16(hs, uint16(len(database)))
	hs = append(hs, database...)
	if _, err := conn.Write(hs); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReaderSize(conn, 16<<10)
	status, err := br.ReadByte()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if status != binStatusOK {
		var lbuf [2]byte
		_, _ = io.ReadFull(br, lbuf[:])
		msg := make([]byte, binary.BigEndian.Uint16(lbuf[:]))
		_, _ = io.ReadFull(br, msg)
		_ = conn.Close()
		return nil, fmt.Errorf("pgwire binary auth failed (status=%d): %s", status, string(msg))
	}
	_ = conn.SetDeadline(time.Time{})
	return &BinaryClient{conn: conn, br: br}, nil
}

// Prepare compiles sql on the server and returns its integer stmtID and output
// column OIDs.
func (c *BinaryClient) Prepare(sql string) (uint32, []int32, error) {
	req := make([]byte, 5+len(sql))
	req[0] = binOpPrepare
	binary.BigEndian.PutUint32(req[1:5], uint32(len(sql)))
	copy(req[5:], sql)
	if _, err := c.conn.Write(req); err != nil {
		return 0, nil, err
	}
	status, err := c.br.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	if status != binStatusOK {
		return 0, nil, c.readBinaryErr(status)
	}
	var hdr [6]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	stmtID := binary.BigEndian.Uint32(hdr[0:4])
	nCols := int(binary.BigEndian.Uint16(hdr[4:6]))
	oids := make([]int32, nCols)
	if nCols > 0 {
		raw := make([]byte, 4*nCols)
		if _, err := io.ReadFull(c.br, raw); err != nil {
			return 0, nil, err
		}
		for i := range nCols {
			oids[i] = int32(binary.BigEndian.Uint32(raw[4*i : 4*i+4]))
		}
	}
	return stmtID, oids, nil
}

func (c *BinaryClient) readBinaryErr(status byte) error {
	var lbuf [4]byte
	if _, err := io.ReadFull(c.br, lbuf[:]); err != nil {
		return err
	}
	msg := make([]byte, binary.BigEndian.Uint32(lbuf[:]))
	if _, err := io.ReadFull(c.br, msg); err != nil {
		return err
	}
	return fmt.Errorf("pgwire binary error (status=%d): %s", status, string(msg))
}

// ExecInt64 executes a single prepared statement taking one int64 parameter and
// appends the packed binary row payload into dst with zero allocations warm.
func (c *BinaryClient) ExecInt64(stmtID uint32, param int64, dst []byte) (uint32, []byte, error) {
	c.reqBuf[0] = binOpExecInt64
	c.reqBuf[1] = binFlagBinaryResult
	binary.BigEndian.PutUint16(c.reqBuf[2:4], 1)
	binary.BigEndian.PutUint32(c.reqBuf[4:8], stmtID)
	binary.BigEndian.PutUint64(c.reqBuf[8:16], uint64(param))
	if _, err := c.conn.Write(c.reqBuf[:]); err != nil {
		return 0, dst, err
	}
	return c.readOneReply(dst)
}

func (c *BinaryClient) readOneReply(dst []byte) (uint32, []byte, error) {
	if peek, err := c.br.Peek(binReplyHdrLen); err == nil {
		if avail := c.br.Buffered(); avail > len(peek) {
			peek, _ = c.br.Peek(avail)
		}
		if peek[0] != binStatusOK {
			_, _ = c.br.Discard(binReplyHdrLen)
			return 0, dst, fmt.Errorf("pgwire binary exec error (status=%d)", peek[0])
		}
		rows := binary.BigEndian.Uint32(peek[1:5])
		plen := int(binary.BigEndian.Uint32(peek[5:9]))
		if len(peek) >= binReplyHdrLen+plen {
			start := len(dst)
			if cap(dst)-start < plen {
				grown := make([]byte, start, start+plen)
				copy(grown, dst)
				dst = grown
			}
			dst = dst[:start+plen]
			if plen > 0 {
				copy(dst[start:], peek[binReplyHdrLen:binReplyHdrLen+plen])
			}
			_, _ = c.br.Discard(binReplyHdrLen + plen)
			return rows, dst, nil
		}
	}
	if _, err := io.ReadFull(c.br, c.hdrBuf[:]); err != nil {
		return 0, dst, err
	}
	if c.hdrBuf[0] != binStatusOK {
		return 0, dst, fmt.Errorf("pgwire binary exec error (status=%d)", c.hdrBuf[0])
	}
	rows := binary.BigEndian.Uint32(c.hdrBuf[1:5])
	plen := int(binary.BigEndian.Uint32(c.hdrBuf[5:9]))
	start := len(dst)
	if cap(dst)-start < plen {
		grown := make([]byte, start, start+plen)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+plen]
	if plen > 0 {
		if _, err := io.ReadFull(c.br, dst[start:]); err != nil {
			return 0, dst[:start], err
		}
	}
	return rows, dst, nil
}

// ExecInt64Pipeline writes len(ids) 16-byte ExecInt64 requests in one Write
// call and reads all replies back into dst with zero allocations warm.
func (c *BinaryClient) ExecInt64Pipeline(stmtID uint32, ids []int64, dst []byte) (uint64, []byte, error) {
	need := len(ids) * binExecReq1Len
	if cap(c.pipeTx) < need {
		c.pipeTx = make([]byte, need)
	}
	buf := c.pipeTx[:need]
	for i, id := range ids {
		off := i * binExecReq1Len
		buf[off] = binOpExecInt64
		buf[off+1] = binFlagBinaryResult
		binary.BigEndian.PutUint16(buf[off+2:off+4], 1)
		binary.BigEndian.PutUint32(buf[off+4:off+8], stmtID)
		binary.BigEndian.PutUint64(buf[off+8:off+16], uint64(id))
	}
	if _, err := c.conn.Write(buf); err != nil {
		return 0, dst, err
	}
	var total uint64
	done := 0
	for done < len(ids) {
		if avail := c.br.Buffered(); avail < binReplyHdrLen {
			if _, err := c.br.Peek(binReplyHdrLen); err != nil {
				rows, next, rerr := c.readOneReply(dst)
				if rerr != nil {
					return total, next, rerr
				}
				total += uint64(rows)
				dst = next
				done++
				continue
			}
		}
		peek, err := c.br.Peek(c.br.Buffered())
		if err != nil {
			return total, dst, err
		}
		off := 0
		for done < len(ids) && len(peek)-off >= binReplyHdrLen {
			hdr := peek[off:]
			if hdr[0] != binStatusOK {
				_, _ = c.br.Discard(off + binReplyHdrLen)
				return total, dst, fmt.Errorf("pgwire binary exec error (status=%d)", hdr[0])
			}
			rows := binary.BigEndian.Uint32(hdr[1:5])
			plen := int(binary.BigEndian.Uint32(hdr[5:9]))
			step := binReplyHdrLen + plen
			if len(hdr) < step {
				break
			}
			start := len(dst)
			if cap(dst)-start < plen {
				grown := make([]byte, start, start+plen)
				copy(grown, dst)
				dst = grown
			}
			dst = dst[:start+plen]
			if plen > 0 {
				copy(dst[start:], hdr[binReplyHdrLen:step])
			}
			total += uint64(rows)
			off += step
			done++
		}
		if off > 0 {
			_, _ = c.br.Discard(off)
			continue
		}
		rows, next, rerr := c.readOneReply(dst)
		if rerr != nil {
			return total, next, rerr
		}
		total += uint64(rows)
		dst = next
		done++
	}
	return total, dst, nil
}

// BinaryInsertArg holds one typed scalar parameter for
// BinaryClient.ExecTypedInsertPipeline.
type BinaryInsertArg struct {
	IntVal  int64
	TextVal []byte
	IsText  bool
}

func decodeBinaryTypedInsertFrame(buf []byte, out *sqldriver.DirectInsertRow) (stmtID uint32, nParams int, consumed int, ok bool) {
	if len(buf) < 8 || buf[0] != binOpExecTypedInsert {
		return 0, 0, 0, false
	}
	nParams = int(binary.BigEndian.Uint16(buf[2:4]))
	stmtID = binary.BigEndian.Uint32(buf[4:8])
	if nParams < 1 || nParams > sqldriver.DirectInsertMaxParams {
		return 0, 0, 0, false
	}
	off := 8
	for i := range nParams {
		if off >= len(buf) {
			return 0, 0, 0, false
		}
		kind := buf[off]
		off++
		switch kind {
		case binTypedArgInt64:
			if off+8 > len(buf) {
				return 0, 0, 0, false
			}
			out.Args[i] = sqldriver.DirectInsertArg{
				IntVal: int64(binary.BigEndian.Uint64(buf[off : off+8])),
			}
			off += 8
		case binTypedArgText:
			if off+2 > len(buf) {
				return 0, 0, 0, false
			}
			tlen := int(binary.BigEndian.Uint16(buf[off : off+2]))
			off += 2
			if off+tlen > len(buf) {
				return 0, 0, 0, false
			}
			out.Args[i] = sqldriver.DirectInsertArg{
				TextVal: buf[off : off+tlen],
				IsText:  true,
			}
			off += tlen
		default:
			return 0, 0, 0, false
		}
	}
	return stmtID, nParams, off, true
}

func (s *session) handleBinaryTypedInsert() bool {
	// Read the 7-byte header after opcode (flags[1], nParams[2], stmtID[4]).
	hdr := &s.fusedFlusher.binHdr
	if _, err := io.ReadFull(s.r.br, hdr[:7]); err != nil {
		return false
	}
	nParams := int(binary.BigEndian.Uint16(hdr[1:3]))
	stmtID := binary.BigEndian.Uint32(hdr[3:7])
	if nParams < 1 || nParams > sqldriver.DirectInsertMaxParams {
		_ = s.writeBinaryError(binStatusBadProtocol, "invalid typed insert param count")
		return false
	}
	if int(stmtID) >= len(s.binaryStmts) || s.binaryStmts[stmtID] == nil {
		_ = s.writeBinaryError(binStatusError, "unknown statement id")
		return false
	}
	stmt := s.binaryStmts[stmtID]
	if stmt.runtime == nil || stmt.runtime.ReturnsRows() || stmt.runtime.Kind() != sqlast.KindInsert {
		_ = s.writeBinaryError(binStatusError, "statement does not support typed insert")
		return false
	}
	if !stmt.writesInOrder(nParams) {
		_ = s.writeBinaryError(binStatusError, "statement does not support typed insert")
		return false
	}
	// Decode first row's typed arguments into reusable scratch arena.
	insRows := &s.fusedFlusher.insRows
	argBuf := s.w.out[:0]
	for i := range nParams {
		var kb [1]byte
		if _, err := io.ReadFull(s.r.br, kb[:]); err != nil {
			return false
		}
		switch kb[0] {
		case binTypedArgInt64:
			var vb [8]byte
			if _, err := io.ReadFull(s.r.br, vb[:]); err != nil {
				return false
			}
			insRows[0].Args[i] = sqldriver.DirectInsertArg{
				IntVal: int64(binary.BigEndian.Uint64(vb[:])),
			}
		case binTypedArgText:
			var lb [2]byte
			if _, err := io.ReadFull(s.r.br, lb[:]); err != nil {
				return false
			}
			tlen := int(binary.BigEndian.Uint16(lb[:]))
			start := len(argBuf)
			if cap(argBuf)-start < tlen {
				grown := make([]byte, start, max(cap(argBuf)*2, start+tlen))
				copy(grown, argBuf)
				argBuf = grown
			}
			argBuf = argBuf[:start+tlen]
			if tlen > 0 {
				if _, err := io.ReadFull(s.r.br, argBuf[start:]); err != nil {
					return false
				}
			}
			insRows[0].Args[i] = sqldriver.DirectInsertArg{
				TextVal: argBuf[start : start+tlen],
				IsText:  true,
			}
		default:
			_ = s.writeBinaryError(binStatusBadProtocol, "invalid typed insert arg kind")
			return false
		}
	}
	s.w.out = argBuf

	// Coalesce up to pipeDMLMaxBatch-1 additional pipelined typed INSERT frames
	// already buffered in s.r.br for the exact same statement ID.
	k := 1
	discardBytes := 0
	if avail := s.r.br.Buffered(); avail >= 8 {
		if peek, err := s.r.br.Peek(avail); err == nil {
			off := 0
			for k < pipeDMLMaxBatch && off < len(peek) {
				sid, np, consumed, valid := decodeBinaryTypedInsertFrame(peek[off:], &insRows[k])
				if !valid || sid != stmtID || np != nParams {
					break
				}
				k++
				off += consumed
			}
			discardBytes = off
		}
	}
	handled := s.runWrites(stmt, k)
	s.w.out = s.w.out[:0]
	if discardBytes > 0 {
		_, _ = s.r.br.Discard(discardBytes)
	}
	if handled {
		return s.writeBinaryWrites(k)
	}
	for range k {
		if err := s.writeBinaryError(binStatusError, "typed insert declined"); err != nil {
			return false
		}
	}
	return true
}

// ExecTypedInsertPipeline writes len(rows) binOpExecTypedInsert frames in one
// Write call and reads all replies back, returning total inserted rows.
// Zero allocations warm.
func (c *BinaryClient) ExecTypedInsertPipeline(stmtID uint32, rows [][]BinaryInsertArg) (uint64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	buf := c.pipeTx[:0]
	for _, row := range rows {
		nParams := len(row)
		buf = append(buf, binOpExecTypedInsert, 0)
		buf = binary.BigEndian.AppendUint16(buf, uint16(nParams))
		buf = binary.BigEndian.AppendUint32(buf, stmtID)
		for i := range nParams {
			arg := &row[i]
			if arg.IsText {
				buf = append(buf, binTypedArgText)
				buf = binary.BigEndian.AppendUint16(buf, uint16(len(arg.TextVal)))
				buf = append(buf, arg.TextVal...)
			} else {
				buf = append(buf, binTypedArgInt64)
				buf = binary.BigEndian.AppendUint64(buf, uint64(arg.IntVal))
			}
		}
	}
	c.pipeTx = buf
	if _, err := c.conn.Write(buf); err != nil {
		return 0, err
	}
	var total uint64
	for range rows {
		rowsAffected, _, err := c.readOneReply(nil)
		if err != nil {
			return total, err
		}
		total += uint64(rowsAffected)
	}
	return total, nil
}

// Close sends binOpClose and closes the underlying connection.
func (c *BinaryClient) Close() error {
	_, _ = c.conn.Write([]byte{binOpClose})
	return c.conn.Close()
}
