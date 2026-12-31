package pgwire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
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

func (s *session) writeBinaryStatusErr(status byte, msg string, lenBytes int) error {
	maxMsg := 1024
	if lenBytes == 4 {
		maxMsg = 4096
	}
	if len(msg) > maxMsg {
		msg = msg[:maxMsg]
	}
	var hdr [5]byte
	hdr[0] = status
	if lenBytes == 2 {
		binary.BigEndian.PutUint16(hdr[1:3], uint16(len(msg)))
	} else {
		binary.BigEndian.PutUint32(hdr[1:5], uint32(len(msg)))
	}
	if _, err := s.conn.Write(hdr[:1+lenBytes]); err != nil {
		return err
	}
	if len(msg) > 0 {
		_, err := io.WriteString(s.conn, msg)
		return err
	}
	return nil
}

func (s *session) writeBinaryHandshakeErr(status byte, msg string) {
	_ = s.writeBinaryStatusErr(status, msg, 2)
}

func (s *session) readBinaryName(dst *[binMaxNameBytes]byte, allowEmpty bool, errMsg string) (int, error) {
	var lenBuf [2]byte
	if _, err := io.ReadFull(s.r.br, lenBuf[:]); err != nil {
		return 0, err
	}
	n := int(binary.BigEndian.Uint16(lenBuf[:]))
	if (!allowEmpty && n == 0) || n > binMaxNameBytes {
		s.writeBinaryHandshakeErr(binStatusBadProtocol, errMsg)
		return 0, ErrBinaryWireProtocol
	}
	if n > 0 {
		if _, err := io.ReadFull(s.r.br, dst[:n]); err != nil {
			return 0, err
		}
	}
	return n, nil
}

func (s *session) binaryStartup() error {
	var userBuf, dbBuf [binMaxNameBytes]byte
	userLen, err := s.readBinaryName(&userBuf, false, "invalid user length")
	if err != nil {
		return err
	}
	dbLen, err := s.readBinaryName(&dbBuf, true, "invalid database length")
	if err != nil {
		return err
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
	return s.writeBinaryStatusErr(status, msg, 4)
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

func decodeBinaryInt64Header(frame []byte) (flags byte, nParams int, stmtID uint32, params [2]int64, step int, ok bool) {
	if len(frame) < binExecReq1Len || frame[0] != binOpExecInt64 {
		return 0, 0, 0, params, 0, false
	}
	flags = frame[1]
	nParams = int(binary.BigEndian.Uint16(frame[2:4]))
	stmtID = binary.BigEndian.Uint32(frame[4:8])
	if nParams > 2 {
		return 0, 0, 0, params, 0, false
	}
	step = binExecReq1Len
	params[0] = int64(binary.BigEndian.Uint64(frame[8:16]))
	if nParams == 2 {
		if len(frame) < binExecReq2Len {
			return 0, 0, 0, params, 0, false
		}
		step = binExecReq2Len
		params[1] = int64(binary.BigEndian.Uint64(frame[16:24]))
	}
	return flags, nParams, stmtID, params, step, true
}

func scanBinaryInt64DMLBatch(
	data []byte,
	flags byte,
	nParams int,
	stmtID uint32,
	firstParams [2]int64,
	paramsBuf *[pipeDMLMaxBatch][2]int64,
	startOff int,
) (k, off int) {
	paramsBuf[0] = firstParams
	k = 1
	off = startOff
	for k < pipeDMLMaxBatch {
		fFlags, fParams, fStmtID, opParams, step, ok := decodeBinaryInt64Header(data[off:])
		if !ok || fFlags != flags || fParams != nParams || fStmtID != stmtID {
			break
		}
		paramsBuf[k] = opParams
		k++
		off += step
	}
	return k, off
}

func scanBinaryTypedInsertBatch(
	data []byte,
	stmtID uint32,
	nParams int,
	insRows *[pipeDMLMaxBatch]sqldriver.DirectInsertRow,
	startOff int,
) (k, off int) {
	k = 1
	off = startOff
	for k < pipeDMLMaxBatch && off < len(data) {
		sid, np, consumed, valid := decodeBinaryTypedInsertFrame(data[off:], &insRows[k])
		if !valid || sid != stmtID || np != nParams {
			break
		}
		k++
		off += consumed
	}
	return k, off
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
	k, off := scanBinaryInt64DMLBatch(peek, flags, nParams, stmtID, firstParams, &s.fusedFlusher.dmlParams, 0)
	if k < 2 {
		return false, true
	}
	if !s.runWrites(stmt, k) {
		return false, true
	}
	_, _ = s.r.br.Discard(off)
	return true, s.writeBinaryWrites(k)
}

func putBinaryReplyHdr(buf []byte, off int, rows uint32) {
	buf[off] = binStatusOK
	binary.BigEndian.PutUint32(buf[off+1:off+5], rows)
	binary.BigEndian.PutUint32(buf[off+5:off+9], uint32(len(buf)-off-binReplyHdrLen))
}

func bindBinaryInt64Args(stmt *prepared, params [2]int64, nParams int, argsBuf *[16]any) ([]any, byte, string) {
	if stmt.paramOrder != nil {
		if len(stmt.paramOrder) > len(argsBuf) {
			return nil, binStatusBadProtocol, "too many bound parameter references"
		}
		args := argsBuf[:len(stmt.paramOrder)]
		for i, ord := range stmt.paramOrder {
			if ord < 1 || ord > nParams {
				return nil, binStatusBadProtocol, "parameter ordinal out of range"
			}
			args[i] = params[ord-1]
		}
		return args, 0, ""
	}
	args := argsBuf[:nParams]
	for i := range nParams {
		args[i] = params[i]
	}
	return args, 0, ""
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
		args, errStatus, errMsg := bindBinaryInt64Args(stmt, params, nParams, &argsBuf)
		if errMsg != "" {
			_ = s.writeBinaryError(errStatus, errMsg)
			return true
		}
		res, err := stmt.runtime.Exec(s.operationContext(), args)
		if err != nil {
			_ = s.writeBinaryError(binStatusError, err.Error())
			return true
		}
		var out [binReplyHdrLen]byte
		putBinaryReplyHdr(out[:], 0, uint32(res.RowsAffected))
		_, werr := s.conn.Write(out[:])
		return werr == nil
	}

	// Select: try direct path first.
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
			putBinaryReplyHdr(written, 0, uint32(rows))
			_, werr := s.conn.Write(written)
			s.w.out = written[:0]
			return werr == nil
		}
	}

	// General cursor fallback.
	var argsBuf [16]any
	args, errStatus, errMsg := bindBinaryInt64Args(stmt, params, nParams, &argsBuf)
	if errMsg != "" {
		_ = s.writeBinaryError(errStatus, errMsg)
		return true
	}
	var br BackendRows
	if err := stmt.runtime.QueryInto(s.operationContext(), args, &br); err != nil {
		_ = s.writeBinaryError(binStatusError, err.Error())
		return true
	}
	defer br.Close()
	s.rows.reset(stmt.cols, fmts)
	defer s.rows.release()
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
		for at := 0; at < n; {
			var next int
			out, next, err = s.rows.appendRows(out, at, n, maxMessageBody)
			if err != nil {
				s.w.out = out[:0]
				_ = s.writeBinaryError(binStatusError, err.Error())
				return true
			}
			if next == at {
				s.w.out = out[:0]
				_ = s.writeBinaryError(binStatusError, "binary wire response exceeds maximum message size")
				return true
			}
			rowCount += uint32(next - at)
			at = next
		}
	}
	putBinaryReplyHdr(out, 0, rowCount)
	_, werr := s.conn.Write(out)
	s.w.out = out[:0]
	return werr == nil
}

// drainBinaryInlineFrames executes consecutive complete VDB1 binOpExecInt64
// read-only SELECT frames directly on the reactor goroutine into dst, hoisting
// session idle checks, operation context, and repeated stmtID metadata across
// pipelined batches.
func (s *session) drainBinaryInlineFrames(in, dst []byte) ([]byte, int) {
	return s.execBinaryInlineFrames(in, dst, pipeDMLMaxBatch)
}

func (s *session) execBinaryInlineFrames(in, dst []byte, maxFrames int) ([]byte, int) {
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
	for frames := 0; frames < maxFrames && len(in)-pos >= binExecReq1Len; frames++ {
		flags, nParams, stmtID, params, step, ok := decodeBinaryInt64Header(in[pos:])
		if !ok || stmtID >= nStmts {
			break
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
		putBinaryReplyHdr(written, baseLen, uint32(rows))
		dst = written
		pos += step
	}
	return dst, pos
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
		flags, nParams, stmtID, firstParams, reqLen, ok := decodeBinaryInt64Header(data)
		if !ok || int(stmtID) >= len(s.binaryStmts) || s.binaryStmts[stmtID] == nil {
			return 0, false, true
		}
		stmt := s.binaryStmts[stmtID]
		if stmt.runtime == nil || stmt.runtime.ReturnsRows() {
			return 0, false, true
		}
		if !stmt.writesInOrder(nParams) || stmt.runtime.Kind() == sqlast.KindInsert {
			return 0, false, true
		}
		k, off := scanBinaryInt64DMLBatch(data, flags, nParams, stmtID, firstParams, &s.fusedFlusher.dmlParams, reqLen)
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
		k, off := scanBinaryTypedInsertBatch(data, stmtID, nParams, insRows, off)
		if !s.runWrites(stmt, k) {
			return 0, false, true
		}
		return off, true, s.writeBinaryWrites(k)

	default:
		return 0, false, true
	}
}

func growDst(dst []byte, need int) ([]byte, int) {
	start := len(dst)
	dst = slices.Grow(dst, need)
	return dst[:start+need], start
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
			var start int
			argBuf, start = growDst(argBuf, tlen)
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
			k, discardBytes = scanBinaryTypedInsertBatch(peek, stmtID, nParams, insRows, 0)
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
