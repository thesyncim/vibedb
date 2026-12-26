package shardservice

import (
	"encoding/binary"
	"errors"
	"io"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
	Response   ShardResponse
	Columns    []Column
	Records    [][]Cell
	Cells      []Cell
	rows       colwire.Rows
	decoder    colwire.Decoder
	cwptBuf    []byte
	RawColwire bool
	RawIsCWPT  bool
	RawStream  []byte
	RawRows    int
	RawColumns int
	RawLimits  colwire.DecodeLimits
}

// Reset clears pointer references in the workspace while retaining reasonable
// backing capacity for reuse.
func (ws *ResponseDecodeWorkspace) Reset() {
	if ws == nil {
		return
	}
	// A large result leaves no storage behind.
	if ws.rows.Len() > 1024 || ws.rows.Len()*ws.rows.Columns() > 8192 {
		ws.rows, ws.decoder, ws.cwptBuf = colwire.Rows{}, colwire.Decoder{}, nil
	} else {
		ws.rows.Reset(0)
		ws.decoder.Release()
		ws.cwptBuf = ws.cwptBuf[:0]
	}
	ws.Response = ShardResponse{}
	ws.RawColwire = false
	ws.RawIsCWPT = false
	ws.RawStream = nil
	ws.RawRows = 0
	ws.RawColumns = 0
	ws.RawLimits = colwire.DecodeLimits{}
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
		if err := d.resultRows(resp, len(resp.Columns), bounds, ws, true); err != nil {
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
			// Each row-batch column encodes at least a 4-byte name length and a
			// 4-byte TypeOID; reject impossible counts before allocating.
			if int64(nc)*8 > int64(len(d.b)) {
				return nil, errImpossibleCount
			}
			var columns []Column
			if ws != nil && cap(ws.Columns) >= nc {
				columns = ws.Columns[:nc]
			} else {
				columns = make([]Column, nc)
			}
			if ws != nil {
				ws.Columns = columns
			}
			for i := range columns {
				columns[i].Name = byteview.String(d.slice())
				columns[i].TypeOID = int32(d.u32())
			}
			resp.Columns = columns
		}
		if d.bad() {
			return nil, d.why
		}
		if err := d.resultRows(resp, nc, resultBounds{min(int(MaxRowBatchRows), int(MaxRowBatchCells)/nc), bounds.bytes}, ws, false); err != nil {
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
