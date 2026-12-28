package pgwire

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	copyTrueBytes  = []byte{'t'}
	copyFalseBytes = []byte{'f'}
)

func (s *session) executeCopyToStdout(cmd *copyCommand) error {
	ctx := s.operationContext()
	if cmd.table != "" {
		if checker, ok := s.sql.(BackendPrivilegeChecker); ok {
			if err := checker.CheckTablePrivilege(ctx, cmd.table, sqlast.PrivSelect); err != nil {
				return asPGError(err)
			}
		}
		if handled, err := s.executeCopyToStdoutDirect(cmd); handled || err != nil {
			return err
		}
		if lister, ok := s.sql.(interface {
			Views(context.Context) ([]sqldriver.ViewInfo, error)
		}); ok {
			if views, vErr := lister.Views(ctx); vErr == nil {
				for i := range views {
					if strings.EqualFold(views[i].Name, cmd.table) {
						return newError(sqlstateWrongObjectType,
							fmt.Sprintf("cannot copy from view %q", cmd.table)).
							withHint("Try the COPY (SELECT ...) TO variant.")
					}
				}
			}
		}
	}
	var selectSQL string
	if cmd.query != "" {
		selectSQL = cmd.query
	} else {
		var sqlBuf [256]byte
		selectSQL = string(appendCopySelectSQL(sqlBuf[:0], cmd.schema, cmd.table, cmd.columns))
	}

	stmt, err := s.sql.Prepare(ctx, selectSQL)
	if err != nil {
		return asPGError(err)
	}
	defer stmt.Close()

	var rows BackendRows
	if err := stmt.QueryInto(ctx, nil, &rows); err != nil {
		return asPGError(err)
	}
	defer rows.Close()

	colNames := stmt.Columns()
	var forceQuoteFlags []bool
	if len(cmd.forceQuote) > 0 {
		var fqErr error
		forceQuoteFlags, fqErr = resolveCopyForceFlags(colNames, cmd.forceQuote)
		if fqErr != nil {
			return fqErr
		}
	}
	var stackKinds [32]copyBinaryKind
	var colKinds []copyBinaryKind
	if len(colNames) <= len(stackKinds) {
		colKinds = stackKinds[:len(colNames)]
	} else {
		colKinds = make([]copyBinaryKind, len(colNames))
	}
	srcTable := cmd.table
	srcSchema := cmd.schema
	if srcTable == "" && cmd.query != "" {
		if sel, pErr := sqlast.Parse(cmd.query); pErr == nil && len(sel.From) == 1 && sel.From[0].Kind == sqlast.RelationTable {
			srcTable = sel.From[0].Name
		}
	}
	if srcTable != "" {
		tmpCmd := &copyCommand{schema: srcSchema, table: srcTable}
		if _, colMap, rErr := s.resolveCopyColumns(tmpCmd); rErr == nil {
			for i, name := range colNames {
				if info, ok := colMap.lookup(name); ok {
					colKinds[i] = resolveCopyBinaryKind(info)
				}
			}
		}
	}
	s.w.copyResponse(msgCopyOutResponse, cmd.wireFormat(), len(colNames))

	frame, cell := copyExportFrames.Get(0), copyExportCells.Get(0)
	buf := beginCopyDataFrame(*frame)
	cellScratch := *cell
	defer func() {
		*frame, *cell = buf, cellScratch
		copyExportFrames.Put(frame)
		copyExportCells.Put(cell)
	}()

	safe := cmd.exportSafeOptions()

	if cmd.format == copyFormatBinary {
		buf = appendCopyBinaryHeader(buf)
	} else if cmd.header {
		buf = appendCopyHeaderRow(buf, colNames, cmd)
		if len(buf) >= copyExportFrameBytes+5 {
			var fErr error
			buf, fErr = s.w.flushCopyDataFrame(buf)
			if fErr != nil {
				return fErr
			}
			buf = beginCopyDataFrame(buf)
		}
	}

	var count int64
	if cmd.format == copyFormatBinary {
		var fcBuf [2]byte
		binary.BigEndian.PutUint16(fcBuf[:], uint16(len(colNames)))
		for rows.Next() {
			if count&255 == 0 {
				if s.w.err != nil {
					return s.w.err
				}
				if s.takeCancel() {
					return s.queryCanceledError()
				}
			}
			buf = append(buf, fcBuf[:]...)
			for i := range colNames {
				var encErr error
				buf, cellScratch, encErr = appendCopyBinaryCell(buf, cellScratch, rows.Cell(i), colKinds[i])
				if encErr != nil {
					return encErr
				}
			}
			count++
			if len(buf) >= copyExportFrameBytes+5 {
				var fErr error
				buf, fErr = s.w.flushCopyDataFrame(buf)
				if fErr != nil {
					return fErr
				}
				buf = beginCopyDataFrame(buf)
			}
		}
		buf = appendCopyBinaryTrailer(buf)
	} else {
		delim := cmd.delimiter
		for rows.Next() {
			if count&255 == 0 {
				if s.w.err != nil {
					return s.w.err
				}
				if s.takeCancel() {
					return s.queryCanceledError()
				}
			}
			for i := range colNames {
				if i > 0 {
					buf = append(buf, delim)
				}
				if len(forceQuoteFlags) > 0 && forceQuoteFlags[i] {
					buf, cellScratch = appendCopyCellForceQuote(buf, cellScratch, rows.Cell(i), colKinds[i], cmd)
				} else {
					buf, cellScratch = appendCopyCellExportFast(buf, cellScratch, rows.Cell(i), colKinds[i], cmd, safe)
				}
			}
			buf = append(buf, '\n')
			count++
			if len(buf) >= copyExportFrameBytes+5 {
				var fErr error
				buf, fErr = s.w.flushCopyDataFrame(buf)
				if fErr != nil {
					return fErr
				}
				buf = beginCopyDataFrame(buf)
			}
		}
	}
	if err := rows.Close(); err != nil {
		_ = s.takeCancel()
		return s.backendError(err, selectSQL)
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	var fErr error
	buf, fErr = s.w.flushCopyDataFrame(buf)
	if fErr != nil {
		return fErr
	}
	s.w.copyDone()
	s.w.commandCompleteCopy(count)
	return nil
}

func appendCopyHeaderRow(dst []byte, colNames []string, cmd *copyCommand) []byte {
	for i, name := range colNames {
		if i > 0 {
			dst = append(dst, cmd.delimiter)
		}
		raw := byteview.Bytes(name)
		if cmd.format == copyFormatCSV {
			dst = appendCopyCSVFieldSWAR(dst, raw, cmd.delimiter, cmd.quote, cmd.escape, cmd.nullStr, false)
		} else {
			dst = appendCopyTextFieldSWAR(dst, raw, cmd.delimiter)
		}
	}
	return append(dst, '\n')
}

func appendCopyCell(dst, cellScratch []byte, cell query.Cell, cmd *copyCommand) ([]byte, []byte) {
	return appendCopyCellTyped(dst, cellScratch, cell, copyBinText, cmd)
}

func appendCopyCellTyped(dst, cellScratch []byte, cell query.Cell, kind copyBinaryKind, cmd *copyCommand) ([]byte, []byte) {
	if cell.IsNull() {
		return append(dst, cmd.nullStr...), cellScratch
	}
	var val []byte
	switch cell.Type() {
	case query.TypeString:
		val, _ = cell.TextBytes()
		if kind == copyBinTimestamp || kind == copyBinTimestamptz {
			if formatted, ok := appendTimestampText(cellScratch[:0], val, kind == copyBinTimestamptz); ok {
				cellScratch = formatted
				val = cellScratch
			}
		}
	case query.TypeBool:
		if b, _ := cell.Bool(); b {
			val = copyTrueBytes
		} else {
			val = copyFalseBytes
		}
	case query.TypeNumber:
		if iv, ok := cell.Int64(); ok {
			cellScratch = appendInt64Fast(cellScratch[:0], iv)
			val = cellScratch
			break
		}
		fallthrough
	default:
		if raw := cell.Payload(); raw != nil {
			val = raw
		} else {
			cellScratch = cell.AppendJSON(cellScratch[:0])
			val = cellScratch
		}
	}
	if cmd.format == copyFormatCSV {
		return appendCopyCSVFieldSWAR(dst, val, cmd.delimiter, cmd.quote, cmd.escape, cmd.nullStr, true), cellScratch
	}
	return appendCopyTextFieldSWAR(dst, val, cmd.delimiter), cellScratch
}

func appendCopyCellForceQuote(dst, cellScratch []byte, cell query.Cell, kind copyBinaryKind, cmd *copyCommand) ([]byte, []byte) {
	if cell.IsNull() {
		return append(dst, cmd.nullStr...), cellScratch
	}
	var val []byte
	switch cell.Type() {
	case query.TypeString:
		val, _ = cell.TextBytes()
		if kind == copyBinTimestamp || kind == copyBinTimestamptz {
			if formatted, ok := appendTimestampText(cellScratch[:0], val, kind == copyBinTimestamptz); ok {
				cellScratch = formatted
				val = cellScratch
			}
		}
	case query.TypeBool:
		if b, _ := cell.Bool(); b {
			val = copyTrueBytes
		} else {
			val = copyFalseBytes
		}
	case query.TypeNumber:
		if iv, ok := cell.Int64(); ok {
			cellScratch = appendInt64Fast(cellScratch[:0], iv)
			val = cellScratch
			break
		}
		fallthrough
	default:
		if raw := cell.Payload(); raw != nil {
			val = raw
		} else {
			cellScratch = cell.AppendJSON(cellScratch[:0])
			val = cellScratch
		}
	}
	dst = append(dst, cmd.quote)
	for _, b := range val {
		if b == cmd.quote {
			dst = append(dst, cmd.escape, cmd.quote)
		} else if cmd.escape != cmd.quote && b == cmd.escape {
			dst = append(dst, cmd.escape, cmd.escape)
		} else {
			dst = append(dst, b)
		}
	}
	return append(dst, cmd.quote), cellScratch
}
