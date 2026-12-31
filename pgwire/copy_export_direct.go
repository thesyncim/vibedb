package pgwire

import (
	"context"
	"encoding/binary"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// BackendCopyDirectExporter is optionally implemented by backends (such as
// embedded sql/driver.Session) that can stream a plain table directly from
// compressed column blocks into 128 KiB PostgreSQL CopyData frames.
type BackendCopyDirectExporter interface {
	ExportCopyDirect(
		ctx context.Context,
		opts sqldriver.CopyExportOptions,
		begin func(numCols int, binary bool) error,
		flushFrame func(frame []byte) error,
	) (rows int64, handled bool, err error)
}

func (s *session) checkCopyExportWritable() error {
	if s.w.err != nil {
		return s.w.err
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	return nil
}

func (s *session) executeCopyToStdoutDirect(cmd *copyCommand) (bool, error) {
	if cmd.query != "" || cmd.table == "" || len(cmd.forceQuote) > 0 {
		return false, nil
	}
	exporter, ok := s.sql.(BackendCopyDirectExporter)
	if !ok {
		return false, nil
	}
	var fmtKind sqldriver.CopyExportFormat
	switch cmd.format {
	case copyFormatCSV:
		fmtKind = sqldriver.CopyExportCSV
	case copyFormatBinary:
		fmtKind = sqldriver.CopyExportBinary
	default:
		fmtKind = sqldriver.CopyExportText
	}
	opts := sqldriver.CopyExportOptions{
		Table:   cmd.table,
		Columns: cmd.columns,
		Format:  fmtKind,
		Delim:   cmd.delimiter,
		Quote:   cmd.quote,
		Escape:  cmd.escape,
		NullStr: cmd.nullStr,
		Header:  cmd.header,
	}
	ctx := s.operationContext()
	begin := func(numCols int, isBinary bool) error {
		wireFormat := byte(formatText)
		if isBinary {
			wireFormat = byte(formatBinary)
		}
		s.w.copyResponse(msgCopyOutResponse, wireFormat, numCols)
		return s.w.flush()
	}
	flushFrame := func(frame []byte) error {
		if err := s.checkCopyExportWritable(); err != nil {
			return err
		}
		frame[0] = msgCopyData
		binary.BigEndian.PutUint32(frame[1:5], uint32(len(frame)-1))
		return s.w.writeRaw(frame)
	}
	rows, handled, err := exporter.ExportCopyDirect(ctx, opts, begin, flushFrame)
	if !handled {
		return false, nil
	}
	if err != nil {
		return true, asPGError(err)
	}
	if err := s.checkCopyExportWritable(); err != nil {
		return true, err
	}
	s.w.copyDone()
	s.w.commandCompleteCopy(rows)
	return true, nil
}
