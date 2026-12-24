package gateway

import (
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// ClusterCopyDiagnosticError wraps a COPY decoding or constraint failure with
// PostgreSQL's exact `COPY <table>, line N` location context.
type ClusterCopyDiagnosticError struct {
	Table string
	Line  int64
	Err   error
}

func (e *ClusterCopyDiagnosticError) Error() string {
	return fmt.Sprintf("COPY %s, line %d: %v", e.Table, e.Line, e.Err)
}

func (e *ClusterCopyDiagnosticError) Unwrap() error { return e.Err }

// Where returns the PostgreSQL ErrorResponse 'W' (Where) field string.
func (e *ClusterCopyDiagnosticError) Where() string {
	return fmt.Sprintf("COPY %s, line %d", e.Table, e.Line)
}

// ClusterCopyColumnarDecoder wraps pgwire.CopyColumnarStage SWAR decoding for
// distributed gateway COPY FROM STDIN (TEXT, CSV, BINARY) while tracking exact
// table/line diagnostics for atomic rollback reporting.
//
// Integration note: pgwire/copy.go currently dispatches CopyColumnarStage only
// when s.sql implements BeginCopyBulk(...) (*sqldriver.CopyBulkWriter, bool, error)
// for single-node local sessions. Once pgwire exposes a cluster columnar COPY
// consumer seam, postgresSession can attach ClusterCopyColumnarDecoder directly
// without changing this decoder's API or semantics.
type ClusterCopyColumnarDecoder struct {
	table      string
	stage      *pgwire.CopyColumnarStage
	lineOffset int64
	headerSkip bool
}

// CopyStageSpecsForSQLTypes maps declared SQL column types to their matching
// pgwire.CopyStageColumnSpec definitions. Returns (nil, false) when any column
// type falls outside the SWAR columnar staging formats.
func CopyStageSpecsForSQLTypes(types []sqlast.SQLType) ([]pgwire.CopyStageColumnSpec, bool) {
	if len(types) == 0 {
		return nil, false
	}
	specs := make([]pgwire.CopyStageColumnSpec, len(types))
	for i, t := range types {
		switch t {
		case sqlast.SQLTypeBool:
			specs[i] = pgwire.CopyStageColBool()
		case sqlast.SQLTypeInt2:
			specs[i] = pgwire.CopyStageColInt64(16)
		case sqlast.SQLTypeInt4:
			specs[i] = pgwire.CopyStageColInt64(32)
		case sqlast.SQLTypeInt8:
			specs[i] = pgwire.CopyStageColInt64(64)
		case sqlast.SQLTypeFloat4:
			specs[i] = pgwire.CopyStageColFloat32()
		case sqlast.SQLTypeFloat8:
			specs[i] = pgwire.CopyStageColFloat64()
		case sqlast.SQLTypeText:
			specs[i] = pgwire.CopyStageColText()
		case sqlast.SQLTypeBytea:
			specs[i] = pgwire.CopyStageColBytea()
		case sqlast.SQLTypeUUID:
			specs[i] = pgwire.CopyStageColUUID()
		case sqlast.SQLTypeDate:
			specs[i] = pgwire.CopyStageColDate()
		case sqlast.SQLTypeTimestamp:
			specs[i] = pgwire.CopyStageColTimestamp()
		case sqlast.SQLTypeTimestampTZ:
			specs[i] = pgwire.CopyStageColTimestamptz()
		case sqlast.SQLTypeJSON:
			specs[i] = pgwire.CopyStageColJSON()
		case sqlast.SQLTypeJSONB:
			specs[i] = pgwire.CopyStageColJSONB()
		default:
			return nil, false
		}
	}
	return specs, true
}

// NewClusterCopyColumnarDecoder constructs a reusable SWAR columnar COPY
// decoder for table. Returns (nil, nil) if any column type is not supported
// by pgwire.CopyColumnarStage.
func NewClusterCopyColumnarDecoder(
	table string,
	colTypes []sqlast.SQLType,
	opts pgwire.CopyStageOptions,
) (*ClusterCopyColumnarDecoder, error) {
	specs, ok := CopyStageSpecsForSQLTypes(colTypes)
	if !ok {
		return nil, nil
	}
	stage, err := pgwire.NewCopyColumnarStage(specs, opts)
	if err != nil {
		return nil, err
	}
	headerSkip := opts.Header && opts.Format != pgwire.CopyStageBinary
	var lineOff int64
	if headerSkip {
		lineOff = 1
	}
	return &ClusterCopyColumnarDecoder{
		table:      table,
		stage:      stage,
		lineOffset: lineOff,
		headerSkip: headerSkip,
	}, nil
}

// Reset prepares the decoder for another COPY stream while retaining all slabs.
func (d *ClusterCopyColumnarDecoder) Reset() {
	if d == nil || d.stage == nil {
		return
	}
	d.stage.Reset()
}

// RowsDecoded returns total rows decoded across all flushed batches.
func (d *ClusterCopyColumnarDecoder) RowsDecoded() int64 {
	if d == nil || d.stage == nil {
		return 0
	}
	return d.stage.RowsDecoded()
}

// LineForBatchRow returns the 1-based input line number for rowIdx inside the
// current batch (accounting for an optional CSV/TEXT header line).
func (d *ClusterCopyColumnarDecoder) LineForBatchRow(rowIdx int) int64 {
	return d.lineOffset + d.stage.RowsDecoded() + int64(rowIdx) + 1
}

// Feed decodes chunk through the SWAR columnar stage, invoking onBatch for each
// full column-major batch. Any error is tagged with the exact COPY line number.
func (d *ClusterCopyColumnarDecoder) Feed(
	chunk []byte,
	onBatch func(cols []pgwire.CopyColumnSlab, rows int) error,
) error {
	if err := d.stage.Feed(chunk, onBatch); err != nil {
		return d.wrapErr(err)
	}
	return nil
}

// Finish flushes any trailing partial batch and validates EOF framing.
func (d *ClusterCopyColumnarDecoder) Finish(
	onBatch func(cols []pgwire.CopyColumnSlab, rows int) error,
) error {
	if err := d.stage.Finish(onBatch); err != nil {
		return d.wrapErr(err)
	}
	return nil
}

func (d *ClusterCopyColumnarDecoder) wrapErr(err error) error {
	if _, already := err.(*ClusterCopyDiagnosticError); already {
		return err
	}
	line := parseCopyStageLine(err.Error())
	if line <= 0 {
		line = d.lineOffset + d.stage.RowsDecoded() + 1
	}
	return &ClusterCopyDiagnosticError{
		Table: d.table,
		Line:  line,
		Err:   err,
	}
}

func parseCopyStageLine(msg string) int64 {
	const marker = "at line "
	idx := strings.Index(msg, marker)
	if idx < 0 {
		return 0
	}
	s := msg[idx+len(marker):]
	var n int64
	var digits int
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			break
		}
		n = n*10 + int64(c-'0')
		digits++
	}
	if digits == 0 {
		return 0
	}
	return n
}
