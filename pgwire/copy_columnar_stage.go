package pgwire

import (
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/pgcopy"
)

// CopyStageBatchRows is the default row capacity per column-major slab emitted
// by CopyColumnarStage.
const CopyStageBatchRows = pgcopy.DefaultBatchRows

// CopyStageFormat selects the PostgreSQL COPY wire encoding decoded by
// CopyColumnarStage.
type CopyStageFormat = pgcopy.Format

const (
	CopyStageText   = pgcopy.FormatText
	CopyStageCSV    = pgcopy.FormatCSV
	CopyStageBinary = pgcopy.FormatBinary
)

// CopyStageColumnKind identifies the physical slab layout for one column.
type CopyStageColumnKind = pgcopy.ColumnKind

const (
	CopyStageInt64   = pgcopy.ColInt64
	CopyStageFloat64 = pgcopy.ColFloat64
	CopyStageBool    = pgcopy.ColBool
	CopyStageBytes   = pgcopy.ColBytes
)

// CopyStageColumnSpec describes the typed column slab and binary wire decoding
// rule for one COPY target column.
type CopyStageColumnSpec = pgcopy.ColumnSpec

func CopyStageColInt64(bits uint8) CopyStageColumnSpec { return pgcopy.SpecInt(bits) }
func CopyStageColFloat64() CopyStageColumnSpec         { return pgcopy.SpecFloat64() }
func CopyStageColFloat32() CopyStageColumnSpec         { return pgcopy.SpecFloat32() }
func CopyStageColFloatAny() CopyStageColumnSpec        { return pgcopy.SpecFloatAny() }
func CopyStageColBool() CopyStageColumnSpec            { return pgcopy.SpecBool() }
func CopyStageColText() CopyStageColumnSpec            { return pgcopy.SpecText() }
func CopyStageColBytea() CopyStageColumnSpec           { return pgcopy.SpecBytea() }
func CopyStageColUUID() CopyStageColumnSpec            { return pgcopy.SpecUUID() }
func CopyStageColDate() CopyStageColumnSpec            { return pgcopy.SpecDate() }
func CopyStageColTimestamp() CopyStageColumnSpec       { return pgcopy.SpecTimestamp() }
func CopyStageColTimestamptz() CopyStageColumnSpec     { return pgcopy.SpecTimestamptz() }
func CopyStageColJSON() CopyStageColumnSpec            { return pgcopy.SpecJSON() }
func CopyStageColJSONB() CopyStageColumnSpec           { return pgcopy.SpecJSONB() }

// CopyStageOptions configures CopyColumnarStage decoding.
type CopyStageOptions struct {
	Format    CopyStageFormat
	Delimiter byte   // default '\t' for TEXT, ',' for CSV
	Quote     byte   // default '"' for CSV
	Escape    byte   // default '"' for CSV
	NullStr   string // default `\N` for TEXT, "" for CSV
	NullSet   bool   // distinguishes explicit empty NullStr from default
	Header    bool
	BatchRows int // default CopyStageBatchRows
}

// CopyColumnSlab holds one column's values for up to BatchRows rows in
// contiguous column-major layout.
type CopyColumnSlab = pgcopy.ColumnSlab

// CopyColumnarStage wraps pgcopy.ColumnarStage with vibejson validation and
// pgwire SQLSTATE error mapping.
type CopyColumnarStage struct {
	inner     *pgcopy.ColumnarStage
	specs     []CopyStageColumnSpec
	opts      CopyStageOptions
	batchRows int
}

func (opts *CopyStageOptions) setDefaults() {
	if opts.BatchRows <= 0 {
		opts.BatchRows = CopyStageBatchRows
	}
	if opts.Format != CopyStageBinary {
		if opts.Delimiter == 0 {
			if opts.Format == CopyStageCSV {
				opts.Delimiter = ','
			} else {
				opts.Delimiter = '\t'
			}
		}
		if opts.Format == CopyStageCSV {
			if opts.Quote == 0 {
				opts.Quote = '"'
			}
			if opts.Escape == 0 {
				opts.Escape = opts.Quote
			}
		}
		if !opts.NullSet {
			if opts.Format == CopyStageText {
				opts.NullStr = `\N`
			} else {
				opts.NullStr = ""
			}
		}
	}
}

// NewCopyColumnarStage allocates a reusable columnar COPY staging decoder.
func NewCopyColumnarStage(specs []CopyStageColumnSpec, opts CopyStageOptions) (*CopyColumnarStage, error) {
	opts.setDefaults()
	inner, err := pgcopy.NewColumnarStage(specs, pgcopy.StageOptions{
		Format:       opts.Format,
		Delimiter:    opts.Delimiter,
		Quote:        opts.Quote,
		Escape:       opts.Escape,
		NullStr:      opts.NullStr,
		NullSet:      opts.NullSet,
		Header:       opts.Header,
		BatchRows:    opts.BatchRows,
		ValidateJSON: vibejson.Valid,
	})
	if err != nil {
		return nil, mapPGProtoError(err)
	}
	copied := make([]CopyStageColumnSpec, len(specs))
	copy(copied, specs)
	return &CopyColumnarStage{
		inner:     inner,
		specs:     copied,
		opts:      opts,
		batchRows: opts.BatchRows,
	}, nil
}

func (s *CopyColumnarStage) Feed(chunk []byte, onBatch func(cols []CopyColumnSlab, rows int) error) error {
	if err := s.inner.Feed(chunk, onBatch); err != nil {
		return mapPGProtoError(err)
	}
	return nil
}

func (s *CopyColumnarStage) Finish(onBatch func(cols []CopyColumnSlab, rows int) error) error {
	if err := s.inner.Finish(onBatch); err != nil {
		return mapPGProtoError(err)
	}
	return nil
}

func (s *CopyColumnarStage) Reset() {
	s.inner.Reset()
}

func (s *CopyColumnarStage) RowsDecoded() int64 {
	return s.inner.RowsDecoded()
}
