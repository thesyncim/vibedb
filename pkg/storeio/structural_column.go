package storeio

import (
	"errors"
	"net/netip"

	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/structuralfsst"
)

// StructuralKind identifies the lossless binary representation chosen for a
// string column.
type StructuralKind = structural.StructuralKind

const (
	StructuralRaw       = structural.StructuralRaw
	StructuralTimestamp = structural.StructuralTimestamp
	StructuralUUID      = structural.StructuralUUID
	StructuralIP        = structural.StructuralIP
	StructuralFSST      = structural.StructuralFSST
	StructuralALP       = structural.StructuralALP
	StructuralVRT1      = structural.StructuralVRT1
)

const (
	structuralMagic0          = structural.Magic0
	structuralMagic1          = structural.Magic1
	structuralVersion         = structural.Version
	structuralHdrLen          = structural.HeaderLen
	structuralOffsetBlockRows = structural.OffsetBlockRows
	structuralMaxRows         = structural.MaxRows
)

var (
	ErrStructuralCorrupt       = structural.ErrStructuralCorrupt
	ErrStructuralRowOutOfRange = structural.ErrStructuralRowOutOfRange
	ErrStructuralWrongKind     = structural.ErrStructuralWrongKind
)

func mapStructuralErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, structural.ErrStructuralCorrupt):
		return ErrStructuralCorrupt
	case errors.Is(err, structural.ErrStructuralRowOutOfRange):
		return ErrStructuralRowOutOfRange
	case errors.Is(err, structural.ErrStructuralWrongKind):
		return ErrStructuralWrongKind
	default:
		return err
	}
}

func hasStructuralHeader(src []byte) bool {
	return structural.HasHeader(src)
}

// StructuralColumn wraps github.com/thesyncim/vibecodec/structural.StructuralColumn
// while exposing the lightweight metadata fields read directly by storeio's
// zero-alloc predicate pushdown and column_block_text.go fast paths.
type StructuralColumn struct {
	inner   structural.StructuralColumn
	kind    StructuralKind
	tsWidth uint8
	tsSep   byte
	tsFrac  uint8
	ipSize  uint8
	rows    int
	raw     []byte

	// Timestamp metadata.
	tsBase     int64
	tsScale    int64
	tsSuffix   []byte
	tsData     []byte
	tsMinDelta uint64
	tsMaxDelta uint64

	// UUID metadata.
	uuidData []byte

	// IP metadata.
	ipData []byte

	// ALP exact JSON decimal metadata.
	alp ALPView

	// Raw / FSST metadata.
	rawOff  rawOffsetIndex
	rawData []byte
	fsst    fsstDecoder
}

func (c *StructuralColumn) Kind() StructuralKind { return c.kind }
func (c *StructuralColumn) Len() int             { return c.rows }

// StructuralScratch holds reusable scratch buffers for zero-alloc encoding and
// decoding backed by github.com/thesyncim/vibecodec/structural.
type StructuralScratch struct {
	inner structural.StructuralScratch
	fsst  fsstScratch
	alp   ALPScratch
	// Retained because compact_stream_codec.go and compact_primary_vrt1.go
	// reset or reuse these fields directly across probes.
	candBuf    []byte
	rawBuf     []byte
	tsValues   []int64
	uuidRaws   []byte
	uuidBits   []byte
	ipRaws     []byte
	decodeEnds []int
}

func EncodeStructuralStrings(dst []byte, rows [][]byte) ([]byte, StructuralKind) {
	return structural.EncodeStructuralStrings(dst, rows)
}

func EncodeStructuralStringsInto(dst []byte, rows [][]byte, scratch *StructuralScratch) ([]byte, StructuralKind) {
	if scratch == nil {
		return structural.EncodeStructuralStringsInto(dst, rows, nil)
	}
	return structural.EncodeStructuralStringsInto(dst, rows, &scratch.inner)
}

func encodeStructuralBestInto(dst []byte, rows [][]byte, limit int, scratch *StructuralScratch) ([]byte, StructuralKind) {
	if scratch == nil {
		return structural.EncodeBestInto(dst, rows, limit, nil)
	}
	return structural.EncodeBestInto(dst, rows, limit, &scratch.inner)
}

func DecodeStructuralColumn(src []byte) (*StructuralColumn, error) {
	c := new(StructuralColumn)
	if err := DecodeStructuralColumnInto(c, src); err != nil {
		return nil, err
	}
	return c, nil
}

func DecodeStructuralColumnInto(dst *StructuralColumn, src []byte) error {
	return dst.open(src, true)
}

func (c *StructuralColumn) open(src []byte, validate bool) error {
	if c == nil {
		return ErrStructuralCorrupt
	}
	c.resetMetadata()
	var err error
	if validate {
		err = structural.DecodeStructuralColumnInto(&c.inner, src)
	} else {
		err = structural.DecodeStructuralColumnAdmittedInto(&c.inner, src)
	}
	if err != nil {
		return mapStructuralErr(err)
	}
	c.kind = c.inner.Kind()
	c.rows = c.inner.Len()
	c.raw = c.inner.Raw()
	switch c.kind {
	case StructuralRaw:
		off := c.inner.RawOffsets()
		c.rawOff = rawOffsetIndex{
			lenWidth: off.LenWidth(),
			rows:     off.Rows(),
			bases:    off.Bases(),
			lens:     off.Lens(),
		}
		c.rawData = c.inner.RawData()
	case StructuralTimestamp:
		c.tsBase = c.inner.TimestampBase()
		c.tsScale = c.inner.TimestampScale()
		c.tsWidth = c.inner.TimestampWidth()
		c.tsSep = c.inner.TimestampSep()
		c.tsFrac = c.inner.TimestampFrac()
		c.tsSuffix = c.inner.TimestampSuffix()
		c.tsData = c.inner.TimestampData()
		c.tsMinDelta = c.inner.TimestampMinDelta()
		c.tsMaxDelta = c.inner.TimestampMaxDelta()
	case StructuralUUID:
		c.uuidData = c.inner.UUIDData()
	case StructuralIP:
		c.ipSize = c.inner.IPSize()
		c.ipData = c.inner.IPData()
	case StructuralFSST:
		dec := c.inner.FSST()
		c.fsst.symCnt = dec.SymCount()
		c.fsst.syms = *dec.Syms()
		c.fsst.lens = *dec.Lens()
		c.fsst.offsets = fromFSSTOffsets(dec.Offsets())
		c.fsst.data = dec.Data()
	case StructuralALP:
		rest, alpErr := OpenALP(c.raw[structuralHdrLen:], &c.alp)
		if alpErr != nil || len(rest) != 0 || c.alp.Rows() != c.rows ||
			(c.alp.mode != ALPModeDecimalFOR && c.alp.mode != ALPModeDecimalDelta) {
			c.resetMetadata()
			return ErrStructuralCorrupt
		}
	case StructuralVRT1:
		// Decoded directly via c.inner.
	default:
		c.resetMetadata()
		return ErrStructuralCorrupt
	}
	return nil
}

func (c *StructuralColumn) resetMetadata() {
	c.inner = structural.StructuralColumn{}
	c.kind = 0
	c.rows = 0
	c.raw = nil
	c.rawOff = rawOffsetIndex{}
	c.rawData = nil
	c.tsBase = 0
	c.tsScale = 0
	c.tsWidth = 0
	c.tsSep = 0
	c.tsFrac = 0
	c.tsSuffix = nil
	c.tsData = nil
	c.tsMinDelta = 0
	c.tsMaxDelta = 0
	c.uuidData = nil
	c.ipSize = 0
	c.ipData = nil
	c.fsst.symCnt = 0
	c.fsst.offsets = rawOffsetIndex{}
	c.fsst.data = nil
	c.alp = ALPView{}
}

func (c *StructuralColumn) rowLen(row int) (int, bool) {
	return c.inner.RowLen(row)
}

func (c *StructuralColumn) DecodeRow(dst []byte, row int) ([]byte, error) {
	out, err := c.inner.DecodeRow(dst, row)
	return out, mapStructuralErr(err)
}

func (c *StructuralColumn) DecodeAll(dst []byte, out [][]byte) ([]byte, [][]byte, error) {
	b, rows, err := c.inner.DecodeAll(dst, out)
	return b, rows, mapStructuralErr(err)
}

func (c *StructuralColumn) DecodeAllInto(dst []byte, out [][]byte, scratch *StructuralScratch) ([]byte, [][]byte, error) {
	var stSc *structural.StructuralScratch
	if scratch != nil {
		stSc = &scratch.inner
	}
	b, rows, err := c.inner.DecodeAllInto(dst, out, stSc)
	return b, rows, mapStructuralErr(err)
}

func appendStructuralHeader(dst []byte, kind StructuralKind, rows int) []byte {
	return structural.AppendHeader(dst, kind, rows)
}

func tryEncodeALP(dst []byte, rows [][]byte, sc *ALPScratch) ([]byte, bool) {
	return structural.TryEncodeALP(dst, rows, sc)
}

// rawOffsetIndex encodes per-row byte lengths using 16-row uint32 checkpoints
// plus uniform 1-, 2-, or 4-byte row lengths.
type rawOffsetIndex struct {
	lenWidth uint8
	rows     int
	bases    []byte
	lens     []byte
}

func encodeRawOffsetsFromLens(dst []byte, lens []int) []byte {
	return structural.EncodeRawOffsetsFromLens(dst, lens)
}

func parseRawOffsets(src []byte, rows int) (rawOffsetIndex, []byte, error) {
	idx, rest, err := structural.ParseRawOffsets(src, rows)
	if err != nil {
		return rawOffsetIndex{}, nil, mapStructuralErr(err)
	}
	return rawOffsetIndex{
		lenWidth: idx.LenWidth(),
		rows:     idx.Rows(),
		bases:    idx.Bases(),
		lens:     idx.Lens(),
	}, rest, nil
}

func (idx rawOffsetIndex) rowSpan(row, dataLen int) (int, int, error) {
	block := row / structuralOffsetBlockRows
	startInBlock := block * structuralOffsetBlockRows
	off := uint64(idx.bases[block*4]) |
		uint64(idx.bases[block*4+1])<<8 |
		uint64(idx.bases[block*4+2])<<16 |
		uint64(idx.bases[block*4+3])<<24
	var rlen uint64
	switch idx.lenWidth {
	case 1:
		for i := startInBlock; i < row; i++ {
			off += uint64(idx.lens[i])
		}
		rlen = uint64(idx.lens[row])
	case 2:
		for i := startInBlock; i < row; i++ {
			off += uint64(idx.lens[i*2]) | uint64(idx.lens[i*2+1])<<8
		}
		rlen = uint64(idx.lens[row*2]) | uint64(idx.lens[row*2+1])<<8
	case 4:
		for i := startInBlock; i < row; i++ {
			off += uint64(idx.lens[i*4]) |
				uint64(idx.lens[i*4+1])<<8 |
				uint64(idx.lens[i*4+2])<<16 |
				uint64(idx.lens[i*4+3])<<24
		}
		rlen = uint64(idx.lens[row*4]) |
			uint64(idx.lens[row*4+1])<<8 |
			uint64(idx.lens[row*4+2])<<16 |
			uint64(idx.lens[row*4+3])<<24
	default:
		return 0, 0, ErrStructuralCorrupt
	}
	if off+rlen > uint64(dataLen) || off+rlen < off {
		return 0, 0, ErrStructuralCorrupt
	}
	return int(off), int(off + rlen), nil
}

func parseUUIDStrict(dst, src []byte) (upper bool, ok bool) {
	return structural.ParseUUIDStrict(dst, src)
}

func formatUUID(dst, src []byte, upper bool) []byte {
	return structural.FormatUUID(dst, src, upper)
}

func parseIPStrict(b []byte) (netip.Addr, bool) {
	return structural.ParseIPStrict(b)
}

func parseIPv4Strict(b []byte) ([4]byte, bool) {
	return structural.ParseIPv4Strict(b)
}

var (
	countStructuralRangeU32Impl = structural.CountRangeU32
	fsstNextEscapeImpl          = structuralfsst.NextEscape
)

// tryEncodeStructuralVRT1 delegates VRT1 byte-plane transposition encoding to
// github.com/thesyncim/vibecodec/structural.TryEncodeVRT1.
func (s *compactStreamScratch) tryEncodeStructuralVRT1(values [][]byte, limit int) (compactStreamEncoding, bool) {
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	dst, rows, ok := structural.TryEncodeVRT1(
		s.structuralBuf[:0], values, limit, s.skipFSST, &s.structural.inner, s.structuralRows,
	)
	s.structuralBuf = dst
	s.structuralRows = rows
	if !ok {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamStructural,
		count: len(values),
		data:  dst,
	}, true
}

// TimestampNanos delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) TimestampNanos(row int) (int64, error) {
	n, err := c.inner.TimestampNanos(row)
	return n, mapStructuralErr(err)
}

// CountTimestampEqual delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) CountTimestampEqual(target int64) (int, error) {
	n, err := c.inner.CountTimestampEqual(target)
	return n, mapStructuralErr(err)
}

// CountTimestampRange delegates to github.com/thesyncim/vibecodec/structural.
func (c *StructuralColumn) CountTimestampRange(lo, hi int64, loIncl, hiIncl bool) (int, error) {
	n, err := c.inner.CountTimestampRange(lo, hi, loIncl, hiIncl)
	return n, mapStructuralErr(err)
}

func (c *StructuralColumn) clampTimestampUnitBounds(lo, hi int64, loIncl, hiIncl bool) (uint64, uint64, bool) {
	return c.inner.ClampTimestampUnitBounds(lo, hi, loIncl, hiIncl)
}

func parseTimestampStrict(b []byte) (nanos int64, sep byte, frac uint8, suffix []byte, ok bool) {
	return structural.ParseTimestampStrict(b)
}

func unpackBitsAt(data []byte, row int, width uint8) uint64 {
	return structural.UnpackBitsAt(data, row, width)
}

func countStructuralRangeU32Scalar(data []byte, rows int, lo, hi uint32) int {
	return structural.CountRangeU32Scalar(data, rows, lo, hi)
}
