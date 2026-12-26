package columnbatch

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// Columnar stripe format constants.
const (
	StripeVersion uint8 = 1

	stripeHeaderSize        = 16
	stripeMaxColName        = 256
	stripeMaxArenaSize      = 64 << 20 // 64 MiB fail-closed cap per column
	maxDictEntries          = 2048
	maxScalarDictEntries    = 256
	stripeEncoderPoolMaxCap = 1 << 20 // 1 MiB scratch cap retained in sync.Pool

	colFlagAllValid uint8 = 1 << 0
	colFlagAllNull  uint8 = 1 << 1
	colFlagKnown    uint8 = colFlagAllValid | colFlagAllNull
)

var (
	StripeMagic = [4]byte{'V', 'C', 'S', 'B'}
	crc32cTable = crc32c.Table
)

// Encoding identifies the physical encoding of a column stripe.
type Encoding uint8

const (
	EncRaw Encoding = iota + 1
	EncDeltaFOR
	EncDict
	EncRLE
	EncConst
	EncAllNull
	EncLZ4
	EncDoD
	EncALP
	EncFSST
	EncTemplate
)

func (e Encoding) valid() bool {
	return e >= EncRaw && e <= EncTemplate
}

// String returns a human-readable encoding name.
func (e Encoding) String() string {
	switch e {
	case EncRaw:
		return "raw"
	case EncDeltaFOR:
		return "delta_for"
	case EncDict:
		return "dict"
	case EncRLE:
		return "rle"
	case EncConst:
		return "const"
	case EncAllNull:
		return "all_null"
	case EncLZ4:
		return "lz4"
	case EncDoD:
		return "dod"
	case EncALP:
		return "alp"
	case EncFSST:
		return "fsst"
	case EncTemplate:
		return "template"
	default:
		return fmt.Sprintf("Encoding(%d)", uint8(e))
	}
}

// Codec sentinel errors.
var (
	ErrCorruptStream   = errors.New("columnbatch: corrupt stripe stream")
	ErrBadMagic        = errors.New("columnbatch: invalid stripe magic")
	ErrBadVersion      = errors.New("columnbatch: unsupported stripe version")
	ErrBadFlags        = errors.New("columnbatch: unsupported stripe flags")
	ErrBadCRC          = errors.New("columnbatch: stripe CRC32C mismatch")
	ErrInvalidBatch    = errors.New("columnbatch: invalid batch")
	ErrInvalidColumn   = errors.New("columnbatch: invalid column metadata")
	ErrInvalidEncoding = errors.New("columnbatch: invalid column encoding")
	ErrBoundsExceeded  = errors.New("columnbatch: stripe bounds exceeded")
)

type stripeColSpan struct {
	nameStart    int
	nameEnd      int
	colType      ColType
	enc          Encoding
	colFlags     uint8
	scale        int8
	payloadStart int
	payloadEnd   int
}

func computeStripeCRC(buf []byte) uint32 {
	h := crc32.Update(0, crc32cTable, buf[:12])
	return crc32.Update(h, crc32cTable, buf[stripeHeaderSize:])
}

// ValidateStripe validates a canonical VCSB stripe header, CRC32C checksum,
// and every column header/length bound without allocating a Batch.
func ValidateStripe(src []byte) (numCols, numRows int, err error) {
	return validateStripeHeaderAndCols(src, false)
}

// ValidateWideStripe validates a unified VCSB stripe (flags == 0, <= MaxWideStripeRows).
func ValidateWideStripe(src []byte) (numCols, numRows int, err error) {
	return validateStripeHeaderAndCols(src, true)
}

func parseStripeHeader(src []byte, allowWide, verifyCRC bool) (numCols, numRows int, err error) {
	if len(src) < stripeHeaderSize {
		return 0, 0, ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return 0, 0, ErrBadMagic
	}
	if src[4] != StripeVersion {
		return 0, 0, ErrBadVersion
	}
	if src[5] != 0 {
		return 0, 0, ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	maxRows := uint32(MaxBatchRows)
	if allowWide {
		maxRows = MaxWideStripeRows
	}
	if int(colsU16) > MaxBatchCols || rowsU32 > maxRows {
		return 0, 0, ErrBoundsExceeded
	}
	if verifyCRC {
		if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
			return 0, 0, ErrBadCRC
		}
	}
	return int(colsU16), int(rowsU32), nil
}

func parseStripeColSpan(src []byte, pos int) (stripeColSpan, int, error) {
	if pos+2 > len(src) {
		return stripeColSpan{}, 0, ErrCorruptStream
	}
	nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
	pos += 2
	if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
		return stripeColSpan{}, 0, ErrCorruptStream
	}
	nameStart := pos
	nameEnd := pos + nameLen
	pos = nameEnd

	colType := ColType(src[pos])
	enc := Encoding(src[pos+1])
	colFlags := src[pos+2]
	scale := int8(src[pos+3])
	payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
	pos += 8

	if !colType.Valid() {
		return stripeColSpan{}, 0, ErrInvalidColumn
	}
	if !enc.valid() {
		return stripeColSpan{}, 0, ErrInvalidEncoding
	}
	if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
		return stripeColSpan{}, 0, ErrBadFlags
	}
	remaining := uint64(len(src) - pos)
	if uint64(payloadLenU32) > remaining {
		return stripeColSpan{}, 0, ErrCorruptStream
	}
	payloadStart := pos
	payloadEnd := pos + int(payloadLenU32)
	return stripeColSpan{
		nameStart:    nameStart,
		nameEnd:      nameEnd,
		colType:      colType,
		enc:          enc,
		colFlags:     colFlags,
		scale:        scale,
		payloadStart: payloadStart,
		payloadEnd:   payloadEnd,
	}, payloadEnd, nil
}

func validateStripeHeaderAndCols(src []byte, allowWide bool) (numCols, numRows int, err error) {
	numCols, numRows, err = parseStripeHeader(src, allowWide, true)
	if err != nil {
		return 0, 0, err
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		_, pos, err = parseStripeColSpan(src, pos)
		if err != nil {
			return 0, 0, err
		}
	}
	if pos != len(src) {
		return 0, 0, ErrCorruptStream
	}
	return numCols, numRows, nil
}

// MatchesStripeSchema reports whether the encoded VCSB stripe in src has the
// exact same column count, column types, and decimal scales as b, without
// decoding any column payload (0 allocs/op).
func MatchesStripeSchema(src []byte, b *Batch) bool {
	if b == nil || len(src) < stripeHeaderSize {
		return false
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return false
	}
	if src[4] != StripeVersion || src[5] != 0 {
		return false
	}
	numCols := int(binary.LittleEndian.Uint16(src[6:8]))
	if numCols != len(b.Cols) {
		return false
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return false
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return false
		}
		pos += nameLen
		colType := ColType(src[pos])
		scale := int8(src[pos+3])
		payloadLen := uint64(binary.LittleEndian.Uint32(src[pos+4 : pos+8]))
		pos += 8
		if colType != b.Cols[i].Type || scale != b.Cols[i].Scale {
			return false
		}
		if payloadLen > uint64(len(src)-pos) {
			return false
		}
		pos += int(payloadLen)
	}
	return pos == len(src)
}
