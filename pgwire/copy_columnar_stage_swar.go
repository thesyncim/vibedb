package pgwire

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibekit/pgcopy"
)

const (
	swarMask01 = uint64(0x0101010101010101)
	swarMask80 = uint64(0x8080808080808080)
)

type pgTimestampCache = pgcopy.TimestampCache

func swarFindAny2(src []byte, a, b byte) int { return pgcopy.FindAny2(src, a, b) }
func swarFindAny4(src []byte, a, b, c, d byte) int {
	return pgcopy.FindAny4(src, a, b, c, d)
}
func swarFindTextEscape(src []byte, delimiter byte) int {
	return pgcopy.FindTextEscape(src, delimiter)
}
func swarFindCSVSpecial(src []byte, delim, quote, escape byte) int {
	return pgcopy.FindCSVSpecial(src, delim, quote, escape)
}
func swarFindCSVRecord(buf []byte, delim, quote, escape byte) int {
	return pgcopy.FindCSVRecord(buf, delim, quote, escape)
}

func parseInt64SWAR(raw []byte) (int64, bool)     { return pgcopy.ParseInt64SWAR(raw) }
func parseFloat64Fast(raw []byte) (float64, bool) { return pgcopy.ParseFloat64Fast(raw) }
func appendUnescapedCopyText(dst *[]byte, b []byte) {
	pgcopy.AppendUnescapedText(dst, b)
}

func scanCSVQuotedField(
	buf []byte, start int, quote, escape byte, sameEsc, streaming bool, _, _ uint64, scratch *[]byte,
) ([]byte, int, bool, bool) {
	return pgcopy.ScanCSVQuotedField(buf, start, quote, escape, sameEsc, streaming, scratch)
}

func swarNextQuoteOrEscape(buf []byte, pos int, sameEsc bool, quoteMask, escMask uint64) int {
	n := len(buf)
	for n-pos >= 8 {
		w := binary.LittleEndian.Uint64(buf[pos : pos+8])
		xq := w ^ quoteMask
		m := (xq - swarMask01) &^ xq
		if !sameEsc {
			xe := w ^ escMask
			m |= (xe - swarMask01) &^ xe
		}
		if m &= swarMask80; m != 0 {
			return pos + bits.TrailingZeros64(m)>>3
		}
		pos += 8
	}
	return pos
}

func compactPending(pending *[]byte, usingPending bool, body []byte, consumed int) {
	if usingPending {
		if consumed == len(*pending) {
			*pending = (*pending)[:0]
		} else if consumed > 0 {
			rem := copy(*pending, (*pending)[consumed:])
			*pending = (*pending)[:rem]
		}
	} else if consumed < len(body) {
		*pending = append((*pending)[:0], body[consumed:]...)
	}
}

func copyStageIntFits(v int64, bits uint8) bool {
	switch bits {
	case 16:
		return v >= math.MinInt16 && v <= math.MaxInt16
	case 32:
		return v >= math.MinInt32 && v <= math.MaxInt32
	default:
		return true
	}
}

func appendPGDateDaysDirect(dst, raw []byte) ([]byte, error) {
	out, err := pgcopy.AppendPGDateDaysDirect(dst, raw)
	if err != nil {
		return out, mapPGProtoError(err)
	}
	return out, nil
}

func appendPGTimestampMicrosDirect(dst, raw []byte, withTZ bool) ([]byte, error) {
	out, err := pgcopy.AppendPGTimestampMicrosDirect(dst, raw, withTZ)
	if err != nil {
		return out, mapPGProtoError(err)
	}
	return out, nil
}

func appendPGTimestampMicrosCached(dst, raw []byte, withTZ bool, cache *pgTimestampCache) ([]byte, error) {
	out, err := pgcopy.AppendPGTimestampMicrosCached(dst, raw, withTZ, cache)
	if err != nil {
		return out, mapPGProtoError(err)
	}
	return out, nil
}
