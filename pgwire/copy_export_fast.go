package pgwire

import (
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/fastconv"
	"github.com/thesyncim/vibekit/pgv3enc"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	// copyExportFrameBytes coalesces many rows into large PostgreSQL CopyData
	// ('d') wire frames, slashing write(2) syscalls and triggering bufio.Writer's
	// zero-copy direct-write bypass without ever touching s.w.out's retained cap.
	copyExportFrameBytes = 60 << 10
	copyExportBufCap     = copyExportFrameBytes + (16 << 10)
	copyExportMaxPoolCap = 1 << 20
)

var (
	copyExportFrames = memlife.NewBytePool(copyExportBufCap, copyExportMaxPoolCap)
	copyExportCells  = memlife.NewBytePool(128, 16<<10)
)

func beginCopyDataFrame(buf []byte) []byte {
	return append(buf[:0], msgCopyData, 0, 0, 0, 0)
}

func (w *writer) flushCopyDataFrame(buf []byte) ([]byte, error) {
	if len(buf) <= 5 {
		return buf[:0], w.err
	}
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
	w.write(buf)
	if cap(buf) > copyExportMaxPoolCap {
		buf = make([]byte, 0, copyExportBufCap)
	} else {
		buf = buf[:0]
	}
	return buf, w.err
}

// copyExportSafeOptions precomputes whether known-safe numeric/bool/timestamp
// tokens can bypass cellScratch and SWAR escaping scans for the active COPY
// formatting options.
type copyExportSafeOptions struct {
	intSafe  bool
	boolSafe bool
	tsSafe   bool
}

func (cmd *copyCommand) exportSafeOptions() copyExportSafeOptions {
	d, q, e := cmd.delimiter, cmd.quote, cmd.escape
	isDigitOrSign := func(b byte) bool { return b == '-' || (b >= '0' && b <= '9') }
	nullDigit := len(cmd.nullStr) > 0 && isDigitOrSign(cmd.nullStr[0])
	tsOK := func(b byte) bool { return !isDigitOrSign(b) && b != ':' && b != ' ' && b != '+' && b != '.' }
	return copyExportSafeOptions{
		intSafe:  !nullDigit && !isDigitOrSign(d) && !isDigitOrSign(q) && !isDigitOrSign(e),
		boolSafe: d != 't' && d != 'f' && q != 't' && q != 'f' && e != 't' && e != 'f' && cmd.nullStr != "t" && cmd.nullStr != "f",
		tsSafe:   !nullDigit && tsOK(d) && tsOK(q) && tsOK(e),
	}
}

// appendCopyCellExportFast formats one TEXT or CSV cell directly into dst,
// bypassing cellScratch and SWAR special-character scans whenever the token
// type and COPY options guarantee escaping and NULL matching are unnecessary.
func appendCopyCellExportFast(
	dst, cellScratch []byte,
	cell query.Cell,
	kind copyBinaryKind,
	cmd *copyCommand,
	safe copyExportSafeOptions,
) ([]byte, []byte) {
	if cell.IsNull() {
		return append(dst, cmd.nullStr...), cellScratch
	}
	switch cell.Type() {
	case query.TypeNumber:
		if safe.intSafe {
			if iv, ok := cell.Int64(); ok {
				return fastconv.AppendInt64(dst, iv), cellScratch
			}
		}
	case query.TypeBool:
		if safe.boolSafe {
			if b, _ := cell.Bool(); b {
				return append(dst, 't'), cellScratch
			}
			return append(dst, 'f'), cellScratch
		}
	case query.TypeString:
		val, _ := cell.TextBytes()
		if kind == copyBinTimestamp || kind == copyBinTimestamptz {
			if safe.tsSafe {
				if formatted, ok := pgv3enc.AppendTimestampText(dst, val, kind == copyBinTimestamptz); ok {
					return formatted, cellScratch
				}
			}
			break
		}
		if cmd.format == copyFormatCSV {
			return appendCopyCSVFieldSWAR(dst, val, cmd.delimiter, cmd.quote, cmd.escape, cmd.nullStr, true), cellScratch
		}
		return appendCopyTextFieldSWAR(dst, val, cmd.delimiter), cellScratch
	}
	return appendCopyCellTyped(dst, cellScratch, cell, kind, cmd)
}

func copyTextEscapeChar(c, delimiter byte) byte {
	switch c {
	case '\\':
		return '\\'
	case '\b':
		return 'b'
	case '\f':
		return 'f'
	case '\n':
		return 'n'
	case '\r':
		return 'r'
	case '\t':
		return 't'
	case '\v':
		return 'v'
	default:
		return delimiter
	}
}

func appendCopyTextEscapedTailScalar(dst, src []byte, start int, delimiter byte) []byte {
	checkDelim := delimiter < '\b' || delimiter > '\r'
	for i := start; i < len(src); i++ {
		if c := src[i]; c == '\\' || (checkDelim && c == delimiter) || uint8(c-'\b') <= '\r'-'\b' {
			dst = append(dst, src[start:i]...)
			dst = append(dst, '\\', copyTextEscapeChar(c, delimiter))
			start = i + 1
		}
	}
	return append(dst, src[start:]...)
}

func appendCopyTextFieldSWAR(dst, src []byte, delimiter byte) []byte {
	n := len(src)
	first := swarFindTextEscape(src, delimiter)
	if first < 0 {
		return append(dst, src...)
	}
	dst = slices.Grow(dst, n+2)
	dst = append(dst, src[:first]...)
	dst = append(dst, '\\', copyTextEscapeChar(src[first], delimiter))
	i := first + 1
	start := i
	for n-i >= 16 {
		rel := swarFindTextEscape(src[i:], delimiter)
		if rel < 0 {
			return append(dst, src[start:]...)
		}
		i += rel
		dst = append(dst, src[start:i]...)
		dst = append(dst, '\\', copyTextEscapeChar(src[i], delimiter))
		i++
		start = i
	}
	return appendCopyTextEscapedTailScalar(dst, src, start, delimiter)
}

func appendCopyCSVQuotedSWAR(dst, src []byte, quote, escape byte, first int) []byte {
	n := len(src)
	sameEsc := escape == quote
	dst = slices.Grow(dst, n+4)
	dst = append(dst, quote)
	i := max(first, 0)
	start := 0
	quoteMask := uint64(quote) * swarMask01
	escMask := uint64(escape) * swarMask01
	for i < n {
		i = swarNextQuoteOrEscape(src, i, sameEsc, quoteMask, escMask)
		if i >= n {
			break
		}
		c := src[i]
		if c == quote || (!sameEsc && c == escape) {
			dst = append(dst, src[start:i]...)
			dst = append(dst, escape, c)
			start = i + 1
		}
		i++
	}
	dst = append(dst, src[start:]...)
	return append(dst, quote)
}

func appendCopyCSVFieldSWAR(dst, src []byte, delimiter, quote, escape byte, nullStr string, checkNull bool) []byte {
	n := len(src)
	needsQuote := checkNull && n == len(nullStr) && byteview.String(src) == nullStr
	first := -1
	if !needsQuote {
		first = swarFindCSVSpecial(src, delimiter, quote, escape)
		if first < 0 {
			return append(dst, src...)
		}
	}
	return appendCopyCSVQuotedSWAR(dst, src, quote, escape, first)
}
