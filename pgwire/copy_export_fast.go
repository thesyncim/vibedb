package pgwire

import (
	"encoding/binary"
	"math/bits"
	"sync"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// copyExportFrameBytes coalesces many rows into large PostgreSQL CopyData
	// ('d') wire frames, slashing write(2) syscalls and triggering bufio.Writer's
	// zero-copy direct-write bypass without ever touching s.w.out's retained cap.
	copyExportFrameBytes = 60 << 10
	copyExportBufCap     = copyExportFrameBytes + (16 << 10)
	copyExportMaxPoolCap = 1 << 20
)

type copyExportBuffer struct {
	frame []byte
	cell  []byte
}

var copyExportBufPool = sync.Pool{
	New: func() any {
		return &copyExportBuffer{
			frame: make([]byte, 0, copyExportBufCap),
			cell:  make([]byte, 0, 128),
		}
	},
}

func acquireCopyExportBuffer() *copyExportBuffer {
	b := copyExportBufPool.Get().(*copyExportBuffer)
	b.frame = b.frame[:0]
	b.cell = b.cell[:0]
	return b
}

func releaseCopyExportBuffer(b *copyExportBuffer) {
	if cap(b.frame) > copyExportMaxPoolCap {
		b.frame = make([]byte, 0, copyExportBufCap)
	} else {
		b.frame = b.frame[:0]
	}
	if cap(b.cell) > 16<<10 {
		b.cell = make([]byte, 0, 128)
	} else {
		b.cell = b.cell[:0]
	}
	copyExportBufPool.Put(b)
}

func beginCopyDataFrame(buf []byte) []byte {
	return append(buf[:0], msgCopyData, 0, 0, 0, 0)
}

func flushCopyDataFrame(w *writer, buf []byte) ([]byte, error) {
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

func computeCopyExportSafeOptions(cmd *copyCommand) copyExportSafeOptions {
	d, q, e := cmd.delimiter, cmd.quote, cmd.escape
	isDigitOrSign := func(b byte) bool {
		return b == '-' || (b >= '0' && b <= '9')
	}
	intSafe := !isDigitOrSign(d) && !isDigitOrSign(q) && !isDigitOrSign(e)
	if intSafe && len(cmd.nullStr) > 0 && isDigitOrSign(cmd.nullStr[0]) {
		intSafe = false
	}
	boolSafe := d != 't' && d != 'f' && q != 't' && q != 'f' && e != 't' && e != 'f' &&
		cmd.nullStr != "t" && cmd.nullStr != "f"
	tsSafe := !isDigitOrSign(d) && d != ':' && d != ' ' && d != '+' &&
		!isDigitOrSign(q) && q != ':' && q != ' ' && q != '+' &&
		!isDigitOrSign(e) && e != ':' && e != ' ' && e != '+'
	if tsSafe && len(cmd.nullStr) > 0 && isDigitOrSign(cmd.nullStr[0]) {
		tsSafe = false
	}
	return copyExportSafeOptions{
		intSafe:  intSafe,
		boolSafe: boolSafe,
		tsSafe:   tsSafe,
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
				return appendInt64Fast(dst, iv), cellScratch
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
				if formatted, ok := appendTimestampText(dst, val, kind == copyBinTimestamptz); ok {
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

func appendCopyTextFieldSWAR(dst, src []byte, delimiter byte) []byte {
	first := swarFindTextEscape(src, delimiter)
	if first < 0 {
		return append(dst, src...)
	}
	dst = append(dst, src[:first]...)
	n := len(src)
	i := first
	start := first
	for i < n {
		rel := swarFindTextEscape(src[i:], delimiter)
		if rel < 0 {
			break
		}
		i += rel
		c := src[i]
		var esc byte
		switch c {
		case '\\':
			esc = '\\'
		case '\b':
			esc = 'b'
		case '\f':
			esc = 'f'
		case '\n':
			esc = 'n'
		case '\r':
			esc = 'r'
		case '\t':
			esc = 't'
		case '\v':
			esc = 'v'
		default:
			esc = delimiter
		}
		dst = append(dst, src[start:i]...)
		dst = append(dst, '\\', esc)
		i++
		start = i
	}
	return append(dst, src[start:]...)
}

func appendCopyCSVFieldSWAR(dst, src []byte, delimiter, quote, escape byte, nullStr string, checkNull bool) []byte {
	needsQuote := checkNull && len(src) == len(nullStr) && byteview.String(src) == nullStr
	first := -1
	if !needsQuote {
		first = swarFindCSVSpecial(src, delimiter, quote, escape)
		if first < 0 {
			return append(dst, src...)
		}
	}
	dst = append(dst, quote)
	n := len(src)
	i := 0
	if first >= 0 {
		i = first
	}
	start := 0
	quoteMask := uint64(quote) * swarMask01
	escMask := uint64(escape) * swarMask01
	sameEsc := escape == quote
	for i < n {
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(src[i : i+8])
			xq := w ^ quoteMask
			m := (xq - swarMask01) &^ xq
			if !sameEsc {
				xe := w ^ escMask
				m |= (xe - swarMask01) &^ xe
			}
			if m &= swarMask80; m != 0 {
				i += bits.TrailingZeros64(m) >> 3
				break
			}
			i += 8
		}
		if i >= n {
			break
		}
		c := src[i]
		if c == quote || c == escape {
			dst = append(dst, src[start:i]...)
			dst = append(dst, escape, c)
			start = i + 1
		}
		i++
	}
	dst = append(dst, src[start:]...)
	return append(dst, quote)
}
