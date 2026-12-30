package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
)

// canonicalDigits1000 packs 1..3 ASCII digits for v in [0, 1000):
// low 24 bits hold the digits in little-endian byte order, top 8 bits hold the
// length (1, 2, or 3). Retained locally for compact_primary_scan_fast_compile.go.
var canonicalDigits1000 = func() (out [1000]uint32) {
	for v := range 1000 {
		switch {
		case v < 10:
			out[v] = uint32('0'+v) | 1<<24
		case v < 100:
			out[v] = uint32('0'+v/10) | uint32('0'+v%10)<<8 | 2<<24
		default:
			out[v] = uint32('0'+v/100) | uint32('0'+(v/10)%10)<<8 | uint32('0'+v%10)<<16 | 3<<24
		}
	}
	return
}()

// canonicalDigits1000Pad3 packs exactly 3 zero-padded ASCII digits in little-endian
// byte order. Retained locally for compact_primary_scan_fast_compile.go.
var canonicalDigits1000Pad3 = func() (out [1000]uint32) {
	for v := range 1000 {
		out[v] = uint32('0'+v/100) | uint32('0'+(v/10)%10)<<8 | uint32('0'+v%10)<<16
	}
	return
}()

func contiguousAlphabetBase(alpha []byte) uint16 {
	return compactprimary.ContiguousAlphabetBase(alpha)
}

func writeCompactDate1900(dst []byte, ordinal int32) {
	compactprimary.WriteCompactDate1900(dst, ordinal)
}

func writeCompactDate12Fast(dst []byte, ordinal int32) {
	compactprimary.WriteCompactDate12Fast(dst, ordinal)
}

func writeCompactDate12Slow(dst []byte, ordinal int32) {
	compactprimary.WriteCompactDate12Slow(dst, ordinal)
}

func writeCanonicalUint6Fast(dst []byte, v uint64) int {
	return compactprimary.WriteCanonicalUint6Fast(dst, v)
}

func writeCanonicalUint9Fast(dst []byte, v uint64) int {
	return compactprimary.WriteCanonicalUint9Fast(dst, v)
}

func writeCanonicalIntFast(dst []byte, v int64) int {
	return compactprimary.WriteCanonicalIntFast(dst, v)
}

func writeCanonicalIntSlow(dst []byte, v int64) int {
	return compactprimary.WriteCanonicalIntSlow(dst, v)
}

func writeFixedUint8Fast(dst []byte, v uint32) {
	compactprimary.WriteFixedUint8Fast(dst, v)
}

func writeFixedUint9Fast(dst []byte, v uint32) {
	compactprimary.WriteFixedUint9Fast(dst, v)
}

func compactBitMask(width uint8) uint64 {
	return compactprimary.CompactBitMask(width)
}

// scanCopyTiny is kept small so the Go compiler inlines short static JSON
// fragments and key prefixes without calling scanCopyFast or runtime.memmove.
func scanCopyTiny(dst, src []byte) int {
	n := len(src)
	if n <= 16 && cap(src) >= 16 {
		*(*[16]byte)(dst) = *(*[16]byte)(src[:16])
		return n
	}
	if n <= 32 && cap(src) >= 32 {
		*(*[32]byte)(dst) = *(*[32]byte)(src[:32])
		return n
	}
	return scanCopyFast(dst, src)
}

func affineNoPad(pad, width uint8, startVal, endVal int64) bool {
	return compactprimary.AffineNoPad(pad, width, startVal, endVal)
}

func safeBitOrdinalLimit(dataLen, width int) int32 {
	return compactprimary.SafeBitOrdinalLimit(dataLen, width)
}

func scanBinarySearchExc16(exc []byte, stride, count, ordinal int) (int, bool) {
	return compactprimary.ScanBinarySearchExc16(exc, stride, count, ordinal)
}

func scanAppendPaddedUint(out []byte, pos int, value int64, pad, width uint8) (int, bool) {
	return compactprimary.ScanAppendPaddedUint(out, pos, value, pad, width)
}

func scanReadBitsWord(data []byte, ordinal, width int, mask uint64) (uint64, bool) {
	return compactprimary.ScanReadBitsWord(data, ordinal, width, mask)
}

func (st *scanExtStreamState) decodeDeltaRestartStep(
	data []byte,
	tableOff, ordinal int,
	packed bool,
) bool {
	ds := compactprimary.ScanExtDeltaState{
		Next:   st.next,
		Cursor: st.cursor,
		Value:  st.value,
		Width:  st.width,
		Mask:   st.mask,
	}
	if !ds.DecodeRestartStep(data, tableOff, ordinal, packed) {
		return false
	}
	st.next = ds.Next
	st.cursor = ds.Cursor
	st.value = ds.Value
	st.width = ds.Width
	st.mask = ds.Mask
	return true
}

func packCrossFDTable(
	skelBuf []byte,
	skelUsed, pos int,
	static, dictDir, dictData []byte,
	dictCount, maxStaticEntry int,
) (pad uint8, off uint16, nextSkel int) {
	return compactprimary.PackCrossFDTable(skelBuf, skelUsed, pos, static, dictDir, dictData, dictCount, maxStaticEntry)
}
