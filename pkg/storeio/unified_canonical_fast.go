package storeio

import (
	"github.com/thesyncim/vibecodec/primaryleaf"
)

// AppendFastCanonicalASCIISpans delegates to primaryleaf.AppendFastASCIISpans.
func AppendFastCanonicalASCIISpans(
	dst, src []byte,
	spanStorage []UnifiedTokenSpan,
	maxDepth int,
) ([]byte, CanonicalSpanIndex, bool) {
	return primaryleaf.AppendFastASCIISpans(dst, src, spanStorage, maxDepth)
}

// AppendFastCanonicalASCII delegates to primaryleaf.AppendFastCanonicalASCII.
func AppendFastCanonicalASCII(dst, src []byte, maxDepth int) (out []byte, isCanon, ok bool) {
	return primaryleaf.AppendFastCanonicalASCII(dst, src, maxDepth)
}

// ScanPlainASCIIString delegates to primaryleaf.ScanPlainASCIIString.
func ScanPlainASCIIString(src []byte, pos int) (int, bool) {
	return primaryleaf.ScanPlainASCIIString(src, pos)
}

// ScanASCIINumber delegates to primaryleaf.ScanASCIINumber.
func ScanASCIINumber(src []byte, pos int) (int, bool) {
	return primaryleaf.ScanASCIINumber(src, pos)
}
