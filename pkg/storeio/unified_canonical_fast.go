package storeio

import (
	"github.com/thesyncim/vibejson/x/canonical"
)

// AppendFastCanonicalASCIISpans delegates to vibejson/x/canonical.AppendFastASCIISpans.
func AppendFastCanonicalASCIISpans(
	dst, src []byte,
	spanStorage []UnifiedTokenSpan,
	maxDepth int,
) ([]byte, CanonicalSpanIndex, bool) {
	out, c, ok := canonical.AppendFastASCIISpans(dst, src, spanStorage, maxDepth)
	if !ok {
		return out, CanonicalSpanIndex{}, false
	}
	return out, wrapCanonicalSpanIndex(c), true
}

// AppendFastCanonicalASCII delegates to vibejson/x/canonical.AppendFastASCII.
func AppendFastCanonicalASCII(dst, src []byte, maxDepth int) (out []byte, isCanon, ok bool) {
	return canonical.AppendFastASCII(dst, src, maxDepth)
}

// ScanPlainASCIIString delegates to vibejson/x/canonical.ScanPlainASCIIString.
func ScanPlainASCIIString(src []byte, pos int) (int, bool) {
	return canonical.ScanPlainASCIIString(src, pos)
}

// ScanASCIINumber delegates to vibejson/x/canonical.ScanASCIINumber.
func ScanASCIINumber(src []byte, pos int) (int, bool) {
	return canonical.ScanASCIINumber(src, pos)
}
