package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibejson"
)

// CanonicalWorkspace aliases github.com/thesyncim/vibecodec/primaryleaf.CanonicalWorkspace.
type CanonicalWorkspace = primaryleaf.CanonicalWorkspace

// NewCanonicalWorkspace delegates to primaryleaf.NewCanonicalWorkspace.
func NewCanonicalWorkspace(memberCapacity, scratchCapacity int) CanonicalWorkspace {
	return primaryleaf.NewCanonicalWorkspace(memberCapacity, scratchCapacity)
}

// CanonicalSpanIndex aliases primaryleaf.CanonicalSpanIndex (which itself
// aliases vibejson/x/canonical.SpanIndex) so canonical checks and the
// zero-alloc SWAR fast path share one certificate type without re-indexing.
type CanonicalSpanIndex = primaryleaf.CanonicalSpanIndex

// AppendCanonicalIndexed renders index in canonical JSON form into dst.
func AppendCanonicalIndexed(dst []byte, index vibejson.Index, ws *CanonicalWorkspace) ([]byte, error) {
	out, err := primaryleaf.AppendCanonicalIndexed(dst, index, ws)
	if errors.Is(err, primaryleaf.ErrInvalidWrite) {
		return out, fmt.Errorf("%w: canonical render of empty tape", ErrInvalidWrite)
	}
	return out, err
}

// CanonicalSpanIndexOf returns a scalar-span certificate when index already
// names a canonical document.
func CanonicalSpanIndexOf(
	index vibejson.Index,
	ws *CanonicalWorkspace,
	spanStorage []UnifiedTokenSpan,
) (CanonicalSpanIndex, bool) {
	return primaryleaf.CanonicalSpanIndexOf(index, ws, spanStorage)
}

// AppendCanonicalIndexedSpans renders index in canonical JSON form and returns
// its scalar-hole certificate.
func AppendCanonicalIndexedSpans(
	dst []byte,
	index vibejson.Index,
	ws *CanonicalWorkspace,
	spanStorage []UnifiedTokenSpan,
) ([]byte, CanonicalSpanIndex, error) {
	out, c, err := primaryleaf.AppendCanonicalIndexedSpans(dst, index, ws, spanStorage)
	if errors.Is(err, primaryleaf.ErrInvalidWrite) {
		return out, CanonicalSpanIndex{}, fmt.Errorf("%w: canonical render of empty tape", ErrInvalidWrite)
	}
	if err != nil {
		return out, CanonicalSpanIndex{}, err
	}
	return out, c, nil
}

// IndexIsCanonical reports whether index already names a canonical JSON document.
func IndexIsCanonical(index vibejson.Index, ws *CanonicalWorkspace) bool {
	return primaryleaf.IndexIsCanonical(index, ws)
}

func indexIsCanonicalValidatedTape(index vibejson.Index, ws *CanonicalWorkspace) bool {
	return primaryleaf.IndexIsCanonicalValidatedTape(index, ws)
}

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
