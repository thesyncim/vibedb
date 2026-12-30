package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/canonical"
)

// CanonicalWorkspace aliases github.com/thesyncim/vibecodec/primaryleaf.CanonicalWorkspace.
type CanonicalWorkspace = primaryleaf.CanonicalWorkspace

// NewCanonicalWorkspace delegates to primaryleaf.NewCanonicalWorkspace.
func NewCanonicalWorkspace(memberCapacity, scratchCapacity int) CanonicalWorkspace {
	return primaryleaf.NewCanonicalWorkspace(memberCapacity, scratchCapacity)
}

// CanonicalSpanIndex aliases vibejson/x/canonical.SpanIndex so both
// primaryleaf-backed canonical checks and the zero-alloc SWAR fast path
// (AppendFastCanonicalASCIISpans) share one certificate type without
// re-indexing.
type CanonicalSpanIndex = canonical.SpanIndex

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
	return canonical.SpanIndexOf(index, ws, spanStorage)
}

// AppendCanonicalIndexedSpans renders index in canonical JSON form and returns
// its scalar-hole certificate.
func AppendCanonicalIndexedSpans(
	dst []byte,
	index vibejson.Index,
	ws *CanonicalWorkspace,
	spanStorage []UnifiedTokenSpan,
) ([]byte, CanonicalSpanIndex, error) {
	out, c, err := canonical.AppendIndexedSpans(dst, index, ws, spanStorage)
	if errors.Is(err, canonical.ErrEmptyTape) {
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
