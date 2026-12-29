package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/canonical"
)

// CanonicalWorkspace aliases github.com/thesyncim/vibejson/x/canonical.Workspace.
type CanonicalWorkspace = canonical.Workspace

// NewCanonicalWorkspace delegates to vibejson/x/canonical.NewWorkspace.
func NewCanonicalWorkspace(memberCapacity, scratchCapacity int) CanonicalWorkspace {
	return canonical.NewWorkspace(memberCapacity, scratchCapacity)
}

// CanonicalSpanIndex certifies a canonical JSON document alongside the ordered
// scalar token spans within it.
type CanonicalSpanIndex struct {
	canonical []byte
	spans     []UnifiedTokenSpan
	valid     bool
}

// Bytes returns the canonical document certified by c.
func (c CanonicalSpanIndex) Bytes() []byte {
	return c.canonical
}

func wrapCanonicalSpanIndex(c canonical.SpanIndex) CanonicalSpanIndex {
	if !c.Valid() {
		return CanonicalSpanIndex{}
	}
	return CanonicalSpanIndex{
		canonical: c.Bytes(),
		spans:     c.Spans(),
		valid:     true,
	}
}

// AppendCanonicalIndexed renders index in canonical JSON form into dst.
func AppendCanonicalIndexed(dst []byte, index vibejson.Index, ws *CanonicalWorkspace) ([]byte, error) {
	out, err := canonical.AppendIndexed(dst, index, ws)
	if errors.Is(err, canonical.ErrEmptyTape) {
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
	c, ok := canonical.SpanIndexOf(index, ws, spanStorage)
	if !ok {
		return CanonicalSpanIndex{}, false
	}
	return wrapCanonicalSpanIndex(c), true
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
	return out, wrapCanonicalSpanIndex(c), nil
}

// IndexIsCanonical reports whether index already names a canonical JSON document.
func IndexIsCanonical(index vibejson.Index, ws *CanonicalWorkspace) bool {
	return canonical.IndexIsCanonical(index, ws)
}

func indexIsCanonicalValidatedTape(index vibejson.Index, ws *CanonicalWorkspace) bool {
	return canonical.IndexIsCanonicalValidatedTape(index, ws)
}
