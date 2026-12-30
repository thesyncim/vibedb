package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
	"github.com/thesyncim/vibecodec/primaryleaf"
)

// UnifiedProjectionMaxShapes is the largest shape set admitted by the
// bounded projection lane. The query layer owns arrays of this size and the
// durable wrapper never replaces undersized caller storage with hidden
// allocations.
const UnifiedProjectionMaxShapes = primaryleaf.UnifiedProjectionMaxShapes

// UnifiedProjectionFieldKind identifies how a projected scalar field is backed.
type UnifiedProjectionFieldKind = primaryleaf.UnifiedProjectionFieldKind

const (
	// UnifiedProjectionFieldJSON is a value rendered into the caller's bounded
	// projection scratch. It is the zero value so old raw-field construction
	// remains a valid fallback representation.
	UnifiedProjectionFieldJSON = primaryleaf.UnifiedProjectionFieldJSON
	// UnifiedProjectionFieldBorrowedJSON borrows the exact bytes of a stored
	// dictionary entry. The bytes remain valid only until the callback returns.
	UnifiedProjectionFieldBorrowedJSON = primaryleaf.UnifiedProjectionFieldBorrowedJSON
	// UnifiedProjectionFieldInteger carries a native compact integer without
	// rendering its canonical JSON spelling.
	UnifiedProjectionFieldInteger = primaryleaf.UnifiedProjectionFieldInteger
	// UnifiedProjectionFieldMissing represents an absent path. JSON is nil so
	// query materialization can preserve the missing/null distinction.
	UnifiedProjectionFieldMissing = primaryleaf.UnifiedProjectionFieldMissing
)

// UnifiedProjectionField aliases primaryleaf.UnifiedProjectionField.
type UnifiedProjectionField = primaryleaf.UnifiedProjectionField

// UnifiedProjectionShapeWorkspace aliases primaryleaf.UnifiedProjectionShapeWorkspace.
type UnifiedProjectionShapeWorkspace = primaryleaf.UnifiedProjectionShapeWorkspace

type compactProjectionSequentialState = compactprimary.ProjectionSequentialState

// UnifiedProjectionStreamWorkspace aliases primaryleaf.UnifiedProjectionStreamWorkspace.
type UnifiedProjectionStreamWorkspace = primaryleaf.UnifiedProjectionStreamWorkspace

// projectionValueLen computes the final length and peak scratch demand via
// compactprimary.ProjectionValueLen.
func (v *compactStreamView) projectionValueLen(row int) (length, peak int, ok bool) {
	if v == nil {
		return 0, 0, false
	}
	cs := v.toCodec()
	return compactprimary.ProjectionValueLen(&cs, row)
}

// compactProjectionFieldAt delegates to compactprimary.ProjectionFieldAt and
// promotes fixed-width bare PrefixInt/RankAffine integers whose exact digit
// count matches the declared width (vibecodec v0.13.0 only promotes value==0
// when the fixed-width flag is set).
func compactProjectionFieldAt(
	v *compactstream.View,
	row int, valueScratch []byte,
	field *UnifiedProjectionField, state *compactProjectionSequentialState,
) (scratch []byte, ok bool) {
	out, ok := compactprimary.ProjectionFieldAt(v, row, valueScratch, field, state)
	if ok && field.Kind == UnifiedProjectionFieldJSON &&
		(v.Kind() == compactstream.KindPrefixInt || v.Kind() == compactstream.KindRankAffine) &&
		len(v.Data()) >= 2 && v.Data()[0]&1 != 0 && len(field.JSON) == int(v.Data()[1]) {
		if integer, canonical := CanonicalIntValue(field.JSON); canonical {
			*field = UnifiedProjectionField{
				Integer: integer,
				Kind:    UnifiedProjectionFieldInteger,
			}
			return valueScratch, true
		}
	}
	return out, ok
}

// projectionFieldAt resolves one selected stream row via compactProjectionFieldAt.
func (v *compactStreamView) projectionFieldAt(
	row int, valueScratch []byte,
	field *UnifiedProjectionField, state *compactProjectionSequentialState,
) (scratch []byte, ok bool) {
	if v == nil {
		return valueScratch, false
	}
	cs := v.toCodec()
	return compactProjectionFieldAt(&cs, row, valueScratch, field, state)
}
