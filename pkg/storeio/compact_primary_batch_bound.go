package storeio

import (
	"bytes"
	"fmt"

	"github.com/thesyncim/vibecodec/compactprimary"
)

// ConservativeScalarReplacementBatchPayload returns the physical payload
// bound that a compact stripe may need after a set of certified scalar
// replacements. The caller binds the returned bound to the exact immutable
// leaf and stream columns for the overlay epoch. A later batch may reuse that
// bound only for the same certified columns; a different column needs a new
// reservation or falls back to the complete COW planner.
//
// An integer stream always has a FOR representation no larger than
// 12-byte-header + 8-byte-base + 8 bytes per row. The encoder may retain a
// dictionary when it is within 25% of its best candidate, so the returned bound
// charges that factor as well. The trailing summary section is charged at its
// complete 4 KiB ceiling whenever summaries exist. A caller must compare the
// returned value with the compact leaf payload limit before publishing an
// overlay record; a false result declines the row-overlay lane. A stamped
// stripe's stamp section is charged at its direct-mode ceiling of 63 wall and
// 31 logical bits a row, which bounds any later restamp.
func (v *CompactPrimaryStripeView) ConservativeScalarReplacementBatchPayload(
	replacements []CommonPrimaryUnifiedReplacement,
) (payload int, ok bool, err error) {
	if v == nil || v.hasUnion || len(v.payload) == 0 || len(replacements) == 0 ||
		v.shapeCount == 0 {
		return 0, false, nil
	}
	var changedStack [16]compactprimary.ChangedStream
	changed := changedStack[:0]
	for replacementIndex := range replacements {
		replacement := &replacements[replacementIndex]
		if len(replacement.Key) == 0 || len(replacement.Value) == 0 ||
			!replacement.ScalarPatch.Valid() || hasDuplicateReplacementKey(replacements, replacementIndex) {
			return 0, false, nil
		}
		rank, found := v.FindKey(replacement.Key)
		if !found || v.IsOverflow(rank) {
			return 0, false, nil
		}
		if slotOK, _ := v.verifyReplacementSlot(rank, replacement.Slot, false); !slotOK {
			return 0, false, nil
		}
		if replacement.Stamp.IsZero() == v.stamped || !replacement.Stamp.Valid() {
			return 0, false, nil
		}
		if replacement.ScalarPatch.Exact() {
			base, decoded := v.AppendValue(nil, rank)
			if !decoded || !bytes.Equal(base, replacement.Value) {
				return 0, false, nil
			}
			continue
		}
		shape := v.rowShape(rank)
		entry, entryOK := v.shapeEntry(shape)
		if !entryOK {
			return 0, false, fmt.Errorf(
				"%w: scalar batch shape", ErrCommonPrimaryLeafCorrupt,
			)
		}
		hole := int(replacement.ScalarPatch.BodyOffset())
		start := int(replacement.ScalarPatch.CanonicalOffset())
		end := start + int(replacement.ScalarPatch.CanonicalLength())
		if hole < 0 || hole >= entry.template.holes || start < 0 ||
			end <= start || end > len(replacement.Value) {
			return 0, false, nil
		}
		if _, integer := CanonicalIntValue(replacement.Value[start:end]); !integer {
			return 0, false, nil
		}
		target, admitted := compactStreamAtHole(entry.streamRaw, v.dict, hole)
		if !admitted {
			return 0, false, fmt.Errorf(
				"%w: scalar batch source stream", ErrCommonPrimaryLeafCorrupt,
			)
		}
		if replacement.ScalarPatch.OldBodyLength() <= 0 ||
			!target.matchesShapeRows(entry.rows, v.rows) ||
			!compactIntegerStream(target) {
			return 0, false, nil
		}
		foundStream := false
		for _, candidate := range changed {
			if candidate.Shape == shape && candidate.Hole == hole {
				foundStream = true
				break
			}
		}
		if !foundStream {
			changed = append(changed, compactprimary.ChangedStream{
				Shape:   shape,
				Hole:    hole,
				Rows:    entry.rows,
				Encoded: int(target.encoded),
			})
		}
	}

	payload, ok = compactprimary.ConservativeScalarReplacementPayload(
		len(v.payload), changed, v.summaryCount, len(v.summaryRaw),
		v.stamped, v.stampBytes, v.rows,
	)
	return payload, ok, nil
}

// ScalarReplacementColumn resolves the immutable compact shape and hole named
// by a scalar certificate. Exact replacements return (-1,-1,true,nil), since
// they do not alter a stream. The method is deliberately a narrow verifier:
// callers still need to validate the replacement spelling and use the returned
// coordinates to bind any cumulative fold reservation.
func (v *CompactPrimaryStripeView) ScalarReplacementColumn(
	key []byte,
	slot uint8,
	patch CommonPrimaryUnifiedScalarPatch,
) (shape, hole int, ok bool, err error) {
	if v == nil || v.hasUnion || len(key) == 0 || !patch.Valid() {
		return 0, 0, false, nil
	}
	rank, found := v.FindKey(key)
	if !found || v.IsOverflow(rank) {
		return 0, 0, false, nil
	}
	if slotOK, _ := v.verifyReplacementSlot(rank, slot, false); !slotOK {
		return 0, 0, false, nil
	}
	if patch.Exact() {
		return -1, -1, true, nil
	}
	shape = v.rowShape(rank)
	entry, entryOK := v.shapeEntry(shape)
	if !entryOK {
		return 0, 0, false, fmt.Errorf(
			"%w: scalar replacement shape", ErrCommonPrimaryLeafCorrupt,
		)
	}
	hole = int(patch.BodyOffset())
	if hole < 0 || hole >= entry.template.holes {
		return 0, 0, false, nil
	}
	if _, admitted := compactprimary.ValidateScalarReplacementHole(toCPShapeView(entry, v.dict), v.dict.rawTableDict(), hole); !admitted {
		return 0, 0, false, fmt.Errorf(
			"%w: scalar replacement stream", ErrCommonPrimaryLeafCorrupt,
		)
	}
	return shape, hole, true, nil
}

func compactIntegerStream(stream compactStreamView) bool {
	return compactprimary.IsCompactIntegerStream(stream.toCodec())
}

func conservativeIntegerStreamBytes(rows int) (int, bool) {
	return compactprimary.ConservativeIntegerStreamBytes(rows)
}
