package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
)

func unifiedIntegerFORValue(v compactStreamView, row int) (int64, bool) {
	return compactprimary.IntegerFORValue(v.toCodec(), row)
}

func unifiedCanonicalInt64Value(src []byte) (int64, bool) {
	return compactprimary.CanonicalInt64Value(src)
}

func unifiedCheckedIntegerAdd(a, b int64) (int64, bool) {
	return compactprimary.CheckedIntegerAdd(a, b)
}

func compactZigzagDecode(u uint64) int64 {
	return compactprimary.ZigzagDecode(u)
}

func unifiedDeltaValue(v compactStreamView, row int, packed bool) (int64, bool) {
	return compactprimary.DeltaValue(v.toCodec(), row, packed)
}

func (v *compactStreamView) bareIntegerSpelling(value int64, prefix, suffix []byte) bool {
	return len(prefix) == 0 && len(suffix) == 0 && (v.data[0]&1 == 0 || compactDecimalDigits(uint64(value)) == int(v.data[1]))
}

func stepFrontEntry(data []byte, cursor, prevLen, maxLen int) (nextCursor, prefix, suffix int, ok bool) {
	if cursor >= len(data) {
		return 0, 0, 0, false
	}
	packed := data[cursor]
	cursor++
	p, s := uint64(packed>>4), uint64(packed&15)
	if packed == 0xff {
		var n int
		p, n, ok = readCompactUvarint(data[cursor:])
		if !ok {
			return 0, 0, 0, false
		}
		cursor += n
		s, n, ok = readCompactUvarint(data[cursor:])
		if !ok {
			return 0, 0, 0, false
		}
		cursor += n
	}
	if p > uint64(prevLen) || s > uint64(maxLen)-p || s > uint64(len(data)-cursor) {
		return 0, 0, 0, false
	}
	return cursor, int(p), int(s), true
}

func unifiedCompactIntegerValue(v compactStreamView, row int) (int64, bool) {
	return compactprimary.IntegerStreamValue(v.toCodec(), row)
}

func unifiedCompactIntegerStreamExact(v compactStreamView) bool {
	return compactprimary.Exact(v.toCodec())
}

func compactIntegerStreamRawAt(
	entry compactPrimaryShapeView, hole, leafRows int,
) (compactStreamView, bool) {
	stream, ok := entry.streamAtHole(hole)
	if !ok || !stream.matchesShapeRows(entry.rows, leafRows) {
		return compactStreamView{}, false
	}
	return stream, true
}

func compactIntegerStreamAt(
	entry compactPrimaryShapeView, hole, leafRows int,
) (compactStreamView, bool) {
	stream, ok := compactIntegerStreamRawAt(entry, hole, leafRows)
	if !ok || !unifiedCompactIntegerStreamExact(stream) {
		return compactStreamView{}, false
	}
	return stream, true
}
