package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func checkedRecoveryBatchBodyAdd(body, keyLen, valueLen uint64) (uint64, bool) {
	const wireLimit = uint64(^uint32(0))
	if keyLen == 0 || keyLen > wireLimit || valueLen > wireLimit {
		return 0, false
	}
	next, ok := checkedSizeAdd(body, RecoveryBatchEntryHeaderSize, wireLimit)
	if ok {
		next, ok = checkedSizeAdd(next, keyLen, wireLimit)
	}
	if ok {
		next, ok = checkedSizeAdd(next, valueLen, wireLimit)
	}
	return next, ok
}

func (s *compactStreamSequentialState) appendDictionary(
	dst []byte,
	v *compactStreamView,
	row int,
	bounds []uint16,
) ([]byte, bool) {
	if v.kind != compactStreamDictionary || row < 0 || row >= int(v.count) ||
		row != int(s.next) || len(bounds) != int(v.dictCount)+1 {
		return v.appendValue(dst, row)
	}
	width := int(v.width)
	if v.dictCount <= 0 || width > 16 {
		return dst, false
	}
	reservoir := uint64(s.value)
	available := int(s.bit)
	cursor := int(s.cursor)
	for available < width {
		if cursor >= len(v.data) {
			return dst, false
		}
		reservoir |= uint64(v.data[cursor]) << uint(available)
		cursor++
		available += 8
	}
	id := 0
	if width != 0 {
		id = int(reservoir & (uint64(1)<<uint(width) - 1))
	}
	if id < 0 || id >= int(v.dictCount) {
		return dst, false
	}
	start, end := int(bounds[id]), int(bounds[id+1])
	if end < start || end > len(v.dictData) {
		return dst, false
	}
	reservoir >>= uint(width)
	available -= width
	s.value = int64(reservoir)
	s.bit = int32(available)
	s.cursor = int32(cursor)
	s.next++
	return append(dst, v.dictData[start:end]...), true
}

func checkCompactSequentialSeeks(t *testing.T, view compactStreamView) {
	t.Helper()
	if view.kind == compactStreamFront {
		return // Front key seeks also require the decoder's private key buffer.
	}
	bounds := make([]uint16, view.dictCount+1)
	if view.kind == compactStreamDictionary {
		for id := 0; id < int(view.dictCount); id++ {
			bounds[id+1] = binary.LittleEndian.Uint16(view.dictDir[id*2:])
		}
	}
	got, want := make([]byte, 0, 512), make([]byte, 0, 512)
	var state compactStreamSequentialState
	// Every possible bit alignment and restart offset; seek both forwards and
	// backwards with reused state, then drain across the following restart.
	for start := min(view.count-1, 129); start >= 0; start-- {
		state.seek(&view, int(start))
		for row := start; row < min(view.count, start+67); row++ {
			var ok, wantOK bool
			if view.kind == compactStreamDictionary {
				got, ok = state.appendDictionary(got[:0], &view, int(row), bounds)
			} else {
				got, ok = state.appendValue(got[:0], &view, int(row))
			}
			want, wantOK = view.appendValue(want[:0], int(row))
			if !ok || !wantOK || !bytes.Equal(got, want) {
				t.Fatalf("start=%d row=%d kind=%d got=%q,%v want=%q,%v", start, row, view.kind, got, ok, want, wantOK)
			}
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		for _, row := range []int{1, 63, 64, 65, 127, 128} {
			state.seek(&view, row)
			if view.kind == compactStreamDictionary {
				got, _ = state.appendDictionary(got[:0], &view, row, bounds)
			} else {
				got, _ = state.appendValue(got[:0], &view, row)
			}
		}
	}); allocs != 0 {
		t.Fatalf("seek allocations=%v", allocs)
	}
}

func TestCompactPrimaryScanDecoderSeeks(t *testing.T) {
	for _, high := range []bool{false, true} {
		t.Run(fmt.Sprintf("high=%v", high), func(t *testing.T) {
			_, view, _ := compactPrimaryTestPage(t, 900, high)
			// Exercise both front and prefix-integer key representations.
			front := make([][]byte, view.Len())
			for row := range front {
				front[row], _ = view.AppendKey(nil, row)
			}
			for _, key := range []compactStreamView{view.key, compactCodecRoundTrip(t, encodeCompactFront(front), front)} {
				view.key = key
				var decoder CompactPrimaryScanDecoder
				keyGot, keyWant := make([]byte, 0, 256), make([]byte, 0, 256)
				got, want := make([]byte, 0, 2048), make([]byte, 0, 2048)
				for _, start := range []int{17, 63, 64, 65, 257, 511, 0, 899} {
					for row := start; row < min(view.Len(), start+130); row++ {
						var ok bool
						keyGot, ok = decoder.appendKey(keyGot[:0], &view, view.header.Bucket, row)
						keyWant, _ = view.AppendKey(keyWant[:0], row)
						if !ok || !bytes.Equal(keyGot, keyWant) {
							t.Fatalf("key start=%d row=%d got=%q want=%q", start, row, keyGot, keyWant)
						}
						clear(keyGot) // Borrowed callbacks may mutate both key and value.
						shape := view.rowShape(row)
						got, ok = decoder.appendValue(got[:0], &view, view.header.Bucket, row, shape, view.shapeOrdinal(row, shape))
						want, _ = view.AppendValue(want[:0], row)
						if !ok || !bytes.Equal(got, want) {
							t.Fatalf("value start=%d row=%d got=%q want=%q", start, row, got, want)
						}
						clear(got)
					}
				}
			}
		})
	}
}

func TestCompactPrimaryScanAlphabetBatchRejectsInvalidSymbols(t *testing.T) {
	values := make([][]byte, 129)
	for row := range values {
		values[row] = make([]byte, 33+row%3)
		for i := range values[row] {
			values[row][i] = byte('A' + (row+i)%3)
		}
	}
	var scratch compactStreamScratch
	encoded, ok := scratch.encodeAlphabet(0, values, 0)
	if !ok || encoded.width != 2 {
		t.Fatal("expected two-bit alphabet")
	}
	view := compactCodecRoundTrip(t, encoded, values)
	_, _, bit, _, _ := view.alphabetBlock(0)
	for _, char := range []int{0, 7, 8, 15, 31, 32} {
		bad := view
		bad.data = append([]byte(nil), view.data...)
		compactPutBits(bad.data, bit+char*2, 2, 3)
		var state compactStreamSequentialState
		dst := append(make([]byte, 0, 128), "keep"...)
		out, valid := state.appendValue(dst, &bad, 0)
		if valid || !bytes.Equal(out, []byte("keep")) {
			t.Fatalf("invalid symbol %d accepted or lost caller prefix: %q,%v", char, out, valid)
		}
	}
}

// A block whose values share one length stores no length bits. When its values
// need no payload bits either, the block ends exactly at the stream's end.
func TestCompactPrimaryScanSeeksAlphabetWithoutLengthBits(t *testing.T) {
	for _, tail := range []string{"", "a"} {
		values := make([][]byte, 130)
		for row := range values {
			if row < compactStreamRestart {
				values[row] = []byte("ab"[:1+row%2])
			} else {
				values[row] = []byte(tail)
			}
		}
		var scratch compactStreamScratch
		encoded, ok := scratch.encodeAlphabet(0, values, 0)
		if !ok {
			t.Fatalf("tail %q: no alphabet stream", tail)
		}
		checkCompactSequentialSeeks(t, compactCodecRoundTrip(t, encoded, values))
	}
}
