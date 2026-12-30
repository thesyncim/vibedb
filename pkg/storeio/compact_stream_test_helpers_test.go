package storeio

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func encodeCompactFront(values [][]byte) compactStreamEncoding {
	var s compactStreamScratch
	return s.encodeFront(0, values)
}

func encodeCompactDictionary(values [][]byte) compactStreamEncoding {
	var s compactStreamScratch
	s.measureDictionary(values)
	return s.finishDictionary(values)
}

func encodeCompactDelta(values []int64) compactStreamEncoding {
	var s compactStreamScratch
	return s.encodeDelta(0, values)
}

func encodeCompactPrefixInt(values [][]byte) (compactStreamEncoding, bool) {
	var s compactStreamScratch
	return s.encodePrefixIntShape(0, values, nil, len(values))
}

func compactCommonPrefixEqualHead(a, b []byte) int {
	return compactCommonPrefix(a, b)
}

func (v compactStreamView) appendAlphabetValue(dst []byte, row int) ([]byte, bool) {
	return v.appendValue(dst, row)
}

func (v compactStreamView) vccPackedDeltaIntAt(row int) (int64, bool) {
	return v.toCodec().PackedDeltaIntegerAt(row)
}

func (s *compactStreamScratch) tryEncodeStructuralALP(values [][]byte, limit int) (compactStreamEncoding, bool) {
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	enc, ok := tryEncodeALP(s.structuralBuf[:0], values, &s.structural.alp)
	s.structuralBuf = enc
	if !ok || (limit > 0 && len(enc) >= limit) {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamStructural,
		count: len(values),
		data:  enc,
	}, true
}

func compactCodecRoundTrip(t testing.TB, encoded compactStreamEncoding, values [][]byte) compactStreamView {
	t.Helper()
	binaryStream, err := encoded.appendBinary(nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := openCompactStream(binaryStream)
	if err != nil {
		t.Fatal(err)
	}
	if int(view.encoded) != len(binaryStream) || int(view.count) != len(values) {
		t.Fatalf("stream geometry encoded=%d/%d count=%d/%d",
			view.encoded, len(binaryStream), view.count, len(values))
	}
	buf := make([]byte, 0, 256)
	for row, want := range values {
		got, ok := view.appendValue(buf[:0], row)
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("row %d got=%q ok=%v want=%q", row, got, ok, want)
		}
		buf = got
	}
	return view
}

func assertCompactEncodingEqual(t testing.TB, got, want compactStreamEncoding) {
	t.Helper()
	if got.kind != want.kind || got.width != want.width || got.count != want.count ||
		got.encodedBytes() != want.encodedBytes() || !bytes.Equal(got.data, want.data) ||
		len(got.dict) != len(want.dict) {
		t.Fatalf("encoding shape differs: got kind=%d width=%d count=%d bytes=%d; want kind=%d width=%d count=%d bytes=%d",
			got.kind, got.width, got.count, got.encodedBytes(),
			want.kind, want.width, want.count, want.encodedBytes())
	}
	for i := range got.dict {
		if !bytes.Equal(got.dict[i], want.dict[i]) {
			t.Fatalf("dictionary[%d] differs", i)
		}
	}
	gotBinary, gotErr := got.appendBinary(nil)
	wantBinary, wantErr := want.appendBinary(nil)
	if (gotErr != nil) != (wantErr != nil) || !bytes.Equal(gotBinary, wantBinary) {
		t.Fatalf("binary encoding differs: gotErr=%v wantErr=%v", gotErr, wantErr)
	}
}

func prefixIntegerDescriptorBytes(
	t testing.TB, count int, first, step int64,
	prefix, suffix string, width int,
) []byte {
	t.Helper()
	data := make([]byte, 18)
	data[0] = 2
	if width != 0 {
		data[0], data[1] = 3, byte(width)
	}
	binary.LittleEndian.PutUint64(data[2:], uint64(first))
	binary.LittleEndian.PutUint64(data[10:], uint64(step))
	binaryStream, err := (compactStreamEncoding{
		kind: compactStreamPrefixInt, count: count, data: data,
		dict: [][]byte{[]byte(prefix), []byte(suffix)},
	}).appendBinary(nil)
	if err != nil {
		t.Fatalf("encode prefix descriptor: %v", err)
	}
	return binaryStream
}

func barePrefixIntegerDescriptor(
	t testing.TB, count int, first, step int64,
) compactStreamView {
	t.Helper()
	return prefixIntegerDescriptor(t, count, first, step, "", "", 0)
}

func prefixIntegerDescriptor(
	t testing.TB, count int, first, step int64,
	prefix, suffix string, width int,
) compactStreamView {
	t.Helper()
	view, err := openCompactStream(prefixIntegerDescriptorBytes(
		t, count, first, step, prefix, suffix, width,
	))
	if err != nil {
		t.Fatalf("open prefix descriptor: %v", err)
	}
	return view
}
