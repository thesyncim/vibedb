package pgv3enc

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"testing"
)

type decodedField struct {
	isNull bool
	data   []byte
}

func decodeDataRow(t *testing.T, frame []byte) []decodedField {
	t.Helper()
	if len(frame) < 7 {
		t.Fatalf("short frame: len=%d", len(frame))
	}
	if frame[0] != 'D' {
		t.Fatalf("tag = %q, want 'D'", frame[0])
	}
	msgLen := int(binary.BigEndian.Uint32(frame[1:5]))
	if msgLen != len(frame)-1 {
		t.Fatalf("length = %d, want %d", msgLen, len(frame)-1)
	}
	numCols := int(binary.BigEndian.Uint16(frame[5:7]))
	pos := 7
	fields := make([]decodedField, numCols)
	for i := range numCols {
		if pos+4 > len(frame) {
			t.Fatalf("truncated field %d length at %d", i, pos)
		}
		flen := int32(binary.BigEndian.Uint32(frame[pos : pos+4]))
		pos += 4
		if flen == -1 {
			fields[i] = decodedField{isNull: true}
			continue
		}
		if flen < 0 || pos+int(flen) > len(frame) {
			t.Fatalf("invalid field %d length %d at %d (frame len %d)", i, flen, pos, len(frame))
		}
		fields[i] = decodedField{data: frame[pos : pos+int(flen)]}
		pos += int(flen)
	}
	if pos != len(frame) {
		t.Fatalf("trailing bytes: pos=%d frame=%d", pos, len(frame))
	}
	return fields
}

func TestDataRowRoundTripAndEdgeValues(t *testing.T) {
	prefix := []byte("HDR")
	buf, start := BeginDataRow(prefix, 12)
	if start != len(prefix) {
		t.Fatalf("start = %d, want %d", start, len(prefix))
	}
	buf = AppendNull(buf)
	buf = AppendBoolText(buf, true)
	buf = AppendBoolText(buf, false)
	buf = AppendBoolBin(buf, true)
	buf = AppendBoolBin(buf, false)
	buf = AppendInt16Bin(buf, -32768)
	buf = AppendInt32Bin(buf, math.MinInt32)
	buf = AppendInt64Bin(buf, math.MinInt64)
	buf = AppendInt64Text(buf, math.MinInt64)
	buf = AppendFloat64Bin(buf, math.Pi)
	buf = AppendBytes(buf, []byte{0x00, 0x01, 0xff})
	buf = AppendString(buf, "alpha")
	buf = FinishDataRow(buf, start)

	if !bytes.Equal(buf[:len(prefix)], prefix) {
		t.Fatalf("prefix corrupted: %q", buf[:len(prefix)])
	}
	fields := decodeDataRow(t, buf[len(prefix):])
	if !fields[0].isNull {
		t.Fatalf("field 0 should be NULL")
	}
	if string(fields[1].data) != "t" || string(fields[2].data) != "f" {
		t.Fatalf("bool text = %q, %q", fields[1].data, fields[2].data)
	}
	if !bytes.Equal(fields[3].data, []byte{1}) || !bytes.Equal(fields[4].data, []byte{0}) {
		t.Fatalf("bool bin = %x, %x", fields[3].data, fields[4].data)
	}
	if got := int16(binary.BigEndian.Uint16(fields[5].data)); got != -32768 {
		t.Fatalf("int16 bin = %d, want -32768", got)
	}
	if got := int32(binary.BigEndian.Uint32(fields[6].data)); got != math.MinInt32 {
		t.Fatalf("int32 bin = %d, want %d", got, math.MinInt32)
	}
	if got := int64(binary.BigEndian.Uint64(fields[7].data)); got != math.MinInt64 {
		t.Fatalf("int64 bin = %d, want %d", got, int64(math.MinInt64))
	}
	if string(fields[8].data) != strconv.FormatInt(math.MinInt64, 10) {
		t.Fatalf("int64 text = %q, want %d", fields[8].data, int64(math.MinInt64))
	}
	if got := math.Float64frombits(binary.BigEndian.Uint64(fields[9].data)); got != math.Pi {
		t.Fatalf("float64 bin = %v, want %v", got, math.Pi)
	}
	if !bytes.Equal(fields[10].data, []byte{0x00, 0x01, 0xff}) {
		t.Fatalf("bytes = %x", fields[10].data)
	}
	if string(fields[11].data) != "alpha" {
		t.Fatalf("string = %q", fields[11].data)
	}
}

func TestAppendInt64TextEdges(t *testing.T) {
	cases := []int64{0, 1, -1, 9, -9, 10, -10, 99, -99, 100, -100, math.MaxInt32, math.MinInt32, math.MaxInt64, math.MinInt64}
	buf := make([]byte, 0, 64)
	for _, v := range cases {
		buf, start := BeginDataRow(buf[:0], 1)
		buf = AppendInt64Text(buf, v)
		buf = FinishDataRow(buf, start)
		fields := decodeDataRow(t, buf)
		want := strconv.FormatInt(v, 10)
		if string(fields[0].data) != want {
			t.Fatalf("AppendInt64Text(%d) = %q, want %q", v, fields[0].data, want)
		}
	}
}

func TestAppendFloat64TextMatchesPG(t *testing.T) {
	cases := []struct {
		v    float64
		want string
	}{
		{0, "0"},
		{math.Copysign(0, -1), "-0"},
		{math.NaN(), "NaN"},
		{math.Inf(1), "Infinity"},
		{math.Inf(-1), "-Infinity"},
		{1.5, "1.5"},
		{-42.25, "-42.25"},
		{1e-4, "0.0001"},
		{9.9999999e-5, "9.9999999e-05"},
		{999999999999999, "999999999999999"},
		{1e15, "1e+15"},
		{1e-300, "1e-300"},
		{math.MaxFloat64, "1.7976931348623157e+308"},
		{math.SmallestNonzeroFloat64, "5e-324"},
	}
	buf := make([]byte, 0, 64)
	for _, tc := range cases {
		buf, start := BeginDataRow(buf[:0], 1)
		buf = AppendFloat64Text(buf, tc.v)
		buf = FinishDataRow(buf, start)
		fields := decodeDataRow(t, buf)
		if string(fields[0].data) != tc.want {
			t.Fatalf("AppendFloat64Text(%v) = %q, want %q", tc.v, fields[0].data, tc.want)
		}
	}
}

func TestAppendEmptyAndNilNonNull(t *testing.T) {
	buf, start := BeginDataRow(make([]byte, 0, 32), 2)
	buf = AppendBytes(buf, nil)
	buf = AppendString(buf, "")
	buf = FinishDataRow(buf, start)
	fields := decodeDataRow(t, buf)
	for i, f := range fields {
		if f.isNull || len(f.data) != 0 {
			t.Fatalf("field %d = %+v, want empty non-NULL", i, f)
		}
	}
}

func TestAppendPrimitivesZeroAllocs(t *testing.T) {
	buf := make([]byte, 0, 512)
	var sink []byte
	allocs := testing.AllocsPerRun(1000, func() {
		b, start := BeginDataRow(buf[:0], 11)
		b = AppendNull(b)
		b = AppendBoolText(b, true)
		b = AppendBoolBin(b, false)
		b = AppendInt16Bin(b, 7)
		b = AppendInt32Bin(b, 123456)
		b = AppendInt64Bin(b, 9876543210)
		b = AppendInt64Text(b, -9876543210)
		b = AppendFloat64Bin(b, 3.141592653589793)
		b = AppendFloat64Text(b, 3.141592653589793)
		b = AppendBytes(b, []byte("bytes"))
		b = AppendString(b, "string")
		b = FinishDataRow(b, start)
		sink = b
	})
	if len(sink) == 0 {
		t.Fatal("empty sink")
	}
	if allocs != 0 {
		t.Fatalf("allocs/run = %v, want 0", allocs)
	}
}

func BenchmarkEncodeDataRowMixed(b *testing.B) {
	buf := make([]byte, 0, 512)
	payload := []byte("payload-bytes")
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out, start := BeginDataRow(buf[:0], 8)
		out = AppendInt64Text(out, 1000001)
		out = AppendString(out, "tenant-42")
		out = AppendBoolText(out, true)
		out = AppendFloat64Text(out, 123.456)
		out = AppendInt64Bin(out, 1000001)
		out = AppendFloat64Bin(out, 123.456)
		out = AppendBytes(out, payload)
		out = AppendNull(out)
		buf = FinishDataRow(out, start)
	}
}

func BenchmarkEncodeDataRowBinary(b *testing.B) {
	buf := make([]byte, 0, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out, start := BeginDataRow(buf[:0], 6)
		out = AppendBoolBin(out, true)
		out = AppendInt16Bin(out, 42)
		out = AppendInt32Bin(out, 123456)
		out = AppendInt64Bin(out, 987654321012345)
		out = AppendFloat64Bin(out, 98.7654321)
		out = AppendNull(out)
		buf = FinishDataRow(out, start)
	}
}
