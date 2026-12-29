package sqlfunc

import (
	"bytes"
	"testing"
)

func TestSQLFuncHotPathsZeroAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("AllocsPerRun skipped under -race")
	}
	scratch := NewEvalScratch()
	castCases := []string{"text", "INT4", "bigint", "float8", "boolean", "bool", "bytea", " varchar ", "JSONB"}
	if allocs := testing.AllocsPerRun(100, func() {
		for _, tc := range castCases {
			if _, err := parseCastTarget(tc); err != nil {
				t.Fatal(err)
			}
		}
	}); allocs != 0 {
		t.Fatalf("parseCastTarget allocs=%v, want 0", allocs)
	}

	jsonArr := []byte(`["alpha","beta","gamma","delta","epsilon","Constituição","Universidade Federal"]`)
	pgArr := []byte(`{alpha,beta,"gamma delta","epsilon zeta","Constituição","Universidade Federal"}`)
	sep := []byte(", ")
	asciiLong := bytes.Repeat([]byte("abcdefgh"), 128)
	utf8Long := append(bytes.Repeat([]byte("abcdefgh"), 128), []byte("ção")...)

	if allocs := testing.AllocsPerRun(100, func() {
		scratch.Reset()
		args := []Value{TextValue(jsonArr), TextValue(sep)}
		if _, err := evalBuiltin(builtinArrayToString, args, scratch); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("array_to_string(json) allocs=%v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		scratch.Reset()
		args := []Value{TextValue(pgArr), TextValue(sep)}
		if _, err := evalBuiltin(builtinArrayToString, args, scratch); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("array_to_string(pg) allocs=%v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		scratch.Reset()
		if _, err := evalBuiltin(builtinArrayLength, []Value{TextValue(jsonArr), Int64Value(1)}, scratch); err != nil {
			t.Fatal(err)
		}
		if _, err := evalBuiltin(builtinArrayLength, []Value{TextValue(pgArr), Int64Value(1)}, scratch); err != nil {
			t.Fatal(err)
		}
		if _, err := evalBuiltin(builtinLength, []Value{TextValue(asciiLong)}, scratch); err != nil {
			t.Fatal(err)
		}
		if _, err := evalBuiltin(builtinLength, []Value{TextValue(utf8Long)}, scratch); err != nil {
			t.Fatal(err)
		}
		if !isASCII(asciiLong) || isASCII(utf8Long) {
			t.Fatal("isASCII mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("array_length/length/isASCII allocs=%v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		scratch.Reset()
		if _, err := skipJSONString(jsonArr, 1); err != nil {
			t.Fatal(err)
		}
		var err error
		scratch.arena, _, err = appendJSONStringUnescaped(scratch.arena, jsonArr, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("skipJSONString/appendJSONStringUnescaped allocs=%v, want 0", allocs)
	}
}

func BenchmarkSQLFuncJSONArrayJoin(b *testing.B) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i := 0; i < 32; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteByte('"')
		buf.Write(bytes.Repeat([]byte("diploma_segment_"), 4))
		buf.WriteByte('"')
	}
	buf.WriteByte(']')
	raw := buf.Bytes()
	sep := []byte(", ")
	dst := make([]byte, 0, len(raw))
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, err = appendArrayToString(dst[:0], raw, sep, nil, false)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLFuncPGArrayJoin(b *testing.B) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i := 0; i < 32; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteByte('"')
		buf.Write(bytes.Repeat([]byte("diploma_segment_"), 4))
		buf.WriteByte('"')
	}
	buf.WriteByte('}')
	raw := buf.Bytes()
	sep := []byte(", ")
	dst := make([]byte, 0, len(raw))
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, err = appendArrayToString(dst[:0], raw, sep, nil, false)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLFuncIsASCII2KiB(b *testing.B) {
	raw := bytes.Repeat([]byte("abcdefghijklmnopqrstuvwxyz012345"), 64)
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !isASCII(raw) {
			b.Fatal("expected ASCII")
		}
	}
}

func BenchmarkSQLFuncRuneCount2KiB(b *testing.B) {
	raw := bytes.Repeat([]byte("abcdefghijklmnopqrstuvwxyz012345"), 64)
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	sink := 0
	for i := 0; i < b.N; i++ {
		sink += runeCountFast(raw)
	}
	if sink == 0 {
		b.Fatal("unexpected zero")
	}
}

func BenchmarkParseCastTarget(b *testing.B) {
	types := []string{"text", "INT4", "bigint", "float8", "boolean", "varchar"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := parseCastTarget(types[i%len(types)]); err != nil {
			b.Fatal(err)
		}
	}
}
