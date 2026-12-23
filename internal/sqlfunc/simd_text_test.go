package sqlfunc

import (
	"bytes"
	"math/rand"
	"testing"
)

func naiveFindJSONEscape(b []byte) int {
	for i, c := range b {
		if c < 0x20 || c == '"' || c == '\\' {
			return i
		}
	}
	return -1
}

func naiveFindQuoteOrSlash(b []byte) int {
	for i, c := range b {
		if c == '"' || c == '\\' {
			return i
		}
	}
	return -1
}

func naiveFindNonASCII(b []byte) int {
	for i, c := range b {
		if c >= 0x80 {
			return i
		}
	}
	return -1
}

func TestSIMDTextScannersMatchNaive(t *testing.T) {
	specials := []byte{0x00, 0x01, 0x09, 0x0a, 0x0d, 0x1f, 0x20, '"', '\\', 0x7f, 0x80, 0xc3, 0xff}
	check := func(name string, b []byte) {
		t.Helper()
		if got, want := findJSONEscape(b), naiveFindJSONEscape(b); got != want {
			t.Fatalf("%s len=%d: findJSONEscape=%d want=%d", name, len(b), got, want)
		}
		if got, want := findJSONEscapeScalar(b), naiveFindJSONEscape(b); got != want {
			t.Fatalf("%s len=%d: findJSONEscapeScalar=%d want=%d", name, len(b), got, want)
		}
		if got, want := findQuoteOrSlash(b), naiveFindQuoteOrSlash(b); got != want {
			t.Fatalf("%s len=%d: findQuoteOrSlash=%d want=%d", name, len(b), got, want)
		}
		if got, want := findQuoteOrSlashScalar(b), naiveFindQuoteOrSlash(b); got != want {
			t.Fatalf("%s len=%d: findQuoteOrSlashScalar=%d want=%d", name, len(b), got, want)
		}
		if got, want := findNonASCII(b), naiveFindNonASCII(b); got != want {
			t.Fatalf("%s len=%d: findNonASCII=%d want=%d", name, len(b), got, want)
		}
		if got, want := findNonASCIIScalar(b), naiveFindNonASCII(b); got != want {
			t.Fatalf("%s len=%d: findNonASCIIScalar=%d want=%d", name, len(b), got, want)
		}
	}

	// Empty and clean ASCII buffers across all tail/unroll boundaries (0..140).
	for n := 0; n <= 140; n++ {
		buf := bytes.Repeat([]byte{'a'}, n)
		check("clean", buf)
		for _, sp := range specials {
			if n == 0 {
				continue
			}
			for _, pos := range []int{0, 1, 7, 8, 15, 16, 31, 32, 47, 48, 63, 64, n / 2, n - 1} {
				if pos >= n {
					continue
				}
				buf[pos] = sp
				check("single", buf)
				buf[pos] = 'a'
			}
		}
	}

	// Multiple special bytes and UTF-8 sequences.
	rng := rand.New(rand.NewSource(42))
	for iter := 0; iter < 1500; iter++ {
		n := rng.Intn(200)
		buf := make([]byte, n)
		for i := range buf {
			if rng.Intn(16) == 0 {
				buf[i] = specials[rng.Intn(len(specials))]
			} else {
				buf[i] = byte(' ' + rng.Intn(0x7e-' '))
			}
		}
		check("rand", buf)
	}
}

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
