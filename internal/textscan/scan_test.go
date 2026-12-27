package textscan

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
		if got, want := FindJSONEscape(b), naiveFindJSONEscape(b); got != want {
			t.Fatalf("%s len=%d: findJSONEscape=%d want=%d", name, len(b), got, want)
		}
		if got, want := findJSONEscapeScalar(b), naiveFindJSONEscape(b); got != want {
			t.Fatalf("%s len=%d: findJSONEscapeScalar=%d want=%d", name, len(b), got, want)
		}
		if got, want := FindEither(b, '"', '\\'), naiveFindQuoteOrSlash(b); got != want {
			t.Fatalf("%s len=%d: findQuoteOrSlash=%d want=%d", name, len(b), got, want)
		}
		if got, want := FindEitherScalar(b, '"', '\\'), naiveFindQuoteOrSlash(b); got != want {
			t.Fatalf("%s len=%d: FindEitherScalar=%d want=%d", name, len(b), got, want)
		}
		if got, want := FindNonASCII(b), naiveFindNonASCII(b); got != want {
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

func TestFindEitherBytePairs(t *testing.T) {
	buf := make([]byte, 256)
	for i := range buf {
		buf[i] = byte(i)
	}
	for i := range buf {
		for _, j := range []int{0, 7, 31, 64, 127, 128, 255, i} {
			b := buf[1:]
			want := -1
			for pos, c := range b {
				if c == byte(i) || c == byte(j) {
					want = pos
					break
				}
			}
			got := FindEither(b, byte(i), byte(j))
			scalar := FindEitherScalar(b, byte(i), byte(j))
			if got != want || scalar != want {
				t.Fatalf("pair (%d, %d): got %d, scalar %d, want %d", i, j, got, scalar, want)
			}
		}
	}
}
