package storeio

import (
	"math/rand/v2"
	"strconv"
	"testing"
)

func alphabetColumn(tb testing.TB, values []string) compactStreamView {
	tb.Helper()
	encoded := make([][]byte, len(values))
	for i, value := range values {
		encoded[i] = []byte(value)
	}
	var scratch compactStreamScratch
	stream, ok := scratch.encodeAlphabet(0, encoded, 0)
	if !ok {
		tb.Fatal("not encoded")
	}
	raw, err := stream.appendBinary(nil)
	if err != nil {
		tb.Fatal(err)
	}
	view, err := openCompactStream(raw)
	if err != nil {
		tb.Fatal(err)
	}
	return view
}

func randomNullInts(rows int, most int64, nulls int) []string {
	rng := rand.New(rand.NewPCG(3, uint64(most)))
	values := make([]string, rows)
	for i := range values {
		if values[i] = "null"; rng.IntN(100) >= nulls {
			value := rng.Int64N(most)
			if rng.IntN(4) == 0 {
				value = -value
			}
			values[i] = strconv.FormatInt(value, 10)
		}
	}
	return values
}

func TestAlphabetInts(t *testing.T) {
	for _, most := range []int64{12, 5000, 1 << 40, 999_999_999_999_999_999} {
		for _, nulls := range []int{0, 5, 50} {
			values := randomNullInts(300, most, nulls)
			view := alphabetColumn(t, values)
			digits, ok := alphabetDigits(&view)
			if !ok {
				t.Fatalf("below %d with %d%% nulls: width %d", most, nulls, view.width)
			}
			for first := 0; first < len(values); first += 37 {
				ints := make([]int64, min(150, len(values)-first))
				isNull := make([]bool, len(ints))
				any, ok := alphabetInts(&view, &digits, first, ints, isNull)
				if !ok || nulls == 0 && any {
					t.Fatalf("read = %v, nulls %v", ok, any)
				}
				for i, v := range ints {
					got := strconv.FormatInt(v, 10)
					if isNull[i] {
						got = "null"
					}
					if got != values[first+i] {
						t.Fatalf("row %d = %s, want %s", first+i, got, values[first+i])
					}
				}
			}
		}
	}
	for _, odd := range []string{"-0", "1234567890123456789", "-1234567890123456789"} {
		view := alphabetColumn(t, []string{"17", odd, "null"})
		digits, ok := alphabetDigits(&view)
		if !ok {
			t.Fatal(odd)
		}
		if _, ok = alphabetInts(&view, &digits, 0, make([]int64, 3), make([]bool, 3)); ok {
			t.Errorf("%s was read as an integer", odd)
		}
	}
	for _, other := range []string{`"17"`, "1.5", "true", "1e3"} {
		view := alphabetColumn(t, []string{"17", other, "null"})
		if _, ok := alphabetDigits(&view); ok {
			t.Errorf("%s has only digits", other)
		}
	}
}

func BenchmarkAlphabetInts(b *testing.B) {
	view := alphabetColumn(b, randomNullInts(1024, 10_000, 5))
	b.Run("numbers", func(b *testing.B) {
		ints, isNull := make([]int64, 1024), make([]bool, 1024)
		b.ReportAllocs()
		for b.Loop() {
			digits, _ := alphabetDigits(&view)
			if _, ok := alphabetInts(&view, &digits, 0, ints, isNull); !ok {
				b.Fatal("not read")
			}
		}
	})
	b.Run("text", func(b *testing.B) {
		var data []byte
		for b.Loop() {
			var state compactStreamSequentialState
			data = data[:0]
			for row := range 1024 {
				data, _ = state.appendAlphabet(data, &view, row)
			}
		}
	})
}
