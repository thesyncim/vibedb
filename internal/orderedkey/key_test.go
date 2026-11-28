package orderedkey

import (
	"bytes"
	"math"
	"math/big"
	"slices"
	"strconv"
	"testing"
)

func testScalar(t *testing.T, text string, direction Direction) []byte {
	t.Helper()
	var (
		key []byte
		ok  bool
	)
	switch text[0] {
	case 'n':
		key, ok = AppendNull(nil, direction)
	case 'f':
		key, ok = AppendBool(nil, false, direction)
	case 't':
		key, ok = AppendBool(nil, true, direction)
	case '"':
		key, ok = AppendJSONString(nil, []byte(text), direction)
	default:
		key, ok = AppendNumber(nil, []byte(text), direction)
	}
	if !ok {
		t.Fatalf("encode %q", text)
	}
	return key
}

func TestNumberCanonicalEquality(t *testing.T) {
	equivalent := [][]string{
		{"0", "-0", "0.0", "0e999999999999999999999999"},
		{"1", "1.0", "1.00e0", "0.1e1", "10e-1"},
		{"100", "1e2", "100.000", "0.001e5"},
		{"-12.5", "-12.50", "-125e-1", "-0.125e2"},
		{
			"1e9223372036854775808",
			"0.1e9223372036854775809",
			"10e9223372036854775807",
		},
		{
			"1e-9223372036854775809",
			"0.1e-9223372036854775808",
			"10e-9223372036854775810",
		},
	}
	for _, group := range equivalent {
		want := testScalar(t, group[0], Ascending)
		for _, text := range group[1:] {
			if got := testScalar(t, text, Ascending); !bytes.Equal(got, want) {
				t.Fatalf("%q and %q differ:\n%x\n%x", group[0], text, want, got)
			}
		}
	}
}

func TestCompoundPrefixAndDirection(t *testing.T) {
	prefix, ok := AppendString(nil, []byte("PT"), Ascending)
	if !ok {
		t.Fatal("prefix")
	}
	key := append([]byte(nil), prefix...)
	key, ok = AppendNumber(key, []byte("42"), Descending)
	if !ok || !bytes.HasPrefix(key, prefix) {
		t.Fatalf("compound prefix: %x, %x", prefix, key)
	}
}

func TestRejectsMalformedValues(t *testing.T) {
	dst := []byte{1, 2, 3}
	numbers := [][]byte{
		{}, []byte("-"), []byte("01"), []byte("1."), []byte("1e"),
	}
	for _, number := range numbers {
		got, ok := AppendNumber(dst, number, Ascending)
		if ok || !slices.Equal(got, dst) {
			t.Fatalf("%q: got %x, %v", number, got, ok)
		}
	}
	strings := [][]byte{
		[]byte(`"`), []byte(`"\x"`), []byte(`"\ud800"`),
		[]byte(`"a"b"`),
		{'"', 0x01, '"'},
	}
	for _, value := range strings {
		got, ok := AppendJSONString(dst, value, Ascending)
		if ok || !slices.Equal(got, dst) {
			t.Fatalf("%q: got %x, %v", value, got, ok)
		}
	}
}

func TestEncodedSizeMatchesAppend(t *testing.T) {
	for _, value := range [][]byte{
		[]byte("0"),
		[]byte("-0.000"),
		[]byte("1"),
		[]byte("-123456.7500e-2"),
		[]byte("1e9223372036854775806"),
		[]byte("1e9223372036854775807"),
		[]byte("1e9223372036854775808"),
		[]byte("1e-9223372036854775808"),
		[]byte("1e999999999999999999999999"),
		[]byte("0.01e9223372036854775808"),
		[]byte("1000000000000000000000000000000000000000"),
	} {
		size, ok := NumberEncodedSize(value)
		key, appended := AppendNumber(nil, value, Ascending)
		if ok != appended || ok && size != len(key) {
			t.Fatalf(
				"NumberEncodedSize(%q) = (%d, %t), append = (%d, %t)",
				value, size, ok, len(key), appended,
			)
		}
	}
	for _, value := range [][]byte{
		[]byte(""),
		[]byte("plain"),
		[]byte("embedded\x00nul"),
		[]byte("Olá"),
		{0xff},
	} {
		size, ok := StringEncodedSize(value)
		key, appended := AppendString(nil, value, Ascending)
		if ok != appended || ok && size != len(key) {
			t.Fatalf(
				"StringEncodedSize(%q) = (%d, %t), append = (%d, %t)",
				value, size, ok, len(key), appended,
			)
		}
	}
	for _, raw := range [][]byte{
		[]byte(`""`),
		[]byte(`"plain"`),
		[]byte(`"embedded\u0000nul"`),
		[]byte(`"\ud83d\ude00"`),
		[]byte(`"\ud800"`),
		[]byte(`"\x"`),
	} {
		size, ok := JSONStringEncodedSize(raw)
		key, appended := AppendJSONString(nil, raw, Ascending)
		if ok != appended || ok && size != len(key) {
			t.Fatalf(
				"JSONStringEncodedSize(%q) = (%d, %t), append = (%d, %t)",
				raw, size, ok, len(key), appended,
			)
		}
	}
}

func TestAdjustedExponentArithmeticMatchesBigInt(t *testing.T) {
	explicit := []string{
		"0",
		"1",
		"-1",
		"9223372036854775806",
		"9223372036854775807",
		"9223372036854775808",
		"-9223372036854775807",
		"-9223372036854775808",
		"-9223372036854775809",
		"18446744073709551616",
		"-18446744073709551616",
		"999999999999999999999999999999999999999999",
		"-999999999999999999999999999999999999999999",
	}
	deltas := []int64{
		math.MinInt64, math.MinInt64 + 1, -101, -2, -1, 0, 1, 2, 101,
		math.MaxInt64 - 1, math.MaxInt64,
	}
	for _, text := range explicit {
		_, _, _, _, parsed, ok := numberParts([]byte("1e" + text))
		if !ok {
			t.Fatalf("parse exponent %s", text)
		}
		for _, delta := range deltas {
			adjusted := makeAdjustedExponent(parsed, delta)
			var got string
			if adjusted.compact {
				got = strconv.FormatInt(adjusted.value, 10)
			} else {
				magnitude := appendMagnitude(nil, adjusted)
				if adjusted.negative {
					got = "-"
				}
				got += string(magnitude)
			}
			want, parsedOK := new(big.Int).SetString(text, 10)
			if !parsedOK {
				t.Fatalf("big.Int parse %s", text)
			}
			want.Add(want, big.NewInt(delta))
			if got != want.String() {
				t.Fatalf("%s + %d = %s, want %s", text, delta, got, want)
			}
		}
	}
}

func TestZeroAllocation(t *testing.T) {
	dst := make([]byte, 0, 256)
	if allocations := testing.AllocsPerRun(1000, func() {
		var ok bool
		dst, ok = AppendJSONString(dst[:0], []byte(`"customer\u0000name"`), Ascending)
		if !ok {
			panic("string")
		}
		if size, ok := JSONStringEncodedSize(
			[]byte(`"customer\u0000name"`),
		); !ok || size == 0 {
			panic("string size")
		}
		dst, ok = AppendNumber(dst, []byte("-123456.7500e-2"), Descending)
		if !ok {
			panic("number")
		}
		dst, ok = AppendNumber(dst, []byte("0.1e999999999999999999999999"), Ascending)
		if !ok {
			panic("wide number")
		}
		dst, ok = AppendBool(dst, true, Ascending)
		if !ok {
			panic("bool")
		}
	}); allocations != 0 {
		t.Fatalf("allocations = %v", allocations)
	}
}

func TestBase100PackedSizesAndOrder(t *testing.T) {
	// Verify compact base-100 byte sizes (2 decimal digits per mantissa byte).
	sizeCases := []struct {
		num      string
		wantSize int
	}{
		{"0", 2},
		{"1", 6},                       // tag + sign + exp(2) + 1 pair + term
		{"42", 6},                      // 2 digits -> 1 pair (was 7 bytes)
		{"1234567", 9},                 // 7 digits -> 4 pairs (was 12 bytes)
		{"9223372036854775807", 15},    // 19 digits -> 10 pairs (was 24 bytes)
		{"-9223372036854775808", 15},   // 19 digits -> 10 pairs (was 24 bytes)
		{"1" + string(bytes.Repeat([]byte{'2'}, 98)) + "3", 55}, // 100 digits -> 50 pairs (was 105 bytes)
	}
	for _, tc := range sizeCases {
		got, ok := AppendNumber(nil, []byte(tc.num), Ascending)
		if !ok {
			t.Fatalf("AppendNumber(%q) failed", tc.num)
		}
		if len(got) != tc.wantSize {
			t.Fatalf("len(AppendNumber(%q)) = %d, want %d (hex=%x)", tc.num, len(got), tc.wantSize, got)
		}
		sz, ok := NumberEncodedSize([]byte(tc.num))
		if !ok || sz != tc.wantSize {
			t.Fatalf("NumberEncodedSize(%q) = (%d, %v), want (%d, true)", tc.num, sz, ok, tc.wantSize)
		}
		gotStr, ok := AppendNumberString(nil, tc.num, Ascending)
		if !ok || !bytes.Equal(gotStr, got) {
			t.Fatalf("AppendNumberString(%q) mismatch: %x vs %x", tc.num, gotStr, got)
		}
		end, ok := AscendingNumberEnd(got, 0)
		if !ok || end != len(got) {
			t.Fatalf("AscendingNumberEnd(%q) = (%d, %v), want (%d, true)", tc.num, end, ok, len(got))
		}
	}

	// Strictly ascending list covering huge exponents, 100-digit decimals (odd & even),
	// base-100 prefix boundaries, subnormals, and zero.
	d99a := "1." + string(bytes.Repeat([]byte{'2'}, 97)) + "1"
	d100a := "1." + string(bytes.Repeat([]byte{'2'}, 97)) + "11"
	d100b := "1." + string(bytes.Repeat([]byte{'2'}, 97)) + "12"
	d99b := "1." + string(bytes.Repeat([]byte{'2'}, 97)) + "2"

	ordered := []string{
		"-1e999999999999999999999999",
		"-1e9223372036854775808",
		"-1e9223372036854775807",
		"-9223372036854775808",
		"-" + d99b,
		"-" + d100b,
		"-" + d100a,
		"-" + d99a,
		"-1.21",
		"-1.2001",
		"-1.2",
		"-1.19",
		"-1.01",
		"-1.001",
		"-1",
		"-2.2250738585072014e-308",
		"-5e-324",
		"-1e-9223372036854775808",
		"-1e-999999999999999999999999",
		"0",
		"1e-999999999999999999999999",
		"1e-9223372036854775808",
		"5e-324",
		"2.2250738585072014e-308",
		"1",
		"1.001",
		"1.01",
		"1.19",
		"1.2",
		"1.2001",
		"1.21",
		d99a,
		d100a,
		d100b,
		d99b,
		"9223372036854775807",
		"1e9223372036854775807",
		"1e9223372036854775808",
		"1e999999999999999999999999",
	}

	for _, dir := range []Direction{Ascending, Descending} {
		encoded := make([][]byte, len(ordered))
		for i, text := range ordered {
			key, ok := AppendNumber(nil, []byte(text), dir)
			if !ok {
				t.Fatalf("AppendNumber(%q, %v) failed", text, dir)
			}
			encoded[i] = key
			// Round-trip check
			c, out, next, err := DecodeComponent(nil, key, 0)
			if err != nil || next != len(key) || c.Kind != KindNumber {
				t.Fatalf("DecodeComponent(%q, %v): err=%v next=%d/%d kind=%v", text, dir, err, next, len(key), c.Kind)
			}
			again, ok := AppendNumber(nil, out[c.PayloadStart:c.PayloadEnd], dir)
			if !ok || !bytes.Equal(again, key) {
				t.Fatalf("re-encode mismatch for %q (%v): %q", text, dir, out[c.PayloadStart:c.PayloadEnd])
			}
			// AscendingNumberEnd must agree for Ascending and reject Descending.
			end, endOK := AscendingNumberEnd(key, 0)
			if dir == Ascending {
				if !endOK || end != len(key) {
					t.Fatalf("AscendingNumberEnd(%q) = (%d, %v), want (%d, true)", text, end, endOK, len(key))
				}
			} else if endOK {
				t.Fatalf("AscendingNumberEnd accepted descending key for %q", text)
			}
		}
		for i := 0; i < len(encoded); i++ {
			for j := i + 1; j < len(encoded); j++ {
				cmp := bytes.Compare(encoded[i], encoded[j])
				want := -1
				if dir == Descending {
					want = 1
				}
				if cmp != want {
					t.Fatalf("dir=%v order mismatch: %q (%x) vs %q (%x): cmp=%d want=%d",
						dir, ordered[i], encoded[i], ordered[j], encoded[j], cmp, want)
				}
			}
		}
	}
}

func TestStringFastPathOrderAndRoundTrip(t *testing.T) {
	ordered := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		{0x00, 0x00, 0x00},
		{0x00, 'a'},
		[]byte("Olá"),
		{'a'},
		{'a', 0x00},
		{'a', 0x00, 0x00},
		{'a', 0x00, 'b'},
		{'a', 0x01},
		[]byte("olá"),
		bytes.Repeat([]byte{'x'}, 128),
		append(bytes.Repeat([]byte{'x'}, 128), 0x00),
		append(append(bytes.Repeat([]byte{'x'}, 128), 0x00), bytes.Repeat([]byte{'y'}, 128)...),
		bytes.Repeat([]byte{'x'}, 256),
		[]byte("zó"),
	}
	for _, dir := range []Direction{Ascending, Descending} {
		encoded := make([][]byte, len(ordered))
		for i, s := range ordered {
			key, ok := AppendString(nil, s, dir)
			if !ok {
				t.Fatalf("AppendString(%q, %v) failed", s, dir)
			}
			sz, ok := StringEncodedSize(s)
			if !ok || sz != len(key) {
				t.Fatalf("StringEncodedSize(%q) = (%d, %v), want %d", s, sz, ok, len(key))
			}
			c, out, next, err := DecodeComponent(nil, key, 0)
			if err != nil || next != len(key) || c.Kind != KindString {
				t.Fatalf("DecodeComponent(%q, %v): err=%v next=%d/%d", s, dir, err, next, len(key))
			}
			if !bytes.Equal(out[c.PayloadStart:c.PayloadEnd], s) {
				t.Fatalf("round-trip mismatch for %q (%v): got %q", s, dir, out[c.PayloadStart:c.PayloadEnd])
			}
			encoded[i] = key
		}
		for i := 0; i < len(encoded); i++ {
			for j := i + 1; j < len(encoded); j++ {
				cmp := bytes.Compare(encoded[i], encoded[j])
				want := -1
				if dir == Descending {
					want = 1
				}
				if cmp != want {
					t.Fatalf("dir=%v string order mismatch: %q vs %q: cmp=%d want=%d",
						dir, ordered[i], ordered[j], cmp, want)
				}
			}
		}
	}
}

func TestWideExponentCarryBorrowAndMantissaSpans(t *testing.T) {
	// Exercise wide-exponent add/subtract fast paths (len > 19 / len > 20)
	// including full-width carry (999...9 + delta) and full-width borrow
	// (1000...0 - delta), plus all mantissa span shapes (pure int, pure frac,
	// spanning decimal point, odd & even lengths).
	nines20 := string(bytes.Repeat([]byte{'9'}, 20))
	nines200 := string(bytes.Repeat([]byte{'9'}, 200))
	zeros20 := string(bytes.Repeat([]byte{'0'}, 20))
	zeros200 := string(bytes.Repeat([]byte{'0'}, 200))

	cases := []struct {
		text      string
		wantCanon string
	}{
		// Full-width carry: 1e999...9 -> 0.1e(1000...0)
		{"1e" + nines20, "0.1e1" + zeros20},
		{"123e" + nines20, "0.123e1" + string(bytes.Repeat([]byte{'0'}, 19)) + "2"},
		{"1e" + nines200, "0.1e1" + zeros200},
		{"-1e" + nines200, "-0.1e1" + zeros200},
		// Partial carry into middle digit
		{"12e123456789012345678999", "0.12e123456789012345679001"},
		// No-carry wide add
		{"123e12345678901234567890", "0.123e12345678901234567893"},
		// Full-width borrow dropping leading digit: 0.01e(1000...0) -> delta=-1 -> 0.1e(999...9)
		{"0.01e1" + zeros20, "0.1e" + nines20},
		{"0.01e1" + zeros200, "0.1e" + nines200},
		{"-0.01e1" + zeros200, "-0.1e" + nines200},
		// Borrow into middle digit without dropping length
		{"0.001e2" + zeros200, "0.1e1" + string(bytes.Repeat([]byte{'9'}, 199)) + "8"},
		// No-borrow wide subtract
		{"0.01e123456789012345678905", "0.1e123456789012345678904"},
		// Negative wide exponent with positive delta (subtract) and negative delta (add)
		{"12e-1" + zeros200, "0.12e-" + string(bytes.Repeat([]byte{'9'}, 199)) + "8"},
		{"0.01e-" + nines200, "0.1e-1" + zeros200},
		// Spanning decimal point odd/even combinations
		{"1.2", "1.2"},
		{"1.23", "1.23"},
		{"12.3", "12.3"},
		{"12.34", "12.34"},
		{"123.4567", "123.4567"},
		{"-123.456", "-123.456"},
		{"0.000123", "0.000123"},
		{"-0.0001234", "-0.0001234"},
	}

	for _, tc := range cases {
		for _, dir := range []Direction{Ascending, Descending} {
			gotBytes, ok := AppendNumber(nil, []byte(tc.text), dir)
			if !ok {
				t.Fatalf("AppendNumber(%q, %v) failed", tc.text, dir)
			}
			gotStr, ok := AppendNumberString(nil, tc.text, dir)
			if !ok || !bytes.Equal(gotBytes, gotStr) {
				t.Fatalf("AppendNumberString(%q, %v) mismatch", tc.text, dir)
			}
			sz, ok := NumberEncodedSize([]byte(tc.text))
			if !ok || sz != len(gotBytes) {
				t.Fatalf("NumberEncodedSize(%q) = (%d, %v), want %d", tc.text, sz, ok, len(gotBytes))
			}
			c, out, next, err := DecodeComponent(nil, gotBytes, 0)
			if err != nil || next != len(gotBytes) || c.Kind != KindNumber {
				t.Fatalf("DecodeComponent(%q, %v): err=%v next=%d/%d", tc.text, dir, err, next, len(gotBytes))
			}
			if got := string(out[c.PayloadStart:c.PayloadEnd]); got != tc.wantCanon {
				t.Fatalf("DecodeComponent(%q, %v) = %q, want %q", tc.text, dir, got, tc.wantCanon)
			}
			if dir == Ascending {
				end, ok := AscendingNumberEnd(gotBytes, 0)
				if !ok || end != len(gotBytes) {
					t.Fatalf("AscendingNumberEnd(%q) = (%d, %v), want (%d, true)", tc.text, end, ok, len(gotBytes))
				}
			}
		}
	}
}
