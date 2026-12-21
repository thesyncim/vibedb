package storeio

import (
	"encoding/binary"
	"math"
	"strconv"
	"testing"
)

// prefixIntegerDescriptorBytes encodes a linear prefix-integer descriptor
// without admitting it.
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
		t.Fatalf("append prefix descriptor: %v", err)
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

// rejectedPrefixIntegerDescriptor requires admission to refuse a linear
// descriptor with a row outside the nonnegative int64 domain, then returns
// the unadmitted view so the arithmetic lanes' own guards stay covered.
func rejectedPrefixIntegerDescriptor(
	t testing.TB, count int, first, step int64,
	prefix, suffix string, width int,
) compactStreamView {
	t.Helper()
	raw := prefixIntegerDescriptorBytes(t, count, first, step, prefix, suffix, width)
	if _, err := openCompactStream(raw); err == nil {
		t.Fatalf("admitted descriptor count=%d first=%d step=%d", count, first, step)
	}
	view, ok := admittedCompactStream(raw)
	if !ok {
		t.Fatal("descriptor section bounds")
	}
	return view
}

func prefixIntegerSpellingValues(
	count int, first, step int64, prefix, suffix string, width int,
) [][]byte {
	values := make([][]byte, count)
	for row := range values {
		digits := strconv.AppendInt(nil, first+int64(row)*step, 10)
		if width > len(digits) {
			padded := make([]byte, width)
			for at := range padded[:width-len(digits)] {
				padded[at] = '0'
			}
			copy(padded[width-len(digits):], digits)
			digits = padded
		}
		value := append([]byte(prefix), digits...)
		values[row] = append(value, suffix...)
	}
	return values
}

func TestCompactBarePrefixIntegerNumericEquality(t *testing.T) {
	values := make([][]byte, 4)
	for row, value := range []uint64{
		999999999999999997,
		999999999999999998,
		999999999999999999,
		1000000000000000000,
	} {
		values[row] = strconv.AppendUint(nil, value, 10)
	}
	encoded, ok := encodeCompactPrefixInt(values)
	if !ok {
		t.Fatal("bare arithmetic prefix integer rejected")
	}
	view := compactCodecRoundTrip(t, encoded, values)
	if view.kind != compactStreamPrefixInt || view.data[0] != 2 ||
		len(view.data) != 18 || len(view.dictData) != 0 {
		t.Fatalf("bare arithmetic descriptor = kind=%d flags=%d data=%d dict=%d",
			view.kind, view.data[0], len(view.data), len(view.dictData))
	}
	for _, test := range []struct {
		needle int64
		want   int
	}{
		{needle: 999999999999999997, want: 1},
		{needle: 999999999999999999, want: 1},
		{needle: 1000000000000000000, want: 1},
		{needle: 999999999999999996, want: 0},
		{needle: -1, want: 0},
		{needle: math.MaxInt64, want: 0},
	} {
		got, supported := view.countIntegerEqual(test.needle)
		if !supported || got != test.want {
			t.Fatalf("integer needle=%d count=%d supported=%v want=%d",
				test.needle, got, supported, test.want)
		}
	}
	for _, test := range []struct {
		needle      string
		needleInt   int64
		needleIsInt bool
		want        int
	}{
		{needle: "999999999999999999", needleInt: 999999999999999999, needleIsInt: true, want: 1},
		{needle: "1e18", needleInt: 1000000000000000000, needleIsInt: true, want: 1},
		{needle: "1000000000000000000.0", needleInt: 1000000000000000000, needleIsInt: true, want: 1},
		{needle: "-0", needleInt: 0, needleIsInt: true, want: 0},
		{needle: "-1", needleInt: -1, needleIsInt: true, want: 0},
		{needle: "999999999999999999.5", needleInt: 0, needleIsInt: false, want: 0},
		{needle: "1e100", needleInt: 0, needleIsInt: false, want: 0},
	} {
		got, _, _, supported := view.countNumberEqual(
			[]byte(test.needle), test.needleInt, test.needleIsInt, nil, nil,
		)
		if !supported || got != test.want {
			t.Fatalf("number needle=%s count=%d supported=%v want=%d",
				test.needle, got, supported, test.want)
		}
	}
	fixedValues := [][]byte{
		[]byte("10000"), []byte("10001"), []byte("10002"), []byte("10003"),
	}
	fixedEncoded, ok := encodeCompactPrefixInt(fixedValues)
	if !ok {
		t.Fatal("fixed-width bare prefix integer rejected")
	}
	fixedView := compactCodecRoundTrip(t, fixedEncoded, fixedValues)
	if fixedView.data[0] != 3 || fixedView.data[1] != 5 {
		t.Fatalf("fixed-width bare descriptor flags=%d width=%d", fixedView.data[0], fixedView.data[1])
	}
	if got, supported := fixedView.countIntegerEqual(10002); !supported || got != 1 {
		t.Fatalf("fixed-width integer count=%d supported=%v", got, supported)
	}
	if got, _, _, supported := fixedView.countNumberEqual(
		[]byte("1.0002e4"), 10002, true, nil, nil,
	); !supported || got != 1 {
		t.Fatalf("fixed-width number count=%d supported=%v", got, supported)
	}
}

func TestCompactBarePrefixIntegerEqualityRejectsOtherForms(t *testing.T) {
	forms := []struct {
		name   string
		values [][]byte
	}{
		{
			name: "quoted",
			values: [][]byte{
				[]byte(`"1"`), []byte(`"2"`), []byte(`"3"`), []byte(`"4"`),
			},
		},
		{
			name: "affixed",
			values: [][]byte{
				[]byte("id:1"), []byte("id:2"), []byte("id:3"), []byte("id:4"),
			},
		},
		{
			name: "padded",
			values: [][]byte{
				[]byte("001"), []byte("002"), []byte("003"), []byte("004"),
			},
		},
		{
			name: "packed",
			values: [][]byte{
				[]byte("0"), []byte("1"), []byte("3"), []byte("6"),
				[]byte("10"), []byte("15"), []byte("21"), []byte("28"),
			},
		},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			encoded, ok := encodeCompactPrefixInt(form.values)
			if !ok {
				t.Fatal("prefix integer form rejected")
			}
			view := compactCodecRoundTrip(t, encoded, form.values)
			if got, supported := view.countIntegerEqual(2); supported || got != 0 {
				t.Fatalf("integer count=%d supported=%v for kind=%d flags=%d",
					got, supported, view.kind, view.data[0])
			}
			if got, _, _, supported := view.countNumberEqual(
				[]byte("2"), 2, true, nil, nil,
			); supported || got != 0 {
				t.Fatalf("number count=%d supported=%v for kind=%d flags=%d",
					got, supported, view.kind, view.data[0])
			}
		})
	}
}

func TestCompactBarePrefixIntegerEqualityDomainGuards(t *testing.T) {
	valid := []struct {
		name   string
		count  int
		first  int64
		step   int64
		needle int64
		want   int
	}{
		{name: "empty", count: 0, first: 7, step: math.MinInt64, needle: 7, want: 0},
		{name: "singleton", count: 1, first: math.MaxInt64, step: math.MinInt64, needle: math.MaxInt64, want: 1},
		{name: "constant", count: 4, first: 7, step: 0, needle: 7, want: 4},
		{name: "descending", count: 6, first: 10, step: -2, needle: 4, want: 1},
		{name: "upper-bound", count: 2, first: math.MaxInt64 - 1, step: 1, needle: math.MaxInt64, want: 1},
	}
	for _, test := range valid {
		t.Run(test.name, func(t *testing.T) {
			view := barePrefixIntegerDescriptor(t, test.count, test.first, test.step)
			got, supported := view.countIntegerEqual(test.needle)
			if !supported || got != test.want {
				t.Fatalf("count=%d first=%d step=%d got=%d supported=%v want=%d",
					test.count, test.first, test.step, got, supported, test.want)
			}
		})
	}
	for _, test := range []struct {
		name  string
		count int
		first int64
		step  int64
	}{
		{name: "negative-first", count: 4, first: -1, step: 1},
		{name: "positive-overflow", count: 3, first: math.MaxInt64 - 1, step: 1},
		{name: "negative-overflow", count: 3, first: 1, step: -1},
		{name: "minimum-step", count: 2, first: math.MaxInt64, step: math.MinInt64},
	} {
		t.Run(test.name, func(t *testing.T) {
			view := rejectedPrefixIntegerDescriptor(t, test.count, test.first, test.step, "", "", 0)
			if got, supported := view.countIntegerEqual(0); supported || got != 0 {
				t.Fatalf("malformed count=%d first=%d step=%d got=%d supported=%v",
					test.count, test.first, test.step, got, supported)
			}
			if got, _, _, supported := view.countNumberEqual(
				[]byte("1.5"), 0, false, nil, nil,
			); supported || got != 0 {
				t.Fatalf("malformed number count=%d supported=%v", got, supported)
			}
		})
	}
	paddedSingleton := barePrefixIntegerDescriptor(t, 1, 1, math.MinInt64)
	paddedSingleton.data[0], paddedSingleton.data[1] = 3, 3
	if got, supported := paddedSingleton.countIntegerEqual(1); supported || got != 0 {
		t.Fatalf("padded singleton count=%d supported=%v", got, supported)
	}
	zeroSingleton := barePrefixIntegerDescriptor(t, 1, 0, math.MinInt64)
	zeroSingleton.data[0], zeroSingleton.data[1] = 3, 1
	if got, supported := zeroSingleton.countIntegerEqual(0); !supported || got != 1 {
		t.Fatalf("zero singleton count=%d supported=%v", got, supported)
	}
	maxSingleton := barePrefixIntegerDescriptor(t, 1, math.MaxInt64, math.MinInt64)
	maxSingleton.data[0], maxSingleton.data[1] = 3, 19
	if got, supported := maxSingleton.countIntegerEqual(math.MaxInt64); !supported || got != 1 {
		t.Fatalf("maximum singleton count=%d supported=%v", got, supported)
	}
	mode2Width := barePrefixIntegerDescriptor(t, compactStreamRestart, 7, 1)
	mode2Width.data[1] = 9 // mode 2 ignores the historical width byte.
	if got, supported := mode2Width.countIntegerEqual(8); !supported || got != 1 {
		t.Fatalf("mode2 width byte count=%d supported=%v", got, supported)
	}
	view := barePrefixIntegerDescriptor(t, 4, 7, 1)
	view.data = view.data[:17]
	if got, supported := view.countIntegerEqual(7); supported || got != 0 {
		t.Fatalf("short arithmetic data count=%d supported=%v", got, supported)
	}
	view = barePrefixIntegerDescriptor(t, 4, 7, 1)
	view.dictDir = view.dictDir[:2]
	if got, supported := view.countIntegerEqual(7); supported || got != 0 {
		t.Fatalf("short dictionary directory count=%d supported=%v", got, supported)
	}
}

func TestCompactPrefixIntegerSpellingArithmeticShortcut(t *testing.T) {
	tests := []struct {
		name           string
		count          int
		first          int64
		step           int64
		width          int
		prefix, suffix string
		needle         string
		want           int
	}{
		{
			name:  "ascending-bare-threshold63",
			count: 63, first: 100, step: 1,
			prefix: "", suffix: "",
			needle: "130", want: 1,
		},
		{
			name:  "ascending-affixed-threshold64",
			count: 64, first: 100, step: 1,
			prefix: "id:", suffix: ":end",
			needle: "id:163:end", want: 1,
		},
		{
			name:  "descending-padded-affixed",
			count: 64, first: 200, step: -1, width: 3,
			prefix: "id:", suffix: ":end",
			needle: "id:137:end", want: 1,
		},
		{
			name:  "constant-padded-affixed",
			count: 64, first: 7, step: 0, width: 3,
			prefix: "id:", suffix: ":end",
			needle: "id:007:end", want: 64,
		},
		{
			name:  "affixed-miss",
			count: 64, first: 100, step: 1,
			prefix: "id:", suffix: ":end",
			needle: "id:164:end", want: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			values := prefixIntegerSpellingValues(
				test.count, test.first, test.step,
				test.prefix, test.suffix, test.width,
			)
			encoded, ok := encodeCompactPrefixInt(values)
			if !ok {
				t.Fatal("prefix integer spelling fixture rejected")
			}
			view := compactCodecRoundTrip(t, encoded, values)
			if view.kind != compactStreamPrefixInt || view.data[0]&2 == 0 {
				t.Fatalf("fixture kind=%d flags=%d", view.kind, view.data[0])
			}
			got, supported := view.countPrefixIntegerEqual([]byte(test.needle))
			if !supported || got != test.want {
				t.Fatalf("needle=%q count=%d supported=%v want=%d",
					test.needle, got, supported, test.want)
			}
		})
	}

	values := prefixIntegerSpellingValues(64, 100, 1, "id:", ":end", 0)
	encoded, ok := encodeCompactPrefixInt(values)
	if !ok {
		t.Fatal("affixed mismatch fixture rejected")
	}
	view := compactCodecRoundTrip(t, encoded, values)
	mode2Values := prefixIntegerSpellingValues(64, 9, 1, "id:", ":end", 0)
	mode2Encoded, ok := encodeCompactPrefixInt(mode2Values)
	if !ok {
		t.Fatal("variable-width mode2 fixture rejected")
	}
	mode2View := compactCodecRoundTrip(t, mode2Encoded, mode2Values)
	if mode2View.data[0] != 2 {
		t.Fatalf("variable-width fixture flags=%d want mode2", mode2View.data[0])
	}
	mode2View.data[1] = 9 // mode 2 spelling admission ignores the width byte.
	if got, supported := mode2View.countPrefixIntegerEqual([]byte("id:42:end")); !supported || got != 1 {
		t.Fatalf("mode2 spelling width byte count=%d supported=%v", got, supported)
	}
	for _, needle := range []string{"other:163:end", "id:0100:end", "id:163:other"} {
		if got, supported := view.countPrefixIntegerEqual([]byte(needle)); supported || got != 0 {
			t.Fatalf("needle=%q count=%d supported=%v for mismatch", needle, got, supported)
		}
	}

	padded := prefixIntegerSpellingValues(64, 200, -1, "id:", ":end", 3)
	encoded, ok = encodeCompactPrefixInt(padded)
	if !ok {
		t.Fatal("padded width mismatch fixture rejected")
	}
	view = compactCodecRoundTrip(t, encoded, padded)
	if got, supported := view.countPrefixIntegerEqual([]byte("id:37:end")); supported || got != 0 {
		t.Fatalf("padded width mismatch count=%d supported=%v", got, supported)
	}
}

// TestCompactPrefixIntegerSpellingArithmeticOverflowFallback: admission
// refuses a descriptor whose rows leave the nonnegative int64 domain; the
// spelling count still evaluates an unadmitted one row by row.
func TestCompactPrefixIntegerSpellingArithmeticOverflowFallback(t *testing.T) {
	view := rejectedPrefixIntegerDescriptor(
		t, compactStreamRestart, math.MaxInt64, 1, "id:", ":end", 0,
	)
	got, supported := view.countPrefixIntegerEqual(
		[]byte("id:9223372036854775807:end"),
	)
	if !supported || got != 1 {
		t.Fatalf("overflow endpoint count=%d supported=%v want=1,true", got, supported)
	}

	view = rejectedPrefixIntegerDescriptor(t, compactStreamRestart, 0, -1, "id:", ":end", 0)
	got, supported = view.countPrefixIntegerEqual([]byte("id:0:end"))
	if !supported || got != 1 {
		t.Fatalf("underflow endpoint count=%d supported=%v want=1,true", got, supported)
	}
}

func prefixIntegerOrderedExpected(
	count int, first, step, needle int64, op UnifiedIntegerOrder,
) int {
	matched := 0
	for row := 0; row < count; row++ {
		value := first + step*int64(row)
		match := false
		switch op {
		case UnifiedIntegerLess:
			match = value < needle
		case UnifiedIntegerLessEqual:
			match = value <= needle
		case UnifiedIntegerGreater:
			match = value > needle
		case UnifiedIntegerGreaterEqual:
			match = value >= needle
		}
		if match {
			matched++
		}
	}
	return matched
}

func TestCompactBarePrefixIntegerOrderedIntervalExtrema(t *testing.T) {
	fixtures := []struct {
		name  string
		count int
		first int64
		step  int64
	}{
		{name: "empty", count: 0, first: 7, step: math.MinInt64},
		{name: "singleton-min-step", count: 1, first: math.MaxInt64, step: math.MinInt64},
		{name: "ascending", count: 64, first: 10, step: 3},
		{name: "descending", count: 64, first: 199, step: -3},
		{name: "constant", count: 64, first: 7, step: 0},
		{name: "maximum-endpoint", count: 64, first: math.MaxInt64 - 63, step: 1},
	}
	needles := []int64{math.MinInt64, -1, 0, 1, 7, 10, 100, math.MaxInt64 - 1, math.MaxInt64}
	intervals := []UnifiedIntegerInterval{
		{Lower: math.MinInt64, Upper: -1},
		{Lower: -1, Upper: 0},
		{Lower: 0, Upper: 1},
		{Lower: 10, Upper: 100},
		{Lower: 100, Upper: 10},
		{Lower: 1, UpperUnbounded: true},
		{Lower: math.MaxInt64, Upper: math.MaxInt64, UpperUnbounded: true},
	}
	for _, fixture := range fixtures {
		fixture := fixture
		t.Run(fixture.name, func(t *testing.T) {
			view := barePrefixIntegerDescriptor(t, fixture.count, fixture.first, fixture.step)
			for _, needle := range needles {
				for op := UnifiedIntegerLess; op <= UnifiedIntegerGreaterEqual; op++ {
					want := prefixIntegerOrderedExpected(
						fixture.count, fixture.first, fixture.step, needle, op,
					)
					got, supported := view.countIntegerOrdered(needle, op)
					if !supported || got != want {
						t.Fatalf("needle=%d op=%d got=%d supported=%v want=%d",
							needle, op, got, supported, want)
					}
				}
			}
			for _, interval := range intervals {
				want := 0
				for row := 0; row < fixture.count; row++ {
					value := fixture.first + fixture.step*int64(row)
					if value >= interval.Lower &&
						(interval.UpperUnbounded || value < interval.Upper) {
						want++
					}
				}
				got, supported := view.countIntegerInterval(interval)
				if !supported || got != want {
					t.Fatalf("interval=%+v got=%d supported=%v want=%d",
						interval, got, supported, want)
				}
			}
			minimum, maximum := fixture.first, fixture.first
			if fixture.count == 0 {
				minimum, maximum = 0, 0
			}
			for row := 1; row < fixture.count; row++ {
				value := fixture.first + fixture.step*int64(row)
				minimum = min(minimum, value)
				maximum = max(maximum, value)
			}
			gotMin, gotMax, found, supported := view.countIntegerExtrema()
			if !supported || found != (fixture.count != 0) || gotMin != minimum || gotMax != maximum {
				t.Fatalf("extrema=(%d,%d,%v,%v) want=(%d,%d,%v,true)",
					gotMin, gotMax, found, supported, minimum, maximum, fixture.count != 0)
			}
		})
	}

	mode2 := barePrefixIntegerDescriptor(t, 64, 9, 1)
	mode2.data[1] = 9 // mode 2 ignores the historical width byte.
	if got, supported := mode2.countIntegerOrdered(42, UnifiedIntegerOrder(99)); supported || got != 0 {
		t.Fatalf("invalid op result=%d supported=%v", got, supported)
	}
	if got, supported := mode2.countIntegerOrdered(42, UnifiedIntegerGreaterEqual); !supported || got != 31 {
		t.Fatalf("mode2 width ordered count=%d supported=%v", got, supported)
	}
	if got, supported := mode2.countIntegerInterval(UnifiedIntegerInterval{Lower: 42, Upper: 43}); !supported || got != 1 {
		t.Fatalf("mode2 width interval count=%d supported=%v", got, supported)
	}
	if gotMin, gotMax, found, supported := mode2.countIntegerExtrema(); !supported || !found || gotMin != 9 || gotMax != 72 {
		t.Fatalf("mode2 width extrema=(%d,%d,%v,%v)", gotMin, gotMax, found, supported)
	}

	inactive := prefixIntegerSpellingValues(64, 100, 1, "", "", 3)
	encoded, ok := encodeCompactPrefixInt(inactive)
	if !ok {
		t.Fatal("inactive-padding fixture rejected")
	}
	inactiveView := compactCodecRoundTrip(t, encoded, inactive)
	if inactiveView.data[0] != 3 {
		t.Fatalf("inactive-padding flags=%d want mode3", inactiveView.data[0])
	}
	if got, supported := inactiveView.countIntegerOrdered(130, UnifiedIntegerGreaterEqual); !supported || got != 34 {
		t.Fatalf("inactive-padding ordered count=%d supported=%v", got, supported)
	}
	if gotMin, gotMax, found, supported := inactiveView.countIntegerExtrema(); !supported || !found || gotMin != 100 || gotMax != 163 {
		t.Fatalf("inactive-padding extrema=(%d,%d,%v,%v)", gotMin, gotMax, found, supported)
	}
}

func TestCompactPrefixIntegerOrderedIntervalExtremaDeclines(t *testing.T) {
	active := prefixIntegerSpellingValues(64, 1, 1, "", "", 3)
	encoded, ok := encodeCompactPrefixInt(active)
	if !ok {
		t.Fatal("active-padding fixture rejected")
	}
	activeView := compactCodecRoundTrip(t, encoded, active)
	affixed := prefixIntegerSpellingValues(64, 100, 1, "id:", ":end", 0)
	encoded, ok = encodeCompactPrefixInt(affixed)
	if !ok {
		t.Fatal("affixed fixture rejected")
	}
	affixedView := compactCodecRoundTrip(t, encoded, affixed)
	overflow := rejectedPrefixIntegerDescriptor(t, 64, math.MaxInt64, 1, "", "", 0)
	for _, test := range []struct {
		name string
		view compactStreamView
	}{
		{name: "active-padding", view: activeView},
		{name: "affixed", view: affixedView},
		{name: "overflow", view: overflow},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got, supported := test.view.countIntegerOrdered(100, UnifiedIntegerGreaterEqual); supported || got != 0 {
				t.Fatalf("ordered count=%d supported=%v", got, supported)
			}
			if got, supported := test.view.countIntegerInterval(
				UnifiedIntegerInterval{Lower: 1, Upper: 2},
			); supported || got != 0 {
				t.Fatalf("interval count=%d supported=%v", got, supported)
			}
			if minimum, maximum, found, supported := test.view.countIntegerExtrema(); supported || found || minimum != 0 || maximum != 0 {
				t.Fatalf("extrema=(%d,%d,%v,%v)", minimum, maximum, found, supported)
			}
		})
	}

	malformed := barePrefixIntegerDescriptor(t, 0, 7, 0)
	malformed.data = malformed.data[:17]
	if got, supported := malformed.countIntegerOrdered(0, UnifiedIntegerGreaterEqual); supported || got != 0 {
		t.Fatalf("malformed empty ordered count=%d supported=%v", got, supported)
	}
	if got, supported := malformed.countIntegerInterval(UnifiedIntegerInterval{Lower: 0, Upper: 1}); supported || got != 0 {
		t.Fatalf("malformed empty interval count=%d supported=%v", got, supported)
	}
	if minimum, maximum, found, supported := malformed.countIntegerExtrema(); supported || found || minimum != 0 || maximum != 0 {
		t.Fatalf("malformed empty extrema=(%d,%d,%v,%v)", minimum, maximum, found, supported)
	}
}

func TestPlainLinearIntegerDecoding(t *testing.T) {
	for _, tc := range []struct {
		first, step    int64
		width          int
		prefix, suffix string
		linear         bool
	}{
		{0, 1, 0, "", "", true}, {199, -1, 3, "", "", true}, {100, 1, 3, "", "", true},
		{math.MaxInt64, -1, 19, "", "", true}, {90, 1, 3, "", "", false},
		{120, -1, 3, "", "", false}, {100, 1, 3, "-", "", false},
		{100, 1, 3, "\"", "...", false},
	} {
		v := prefixIntegerDescriptor(t, 33, tc.first, tc.step, tc.prefix, tc.suffix, tc.width)
		if _, _, linear := v.barePrefixIntegerArithmetic(); linear != tc.linear {
			t.Fatalf("linear %v", tc)
		}
		var dec integerStreamFastDecoder
		exact := prepareIntegerStreamFast(v, &dec)
		if tc.linear && (!exact || dec.kind != intFastRankAffine) {
			t.Fatalf("missed affine %v", tc)
		}
		var values [32]int64
		for i := range v.count {
			raw, ok := v.appendValue(nil, i)
			if !ok {
				t.Fatal(tc)
			}
			want, valid := unifiedCanonicalInt64Value(raw)
			got, accepted := unifiedCompactIntegerValue(v, i)
			if accepted != valid || valid && got != want {
				t.Fatalf("decode %q got %d,%v want %d,%v", raw, got, accepted, want, valid)
			}
			if exact {
				if i%32 == 0 && !dec.decodeBatch(i, min(32, v.count-i), &values) {
					t.Fatal(tc)
				}
				if !valid || values[i%32] != want {
					t.Fatalf("batch %q", raw)
				}
			}
			var buf [64]byte
			var field UnifiedProjectionField
			if _, ok := compactProjectionPrefixFieldAt(&v, i, buf[:0], &field, nil); !ok {
				t.Fatal(tc)
			}
			if field.Kind == UnifiedProjectionFieldInteger {
				if !valid || field.Integer != want {
					t.Fatalf("lossy projection %q", raw)
				}
			} else if string(field.JSON) != string(raw) {
				t.Fatalf("projection %q vs %q", field.JSON, raw)
			}
		}
	}
}
