package replicatedstate

import (
	"math"
	"math/big"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

func legacyAppendBigJSONIntegerDelta(dst, current []byte, delta int64) ([]byte, bool) {
	if !jsonIntegerSpelling(current) {
		return nil, false
	}
	value, ok := new(big.Int).SetString(string(current), 10)
	if !ok {
		return nil, false
	}
	value.Add(value, big.NewInt(delta))
	return value.Append(dst, 10), true
}

func TestAppendJSONIntegerDelta128ZeroAllocsAndParity(t *testing.T) {
	cases := []struct {
		current string
		delta   int64
	}{
		{"9223372036854775807", 1},
		{"9223372036854775807", 9223372036854775807},
		{"-9223372036854775808", -1},
		{"-9223372036854775808", math.MinInt64},
		{"18446744073709551615", 1},
		{"-18446744073709551615", math.MaxInt64},
		{"-5", 10},
		{"5", -10},
		{"0", 0},
		{"-0", -5},
		{"340282366920938463463374607431768211455", 1},
		{"-340282366920938463463374607431768211455", -1},
		{"123456789012345678901234567890123456789012345", -99},
	}
	var buf1, buf2 [128]byte
	for _, tc := range cases {
		got, ok1 := appendJSONIntegerDelta(buf1[:0], []byte(tc.current), tc.delta)
		want, ok2 := legacyAppendBigJSONIntegerDelta(buf2[:0], []byte(tc.current), tc.delta)
		if ok1 != ok2 || string(got) != string(want) {
			t.Fatalf("delta(%s, %d): got (%q, %v), want (%q, %v)", tc.current, tc.delta, got, ok1, want, ok2)
		}
	}

	overflow := []byte("9223372036854775807")
	wide := []byte("123456789012345678901234567890")
	for _, tc := range []struct {
		name string
		cur  []byte
		d    int64
	}{
		{"int64_overflow", overflow, 42},
		{"int128_wide", wide, -123456789},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(500, func() {
				if _, ok := appendJSONIntegerDelta(buf1[:0], tc.cur, tc.d); !ok {
					t.Fatal("failed")
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkAppendJSONIntegerDelta(b *testing.B) {
	overflow := []byte("9223372036854775807")
	wide := []byte("123456789012345678901234567890")
	huge := []byte("123456789012345678901234567890123456789012345")
	var buf [128]byte

	b.Run("int64_overflow", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := appendJSONIntegerDelta(buf[:0], overflow, 42); !ok {
				b.Fatal("failed")
			}
		}
	})
	b.Run("int128_wide", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := appendJSONIntegerDelta(buf[:0], wide, -123456789); !ok {
				b.Fatal("failed")
			}
		}
	})
	b.Run("huge_big", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := appendJSONIntegerDelta(buf[:0], huge, -99); !ok {
				b.Fatal("failed")
			}
		}
	})
}

func BenchmarkMaterializeJSONInt64Delta(b *testing.B) {
	document := []byte(`{"score":41,"total":10}`)
	single, err := replication.AppendJSONInt64Delta(nil, "score", 1)
	if err != nil {
		b.Fatal(err)
	}
	multiple, err := replication.AppendJSONInt64Deltas(nil, []replication.JSONInt64DeltaField{
		{Column: "score", Delta: 1}, {Column: "total", Delta: -2},
	})
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		descriptor []byte
	}{{"single", single}, {"multiple", multiple}} {
		b.Run(tc.name, func(b *testing.B) {
			var scratch canonicalMutationScratch
			defer scratch.release()
			scratch.materializeJSONInt64Delta(document, tc.descriptor, 1024)
			b.ReportAllocs()
			for b.Loop() {
				scratch.begin(replication.CommandView{}, nil)
				out, code := scratch.materializeJSONInt64Delta(document, tc.descriptor, 1024)
				if code != ResultApplied || len(out) == 0 {
					b.Fatal("apply failed")
				}
			}
		})
	}
}
