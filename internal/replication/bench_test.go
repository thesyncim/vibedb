package replication

import (
	"fmt"
	"testing"
)

func makeJSONDeltaBenchPayload(tb testing.TB, count int, dupLast bool) []byte {
	tb.Helper()
	fields := make([]JSONInt64DeltaField, count)
	for i := range fields {
		fields[i] = JSONInt64DeltaField{Column: fmt.Sprintf("col_%04d", i), Delta: int64(i + 1)}
	}
	raw, err := AppendJSONInt64Deltas(nil, fields)
	if err != nil {
		tb.Fatal(err)
	}
	if dupLast && count >= 2 {
		copy(raw[len(raw)-len(fields[0].Column):], fields[0].Column)
	}
	return raw
}

func TestValidJSONInt64DeltaUniqueAndZeroAllocs(t *testing.T) {
	for _, n := range []int{2, 4, 16, 17, 64, 256, MaxJSONInt64DeltaFields} {
		valid := makeJSONDeltaBenchPayload(t, n, false)
		if !ValidJSONInt64Delta(valid) {
			t.Fatalf("ValidJSONInt64Delta(n=%d) = false, want true", n)
		}
		dup := makeJSONDeltaBenchPayload(t, n, true)
		if ValidJSONInt64Delta(dup) {
			t.Fatalf("ValidJSONInt64Delta(dup n=%d) = true, want false", n)
		}
		if allocs := testing.AllocsPerRun(500, func() {
			if !ValidJSONInt64Delta(valid) {
				panic("unexpected invalid")
			}
		}); allocs != 0 {
			t.Fatalf("ValidJSONInt64Delta(n=%d) allocs = %g, want 0", n, allocs)
		}
	}
	cand := []byte(`{"id":1}`)
	prog := []byte(`{"op":"max"}`)
	cv, err := AppendConflictValue(nil, cand, prog)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		c, p, ok := OpenConflictValue(cv)
		if !ok || len(c) != len(cand) || len(p) != len(prog) {
			panic("unexpected conflict value")
		}
	}); allocs != 0 {
		t.Fatalf("OpenConflictValue allocs = %g, want 0", allocs)
	}
}

func BenchmarkValidJSONInt64Delta(b *testing.B) {
	for _, n := range []int{4, 16, 64, 256} {
		b.Run(fmt.Sprintf("fields=%d", n), func(b *testing.B) {
			raw := makeJSONDeltaBenchPayload(b, n, false)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !ValidJSONInt64Delta(raw) {
					b.Fatal("invalid")
				}
			}
		})
	}
}

func BenchmarkJSONInt64DeltaSingle(b *testing.B) {
	var buf [64]byte
	b.ReportAllocs()
	for b.Loop() {
		raw, err := AppendJSONInt64Delta(buf[:0], "score", -42)
		if err != nil || len(raw) != 21 || !ValidJSONInt64Delta(raw) {
			b.Fatal("invalid single-field descriptor")
		}
		column, delta, ok := OpenJSONInt64Delta(raw)
		if !ok || string(column) != "score" || delta != -42 {
			b.Fatal("single-field round trip failed")
		}
	}
}
