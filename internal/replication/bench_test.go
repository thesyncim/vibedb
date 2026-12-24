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
	if dupLast && count >= 2 {
		fields[count-1].Column = fields[0].Column
		raw := make([]byte, 0, 8+count*18)
		raw = append(raw, JSONInt64DeltasMagic...)
		raw = append(raw, byte(count), byte(count>>8), 0, 0)
		for _, f := range fields {
			raw = append(raw, byte(len(f.Column)), byte(len(f.Column)>>8), 1, 0, 0, 0, 0, 0, 0, 0)
			raw = append(raw, f.Column...)
		}
		return raw
	}
	raw, err := AppendJSONInt64Deltas(nil, fields)
	if err != nil {
		tb.Fatal(err)
	}
	return raw
}

func TestValidJSONInt64DeltaUniqueAndZeroAllocs(t *testing.T) {
	for _, n := range []int{2, 4, 16, 17, 64, 256} {
		valid := makeJSONDeltaBenchPayload(t, n, false)
		if !ValidJSONInt64Delta(valid) {
			t.Fatalf("ValidJSONInt64Delta(n=%d) = false, want true", n)
		}
		dup := makeJSONDeltaBenchPayload(t, n, true)
		if ValidJSONInt64Delta(dup) {
			t.Fatalf("ValidJSONInt64Delta(dup n=%d) = true, want false", n)
		}
		if n <= 16 {
			if allocs := testing.AllocsPerRun(500, func() {
				if !ValidJSONInt64Delta(valid) {
					panic("unexpected invalid")
				}
			}); allocs != 0 {
				t.Fatalf("ValidJSONInt64Delta(n=%d) allocs = %g, want 0", n, allocs)
			}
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
