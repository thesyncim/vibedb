package gateway

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibejson/x/byteview"
)

var rowKeyBenchDoc = []byte(`{"tenant":"acme","id":42,"name":"alice","email":"a@example.com"}`)

// keyInsertRow is what an interactive INSERT does per row to key a document:
// derive the key into the statement's arena and find its placement point.
func keyInsertRow(tb testing.TB, enc *rowkey.Encoder, arena []byte) []byte {
	const table = "users"
	arena = append(append(arena, table...), 0, 0)
	arena, err := enc.Append(arena, rowKeyBenchDoc, math.MaxInt)
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := pointForOrderedCompositeKey(arena[len(table)+2:], enc.Arity(), 12); err != nil {
		tb.Fatal(err)
	}
	benchPKSink = byteview.String(arena[len(table)+1:])
	return arena
}

var benchPKSink string

func BenchmarkInsertRowKey(b *testing.B) {
	for _, c := range []struct {
		name     string
		pointers []string
	}{
		{"single_number", []string{"/id"}},
		{"composite_string_number", []string{"/tenant", "/id"}},
	} {
		b.Run(c.name, func(b *testing.B) {
			enc, err := borrowRowKey(c.pointers)
			if err != nil {
				b.Fatal(err)
			}
			defer releaseRowKey(enc)
			var arena []byte
			b.ReportAllocs()
			for range b.N {
				arena = keyInsertRow(b, enc, arena[:0])
			}
		})
	}
}

// TestInsertRowKeyAllocs gates keying a row, encoder borrow included, at
// zero allocations once warmed.
func TestInsertRowKeyAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector drops sync.Pool entries")
	}
	for _, pointers := range [][]string{{"/id"}, {"/tenant", "/id"}} {
		var arena []byte
		allocs := testing.AllocsPerRun(200, func() {
			enc, err := borrowRowKey(pointers)
			if err != nil {
				t.Fatal(err)
			}
			arena = keyInsertRow(t, enc, arena[:0])
			releaseRowKey(enc)
		})
		if allocs != 0 {
			t.Fatalf("%v: %.1f allocs per row", pointers, allocs)
		}
	}
}
