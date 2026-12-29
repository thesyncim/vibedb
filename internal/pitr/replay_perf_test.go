package pitr

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func TestReplayKeyIndexZeroAllocsAndCorrectness(t *testing.T) {
	idx := bytemap.NewTable[int32](16)
	for i := range 200 {
		k := fmt.Appendf(nil, "row-%06d", i)
		idx.Put(k, int32(i))
	}
	probe := []byte("row-000123")
	if at, ok := idx.Get(probe); !ok || at != 123 {
		t.Fatalf("Get = (%d, %v), want (123, true)", at, ok)
	}
	if _, ok := idx.Get([]byte("missing")); ok {
		t.Fatal("unexpected hit for missing key")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if at, ok := idx.Get(probe); !ok || at != 123 {
			t.Fatalf("Get = (%d, %v), want (123, true)", at, ok)
		}
	}); allocs != 0 {
		t.Fatalf("bytemap.Table[int32].Get allocs/run = %v, want 0", allocs)
	}
	idx.Reset()
	if _, ok := idx.Get(probe); ok {
		t.Fatal("unexpected hit after Reset")
	}
}
