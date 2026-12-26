package colwire

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func TestJSONNodeKeyIndexNoAliasingAndCompact(t *testing.T) {
	n := newJSONNode()
	buf := make([]byte, 32)
	for i := range 32 {
		k := fmt.Sprintf(`"field_%02d"`, i)
		m := copy(buf, k)
		id := n.addKey(buf[:m])
		// Overwrite caller buffer immediately.
		for j := range m {
			buf[j] = 'Z'
		}
		if id != int32(i) {
			t.Fatalf("addKey(%d) = %d", i, id)
		}
		if i%2 == 0 {
			n.keys[id].wire = id
		}
	}
	n.compact()
	if len(n.keys) != 16 || n.keyIndex.Len() != 16 {
		t.Fatalf("compact left %d keys / %d index entries, want 16", len(n.keys), n.keyIndex.Len())
	}
	for i := range 16 {
		want := fmt.Sprintf(`"field_%02d"`, i*2)
		if got, ok := n.keyIndex.Get([]byte(want)); !ok || got != int32(i) {
			t.Fatalf("keyIndex[%s] = (%d, %v), want (%d, true)", want, got, ok, i)
		}
	}
}

func BenchmarkShredKeyIndexLookup(b *testing.B) {
	const n = 32
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = []byte(fmt.Sprintf(`"column_name_%02d"`, i))
	}
	b.Run("map_string_int32", func(b *testing.B) {
		m := make(map[string]int32, n)
		for i, k := range keys {
			m[string(k)] = int32(i)
		}
		b.ReportAllocs()
		var sink int32
		for b.Loop() {
			for _, k := range keys {
				sink += m[string(k)]
			}
		}
		_ = sink
	})
	b.Run("bytemap_table_int32", func(b *testing.B) {
		m := bytemap.NewTable[int32](n)
		for i, k := range keys {
			m.Put(k, int32(i))
		}
		b.ReportAllocs()
		var sink int32
		for b.Loop() {
			for _, k := range keys {
				v, _ := m.Get(k)
				sink += v
			}
		}
		_ = sink
	})
}
