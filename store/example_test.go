package store_test

import (
	"fmt"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func ExampleTable() {
	var s store.Table
	_, _ = s.Put([]byte("user:42"), []byte(`{"name":"Ada","score":7}`))
	before, _ := s.Snapshot()

	created, _ := s.Put([]byte("user:42"), []byte(`{"name":"Ada","score":8}`))
	current, _ := s.GetRaw([]byte("user:42"))
	old, _ := before.GetRaw([]byte("user:42"))
	fmt.Printf("created=%v current=%s old=%s\n", created, current.Bytes(), old.Bytes())

	// Output:
	// created=false current={"name":"Ada","score":8} old={"name":"Ada","score":7}
}

func ExampleBuilder() {
	builder, _ := store.NewBuilder(store.Options{ShapeTapes: true})
	_ = builder.Append([]byte("user:1"), []byte(`{"profile":{"country":"PT"}}`))
	_ = builder.Append([]byte("user:2"), []byte(`{"profile":{"country":"US"}}`))
	s, _ := builder.Build()

	snapshot, _ := s.Snapshot()
	raw, _ := snapshot.GetRaw([]byte("user:1"))
	fmt.Println(s.Generation(), string(raw.Bytes()))

	// Output:
	// 1 {"profile":{"country":"PT"}}
}

func ExampleTable_AppendWhereContainsIndexKeys() {
	// A table born with postings serves the containment probe from its
	// physical index on every chunk.
	s, _ := store.New(store.Options{ChunkDocuments: 2, ShapeTapes: true, Postings: true})
	_, _ = s.Put([]byte("a"), []byte(`{"team":"compiler"}`))
	_, _ = s.Put([]byte("b"), []byte(`{"team":"runtime"}`))
	_, _ = s.Put([]byte("c"), []byte(`{"team":"compiler"}`))

	src := []byte(`"compiler"`)
	need, _ := vibejson.RequiredIndexEntries(src)
	needle, _ := vibejson.BuildIndex(src, make([]vibejson.IndexEntry, 0, need))
	keys := s.AppendWhereContainsIndexKeys(make([]string, 0, s.Len()), "team", needle)
	fmt.Println(keys)

	// Output:
	// [a c]
}
