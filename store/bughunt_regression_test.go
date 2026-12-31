package store

import (
	"fmt"
	"testing"
)

func TestBuilderTemplateWhereExistsAndContains(t *testing.T) {
	b, err := NewBuilder(Options{ChunkDocuments: 8, ShapeTapes: true, Postings: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 32 {
		doc := fmt.Sprintf(`{"id":%d,"tag":"t%d","nested":{"k":%d}}`, i, i%4, i%2)
		if err := b.Append([]byte(fmt.Sprintf("k%02d", i)), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	tbl, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.state.ChunkCount == 0 {
		t.Fatal("expected chunks")
	}
	var seg *Segment
	snap.state.Chunks.Each(func(_ uint32, ch *Chunk) bool {
		seg = &ch.Docs
		return false
	})
	if got := seg.WhereExists("tag"); len(got) != seg.Len() {
		t.Fatalf("WhereExists(tag) = %d rows, want %d", len(got), seg.Len())
	}
	if got := seg.WhereExists("missing"); len(got) != 0 {
		t.Fatalf("WhereExists(missing) = %v, want empty", got)
	}
	got, err := seg.WhereContains("tag", []byte(`"t0"`))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 {
		t.Fatal("WhereContains(tag, t0) returned 0 rows")
	}
	nested, err := seg.WhereContains("nested", []byte(`{"k":0}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(nested) == 0 {
		t.Fatal("WhereContains(nested, {k:0}) returned 0 rows")
	}
}

func TestTinSegmentsInvalidatesOnPathChange(t *testing.T) {
	var c Table
	putDoc(t, &c, "a", `{"title":"alpha","body":"beta"}`)
	if _, err := c.CreateIndex(IndexDefinition{Name: "fts", Paths: []string{"/title"}, Kind: IndexTin}); err != nil {
		t.Fatal(err)
	}
	snap1, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	segs1, err := c.TinSegments(snap1, "fts", 2)
	if err != nil || len(segs1) == 0 {
		t.Fatalf("segs1 err=%v len=%d", err, len(segs1))
	}
	if err := c.DropIndex("fts"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateIndex(IndexDefinition{Name: "fts", Paths: []string{"/body"}, Kind: IndexTin}); err != nil {
		t.Fatal(err)
	}
	snap2, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	segs2, err := c.TinSegments(snap2, "fts", 2)
	if err != nil || len(segs2) == 0 {
		t.Fatalf("segs2 err=%v len=%d", err, len(segs2))
	}
	q, err := segs2[0].ParseTINQL("beta")
	if err != nil {
		t.Fatal(err)
	}
	if got := len(segs2[0].Match(q, nil)); got != 1 {
		t.Fatalf("after path change matched %d for beta, want 1", got)
	}
	// Also verify segKey includes path directly on same State.
	k1 := tinSegKey{name: "fts", path: "/title", n: 2}
	k2 := tinSegKey{name: "fts", path: "/body", n: 2}
	if k1 == k2 {
		t.Fatal("tinSegKey ignored path")
	}
}
