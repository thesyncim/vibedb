package tableaccess

import "testing"

func TestPointScratchOwned(t *testing.T) {
	var s PointScratch
	var b RowBatch
	key, doc := []byte("key"), make([]byte, len(s.data)-3)
	s.Bind(&b)
	b.Append(key, doc)
	if cap(b.Key(0)) != len(key) || cap(b.Doc(0)) != len(doc) {
		t.Fatal("point batch exposed adjacent bytes")
	}
	key[0], doc[0] = 'x', 1
	if string(b.Key(0)) != "key" || b.Doc(0)[0] != 0 {
		t.Fatal("point batch did not copy the row")
	}
	s.Release(&b)
	if b.Len() != 0 || b.Cap() != 0 {
		t.Fatal("released batch still refers to point storage")
	}

	// Growing just the data must not keep the inline offsets or views.
	s.Bind(&b)
	b.Append(key, make([]byte, len(s.data)))
	data := &b.data[0]
	s.Release(&b)
	if len(b.data) != 0 || &b.data[:1][0] != data || b.off != nil || b.views != nil {
		t.Fatal("expected to retain only grown data")
	}
}

func TestPointScratchBorrowed(t *testing.T) {
	var s PointScratch
	var b RowBatch
	s.Bind(&b)
	for range 2 {
		AppendBorrowed(&b, []byte("key"), []byte("doc"))
	}
	// The second append grew the views, leaving the first row in both
	// arrays. Both must release their references, even after an early Reset.
	b.Reset()
	s.Release(&b)
	if b.Len() != 0 || cap(b.views) < 4 || b.data != nil || b.off != nil {
		t.Fatal("expected to retain only grown views")
	}
	for _, views := range [][][]byte{s.views[:], b.views[:cap(b.views)]} {
		for _, v := range views {
			if v != nil {
				t.Fatal("released point batch pins borrowed bytes")
			}
		}
	}
}

func TestPointScratchPreservesExistingCapacity(t *testing.T) {
	var s PointScratch
	data := make([]byte, len(s.data))
	off := make([]uint32, len(s.off))
	views := make([][]byte, len(s.views))
	b := RowBatch{data: data[:0], off: off[:0], views: views[:0]}
	s.Bind(&b)
	s.Release(&b)
	if &b.data[:1][0] != &data[0] || &b.off[:1][0] != &off[0] || &b.views[:1][0] != &views[0] {
		t.Fatal("replaced independent buffers of the same size")
	}
}
