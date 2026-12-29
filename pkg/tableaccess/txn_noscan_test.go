package tableaccess

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
)

func TestWriteSetOwnsMutatedKeyAndDocBuffers(t *testing.T) {
	ws := &WriteSet{log: &writeLog{}}
	key := []byte("row-0001")
	doc := []byte(`{"id":"row-0001","n":1}`)
	ws.stage(key, doc, false)
	// Overwrite caller buffers immediately after stage.
	for i := range key {
		key[i] = 'X'
	}
	for i := range doc {
		doc[i] = 'Y'
	}
	v, ok := ws.lookup([]byte("row-0001"))
	if !ok || v.deleted {
		t.Fatal("staged row lost after caller key buffer overwrite")
	}
	if !bytes.Equal(ws.doc(v), []byte(`{"id":"row-0001","n":1}`)) {
		t.Fatalf("staged doc corrupted after caller buffer overwrite: %q", ws.doc(v))
	}
	// Stage a second version using another mutable buffer, then roll back.
	mark := len(ws.log.versions)
	k2 := []byte("row-0001")
	d2 := []byte(`{"id":"row-0001","n":2}`)
	ws.stage(k2, d2, false)
	k3 := []byte("row-0002")
	d3 := []byte(`{"id":"row-0002","n":3}`)
	ws.stage(k3, d3, false)
	clear(k2)
	clear(d2)
	clear(k3)
	clear(d3)

	if v2, ok := ws.lookup([]byte("row-0001")); !ok || !bytes.Equal(ws.doc(v2), []byte(`{"id":"row-0001","n":2}`)) {
		t.Fatalf("second version corrupted: ok=%v doc=%q", ok, ws.doc(v2))
	}
	if v3, ok := ws.lookup([]byte("row-0002")); !ok || !bytes.Equal(ws.doc(v3), []byte(`{"id":"row-0002","n":3}`)) {
		t.Fatalf("second row corrupted: ok=%v doc=%q", ok, ws.doc(v3))
	}
	ws.log.rollback(mark)
	if v1, ok := ws.lookup([]byte("row-0001")); !ok || !bytes.Equal(ws.doc(v1), []byte(`{"id":"row-0001","n":1}`)) {
		t.Fatalf("rollback failed to restore first version: ok=%v doc=%q", ok, ws.doc(v1))
	}
	if _, ok := ws.lookup([]byte("row-0002")); ok {
		t.Fatal("rollback failed to remove second row")
	}
	if ws.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", ws.Len())
	}
	// Stage a new row after rollback to ensure slot reuse is clean.
	k4 := []byte("row-0003")
	d4 := []byte(`{"id":"row-0003","n":4}`)
	ws.stage(k4, d4, false)
	clear(k4)
	clear(d4)
	if ws.Len() != 2 {
		t.Fatalf("Len() after restage = %d, want 2", ws.Len())
	}
	if v4, ok := ws.lookup([]byte("row-0003")); !ok || !bytes.Equal(ws.doc(v4), []byte(`{"id":"row-0003","n":4}`)) {
		t.Fatalf("restaged row corrupted: ok=%v doc=%q", ok, ws.doc(v4))
	}
}

func BenchmarkWriteSetStage256(b *testing.B) {
	const n = 256
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "row-%06d", i)
	}
	doc := []byte(`{"id":"x","n":42}`)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		ws := &WriteSet{log: &writeLog{}}
		for i := range n {
			ws.stage(keys[i], doc, false)
		}
	}
}

func BenchmarkWriteSetLookup256(b *testing.B) {
	const n = 256
	keys := make([][]byte, n)
	ws := &WriteSet{log: &writeLog{}}
	doc := []byte(`{"id":"x","n":42}`)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "row-%06d", i)
		ws.stage(keys[i], doc, false)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for range b.N {
		for i := range n {
			_, ok := ws.lookup(keys[i])
			sink = sink || ok
		}
	}
	if !sink {
		b.Fatal("unreachable")
	}
}

func BenchmarkWriteSetStageOverwriteRollback(b *testing.B) {
	const n = 64
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "row-%06d", i)
	}
	doc := []byte(`{"id":"x","n":42}`)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		ws := &WriteSet{log: &writeLog{}}
		for i := range n {
			ws.stage(keys[i], doc, false)
		}
		mark := len(ws.log.versions)
		for i := range n {
			ws.stage(keys[i], doc, false)
		}
		ws.log.rollback(mark)
		ws.log.rollback(0)
	}
}

type recordingPublisher struct {
	Publisher
	name  string
	order *[]string
}

func (p recordingPublisher) Publish(ctx context.Context, ws *WriteSet) error {
	*p.order = append(*p.order, p.name)
	return p.Publisher.Publish(ctx, ws)
}

func TestLocalTxnMultiTableOrderAndRollback(t *testing.T) {
	const numTables = 16
	tables := make(map[string]LocalTable, numTables)
	var published []string
	readerFns := make([]func() Reader, numTables)
	closers := make([]func(), 0, numTables)
	names := make([]string, numTables)
	for i := range numTables {
		name := fmt.Sprintf("tbl_%02d", i)
		names[i] = name
		reader, publisher, closeFn := openHeap(t, nil)
		readerFns[i] = reader
		closers = append(closers, closeFn)
		tables[name] = LocalTable{Reader: reader(), Publisher: recordingPublisher{publisher, name, &published}}
	}
	defer func() {
		for _, c := range closers {
			c()
		}
	}()

	ctx := context.Background()
	txn := NewLocalTxn(tables, false)
	clear(tables)

	// Touch readers in the opposite order to the writes.
	readers := make([]Reader, numTables)
	writers := make([]Writer, numTables)
	for i, name := range slices.Backward(names) {
		var err error
		if readers[i], err = txn.Reader(name); err != nil {
			t.Fatal(err)
		}
	}
	for i, name := range names {
		var err error
		if writers[i], err = txn.Writer(name); err != nil {
			t.Fatal(err)
		}
		if err := storeRow(ctx, writers[i], []byte("k1"), fmt.Appendf(nil, `{"t":%d,"v":1}`, i)); err != nil {
			t.Fatal(err)
		}
	}

	mark, err := txn.Mark(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := range numTables {
		if err := storeRow(ctx, writers[i], []byte("k2"), fmt.Appendf(nil, `{"t":%d,"v":2}`, i)); err != nil {
			t.Fatal(err)
		}
		if err := storeRow(ctx, writers[i], []byte("k1"), fmt.Appendf(nil, `{"t":%d,"v":99}`, i)); err != nil {
			t.Fatal(err)
		}
	}
	// Earlier Reader handles must observe writes made after the first-touch list grows.
	for i := range numTables {
		got := scanAll(t, readers[i], Span{}, 0)
		want := []string{
			fmt.Sprintf(`k1={"t":%d,"v":99}`, i),
			fmt.Sprintf(`k2={"t":%d,"v":2}`, i),
		}
		if !slices.Equal(got, want) {
			t.Fatalf("table %s pre-rollback scan = %v, want %v", names[i], got, want)
		}
	}
	if err := txn.RollbackTo(ctx, mark); err != nil {
		t.Fatal(err)
	}
	for i := range numTables {
		got := scanAll(t, readers[i], Span{}, 0)
		want := []string{fmt.Sprintf(`k1={"t":%d,"v":1}`, i)}
		if !slices.Equal(got, want) {
			t.Fatalf("table %s post-rollback scan = %v, want %v", names[i], got, want)
		}
	}
	if err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	slices.Reverse(published)
	if !slices.Equal(published, names) {
		t.Fatalf("reversed publication order = %v, want %v", published, names)
	}
	for i, name := range names {
		got := scanAll(t, readerFns[i](), Span{}, 0)
		want := []string{fmt.Sprintf(`k1={"t":%d,"v":1}`, i)}
		if !slices.Equal(got, want) {
			t.Fatalf("table %s committed scan = %v, want %v", name, got, want)
		}
	}
}
