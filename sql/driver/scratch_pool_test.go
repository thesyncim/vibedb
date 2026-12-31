package driver

import (
	"bytes"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestDriverScratchClearsBorrowedValues(t *testing.T) {
	raw := []byte("borrowed")
	keys := [][]byte{raw}
	rows := []seedDocument{{key: "key", document: raw}}
	sc := simpleMultiInsertScratch{
		seeds: rows, keyPtrs: keys, docArena: make([]byte, 0, maxRetainedMultiInsertArena+1),
		headerBuf: make([]byte, 0, 64), genColName: "generated",
	}
	sc.cols[1], sc.colName[1], sc.colHeader[1] = "column", "name", "header"
	if !sc.resetForPool() || sc.docArena != nil || cap(sc.headerBuf) != 64 ||
		sc.cols[1] != "" || sc.colName[1] != "" || sc.colHeader[1] != "" || sc.genColName != "" ||
		keys[0] != nil || rows[0].key != "" || rows[0].document != nil {
		t.Fatal("multi-row insert retained borrowed values or oversized storage")
	}

	result := fastQueryResult{}
	result.reset([]string{"header"}, 1)
	result.cells[0] = query.QuotedStringCell(raw)
	cells, cols := result.cells, result.cols
	if !result.resetForPool() || cells[0].Payload() != nil || cols[0].Cells != nil || cols[0].Header != "" || result.res.Columns != nil {
		t.Fatal("pooled result retained the previous projection")
	}
}

func TestCopyScratchRetention(t *testing.T) {
	slab := txCopyBulkSlab{quotedKeys: []string{"key"}, chunks: []copySlabChunk{{cols: make([]copySlabColChunk, 1)}}}
	first := slab.quotedKeys
	if !slab.resetForPool() || len(slab.spareChunks) != 1 || first[0] != "" || slab.chunks[:1][0].cols != nil {
		t.Fatal("COPY slab retained metadata or duplicate chunk references")
	}
	slab.spareChunks[0].cols = make([]copySlabColChunk, 1, 257)
	if slab.resetForPool() {
		t.Fatal("accepted oversized spare chunk")
	}
}

// Repeated profile snapshots force GC. The write scratch must keep its
// high-water capacity through collection without retaining caller-owned data.
func TestDriverWriteScratchSurvivesGC(t *testing.T) {
	doc := []byte("{\"id\":1}")
	encoder := acquireTypedRowEncoder()
	encoder.vals = append(encoder.vals, durable.TypedValue{Text: doc})
	encoder.seeds = append(encoder.seeds, typedSeed{key: doc})
	// A later failed row can leave the live range shorter than the borrows.
	encoder.vals, encoder.seeds = encoder.vals[:0], encoder.seeds[:0]
	encoder.release()
	_, tape, err := buildPooledJSONIndex(doc)
	if err != nil {
		t.Fatal(err)
	}
	releasePooledJSONIndex(tape)
	runtime.GC()
	runtime.GC()

	encoder = typedRowEncoders.Get()
	if encoder == nil || cap(encoder.vals) == 0 || cap(encoder.seeds) == 0 ||
		encoder.vals[:1][0].Text != nil || encoder.seeds[:1][0].key != nil {
		t.Fatal("encoder lost its storage or retained a borrowed document")
	}
	encoder.release()
	tape = jsonIndexPool.Get()
	if tape == nil || cap(*tape) > jsonIndexPoolMaxCap {
		t.Fatal("index tape lost or oversized")
	}
	releasePooledJSONIndex(tape)
}

// The plan and encoder's index tape are owner setup. Exercise the first
// single-row write with no retained tuple, value or seed buffers.
func TestFilePointUpdateColdTypedWrite(t *testing.T) {
	c := insertRowsConstraints(t, "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT, body TEXT)")
	schema, err := durable.CompileTypedTupleSchema([]durable.TypedColumnSpec{
		{Name: "id", Kind: durable.TypedColInt64, NotNull: true},
		{Name: "grp", Kind: durable.TypedColInt64},
		{Name: "val", Kind: durable.TypedColInt64},
		{Name: "body", Kind: durable.TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(c.meta.typedColumns()) != 4 {
		t.Fatal("missing typed columns")
	}
	seeds := []seedDocument{
		{key: "1", document: []byte(`{"id":1,"grp":17,"val":8765,"body":"cold row"}`)},
		{key: "2", document: []byte(`{"id":2,"grp":18,"val":8766,"body":"other row"}`)},
	}
	e := acquireTypedRowEncoder()
	defer e.release()
	assertZeroAllocs(t, "cold typed point write", 100, func() {
		e.vals, e.rows, e.seeds = nil, nil, nil
		doc := seeds[0].document
		out, err := coerceTypedColumnsAtInto(nil, doc, c.meta, 1<<16, time.Time{})
		if err != nil || !bytes.Equal(out, doc) || !e.encodeSeeds(schema, seeds[:1]) ||
			len(e.seeds) != 0 || !durable.IsTypedTuple(e.rows) {
			t.Fatalf("single typed row failed: %v", err)
		}
	})
	first := bytes.Clone(e.rows)
	if !e.encodeSeeds(schema, seeds) || len(e.seeds) != 2 || string(e.seeds[1].key) != "2" ||
		!bytes.Equal(first, e.rows[e.seeds[0].start:e.seeds[0].end]) {
		t.Fatal("batch lost its row directory")
	}
	if !e.encodeSeeds(schema, seeds[:1]) || len(e.seeds) != 0 || !bytes.Equal(first, e.rows) {
		t.Fatal("single typed row after batch retained earlier rows")
	}
}
