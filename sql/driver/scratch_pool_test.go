package driver

import (
	"runtime"
	"testing"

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
	req := acquireDirectWriteReq()
	req.doc, req.retry = doc, true
	req.signal()
	<-req.done
	req.release()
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
	req = directWriteReqs.Get()
	if req == nil || req.done == nil || len(req.done) != 0 || req.doc != nil || req.retry {
		t.Fatal("request lost its signal or retained a previous write")
	}
	req.release()
	tape = jsonIndexPool.Get()
	if tape == nil || cap(*tape) > jsonIndexPoolMaxCap {
		t.Fatal("index tape lost or oversized")
	}
	releasePooledJSONIndex(tape)
}
