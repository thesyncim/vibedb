package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/query"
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
