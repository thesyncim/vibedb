package query

import (
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func TestQueryPoolClearsInactiveStorage(t *testing.T) {
	key := []byte("borrowed")
	cells := []Cell{{raw: key}}
	columns := []ResultColumn{{Header: "borrowed", Cells: cells[:0]}}
	values := []scalar{{sval: "borrowed"}}
	rows := [][]scalar{values[:0]}
	b := relationJoinExecBufs{columns: columns[:0], values: rows[:0]}
	if !b.resetForPool() || columns[0].Header != "" || cells[0].raw != nil || values[0].sval != "" {
		t.Fatal("join buffers retained a borrowed value outside their active length")
	}
	if cap(columns[0].Cells) != 1 || cap(rows[0]) != 1 {
		t.Fatal("join buffers lost reusable storage")
	}
	hits := []durable.BP128TableHit{{Key: key}}
	sc := fileBP128Scratch{hits: hits[:0]}
	if !sc.resetForPool() || hits[0].Key != nil {
		t.Fatal("search scratch retained a borrowed key")
	}
}

func TestQueryPoolRejectsOversizedStorage(t *testing.T) {
	sc := fileBP128Scratch{terms: make([]fileBP128Term, 0, fileBP128MaxTerms+1)}
	if sc.resetForPool() {
		t.Fatal("accepted oversized search terms")
	}
	workers := make([]joinProbeWorker, 2)
	workers[1].rows = make([]uint32, 0, 2<<20)
	arena := joinProbeArena{workers: workers[:1]}
	if arena.resetForPool() {
		t.Fatal("ignored oversized inactive probe worker")
	}
}
