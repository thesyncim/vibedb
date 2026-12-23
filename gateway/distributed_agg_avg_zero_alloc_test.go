package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestDistributedAVGAndLimitOffsetZeroAllocsWarm(t *testing.T) {
	avgParsed, err := sqlast.ParseStatement(`SELECT grp, AVG(amount), COUNT(*) FROM orders WHERE tenant = ? GROUP BY grp ORDER BY grp LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	sqlBuf := make([]byte, 0, 512)
	colBuf := make([]sqlast.ResultColumn, 0, 16)
	sqlBuf, colBuf, kept, avgCnt, ok := appendAVGSQLInto(sqlBuf, colBuf, avgParsed.Select)
	if !ok || kept != 1 || avgCnt != 1 {
		t.Fatalf("appendAVGSQLInto: ok=%v kept=%d avgCnt=%d sql=%s", ok, kept, avgCnt, sqlBuf)
	}
	avgAllocs := testing.AllocsPerRun(200, func() {
		sqlBuf, colBuf, kept, avgCnt, ok = appendAVGSQLInto(sqlBuf, colBuf, avgParsed.Select)
		if !ok {
			t.Fatal("appendAVGSQLInto failed")
		}
	})
	if avgAllocs != 0 {
		t.Fatalf("warm appendAVGSQLInto allocs = %v, want 0", avgAllocs)
	}

	loParsed, err := sqlast.ParseStatement(`SELECT id, amount FROM orders WHERE tenant = ? ORDER BY id LIMIT 10 OFFSET 25`)
	if err != nil {
		t.Fatal(err)
	}
	var loScratch limitOffsetScratch
	sqlBuf, kept, useParam, hasLimit, ok := appendLimitOffsetSQLInto(sqlBuf, &loScratch, loParsed.Select)
	if !ok || kept != 1 || useParam || !hasLimit {
		t.Fatalf("appendLimitOffsetSQLInto: ok=%v kept=%d useParam=%v hasLimit=%v sql=%s", ok, kept, useParam, hasLimit, sqlBuf)
	}
	loAllocs := testing.AllocsPerRun(200, func() {
		sqlBuf, kept, useParam, hasLimit, ok = appendLimitOffsetSQLInto(sqlBuf, &loScratch, loParsed.Select)
		if !ok {
			t.Fatal("appendLimitOffsetSQLInto failed")
		}
	})
	if loAllocs != 0 {
		t.Fatalf("warm appendLimitOffsetSQLInto allocs = %v, want 0", loAllocs)
	}

	sumCell, err := query.ParseJSONCell([]byte("123.45"))
	if err != nil {
		t.Fatal(err)
	}
	cntCell, err := query.ParseJSONCell([]byte("4"))
	if err != nil {
		t.Fatal(err)
	}
	arena := make([]byte, 0, 128)
	var numScratch avgNumScratch
	arena, _, err = computeFloat8AVGCellInto(arena[:0], &numScratch, &sumCell, &cntCell, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	f8Allocs := testing.AllocsPerRun(200, func() {
		var cell query.Cell
		arena, cell, err = computeFloat8AVGCellInto(arena[:0], &numScratch, &sumCell, &cntCell, 1<<20)
		if err != nil || cell.IsNull() {
			t.Fatalf("computeFloat8AVGCellInto: err=%v cell=%v", err, cell)
		}
	})
	if f8Allocs != 0 {
		t.Fatalf("warm computeFloat8AVGCellInto allocs = %v, want 0", f8Allocs)
	}
}

func BenchmarkPlanDistributedAVG(b *testing.B) {
	const src = `SELECT grp, AVG(amount), COUNT(*) FROM orders WHERE tenant = ? GROUP BY grp ORDER BY grp LIMIT 10`
	parsed, err := sqlast.ParseStatement(src)
	if err != nil {
		b.Fatal(err)
	}
	kinds := []sqlast.AggKind{sqlast.AggNone, sqlast.AggAvg, sqlast.AggCount}
	headers := []string{"grp", "avg", "count(*)"}
	b.ReportAllocs()
	for b.Loop() {
		p, _, _, ok := planDistributedAVG(parsed.Select, src, kinds, headers)
		if !ok || p == nil {
			b.Fatal("planDistributedAVG failed")
		}
	}
}

func BenchmarkPlanDistributedLimitOffset(b *testing.B) {
	const src = `SELECT id, amount FROM orders WHERE tenant = ? ORDER BY id LIMIT 10 OFFSET 25`
	parsed, err := sqlast.ParseStatement(src)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		p, ok := planDistributedLimitOffset(parsed.Select, src)
		if !ok || p == nil {
			b.Fatal("planDistributedLimitOffset failed")
		}
	}
}
