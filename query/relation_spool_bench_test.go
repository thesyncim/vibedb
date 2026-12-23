package query

import (
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"
)

func BenchmarkRelationSpoolFoundation(b *testing.B) {
	rows := [][]string{
		{`1`, `{"x":"one"}`},
		{`3.00`, `{"x":"three"}`},
		{`2e0`, `{"x":"two"}`},
		{`null`, `{"x":"nil"}`},
	}
	spool := buildRelationSpoolForTest(b, rows)
	segment := mustSegment(b,
		`{"0":1,"1":{"x":"one"}}`,
		`{"0":3.00,"1":{"x":"three"}}`,
		`{"0":2e0,"1":{"x":"two"}}`,
		`{"0":null,"1":{"x":"nil"}}`,
	)
	plan := Select(Path("/0"), Path("/1/x")).
		Where(Cmp("/0", Gt, 1)).
		OrderBy("/0", Desc)

	b.Run("ordinary-segment", func(b *testing.B) {
		var exec Exec
		if err := plan.RunInto(&exec, FromSegment(segment)); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := plan.RunInto(&exec, FromSegment(segment)); err != nil {
				b.Fatal(err)
			}
			sqlSink += exec.Result.RowCount
		}
	})

	b.Run("columnar-relation", func(b *testing.B) {
		var exec Exec
		if err := plan.RunInto(&exec, fromRelationSpool(&spool)); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := plan.RunInto(&exec, fromRelationSpool(&spool)); err != nil {
				b.Fatal(err)
			}
			sqlSink += exec.Result.RowCount
		}
	})
}

func BenchmarkRelationSpoolMaterialize(b *testing.B) {
	const rowCount = 2000
	result := Result{
		Columns:  make([]ResultColumn, 4),
		RowCount: rowCount,
	}
	for c := range result.Columns {
		result.Columns[c].Cells = make([]Cell, rowCount)
	}
	for i := 0; i < rowCount; i++ {
		rawID := []byte(fmt.Sprintf("%d", i))
		rawLabel := []byte(fmt.Sprintf(`"item-%06d"`, i))
		result.Columns[0].Cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i), raw: rawID}
		result.Columns[1].Cells[i] = Cell{kind: TypeString, text: fmt.Sprintf("item-%06d", i), raw: rawLabel}
		result.Columns[2].Cells[i] = Cell{kind: TypeString, text: fmt.Sprintf("computed\tline-%d", i)}
		result.Columns[3].Cells[i] = Cell{kind: TypeNumber, word: math.Float64bits(float64(i) * 1.25)}
	}
	stmt := Statement{outputs: 4}

	b.Run("warm", func(b *testing.B) {
		var spool relationSpool
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			b.Fatal(err)
		}
		charge, err := spool.materialize(stmt.cursor(&result), 4, &frame, nil, "bench spool")
		if err != nil {
			b.Fatal(err)
		}
		frame.intermediate.release(charge)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			charge, err := spool.materialize(stmt.cursor(&result), 4, &frame, nil, "bench spool")
			if err != nil {
				b.Fatal(err)
			}
			frame.intermediate.release(charge)
			sqlSink += spool.dataBytes()
		}
	})

	b.Run("cold", func(b *testing.B) {
		var frame statementFrame
		if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var spool relationSpool
			charge, err := spool.materialize(stmt.cursor(&result), 4, &frame, nil, "bench spool")
			if err != nil {
				b.Fatal(err)
			}
			frame.intermediate.release(charge)
			sqlSink += spool.dataBytes()
		}
	})
}

func BenchmarkRelationSpoolGrowNoHint(b *testing.B) {
	// Measures dynamic growth without an upfront resultBytesUsed/rowHint
	// (HAVING-active cursor growing from 0 bytes to ~2 MiB), capturing both
	// B/op and retained live heap bytes.
	stmt, err := PrepareStatement(`SELECT id, val FROM docs GROUP BY id, val HAVING COUNT(*) > 0`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()

	const rowCount = 2048
	pad := strings.Repeat("x", 980)
	idCells := make([]Cell, rowCount)
	valCells := make([]Cell, rowCount)
	cntCells := make([]Cell, rowCount)
	for i := range rowCount {
		idCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i)}
		valCells[i] = Cell{kind: TypeString, text: fmt.Sprintf("row-%04d-%s", i, pad)}
		cntCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: 1, raw: []byte("1")}
	}
	result := Result{
		Columns:  []ResultColumn{{Cells: idCells}, {Cells: valCells}, {Cells: cntCells}},
		RowCount: rowCount,
	}

	// Measure retained live heap bytes for one materialized spool.
	var probeFrame statementFrame
	if err := probeFrame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		b.Fatal(err)
	}
	runtime.GC()
	var mBefore runtime.MemStats
	runtime.ReadMemStats(&mBefore)
	var probeSpool relationSpool
	probeCharge, err := probeSpool.materialize(stmt.cursor(&result), 2, &probeFrame, nil, "probe")
	if err != nil {
		b.Fatal(err)
	}
	runtime.GC()
	var mAfter runtime.MemStats
	runtime.ReadMemStats(&mAfter)
	var liveHeap float64
	if mAfter.HeapAlloc > mBefore.HeapAlloc {
		liveHeap = float64(mAfter.HeapAlloc - mBefore.HeapAlloc)
	}
	dataBytes := float64(probeSpool.dataBytes())
	capBytes := float64(probeSpool.dataCapacity())
	runtime.KeepAlive(&probeSpool)
	probeFrame.intermediate.release(probeCharge)
	probeSpool.release()

	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(dataBytes))
	b.ResetTimer()
	for range b.N {
		var spool relationSpool
		charge, err := spool.materialize(stmt.cursor(&result), 2, &frame, nil, "bench grow")
		if err != nil {
			b.Fatal(err)
		}
		frame.intermediate.release(charge)
		sqlSink += spool.dataBytes()
	}
	b.ReportMetric(dataBytes, "data_B")
	b.ReportMetric(capBytes, "cap_B")
	b.ReportMetric(liveHeap, "live_heap_B")
}

func BenchmarkRelationSpoolThreeWayJoin(b *testing.B) {
	// Matches the 1000 x 50 x 2000 3-way JOIN shape (customers x regions x orders).
	const (
		customerRows = 1000
		regionRows   = 50
		orderRows    = 2000
	)
	db, resolve := buildJoinOptimizeTestDB(b, orderRows, customerRows, regionRows)
	snap := db.Snapshot()
	sqlText := `SELECT h.id, m.tag, t.label, h.val FROM huge h JOIN mid m ON h.m_id = m.id JOIN tiny t ON m.t_id = t.id WHERE h.val >= 0`

	runSub := func(name string, reuseStmt bool) {
		b.Run(name, func(b *testing.B) {
			var stmt *Statement
			var exec Exec
			var err error
			if reuseStmt {
				stmt, err = PrepareStatement(sqlText)
				if err != nil {
					b.Fatal(err)
				}
				if err := stmt.OptimizeJoins(resolve); err != nil {
					b.Fatal(err)
				}
				defer stmt.Release()
				// Warm once.
				cur, err := stmt.RunInto(&exec, FromDatabase(snap, stmt.Table()), nil)
				if err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
					sqlSink++
				}
			}
			runtime.GC()
			var m0, m1 runtime.MemStats
			runtime.ReadMemStats(&m0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !reuseStmt {
					s, err := PrepareStatement(sqlText)
					if err != nil {
						b.Fatal(err)
					}
					if err := s.OptimizeJoins(resolve); err != nil {
						b.Fatal(err)
					}
					var e Exec
					cur, err := s.RunInto(&e, FromDatabase(snap, s.Table()), nil)
					if err != nil {
						b.Fatal(err)
					}
					rows := 0
					for cur.Next() {
						rows++
					}
					sqlSink += rows
					e.Release()
					s.Release()
					continue
				}
				cur, err := stmt.RunInto(&exec, FromDatabase(snap, stmt.Table()), nil)
				if err != nil {
					b.Fatal(err)
				}
				rows := 0
				for cur.Next() {
					rows++
				}
				sqlSink += rows
			}
			b.StopTimer()
			runtime.ReadMemStats(&m1)
			b.ReportMetric(float64(m1.NumGC-m0.NumGC), "gc_cycles")
			b.ReportMetric(float64(m1.HeapSys)/(1<<20), "heap_sys_MiB")
		})
	}
	runSub("fresh-stmt", false)
	runSub("reused-stmt", true)
	b.Run("fresh-stmt-reused-exec", func(b *testing.B) {
		var e Exec
		runtime.GC()
		var m0, m1 runtime.MemStats
		runtime.ReadMemStats(&m0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s, err := PrepareStatement(sqlText)
			if err != nil {
				b.Fatal(err)
			}
			if err := s.OptimizeJoins(resolve); err != nil {
				b.Fatal(err)
			}
			cur, err := s.RunInto(&e, FromDatabase(snap, s.Table()), nil)
			if err != nil {
				b.Fatal(err)
			}
			rows := 0
			for cur.Next() {
				rows++
			}
			sqlSink += rows
			s.Release()
		}
		b.StopTimer()
		runtime.ReadMemStats(&m1)
		b.ReportMetric(float64(m1.NumGC-m0.NumGC), "gc_cycles")
		b.ReportMetric(float64(m1.HeapSys)/(1<<20), "heap_sys_MiB")
	})
}
