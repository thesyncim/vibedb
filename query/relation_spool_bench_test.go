package query

import (
	"fmt"
	"math"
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
			sqlSink += len(spool.data)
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
			sqlSink += len(spool.data)
		}
	})
}
