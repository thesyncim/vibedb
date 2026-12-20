package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func BenchmarkGroupedSumAvgInline(b *testing.B) {
	const numGroups = 10_000
	const rowsPerGroup = 4
	seg := &store.Segment{}
	for r := range numGroups * rowsPerGroup {
		g := r % numGroups
		doc := fmt.Appendf(nil, `{"g":"grp-%05d","n":%d,"d":%d.%02d}`, g, (r%100)+1, r%50, r%100)
		if _, err := seg.Append(doc); err != nil {
			b.Fatal(err)
		}
	}
	qInt := Select(Path("g"), Sum("n"), Avg("n")).GroupBy("g")
	qDec := Select(Path("g"), Sum("d"), Avg("d")).GroupBy("g")

	b.Run("IntSumAvg_10kGroups_Fresh", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			exec := Exec{Options: ExecOptions{MemoryBytes: 256 << 20, AggregateBytes: 256 << 20}}
			if err := qInt.RunInto(&exec, FromSegment(seg)); err != nil {
				b.Fatal(err)
			}
			if exec.Result.RowCount != numGroups {
				b.Fatalf("RowCount = %d, want %d", exec.Result.RowCount, numGroups)
			}
		}
	})

	b.Run("DecSumAvg_10kGroups_Fresh", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			exec := Exec{Options: ExecOptions{MemoryBytes: 256 << 20, AggregateBytes: 256 << 20}}
			if err := qDec.RunInto(&exec, FromSegment(seg)); err != nil {
				b.Fatal(err)
			}
			if exec.Result.RowCount != numGroups {
				b.Fatalf("RowCount = %d, want %d", exec.Result.RowCount, numGroups)
			}
		}
	})
}

func BenchmarkRegexPredicateScan(b *testing.B) {
	const numRows = 10_000
	seg := &store.Segment{}
	for i := range numRows {
		var doc []byte
		if i%4 == 0 {
			doc = fmt.Appendf(nil, `{"id":%d,"name":"user_%05d"}`, i, i)
		} else {
			doc = fmt.Appendf(nil, `{"id":%d,"name":"guest_%05d"}`, i, i)
		}
		if _, err := seg.Append(doc); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("Regex_10kRows", func(b *testing.B) {
		q := Select(Count()).Where(Regex("name", `^user_[0-9]+$`))
		var exec Exec
		if err := q.RunInto(&exec, FromSegment(seg)); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := q.RunInto(&exec, FromSegment(seg)); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("IRegex_10kRows", func(b *testing.B) {
		q := Select(Count()).Where(IRegex("name", `^USER_[0-9]+$`))
		var exec Exec
		if err := q.RunInto(&exec, FromSegment(seg)); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := q.RunInto(&exec, FromSegment(seg)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkExternalSpillCodec(b *testing.B) {
	b.Run("Rows_WriteAndMerge_10k", func(b *testing.B) {
		const numRows = 10_000
		p := &plan{
			headers: []string{"name", "n", "active"},
			columns: make([]planColumn, 3),
			order:   []planOrder{{dir: Asc}},
		}
		rows := make([]fileRow, numRows)
		for i := range numRows {
			numBytes := fmt.Appendf(nil, "%d", i*17)
			rows[i] = fileRow{
				values: []scalar{
					{kind: kindString, sval: fmt.Sprintf("user-%05d", i)},
					{kind: kindNumber, num: numBytes, raw: numBytes, isInt: true, ival: int64(i * 17)},
					{kind: kindBool, bval: i%2 == 0},
				},
				order: []scalar{
					{kind: kindNumber, num: numBytes, raw: numBytes, isInt: true, ival: int64(i * 17)},
				},
				ordinal: uint64(i),
			}
		}
		dir := b.TempDir()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sm := newSpillManager(dir, nil, p.columns, 0, nil, defaultSpillBytes, nil)
			run1, err := sm.writeRows(p, rows[:numRows/2])
			if err != nil {
				b.Fatal(err)
			}
			run2, err := sm.writeRows(p, rows[numRows/2:])
			if err != nil {
				b.Fatal(err)
			}
			merged, err := sm.mergeRowRuns(p, []spillRun{run1, run2})
			if err != nil {
				b.Fatal(err)
			}
			var res Result
			res.beginResultBudget(numRows+1, 64<<20)
			err = sm.readMergedRows(p, &res, []spillRun{merged}, numRows)
			if err != nil {
				b.Fatal(err)
			}
			if res.RowCount != numRows {
				b.Fatalf("merged rows = %d, want %d", res.RowCount, numRows)
			}
			if _, err := sm.cleanup(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Groups_WriteAndMerge_5k", func(b *testing.B) {
		const numGroups = 5_000
		cols := []planColumn{
			{agg: aggNone},
			{agg: aggCount},
			{agg: aggSum},
			{agg: aggAvg},
		}
		var initBudget aggregateBudget
		initBudget.begin(defaultAggregateBytes)
		groups := make([]fileGroup, numGroups)
		for i := range numGroups {
			accs := make([]aggAcc, 4)
			accs[1].count = 3
			numBytes := fmt.Appendf(nil, "%d", (i%1000)+1)
			val := scalar{kind: kindNumber, num: numBytes, raw: numBytes, isInt: true, ival: int64((i % 1000) + 1)}
			if err := accs[2].accumulateNumber(aggSum, val, &initBudget); err != nil {
				b.Fatal(err)
			}
			if err := accs[3].accumulateNumber(aggAvg, val, &initBudget); err != nil {
				b.Fatal(err)
			}
			key := fmt.Sprintf("grp-%05d", i)
			groups[i] = fileGroup{
				key:     key,
				scalars: []scalar{{kind: kindString, sval: key}},
				accs:    accs,
				first:   uint64(i),
				bytes:   256,
			}
		}
		dir := b.TempDir()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var budget aggregateBudget
			budget.begin(defaultAggregateBytes)
			sm := newSpillManager(dir, nil, cols, 1, &budget, defaultSpillBytes, nil)
			run1, err := sm.writeGroups(groups[:numGroups/2])
			if err != nil {
				b.Fatal(err)
			}
			run2, err := sm.writeGroups(groups[numGroups/2:])
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			if err := sm.mergeGroups([]spillRun{run1, run2}, func(g fileGroup) error {
				count++
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			if count != numGroups {
				b.Fatalf("merged groups = %d, want %d", count, numGroups)
			}
			if _, err := sm.cleanup(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
