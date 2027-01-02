package query

import (
	"fmt"
	"testing"
)

// BenchmarkGroupStates varies the number and kinds of accumulators at a fixed
// input size. Each iteration runs a warm prepared statement through publication.
func BenchmarkGroupStates(b *testing.B) {
	const (
		rows  = 8192
		tags  = 23
		base  = "COUNT(DISTINCT tag), SUM(amount) FILTER (WHERE active = TRUE)"
		group = " FROM events GROUP BY dept"
	)
	// Compute reference totals outside the measured loop. All group counts
	// divide rows, and cycling through the prime tag count visits every tag.
	var total, active, activeSum int
	for i := range rows {
		amount := i%500*10 + i%7
		total += amount
		if i%3 != 0 {
			active++
			activeSum += amount
		}
	}
	run := func(name string, groups, count, keys int, sql string, totals ...int) {
		b.Run(name, func(b *testing.B) {
			src := FromSegment(buildExtAggBenchSegment(b, rows, groups, tags))
			stmt, err := PrepareStatement(sql)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Release()
			if stmt.extAgg == nil || len(stmt.extAgg.groupCols) != keys {
				b.Fatalf("expected extended aggregate over %d keys", keys)
			}
			e := Exec{Options: ExecOptions{Workers: 1}}
			defer e.Release()
			execute := func() Cursor {
				cur, err := stmt.RunInto(&e, src, nil)
				if err != nil {
					b.Fatal(err)
				}
				return cur
			}
			cur := execute()
			b.ReportAllocs()
			for b.Loop() {
				cur = execute()
			}
			if cur.res == nil || cur.res.RowCount != count || len(cur.res.Columns) != keys+len(totals) {
				b.Fatalf("expected %d grouped rows with %d columns", count, keys+len(totals))
			}
			got := make([]int64, len(totals))
			for cur.Next() {
				for i := range totals {
					cell := cur.Cell(keys + i)
					v, ok := cell.Int64()
					if !ok {
						b.Fatalf("expected integer in column %d, got %s", keys+i, cell.JSON())
					}
					got[i] += v
				}
			}
			for i, want := range totals {
				if got[i] != int64(want) {
					b.Fatalf("column %d total = %d, want %d", keys+i, got[i], want)
				}
			}
		})
	}
	for _, groups := range []int{1, 8, 64, 512, 1024} {
		run(fmt.Sprintf("distinctFilter%d", groups), groups, groups, 1,
			"SELECT dept, "+base+group, groups*min(rows/groups, tags), activeSum)
	}
	// Separate controls isolate group storage from direct boolean filters.
	for _, groups := range []int{8, 512, 1024} {
		run(fmt.Sprintf("distinct%d", groups), groups, groups, 1,
			"SELECT dept, COUNT(DISTINCT tag), SUM(amount)"+group, groups*min(rows/groups, tags), total)
	}
	run("compoundFilter", 64, 64, 1,
		"SELECT dept, COUNT(DISTINCT tag), SUM(amount) FILTER (WHERE active = TRUE AND amount >= 0)"+group,
		64*tags, activeSum)
	run("ungrouped", 1, 1, 0, "SELECT "+base+" FROM events", tags, activeSum)
	run("twoKeys", 32, 32*tags, 2,
		"SELECT dept, tag, COUNT(*), COUNT(*) FILTER (WHERE active = TRUE)"+group+", tag",
		rows, active)

	const g = 512
	// Group j has ids j, j+g, ... rows-g+j. The timestamp is rows-id.
	const sumMin, sumMax = g * (g - 1) / 2, g*(rows-g) + g*(g-1)/2
	run("counts", g, g, 1,
		"SELECT dept, COUNT(*), COUNT(tag), COUNT(amount), COUNT(active), COUNT(id), COUNT(ts), COUNT(*) FILTER (WHERE active = TRUE)"+group,
		rows, rows, rows, rows, rows, rows, active)
	run("extrema", g, g, 1,
		"SELECT dept, MIN(id), MAX(id), MIN(ts), MAX(ts), COUNT(*) FILTER (WHERE active = TRUE)"+group,
		sumMin, sumMax, g*rows-sumMax, g*rows-sumMin, active)
	run("mixed", g, g, 1,
		"SELECT dept, "+base+", COUNT(*), SUM(amount), MIN(id), MAX(id)"+group,
		rows, activeSum, rows, total, sumMin, sumMax)
}
