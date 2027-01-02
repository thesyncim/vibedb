package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func distinctRunsSource(tb testing.TB, rows, groups int) Source {
	tb.Helper()
	prefix := strings.Repeat("x", 128)
	var seg store.Segment
	var doc []byte
	for i := range rows {
		g := i % groups
		doc = fmt.Appendf(doc[:0], `{"id":%d,"g":%d,"bucket":%d,"active":%t,"label":"%s%05d"}`,
			i, g, g/2, g%2 == 1, prefix, g)
		if _, err := seg.Append(doc); err != nil {
			tb.Fatal(err)
		}
	}
	return FromSegment(&seg)
}

// BenchmarkDistinctRuns includes the input scan, sort, deduplication and result
// publication. Keys are interleaved so the newest id wins after ordering.
func BenchmarkDistinctRuns(b *testing.B) {
	const (
		rows = 8192
		byID = "SELECT DISTINCT ON (g) g, id FROM docs ORDER BY g, id DESC"
		text = "SELECT DISTINCT ON (label) id FROM docs ORDER BY label, id DESC"
	)
	for _, tc := range []struct {
		name, sql             string
		groups, offset, count int
		unordered             bool
	}{
		{"int8", byID, 8, 0, 8, false},
		{"int512", byID, 512, 0, 512, false},
		{"intUnique", byID, rows, 0, rows, false},
		{"boolean", "SELECT DISTINCT ON (active) id FROM docs ORDER BY active, id DESC", 2, 0, 2, false},
		{"mixedHidden", "SELECT DISTINCT ON (bucket, active) id FROM docs ORDER BY bucket, active, id DESC", 512, 0, 512, false},
		{"textHidden", text, 512, 0, 512, false},
		{"textUnique", text, rows, 0, rows, false},
		{"textPayload", "SELECT DISTINCT ON (g) g, id, label FROM docs ORDER BY g, id DESC", rows, 0, rows, false},
		{"limit", byID + " OFFSET 7 LIMIT 20", 512, 7, 20, false},
		{"limitUnique", byID + " OFFSET 7 LIMIT 20", rows, 7, 20, false},
		{"unordered", "SELECT DISTINCT g FROM docs", 512, 0, 512, true},
		{"unorderedExpression", "SELECT DISTINCT g + 0 FROM docs", 512, 0, 512, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			src := distinctRunsSource(b, rows, tc.groups)
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Release()
			e := Exec{Options: ExecOptions{Workers: 1}}
			defer e.Release()
			run := func() Cursor {
				cur, err := stmt.RunInto(&e, src, nil)
				if err != nil {
					b.Fatal(err)
				}
				return cur
			}
			cur := run()
			b.ReportAllocs()
			for b.Loop() {
				cur = run()
			}
			columns := len(stmt.Columns())
			seen := make([]bool, tc.groups)
			prefix := strings.Repeat("x", 128)
			for i := range tc.count {
				if !cur.Next() {
					b.Fatalf("missing row %d", i)
				}
				if tc.unordered {
					g, ok := cur.Cell(0).Int64()
					if !ok || g < 0 || g >= int64(tc.groups) || seen[g] {
						b.Fatalf("unexpected or repeated key %s", cur.Cell(0).JSON())
					}
					seen[g] = true
					continue
				}
				g := i + tc.offset
				idCol := 0
				if columns > 1 {
					if got, ok := cur.Cell(0).Int64(); !ok || got != int64(g) {
						b.Fatalf("row %d: got key %d, want %d", i, got, g)
					}
					idCol = 1
				}
				want := int64(rows - tc.groups + g)
				if id, ok := cur.Cell(idCol).Int64(); !ok || id != want {
					b.Fatalf("row %d: got id %d, want %d", i, id, want)
				}
				if columns == 3 {
					if got, ok := cur.Cell(2).Text(); !ok || got != fmt.Sprintf("%s%05d", prefix, g) {
						b.Fatalf("row %d: wrong label %q", i, got)
					}
				}
			}
			if cur.Next() {
				b.Fatalf("more than %d rows", tc.count)
			}
		})
	}
}
