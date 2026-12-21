package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/document"
)

// BenchmarkSQLMinMaxTyped measures MIN and MAX over decimal numbers (the
// numberAcc extreme path) and over typed text, timestamp and interval
// columns. Every warm run must stay at 0 allocs/op.
func BenchmarkSQLMinMaxTyped(b *testing.B) {
	const rows = 100_000
	seg := &store.Segment{ShapeTapes: true, Options: document.IndexOptions{HashKeys: true}}
	for i := range rows {
		doc := fmt.Sprintf(`{"id":%d,"g":%d,"amount":%d.%02d,"name":"n%07d","ts":"2024-01-%02dT%02d:00:00.000000Z","iv":"%d days %02d:00:00"}`,
			i, i%16, (i*7919)%100000-50000, i%100, (i*104729)%rows, 1+i%28, i%24, i%40, i%24)
		if _, err := seg.Append([]byte(doc)); err != nil {
			b.Fatal(err)
		}
	}
	src := FromSegment(seg)
	types := map[string]sqlast.SQLType{
		"/amount": sqlast.SQLTypeNumeric, "/name": sqlast.SQLTypeText,
		"/ts": sqlast.SQLTypeTimestamp, "/iv": sqlast.SQLTypeInterval, "/g": sqlast.SQLTypeInt8,
	}
	for _, tc := range []struct{ name, sql string }{
		{"Decimal", `SELECT MIN(amount), MAX(amount) FROM docs`},
		{"Text", `SELECT MIN(name), MAX(name) FROM docs`},
		{"Timestamp", `SELECT MIN(ts), MAX(ts) FROM docs`},
		{"Interval", `SELECT MIN(iv), MAX(iv) FROM docs`},
		{"GroupedText", `SELECT g, MIN(name), MAX(ts) FROM docs GROUP BY g`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tree, err := sqlast.Parse(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			if err := sqlast.BindColumnTypes(tree, func(_ string, pointer string) sqlast.SQLType {
				return types[pointer]
			}); err != nil {
				b.Fatal(err)
			}
			stmt, err := PrepareParsedStatement(tc.sql, tree)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Release()
			var exec Exec
			exec.Options.Workers = 1
			exec.Options.MemoryBytes = 256 << 20
			defer exec.Release()
			run := func() {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					b.Fatal(err)
				}
				if countCursorRows(&cur) == 0 {
					b.Fatal("no rows")
				}
			}
			run()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				run()
			}
		})
	}
}
