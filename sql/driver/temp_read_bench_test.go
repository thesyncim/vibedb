package driver

import (
	"context"
	"fmt"
	"testing"
)

// instructions counts the process's instructions where a build provides it.
var instructions func() uint64

// BenchmarkMemoryTableRead reads a whole table again ("repeat"), and reads it
// after a write to it ("changed").
func BenchmarkMemoryTableRead(b *testing.B) {
	for _, rows := range []int{1, 8, 15, 16, 32, 64, 256, 4096, 20000} {
		for _, mode := range []string{"repeat", "changed"} {
			b.Run(fmt.Sprintf("%d/%s", rows, mode), func(b *testing.B) {
				s := NewMemorySession()
				defer s.Close()
				memoryViewExec(b, s, "CREATE TABLE r (id INTEGER PRIMARY KEY, name TEXT, total NUMERIC, paid BOOLEAN)")
				for i := range rows {
					memoryViewExec(b, s, fmt.Sprintf("INSERT INTO r VALUES (%d, 'customer number %d', %d.25, true)", i, i, i))
				}
				read, err := s.Prepare(context.Background(), "SELECT id, name, total, paid FROM r")
				if err != nil {
					b.Fatal(err)
				}
				defer read.Close()
				write, err := s.Prepare(context.Background(), "UPDATE r SET paid = false WHERE id = 0")
				if err != nil {
					b.Fatal(err)
				}
				defer write.Close()
				var cur Cursor
				run := func() {
					if mode == "changed" {
						if _, err := write.Exec(context.Background(), nil); err != nil {
							b.Fatal(err)
						}
					}
					if err := read.QueryInto(context.Background(), nil, &cur); err != nil {
						b.Fatal(err)
					}
					n := 0
					for cur.Next() {
						n++
					}
					if err := cur.Close(); err != nil || n != rows {
						b.Fatalf("read %d rows: %v", n, err)
					}
				}
				run()
				run()
				b.ReportAllocs()
				b.ResetTimer()
				var start uint64
				if instructions != nil {
					start = instructions()
				}
				for range b.N {
					run()
				}
				b.StopTimer()
				if instructions != nil {
					b.ReportMetric(float64(instructions()-start)/float64(b.N*rows), "instr/row")
				}
			})
		}
	}
}

// BenchmarkTemporaryJoinRead joins a one-row temporary table to a stored one.
func BenchmarkTemporaryJoinRead(b *testing.B) {
	for _, rows := range []int{1, 32, 4096} {
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			s := tempReadSessions(b)["temp"]
			memoryViewExec(b, s, "CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT)", "CREATE TEMP TABLE one (id INTEGER PRIMARY KEY)", "INSERT INTO one VALUES (0)")
			for at := 0; at < rows; {
				sql := "INSERT INTO p VALUES "
				for n := 0; n < 256 && at < rows; n++ {
					if n > 0 {
						sql += ","
					}
					sql += fmt.Sprintf("(%d, 'customer number %d')", at, at)
					at++
				}
				memoryViewExec(b, s, sql)
			}
			read, err := s.Prepare(context.Background(), "SELECT p.name FROM p JOIN one ON one.id = p.id")
			if err != nil {
				b.Fatal(err)
			}
			defer read.Close()
			var cur Cursor
			b.ReportAllocs()
			b.ResetTimer()
			var start uint64
			if instructions != nil {
				start = instructions()
			}
			for range b.N {
				if err := read.QueryInto(context.Background(), nil, &cur); err != nil {
					b.Fatal(err)
				}
				if !cur.Next() || cur.Close() != nil {
					b.Fatal("no row")
				}
			}
			b.StopTimer()
			if instructions != nil {
				b.ReportMetric(float64(instructions()-start)/float64(b.N), "instr/op")
			}
		})
	}
}
